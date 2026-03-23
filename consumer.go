package keyrouter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/fedorwk/go-util/buffer"
	"github.com/fedorwk/go-util/syncmap"
	"github.com/fedorwk/keyrouter/manager"

	"github.com/samber/mo"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/plugin/kslog"
)

type ConsumerClientConfig struct {
	Logger                     mo.Option[*slog.Logger]
	ConsumerGroup              mo.Option[string]
	SeedBrokers                mo.Option[[]string]
	PartitionResolver          manager.PartitionProvider
	ExpectedConsumeTopicsCount mo.Option[int]
	FetchMaxWait               mo.Option[time.Duration]
}

type ConsumerClient struct {
	kc                *kgo.Client
	logger            *slog.Logger
	routes            syncmap.SyncMap[route, recordHandler]
	partitionResolver manager.PartitionProvider
	stop              chan struct{}

	stateMu      sync.Mutex
	fetchRunning bool
	closed       bool
	closeOnce    sync.Once
}

type route struct {
	topic     string
	partition int32
}

func NewConsumerClient(config *ConsumerClientConfig) (*ConsumerClient, error) {
	opts := kgoConsumerOptionsFromConfig(config)
	kc, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}

	return &ConsumerClient{
		kc:                kc,
		logger:            config.Logger.OrElse(slog.Default()),
		routes:            syncmap.NewSyncMap[route, recordHandler](config.ExpectedConsumeTopicsCount.OrEmpty()),
		partitionResolver: config.PartitionResolver,
		stop:              nil,

		stateMu:      sync.Mutex{},
		fetchRunning: false,
		closed:       false,
		closeOnce:    sync.Once{},
	}, nil
}

type MessageDecoder[T any] func([]byte) (T, error)

func NewTopicKeyConsumer[T any](
	ctx context.Context,
	c *ConsumerClient,
	topic string,
	key string,
	dec MessageDecoder[T],
) (Consumer[T], error) {
	partition, err := c.partitionResolver.GetPartition(ctx, topic, key)
	if err != nil {
		return nil, ErrDefiningPartition.Wrap(err, "Failed to define partition for the given key in consumer")
	}
	partitionConsume := make(map[string]map[int32]kgo.Offset, 1)
	partitionConsume[topic] = map[int32]kgo.Offset{
		partition: kgo.NewOffset().AtStart(),
	}
	c.kc.AddConsumePartitions(partitionConsume)
	consumer := &consumer[T]{
		client:    c,
		topic:     topic,
		partition: partition,
		dec:       dec,
		buf:       buffer.NewBuffer[*kgo.Record](20), // todo: buffer configuration

		done: make(chan struct{}),
		err:  nil,
	}
	c.setRoute(topic, partition, consumer)

	return consumer, nil
}

type recordHandler interface {
	handle(*kgo.Record)
}

func (c *ConsumerClient) StartRecordFetch(ctx context.Context) error {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.closed {
		return ErrClientState.New("ConsumerClient is closed")
	}
	if c.fetchRunning {
		return ErrClientState.New("RecordFetch already started")
	}
	stop := make(chan struct{})
	c.stop = stop
	c.fetchRunning = true
	c.logger.Debug("Consumer: entering consume loop")
	go c.consumeLoop(ctx, stop)
	return nil
}

func (c *ConsumerClient) StopRecordFetch(_ context.Context) error {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.closed {
		return nil
	}
	if !c.fetchRunning {
		return ErrClientState.New("RecordFetch wasn't started")
	}
	close(c.stop)
	c.fetchRunning = false
	c.stop = nil
	return nil
}

func (c *ConsumerClient) consumeLoop(ctx context.Context, stop <-chan struct{}) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-stop:
			return
		default:
		}
		fetches := c.kc.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, err := range errs {
				c.logger.Error(fmt.Sprintf("Fetch error for topic: %s, partition: %d. Error: %s", err.Topic, err.Partition, err.Err.Error()))
			}
		}
		c.logger.Info("Consumer: fetches arrived", slog.Int("nfetches", fetches.NumRecords()))
		topicMapping, release := c.routes.RBorrow()
		fetches.EachTopic(func(ft kgo.FetchTopic) {
			ft.EachPartition(func(fp kgo.FetchPartition) {
				if handler, partitionRegistered := topicMapping[route{
					topic:     ft.Topic,
					partition: fp.Partition,
				}]; partitionRegistered {
					fp.EachRecord(handler.handle)
				} else {
					c.logger.Warn("Unregistered topic/partition")
				}
			})
		})
		release()
	}
}

func (c *ConsumerClient) Close(_ context.Context) error {
	c.stateMu.Lock()
	if c.closed {
		c.stateMu.Unlock()
		return nil
	}
	if c.fetchRunning && c.stop != nil {
		close(c.stop)
		c.fetchRunning = false
		c.stop = nil
	}
	c.closed = true
	c.stateMu.Unlock()

	c.closeOnce.Do(func() {
		c.kc.Close()
	})
	return nil
}

func (c *ConsumerClient) setRoute(topic string, partition int32, h recordHandler) {
	c.routes.Set(route{topic, partition}, h)
}

func (c *ConsumerClient) deleteRoute(topic string, partition int32) {
	c.routes.Delete(route{topic, partition})
}

type consumer[T any] struct {
	client    *ConsumerClient
	topic     string
	partition int32
	dec       MessageDecoder[T]
	buf       buffer.Buffer[*kgo.Record]

	done chan struct{}
	mu   sync.Mutex

	err       error
	closeOnce sync.Once
}

func (c *consumer[T]) handle(rec *kgo.Record) {
	select {
	case <-c.done:
		return
	default:
	}
	err := c.buf.Write(rec)
	if err != nil {
		c.fatalError(ErrConsumerProcessing.WrapWithNoMessage(err))
	}
}

func (c *consumer[T]) Receive(ctx context.Context) (T, error) {
	var val T
	rec, err := c.buf.Read(ctx)
	if err != nil {
		if errors.Is(err, buffer.ErrReadFromClosedBuffer) {
			err = ErrConsumerProcessing.WrapWithNoMessage(err)
			c.fatalError(err)
			return val, err
		} else {
			err = ErrConsumerProcessing.WrapWithNoMessage(err)
		}
		return val, err
	}
	val, err = c.dec(rec.Value)
	if err != nil {
		return val, ErrDecodingMessage.WrapWithNoMessage(err)
	}
	return val, nil
}

func (c *consumer[T]) Close(ctx context.Context) error {
	c.closeOnce.Do(func() {
		close(c.done)
		if c.client != nil && c.client.kc != nil {
			partitionConsumeInfo := make(map[string][]int32, 1)
			partitionConsumeInfo[c.topic] = []int32{c.partition}
			c.client.kc.RemoveConsumePartitions(partitionConsumeInfo)
		}
		if c.client != nil {
			c.client.deleteRoute(c.topic, c.partition)
		}
	})

	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err // can be set or nil
}

// Sets given error to consumer.Error and stops consumer
func (c *consumer[T]) fatalError(err error) {
	c.mu.Lock()
	c.err = err
	c.mu.Unlock()
	c.Close(context.Background())
}

func kgoConsumerOptionsFromConfig(config *ConsumerClientConfig) []kgo.Opt {
	var opts []kgo.Opt
	if seeds, ok := config.SeedBrokers.Get(); ok {
		opts = append(opts, kgo.SeedBrokers(seeds...))
	}
	if cg, ok := config.ConsumerGroup.Get(); ok {
		opts = append(opts, kgo.ConsumerGroup(cg))
	}
	if fetchMaxWait, ok := config.FetchMaxWait.Get(); ok {
		opts = append(opts, kgo.FetchMaxWait(fetchMaxWait))
	}
	if logger, ok := config.Logger.Get(); ok {
		opts = append(opts, kgo.WithLogger(kslog.New(logger)))
	}
	return opts
}
