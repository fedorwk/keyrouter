package keyrouter

import (
	"context"
	"log/slog"
	"sync"

	"github.com/fedorwk/go-util/syncmap"
	"github.com/fedorwk/keyrouter/manager"
	"github.com/samber/mo"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/plugin/kslog"
)

type ProducerClientConfig struct {
	Logger      mo.Option[*slog.Logger]
	SeedBrokers mo.Option[[]string]
}

type ProducerClient struct {
	kc     *kgo.Client
	logger *slog.Logger
	stop   chan struct{}

	closeOnce sync.Once
}

func NewProducerClient(config *ProducerClientConfig) (*ProducerClient, error) {
	opts := kgoProducerOptionsFromConfig(config)
	// initialize client with opts
	kc, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}

	return &ProducerClient{
		kc:     kc,
		logger: config.Logger.OrElse(slog.Default()),
		stop:   nil,
	}, nil
}

func NewTopicProducer[T any](
	c *ProducerClient,
	topic string,
	resolver MessageResolver[T],
) Producer[T] {
	if resolver == nil {
		panic("message resolver can't be nil")
	}
	return &producer[T]{
		client:   c,
		topic:    topic,
		resolver: resolver,
	}
}

type producer[T any] struct {
	client   *ProducerClient
	topic    string
	resolver MessageResolver[T]
}

// Single topic message resolver
type MessageResolver[T any] interface {
	Encode(T) ([]byte, error)
	ResolveKey(T) string
	PartitionResolver
}

// Evaluates partition by key representation
// ProducerClientConfig.PartitionFromRecord should be set `true` to take effect
type PartitionResolver interface {
	ResolvePartition(context.Context, string) (partition int32, err error)
}

func (p *producer[T]) Publish(ctx context.Context, event T) error {
	msg, err := p.resolver.Encode(event)
	if err != nil {
		return ErrEncodingMessage.WrapWithNoMessage(err)
	}
	key := p.resolver.ResolveKey(event)
	partition, err := p.resolver.ResolvePartition(ctx, key)
	if err != nil {
		return ErrEncodingMessage.Wrap(err, "Failed to resolve partition for message")
	}
	record := &kgo.Record{
		Topic:     p.topic,
		Key:       []byte(key),
		Partition: partition,
		Value:     msg,
	}
	if err := p.client.kc.ProduceSync(ctx, record).FirstErr(); err != nil {
		return ErrProducerSending.WrapWithNoMessage(err)
	}
	return nil
}

func (p *producer[T]) Close(ctx context.Context) error {
	if p.client == nil {
		return nil
	}
	return p.client.Close(ctx)
}

func (c *ProducerClient) Close(_ context.Context) error {
	if c == nil || c.kc == nil {
		return nil
	}
	c.closeOnce.Do(func() {
		c.kc.Close()
	})
	return nil
}

func kgoProducerOptionsFromConfig(config *ProducerClientConfig) []kgo.Opt {
	var opts []kgo.Opt
	if seeds, ok := config.SeedBrokers.Get(); ok {
		opts = append(opts, kgo.SeedBrokers(seeds...))
	}
	if logger, ok := config.Logger.Get(); ok {
		opts = append(opts, kgo.WithLogger(kslog.New(logger)))
	}
	// use partition from kgo.Record
	opts = append(opts, kgo.RecordPartitioner(fromRecordPartitioner()))

	return opts
}

func fromRecordPartitioner() kgo.Partitioner {
	return kgo.BasicConsistentPartitioner(func(topic string) func(*kgo.Record, int) int {
		return func(r *kgo.Record, n int) int {
			return int(r.Partition)
		}
	})
}

func NewMessageResolver[T any](enc func(T) ([]byte, error), keyfn func(T) string, partitionResolver PartitionResolver) MessageResolver[T] {
	return &messageResolverInner[T]{
		enc:               enc,
		keyfn:             keyfn,
		partitionResolver: partitionResolver,
	}
}

type messageResolverInner[T any] struct {
	enc               func(T) ([]byte, error)
	keyfn             func(T) string
	partitionResolver PartitionResolver
}

func (m *messageResolverInner[T]) Encode(ent T) ([]byte, error) {
	return m.enc(ent)
}
func (m *messageResolverInner[T]) ResolveKey(ent T) string {
	return m.keyfn(ent)
}
func (m *messageResolverInner[T]) ResolvePartition(ctx context.Context, key string) (partition int32, err error) {
	return m.partitionResolver.ResolvePartition(ctx, key)
}

func NewPartititonManagerCachedResolver(topic string, provider manager.PartitionProvider) *PartitionManagerCachedResolver {
	return &PartitionManagerCachedResolver{
		topic:      topic,
		localStore: syncmap.NewSyncMap[string, int32](0),
		provider:   provider,
	}
}

type PartitionManagerCachedResolver struct {
	topic      string
	localStore syncmap.SyncMap[string, int32]
	provider   manager.PartitionProvider
}

func (r *PartitionManagerCachedResolver) ResolvePartition(ctx context.Context, key string) (int32, error) {
	if part, ok := r.localStore.Get(key); ok {
		return part, nil
	}
	part, err := r.provider.GetPartition(ctx, r.topic, key)
	if err != nil {
		return -1, ErrDefiningPartition.Wrap(err, "Failed to get partition from provider")
	}
	r.localStore.Set(key, part)
	return part, nil
}
