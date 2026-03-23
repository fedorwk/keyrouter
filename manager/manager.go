package manager

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

type PartitionManager interface {
	RegisterKey(ctx context.Context, topic string, key string) (int32, error)
	RevokeKey(ctx context.Context, topic string, key string) error
	PartitionProvider
}

type PartitionProvider interface {
	GetPartition(ctx context.Context, topic string, key string) (int32, error)
}

type partitionStore interface {
	RegisterTopic(ctx context.Context, topic string, partitions int32) error
	DeleteTopic(ctx context.Context, topic string) error
	SetPartitions(ctx context.Context, topic string, partitions int32) error
	Assign(ctx context.Context, topic string, key string) (int32, error)
	Has(ctx context.Context, topic string) (bool, error)
	Get(ctx context.Context, topic string, key string) (int32, error)
	Revoke(ctx context.Context, topic string, key string) error
}

type serviceState int32

const (
	stateCreated serviceState = iota
	stateStarted
	stateStopped
)

type PartitionManagerFranz struct {
	store partitionStore
	c     *kgo.Client
	cadm  *kadm.Client

	state serviceState
	// represents topic->num_partitions
	topicsCache map[string]int32
	mu          sync.RWMutex
}

func NewPartitionManagerFranz(client *kgo.Client, store partitionStore) *PartitionManagerFranz {
	cadm := kadm.NewClient(client)
	return &PartitionManagerFranz{
		store: store,
		c:     client,
		cadm:  cadm,

		state: stateCreated,

		topicsCache: make(map[string]int32),
		mu:          sync.RWMutex{},
	}
}

func (s *PartitionManagerFranz) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != stateCreated {
		return ErrInvalidState.New("Failed to start service from current state")
	}
	err := s.fetchTopics(ctx)
	if err != nil {
		return ErrInternalError.Wrap(err, "Failed to initialize service")
	}
	s.state = stateStarted
	return nil
}

func (s *PartitionManagerFranz) RegisterKey(ctx context.Context, topic string, key string) (int32, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state != stateStarted {
		return -1, ErrInvalidState.New("Partition manager wasn't started")
	}
	if _, present := s.topicsCache[topic]; !present {
		return -1, ErrUnknownTopic.New("Topic didn't exist at the time of initialization") // dynamic topic addition is not permitted
	}
	keyStr := string(key)
	partition, err := s.store.Assign(ctx, topic, keyStr)
	if err != nil {
		// todo: handle partition overflow error: call fetchTopics and try again
		return -1, ErrInternalError.Wrap(err, "Failed to assign partition to key")
	}
	return partition, nil
}

func (s *PartitionManagerFranz) RevokeKey(ctx context.Context, topic string, key string) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.state != stateStarted {
		return ErrInvalidState.New("Partition manager wasn't started")
	}
	if _, present := s.topicsCache[topic]; !present {
		return ErrUnknownTopic.New("Topic didn't exist at the time of initialization")
	}
	keyStr := string(key)
	err := s.store.Revoke(ctx, topic, keyStr)
	if err != nil {
		return ErrInternalError.Wrap(err, "Failed to revoke key")
	}
	return nil
}

func (s *PartitionManagerFranz) GetPartition(ctx context.Context, topic string, key string) (int32, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.state != stateStarted {
		return -1, ErrInvalidState.New("Partition manager wasn't started")
	}
	if _, present := s.topicsCache[topic]; !present {
		return -1, ErrUnknownTopic
	}
	keyStr := string(key)
	partition, err := s.store.Get(ctx, topic, keyStr)
	if err != nil {
		return -1, err
	}
	return partition, nil
}

// Fetches topics from Kafka broker and updates internal topicsCache
// If no topics are specified, all topics are requested.
// IMPORTANT: *PartitionManagerServer must be locked for writing while calling
func (s *PartitionManagerFranz) fetchTopics(ctx context.Context, topics ...string) error {
	res, err := s.cadm.ListTopics(ctx, topics...)
	if err != nil {
		return err
	}
	for _, topic := range res.Sorted() {
		if topic.IsInternal {
			continue
		}
		curPartitions := s.topicsCache[topic.Topic]
		actualPartitions := len(topic.Partitions.Numbers())
		// todo: optimize topic status retrieval
		topicPresent, err := s.store.Has(ctx, topic.Topic)
		if err != nil {
			return err
		}
		if !topicPresent {
			err = s.store.RegisterTopic(ctx, topic.Topic, int32(actualPartitions))
			if err != nil && !errors.Is(err, ErrTopicPresent) {
				return err
			}
		}

		if actualPartitions < int(curPartitions) {
			// This must never happen
			return ErrDecreasePartitionNumber.New(fmt.Sprintf("Unexpected partition number shortage for topic %s", topic.Topic))
		} else if actualPartitions > int(curPartitions) {
			err := s.store.SetPartitions(ctx, topic.Topic, int32(actualPartitions))
			// ignore if the topic is not in store
			if err != nil && !errors.Is(err, ErrUnknownTopic) {
				return err
			}
		}
		s.topicsCache[topic.Topic] = int32(actualPartitions)
	}

	return nil
}
