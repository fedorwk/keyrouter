package manager

import (
	"context"
	"sync"
)

type inmem struct {
	store map[string]topicStore
	mu    sync.RWMutex
}

type topicStore struct {
	topic      string
	partitions map[string]int32
	free       []int32 // todo: consider optimization
	cur        int32
	max        int32 // represents number of partitions for topic in kafka
}

func NewInMemoryPartitionStore() *inmem {
	return &inmem{
		store: make(map[string]topicStore),
	}
}

func (s *inmem) RegisterTopic(ctx context.Context, topic string, parititons int32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, present := s.store[topic]; present {
		return ErrTopicPresent
	}
	s.store[topic] = topicStore{
		topic:      topic,
		partitions: make(map[string]int32),
		max:        parititons,
	}
	return nil
}

func (s *inmem) SetPartitions(ctx context.Context, topic string, partitions int32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	topicData, present := s.store[topic]
	if !present {
		return ErrUnknownTopic
	}
	if partitions < topicData.max {
		return ErrInternalError.New("Partition number can't be decreased")
	}
	if partitions > topicData.max {
		topicData.max = partitions
		s.store[topic] = topicData
	}
	return nil
}

func (s *inmem) DeleteTopic(ctx context.Context, topic string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, present := s.store[topic]; !present {
		return ErrUnknownTopic
	}
	delete(s.store, topic)
	return nil
}

func (s *inmem) Assign(ctx context.Context, topic string, key string) (int32, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	topicData, present := s.store[topic]
	if !present {
		return -1, ErrUnknownTopic.New("Failed to assign key for unknown topic")
	}
	if _, present = topicData.partitions[key]; present {
		return -1, ErrKeyPresent.New("Key already exists")
	}
	// Either pick from free.
	// Partition 0 is reserved as a default route for non-assigned keys.
	// Assigned keys must stay in Kafka partition index range [0, max-1],
	// therefore valid assigned partitions are [1, max-1].
	for len(topicData.free) > 0 {
		partition := topicData.free[0]
		topicData.free = topicData.free[1:]
		if partition <= 0 || partition >= topicData.max {
			continue
		}
		topicData.partitions[key] = partition
		s.store[topic] = topicData
		return partition, nil
	}
	// Else pick next.
	partition := topicData.cur + 1
	if partition >= topicData.max {
		return -1, ErrExcessivePartitionNumber
	}
	topicData.partitions[key] = partition
	topicData.cur = partition
	s.store[topic] = topicData

	return partition, nil
}

func (s *inmem) Has(ctx context.Context, topic string) (bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, present := s.store[topic]
	return present, nil
}

func (s *inmem) Revoke(ctx context.Context, topic string, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	topicData, present := s.store[topic]
	if !present {
		return ErrUnknownTopic.New("Failed to revoke key from unknown partition")
	}
	partition, present := topicData.partitions[key]
	if !present {
		return ErrUnknownKey.New("Failed to revoke unknown key from partition")
	}
	delete(topicData.partitions, key)
	topicData.free = append(topicData.free, partition)
	s.store[topic] = topicData

	return nil
}

func (s *inmem) Get(ctx context.Context, topic string, key string) (int32, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	topicData, present := s.store[topic]
	if !present {
		return -1, ErrUnknownTopic
	}
	partition, present := topicData.partitions[key]
	if !present {
		return -1, ErrUnknownKey
	}
	return partition, nil
}
