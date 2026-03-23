package manager

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInmemAssignStaysInKafkaPartitionRange(t *testing.T) {
	ctx := context.Background()
	s := NewInMemoryPartitionStore()

	require.NoError(t, s.RegisterTopic(ctx, "topic", 3))

	p1, err := s.Assign(ctx, "topic", "k1")
	require.NoError(t, err)
	require.Equal(t, int32(1), p1)

	p2, err := s.Assign(ctx, "topic", "k2")
	require.NoError(t, err)
	require.Equal(t, int32(2), p2)

	_, err = s.Assign(ctx, "topic", "k3")
	require.ErrorIs(t, err, ErrExcessivePartitionNumber)
}

func TestInmemSetPartitionsUsesCountAndCanIncreaseOnly(t *testing.T) {
	ctx := context.Background()
	s := NewInMemoryPartitionStore()

	require.NoError(t, s.RegisterTopic(ctx, "topic", 2))

	p1, err := s.Assign(ctx, "topic", "k1")
	require.NoError(t, err)
	require.Equal(t, int32(1), p1)

	_, err = s.Assign(ctx, "topic", "k2")
	require.ErrorIs(t, err, ErrExcessivePartitionNumber)

	require.NoError(t, s.SetPartitions(ctx, "topic", 3))

	p2, err := s.Assign(ctx, "topic", "k2")
	require.NoError(t, err)
	require.Equal(t, int32(2), p2)

	_, err = s.Assign(ctx, "topic", "k3")
	require.ErrorIs(t, err, ErrExcessivePartitionNumber)
}

func TestInmemAssignReusesFreePartition(t *testing.T) {
	ctx := context.Background()
	s := NewInMemoryPartitionStore()

	require.NoError(t, s.RegisterTopic(ctx, "topic", 4))

	p1, err := s.Assign(ctx, "topic", "k1")
	require.NoError(t, err)
	require.Equal(t, int32(1), p1)

	p2, err := s.Assign(ctx, "topic", "k2")
	require.NoError(t, err)
	require.Equal(t, int32(2), p2)

	require.NoError(t, s.Revoke(ctx, "topic", "k1"))

	p3, err := s.Assign(ctx, "topic", "k3")
	require.NoError(t, err)
	require.Equal(t, int32(1), p3)
}
