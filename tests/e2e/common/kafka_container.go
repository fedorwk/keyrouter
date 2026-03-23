package common

import (
	"context"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go/modules/kafka"
)

func SetupKafkaContainer(t *testing.T) (*kafka.KafkaContainer, func(), error) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*30)
	defer cancel()
	kafkaContainer, err := kafka.Run(ctx,
		"confluentinc/confluent-local:7.8.7",
		kafka.WithClusterID("test-cluster"),
	)
	if err != nil {
		return nil, nil, err
	}
	cleanup := func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second*30)
		defer cancel()
		if err := kafkaContainer.Terminate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	return kafkaContainer, cleanup, nil
}
