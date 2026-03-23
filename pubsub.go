package keyrouter

import "context"

type Producer[T any] interface {
	Publish(ctx context.Context, event T) error
	Close(ctx context.Context) error
}

type BatchProducer[T any] interface {
	Producer[T]
	PublishBatch(ctx context.Context, events []T) error
}

type Consumer[T any] interface {
	Receive(ctx context.Context) (T, error)
	Close(ctx context.Context) error
}
