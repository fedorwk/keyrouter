package keyrouter

import "github.com/fedorwk/go-util/errns"

var errNs = errns.NewErrorNamespace("fmon/kafka")

var (
	ErrClientState = errNs.NewType("ClientStateError")

	ErrConsumerProcessing = errNs.NewType("Error processing message in consumer")
	ErrProducerProcessing = errNs.NewType("Error processing message in producer")
	ErrProducerSending    = errNs.NewType("Error sending message in producer")
	ErrEncodingMessage    = errNs.NewType("Failed to encode message")
	ErrDecodingMessage    = errNs.NewType("Failed to decode message")

	ErrDefiningPartition = errNs.NewType("DefiningPartition")
)
