package manager

import "github.com/fedorwk/go-util/errns"

var errNs = errns.NewErrorNamespace("partition_manager")

var (
	ErrInternalError  = errNs.NewType("InternalError")
	ErrLostConnection = errNs.NewType("LostConnection")
	ErrInvalidState   = errNs.NewType("InvalidState")

	ErrUnknownTopic             = errNs.NewType("UnknownTopic")
	ErrUnknownKey               = errNs.NewType("UnknownKey")
	ErrTopicPresent             = errNs.NewType("TopicPresent")
	ErrKeyPresent               = errNs.NewType("KeyPresent")
	ErrExcessivePartitionNumber = errNs.NewType("ExcessivePartitionNumber")
	ErrDecreasePartitionNumber  = errNs.NewType("DecreasePartitionNumber")
)
