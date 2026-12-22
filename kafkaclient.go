// Package kafkaclient provides shared Kafka client primitives for Wikimedia Enterprise services.
// Only this package imports confluent-kafka-go. Sub-packages use the aliases below.
package kafkaclient

import "github.com/confluentinc/confluent-kafka-go/v2/kafka"

// Aliases for confluent-kafka-go types.
type (
	TopicPartition     = kafka.TopicPartition
	Offset             = kafka.Offset
	Metadata           = kafka.Metadata
	TopicMetadata      = kafka.TopicMetadata
	PartitionMetadata  = kafka.PartitionMetadata
	Error              = kafka.Error
	ErrorCode          = kafka.ErrorCode
	Event              = kafka.Event
	AssignedPartitions = kafka.AssignedPartitions
	RevokedPartitions  = kafka.RevokedPartitions
)

// Aliases for confluent-kafka-go error codes and offset constants.
const (
	// ErrNoError is the error code when there is no error.
	ErrNoError = kafka.ErrNoError

	// OffsetInvalid is the sentinel offset when no offset is set.
	OffsetInvalid = kafka.OffsetInvalid
)
