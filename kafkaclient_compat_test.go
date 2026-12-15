package kafkaclient_test

import (
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/wikimedia-enterprise/kafkaclient/kafkahealth"
)

// These lines make sure that the confluent consumer satisfies the consumer
// interfaces of the sub-packages.
var _ kafkahealth.ConsumerClient = (*kafka.Consumer)(nil)
