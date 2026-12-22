package kafkaclient_test

import (
	"github.com/confluentinc/confluent-kafka-go/v2/kafka"

	"github.com/wikimedia-enterprise/kafkaclient/kafkaclienttest"
	"github.com/wikimedia-enterprise/kafkaclient/kafkahealth"
)

// These lines make sure that the confluent consumer and test fake satisfy the
// consumer interfaces of the sub-packages.
var (
	_ kafkahealth.ConsumerClient = (*kafka.Consumer)(nil)
	_ kafkahealth.ConsumerClient = (*kafkaclienttest.FakeConsumer)(nil)
)
