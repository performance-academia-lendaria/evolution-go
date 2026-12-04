package rabbitmq_producer

import (
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
)

func TestHistoryReturnDistinguishesChannelClosure(t *testing.T) {
	closed := make(chan amqp.Return, 1)
	close(closed)
	if err := rejectReturnedHistory(closed); err != nil {
		t.Fatalf("channel shutdown discarded the prior confirmation: %v", err)
	}

	returned := make(chan amqp.Return, 1)
	returned <- amqp.Return{ReplyCode: 312}
	close(returned)
	if err := rejectReturnedHistory(returned); err == nil {
		t.Fatal("a returned publication was accepted after the channel closed")
	}
}
