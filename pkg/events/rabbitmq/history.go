package rabbitmq_producer

import (
	"context"
	"errors"
	"net"

	amqp "github.com/rabbitmq/amqp091-go"
)

// PublishHistory obtains a broker confirmation on a dedicated, bounded
// connection. Cancelling the job can interrupt an AMQP RPC without closing
// the connection that serves ordinary events.
func (p *rabbitMQProducer) PublishHistory(ctx context.Context, queue string, payload []byte, eventID string) error {
	return p.publishConfirmed(ctx, queue, payload, eventID)
}

func (p *rabbitMQProducer) PublishLogout(ctx context.Context, queue string, payload []byte, eventID string) error {
	return p.publishConfirmed(ctx, queue, payload, eventID)
}

func (p *rabbitMQProducer) publishConfirmed(ctx context.Context, queue string, payload []byte, eventID string) error {
	if p.connStr == "" {
		return errors.New("RabbitMQ history publisher is unconfigured")
	}
	var raw net.Conn
	var stop func() bool
	defer func() {
		if stop != nil {
			stop()
			_ = raw.Close()
		}
	}()
	connection, err := amqp.DialConfig(p.connStr, amqp.Config{
		Dial: func(network, address string) (net.Conn, error) {
			dialer := net.Dialer{}
			conn, err := dialer.DialContext(ctx, network, address)
			if err != nil {
				return nil, err
			}
			raw = conn
			stop = context.AfterFunc(ctx, func() { _ = conn.Close() })
			return conn, nil
		},
	})
	if err != nil {
		return errors.New("RabbitMQ history connection failed")
	}
	defer connection.Close()
	channel, err := connection.Channel()
	if err != nil {
		return err
	}
	defer channel.Close()
	_, err = channel.QueueDeclare(queue, true, false, false, false, amqp.Table{"x-queue-type": "quorum", "x-ha-policy": "all"})
	if err != nil {
		return err
	}
	if err := channel.Confirm(false); err != nil {
		return err
	}
	returned := channel.NotifyReturn(make(chan amqp.Return, 1))
	confirmation, err := channel.PublishWithDeferredConfirmWithContext(ctx, "", queue, true, false, amqp.Publishing{
		Body: payload, ContentType: "application/json", MessageId: eventID, DeliveryMode: amqp.Persistent,
	})
	if err != nil {
		return err
	}
	accepted, err := confirmation.WaitContext(ctx)
	if err != nil {
		return err
	}
	if !accepted {
		return errors.New("RabbitMQ refused the history publication")
	}
	return rejectReturnedHistory(returned)
}

func rejectReturnedHistory(returned <-chan amqp.Return) error {
	select {
	case _, ok := <-returned:
		if ok {
			return errors.New("RabbitMQ returned the history publication")
		}
	default:
	}
	return nil
}
