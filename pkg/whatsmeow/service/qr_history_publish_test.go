package whatsmeow_service

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	producer_interfaces "github.com/evolution-foundation/evolution-go/pkg/events/interfaces"
	nats_producer "github.com/evolution-foundation/evolution-go/pkg/events/nats"
	rabbitmq_producer "github.com/evolution-foundation/evolution-go/pkg/events/rabbitmq"
	webhook_producer "github.com/evolution-foundation/evolution-go/pkg/events/webhook"
	websocket_producer "github.com/evolution-foundation/evolution-go/pkg/events/websocket"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	amqp "github.com/rabbitmq/amqp091-go"
)

type historyPublisherFixture struct {
	producer_interfaces.Producer
	deliver func(context.Context, string) error
}

func (f historyPublisherFixture) PublishHistory(ctx context.Context, destination string, _ []byte, _ string) error {
	return f.deliver(ctx, destination)
}

func TestQRHistoryPublisherDoesNotSkipHealthyRoutes(t *testing.T) {
	var webhookCalls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { webhookCalls.Add(1) }))
	defer server.Close()
	cfg := &config.Config{LogDirectory: t.TempDir(), NatsGlobalEnabled: true, NatsGlobalEvents: []string{"HISTORY_SYNC"}}
	log := logger_wrapper.NewLoggerManager(cfg)
	rabbitErr := errors.New("instance broker rejected history")
	var globalCalls int
	w := &whatsmeowService{
		config: cfg, loggerWrapper: log,
		webhookProducer: webhook_producer.NewWebhookProducer("http://%", log),
		rabbitmqProducer: historyPublisherFixture{deliver: func(_ context.Context, queue string) error {
			if queue != "test-instance.historysync" {
				t.Fatalf("unexpected instance destination: %s", queue)
			}
			return rabbitErr
		}},
		natsProducer: historyPublisherFixture{deliver: func(ctx context.Context, queue string) error {
			globalCalls++
			if _, ok := ctx.Deadline(); !ok || queue != "historysync" {
				t.Fatal("global history was sent without a destination deadline")
			}
			return nil
		}},
	}
	instance := &instance_model.Instance{Id: "test-instance", Events: "HISTORY_SYNC", Webhook: server.URL, RabbitmqEnable: "enabled"}
	progress := &historyDelivery{Data: []byte(`{"Data":{}}`)}
	var saved []byte
	save := func() (err error) {
		saved, err = json.Marshal(progress)
		return err
	}
	check := func(context.Context) error { return nil }
	err := w.publishReceiptHistory(t.Context(), instance, "fixture-message", progress, check, save)
	if !errors.Is(err, rabbitErr) || webhookCalls.Load() != 1 || globalCalls != 1 {
		t.Fatalf("a bad destination suppressed a healthy one: instance=%d, global=%d, error=%v", webhookCalls.Load(), globalCalls, err)
	}
	progress = &historyDelivery{}
	if err := json.Unmarshal(saved, progress); err != nil {
		t.Fatal(err)
	}
	err = w.publishReceiptHistory(t.Context(), instance, "fixture-message", progress, check, save)
	if !errors.Is(err, rabbitErr) || webhookCalls.Load() != 1 || globalCalls != 1 {
		t.Fatalf("the retry redelivered to a destination that already confirmed: %v", err)
	}
	websocket := websocket_producer.NewWebsocketProducer(log)
	if err := websocket.PublishHistory(t.Context(), instance.Id, nil, "fixture"); err == nil {
		t.Fatal("WebSocket confirmed history without an active receiver")
	}
}

func TestQRHistoryPublisherChecksTheFenceBetweenDestinations(t *testing.T) {
	cfg := &config.Config{LogDirectory: t.TempDir(), NatsGlobalEnabled: true, NatsGlobalEvents: []string{"HISTORY_SYNC"}}
	log := logger_wrapper.NewLoggerManager(cfg)
	fenced := false
	w := &whatsmeowService{
		config: cfg, loggerWrapper: log,
		rabbitmqProducer: historyPublisherFixture{deliver: func(context.Context, string) error {
			fenced = true
			return nil
		}},
		natsProducer: historyPublisherFixture{deliver: func(context.Context, string) error {
			t.Fatal("a second publication started while removal was in progress")
			return nil
		}},
	}
	instance := &instance_model.Instance{Id: "fenced", Events: "HISTORY_SYNC", RabbitmqEnable: "true"}
	check := func(context.Context) error {
		if fenced {
			return ErrQRPairingPending
		}
		return nil
	}
	err := w.publishReceiptHistory(t.Context(), instance, "fixture", &historyDelivery{Data: []byte(`{}`)},
		check, func() error { return nil })
	if !fenced || !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("the publication did not preserve the pending destination: %v", err)
	}
}

func TestQRHistoryBrokerConfirmation(t *testing.T) {
	readTarget := func(key string) string {
		t.Helper()
		value := os.Getenv(key)
		if value == "" {
			t.Skip("set disposable broker URLs on loopback")
		}
		parsed, err := url.Parse(value)
		if err != nil || parsed.Hostname() != "127.0.0.1" || parsed.Port() == "" {
			t.Fatal("broker fixture requires a disposable loopback listener")
		}
		return value
	}
	amqpURL := readTarget("EVOLUTION_QR_TEST_AMQP_URL")
	natsURL := readTarget("EVOLUTION_QR_TEST_NATS_URL")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	log := logger_wrapper.NewLoggerManager(&config.Config{LogDirectory: t.TempDir()})
	queue := "qr-history-" + uuid.NewString()
	payload := []byte(`{"event":"HistorySync"}`)
	const eventID = "history-confirmed"

	rabbit := rabbitmq_producer.NewRabbitMQProducer(nil, false, nil, nil, amqpURL, log).(historyPublisher)
	if err := rabbit.PublishHistory(ctx, queue, payload, eventID); err != nil {
		t.Fatalf("RabbitMQ did not confirm the publication: %v", err)
	}
	connection, err := amqp.Dial(amqpURL)
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	channel, err := connection.Channel()
	if err != nil {
		t.Fatal(err)
	}
	defer channel.Close()
	message, found, err := channel.Get(queue, true)
	if err != nil || !found || string(message.Body) != string(payload) || message.MessageId != eventID {
		t.Fatalf("RabbitMQ confirmed but did not retain the event: %v", err)
	}

	receiver, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatal(err)
	}
	defer receiver.Close()
	js, err := receiver.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	const stream = "QR_HISTORY_FIXTURE"
	if _, err := js.AddStream(&nats.StreamConfig{Name: stream, Subjects: []string{queue, queue + ".global"}}); err != nil {
		t.Fatal(err)
	}
	publisher := nats_producer.NewNatsProducer(natsURL, false, nil, log).(historyPublisher)
	if err := publisher.PublishHistory(ctx, queue, payload, eventID); err != nil {
		t.Fatalf("NATS did not confirm the publication: %v", err)
	}
	if err := publisher.PublishHistory(ctx, queue+".global", payload, eventID); err != nil {
		t.Fatal(err)
	}
	if err := publisher.PublishHistory(ctx, queue, payload, eventID); err != nil {
		t.Fatal(err)
	}
	info, err := js.StreamInfo(stream, nats.Context(ctx))
	if err != nil || info.State.Msgs != 2 {
		t.Fatalf("JetStream did not preserve both unique subjects and deduplicate the replay: %v", err)
	}
	unregistered := queue + ".unregistered"
	core, err := receiver.SubscribeSync(unregistered)
	if err != nil {
		t.Fatal(err)
	}
	if err := receiver.FlushWithContext(ctx); err != nil {
		t.Fatal(err)
	}
	if err := publisher.PublishHistory(ctx, unregistered, payload, eventID); err == nil {
		t.Fatal("NATS acknowledged a subject without a stream")
	}
	if _, err := core.NextMsg(50 * time.Millisecond); !errors.Is(err, nats.ErrTimeout) {
		t.Fatalf("a history request reached a Core NATS subscriber without stream coverage: %v", err)
	}
	unavailable := nats_producer.NewNatsProducer("nats://127.0.0.1:0", false, nil, log).(historyPublisher)
	if err := unavailable.PublishHistory(ctx, queue, payload, eventID); err == nil {
		t.Fatal("an unavailable NATS publisher acknowledged history")
	}
}
