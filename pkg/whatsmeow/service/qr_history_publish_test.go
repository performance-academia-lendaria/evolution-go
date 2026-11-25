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
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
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
	send := func(ctx context.Context, publish func(context.Context) error) error { return publish(ctx) }
	err := w.publishReceiptHistory(t.Context(), instance, "fixture-message", progress, send, save)
	if !errors.Is(err, rabbitErr) || webhookCalls.Load() != 1 || globalCalls != 1 {
		t.Fatalf("a bad destination suppressed a healthy one: instance=%d, global=%d, error=%v", webhookCalls.Load(), globalCalls, err)
	}
	progress = &historyDelivery{}
	if err := json.Unmarshal(saved, progress); err != nil {
		t.Fatal(err)
	}
	err = w.publishReceiptHistory(t.Context(), instance, "fixture-message", progress, send, save)
	if !errors.Is(err, rabbitErr) || webhookCalls.Load() != 1 || globalCalls != 1 {
		t.Fatalf("the retry redelivered to a destination that already confirmed: %v", err)
	}
	websocket := websocket_producer.NewWebsocketProducer(log)
	if err := websocket.PublishHistory(t.Context(), instance.Id, nil, "fixture"); err == nil {
		t.Fatal("WebSocket confirmed history without an active receiver")
	}
}

func TestQRHistoryPublisherBoundsDatabaseFencesAndKeepsAcknowledgement(t *testing.T) {
	cfg := &config.Config{LogDirectory: t.TempDir(), NatsGlobalEnabled: true, NatsGlobalEvents: []string{"HISTORY_SYNC"}}
	log := logger_wrapper.NewLoggerManager(cfg)
	var publicationDeadline time.Time
	var deliveries, saves int
	fenceStarted := make(chan struct{}, 1)
	w := &whatsmeowService{
		config: cfg, loggerWrapper: log,
		natsProducer: historyPublisherFixture{deliver: func(ctx context.Context, _ string) error {
			deliveries++
			publicationDeadline, _ = ctx.Deadline()
			return nil
		}},
	}
	send := func(ctx context.Context, deliver func(context.Context) error) error {
		select {
		case fenceStarted <- struct{}{}:
		default:
		}
		if err := deliver(ctx); err != nil {
			return err
		}
		deadline, ok := ctx.Deadline()
		if !ok || !deadline.After(publicationDeadline) {
			t.Error("database fence expired at the publisher deadline")
		}
		return errors.New("fixture fence closing failed after confirmed delivery")
	}
	save := func() error {
		saves++
		return nil
	}
	instance := &instance_model.Instance{Id: "publisher-limit"}
	progress := &historyDelivery{Data: []byte(`{}`)}
	var releases []func()
	for range historyDeliveryLimit {
		release, err := w.reserveHistoryDelivery(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		releases = append(releases, release)
	}
	defer func() {
		for _, release := range releases[1:] {
			release()
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- w.publishReceiptHistory(ctx, instance, "fixture", progress, send, save) }()
	select {
	case <-fenceStarted:
		t.Fatal("additional publisher opened a fence before a slot was released")
	case err := <-result:
		t.Fatalf("the publisher skipped a healthy destination instead of waiting: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	releases[0]()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if err := w.publishReceiptHistory(t.Context(), instance, "fixture", progress, send, save); err != nil {
		t.Fatal(err)
	}
	if deliveries != 1 || saves != 1 || len(w.historyDeliverySlots) != historyDeliveryLimit-1 {
		t.Fatalf("closing the fence discarded a prior acceptance: deliveries=%d saves=%d", deliveries, saves)
	}
}

func TestQRHistoryCapacityTimeoutLeavesPayloadUnencoded(t *testing.T) {
	cfg := &config.Config{LogDirectory: t.TempDir(), NatsGlobalEnabled: true, NatsGlobalEvents: []string{"HISTORY_SYNC"}}
	w := &whatsmeowService{config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg)}
	for range historyDeliveryLimit {
		release, err := w.reserveHistoryDelivery(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer release()
	}
	// A malformed payload fails immediately if JSON encoding is attempted.
	progress := &historyDelivery{Data: []byte("invalid fixture JSON")}
	instance := &instance_model.Instance{Id: "publisher-queue"}
	start := time.Now()
	err := w.publishReceiptHistory(t.Context(), instance, "fixture", progress, func(context.Context, func(context.Context) error) error {
		t.Fatal("capacity timeout opened a database fence")
		return nil
	}, func() error { return nil })
	if !errors.Is(err, errHistoryDeliveryCapacity) || time.Since(start) > 2*time.Second {
		t.Fatalf("capacity saturation encoded a payload or consumed the job deadline: %v", err)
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
	send := func(ctx context.Context, publish func(context.Context) error) error {
		if fenced {
			return ErrQRPairingPending
		}
		return publish(ctx)
	}
	err := w.publishReceiptHistory(t.Context(), instance, "fixture", &historyDelivery{Data: []byte(`{}`)},
		send, func() error { return nil })
	if !fenced || !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("the publication did not preserve the pending destination: %v", err)
	}
}

func TestQRHistorySendAndRemovalUseTheSameGate(t *testing.T) {
	writes := &instanceWrites{}
	const id = "active-history"
	w := &whatsmeowService{}
	w.instanceWrites.Store(id, writes)
	client := &MyClient{run: &clientRun{writes: writes}}
	validating := make(chan struct{})
	checked := make(chan struct{})
	sent := make(chan error, 1)
	go func() {
		sent <- client.withReceiptHistoryGate(t.Context(), func(context.Context) error {
			close(validating)
			<-checked
			return nil
		})
	}()
	<-validating
	removeCtx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	err := w.RemoveQRInstance(removeCtx, id, true, func(func() bool) (string, *instance_model.Instance, error) {
		t.Error("removal entered during authorization of a live send")
		return "", nil, nil
	})
	close(checked)
	if sendErr := <-sent; sendErr != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("history and removal did not serialize: publish=%v remove=%v", sendErr, err)
	}
	err = w.RemoveQRInstance(t.Context(), id, true, func(func() bool) (string, *instance_model.Instance, error) {
		err := client.withReceiptHistoryGate(t.Context(), func(context.Context) error {
			t.Error("a live send began during removal")
			return nil
		})
		return "", nil, err
	})
	if !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("removal did not prevent a live send: %v", err)
	}
}

type historySettingsFixture struct {
	instance_repository.InstanceRepository
	current *instance_model.Instance
}

func (f *historySettingsFixture) GetInstanceByIDContext(context.Context, string) (*instance_model.Instance, error) {
	return f.current, nil
}

func (f *historySettingsFixture) UpdateConnectionSettings(_ context.Context, desired *instance_model.Instance, _ bool) error {
	f.current = desired
	return nil
}

func TestQRHistorySettingsSerializeWithAnAuthorizedSend(t *testing.T) {
	const id = "configured-history"
	writes := &instanceWrites{}
	repo := &historySettingsFixture{current: &instance_model.Instance{Id: id, Webhook: "https://old.example.test"}}
	w := &whatsmeowService{config: &config.Config{}, instanceRepository: repo}
	w.instanceWrites.Store(id, writes)
	desired := &instance_model.Instance{Id: id, Webhook: "https://new.example.test"}
	writes.historyRoutes.RLock() // An authorized send owns its route until it finishes.
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	err := w.ConfigureReceiptHistory(ctx, desired, false)
	writes.historyRoutes.RUnlock()
	if !errors.Is(err, context.DeadlineExceeded) || repo.current == desired {
		t.Fatalf("settings cut across an already authorized send: %v", err)
	}
	if err := w.ConfigureReceiptHistory(t.Context(), desired, false); err != nil || repo.current != desired {
		t.Fatalf("settings did not update after the history send ended: %v", err)
	}
}

type historyNATSValidatorFixture struct {
	producer_interfaces.Producer
	validate func(string) error
}

func (f historyNATSValidatorFixture) ValidateHistory(_ context.Context, subject string) error {
	return f.validate(subject)
}

func TestQRHistoryValidatesConfiguredNATSSubjects(t *testing.T) {
	cfg := &config.Config{LogDirectory: t.TempDir(), NatsGlobalEnabled: true, NatsGlobalEvents: []string{"HISTORY_SYNC"}}
	missing := errors.New("missing stream")
	var subjects []string
	w := &whatsmeowService{
		config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
		natsProducer: historyNATSValidatorFixture{validate: func(subject string) error {
			subjects = append(subjects, subject)
			if subject == "historysync" {
				return missing
			}
			return nil
		}},
	}
	instance := &instance_model.Instance{Id: "fixture", Events: "HISTORY_SYNC", NatsEnable: "enabled"}
	if err := w.validateReceiptHistoryRoutes(t.Context(), instance, nil); !errors.Is(err, missing) ||
		len(subjects) != 2 || subjects[0] != "fixture.historysync" || subjects[1] != "historysync" {
		t.Fatalf("preflight did not reject the uncovered route: subjects=%v err=%v", subjects, err)
	}
	onlyWebhook := *instance
	onlyWebhook.Webhook = "https://new.example.test"
	subjects = nil
	if err := w.validateReceiptHistoryRoutes(t.Context(), &onlyWebhook, instance); err != nil || len(subjects) != 0 {
		t.Fatalf("a global outage blocked unrelated settings of an existing connection: %v", err)
	}
	unsubscribed := *instance
	unsubscribed.Events = "MESSAGE"
	if err := w.validateReceiptHistoryRoutes(t.Context(), instance, &unsubscribed); err != nil ||
		len(subjects) != 1 || subjects[0] != "fixture.historysync" {
		t.Fatalf("a new instance history subscription did not preflight its own route: subjects=%v err=%v", subjects, err)
	}

	cfg.NatsGlobalEnabled = false
	instance.Events = "MESSAGE"
	subjects = nil
	if err := w.validateReceiptHistoryRoutes(t.Context(), instance, nil); err != nil || len(subjects) != 0 {
		t.Fatalf("unrelated NATS subscriptions required JetStream: %v", err)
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
	t.Cleanup(receiver.Close)
	js, err := receiver.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	stream := "QR_HISTORY_" + uuid.NewString()
	t.Cleanup(func() {
		_ = js.DeleteStream(stream)
		_ = js.DeleteStream(stream + "_NO_ACK")
		_ = js.DeleteStream(stream + "_SEALED")
	})
	if _, err := js.AddStream(&nats.StreamConfig{Name: stream, Subjects: []string{queue, queue + ".global"}}); err != nil {
		t.Fatal(err)
	}
	producer := nats_producer.NewNatsProducer(natsURL, false, nil, log)
	publisher := producer.(historyPublisher)
	validator := producer.(interface {
		ValidateHistory(context.Context, string) error
	})
	if err := validator.ValidateHistory(ctx, queue); err != nil {
		t.Fatalf("preflight rejected a stream with acknowledgements: %v", err)
	}
	if err := validator.ValidateHistory(ctx, queue+".unregistered"); err == nil {
		t.Fatal("preflight allowed a subject without a stream")
	}
	if _, err := js.AddStream(&nats.StreamConfig{Name: stream + "_NO_ACK", Subjects: []string{queue + ".noack"}, NoAck: true}); err != nil {
		t.Fatal(err)
	}
	if err := validator.ValidateHistory(ctx, queue+".noack"); err == nil {
		t.Fatal("preflight allowed a stream with acknowledgements disabled")
	}
	sealedConfig := nats.StreamConfig{Name: stream + "_SEALED", Subjects: []string{queue + ".sealed"}}
	if _, err := js.AddStream(&sealedConfig); err != nil {
		t.Fatal(err)
	}
	sealedConfig.Sealed = true
	if _, err := js.UpdateStream(&sealedConfig); err != nil {
		t.Fatal(err)
	}
	if err := validator.ValidateHistory(ctx, queue+".sealed"); err == nil {
		t.Fatal("preflight allowed a sealed stream")
	}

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
