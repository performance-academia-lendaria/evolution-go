package whatsmeow_service

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	producer_interfaces "github.com/evolution-foundation/evolution-go/pkg/events/interfaces"
	webhook_producer "github.com/evolution-foundation/evolution-go/pkg/events/webhook"
	websocket_producer "github.com/evolution-foundation/evolution-go/pkg/events/websocket"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/nats-io/nats.go"
	"github.com/patrickmn/go-cache"
	"go.mau.fi/whatsmeow/types/events"
	"gorm.io/gorm"
)

type eventRouteRecorder struct {
	producer_interfaces.Producer
	calls int
	err   error
}

func (r *eventRouteRecorder) Produce(string, []byte, string, string) error {
	r.calls++
	return r.err
}

func TestEventReachesWebhookWhenNATSReconnectBufferIsFull(t *testing.T) {
	natsRoute := &eventRouteRecorder{err: nats.ErrReconnectBufExceeded}
	webhook := &eventRouteRecorder{}
	service := &whatsmeowService{
		natsProducer:    natsRoute,
		webhookProducer: webhook,
		loggerWrapper:   logger_wrapper.NewLoggerManager(&config.Config{LogDirectory: t.TempDir()}),
	}
	instance := &instance_model.Instance{Id: "fixture", NatsEnable: "enabled", Webhook: "https://example.test"}
	service.sendToQueueOrWebhook(instance, "fixture.message", []byte("{}"))
	if natsRoute.calls != 1 || webhook.calls != 1 {
		t.Fatalf("attempts by destination = NATS %d and webhook %d, want one each", natsRoute.calls, webhook.calls)
	}
}

type phasedLogoutRepository struct {
	logoutRetryRepository
	mu        sync.Mutex
	due       time.Time
	completed bool
}

func (r *phasedLogoutRepository) ClaimQRLogoutNotification(_ context.Context, _ string, lease time.Duration) (*instance_model.QRLogoutNotification, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.completed || time.Now().Before(r.due) {
		return nil, nil
	}
	r.due = time.Now().Add(lease)
	return &instance_model.QRLogoutNotification{
		NotificationClaimID:               uuid.UUID{0x05, 0xdc}, // 1500 ms of jitter
		NotificationConfirmedDestinations: "{}",
	}, nil
}

func (r *phasedLogoutRepository) RetryQRLogoutNotification(ctx context.Context, job *instance_model.QRLogoutNotification) error {
	return r.RetryQRLogoutWebSocket(ctx, job, time.Second)
}

func (r *phasedLogoutRepository) RetryQRLogoutWebSocket(_ context.Context, _ *instance_model.QRLogoutNotification, delay time.Duration) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.due = time.Now().Add(delay)
	return nil
}

func (r *phasedLogoutRepository) CompleteQRLogoutNotification(_ context.Context, _ *instance_model.QRLogoutNotification, check func(*instance_model.Instance) error) error {
	if err := check(r.instance); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.completed = true
	return nil
}

func TestWebSocketLogoutCanMoveBetweenPhasedWorkers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := &config.Config{LogDirectory: t.TempDir()}
		logger := logger_wrapper.NewLoggerManager(cfg)
		repo := &phasedLogoutRepository{logoutRetryRepository: logoutRetryRepository{
			instance: &instance_model.Instance{Events: "CONNECTION", WebSocketEnable: "enabled"},
		}}
		worker := func(publish func(context.Context, string, string) error) *whatsmeowService {
			return &whatsmeowService{config: cfg, instanceRepository: repo, loggerWrapper: logger,
				websocketProducer: logoutFixtureBroker{publish: publish}}
		}
		withoutSocket := worker(func(context.Context, string, string) error {
			time.Sleep(300 * time.Millisecond)
			return errors.New("no connected WebSocket recipients")
		})
		withSocket := worker(func(context.Context, string, string) error { return nil })
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		var loops sync.WaitGroup
		loops.Go(func() { withoutSocket.drainQRLogoutWork(ctx, "fixture", nil, withoutSocket.deliverNextQRLogout) })
		time.Sleep(1200 * time.Millisecond)
		loops.Go(func() { withSocket.drainQRLogoutWork(ctx, "fixture", nil, withSocket.deliverNextQRLogout) })
		time.Sleep(3 * time.Second)
		stop()
		loops.Wait()
		if !repo.completed {
			t.Fatal("the worker with a subscriber could not claim the notice between empty-worker polls")
		}
	})
}

func checkLogoutWebSocketRetryAcrossWorkers(t *testing.T, db *gorm.DB) {
	t.Helper()
	ctx := t.Context()
	instanceID, storeID, generation := uuid.New(), uuid.New(), uuid.New()
	owner := "websocket-logout-" + instanceID.String()
	cfg := &config.Config{LogDirectory: t.TempDir()}
	logger := logger_wrapper.NewLoggerManager(cfg)
	instance := &instance_model.Instance{
		Id: instanceID.String(), Name: instanceID.String(), Token: instanceID.String(), ClientName: owner,
		Jid: "15555550101:42@s.whatsapp.net", Connected: true, Events: "CONNECTION", WebSocketEnable: "enabled", NatsEnable: "enabled",
	}
	if err := db.Create(instance).Error; err != nil {
		t.Fatal(err)
	}
	fingerprint := strings.Repeat("a", 64)
	if err := db.Exec("UPDATE instances SET qr_auth_store_id = ?, qr_auth_generation = ?, qr_credential_fingerprint = ? WHERE id = ?",
		storeID, generation, fingerprint, instanceID).Error; err != nil {
		t.Fatal(err)
	}
	onConnect := true
	repo := instance_repository.NewInstanceRepository(db)
	if _, err := repo.RecordQRHistoryRevocation(ctx, instance_model.QRHistoryRevocation{
		InstanceID: instanceID, AuthStoreID: storeID, AuthGeneration: generation, ClientName: owner, JID: instance.Jid,
		CredentialFingerprint: fingerprint, NotifyLogout: true, OnConnect: &onConnect,
	}, historyRevocationReason.String()); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.PromoteQRLogoutIntent(ctx, owner, &instance_repository.QRLogoutIntentCursor{}); err != nil {
		t.Fatal(err)
	}
	connReady := make(chan *websocket.Conn, 1)
	upgrader := websocket.Upgrader{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
		}
		connReady <- conn
	}))
	t.Cleanup(server.Close)
	connect := func() (*websocket.Conn, *websocket.Conn) {
		t.Helper()
		client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
		if err != nil {
			t.Fatal(err)
		}
		peer := <-connReady
		if peer == nil {
			t.Fatal("no server WebSocket")
		}
		t.Cleanup(func() { _ = client.Close(); _ = peer.Close() })
		return peer, client
	}
	brokerWrites := 0
	broker := logoutFixtureBroker{publish: func(context.Context, string, string) error {
		brokerWrites++
		return nil
	}}
	newWorker := func(producer producer_interfaces.Producer) *whatsmeowService {
		return &whatsmeowService{config: cfg, instanceRepository: instance_repository.NewInstanceRepository(db),
			websocketProducer: producer, natsProducer: broker, loggerWrapper: logger}
	}
	failDelivery := func(worker *whatsmeowService, first bool) {
		t.Helper()
		var started time.Time
		if err := db.Raw("SELECT clock_timestamp()").Scan(&started).Error; err != nil {
			t.Fatal(err)
		}
		if claimed, err := worker.deliverNextQRLogout(ctx, owner); err != nil || !claimed {
			t.Fatalf("failed WebSocket attempt did not schedule a retry: %v", err)
		}
		minimum := time.Second
		if !first {
			minimum += 30 * time.Second
		}
		var scheduled bool
		if err := db.Raw(`SELECT notification_claim_id IS NULL AND notification_completed_at IS NULL
			AND notification_due_at >= ?::timestamptz + ? * interval '1 millisecond'
			AND notification_due_at <= clock_timestamp() + ? * interval '1 millisecond'
			FROM qr_history_revocations WHERE instance_id = ?`, started, minimum.Milliseconds(),
			(minimum + logoutPollInterval).Milliseconds(), instanceID).Scan(&scheduled).Error; err != nil || !scheduled {
			t.Fatalf("the pending logout did not release its lease with the expected backoff: %v", err)
		}
		var cooldown time.Duration
		if !first {
			cooldown = 30 * time.Second
		}
		if err := db.Exec(`SELECT pg_sleep(GREATEST(0, EXTRACT(EPOCH FROM
			(notification_due_at - ? * interval '1 millisecond' - clock_timestamp()))))
			FROM qr_history_revocations WHERE instance_id = ?`, cooldown.Milliseconds(), instanceID).Error; err != nil {
			t.Fatal(err)
		}
	}
	connectedProducer := websocket_producer.NewWebsocketProducer(logger)
	peer, client := connect()
	connectedProducer.AddClient(instance.Id, peer)
	connectedProducer.AddClient("invalid\x00receiver", peer)
	connectedWorker := newWorker(connectedProducer)
	emptyWorker := newWorker(websocket_producer.NewWebsocketProducer(logger))
	failDelivery(emptyWorker, true)
	brokenProducer := websocket_producer.NewWebsocketProducer(logger)
	broken, _ := connect()
	brokenProducer.AddClient(instance.Id, broken)
	_ = broken.Close()
	failDelivery(newWorker(brokenProducer), false)
	if claimed, err := emptyWorker.deliverNextQRLogout(ctx, owner); err != nil || claimed {
		t.Fatalf("an empty worker claimed a notice during the WebSocket cooldown: %v", err)
	}
	if claimed, err := connectedWorker.deliverNextQRLogout(ctx, owner); err != nil || !claimed {
		t.Fatalf("a worker with a subscriber could not complete the logout during the cooldown: %v", err)
	}
	var completed bool
	if err := db.Raw(`SELECT notification_completed_at IS NOT NULL AND notification_due_at IS NULL AND notification_claim_id IS NULL
		FROM qr_history_revocations WHERE instance_id = ?`, instanceID).Scan(&completed).Error; err != nil || !completed {
		t.Fatalf("the successful WebSocket delivery did not complete the notice: %v", err)
	}
	if err := client.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var message map[string]string
	if err := client.ReadJSON(&message); err != nil || message["queue"] != instance.Id+".loggedout" {
		t.Fatalf("the reconnected WebSocket did not receive the logout: %v", err)
	}
	if brokerWrites != 1 {
		t.Fatalf("WebSocket retries changed the confirmed broker delivery count: %d", brokerWrites)
	}
}

type fallbackLogoutService struct {
	WhatsmeowService
	calls chan struct{}
}

func (s fallbackLogoutService) CallWebhook(*instance_model.Instance, string, []byte) {
	s.calls <- struct{}{}
}

func TestRevokedReceiptFallbackRequiresLiveDispatchAdmission(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	cfg := &config.Config{LogDirectory: t.TempDir()}
	service := fallbackLogoutService{calls: make(chan struct{}, 4)}
	run := &clientRun{ctx: ctx, writes: &instanceWrites{}, receiptSession: &receiptSession{}}
	run.receiptSession.historyRevoked.Store(true)
	client := &MyClient{
		run: run, config: cfg, service: service,
		Instance:      &instance_model.Instance{Id: "fixture"},
		loggerWrapper: logger_wrapper.NewLoggerManager(cfg), userInfoCache: cache.New(cache.NoExpiration, 0),
	}
	var accepted bool
	logout := &events.LoggedOut{Reason: historyRevocationReason}
	client.handleEventWithLogoutDispatch(logout, "", &accepted)
	if accepted || len(service.calls) != 0 {
		t.Fatal("a cancelled fallback was considered dispatched before publication admission")
	}
	run.ctx = t.Context()
	client.handleEventWithLogoutDispatch(logout, "", &accepted)
	if !accepted {
		t.Fatal("the live fallback did not reach the publisher")
	}
	select {
	case <-service.calls:
	case <-time.After(time.Second):
		t.Fatal("the admitted legacy fallback never reached the publisher")
	}
}

type cutoverCleanupRepository struct {
	instance_repository.InstanceRepository
	cleanup, delivery chan struct{}
}

func (r cutoverCleanupRepository) ClaimQRHistoryRevocation(context.Context, string) (*instance_model.QRHistoryRevocation, error) {
	r.cleanup <- struct{}{}
	return nil, nil
}

func (r cutoverCleanupRepository) ClaimQRLogoutNotification(context.Context, string, time.Duration) (*instance_model.QRLogoutNotification, error) {
	select {
	case r.delivery <- struct{}{}:
	default:
	}
	return nil, nil
}

func TestIncompleteCutoverStillRunsRevocationCleanup(t *testing.T) {
	cfg := &config.Config{ClientName: "fixture-host", LogDirectory: t.TempDir(), QRReceiptSchemasUnavailable: true}
	repo := cutoverCleanupRepository{cleanup: make(chan struct{}, 1), delivery: make(chan struct{}, 1)}
	w := &whatsmeowService{config: cfg, instanceRepository: repo, loggerWrapper: logger_wrapper.NewLoggerManager(cfg), exPath: t.TempDir()}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		w.ResumeQRHistoryRevocations(ctx)
		close(done)
	}()
	select {
	case <-repo.cleanup:
	case <-done:
		t.Fatal("the incomplete cutover disabled the existing revocation cleanup")
	case <-time.After(2 * time.Second):
		t.Fatal("the existing revocation cleanup did not run")
	}
	cancel()
	<-done
	select {
	case <-repo.delivery:
		t.Fatal("the incomplete cutover started the new notification worker")
	default:
	}
}

type logoutRetryRepository struct {
	instance_repository.InstanceRepository
	job      *instance_model.QRLogoutNotification
	instance *instance_model.Instance
	metadata func() *bool
	save     func(string) error
	pin      func(string) string
	finalize func()
	discard  func()
	route    func(context.Context) error
	fences   *atomic.Int32
	complete func()
}

func (r logoutRetryRepository) ClaimQRLogoutNotification(_ context.Context, _ string, _ time.Duration) (*instance_model.QRLogoutNotification, error) {
	return r.job, nil
}

func (r logoutRetryRepository) WithQRLogoutAssignment(ctx context.Context, job *instance_model.QRLogoutNotification, use func(*instance_model.Instance, *bool) error) error {
	return r.WithQRLogoutRoute(ctx, job, func(current *instance_model.Instance) error {
		if r.fences != nil {
			r.fences.Add(1)
			defer r.fences.Add(-1)
		}
		if r.metadata != nil {
			return use(current, r.metadata())
		}
		return use(current, job.OnConnect)
	})
}

func (r logoutRetryRepository) WithQRLogoutRoute(ctx context.Context, _ *instance_model.QRLogoutNotification, use func(*instance_model.Instance) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.route != nil {
		if err := r.route(ctx); err != nil {
			return err
		}
	}
	return use(r.instance)
}

func (r logoutRetryRepository) SaveQRLogoutProgress(_ context.Context, _ *instance_model.QRLogoutNotification, progress string) error {
	if r.save == nil {
		return nil
	}
	return r.save(progress)
}

func (r logoutRetryRepository) PinQRLogoutWebhookPayload(_ context.Context, job *instance_model.QRLogoutNotification, payload string, validate func(*instance_model.Instance, *bool) error) (string, bool, error) {
	metadata := job.OnConnect
	if r.metadata != nil {
		metadata = r.metadata()
	}
	if err := validate(r.instance, metadata); err != nil {
		return "", false, err
	}
	if r.pin != nil {
		return r.pin(payload), true, nil
	}
	return payload, true, nil
}

func (r logoutRetryRepository) FinalizeQRLogoutWebhookPayload(_ context.Context, job *instance_model.QRLogoutNotification, _ string, validate func(*instance_model.Instance, *bool) error) error {
	metadata := job.OnConnect
	if r.metadata != nil {
		metadata = r.metadata()
	}
	if err := validate(r.instance, metadata); err != nil {
		return err
	}
	if r.finalize != nil {
		r.finalize()
	}
	return nil
}

func (r logoutRetryRepository) DiscardUnsentQRLogoutWebhookPayload(ctx context.Context, _ *instance_model.QRLogoutNotification, _ string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.discard != nil {
		r.discard()
	}
	return nil
}

func (r logoutRetryRepository) CompleteQRLogoutNotification(ctx context.Context, job *instance_model.QRLogoutNotification, check func(*instance_model.Instance) error) error {
	if err := r.WithQRLogoutRoute(ctx, job, check); err != nil {
		return err
	}
	r.complete()
	return nil
}

type timeoutLogoutWebhook struct{ producer_interfaces.Producer }

type redirectLogoutWebhook struct {
	producer_interfaces.Producer
	destinations []string
	deliver      func([]byte, string, func(func() error) error) error
}

func (w redirectLogoutWebhook) HistoryDestinations(endpoint string) []string {
	if len(w.destinations) == 1 && w.destinations[0] == endpoint {
		return []string{endpoint}
	}
	return append(append([]string(nil), w.destinations...), endpoint)
}

func (w redirectLogoutWebhook) DeliverLogoutWithRequestFence(_ context.Context, payload []byte, _, key string, authorize func(bool, func() error) error) error {
	return w.deliver(payload, key, func(send func() error) error { return authorize(true, send) })
}

func TestLogoutRefreshesMetadataThatArrivesDuringTLSHandshake(t *testing.T) {
	known := true
	var metadataAvailable atomic.Bool
	bodies := make(chan string, 2)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "read body", http.StatusBadRequest)
			return
		}
		bodies <- string(body)
		w.WriteHeader(http.StatusNoContent)
	}))
	server.TLS = &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
		metadataAvailable.Store(true)
		return nil, nil
	}}
	server.StartTLS()
	defer server.Close()
	transport := http.DefaultTransport
	http.DefaultTransport = server.Client().Transport
	defer func() { http.DefaultTransport = transport }()

	repo := logoutRetryRepository{
		job:      &instance_model.QRLogoutNotification{NotificationConfirmedDestinations: "{}"},
		instance: &instance_model.Instance{Events: "CONNECTION", Webhook: server.URL},
		metadata: func() *bool {
			if metadataAvailable.Load() {
				return &known
			}
			return nil
		},
		complete: func() {},
	}
	w := &whatsmeowService{
		config: &config.Config{}, instanceRepository: repo,
		webhookProducer: webhook_producer.NewWebhookProducer("", nil),
	}
	if _, err := w.deliverNextQRLogout(t.Context(), receiptTestOwner); err != nil {
		t.Fatal(err)
	}
	if len(bodies) != 1 {
		t.Fatalf("expected one POST, got %d", len(bodies))
	}
	if body := <-bodies; !strings.Contains(body, `"OnConnect":true`) {
		t.Fatalf("POST omitted metadata from the TLS handshake: %s", body)
	}
}

func TestLogoutKeepsPayloadAfterFirstRedirectedWrite(t *testing.T) {
	known := true
	posted := false
	var bodies []string
	repo := logoutRetryRepository{
		job:      &instance_model.QRLogoutNotification{NotificationConfirmedDestinations: "{}"},
		instance: &instance_model.Instance{Events: "CONNECTION", Webhook: "https://example.invalid/logout"},
		metadata: func() *bool {
			if posted {
				return &known
			}
			return nil
		},
		complete: func() {},
	}
	w := &whatsmeowService{
		config: &config.Config{}, instanceRepository: repo,
		webhookProducer: redirectLogoutWebhook{deliver: func(payload []byte, _ string, authorize func(func() error) error) error {
			write := func() error {
				bodies = append(bodies, string(payload))
				posted = true
				return nil
			}
			if err := authorize(write); err != nil {
				return err
			}
			return authorize(write)
		}},
	}
	if _, err := w.deliverNextQRLogout(t.Context(), receiptTestOwner); err != nil {
		t.Fatal(err)
	}
	if len(bodies) != 2 || bodies[0] != bodies[1] {
		t.Fatalf("redirect changed or retried the original payload: %q", bodies)
	}
}

func TestLogoutWebhookRetryKeepsKeyWhenRedirectIsBypassed(t *testing.T) {
	type delivery struct{ key, body string }
	received := make(chan delivery, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/old" {
			http.Redirect(w, r, "/receive", http.StatusTemporaryRedirect)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, "read body", http.StatusBadRequest)
			return
		}
		first := len(received) == 0
		received <- delivery{r.Header.Get("Idempotency-Key"), string(body)}
		if first {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else {
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer server.Close()
	stored := ""
	repo := logoutRetryRepository{
		job:      &instance_model.QRLogoutNotification{NotificationConfirmedDestinations: "{}"},
		instance: &instance_model.Instance{Events: "CONNECTION", Webhook: server.URL + "/old"},
		pin: func(body string) string {
			stored = body
			return body
		},
		complete: func() {},
	}
	w := &whatsmeowService{config: &config.Config{}, instanceRepository: repo, webhookProducer: webhook_producer.NewWebhookProducer("", nil)}
	if _, err := w.deliverNextQRLogout(t.Context(), receiptTestOwner); err == nil || len(received) != 1 {
		t.Fatalf("first attempt did not reach the redirected receiver: %v", err)
	}
	repo.job.WebhookPayload = stored
	repo.instance.Webhook = server.URL + "/receive"
	known := true
	repo.job.OnConnect = &known
	if _, err := w.deliverNextQRLogout(t.Context(), receiptTestOwner); err != nil {
		t.Fatal(err)
	}
	if len(received) != 2 {
		t.Fatalf("received %d posts", len(received))
	}
	if first, second := <-received, <-received; first.key == "" || first != second {
		t.Fatal("direct retry changed the previous redirect's key or body")
	}
}

func TestLogoutWebhookRefreshesBodyAfterRouteRejectedBeforeWrite(t *testing.T) {
	t.Run("route rejected", func(t *testing.T) { checkLogoutWebhookRefreshAfterRouteRejection(t, false) })
	t.Run("route timed out", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) { checkLogoutWebhookRefreshAfterRouteRejection(t, true) })
	})
}

func checkLogoutWebhookRefreshAfterRouteRejection(t *testing.T, timeOut bool) {
	t.Helper()
	stored := ""
	rejected := errors.New("route validation stopped the first POST")
	block := true
	var sent []byte
	repo := logoutRetryRepository{
		job:      &instance_model.QRLogoutNotification{NotificationConfirmedDestinations: "{}"},
		instance: &instance_model.Instance{Events: "CONNECTION", Webhook: "https://example.invalid/logout"},
		pin: func(body string) string {
			stored = body
			return body
		},
		discard: func() { stored = "" },
		route: func(ctx context.Context) error {
			if block && stored != "" {
				if timeOut {
					<-ctx.Done()
				}
				return rejected
			}
			return nil
		},
		complete: func() {},
	}
	w := &whatsmeowService{config: &config.Config{}, instanceRepository: repo,
		webhookProducer: redirectLogoutWebhook{deliver: func(payload []byte, _ string, authorize func(func() error) error) error {
			return authorize(func() error { sent = payload; return nil })
		}},
	}
	if _, err := w.deliverNextQRLogout(t.Context(), receiptTestOwner); !errors.Is(err, rejected) || sent != nil || stored != "" {
		t.Fatalf("unsent snapshot was retained after failed routing: err=%v", err)
	}
	block = false
	known := true
	repo.job.OnConnect = &known
	if _, err := w.deliverNextQRLogout(t.Context(), receiptTestOwner); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(sent), `"OnConnect":true`) {
		t.Fatal("the first write did not use the metadata available on retry")
	}
}

func TestLogoutWebhookRefreshesMetadataBetweenPinAndFirstWrite(t *testing.T) {
	t.Run("after pin", func(t *testing.T) { checkLogoutMetadataBeforeFirstWrite(t, false) })
	t.Run("after finalization", func(t *testing.T) { checkLogoutMetadataBeforeFirstWrite(t, true) })
}

func checkLogoutMetadataBeforeFirstWrite(t *testing.T, afterFinalization bool) {
	t.Helper()
	metadataAvailable := false
	known := true
	var sent [][]byte
	repo := logoutRetryRepository{
		job:      &instance_model.QRLogoutNotification{NotificationConfirmedDestinations: "{}"},
		instance: &instance_model.Instance{Events: "CONNECTION", Webhook: "https://example.invalid/logout"},
		pin: func(body string) string {
			if !afterFinalization {
				metadataAvailable = true
			}
			return body
		},
		finalize: func() { metadataAvailable = true },
		metadata: func() *bool {
			if metadataAvailable {
				return &known
			}
			return nil
		},
		complete: func() {},
	}
	w := &whatsmeowService{config: &config.Config{}, instanceRepository: repo,
		webhookProducer: redirectLogoutWebhook{deliver: func(payload []byte, _ string, authorize func(func() error) error) error {
			return authorize(func() error { sent = append(sent, payload); return nil })
		}},
	}
	if _, err := w.deliverNextQRLogout(t.Context(), receiptTestOwner); err != nil {
		t.Fatal(err)
	}
	if len(sent) != 1 || !strings.Contains(string(sent[0]), `"OnConnect":true`) {
		t.Fatalf("first POST omitted metadata that became available after pinning: %q", sent)
	}
}

func TestLogoutWebhookRetriesReusePersistedBody(t *testing.T) {
	known := true
	lostResponse := errors.New("receiver accepted the request but the response was lost")
	var firstKey, firstBody string
	var fences atomic.Int32
	stored := ""
	repo := logoutRetryRepository{
		job:      &instance_model.QRLogoutNotification{NotificationConfirmedDestinations: "{}"},
		instance: &instance_model.Instance{Events: "CONNECTION", Webhook: "https://example.invalid/logout"},
		metadata: func() *bool {
			if firstKey != "" {
				t.Error("retry with a pinned body consulted intent metadata")
				return &known
			}
			return nil
		},
		pin: func(payload string) string {
			if fences.Load() != 0 {
				t.Error("payload pinning requires a second connection while the route fence is held")
			}
			if stored == "" {
				stored = payload
			}
			return stored
		},
		fences:   &fences,
		complete: func() {},
	}
	w := &whatsmeowService{config: &config.Config{}, instanceRepository: repo,
		webhookProducer: redirectLogoutWebhook{deliver: func(payload []byte, key string, authorize func(func() error) error) error {
			return authorize(func() error {
				if firstKey == "" {
					firstKey, firstBody = key, string(payload)
					return lostResponse
				}
				if key != firstKey || string(payload) != firstBody {
					return errors.New("receiver got a different key or body on retry")
				}
				return nil
			})
		}},
	}
	if _, err := w.deliverNextQRLogout(t.Context(), receiptTestOwner); !errors.Is(err, lostResponse) {
		t.Fatalf("first claim: %v", err)
	}
	repo.job.WebhookPayload = stored
	repo.instance.Webhook = "https://example.invalid:443/logout"
	if _, err := w.deliverNextQRLogout(t.Context(), receiptTestOwner); err != nil {
		t.Fatalf("next claim: %v", err)
	}
}

func TestLogoutWebhookDestinationsShareKeyAndBody(t *testing.T) {
	known := true
	var keys, bodies []string
	repo := logoutRetryRepository{
		job:      &instance_model.QRLogoutNotification{NotificationConfirmedDestinations: "{}"},
		instance: &instance_model.Instance{Events: "CONNECTION", Webhook: "https://example.invalid/local"},
		metadata: func() *bool {
			if len(keys) > 0 {
				return &known
			}
			return nil
		},
		complete: func() {},
	}
	w := &whatsmeowService{
		config: &config.Config{}, instanceRepository: repo,
		webhookProducer: redirectLogoutWebhook{
			destinations: []string{"https://example.invalid/global"},
			deliver: func(payload []byte, key string, authorize func(func() error) error) error {
				return authorize(func() error {
					keys = append(keys, key)
					bodies = append(bodies, string(payload))
					return nil
				})
			},
		},
	}
	if _, err := w.deliverNextQRLogout(t.Context(), receiptTestOwner); err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 || keys[0] != keys[1] || bodies[0] != bodies[1] {
		t.Fatalf("webhooks did not share the original key and body: keys=%q bodies=%q", keys, bodies)
	}
}

func TestLogoutRebuildsThePayloadWhenMetadataArrivesBeforeSend(t *testing.T) {
	known := true
	reads := 0
	delivered := 0
	job := &instance_model.QRLogoutNotification{NotificationConfirmedDestinations: "{}"}
	repo := logoutRetryRepository{
		instance: &instance_model.Instance{Events: "CONNECTION", RabbitmqEnable: "enabled"},
		metadata: func() *bool {
			reads++
			if reads == 1 {
				return nil
			}
			return &known
		},
		complete: func() {},
	}
	worker := &whatsmeowService{
		instanceRepository: repo, config: &config.Config{},
		rabbitmqProducer: logoutFixtureBroker{publish: func(context.Context, string, string) error {
			delivered++
			return nil
		}},
	}
	if err := worker.deliverQRLogout(t.Context(), job); err != nil || delivered != 1 || reads != 3 {
		t.Fatalf("the corrected payload was not dispatched: delivered=%d, metadata reads=%d, err=%v", delivered, reads, err)
	}
}

func TestLogoutSavesAcceptedDestinationsBeforeRetryingMetadata(t *testing.T) {
	known := true
	reads, saves := 0, 0
	first, second := 0, 0
	job := &instance_model.QRLogoutNotification{NotificationConfirmedDestinations: "{}"}
	repo := logoutRetryRepository{
		instance: &instance_model.Instance{Events: "CONNECTION", RabbitmqEnable: "enabled", NatsEnable: "enabled"},
		metadata: func() *bool {
			reads++
			if reads <= 2 {
				return nil
			}
			return &known
		},
		save: func(string) error {
			saves++
			if saves == 1 {
				return errors.New("temporary progress write failure")
			}
			return nil
		},
		complete: func() {},
	}
	worker := &whatsmeowService{
		instanceRepository: repo, config: &config.Config{},
		rabbitmqProducer: logoutFixtureBroker{publish: func(context.Context, string, string) error {
			first++
			return nil
		}},
		natsProducer: logoutFixtureBroker{publish: func(context.Context, string, string) error {
			second++
			return nil
		}},
	}
	repo.job = job
	worker.instanceRepository = repo
	if claimed, err := worker.deliverNextQRLogout(t.Context(), "test-host"); !claimed || err != nil || first != 1 || second != 1 || saves != 3 {
		t.Fatalf("the same claim did not resume with the remaining destination: first=%d second=%d saves=%d err=%v", first, second, saves, err)
	}
}

func TestLogoutRetriesUnsavedProgressAfterRebuilding(t *testing.T) {
	known := true
	reads, saves, first := 0, 0, 0
	remainingErr := errors.New("fixture remaining destination unavailable")
	var persisted string
	repo := logoutRetryRepository{
		job:      &instance_model.QRLogoutNotification{NotificationConfirmedDestinations: "{}"},
		instance: &instance_model.Instance{Events: "CONNECTION", RabbitmqEnable: "enabled", NatsEnable: "enabled"},
		metadata: func() *bool {
			reads++
			if reads <= 2 {
				return nil
			}
			return &known
		},
		save: func(progress string) error {
			saves++
			if saves <= 2 {
				return errors.New("fixture progress write unavailable")
			}
			persisted = progress
			return nil
		},
		complete: func() { t.Fatal("a failed delivery was marked complete") },
	}
	worker := &whatsmeowService{
		instanceRepository: repo, config: &config.Config{},
		rabbitmqProducer: logoutFixtureBroker{publish: func(context.Context, string, string) error {
			first++
			return nil
		}},
		natsProducer: logoutFixtureBroker{publish: func(context.Context, string, string) error { return remainingErr }},
	}
	if claimed, err := worker.deliverNextQRLogout(t.Context(), "test-host"); !claimed || !errors.Is(err, remainingErr) {
		t.Fatalf("the rebuilt delivery did not reach the remaining destination: %v", err)
	}
	var confirmed map[string]bool
	if err := json.Unmarshal([]byte(persisted), &confirmed); err != nil || len(confirmed) != 1 || first != 1 || saves != 3 {
		t.Fatalf("accepted destination was not saved after rebuilding: first=%d saves=%d err=%v", first, saves, err)
	}
}

func (timeoutLogoutWebhook) HistoryDestinations(local string) []string {
	return []string{"https://global.fixture.invalid", local}
}

func (timeoutLogoutWebhook) DeliverLogoutWithRequestFence(ctx context.Context, _ []byte, _, _ string, authorize func(bool, func() error) error) error {
	return authorize(true, func() error {
		<-ctx.Done()
		return ctx.Err()
	})
}

func TestLogoutReachesLastDestinationAfterEarlierTimeouts(t *testing.T) {
	t.Run("original payload", func(t *testing.T) { checkLogoutReachesLastDestination(t, false) })
	t.Run("metadata arrives before last destination", func(t *testing.T) { checkLogoutReachesLastDestination(t, true) })
}

func TestLogoutHonorsTrueForInstanceBrokerDestinations(t *testing.T) {
	delivered := map[string]bool{}
	broker := func(name string) logoutFixtureBroker {
		return logoutFixtureBroker{publish: func(_ context.Context, subject, _ string) error {
			if subject != "fixture.loggedout" {
				t.Fatalf("wrong instance subject %q", subject)
			}
			delivered[name] = true
			return nil
		}}
	}
	w := &whatsmeowService{config: &config.Config{}, rabbitmqProducer: broker("rabbitmq"), natsProducer: broker("nats")}
	instance := &instance_model.Instance{Id: "fixture", Events: "CONNECTION", RabbitmqEnable: "true", NatsEnable: "true"}
	for _, destination := range w.logoutDestinations(instance) {
		if err := destination.send(t.Context(), nil, "logout", func(_ bool, publish func() error) error { return publish() }); err != nil {
			t.Fatal(err)
		}
	}
	if !delivered["rabbitmq"] || !delivered["nats"] {
		t.Fatal("logout skipped a broker enabled with true")
	}
}

func checkLogoutReachesLastDestination(t *testing.T, refreshMetadata bool) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		instanceID := uuid.New()
		cfg := &config.Config{
			LogDirectory: t.TempDir(), AmqpGlobalEnabled: true, NatsGlobalEnabled: true,
			AmqpGlobalEvents: []string{"CONNECTION"}, NatsGlobalEvents: []string{"CONNECTION"},
		}
		inst := &instance_model.Instance{
			Id: instanceID.String(), Events: "CONNECTION", Webhook: "https://local.fixture.invalid",
			RabbitmqEnable: "enabled", NatsEnable: "enabled", WebSocketEnable: "enabled",
		}
		repo := logoutRetryRepository{instance: inst, job: &instance_model.QRLogoutNotification{
			QRHistoryRevocation:               instance_model.QRHistoryRevocation{InstanceID: instanceID},
			NotificationConfirmedDestinations: "{}",
		}}
		if refreshMetadata {
			reads := 0
			known := true
			repo.metadata = func() *bool {
				reads++
				if reads <= maxLogoutDestinations {
					return nil
				}
				if reads == maxLogoutDestinations+1 {
					time.Sleep(3 * time.Second)
				}
				return &known
			}
		}
		slow := logoutFixtureBroker{publish: func(ctx context.Context, _, _ string) error {
			<-ctx.Done()
			return ctx.Err()
		}}
		delivered := false
		w := &whatsmeowService{
			instanceRepository: repo, config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
			rabbitmqProducer: slow, websocketProducer: slow, webhookProducer: timeoutLogoutWebhook{},
			natsProducer: logoutFixtureBroker{publish: func(ctx context.Context, subject, key string) error {
				if subject != "loggedout" {
					return slow.publish(ctx, subject, key)
				}
				if err := ctx.Err(); err != nil {
					return err
				}
				delivered = true
				return nil
			}},
		}
		if _, err := w.deliverNextQRLogout(t.Context(), receiptTestOwner); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("the timed-out destinations were treated as confirmed: %v", err)
		}
		if !delivered {
			t.Fatal("the healthy last destination was starved by earlier timeouts")
		}
	})
}

type logoutDrainRepository struct {
	instance_repository.InstanceRepository
	jobs      chan *instance_model.QRLogoutNotification
	completed chan uuid.UUID
	slow      uuid.UUID
}

func (r logoutDrainRepository) PromoteQRLogoutIntent(context.Context, string, *instance_repository.QRLogoutIntentCursor) (bool, error) {
	return false, nil
}

func (r logoutDrainRepository) PendingQRLogoutFallbacks(context.Context, string) ([]instance_model.QRLogoutFallback, error) {
	return nil, nil
}

func (r logoutDrainRepository) ClaimQRLogoutNotification(context.Context, string, time.Duration) (*instance_model.QRLogoutNotification, error) {
	select {
	case job := <-r.jobs:
		return job, nil
	default:
		return nil, nil
	}
}

func (r logoutDrainRepository) WithQRLogoutAssignment(ctx context.Context, job *instance_model.QRLogoutNotification, use func(*instance_model.Instance, *bool) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	instance := &instance_model.Instance{Id: job.InstanceID.String(), Events: "MESSAGE"}
	if job.InstanceID == r.slow {
		instance.Events = "CONNECTION"
		instance.RabbitmqEnable = "enabled"
	}
	return use(instance, job.OnConnect)
}

func (r logoutDrainRepository) SaveQRLogoutProgress(ctx context.Context, _ *instance_model.QRLogoutNotification, _ string) error {
	return ctx.Err()
}

func (r logoutDrainRepository) CompleteQRLogoutNotification(ctx context.Context, job *instance_model.QRLogoutNotification, check func(*instance_model.Instance) error) error {
	if err := r.WithQRLogoutAssignment(ctx, job, func(instance *instance_model.Instance, _ *bool) error { return check(instance) }); err != nil {
		return err
	}
	r.completed <- job.InstanceID
	return nil
}

func TestLogoutWorkersDrainWithoutWaitingForSlowJob(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		const total = 8
		repo := logoutDrainRepository{
			jobs:      make(chan *instance_model.QRLogoutNotification, total),
			completed: make(chan uuid.UUID, total),
			slow:      uuid.New(),
		}
		for n := range total {
			id := uuid.New()
			if n == 0 {
				id = repo.slow
			}
			repo.jobs <- &instance_model.QRLogoutNotification{
				QRHistoryRevocation:               instance_model.QRHistoryRevocation{InstanceID: id},
				NotificationConfirmedDestinations: "{}",
			}
		}
		cfg := &config.Config{LogDirectory: t.TempDir()}
		entered := make(chan struct{})
		w := &whatsmeowService{
			instanceRepository: repo, config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
			rabbitmqProducer: logoutFixtureBroker{publish: func(ctx context.Context, _, _ string) error {
				close(entered)
				<-ctx.Done()
				return ctx.Err()
			}},
		}
		go w.resumeQRLogoutNotifications(ctx, receiptTestOwner)
		<-entered
		synctest.Wait()
		if got := len(repo.completed); got != total-1 {
			t.Fatalf("completed %d healthy jobs before the first poll, want %d", got, total-1)
		}
	})
}

func TestLogoutRecoveryCompletesInFlightNoticeWhenAuthReturns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stopClaims, entered, accepted, done := make(chan struct{}), make(chan struct{}), make(chan struct{}), make(chan struct{})
		repo := logoutDrainRepository{
			jobs: make(chan *instance_model.QRLogoutNotification, 1), completed: make(chan uuid.UUID, 1), slow: uuid.New(),
		}
		repo.jobs <- &instance_model.QRLogoutNotification{
			QRHistoryRevocation:               instance_model.QRHistoryRevocation{InstanceID: repo.slow},
			NotificationConfirmedDestinations: "{}",
		}
		cfg := &config.Config{ClientName: receiptTestOwner, LogDirectory: t.TempDir()}
		broker := logoutFixtureBroker{publish: func(ctx context.Context, _, _ string) error {
			close(entered)
			select {
			case <-accepted:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}}
		go func() {
			RecoverQRLogoutNotifications(t.Context(), stopClaims, cfg, repo, broker, nil, nil, nil, logger_wrapper.NewLoggerManager(cfg))
			close(done)
		}()
		<-entered
		close(stopClaims)
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("the handoff stopped an authorized send before its confirmation")
		default:
		}
		close(accepted)
		<-done
		select {
		case completed := <-repo.completed:
			if completed != repo.slow {
				t.Fatal("the handoff completed a different notification")
			}
		default:
			t.Fatal("the authorized send did not persist its completion")
		}
	})
}

func TestLogoutContinuesAfterProgressWriteFailure(t *testing.T) {
	for _, persistentlyUnavailable := range []bool{false, true} {
		testCase := "transient"
		if persistentlyUnavailable {
			testCase = "persistent"
		}
		t.Run(testCase, func(t *testing.T) {
			instanceID := uuid.New()
			failure := errors.New("fixture progress database unavailable")
			saves, confirmed, deliveries := 0, 0, 0
			completed := false
			repo := logoutRetryRepository{
				instance: &instance_model.Instance{
					Id: instanceID.String(), Events: "CONNECTION", RabbitmqEnable: "enabled", NatsEnable: "enabled",
				},
				job: &instance_model.QRLogoutNotification{
					QRHistoryRevocation:               instance_model.QRHistoryRevocation{InstanceID: instanceID},
					NotificationConfirmedDestinations: "{}",
				},
				save: func(progress string) error {
					saves++
					if saves == 1 || persistentlyUnavailable {
						return failure
					}
					var values map[string]bool
					if err := json.Unmarshal([]byte(progress), &values); err != nil {
						return err
					}
					confirmed = len(values)
					return nil
				},
				complete: func() { completed = true },
			}
			cfg := &config.Config{LogDirectory: t.TempDir()}
			publish := logoutFixtureBroker{publish: func(context.Context, string, string) error {
				deliveries++
				return nil
			}}
			w := &whatsmeowService{instanceRepository: repo, config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
				rabbitmqProducer: publish, natsProducer: publish,
			}
			_, err := w.deliverNextQRLogout(t.Context(), receiptTestOwner)
			if deliveries != 2 {
				t.Fatalf("the progress database prevented the second delivery: %v", err)
			}
			if persistentlyUnavailable {
				if !errors.Is(err, failure) || completed || saves != 3 {
					t.Fatalf("an unsaved notification was acknowledged or not retried: %v", err)
				}
			} else if err != nil || !completed || confirmed != 2 {
				t.Fatalf("progress retry did not retain both confirmations: %v", err)
			}
		})
	}
}
