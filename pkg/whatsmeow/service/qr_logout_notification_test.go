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
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	producer_interfaces "github.com/evolution-foundation/evolution-go/pkg/events/interfaces"
	webhook_producer "github.com/evolution-foundation/evolution-go/pkg/events/webhook"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/google/uuid"
	"github.com/patrickmn/go-cache"
	"go.mau.fi/whatsmeow/types/events"
)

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
	pin      func(string, string) string
	discard  func(string)
	alias    func(string, string) error
	route    func(context.Context) error
	fences   *atomic.Int32
	complete func()
}

func (r logoutRetryRepository) ClaimQRLogoutNotification(_ context.Context, _ string, _ time.Duration) (*instance_model.QRLogoutNotification, error) {
	return r.job, nil
}

func (r logoutRetryRepository) WithQRLogoutAssignment(ctx context.Context, job *instance_model.QRLogoutNotification, use func(*instance_model.Instance, *bool) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.fences != nil {
		r.fences.Add(1)
		defer r.fences.Add(-1)
	}
	if r.metadata != nil {
		return use(r.instance, r.metadata())
	}
	return use(r.instance, job.OnConnect)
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

func (r logoutRetryRepository) PinQRLogoutWebhookPayload(_ context.Context, job *instance_model.QRLogoutNotification, key, payload string, validate func(*instance_model.Instance, *bool) error) (string, bool, error) {
	metadata := job.OnConnect
	if r.metadata != nil {
		metadata = r.metadata()
	}
	if err := validate(r.instance, metadata); err != nil {
		return "", false, err
	}
	if r.pin != nil {
		return r.pin(key, payload), true, nil
	}
	return payload, true, nil
}

func (r logoutRetryRepository) DiscardUnsentQRLogoutWebhookPayload(ctx context.Context, _ *instance_model.QRLogoutNotification, key, _ string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.discard != nil {
		r.discard(key)
	}
	return nil
}

func (r logoutRetryRepository) SaveQRLogoutWebhookAlias(_ context.Context, _ *instance_model.QRLogoutNotification, alias, key string) error {
	return r.alias(alias, key)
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

func (w redirectLogoutWebhook) DeliverLogoutWithRequestFence(_ context.Context, payload []byte, _, key string, authorize func(bool, func() error) error, _ ...func(string) error) error {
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

func TestLogoutWebhookDestinationsUseDistinctStableKeys(t *testing.T) {
	t.Run("destination keys", func(t *testing.T) { checkLogoutWebhookKeys(t, true) })
	t.Run("legacy shared key", func(t *testing.T) { checkLogoutWebhookKeys(t, false) })
}

func TestLogoutWebhookEndpointUsesTheRequestTarget(t *testing.T) {
	for _, endpoint := range []string{
		"https://example.invalid", "https://example.invalid/", "https://EXAMPLE.invalid:443/#local-fragment", "https://example.invalid:/",
	} {
		if got := logoutWebhookEndpoint(endpoint); got != "https://example.invalid/" {
			t.Errorf("endpoint %q normalized to %q", endpoint, got)
		}
	}
	if logoutWebhookEndpoint("https://bücher.example/logout") != logoutWebhookEndpoint("https://xn--bcher-kva.example/logout") {
		t.Fatal("Unicode and ASCII spellings of the same hostname produced different key inputs")
	}
	if logoutWebhookKey("https://user:old@example.invalid/receive") != logoutWebhookKey("https://user:new@example.invalid/receive") ||
		logoutWebhookKey("https://user:old@example.invalid/receive") == logoutWebhookKey("https://other:old@example.invalid/receive") {
		t.Fatal("webhook key did not preserve the account independently of its password")
	}
	for _, endpoint := range []string{
		"https://example.invalid:8443/", "https://example.invalid/another-route", "https://example.invalid/?route=x",
	} {
		if got := logoutWebhookEndpoint(endpoint); got != endpoint {
			t.Errorf("distinct endpoint %q normalized to %q", endpoint, got)
		}
	}
}

func TestLogoutWebhookRetryKeepsKeyWhenRedirectIsBypassed(t *testing.T) {
	t.Run("single route", func(t *testing.T) { checkLogoutWebhookRedirectRetry(t, false, false) })
	t.Run("competing global route", func(t *testing.T) { checkLogoutWebhookRedirectRetry(t, true, false) })
	t.Run("both routes merge at the global redirect target", func(t *testing.T) { checkLogoutWebhookRedirectRetry(t, true, true) })
}

func checkLogoutWebhookRedirectRetry(t *testing.T, withGlobal, mergeGlobal bool) {
	t.Helper()
	type delivery struct{ key, body string }
	received := make(chan delivery, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if mergeGlobal && r.URL.Path == "/old" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if r.URL.Path == "/old" || r.URL.Path == "/global" {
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
	stored := map[string]string{}
	repo := logoutRetryRepository{
		job:      &instance_model.QRLogoutNotification{NotificationConfirmedDestinations: "{}", UseDestinationWebhookKeys: true},
		instance: &instance_model.Instance{Events: "CONNECTION", Webhook: server.URL + "/old"},
		pin: func(key, body string) string {
			stored[key] = body
			return body
		},
		alias: func(alias, key string) error {
			stored[alias] = key
			if withGlobal && !mergeGlobal && strings.HasPrefix(alias, "redirect:global:") {
				return errors.New("global route failed after recording the alias and before following the redirect")
			}
			return nil
		},
		complete: func() {},
	}
	var global string
	if withGlobal {
		global = server.URL + "/global"
	}
	w := &whatsmeowService{config: &config.Config{WebhookUrl: global}, instanceRepository: repo, webhookProducer: webhook_producer.NewWebhookProducer(global, nil)}
	if _, err := w.deliverNextQRLogout(t.Context(), receiptTestOwner); err == nil || len(received) != 1 {
		t.Fatalf("first attempt did not reach the redirected receiver: %v", err)
	}
	saved, err := json.Marshal(stored)
	if err != nil {
		t.Fatal(err)
	}
	repo.job.WebhookPayloads = string(saved)
	repo.instance.Webhook = server.URL + "/receive"
	w.config.WebhookUrl = ""
	if mergeGlobal {
		w.config.WebhookUrl = repo.instance.Webhook
	}
	w.webhookProducer = webhook_producer.NewWebhookProducer(w.config.WebhookUrl, nil)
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
	stored := map[string]string{}
	rejected := errors.New("route validation stopped the first POST")
	block := true
	var sent []byte
	repo := logoutRetryRepository{
		job:      &instance_model.QRLogoutNotification{NotificationConfirmedDestinations: "{}", UseDestinationWebhookKeys: true},
		instance: &instance_model.Instance{Events: "CONNECTION", Webhook: "https://example.invalid/logout"},
		pin: func(key, body string) string {
			stored[key] = body
			return body
		},
		discard: func(key string) { delete(stored, key) },
		route: func(ctx context.Context) error {
			if block {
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
	if _, err := w.deliverNextQRLogout(t.Context(), receiptTestOwner); !errors.Is(err, rejected) || sent != nil || len(stored) != 0 {
		t.Fatalf("unsent snapshot was retained after failed routing: err=%v, snapshots=%d", err, len(stored))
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

func TestLogoutWebhookRetriesReusePersistedBody(t *testing.T) {
	for _, mode := range []struct {
		name            string
		destinationKeys bool
	}{{"legacy", false}, {"destination keys", true}} {
		t.Run(mode.name, func(t *testing.T) {
			known := true
			lostResponse := errors.New("receiver accepted the request but the response was lost")
			var firstKey, firstBody string
			var fences atomic.Int32
			stored := map[string]string{}
			repo := logoutRetryRepository{
				job:      &instance_model.QRLogoutNotification{NotificationConfirmedDestinations: "{}", UseDestinationWebhookKeys: mode.destinationKeys},
				instance: &instance_model.Instance{Events: "CONNECTION", Webhook: "https://example.invalid/logout"},
				metadata: func() *bool {
					if firstKey != "" {
						t.Error("retry with a pinned body consulted intent metadata")
						return &known
					}
					return nil
				},
				pin: func(key, payload string) string {
					if fences.Load() != 0 {
						t.Error("payload pinning requires a second connection while the route fence is held")
					}
					if stored[key] == "" {
						stored[key] = payload
					}
					return stored[key]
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
			saved, err := json.Marshal(stored)
			if err != nil {
				t.Fatal(err)
			}
			repo.job.WebhookPayloads = string(saved)
			repo.instance.Webhook = "https://example.invalid:443/logout"
			if _, err := w.deliverNextQRLogout(t.Context(), receiptTestOwner); err != nil {
				t.Fatalf("next claim: %v", err)
			}
		})
	}
}

func checkLogoutWebhookKeys(t *testing.T, destinationKeys bool) {
	t.Helper()
	known := true
	var keys, bodies []string
	repo := logoutRetryRepository{
		job:      &instance_model.QRLogoutNotification{NotificationConfirmedDestinations: "{}", UseDestinationWebhookKeys: destinationKeys},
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
	if !destinationKeys {
		if len(keys) != 2 || keys[0] != keys[1] || bodies[0] != bodies[1] {
			t.Fatalf("legacy webhooks sent different payloads under the same key: keys=%q bodies=%q", keys, bodies)
		}
		return
	}
	repo.job.NotificationConfirmedDestinations = "{}"
	repo.instance.Webhook = "https://example.invalid/global"
	if _, err := w.deliverNextQRLogout(t.Context(), receiptTestOwner); err != nil {
		t.Fatal(err)
	}
	if len(keys) != 3 || keys[0] == keys[1] || keys[0] != keys[2] || bodies[0] == bodies[1] {
		t.Fatalf("webhooks did not keep distinct stable keys for their payloads: keys=%q bodies=%q", keys, bodies)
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

func (timeoutLogoutWebhook) DeliverLogoutWithRequestFence(ctx context.Context, _ []byte, _, _ string, authorize func(bool, func() error) error, _ ...func(string) error) error {
	return authorize(true, func() error {
		<-ctx.Done()
		return ctx.Err()
	})
}

func TestLogoutReachesLastDestinationAfterEarlierTimeouts(t *testing.T) {
	t.Run("original payload", func(t *testing.T) { checkLogoutReachesLastDestination(t, false) })
	t.Run("metadata arrives before last destination", func(t *testing.T) { checkLogoutReachesLastDestination(t, true) })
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
