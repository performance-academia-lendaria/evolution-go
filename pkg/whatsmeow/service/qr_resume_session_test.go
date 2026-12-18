package whatsmeow_service

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"

	"github.com/coder/websocket"
	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"github.com/evolution-foundation/evolution-go/pkg/runtime"
	"github.com/evolution-foundation/evolution-go/pkg/utils"
	"github.com/google/uuid"
	"github.com/patrickmn/go-cache"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/socket"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

type resumeTestRepository struct {
	reconnectTestRepository
	legacyRead       func(*instance_model.Instance, func(*instance_model.Instance) error) error
	markDisconnected func()
	updateConnected  func(bool)
}

func (r *resumeTestRepository) WithQRLegacyDevice(_ context.Context, current *instance_model.Instance, read func(*instance_model.Instance) error) error {
	if r.legacyRead != nil {
		return r.legacyRead(current, read)
	}
	return read(current)
}

func (r *resumeTestRepository) WithQRLegacyAssignment(ctx context.Context, expected *instance_model.Instance, read func(*instance_model.Instance) error) error {
	current, err := r.GetInstanceByIDContext(ctx, expected.Id)
	if err != nil {
		return err
	}
	return read(current)
}

func (r *resumeTestRepository) UpdateDisconnectedContext(context.Context, string, bool) error {
	if r.markDisconnected != nil {
		r.markDisconnected()
	}
	return nil
}

func (r *resumeTestRepository) MarkSavedQRDisconnected(ctx context.Context, id, _, _ string) error {
	return r.UpdateDisconnectedContext(ctx, id, false)
}

func (r *reconnectTestRepository) GetInstanceByIDContext(_ context.Context, id string) (*instance_model.Instance, error) {
	return r.GetInstanceByID(id)
}

type revokedBeforeResumePublication struct {
	*resumeTestRepository
}

func (*revokedBeforeResumePublication) WithQRPromotedDevice(context.Context, *instance_model.Instance, func(*instance_model.Instance) error) error {
	return instance_repository.ErrQRHistoryRevoked
}

func TestSavedSessionPublicationRequalifiesPromotedCredential(t *testing.T) {
	w, _, instance, repo := savedSessionWorker(t, "MESSAGE")
	storeID, generation := uuid.New(), uuid.New()
	fingerprint := "proof"
	instance.QRAuthStoreID = &storeID
	instance.QRAuthGeneration = &generation
	instance.QRCredentialFingerprint = &fingerprint
	w.instanceRepository = &revokedBeforeResumePublication{repo}

	published := w.publishSavedQRSession(t.Context(), instance, nil, func(*instance_model.Instance) bool {
		t.Error("a revoked credential reached socket publication")
		return true
	})
	if published {
		t.Fatal("a revoked credential must not be published")
	}
}

type rotatedBeforeResumePublication struct {
	*resumeTestRepository
}

func (*rotatedBeforeResumePublication) WithQRLegacyDevice(_ context.Context, expected *instance_model.Instance, read func(*instance_model.Instance) error) error {
	current := *expected
	current.Proxy = `{"required":true,"host":"other.example.test","port":"8080"}`
	return read(&current)
}

func TestSavedSessionPublicationUsesLockedLegacyRouting(t *testing.T) {
	w, _, instance, repo := savedSessionWorker(t, "MESSAGE")
	w.instanceRepository = &rotatedBeforeResumePublication{repo}
	if w.publishSavedQRSession(t.Context(), instance, nil, func(current *instance_model.Instance) bool {
		return sameSavedQRRouting(current, instance)
	}) {
		t.Fatal("the proxy rotated before the repository locked the assignment")
	}
}

func TestSavedSessionPublishesLatestAdvancedSettings(t *testing.T) {
	w, run, instance, repo := savedSessionWorker(t, "MESSAGE")
	w.killChannel = new(runtime_registry.Map[chan bool])
	run.data = &ClientData{Instance: instance, resumeJID: instance.Jid, resumeWithMessages: true,
		resumeCredentialFingerprint: qrauth.Fingerprint(run.socket.Load().Store)}
	run.resumeBinding.Store(run.data.savedQRBinding())
	var reads int
	repo.legacyRead = func(expected *instance_model.Instance, read func(*instance_model.Instance) error) error {
		reads++
		current := *expected
		current.IgnoreGroups = true
		err := read(&current)
		if reads == 2 {
			// The publication callback has run, but the socket has not dialed.
			run.cancel()
			published := w.myClientPointer.Get(instance.Id)
			if published == nil || !published.Instance.IgnoreGroups {
				t.Error("the resumed client did not use the settings read under the assignment lock")
			}
		}
		return err
	}
	w.runClient(run.data, run)
	if reads != 2 {
		t.Fatalf("expected credential read and publication check, got %d reads", reads)
	}
}

type renewedBeforeReceiptRead struct {
	*resumeTestRepository
}

func (*renewedBeforeReceiptRead) WithQRPromotedDevice(_ context.Context, expected *instance_model.Instance, read func(*instance_model.Instance) error) error {
	locked := *expected
	locked.Webhook = "https://receiver.example.test/new-authorization"
	return read(&locked)
}

func TestCheckQRSessionRejectsRouteChangeInLockedPromotedAssignment(t *testing.T) {
	w, _, instance, repo := savedSessionWorker(t, "MESSAGE")
	instance.Id = uuid.NewString()
	storeID, generation, fingerprint := uuid.New(), uuid.New(), "fixture-proof"
	instance.QRAuthStoreID, instance.QRAuthGeneration, instance.QRCredentialFingerprint = &storeID, &generation, &fingerprint
	w.deviceStore.receipt = w.deviceStore.store
	w.instanceRepository = &renewedBeforeReceiptRead{repo}
	_, err := w.CheckQRSession(t.Context(), instance.Id, qrResumeTarget(instance.Jid, instance.Webhook), "")
	if !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("the saved callback changed before the receipt device read: %v", err)
	}
}

func TestResumeQRSessionRefusesRevocationAndDifferentIdentity(t *testing.T) {
	readyForReconnectTest(t)
	const jid = "15550001838:2@s.whatsapp.net"
	const callback = "https://example.test/whatsapp/webhook"
	instance := &instance_model.Instance{Id: "qr", Jid: jid, ClientName: "test-host", Events: "MESSAGE", Webhook: callback}
	w := &whatsmeowService{
		config: &config.Config{ClientName: "test-host"},
		instanceRepository: &reconnectTestRepository{get: func(string) (*instance_model.Instance, error) {
			return instance, nil
		}},
	}
	if err := w.ResumeQRSession(t.Context(), instance.Id, callback, "15550008378:2@s.whatsapp.net", ""); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Fatalf("different identity: %v", err)
	}
	instance.DisconnectReason = events.ConnectFailureLoggedOut.String()
	if err := w.ResumeQRSession(t.Context(), instance.Id, callback, jid, ""); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Fatalf("revoked credential: %v", err)
	}
	instance.DisconnectReason = ""
	instance.PendingPairingJID = new(string)
	if err := w.ResumeQRSession(t.Context(), instance.Id, callback, jid, ""); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Fatalf("pending replacement: %v", err)
	}
}

func TestQRMessageSubscriptionIncludesAll(t *testing.T) {
	if !hasQRMessageSubscription(&instance_model.Instance{Events: "CONNECTION,ALL"}) {
		t.Fatal("ALL delivers messages")
	}
	if hasQRMessageSubscription(&instance_model.Instance{Events: "CONNECTION"}) {
		t.Fatal("connection events alone do not deliver messages")
	}
}

func TestResumeQRSessionWithMissingSavedDeviceDoesNotStartPairing(t *testing.T) {
	readyForReconnectTest(t)
	db, err := sql.Open("sqlite", "file:"+filepath.Join(t.TempDir(), "auth.db")+"?_pragma=foreign_keys(1)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	devices, err := qrauth.NewDeviceStore(t.Context(), db, "sqlite", nil)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{ClientName: "test-host", LogDirectory: t.TempDir()}
	instance := &instance_model.Instance{
		Id: "qr", Jid: "15550001838:2@s.whatsapp.net",
		ClientName: cfg.ClientName, Events: "MESSAGE", Webhook: "https://example.test/whatsapp/webhook",
	}
	w := &whatsmeowService{
		config: cfg, deviceStore: deviceStoreInitializer{store: devices},
		loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
		clientPointer: new(runtime_registry.Map[*whatsmeow.Client]),
		userInfoCache: cache.New(cache.NoExpiration, 0),
	}
	w.instanceRepository = &resumeTestRepository{reconnectTestRepository: reconnectTestRepository{get: func(string) (*instance_model.Instance, error) {
		return instance, nil
	}}}
	instance.Webhook = "disabled"
	if _, err := w.CheckQRSession(t.Context(), instance.Id, qrResumeTarget(instance.Jid, instance.Webhook), ""); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Fatalf("a disabled callback should be ineligible: %v", err)
	}
	if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, instance.Jid, ""); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Fatalf("a disabled callback should not resume: %v", err)
	}
	instance.Webhook = "https://example.test/whatsapp/webhook"
	if _, err := w.CheckQRSession(t.Context(), instance.Id, qrResumeTarget(instance.Jid, instance.Webhook), ""); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Fatalf("the readiness probe should report an absent device: %v", err)
	}
	if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, instance.Jid, ""); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Fatalf("missing device should be reported before accepting: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	data := &ClientData{Instance: instance, resumeJID: instance.Jid}
	run := &clientRun{ctx: ctx, cancel: cancel, stopped: make(chan struct{}), resumeJID: instance.Jid}
	w.starts.Store(instance.Id, run)
	go w.runClient(data, run)
	select {
	case <-run.stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("missing credential should end the worker before a new pairing starts")
	}
	if w.PairingClient(instance.Id) != nil || w.HasQRWorker(instance.Id) {
		t.Fatal("resumption started a new pairing")
	}
}

func TestResumeQRSessionRechecksRevocationBeforeStartingWorker(t *testing.T) {
	readyForReconnectTest(t)
	cfg := &config.Config{ClientName: "test-host", LogDirectory: t.TempDir()}
	observed := &instance_model.Instance{
		Id: "qr", Jid: "15550001838:2@s.whatsapp.net",
		ClientName: cfg.ClientName, Events: "MESSAGE", Webhook: "https://example.test/whatsapp/webhook",
	}
	revoked := *observed
	revoked.DisconnectReason = events.ConnectFailureMainDeviceGone.String()
	var reads int
	w := &whatsmeowService{
		config: cfg,
		instanceRepository: &reconnectTestRepository{get: func(string) (*instance_model.Instance, error) {
			reads++
			if reads == 1 {
				return observed, nil
			}
			return &revoked, nil
		}},
		loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
		clientPointer: new(runtime_registry.Map[*whatsmeow.Client]),
		userInfoCache: cache.New(cache.NoExpiration, 0),
	}
	if err := w.ResumeQRSession(t.Context(), observed.Id, observed.Webhook, observed.Jid, ""); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Fatalf("late revocation should be refused before dialing: %v", err)
	}
	if reads != 2 || w.HasQRWorker(observed.Id) {
		t.Fatal("the saved credential was not requalified or a worker survived refusal")
	}
}

func savedSessionWorker(t *testing.T, subscriptions string) (*whatsmeowService, *clientRun, *instance_model.Instance, *resumeTestRepository) {
	t.Helper()
	readyForReconnectTest(t)
	db, err := sql.Open("sqlite", "file:"+filepath.Join(t.TempDir(), "auth.db")+"?_pragma=foreign_keys(1)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	devices, err := qrauth.NewDeviceStore(t.Context(), db, "sqlite", nil)
	if err != nil {
		t.Fatal(err)
	}
	jid := types.NewADJID("15550001838", 0, 2)
	device := devices.NewDevice()
	device.ID = &jid
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	if err := device.Save(t.Context()); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{ClientName: "test-host", LogDirectory: t.TempDir()}
	instance := &instance_model.Instance{
		Id: "resume", Jid: jid.String(), Events: subscriptions,
		Webhook: "https://receiver.example.test/inbound", ClientName: cfg.ClientName,
	}
	repo := &resumeTestRepository{reconnectTestRepository: reconnectTestRepository{get: func(string) (*instance_model.Instance, error) {
		snapshot := *instance
		return &snapshot, nil
	}}}
	w := &whatsmeowService{
		config: cfg, instanceRepository: repo, loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
		deviceStore:     deviceStoreInitializer{store: devices},
		clientPointer:   new(runtime_registry.Map[*whatsmeow.Client]),
		myClientPointer: new(runtime_registry.Map[*MyClient]),
		userInfoCache:   cache.New(cache.NoExpiration, 0),
	}
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	run := &clientRun{ctx: ctx, cancel: cancel, stopped: make(chan struct{}), resumeJID: instance.Jid}
	run.socket.Store(whatsmeow.NewClient(device, nil))
	w.starts.Store(instance.Id, run)
	return w, run, instance, repo
}

func TestResumeQRSessionRetiresDisconnectedWorkerWithinAdmission(t *testing.T) {
	w, run, instance, _ := savedSessionWorker(t, "MESSAGE")
	run.connectFinished.Store(true)
	if connected, err := w.CheckQRSession(t.Context(), instance.Id, qrResumeTarget(instance.Jid, instance.Webhook), ""); err != nil || connected {
		t.Fatalf("the saved credential is available without a live socket: %t, %v", connected, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	err := w.ResumeQRSession(ctx, instance.Id, instance.Webhook, instance.Jid, "")
	if !errors.Is(err, ErrQRPairingPending) || run.ctx.Err() == nil {
		t.Fatalf("disconnected worker must be asked to retire before reporting pending: %v", err)
	}
	if current, found := w.starts.Load(instance.Id); !found || current != run {
		t.Fatal("the old worker still owns the slot until its cleanup completes")
	}
}

func TestResumeQRSessionRetryPreservesPendingDeliveryBinding(t *testing.T) {
	w, run, instance, _ := savedSessionWorker(t, "MESSAGE,CONNECTION")
	binding := &savedSessionBinding{
		jid: instance.Jid, fingerprint: qrauth.Fingerprint(run.socket.Load().Store),
		routing: savedQRRouting(instance), requireMessages: true,
	}
	run.data = &ClientData{Instance: instance}
	run.resumeBinding.Store(binding)
	// The worker has been admitted but has not reached its binding read.
	run.socket.Store(nil)

	if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, instance.Jid, ""); err != nil {
		t.Fatalf("an exact retry should join the pending worker: %v", err)
	}
	if got := run.resumeBinding.Load(); *got != *binding {
		t.Fatal("the retry changed the binding used to qualify socket publication")
	}
}

func TestUndecryptableMessageLeavesRetryHandlingToWhatsmeow(t *testing.T) {
	cfg := &config.Config{LogDirectory: t.TempDir()}
	capture := &reconnectEventCapture{reconnect: make(chan struct{}, 1)}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	mycli := &MyClient{service: capture, run: &clientRun{ctx: ctx}, userID: "resume",
		loggerWrapper: logger_wrapper.NewLoggerManager(cfg), config: cfg}
	mycli.handleEvent(&events.UndecryptableMessage{Info: types.MessageInfo{ID: "66000001"}}, "")
	select {
	case <-capture.reconnect:
		t.Fatal("a message retry must preserve the client's socket and outgoing retry cache")
	case <-time.After(200 * time.Millisecond):
	}
}

func TestResumeRetryCannotAdoptUpdatedPendingCallback(t *testing.T) {
	w, run, instance, _ := savedSessionWorker(t, "MESSAGE")
	admitted := *instance
	run.data = &ClientData{Instance: &admitted, resumeJID: instance.Jid, resumeWithMessages: true,
		resumeCredentialFingerprint: qrauth.Fingerprint(run.socket.Load().Store)}
	run.resumeBinding.Store(run.data.savedQRBinding())
	instance.Webhook = "https://replacement.example.test/inbound"
	if err := w.UpdateInstanceSettings(instance.Id); !errors.Is(err, ErrInstanceRuntimeUnavailable) {
		t.Fatalf("the new settings are stored but the socket is still pending: %v", err)
	}
	if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, instance.Jid, ""); !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("a retry with a new callback must not join an incompatible worker: %v", err)
	}
}

func TestStartConfiguredInstanceDoesNotReplacePendingResumeData(t *testing.T) {
	w, run, instance, _ := savedSessionWorker(t, "MESSAGE")
	admitted := *instance
	run.data = &ClientData{Instance: &admitted, resumeJID: instance.Jid, resumeWithMessages: true,
		resumeCredentialFingerprint: qrauth.Fingerprint(run.socket.Load().Store)}
	run.resumeBinding.Store(run.data.savedQRBinding())
	first := run.data
	if err := w.StartConfiguredInstance(instance.Id); err != nil {
		t.Fatalf("identical configuration may join the pending resume: %v", err)
	}
	if run.data != first {
		t.Error("joining the saved worker replaced the data it already admitted")
	}

	instance.Events = "MESSAGE,CONNECTION"
	if err := w.StartConfiguredInstance(instance.Id); !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("a different route cannot join the pending worker: %v", err)
	}
	if run.data != first {
		t.Fatal("the conflicting connect changed the first worker's inputs")
	}
}

func TestCheckQRSessionRejectsRevocationInLockedLegacyAssignment(t *testing.T) {
	w, _, instance, repo := savedSessionWorker(t, "MESSAGE")
	repo.legacyRead = func(expected *instance_model.Instance, read func(*instance_model.Instance) error) error {
		locked := *expected
		locked.DisconnectReason = events.ConnectFailureMainDeviceGone.String()
		return read(&locked)
	}
	_, err := w.CheckQRSession(t.Context(), instance.Id, qrResumeTarget(instance.Jid, instance.Webhook), "")
	if !errors.Is(err, ErrQRSessionUnavailable) {
		t.Fatalf("the latest locked assignment has been revoked: %v", err)
	}
}

type reconnectEventCapture struct {
	WhatsmeowService
	reconnect chan struct{}
	webhook   chan string
}

func (c *reconnectEventCapture) ReconnectClient(string) error {
	select {
	case c.reconnect <- struct{}{}:
	default:
	}
	return nil
}

func (c *reconnectEventCapture) CallWebhook(_ *instance_model.Instance, queue string, _ []byte) {
	c.webhook <- queue
}

func (r *resumeTestRepository) UpdateConnected(_ string, connected bool, _ string) error {
	if r.updateConnected != nil {
		r.updateConnected(connected)
	}
	return nil
}

func (*resumeTestRepository) UpdateQrcode(string, string) error { return nil }

func TestDisconnectedStillNotifiesAfterUndecryptableMessage(t *testing.T) {
	w, run, instance, repo := savedSessionWorker(t, "MESSAGE,CONNECTION")
	capture := &reconnectEventCapture{webhook: make(chan string, 1)}
	mycli := &MyClient{service: capture, run: run, userID: instance.Id, Instance: instance,
		WAClient: run.socket.Load(), loggerWrapper: w.loggerWrapper, userInfoCache: w.userInfoCache,
		instanceRepository: repo, config: w.config}
	mycli.handleEvent(&events.UndecryptableMessage{Info: types.MessageInfo{ID: "66000001"}}, "")
	mycli.handleEvent(&events.Disconnected{}, "")
	select {
	case queue := <-capture.webhook:
		if queue != instance.Id+".disconnected" {
			t.Fatalf("unexpected delivery %q", queue)
		}
	case <-time.After(time.Second):
		t.Fatal("an actual disconnection must retain its webhook")
	}
}

func TestResumeQRSessionDoesNotEnableUnknownMessageSubscription(t *testing.T) {
	w, _, instance, _ := savedSessionWorker(t, "")
	if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, instance.Jid, ""); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Fatalf("a cleared event list is not a message subscription: %v", err)
	}
	if instance.Events != "" {
		t.Fatalf("the saved event configuration changed: %q", instance.Events)
	}
}

func TestResumeQRSessionRefreshesLiveCallbackWhenEventsMatch(t *testing.T) {
	w, run, instance, _ := savedSessionWorker(t, "MESSAGE")
	runtimeInstance := *instance
	runtimeInstance.Webhook = "https://old-receiver.example.test/inbound"
	live := &MyClient{run: run, WAClient: run.socket.Load(), Instance: &runtimeInstance}
	w.myClientPointer.Set(instance.Id, live)
	if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, instance.Jid, ""); err != nil {
		t.Fatal(err)
	}
	if live.webhookDeliveryInstance().Webhook != instance.Webhook || live.Instance != &runtimeInstance {
		t.Fatal("the worker must publish the qualified callback independently of socket state")
	}
}

func TestResumeQRSessionLeavesLifecycleAvailableForConfirmedLogout(t *testing.T) {
	w, run, instance, _ := savedSessionWorker(t, "MESSAGE")
	run.connectFinished.Store(true)
	if !run.claimConfirmedLegacyLogout() {
		t.Fatal("could not claim the logout")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := w.ResumeQRSession(ctx, instance.Id, instance.Webhook, instance.Jid, ""); !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("resume should defer to logout cleanup: %v", err)
	}
	if ctx.Err() != nil || run.ctx.Err() != nil {
		t.Fatal("resume should release the lifecycle without waiting on or canceling logout")
	}
}

func TestResumeQRSessionDefersWhenSocketCannotBeObserved(t *testing.T) {
	w, run, instance, _ := savedSessionWorker(t, "MESSAGE")
	run.connectFinished.Store(true)
	run.socketProbe.Lock()
	defer run.socketProbe.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if err := w.ResumeQRSession(ctx, instance.Id, instance.Webhook, instance.Jid, ""); !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("resume should defer while liveness is uncertain: %v", err)
	}
	if run.ctx.Err() != nil {
		t.Fatal("the worker should remain active while the socket's state is uncertain")
	}
}

func TestSavedSessionRefusesWebhookWhenRabbitMQCanBlockDelivery(t *testing.T) {
	w, _, instance, _ := savedSessionWorker(t, "MESSAGE")
	instance.RabbitmqEnable = "true"
	if _, err := w.CheckQRSession(t.Context(), instance.Id, qrResumeTarget(instance.Jid, instance.Webhook), ""); !errors.Is(err, ErrQRSessionRoutingUnsupported) {
		t.Fatalf("readiness should reject a webhook blocked by RabbitMQ: %v", err)
	}
}

func TestResumeQRSessionPreservesPendingAutomaticReconnect(t *testing.T) {
	w, run, instance, _ := savedSessionWorker(t, "MESSAGE")
	run.connectFinished.Store(true)
	run.autoReconnectPending.Store(true)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := w.ResumeQRSession(ctx, instance.Id, instance.Webhook, instance.Jid, ""); !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("resume should defer to the existing automatic reconnect: %v", err)
	}
	if ctx.Err() != nil || run.ctx.Err() != nil {
		t.Fatal("the automatic reconnect keeps ownership after the request returns")
	}
}

func TestSavedSessionProofRejectsAnotherCallback(t *testing.T) {
	w, _, instance, _ := savedSessionWorker(t, "MESSAGE")
	if _, err := w.CheckQRSession(t.Context(), instance.Id, qrResumeTarget(instance.Jid, "https://other.example.test/inbound"), ""); !errors.Is(err, instance_repository.ErrInstanceWebhookConflict) {
		t.Fatalf("proof should reject another callback: %v", err)
	}
}

func TestSavedReceiptDeliveryRequiresOpenGate(t *testing.T) {
	run := &clientRun{receiptSession: &receiptSession{ready: make(chan struct{})}}
	if receiptDeliveryReady(run, true) {
		t.Fatal("receipt delivery has not opened")
	}
	close(run.receiptSession.ready)
	if !receiptDeliveryReady(run, true) {
		t.Fatal("receipt delivery should be ready after its gate opens")
	}
	run.receiptSession.historyRevoked.Store(true)
	if receiptDeliveryReady(run, true) {
		t.Fatal("receipt delivery cannot be confirmed after revocation")
	}
}

func TestResumeQRSessionRefusesDifferentLiveCredentialWithSameJID(t *testing.T) {
	w, run, instance, _ := savedSessionWorker(t, "MESSAGE")
	different := w.deviceStore.store.NewDevice()
	jid := run.socket.Load().Store.GetJID()
	different.ID = &jid
	run.socket.Store(whatsmeow.NewClient(different, nil))
	if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, instance.Jid, ""); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Fatalf("a different companion credential must not be reused: %v", err)
	}
}

func TestSavedSessionWithMissingSQLiteStoreReportsUnavailable(t *testing.T) {
	w, _, instance, _ := savedSessionWorker(t, "MESSAGE")
	w.exPath = t.TempDir()
	if _, err := w.CheckQRSession(t.Context(), instance.Id, qrResumeTarget(instance.Jid, instance.Webhook), ""); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Fatalf("a missing saved database is an unavailable credential: %v", err)
	}
}

func TestSavedSessionRejectsMissingRequiredProxyEvenWithoutPin(t *testing.T) {
	w, _, instance, _ := savedSessionWorker(t, "MESSAGE")
	instance.Proxy = `{"required":true,"port":"8080"}`
	if _, err := w.CheckQRSession(t.Context(), instance.Id, qrResumeTarget(instance.Jid, instance.Webhook), ""); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Errorf("the saved session requires an effective proxy: %v", err)
	}
	if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, instance.Jid, ""); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Errorf("an unpinned resume must still refuse a missing required proxy: %v", err)
	}
}

func TestSavedSessionRejectsInvalidRequiredProxyAddress(t *testing.T) {
	w, _, instance, _ := savedSessionWorker(t, "MESSAGE")
	instance.Proxy = `{"required":true,"host":"proxy.example.test","port":"invalid"}`
	if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, instance.Jid, ""); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Fatalf("invalid required proxy should be refused at admission: %v", err)
	}
}

func TestSavedQRProxyDialClosesStalledSOCKSNegotiation(t *testing.T) {
	_, run, _, _ := savedSessionWorker(t, "MESSAGE")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	negotiation := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			negotiation <- err
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
		var greeting [3]byte
		if _, err := io.ReadFull(conn, greeting[:]); err != nil {
			negotiation <- err
			return
		}
		var data [1]byte
		_, err = conn.Read(data[:])
		negotiation <- err
	}()
	client := run.socket.Load()
	if err := setSavedQRClientProxy(client, "socks5://"+listener.Addr().String(), 200*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := client.ConnectContext(ctx); err == nil || ctx.Err() != nil {
		t.Fatalf("the proxy negotiation must fail before the outer request expires: %v (outer: %v)", err, ctx.Err())
	}
	if err := <-negotiation; !errors.Is(err, io.EOF) {
		t.Fatalf("the proxy TCP connection must close when the negotiation expires: %v", err)
	}
}

func TestSavedQRProxyStartupDeadlineOnlyAppliesDuringConnect(t *testing.T) {
	const timeout = 50 * time.Millisecond
	t.Run("stalled connection", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		err := connectSavedQRWithProxyDeadline(ctx, cancel, func(connection context.Context) error {
			<-connection.Done()
			return connection.Err()
		}, timeout)
		if !errors.Is(err, context.Canceled) || ctx.Err() == nil {
			t.Fatalf("a stalled startup must cancel the worker: %v", err)
		}
	})
	t.Run("successful connection", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		err := connectSavedQRWithProxyDeadline(ctx, cancel, func(context.Context) error { return nil }, timeout)
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
			t.Fatal("the startup timeout canceled an established connection")
		case <-time.After(2 * timeout):
		}
	})
}

func TestProxyReplacementMarksStoppedWorkerOffline(t *testing.T) {
	w, run, instance, repo := savedSessionWorker(t, "MESSAGE")
	run.connectFinished.Store(true)
	instance.Proxy = `{"required":true,"host":"new-proxy.example.test","port":"8080"}`
	previous := "previous-proxy"
	run.socketProxyFingerprint.Store(&previous)
	var connected, retired atomic.Bool
	connected.Store(true)
	repo.markDisconnected = func() { connected.Store(false) }
	repo.get = func(string) (*instance_model.Instance, error) {
		snapshot := *instance
		snapshot.Connected = connected.Load()
		if retired.Load() {
			snapshot.DisconnectReason = events.ConnectFailureMainDeviceGone.String()
		}
		return &snapshot, nil
	}
	go func() {
		<-run.ctx.Done()
		// A Connected handler that had already written while retiring.
		connected.Store(true)
		retired.Store(true)
		w.finishClientRun(instance.Id, run)
	}()
	if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, instance.Jid, ""); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Fatalf("replacement must refuse the late logout: %v", err)
	}
	if connected.Load() {
		t.Fatal("the drained worker left the instance marked connected")
	}
}

func TestProxyReplacementPersistsOfflineAfterAdmissionTimesOut(t *testing.T) {
	w, run, instance, repo := savedSessionWorker(t, "MESSAGE")
	run.connectFinished.Store(true)
	instance.Proxy = `{"required":true,"host":"new-proxy.example.test","port":"8080"}`
	previous := "previous-proxy"
	run.socketProxyFingerprint.Store(&previous)
	var connected atomic.Bool
	connected.Store(true)
	repo.markDisconnected = func() { connected.Store(false) }
	admission, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()

	if err := w.ResumeQRSession(admission, instance.Id, instance.Webhook, instance.Jid, ""); !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("retirement should outlive admission: %v", err)
	}
	if run.ctx.Err() == nil {
		t.Fatal("the retiring worker should have been canceled")
	}
	// The real worker may drain a Connected handler after the request has left.
	connected.Store(true)
	w.finishClientRun(instance.Id, run)
	if connected.Load() {
		t.Fatal("worker retirement left stale connectivity after admission timed out")
	}
}

type timedOutLegacyCredentialRead struct {
	*resumeTestRepository
}

func (*timedOutLegacyCredentialRead) WithQRLegacyDevice(ctx context.Context, _ *instance_model.Instance, _ func(*instance_model.Instance) error) error {
	<-ctx.Done()
	return errors.New("driver canceled query")
}

func TestLegacyCredentialReadReturnsItsDeadline(t *testing.T) {
	w, _, instance, repo := savedSessionWorker(t, "MESSAGE")
	w.instanceRepository = &timedOutLegacyCredentialRead{repo}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
	defer cancel()
	_, err := w.readLegacyQRSessionDevice(ctx, w.deviceStore.store, instance, false)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("return the credential deadline when the driver cancels: %v", err)
	}
}

func TestResumeLeavesWorkerStartingOnDifferentProxyAlone(t *testing.T) {
	w, run, instance, _ := savedSessionWorker(t, "MESSAGE")
	instance.Proxy = `{"required":true,"host":"new-proxy.example.test","port":"8080"}`
	previous := "previous-proxy"
	run.socketProxyFingerprint.Store(&previous)
	target := qrResumeTarget(instance.Jid, instance.Webhook)
	if connected, err := w.CheckQRSession(t.Context(), instance.Id, target, ""); connected || !errors.Is(err, ErrQRPairingPending) {
		t.Errorf("the incompatible startup cannot accept resume: connected=%t, err=%v", connected, err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if err := w.ResumeQRSession(ctx, instance.Id, instance.Webhook, instance.Jid, ""); !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("a worker still starting on the previous route must defer resume: %v", err)
	}
	if run.ctx.Err() != nil {
		t.Fatal("deferring resume must preserve the worker still starting")
	}
	run.connectFinished.Store(true)
	if connected, err := w.CheckQRSession(t.Context(), instance.Id, target, ""); connected || err != nil {
		t.Fatalf("a worker already offline must still offer resume: connected=%t, err=%v", connected, err)
	}
}

func TestResumeQRSessionRejectsProxyChangeBeforeAdmission(t *testing.T) {
	w, _, instance, _ := savedSessionWorker(t, "MESSAGE")
	instance.Proxy = `{"required":true,"host":"new-proxy.example.test","port":"8080","username":"fixture","password":"fixture"}`
	expected := utils.QRProxyFingerprint(w.config.GlobalApiKey, "old-proxy.example.test", "8080", "fixture", "fixture", "http")
	if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, instance.Jid, expected); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Fatalf("entry must be refused when the verified proxy was replaced: %v", err)
	}
}

func TestSavedQRResumeLeavesLiveSocketOnDifferentProxy(t *testing.T) {
	for _, activeProxy := range []string{"old-proxy.example.test", ""} {
		t.Run("active proxy="+activeProxy, func(t *testing.T) {
			w, runtime, instance, repo, _, _ := newSavedLegacyConnectedFixture(t)
			run, sdk := runtime.run, runtime.WAClient
			instance.Connected = true
			instance.Proxy = `{"required":true,"host":"new-proxy.example.test","port":"8080"}`
			if activeProxy != "" {
				active := utils.QRProxyFingerprint(w.config.GlobalApiKey, activeProxy, "8080", "", "", "http")
				run.socketProxyFingerprint.Store(&active)
			}
			repo.markDisconnected = func() { t.Error("refusal must not mark the working session offline") }
			expected, err := w.savedQRProxyFingerprint(instance, "")
			if err != nil || expected == "" {
				t.Fatalf("fixture proxy must qualify: %v", err)
			}
			target := qrResumeTarget(instance.Jid, instance.Webhook)
			for _, online := range []bool{true, false} {
				instance.Connected = online
				if connected, err := w.CheckQRSession(t.Context(), instance.Id, target, expected); connected || !errors.Is(err, ErrQRPairingPending) {
					t.Errorf("live incompatible route advertised as available (database online=%t): connected=%t, err=%v", online, connected, err)
				}
			}
			instance.Connected = true
			ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
			defer cancel()
			if err := w.ResumeQRSession(ctx, instance.Id, instance.Webhook, instance.Jid, expected); !errors.Is(err, ErrQRPairingPending) {
				t.Fatalf("resume must defer a live proxy change: %v", err)
			}
			if run.ctx.Err() != nil || !sdk.IsConnected() || sdk.DangerousInternals().IsExpectedDisconnect() ||
				w.myClientPointer.Get(instance.Id) != runtime || run.resumeRetirement != nil {
				t.Fatal("deferring the proxy change must leave the working socket alone")
			}
		})
	}
}

func TestSavedQRResumeKeepsLiveSocketWithMatchingProxy(t *testing.T) {
	w, runtime, instance, _, _, _ := newSavedLegacyConnectedFixture(t)
	instance.Connected = true
	instance.Proxy = `{"required":true,"host":"same-proxy.example.test","port":"8080"}`
	expected, err := w.savedQRProxyFingerprint(instance, "")
	if err != nil || expected == "" {
		t.Fatalf("fixture proxy must qualify: %v", err)
	}
	runtime.run.socketProxyFingerprint.Store(&expected)
	runtime.deliverySettings.Store(webhookDeliverySettings(instance))
	target := qrResumeTarget(instance.Jid, instance.Webhook)
	if connected, err := w.CheckQRSession(t.Context(), instance.Id, target, expected); !connected || err != nil {
		t.Fatalf("the active socket uses the qualified proxy: connected=%t, err=%v", connected, err)
	}
	if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, instance.Jid, expected); err != nil {
		t.Fatalf("resume must keep a compatible socket: %v", err)
	}
	if runtime.run.ctx.Err() != nil || !runtime.WAClient.IsConnected() || w.myClientPointer.Get(instance.Id) != runtime {
		t.Fatal("compatible resume replaced the current worker")
	}
}

type deferredLogoutBeforeResumePublication struct {
	*resumeTestRepository
	reads         int
	beforePublish func(context.Context) error
	afterPublish  func()
}

func (r *deferredLogoutBeforeResumePublication) WithQRPromotedDevice(ctx context.Context, instance *instance_model.Instance, read func(*instance_model.Instance) error) error {
	r.reads++
	if r.reads != 2 {
		return read(instance)
	}
	if r.beforePublish != nil {
		if err := r.beforePublish(ctx); err != nil {
			return err
		}
	}
	err := read(instance)
	r.afterPublish()
	return err
}

func TestSavedSessionPublicationRefusesDeferredAuthStoreLogout(t *testing.T) {
	for _, revoked := range []bool{false, true} {
		name := "intact proof"
		if revoked {
			name = "auth-store-only logout"
		}
		t.Run(name, func(t *testing.T) {
			w, run, instance, repo := savedSessionWorker(t, "MESSAGE")
			w.starts.Delete(instance.Id)
			id := uuid.New()
			instance.Id = id.String()
			w.starts.Store(instance.Id, run)
			w.killChannel = new(runtime_registry.Map[chan bool])
			raw, devices, _ := openReceiptFixtureStore(t, "sqlite", t.TempDir(), "", true)
			if err := qrauth.Migrate(t.Context(), raw, "sqlite"); err != nil {
				t.Fatal(err)
			}
			identity, err := devices.PrepareLegacyPairingIdentity(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			jid, _ := types.ParseJID(instance.Jid)
			device := devices.NewDevice()
			device.ID = &jid
			saveHistoryTestDevice(t, device)
			fingerprint := qrauth.Fingerprint(device)
			instance.QRAuthStoreID, instance.QRAuthGeneration, instance.QRCredentialFingerprint = &identity.StoreID, &identity.Generation, &fingerprint
			w.deviceStore.receipt = devices
			run.writes = &instanceWrites{}
			run.data = &ClientData{Instance: instance, resumeJID: instance.Jid, resumeWithMessages: true,
				resumeCredentialFingerprint: fingerprint}
			run.resumeBinding.Store(run.data.savedQRBinding())

			var published bool
			lateLogout := &deferredLogoutBeforeResumePublication{resumeTestRepository: repo, afterPublish: func() {
				published = w.myClientPointer.Get(instance.Id) != nil
				run.cancel() // Keep both branches local, before a socket can dial.
			}}
			if revoked {
				proof := qrauth.PairingAttempt{Identity: identity, JID: jid, Fingerprint: fingerprint}
				lateLogout.beforePublish = func(ctx context.Context) error {
					_, err := devices.HistoryQueue(id, proof).RecordRevocation(ctx, instance.ClientName, new(false))
					return err
				}
			}
			w.instanceRepository = lateLogout
			w.runClient(run.data, run)
			if lateLogout.reads != 2 || published == revoked {
				t.Fatalf("intact instance assignment with revoked=%t: reads=%d, socket published=%t", revoked, lateLogout.reads, published)
			}
		})
	}
}

func attachResumeFixtureSocket(t *testing.T, client *whatsmeow.Client) *socket.FrameSocket {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err == nil {
			defer conn.CloseNow()
			for {
				if _, _, err := conn.Read(r.Context()); err != nil {
					return
				}
			}
		}
	}))
	t.Cleanup(server.Close)
	frame := socket.NewFrameSocket(waLog.Noop, server.Client())
	frame.URL = "ws" + strings.TrimPrefix(server.URL, "http")
	frame.HTTPHeaders.Del("Origin")
	if err := frame.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { frame.Close(0) })
	noise := socket.NewNoiseHandshake()
	noise.Start(socket.NoiseStartPattern, frame.Header)
	sock, err := noise.Finish(frame, func(context.Context, []byte) {}, func(context.Context, *socket.NoiseSocket, bool) {})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Disconnect)
	// Attach the loopback transport without emulating WhatsApp's certificate
	// chain. The SDK still records authentication and reports socket liveness.
	slot := reflect.ValueOf(client).Elem().FieldByName("socket")
	*(**socket.NoiseSocket)(unsafe.Pointer(slot.UnsafeAddr())) = sock
	return frame
}

func authenticateResumeFixture(t *testing.T, client *whatsmeow.Client) *socket.FrameSocket {
	t.Helper()
	frame := attachResumeFixtureSocket(t, client)
	login, cancel := context.WithCancel(t.Context())
	cancel()
	connected := client.DangerousInternals().GetSocketWaitChan()
	client.DangerousInternals().HandleConnectSuccess(login, &waBinary.Node{Tag: "success"})
	select {
	case <-connected:
	case <-time.After(time.Second):
		t.Fatal("SDK post-login dispatch did not finish")
	}
	if !client.IsLoggedIn() || !client.IsConnected() {
		t.Fatal("fixture did not reach the authenticated live SDK state")
	}
	return frame
}

type onlineReuseRepository struct {
	*resumeTestRepository
	confirm func(*instance_model.Instance, func(*instance_model.Instance) error) error
}

func (r *onlineReuseRepository) ConfirmQRLegacySession(_ context.Context, instance *instance_model.Instance, verify func(*instance_model.Instance) error) error {
	return r.confirm(instance, verify)
}

func TestResumeRestoresOnlineStateForExactAuthenticatedLegacyWorker(t *testing.T) {
	w, run, instance, repo := savedSessionWorker(t, "MESSAGE")
	run.resumeJID = ""
	jid := instance.Jid
	run.pairedJID.Store(&jid)
	sdk := run.socket.Load()
	authenticateResumeFixture(t, sdk)
	run.connectFinished.Store(true)
	runtime := &MyClient{run: run, WAClient: sdk, Instance: instance}
	w.myClientPointer.Set(instance.Id, runtime)
	w.clientPointer.Set(instance.Id, sdk)
	w.instanceRepository = &onlineReuseRepository{resumeTestRepository: repo, confirm: func(expected *instance_model.Instance, verify func(*instance_model.Instance) error) error {
		if err := verify(instance); err != nil {
			return err
		}
		if expected.Id != instance.Id || expected.Jid != jid || expected.ClientName != instance.ClientName {
			t.Fatal("confirmation was not scoped to the existing assignment")
		}
		instance.Connected = true
		return nil
	}}
	if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, jid, ""); err != nil {
		t.Fatal(err)
	}
	if !instance.Connected {
		t.Fatal("authenticated legacy socket was reused but its persisted online state was not reconciled")
	}
	if current, _ := w.starts.Load(instance.Id); current != run || !sdk.IsConnected() || w.clientPointer.Get(instance.Id) != sdk {
		t.Fatal("the authenticated socket was replaced")
	}

	instance.Connected = false
	w.instanceRepository.(*onlineReuseRepository).confirm = func(_ *instance_model.Instance, verify func(*instance_model.Instance) error) error {
		sdk.Disconnect()
		return verify(instance)
	}
	if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, jid, ""); !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("a socket closed before locked verification should leave the assignment pending: %v", err)
	}
	if instance.Connected {
		t.Fatal("a closed socket changed persisted online state")
	}
}

func TestResumeDoesNotConfirmOnlineFromTentativeWorker(t *testing.T) {
	w, run, instance, repo := savedSessionWorker(t, "MESSAGE")
	sdk := run.socket.Load()
	w.clientPointer.Set(instance.Id, sdk)
	w.myClientPointer.Set(instance.Id, &MyClient{run: run, WAClient: sdk, Instance: instance})
	w.instanceRepository = &onlineReuseRepository{resumeTestRepository: repo, confirm: func(*instance_model.Instance, func(*instance_model.Instance) error) error {
		t.Fatal("a worker pending authentication must not enter the online-state transaction")
		return nil
	}}
	if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, instance.Jid, ""); err != nil {
		t.Fatal(err)
	}
}

type resumeDisconnectProducer struct {
	delivered chan string
	target    chan string
}

func (p resumeDisconnectProducer) Produce(queue string, _ []byte, target, _ string) error {
	if p.target != nil {
		p.target <- target
	}
	p.delivered <- queue
	return nil
}

func (resumeDisconnectProducer) CreateGlobalQueues() error { return nil }

func TestResumeRetirementPreservesLateSDKDisconnected(t *testing.T) {
	for _, receipt := range []bool{false, true} {
		name := "legacy"
		if receipt {
			name = "receipt"
		}
		t.Run(name, func(t *testing.T) {
			w, run, instance, repo := savedSessionWorker(t, "MESSAGE,CONNECTION")
			run.connectFinished.Store(true)
			run.pairedJID.Store(&instance.Jid)
			if receipt {
				run.receiptSession = &receiptSession{}
			}
			sdk := run.socket.Load()
			delivered := make(chan string, 3)
			w.webhookProducer = resumeDisconnectProducer{delivered: delivered}
			runtime := &MyClient{service: w, run: run, ctx: run.ctx, userID: instance.Id, WAClient: sdk,
				Instance: instance, instanceRepository: repo, loggerWrapper: w.loggerWrapper, config: w.config, userInfoCache: w.userInfoCache}
			runtime.registerSocketHandlers()
			w.myClientPointer.Set(instance.Id, runtime)
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			if err := w.ResumeQRSession(ctx, instance.Id, instance.Webhook, instance.Jid, ""); !errors.Is(err, ErrQRPairingPending) || run.ctx.Err() == nil {
				t.Fatalf("expected the old worker to start retirement: %v", err)
			}

			// Regular callbacks have drained. Deliver the queued SDK event
			// while the old slot still belongs to the scoped offline writer.
			runtime.disconnectSocket()
			marked := 0
			repo.markDisconnected = func() {
				marked++
				sdk.DangerousInternals().DispatchEvent(&events.Disconnected{})
				sdk.DangerousInternals().DispatchEvent(&events.Disconnected{})
			}
			w.finishClientRun(instance.Id, run)
			select {
			case queue := <-delivered:
				if queue != instance.Id+".disconnected" {
					t.Fatalf("unexpected delivery %q", queue)
				}
			case <-time.After(time.Second):
				t.Fatal("the late SDK disconnect did not reach the subscriber")
			}
			if marked != 1 || run.autoReconnectPending.Load() || instance.DisconnectReason != "" {
				t.Fatal("the late event scheduled another restart or bypassed the scoped retirement write")
			}
			// Even a retained old callback cannot emit after the slot changes.
			w.starts.Store(instance.Id, &clientRun{})
			runtime.myEventHandler(&events.Disconnected{})
			select {
			case queue := <-delivered:
				t.Fatalf("unexpected duplicate or stale delivery %q", queue)
			case <-time.After(40 * time.Millisecond):
			}
		})
	}
}

func TestManualRetirementSuppressesStaleDisconnected(t *testing.T) {
	w, run, instance, repo := savedSessionWorker(t, "MESSAGE,CONNECTION")
	delivered := make(chan string, 1)
	w.webhookProducer = resumeDisconnectProducer{delivered: delivered}
	sdk := run.socket.Load()
	runtime := &MyClient{service: w, run: run, ctx: run.ctx, userID: instance.Id, WAClient: sdk,
		Instance: instance, instanceRepository: repo, loggerWrapper: w.loggerWrapper, config: w.config, userInfoCache: w.userInfoCache}
	runtime.registerSocketHandlers()
	run.cancel()
	sdk.DangerousInternals().DispatchEvent(&events.Disconnected{})
	runtime.disconnectSocket()
	w.finishClientRun(instance.Id, run)
	select {
	case queue := <-delivered:
		t.Fatalf("manual retirement emitted %q", queue)
	case <-time.After(40 * time.Millisecond):
	}
}

func TestOfflineLegacySocketStillOffersResume(t *testing.T) {
	w, run, instance, _ := savedSessionWorker(t, "MESSAGE")
	client := run.socket.Load()
	authenticateResumeFixture(t, client)
	run.pairedJID.Store(&instance.Jid)
	run.connectFinished.Store(true)
	runtime := &MyClient{run: run, WAClient: client, Instance: instance}
	runtime.deliverySettings.Store(webhookDeliverySettings(instance))
	w.myClientPointer.Set(instance.Id, runtime)
	w.clientPointer.Set(instance.Id, client)
	target := qrResumeTarget(instance.Jid, instance.Webhook)
	if connected, err := w.CheckQRSession(t.Context(), instance.Id, target, ""); err != nil || connected {
		t.Fatalf("the offline row must remain available to resume: connected=%t, err=%v", connected, err)
	}
	instance.Connected = true
	if connected, err := w.CheckQRSession(t.Context(), instance.Id, target, ""); err != nil || !connected {
		t.Fatalf("an online row with the same live socket must be ready: connected=%t, err=%v", connected, err)
	}
}

func TestCheckQRSessionRequalifiesRouteAfterReadingCredential(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*instance_model.Instance)
		err    error
	}{
		{"unchanged", func(*instance_model.Instance) {}, nil},
		{"changed callback", func(instance *instance_model.Instance) {
			instance.Webhook = "https://receiver.example.test/new-authorization"
		}, instance_repository.ErrInstanceWebhookConflict},
		{"changed proxy", func(instance *instance_model.Instance) {
			instance.Proxy = `{"required":true,"host":"proxy.example.test","port":"8080"}`
		}, ErrQRPairingPending},
	} {
		t.Run(test.name, func(t *testing.T) {
			w, run, instance, repo := savedSessionWorker(t, "MESSAGE")
			client := run.socket.Load()
			instance.Connected = true
			run.pairedJID.Store(&instance.Jid)
			run.connectFinished.Store(true)
			runtime := &MyClient{run: run, WAClient: client, Instance: instance}
			runtime.deliverySettings.Store(webhookDeliverySettings(instance))
			w.myClientPointer.Set(instance.Id, runtime)
			repo.legacyRead = func(expected *instance_model.Instance, use func(*instance_model.Instance) error) error {
				err := use(expected)
				// The persisted route can change once the credential read releases
				// its lock, before the old runtime reports an authenticated socket.
				test.change(instance)
				authenticateResumeFixture(t, client)
				return err
			}

			connected, err := w.CheckQRSession(t.Context(), instance.Id, qrResumeTarget(instance.Jid, instance.Webhook), "")
			if connected != (test.err == nil) || !errors.Is(err, test.err) {
				t.Fatalf("unexpected ready proof: connected=%t, err=%v", connected, err)
			}
		})
	}
}

type socketClosingBeforeAssignment struct {
	*resumeTestRepository
	closeSocket func()
}

func (r *socketClosingBeforeAssignment) WithQRLegacyAssignment(ctx context.Context, expected *instance_model.Instance, read func(*instance_model.Instance) error) error {
	r.closeSocket()
	return r.resumeTestRepository.WithQRLegacyAssignment(ctx, expected, read)
}

func TestCheckQRSessionRejectsSocketClosedBeforeAssignment(t *testing.T) {
	w, run, instance, repo := savedSessionWorker(t, "MESSAGE")
	sdk := run.socket.Load()
	frame := authenticateResumeFixture(t, sdk)
	instance.Connected = true
	run.pairedJID.Store(&instance.Jid)
	run.connectFinished.Store(true)
	runtime := &MyClient{run: run, WAClient: sdk, Instance: instance}
	runtime.deliverySettings.Store(webhookDeliverySettings(instance))
	w.myClientPointer.Set(instance.Id, runtime)
	w.instanceRepository = &socketClosingBeforeAssignment{
		resumeTestRepository: repo,
		closeSocket: func() {
			frame.Close(0)
			if !sdk.IsLoggedIn() || sdk.IsConnected() {
				t.Fatal("fixture must close the transport before the SDK dispatches Disconnected")
			}
		},
	}

	connected, err := w.CheckQRSession(t.Context(), instance.Id, qrResumeTarget(instance.Jid, instance.Webhook), "")
	if err != nil || connected {
		t.Fatalf("the closed socket may be available for resume but cannot be ready: connected=%t, err=%v", connected, err)
	}
}

func TestLateSavedLegacyConnectedWithClosedSocketDoesNotWriteOrNotify(t *testing.T) {
	w, run, instance, repo := savedSessionWorker(t, "MESSAGE,CONNECTION")
	sdk := run.socket.Load()
	frame := authenticateResumeFixture(t, sdk)
	run.pairedJID.Store(&instance.Jid)
	run.connectFinished.Store(true)
	run.resumeBinding.Store((&ClientData{Instance: instance, resumeJID: instance.Jid,
		resumeCredentialFingerprint: qrauth.Fingerprint(sdk.Store), resumeWithMessages: true}).savedQRBinding())
	runtime := &MyClient{service: w, run: run, ctx: run.ctx, userID: instance.Id, WAClient: sdk,
		Instance: instance, instanceRepository: repo, loggerWrapper: w.loggerWrapper, config: w.config, userInfoCache: w.userInfoCache}
	w.myClientPointer.Set(instance.Id, runtime)
	w.clientPointer.Set(instance.Id, sdk)
	delivered := make(chan string, 1)
	w.webhookProducer = resumeDisconnectProducer{delivered: delivered}
	runtime.registerSocketHandlers()
	defer sdk.RemoveEventHandlers()
	wrote := false
	repo.updateConnected = func(connected bool) { wrote = wrote || connected }
	runtime.instanceRepository = &onlineReuseRepository{resumeTestRepository: repo, confirm: func(_ *instance_model.Instance, verify func(*instance_model.Instance) error) error {
		if err := verify(instance); err != nil {
			return err
		}
		wrote = true
		return nil
	}}
	w.instanceRepository = runtime.instanceRepository
	sdk.DangerousInternals().DispatchEvent(&events.Connected{})
	if !wrote || instance.Connected {
		t.Fatal("the live saved socket must use the scoped writer")
	}
	select {
	case queue := <-delivered:
		if queue != instance.Id+".connected" {
			t.Fatalf("unexpected live socket delivery %q", queue)
		}
	case <-time.After(time.Second):
		t.Fatal("the scoped live socket did not publish Connected")
	}
	wrote = false
	frame.Close(0)
	sdk.DangerousInternals().DispatchEvent(&events.Connected{})
	if wrote || instance.Connected {
		t.Fatal("a delayed Connected event marked an already-closed socket online")
	}
	select {
	case queue := <-delivered:
		t.Fatalf("the closed socket emitted %q", queue)
	case <-time.After(40 * time.Millisecond):
	}
}

func TestResumeRetirementHandsOffObservedClosedSocketBeforeSDKDispatch(t *testing.T) {
	for _, manual := range []bool{false, true} {
		name := "remote close"
		if manual {
			name = "manual close"
		}
		t.Run(name, func(t *testing.T) {
			w, run, instance, repo := savedSessionWorker(t, "MESSAGE,CONNECTION")
			sdk := run.socket.Load()
			frame := authenticateResumeFixture(t, sdk)
			run.pairedJID.Store(&instance.Jid)
			run.connectFinished.Store(true)
			runtime := &MyClient{service: w, run: run, ctx: run.ctx, userID: instance.Id, WAClient: sdk,
				Instance: instance, instanceRepository: repo, loggerWrapper: w.loggerWrapper, config: w.config, userInfoCache: w.userInfoCache}
			delivered := make(chan string, 2)
			w.webhookProducer = resumeDisconnectProducer{delivered: delivered}
			runtime.registerSocketHandlers()
			w.myClientPointer.Set(instance.Id, runtime)
			w.clientPointer.Set(instance.Id, sdk)
			if manual {
				sdk.Disconnect()
			} else {
				// The remote transport has closed. Hold the SDK callback
				// until after the worker has released the instance slot.
				frame.Close(0)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			if err := w.ResumeQRSession(ctx, instance.Id, instance.Webhook, instance.Jid, ""); !errors.Is(err, ErrQRPairingPending) || run.ctx.Err() == nil {
				t.Fatalf("expected resume to retire the closed socket: %v", err)
			}
			runtime.disconnectSocket()
			w.finishClientRun(instance.Id, run)
			sdk.DangerousInternals().DispatchEvent(&events.Disconnected{})
			select {
			case queue := <-delivered:
				if manual || queue != instance.Id+".disconnected" {
					t.Fatalf("unexpected delivery %q for manual=%t", queue, manual)
				}
			case <-time.After(time.Second):
				if !manual {
					t.Fatal("resume handed off the slot without the observed remote disconnect")
				}
			}
			if run.autoReconnectPending.Load() || instance.DisconnectReason != "" {
				t.Fatal("late notification must not start another reconnect or bypass scoped retirement")
			}
		})
	}
}

func TestResumeRejectsRoutingChangeAfterCredentialRead(t *testing.T) {
	w, run, instance, repo := savedSessionWorker(t, "MESSAGE")
	sdk := run.socket.Load()
	authenticateResumeFixture(t, sdk)
	run.pairedJID.Store(&instance.Jid)
	run.connectFinished.Store(true)
	instance.Connected = true
	runtime := &MyClient{run: run, WAClient: sdk, Instance: instance}
	settings := webhookDeliverySettings(instance)
	settings.Webhook = "https://receiver.example.test/before"
	runtime.deliverySettings.Store(settings)
	w.myClientPointer.Set(instance.Id, runtime)
	w.clientPointer.Set(instance.Id, sdk)
	rotated := false
	repo.legacyRead = func(admitted *instance_model.Instance, read func(*instance_model.Instance) error) error {
		locked := *admitted
		if rotated {
			locked.Webhook = "https://receiver.example.test/renewed"
		}
		err := read(&locked)
		rotated = true
		return err
	}
	if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, instance.Jid, ""); !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("resume should refuse to replace runtime routing after a concurrent renewal: %v", err)
	}
	if runtime.webhookDeliveryInstance().Webhook != settings.Webhook || !sdk.IsConnected() {
		t.Fatal("resume refreshed superseded settings or retired the online worker")
	}
}

func TestSavedQRRetirementDoesNotReportItsOwnSocketClose(t *testing.T) {
	w, run, instance, repo := savedSessionWorker(t, "MESSAGE,CONNECTION")
	sdk := run.socket.Load()
	frame := authenticateResumeFixture(t, sdk)
	run.pairedJID.Store(&instance.Jid)
	run.connectFinished.Store(true)
	runtime := &MyClient{service: w, run: run, ctx: run.ctx, userID: instance.Id, WAClient: sdk,
		Instance: instance, instanceRepository: repo, loggerWrapper: w.loggerWrapper, config: w.config, userInfoCache: w.userInfoCache}
	delivered := make(chan string, 1)
	w.webhookProducer = resumeDisconnectProducer{delivered: delivered}
	runtime.registerSocketHandlers()
	w.myClientPointer.Set(instance.Id, runtime)
	w.clientPointer.Set(instance.Id, sdk)
	retirement := &savedSessionRetirement{owner: instance.ClientName, jid: instance.Jid}
	if !w.prepareResumeDisconnect(t.Context(), run, instance.Id, true, retirement) {
		t.Fatal("fixture could not prepare the socket retirement")
	}
	run.resumeRetirement = retirement
	run.cancel()
	// The SDK transport can close in response to the cancellation before
	// Disconnect marks the close as expected.
	internals := sdk.DangerousInternals()
	if !internals.IsExpectedDisconnect() {
		t.Fatal("retirement must mark its own close expected before canceling the SDK")
	}
	slot := reflect.ValueOf(sdk).Elem().FieldByName("socket")
	transport := *(**socket.NoiseSocket)(unsafe.Pointer(slot.UnsafeAddr()))
	frame.Close(0)
	internals.OnDisconnect(run.ctx, transport, true)
	runtime.disconnectSocket()
	w.finishClientRun(instance.Id, run)
	select {
	case queue := <-delivered:
		t.Fatalf("intentional retirement emitted %q for its own socket close", queue)
	case <-time.After(40 * time.Millisecond):
	}
}

func newSavedLegacyConnectedFixture(t *testing.T) (*whatsmeowService, *MyClient, *instance_model.Instance, *resumeTestRepository, *socket.FrameSocket, <-chan string) {
	t.Helper()
	w, run, instance, repo := savedSessionWorker(t, "MESSAGE,CONNECTION")
	sdk := run.socket.Load()
	frame := authenticateResumeFixture(t, sdk)
	run.connectFinished.Store(true)
	jid := instance.Jid
	run.pairedJID.Store(&jid)
	run.resumeBinding.Store((&ClientData{Instance: instance, resumeJID: jid,
		resumeCredentialFingerprint: qrauth.Fingerprint(sdk.Store), resumeWithMessages: true}).savedQRBinding())
	runtime := &MyClient{service: w, run: run, ctx: run.ctx, userID: instance.Id, WAClient: sdk,
		Instance: instance, instanceRepository: repo, loggerWrapper: w.loggerWrapper, config: w.config, userInfoCache: w.userInfoCache}
	w.myClientPointer.Set(instance.Id, runtime)
	w.clientPointer.Set(instance.Id, sdk)
	delivered := make(chan string, 2)
	w.webhookProducer = resumeDisconnectProducer{delivered: delivered}
	runtime.registerSocketHandlers()
	t.Cleanup(sdk.RemoveEventHandlers)
	return w, runtime, instance, repo, frame, delivered
}

func TestSavedLegacyConnectedRetriesTransientConfirmationOnSameSocket(t *testing.T) {
	w, runtime, instance, repo, _, delivered := newSavedLegacyConnectedFixture(t)
	var attempts atomic.Int32
	w.instanceRepository = &onlineReuseRepository{resumeTestRepository: repo, confirm: func(_ *instance_model.Instance, verify func(*instance_model.Instance) error) error {
		if attempts.Add(1) == 1 {
			return context.DeadlineExceeded
		}
		return verify(instance)
	}}
	sdk := runtime.WAClient
	sdk.DangerousInternals().DispatchEvent(&events.Connected{})
	sdk.DangerousInternals().DispatchEvent(&events.Connected{})
	select {
	case queue := <-delivered:
		if queue != instance.Id+".connected" || attempts.Load() != 2 {
			t.Fatalf("unexpected recovered confirmation: %q after %d attempts", queue, attempts.Load())
		}
	case <-time.After(2500 * time.Millisecond):
		t.Fatalf("online confirmation was not recovered, attempts=%d", attempts.Load())
	}
	if worker, _ := w.starts.Load(instance.Id); worker != runtime.run || !sdk.IsConnected() {
		t.Fatal("transient confirmation replaced the socket")
	}
	select {
	case queue := <-delivered:
		t.Fatalf("retry published the same confirmation twice: %q", queue)
	case <-time.After(40 * time.Millisecond):
	}
}

func TestSavedLegacyConnectedUsesSettingsUpdatedBeforeSDKEvent(t *testing.T) {
	for _, apply := range []bool{false, true} {
		name := "committed before runtime refresh"
		if apply {
			name = "already applied"
		}
		t.Run(name, func(t *testing.T) {
			w, runtime, instance, repo, _, delivered := newSavedLegacyConnectedFixture(t)
			configured := *instance
			configured.Webhook = "https://receiver.example.test/renewed"
			configured.Events = "ALL"
			repo.get = func(string) (*instance_model.Instance, error) { return &configured, nil }
			w.instanceRepository = &onlineReuseRepository{resumeTestRepository: repo, confirm: func(_ *instance_model.Instance, verify func(*instance_model.Instance) error) error {
				if err := verify(&configured); err != nil {
					return err
				}
				configured.Connected = true
				return nil
			}}
			target := make(chan string, 1)
			producer := w.webhookProducer.(resumeDisconnectProducer)
			producer.target = target
			w.webhookProducer = producer
			if apply {
				if err := w.StartConfiguredInstance(instance.Id); err != nil {
					t.Fatal(err)
				}
			}
			runtime.WAClient.DangerousInternals().DispatchEvent(&events.Connected{})
			if !configured.Connected {
				t.Fatal("authoritative delivery settings changed while the existing legacy socket was authenticating")
			}
			select {
			case queue := <-delivered:
				destination := <-target
				if queue != instance.Id+".connected" || destination != configured.Webhook {
					t.Fatalf("unexpected notification %q to %q", queue, destination)
				}
			case <-time.After(time.Second):
				t.Fatal("the same socket failed to publish Connected after updating settings")
			}
		})
	}
}

func TestSavedLegacyConnectedRetrySuppressesSocketClosedBeforeCommitReturns(t *testing.T) {
	w, runtime, instance, repo, frame, delivered := newSavedLegacyConnectedFixture(t)
	var attempts atomic.Int32
	closed := make(chan struct{})
	w.instanceRepository = &onlineReuseRepository{resumeTestRepository: repo, confirm: func(_ *instance_model.Instance, verify func(*instance_model.Instance) error) error {
		if attempts.Add(1) == 1 {
			return context.DeadlineExceeded
		}
		if err := verify(instance); err != nil {
			return err
		}
		frame.Close(0)
		close(closed)
		return nil
	}}
	runtime.WAClient.DangerousInternals().DispatchEvent(&events.Connected{})
	select {
	case <-closed:
	case <-time.After(2500 * time.Millisecond):
		t.Fatal("fixture did not close the socket after scoped verification")
	}
	select {
	case queue := <-delivered:
		t.Fatalf("a closed socket published %q after retry", queue)
	case <-time.After(60 * time.Millisecond):
	}
}

type scopedOfflineRepository struct {
	*resumeTestRepository
	assignment *instance_model.Instance
	unscoped   int
	scoped     [][3]string
}

func (r *scopedOfflineRepository) UpdateDisconnectedContext(context.Context, string, bool) error {
	r.unscoped++
	r.assignment.Connected = false
	return nil
}

func (r *scopedOfflineRepository) UpdateConnectedContext(_ context.Context, _ string, connected bool, reason string) error {
	r.unscoped++
	r.assignment.Connected = connected
	r.assignment.DisconnectReason = reason
	return nil
}

func (r *scopedOfflineRepository) MarkSavedQRDisconnected(_ context.Context, id, owner, jid string) error {
	r.scoped = append(r.scoped, [3]string{id, owner, jid})
	if [3]string{id, owner, jid} == ([3]string{r.assignment.Id, r.assignment.ClientName, r.assignment.Jid}) {
		r.assignment.Connected = false
	}
	return nil
}

func TestSavedOfflineTransitionUsesRetiringCompanion(t *testing.T) {
	for _, mode := range []string{"automatic reconnect", "resume fallback", "resume retirement"} {
		t.Run(mode, func(t *testing.T) {
			w, run, instance, repo := savedSessionWorker(t, "MESSAGE")
			w.killChannel = new(runtime_registry.Map[chan bool])
			previous := instance.Jid
			instance.Jid = "15550001838:3@s.whatsapp.net"
			instance.Connected = true
			offline := &scopedOfflineRepository{resumeTestRepository: repo, assignment: instance}
			w.instanceRepository = offline
			switch mode {
			case "automatic reconnect":
				w.starts.Delete(instance.Id)
				if err := w.restartClient(instance.Id, previous, ""); !errors.Is(err, ErrQRSessionUnavailable) {
					t.Fatalf("reconnect should refuse the newer assignment: %v", err)
				}
			case "resume fallback":
				run.cancel()
				close(run.stopped)
				if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, instance.Jid, ""); !errors.Is(err, ErrQRSessionUnavailable) {
					t.Fatalf("fixture should have no saved auth for the new assignment: %v", err)
				}
			case "resume retirement":
				run.connectFinished.Store(true)
				admission, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
				defer cancel()
				if err := w.ResumeQRSession(admission, instance.Id, instance.Webhook, instance.Jid, ""); !errors.Is(err, ErrQRPairingPending) {
					t.Fatalf("expected the old generation to retire: %v", err)
				}
				w.finishClientRun(instance.Id, run)
			}
			if offline.unscoped != 0 || len(offline.scoped) != 1 || offline.scoped[0] != ([3]string{instance.Id, instance.ClientName, previous}) ||
				!instance.Connected {
				t.Fatalf("retirement changed the newer assignment: scoped=%v, unscoped=%d, online=%t", offline.scoped, offline.unscoped, instance.Connected)
			}
		})
	}
}

func TestManualSavedDisconnectDoesNotRestoreStaleReason(t *testing.T) {
	w, run, instance, repo := savedSessionWorker(t, "MESSAGE")
	cached := *instance
	cached.DisconnectReason = "Reconnecting"
	instance.Connected = true
	run.resumeBinding.Store((&ClientData{Instance: &cached, resumeJID: cached.Jid}).savedQRBinding())
	offline := &scopedOfflineRepository{resumeTestRepository: repo, assignment: instance}
	w.instanceRepository = offline
	if err := w.recordWorkerDisconnect(t.Context(), run, &cached); err != nil {
		t.Fatal(err)
	}
	if instance.Connected || instance.DisconnectReason != "" || offline.unscoped != 0 {
		t.Fatalf("manual stop restored the previous reason or bypassed assignment scope: connected=%t, reason=%q, unscoped=%d",
			instance.Connected, instance.DisconnectReason, offline.unscoped)
	}
}

func TestSavedLegacyConnectedWaitsForBusyPostCommitProbe(t *testing.T) {
	w, runtime, instance, repo, _, delivered := newSavedLegacyConnectedFixture(t)
	attempts := 0
	w.instanceRepository = &onlineReuseRepository{resumeTestRepository: repo, confirm: func(_ *instance_model.Instance, verify func(*instance_model.Instance) error) error {
		attempts++
		if err := verify(instance); err != nil {
			return err
		}
		// Model a concurrent poll holding the probe as the row commit returns.
		runtime.run.socketProbe.Lock()
		return nil
	}}
	runtime.WAClient.DangerousInternals().DispatchEvent(&events.Connected{})
	select {
	case queue := <-delivered:
		runtime.run.socketProbe.Unlock()
		t.Fatalf("published %q before determining socket liveness", queue)
	case <-time.After(75 * time.Millisecond):
	}
	runtime.run.socketProbe.Unlock()
	select {
	case queue := <-delivered:
		if queue != instance.Id+".connected" || attempts != 1 {
			t.Fatalf("unexpected post-commit notification %q after %d writes", queue, attempts)
		}
	case <-time.After(time.Second):
		t.Fatal("a busy socket probe dropped Connected")
	}
}

func TestSavedQRRetirementPreservesQueuedSDKRemoteDisconnect(t *testing.T) {
	w, runtime, instance, _, frame, delivered := newSavedLegacyConnectedFixture(t)
	run := runtime.run
	sdk := runtime.WAClient
	retirement := &savedSessionRetirement{owner: instance.ClientName, jid: instance.Jid}
	if !w.prepareResumeDisconnect(t.Context(), run, instance.Id, true, retirement) {
		t.Fatal("fixture could not prepare the socket retirement")
	}
	run.resumeRetirement = retirement
	run.cancel()
	// Deliver a real event queued by the SDK before the intentional close
	// boundary. The old generation still owns its slot when it dispatches.
	frame.Close(0)
	sdk.DangerousInternals().DispatchEvent(&events.Disconnected{})
	runtime.disconnectSocket()
	w.finishClientRun(instance.Id, run)
	select {
	case queue := <-delivered:
		if queue != instance.Id+".disconnected" {
			t.Fatalf("unexpected delivery %q", queue)
		}
	case <-time.After(time.Second):
		t.Fatal("the retiring worker dropped the SDK's queued disconnect")
	}
}

func TestSavedLegacyConnectedTakesPrecedenceOverPushName(t *testing.T) {
	w, runtime, instance, repo, _, delivered := newSavedLegacyConnectedFixture(t)
	sdk := runtime.WAClient
	sdk.Store.PushName = "fixture"
	var attempts atomic.Int32
	pushConfirmed, releasePush, pushed := make(chan struct{}), make(chan struct{}), make(chan struct{})
	w.instanceRepository = &onlineReuseRepository{resumeTestRepository: repo, confirm: func(_ *instance_model.Instance, verify func(*instance_model.Instance) error) error {
		attempt := attempts.Add(1)
		err := verify(instance)
		if attempt == 1 {
			close(pushConfirmed)
			<-releasePush
		}
		return err
	}}
	go func() {
		sdk.DangerousInternals().DispatchEvent(&events.PushNameSetting{})
		close(pushed)
	}()
	<-pushConfirmed
	sdk.DangerousInternals().DispatchEvent(&events.Connected{})
	close(releasePush)
	<-pushed
	select {
	case queue := <-delivered:
		if queue != instance.Id+".connected" || attempts.Load() != 2 {
			t.Fatalf("expected one authenticated notification, got %q after %d attempts", queue, attempts.Load())
		}
	case <-time.After(time.Second):
		t.Fatal("the push-name confirmation suppressed the actual authenticated event")
	}
	select {
	case queue := <-delivered:
		t.Fatalf("superseded push-name confirmation also emitted %q", queue)
	case <-time.After(40 * time.Millisecond):
	}
}

func TestSavedLegacyConnectedSurvivesAdmissionPolicyUpgrade(t *testing.T) {
	w, runtime, instance, repo, _, delivered := newSavedLegacyConnectedFixture(t)
	auto := *runtime.run.resumeBinding.Load()
	auto.requireMessages = false
	runtime.run.resumeBinding.Store(&auto)
	w.instanceRepository = &onlineReuseRepository{resumeTestRepository: repo, confirm: func(_ *instance_model.Instance, verify func(*instance_model.Instance) error) error {
		if err := verify(instance); err != nil {
			return err
		}
		resumed := auto
		resumed.requireMessages = true
		runtime.run.resumeBinding.Store(&resumed)
		return nil
	}}
	runtime.WAClient.DangerousInternals().DispatchEvent(&events.Connected{})
	select {
	case queue := <-delivered:
		if queue != instance.Id+".connected" {
			t.Fatalf("unexpected delivery %q", queue)
		}
	case <-time.After(time.Second):
		t.Fatal("changing only admission policy dropped Connected for the same socket")
	}
}

func TestSavedLegacyConnectedRevalidatesWebhookAfterConfirmation(t *testing.T) {
	w, runtime, instance, repo, _, delivered := newSavedLegacyConnectedFixture(t)
	configured := *instance
	repo.get = func(string) (*instance_model.Instance, error) { return &configured, nil }
	w.instanceRepository = &onlineReuseRepository{resumeTestRepository: repo, confirm: func(_ *instance_model.Instance, verify func(*instance_model.Instance) error) error {
		if err := verify(&configured); err != nil {
			return err
		}
		configured.Webhook = "https://receiver.example.test/replacement"
		return nil
	}}
	target := make(chan string, 1)
	producer := w.webhookProducer.(resumeDisconnectProducer)
	producer.target = target
	w.webhookProducer = producer
	runtime.WAClient.DangerousInternals().DispatchEvent(&events.Connected{})
	select {
	case <-delivered:
		if destination := <-target; destination != configured.Webhook {
			t.Fatalf("Connected was delivered to the superseded callback %q", destination)
		}
	case <-time.After(time.Second):
		t.Fatal("the current receiver did not get Connected")
	}
}

type legacyDeliveryRaceRepository struct {
	*onlineReuseRepository
	deliver func(*instance_model.Instance, func(*instance_model.Instance) error) error
}

func (r *legacyDeliveryRaceRepository) WithQRLegacyAssignment(_ context.Context, expected *instance_model.Instance, read func(*instance_model.Instance) error) error {
	return r.deliver(expected, read)
}

func TestSavedLegacyConnectedUsesNewerSocketEpochDuringDelivery(t *testing.T) {
	w, runtime, instance, repo, _, delivered := newSavedLegacyConnectedFixture(t)
	var confirmations, deliveries atomic.Int32
	firstDelivery, release := make(chan struct{}), make(chan struct{})
	w.instanceRepository = &legacyDeliveryRaceRepository{
		onlineReuseRepository: &onlineReuseRepository{resumeTestRepository: repo, confirm: func(_ *instance_model.Instance, verify func(*instance_model.Instance) error) error {
			confirmations.Add(1)
			return verify(instance)
		}},
		deliver: func(_ *instance_model.Instance, read func(*instance_model.Instance) error) error {
			if deliveries.Add(1) == 1 {
				close(firstDelivery)
				<-release
			}
			return read(instance)
		},
	}
	sdk := runtime.WAClient
	sdk.DangerousInternals().DispatchEvent(&events.Connected{})
	select {
	case <-firstDelivery:
	case <-time.After(time.Second):
		t.Fatal("the first notification did not reach the held delivery read")
	}
	// A 515 performs another Noise handshake on the same SDK client.
	runtime.run.socketEpoch.Add(1)
	sdk.DangerousInternals().DispatchEvent(&events.Connected{})
	close(release)
	select {
	case queue := <-delivered:
		if queue != instance.Id+".connected" || confirmations.Load() != 2 {
			t.Fatalf("unexpected newer notification %q after %d confirmations", queue, confirmations.Load())
		}
	case <-time.After(time.Second):
		t.Fatal("the older notification suppressed a newer socket epoch")
	}
	select {
	case queue := <-delivered:
		t.Fatalf("an obsolete epoch also published %q", queue)
	case <-time.After(40 * time.Millisecond):
	}
}

func TestSavedLegacyConnectedRechecksRouteAfterRemovalFence(t *testing.T) {
	w, runtime, instance, repo, _, delivered := newSavedLegacyConnectedFixture(t)
	runtime.run.writes = &instanceWrites{}
	current := *instance
	fence := &qrRemovalFence{done: make(chan struct{})}
	entered := make(chan struct{})
	var reads atomic.Int32
	w.instanceRepository = &legacyDeliveryRaceRepository{
		onlineReuseRepository: &onlineReuseRepository{resumeTestRepository: repo, confirm: func(_ *instance_model.Instance, verify func(*instance_model.Instance) error) error {
			return verify(instance)
		}},
		deliver: func(_ *instance_model.Instance, read func(*instance_model.Instance) error) error {
			err := read(&current)
			if reads.Add(1) == 1 {
				runtime.run.writes.fence.Store(fence)
				close(entered)
			}
			return err
		},
	}
	target := make(chan string, 1)
	producer := w.webhookProducer.(resumeDisconnectProducer)
	producer.target = target
	w.webhookProducer = producer
	runtime.WAClient.DangerousInternals().DispatchEvent(&events.Connected{})
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("fixture did not hold delivery at the removal fence")
	}
	current.Webhook = "https://receiver.example.test/after-rejected-removal"
	close(fence.done)
	select {
	case <-delivered:
		if destination := <-target; destination != current.Webhook || reads.Load() != 2 {
			t.Fatalf("delivered to %q after %d route reads", destination, reads.Load())
		}
	case <-time.After(time.Second):
		t.Fatal("the valid current receiver did not get Connected")
	}
}

func TestSavedSessionHandshakeInvalidatesPreviousSocketEpoch(t *testing.T) {
	w, run, instance, repo := savedSessionWorker(t, "MESSAGE")
	w.killChannel = new(runtime_registry.Map[chan bool])
	run.data = &ClientData{Instance: instance, resumeJID: instance.Jid, resumeWithMessages: true,
		resumeCredentialFingerprint: qrauth.Fingerprint(run.socket.Load().Store)}
	run.resumeBinding.Store(run.data.savedQRBinding())
	reads := 0
	repo.legacyRead = func(expected *instance_model.Instance, read func(*instance_model.Instance) error) error {
		reads++
		err := read(expected)
		if reads == 2 {
			run.cancel() // Exercise the actual SDK hook without dialing WhatsApp.
			published := w.myClientPointer.Get(instance.Id)
			if published == nil {
				t.Fatal("worker did not reach the SDK configuration")
			}
			before := run.socketEpoch.Load()
			if payload := published.WAClient.GetClientPayload(); payload == nil || run.socketEpoch.Load() <= before {
				t.Error("a new Noise handshake kept the previous socket proof current")
			}
		}
		return err
	}
	w.runClient(run.data, run)
	if reads != 2 {
		t.Fatalf("expected exact publication, saw %d reads", reads)
	}
}

type savedRetirementFailureRepository struct {
	*resumeTestRepository
	writeOffline func(string, string, string) error
}

func (r *savedRetirementFailureRepository) MarkSavedQRDisconnected(_ context.Context, id, owner, jid string) error {
	return r.writeOffline(id, owner, jid)
}

func TestResumeRetriesFailedRetirementBeforeReplacingWorker(t *testing.T) {
	w, run, instance, repo := savedSessionWorker(t, "MESSAGE")
	run.connectFinished.Store(true)
	instance.Proxy = `{"required":true,"host":"new-proxy.example.test","port":"8080"}`
	previousProxy := "old-proxy"
	run.socketProxyFingerprint.Store(&previousProxy)
	instance.Connected = true
	attempts := 0
	w.instanceRepository = &savedRetirementFailureRepository{resumeTestRepository: repo, writeOffline: func(id, owner, jid string) error {
		attempts++
		if id != instance.Id || owner != instance.ClientName || jid != instance.Jid {
			t.Fatal("the retry did not preserve the retiring assignment")
		}
		if attempts == 1 {
			return context.DeadlineExceeded
		}
		instance.Connected = false
		return nil
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if err := w.ResumeQRSession(ctx, instance.Id, instance.Webhook, instance.Jid, ""); !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("expected the previous worker to retire first: %v", err)
	}
	w.finishClientRun(instance.Id, run)
	if attempts != 1 || !instance.Connected {
		t.Fatal("fixture did not leave a failed offline write")
	}
	reads := 0
	repo.get = func(string) (*instance_model.Instance, error) {
		reads++
		snapshot := *instance
		if reads > 1 {
			// The replacement proof becomes unavailable after admission.
			snapshot.DisconnectReason = events.ConnectFailureMainDeviceGone.String()
		}
		return &snapshot, nil
	}
	if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, instance.Jid, ""); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Fatalf("the replacement must refuse the unavailable credential: %v", err)
	}
	if attempts != 2 || instance.Connected {
		t.Fatalf("failed replacement left the retired assignment online after %d offline writes", attempts)
	}
}

func TestDuplicateSavedResumeJoinsWithoutRequalifyingPendingStart(t *testing.T) {
	w, run, instance, repo := savedSessionWorker(t, "MESSAGE")
	cd := &ClientData{Instance: instance, resumeJID: instance.Jid, resumeWithMessages: true,
		resumeCredentialFingerprint: qrauth.Fingerprint(run.socket.Load().Store)}
	run.data = cd
	run.resumeBinding.Store(cd.savedQRBinding())
	run.socket.Store(nil)
	reads := 0
	repo.get = func(string) (*instance_model.Instance, error) {
		reads++
		return nil, context.DeadlineExceeded
	}
	if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, instance.Jid, ""); err != nil || reads != 0 {
		t.Fatalf("the duplicate delayed the admitted worker with %d reads: %v", reads, err)
	}
	if run.ctx.Err() != nil || run.resumeBinding.Load().routing.webhook != instance.Webhook {
		t.Fatal("the duplicate changed the admitted worker")
	}
}

func TestSavedLegacyWorkerReloadStopsUnderSQLiteWriteLock(t *testing.T) {
	w, run, instance, _ := savedSessionWorker(t, "MESSAGE")
	dir, raw, devices := newQRUnlinkFixtureStore(t)
	w.exPath, w.deviceStore.store = dir, devices
	jid, _ := types.ParseJID(instance.Jid)
	device := devices.NewDevice()
	device.ID = &jid
	saveHistoryTestDevice(t, device)
	run.data = &ClientData{Instance: instance, resumeJID: instance.Jid, resumeWithMessages: true,
		resumeCredentialFingerprint: qrauth.Fingerprint(device)}
	run.resumeBinding.Store(run.data.savedQRBinding())
	writer, err := raw.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if _, err := writer.ExecContext(t.Context(), "PRAGMA journal_mode=DELETE; BEGIN EXCLUSIVE; UPDATE whatsmeow_device SET push_name = 'held'"); err != nil {
		t.Fatal(err)
	}
	defer writer.ExecContext(t.Context(), "ROLLBACK")
	run.ctx, run.cancel = context.WithTimeout(t.Context(), 80*time.Millisecond)
	defer run.cancel()
	go w.runClient(run.data, run)
	select {
	case <-run.stopped:
		if w.myClientPointer.Get(instance.Id) != nil {
			t.Fatal("an unread credential reached socket publication")
		}
	case <-time.After(600 * time.Millisecond):
		_, _ = writer.ExecContext(t.Context(), "ROLLBACK")
		select {
		case <-run.stopped:
		case <-time.After(time.Second):
		}
		t.Fatal("the worker retained its runtime slot after the SQLite read expired")
	}
}

func TestTerminalQRDeleteRemovesStoppedWorkerWithFailedOfflineWrite(t *testing.T) {
	w, run, instance, repo := savedSessionWorker(t, "MESSAGE")
	w.killChannel = new(runtime_registry.Map[chan bool])
	run.resumeRetirement = &savedSessionRetirement{owner: instance.ClientName, jid: instance.Jid}
	w.instanceRepository = &savedRetirementFailureRepository{resumeTestRepository: repo, writeOffline: func(string, string, string) error {
		return context.DeadlineExceeded
	}}
	w.finishClientRun(instance.Id, run)
	if current, _ := w.starts.Load(instance.Id); current != run {
		t.Fatal("fixture must retain the failed offline write")
	}
	w.finishQRRetirement(instance.Id, instance, nil)
	if _, found := w.starts.Load(instance.Id); found {
		t.Fatal("a terminal deletion retained the stopped worker and its obsolete retry")
	}
}

func TestSavedLegacySQLiteReloadKeepsRuntimeWriterAndSessionStores(t *testing.T) {
	w, _, instance, _ := savedSessionWorker(t, "MESSAGE")
	dir, _, devices := newQRUnlinkFixtureStore(t)
	w.exPath = dir
	jid, _ := types.ParseJID(instance.Jid)
	original := devices.NewDevice()
	original.ID = &jid
	saveHistoryTestDevice(t, original)
	loaded, err := w.loadSavedLegacyDevice(t.Context(), devices, instance)
	if err != nil || qrauth.Fingerprint(loaded) != qrauth.Fingerprint(original) {
		t.Fatalf("the bounded read did not recover the expected credential: %v", err)
	}
	if _, err := loaded.PreKeys.UploadedPreKeyCount(t.Context()); err != nil {
		t.Fatalf("the session stores still use the disposable reader: %v", err)
	}
	loaded.PushName = "restored writer"
	if err := loaded.Save(t.Context()); err != nil {
		t.Fatal(err)
	}
	current, err := devices.GetDevice(t.Context(), jid)
	if err != nil || current == nil || current.PushName != loaded.PushName {
		t.Fatalf("metadata did not reach the runtime writer: %v", err)
	}
}
