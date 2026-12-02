package instance_service

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/passkey/ceremony"
	"github.com/evolution-foundation/evolution-go/pkg/runtime"
	whatsmeow_service "github.com/evolution-foundation/evolution-go/pkg/whatsmeow/service"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"gorm.io/gorm"
)

type lifecycleRepository struct {
	instance_repository.InstanceRepository
}

func (*lifecycleRepository) GetInstanceByID(id string) (*instance_model.Instance, error) {
	return &instance_model.Instance{Id: id}, nil
}
func (r *lifecycleRepository) GetInstanceByIDContext(_ context.Context, id string) (*instance_model.Instance, error) {
	return r.GetInstanceByID(id)
}
func (*lifecycleRepository) Delete(context.Context, *instance_model.Instance, string, instance_repository.QRUnlinkCredentialLookup) (string, *instance_model.Instance, error) {
	return instance_repository.QRDeleted, nil, nil
}
func (*lifecycleRepository) ReadQRDeleteReceipt(context.Context, string, string, string, string) (instance_model.QRDeleteReceipt, error) {
	return instance_model.QRDeleteReceipt{Outcome: instance_repository.QRDeleted}, nil
}

type createResponseRepository struct {
	instance_repository.InstanceRepository
	stored instance_model.Instance
}

func (r *createResponseRepository) Create(instance instance_model.Instance) (*instance_model.Instance, error) {
	r.stored = instance
	return &r.stored, nil
}

func TestLegacyCreateKeepsDefaultProxyCredentialsOnTheHost(t *testing.T) {
	repo := &createResponseRepository{}
	service := instances{instanceRepository: repo, config: &config.Config{
		ProxyHost: "proxy.fixture.test", ProxyPort: "1080", ProxyUsername: "fixture-user", ProxyPassword: "fixture-password",
	}}
	created, err := service.Create(&CreateStruct{Name: "fixture", Token: "fixture"})
	if err != nil || created.Proxy != "null" {
		t.Fatalf("legacy create exposed an inherited proxy: %v", err)
	}
	if !strings.Contains(repo.stored.Proxy, "fixture-password") {
		t.Fatal("the runtime lost the configured default proxy")
	}
}

func TestLegacyDeleteReceiptCanBeReadWithoutAHostName(t *testing.T) {
	const id = "ab2874ed-0f43-4c9c-bb07-6701bcb66518"
	svc := instances{instanceRepository: &lifecycleRepository{}, config: &config.Config{}}
	receipt, err := svc.ReadQRDelete(t.Context(), id, instance_repository.LegacyQRDeleteOperationID(id))
	if err != nil || receipt.Outcome != instance_repository.QRDeleted {
		t.Fatalf("legacy receipt was rejected on an unnamed host: %v", err)
	}
	if _, err := svc.ReadQRDelete(t.Context(), id, id); !errors.Is(err, ErrQRHostIdentityRequired) {
		t.Fatalf("an exact QR command could be read on an unnamed host: %v", err)
	}
}

type retiredLegacyDeleteRepository struct {
	lifecycleRepository
	instanceID string
	owner      string
}

func (*retiredLegacyDeleteRepository) GetInstanceByIDContext(context.Context, string) (*instance_model.Instance, error) {
	return nil, gorm.ErrRecordNotFound
}

func (r *retiredLegacyDeleteRepository) ReadQRDeleteReceipt(_ context.Context, id, operationID, owner, _ string) (instance_model.QRDeleteReceipt, error) {
	if id != r.instanceID || operationID != instance_repository.LegacyQRDeleteOperationID(id) || owner != r.owner {
		return instance_model.QRDeleteReceipt{}, gorm.ErrRecordNotFound
	}
	return instance_model.QRDeleteReceipt{Outcome: instance_repository.QRDeleted, UnlinkPending: true}, nil
}

func TestLegacyDeleteReplaysItsReceiptAfterTheInstanceIsGone(t *testing.T) {
	const id = "ab2874ed-0f43-4c9c-bb07-6701bcb66518"
	repo := &retiredLegacyDeleteRepository{instanceID: id, owner: "fixture-host"}
	service := instances{instanceRepository: repo, config: &config.Config{ClientName: repo.owner}}
	receipt, err := service.Delete(t.Context(), "{"+id+"}")
	if err != nil || !receipt.UnlinkPending || receipt.OperationID != instance_repository.LegacyQRDeleteOperationID(id) {
		t.Fatalf("the repeated delete lost its receipt: %v", err)
	}
	service.config = &config.Config{ClientName: "different-host"}
	if _, err := service.Delete(t.Context(), id); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("a host read a foreign deletion receipt: %v", err)
	}
}

type legacyDeleteDeadlineRepository struct {
	lifecycleRepository
	deadline time.Time
}

func (r *legacyDeleteDeadlineRepository) Delete(ctx context.Context, instance *instance_model.Instance, _ string, lookup instance_repository.QRUnlinkCredentialLookup) (string, *instance_model.Instance, error) {
	r.deadline, _ = ctx.Deadline()
	_, err := lookup(ctx, instance.Jid)
	return instance_repository.QRDeleted, nil, err
}

type legacyDeleteDeadlineRuntime struct {
	lifecycleService
	deadline time.Time
}

func (r *legacyDeleteDeadlineRuntime) QRUnlinkCredential(ctx context.Context, _ string) (instance_model.QRUnlinkCredential, error) {
	r.deadline, _ = ctx.Deadline()
	return instance_model.QRUnlinkCredential{}, nil
}

func TestLegacyDeleteBoundsOnlyTheCredentialLookup(t *testing.T) {
	repo := &legacyDeleteDeadlineRepository{}
	runtime := &legacyDeleteDeadlineRuntime{lifecycleService: lifecycleService{clear: func() error { return nil }}}
	svc := instances{instanceRepository: repo, whatsmeowService: runtime, config: &config.Config{}}
	deadline := time.Now().Add(time.Minute)
	ctx, cancel := context.WithDeadline(t.Context(), deadline)
	defer cancel()
	if _, err := svc.Delete(ctx, "fixture"); err != nil {
		t.Fatal(err)
	}
	if !repo.deadline.Equal(deadline) {
		t.Fatalf("bulk delete replaced the request deadline: %v", repo.deadline)
	}
	if remaining := time.Until(runtime.deadline); remaining <= 0 || remaining > 5*time.Second {
		t.Fatalf("credential lookup has the wrong deadline: %v", runtime.deadline)
	}
}

type lifecycleService struct {
	whatsmeow_service.WhatsmeowService
	clear        func() error
	reconnect    func() error
	directStarts int
}

func (s *lifecycleService) RemoveQRInstance(_ context.Context, _ string, _ bool, commit func(func() bool) (string, *instance_model.Instance, error)) error {
	_, _, err := commit(func() bool { return false })
	if err != nil {
		return err
	}
	return s.clear()
}

func (s *lifecycleService) ClearInstanceCache(string, string) error   { return s.clear() }
func (s *lifecycleService) ForceUpdateJid(string, string) error       { return nil }
func (s *lifecycleService) ReconnectClient(string) error              { return s.reconnect() }
func (s *lifecycleService) StartClient(*whatsmeow_service.ClientData) { s.directStarts++ }
func (*lifecycleService) SnapshotAuthenticatedSession(context.Context, string, string) (string, func() bool) {
	return "", nil
}

type foreignLegacyDeleteRepository struct {
	lifecycleRepository
}

func (*foreignLegacyDeleteRepository) GetInstanceByIDContext(_ context.Context, id string) (*instance_model.Instance, error) {
	return &instance_model.Instance{Id: id, Jid: "15551234567:3@s.whatsapp.net", ClientName: "saved-host"}, nil
}

func TestUnnamedLegacyDeleteRequiresALocalAuthenticatedSession(t *testing.T) {
	svc := instances{config: &config.Config{}, instanceRepository: &foreignLegacyDeleteRepository{},
		whatsmeowService: &lifecycleService{clear: func() error { return nil }}}
	if _, err := svc.Delete(t.Context(), "fixture"); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("unnamed host could delete a session it never restored: %v", err)
	}
}

type legacyDeleteCredentialRepository struct {
	foreignLegacyDeleteRepository
	committed bool
}

func (r *legacyDeleteCredentialRepository) Delete(ctx context.Context, instance *instance_model.Instance, _ string, lookup instance_repository.QRUnlinkCredentialLookup) (string, *instance_model.Instance, error) {
	if _, err := lookup(ctx, instance.Jid); err != nil {
		return "", nil, err
	}
	r.committed = true
	return instance_repository.QRDeleted, nil, nil
}

type legacyDeleteCredentialRuntime struct {
	lifecycleService
	fingerprint string
}

func (*legacyDeleteCredentialRuntime) SnapshotAuthenticatedSession(context.Context, string, string) (string, func() bool) {
	return "authenticated", func() bool { return true }
}

func (s *legacyDeleteCredentialRuntime) QRUnlinkCredential(context.Context, string) (instance_model.QRUnlinkCredential, error) {
	return instance_model.QRUnlinkCredential{Fingerprint: s.fingerprint}, nil
}

func TestUnnamedLegacyDeleteRequiresTheAuthenticatedCredential(t *testing.T) {
	for _, fingerprint := range []string{"authenticated", "replacement"} {
		t.Run(fingerprint, func(t *testing.T) {
			repo := &legacyDeleteCredentialRepository{}
			runtime := &legacyDeleteCredentialRuntime{
				lifecycleService: lifecycleService{clear: func() error { return nil }}, fingerprint: fingerprint,
			}
			svc := instances{config: &config.Config{}, instanceRepository: repo, whatsmeowService: runtime}
			_, err := svc.Delete(t.Context(), "fixture")
			if fingerprint == "authenticated" {
				if err != nil || !repo.committed {
					t.Fatalf("the authenticated credential could not be deleted: %v", err)
				}
			} else if !errors.Is(err, gorm.ErrRecordNotFound) || repo.committed {
				t.Fatalf("the unnamed host accepted a replacement credential: %v", err)
			}
		})
	}
}

type getQRRepository struct {
	lifecycleRepository
	codes []string
}

func (r *getQRRepository) GetInstanceByID(id string) (*instance_model.Instance, error) {
	code := r.codes[0]
	if len(r.codes) > 1 {
		r.codes = r.codes[1:]
	}
	return &instance_model.Instance{Id: id, Qrcode: code}, nil
}

type getQRRuntime struct {
	lifecycleService
	client *whatsmeow.Client
	live   bool
}

func (s *getQRRuntime) PairingClient(string) *whatsmeow.Client { return s.client }
func (s *getQRRuntime) HasQRWorker(string) bool                { return s.live }

func (*getQRRuntime) PasskeyCeremonyStore() *ceremony.Store { return nil }

func TestGetQRRequiresALiveWorker(t *testing.T) {
	const qr = "image|code"
	for _, tc := range []struct {
		name  string
		codes []string
		live  bool
	}{
		{"active", []string{qr}, true},
		{"expired on first read", []string{qr}, false},
		{"expired on retry", []string{"", qr}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{LogDirectory: t.TempDir()}
			runtime := &getQRRuntime{client: whatsmeow.NewClient(&store.Device{}, nil), live: tc.live}
			svc := instances{config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
				instanceRepository: &getQRRepository{codes: tc.codes}, whatsmeowService: runtime}
			code, err := svc.GetQr(&instance_model.Instance{Id: "fixture"})
			if tc.live {
				if err != nil || code == nil || code.Code != "code" {
					t.Fatalf("the current QR was unavailable: %v", err)
				}
			} else if err == nil || code != nil {
				t.Fatal("returned a persisted QR from an expired worker")
			}
		})
	}
}

func TestExactConnectRequiresAnOwningHost(t *testing.T) {
	svc := instances{config: &config.Config{}}
	if _, _, _, err := svc.ConnectByID(&ConnectStruct{}, "exact"); !errors.Is(err, ErrQRHostIdentityRequired) {
		t.Fatalf("an unconfigured host may not start exact provisioning: %v", err)
	}
	svc = instances{config: &config.Config{ClientName: "another-host"}, instanceRepository: &lifecycleRepository{}}
	if _, _, _, err := svc.ConnectByID(&ConnectStruct{}, "exact"); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("a foreign host may not start exact provisioning: %v", err)
	}
}

type webhookRenewalRepository struct {
	lifecycleRepository
	stored instance_model.Instance
}

func (r *webhookRenewalRepository) GetInstanceByID(string) (*instance_model.Instance, error) {
	current := r.stored
	return &current, nil
}

func (r *webhookRenewalRepository) RenewWebhookAuthorization(_ context.Context, id, owner, previous, next string) error {
	if id != r.stored.Id || owner != r.stored.ClientName || previous != r.stored.Webhook {
		return instance_repository.ErrInstanceWebhookConflict
	}
	r.stored.Webhook = next
	return nil
}

type webhookRenewalRuntime struct {
	whatsmeow_service.WhatsmeowService
	refreshed string
	err       error
}

func (r *webhookRenewalRuntime) UpdateInstanceSettings(id string) error {
	r.refreshed = id
	return r.err
}

func TestAdminRenewsWebhookAuthorizationWithoutRestartingPairing(t *testing.T) {
	const origin = "https://api.example.test"
	const id = "10000000-0000-4000-8000-000000000001"
	const previous = origin + "/whatsapp/webhook?service_provider_id=provider-test"
	const next = previous + "&evolution_go_authorization=62128dce11dee90e7ffdf03b5768c00e59086d81798dcd6e70ac814b5b295974"
	repo := &webhookRenewalRepository{stored: instance_model.Instance{
		Id: id, ClientName: "host", Connected: true, Webhook: previous,
		Jid: "fixture-device", Events: "MESSAGE",
	}}
	runtime := &webhookRenewalRuntime{}
	svc := instances{config: &config.Config{
		ClientName: "host", WebhookSigningOrigin: origin,
		WebhookSigningSecret: "synthetic-evolution-delivery-secret",
	}, instanceRepository: repo, whatsmeowService: runtime}
	request := &ConnectStruct{WebhookUrl: next, RenewWebhookAuthorization: true}
	if _, _, _, err := svc.Connect(request, &repo.stored); !errors.Is(err, ErrInstanceWebhookConflict) {
		t.Fatalf("instance-token route accepted administrative renewal: %v", err)
	}
	for i := 0; i < 2; i++ {
		updated, jid, events, err := svc.ConnectByID(request, id)
		if err != nil || updated.Webhook != next || jid != "fixture-device" || events != "MESSAGE" ||
			runtime.refreshed != id || !repo.stored.Connected {
			t.Fatalf("failed to refresh the webhook configuration while preserving the session: %v", err)
		}
	}
	repo.stored.Webhook = previous
	runtime.err = whatsmeow_service.ErrInstanceRuntimeUnavailable
	if updated, _, _, err := svc.ConnectByID(request, id); err != nil || updated.Webhook != next ||
		repo.stored.Webhook != next {
		t.Fatalf("persisted renewal must succeed when no worker is running: %v", err)
	}
	repo.stored.Connected = false
	if _, _, _, err := svc.ConnectByID(request, id); !errors.Is(err, ErrInstanceWebhookConflict) {
		t.Fatalf("renewal accepted an unfinished pairing: %v", err)
	}
}

type legacyConnectRepository struct {
	lifecycleRepository
	configured instance_model.Instance
}

func (r *legacyConnectRepository) UpdateConnectionSettings(_ context.Context, desired *instance_model.Instance, _ bool) error {
	r.configured = *desired
	return nil
}

type legacyConnectRuntime struct {
	lifecycleService
	started string
}

func (r *legacyConnectRuntime) StartConfiguredInstance(id string) error {
	r.started = id
	return nil
}

func TestLegacyConnectCanConfigureRestoredInstanceOnUnnamedHost(t *testing.T) {
	if os.Getenv("EVOLUTION_LEGACY_CONNECT_CHILD") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestLegacyConnectCanConfigureRestoredInstanceOnUnnamedHost$")
		cmd.Env = append(os.Environ(), "EVOLUTION_LEGACY_CONNECT_CHILD=1")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("initialized connection test: %v\n%s", err, output)
		}
		return
	}
	cfg := &config.Config{LogDirectory: t.TempDir(), WhatsappVersionMajor: 2, WhatsappVersionMinor: 3000, WhatsappVersionPatch: 1052878631}
	if err := whatsmeow_service.InitializeWAVersion(cfg); err != nil {
		t.Fatal(err)
	}
	repo := &legacyConnectRepository{}
	runtime := &legacyConnectRuntime{}
	svc := instances{config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg), instanceRepository: repo, whatsmeowService: runtime}
	instance := instance_model.Instance{Id: "fixture", ClientName: "saved-host", Connected: true, Jid: "15551234567:3@s.whatsapp.net"}
	data := &ConnectStruct{WebhookUrl: "http://fixture.invalid", Subscribe: []string{"CONNECTION"}}
	if _, _, _, err := svc.Connect(data, &instance); err != nil {
		t.Fatalf("unnamed legacy host could not update its restored instance: %v", err)
	}
	if repo.configured.ClientName != "saved-host" || repo.configured.Webhook != data.WebhookUrl ||
		repo.configured.Events != "CONNECTION" || runtime.started != instance.Id {
		t.Fatal("the legacy webhook or subscriptions were not applied")
	}
	pending := instance.Jid
	instance.PendingPairingJID = &pending
	if _, _, _, err := svc.Connect(data, &instance); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("unnamed host accessed a foreign pending pairing: %v", err)
	}
	instance.PendingPairingJID = nil
	svc.config.ClientName = "other-host"
	if _, _, _, err := svc.Connect(data, &instance); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("named host accessed a foreign instance: %v", err)
	}
}

func TestDeleteRetiresWorkerBeforeDiscardingItsChannel(t *testing.T) {
	kill := make(chan bool)
	service := &lifecycleService{clear: func() error {
		select {
		case _, open := <-kill:
			if !open {
				t.Error("deletion closed the callback's channel before retirement")
			}
		default:
		}
		return nil
	}}
	svc := instances{instanceRepository: &lifecycleRepository{}, whatsmeowService: service,
		killChannel: runtime_registry.NewMap(map[string]chan bool{"test": kill})}
	if _, err := svc.Delete(t.Context(), "test"); err != nil {
		t.Fatal(err)
	}
}

func TestForceReconnectUsesSerializedLifecycle(t *testing.T) {
	// Version initialization is process-global; keep the readiness test's fresh
	// process contract intact by running this initialized case in its own process.
	if os.Getenv("EVOSYNC_FORCE_RECONNECT_CHILD") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestForceReconnectUsesSerializedLifecycle$")
		cmd.Env = append(os.Environ(), "EVOSYNC_FORCE_RECONNECT_CHILD=1")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("initialized lifecycle test: %v\n%s", err, output)
		}
		return
	}
	if err := whatsmeow_service.InitializeWAVersion(&config.Config{WhatsappVersionMajor: 2, WhatsappVersionMinor: 3000, WhatsappVersionPatch: 1052878631}); err != nil {
		t.Fatal(err)
	}
	want := errors.New("serialized lifecycle reached")
	service := &lifecycleService{reconnect: func() error { return want }}
	svc := instances{instanceRepository: &lifecycleRepository{}, whatsmeowService: service, config: &config.Config{},
		clientPointer: runtime_registry.NewMap(map[string]*whatsmeow.Client{"test": whatsmeow.NewClient(&store.Device{}, nil)}),
		killChannel:   runtime_registry.NewMap(map[string]chan bool{"test": make(chan bool, 1)})}
	err := svc.ForceReconnect("test", "synthetic")
	if !errors.Is(err, want) || service.directStarts != 0 {
		t.Fatalf("force reconnect bypassed serialized retirement: error=%v direct_starts=%d", err, service.directStarts)
	}
}

func TestDisconnectAcknowledgesOnlyAfterWorkerRetirement(t *testing.T) {
	kill := make(chan bool)
	stopReceived, finishCleanup := make(chan struct{}), make(chan struct{})
	go func() { <-kill; close(stopReceived) }()
	service := &lifecycleService{clear: func() error { <-finishCleanup; return nil }}
	svc := instances{killChannel: runtime_registry.NewMap(map[string]chan bool{"test": kill}), whatsmeowService: service}
	returned := make(chan error, 1)
	go func() { returned <- svc.stopAndWait(&instance_model.Instance{Id: "test"}) }()
	<-stopReceived
	select {
	case <-returned:
		close(finishCleanup)
		t.Fatal("disconnect acknowledged while old worker cleanup was still pending")
	case <-time.After(100 * time.Millisecond):
	}
	close(finishCleanup)
	select {
	case err := <-returned:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("disconnect did not complete after retirement")
	}
}

type deleteRecoveryRepository struct {
	instance_repository.InstanceRepository
}

func (deleteRecoveryRepository) ReadQRDelete(context.Context, string, string, string, string) (string, error) {
	return instance_repository.QRDeleted, nil
}

type deleteRecoveryRuntime struct {
	whatsmeow_service.WhatsmeowService
	calls   int
	retired bool
}

func (runtime *deleteRecoveryRuntime) RemoveQRInstance(_ context.Context, _ string, _ bool, commit func(func() bool) (string, *instance_model.Instance, error)) error {
	runtime.calls++
	if runtime.calls == 1 {
		return context.DeadlineExceeded
	}
	outcome, _, err := commit(func() bool { return false })
	runtime.retired = err == nil && outcome == instance_repository.QRDeleted
	return err
}

func TestDeleteReceiptRecoveredAfterTimeoutRetiresRuntime(t *testing.T) {
	runtime := &deleteRecoveryRuntime{}
	service := instances{
		config:             &config.Config{ClientName: "synthetic-host"},
		instanceRepository: deleteRecoveryRepository{}, whatsmeowService: runtime,
	}
	outcome, err := service.DeleteQR(context.Background(), "instance", "operation", QRDeleteBody{Agent: "fixture", Mode: "force"})
	if err != nil || outcome != instance_repository.QRDeleted || !runtime.retired {
		t.Fatalf("receipt returned without retirement: outcome=%q retired=%t err=%v", outcome, runtime.retired, err)
	}
}
