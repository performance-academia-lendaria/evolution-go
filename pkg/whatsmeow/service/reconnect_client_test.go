package whatsmeow_service

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"github.com/evolution-foundation/evolution-go/pkg/runtime"
	"github.com/patrickmn/go-cache"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"
)

type reconnectTestRepository struct {
	instance_repository.InstanceRepository
	get func(string) (*instance_model.Instance, error)
}

func (r *reconnectTestRepository) GetInstanceByID(id string) (*instance_model.Instance, error) {
	return r.get(id)
}

func readyForReconnectTest(t *testing.T) {
	t.Helper()
	oldVersion := store.GetWAVersion()
	oldProps := proto.Clone(store.DeviceProps).(*waCompanionReg.DeviceProps)
	resetWAVersionInitializationForTest()
	t.Cleanup(func() {
		store.SetWAVersion(oldVersion)
		store.DeviceProps = oldProps
		resetWAVersionInitializationForTest()
	})
	if err := InitializeWAVersion(&config.Config{WhatsappVersionMajor: 2, WhatsappVersionMinor: 3000, WhatsappVersionPatch: 1052878631}); err != nil {
		t.Fatal(err)
	}
}

func TestReconnectDisconnectsClosedClientAndRemovesHandler(t *testing.T) {
	readyForReconnectTest(t)
	client := whatsmeow.NewClient(&store.Device{}, nil)
	var handlerCalls atomic.Int32
	handlerID := client.AddEventHandler(func(any) { handlerCalls.Add(1) })
	if client.IsConnected() || client.DangerousInternals().IsExpectedDisconnect() {
		t.Fatal("fixture must start as an unexpectedly disconnected client")
	}
	errStop := errors.New("stop before creating replacement")
	cfg := &config.Config{LogDirectory: t.TempDir()}
	w := &whatsmeowService{
		instanceRepository: &reconnectTestRepository{get: func(string) (*instance_model.Instance, error) { return nil, errStop }},
		clientPointer:      runtime_registry.NewMap(map[string]*whatsmeow.Client{"test": client}),
		myClientPointer:    runtime_registry.NewMap(map[string]*MyClient{"test": {WAClient: client, eventHandlerID: handlerID}}),
		loggerWrapper:      logger_wrapper.NewLoggerManager(cfg),
	}
	if err := w.ReconnectClient("test"); err == nil || !strings.Contains(err.Error(), errStop.Error()) {
		t.Fatalf("expected controlled stop after cleanup, got %v", err)
	}
	// Disconnect is meaningful even after the socket closes: the current SDK
	// marks the close expected and drains the old connection's handler queue.
	if !client.DangerousInternals().IsExpectedDisconnect() {
		t.Error("old client was not explicitly disconnected after its socket closed")
	}
	client.DangerousInternals().DispatchEvent(&events.Archive{})
	if handlerCalls.Load() != 0 {
		t.Error("old event handler remains registered")
	}
}

func TestReconnectCoalescesConcurrentRequests(t *testing.T) {
	readyForReconnectTest(t)
	var calls atomic.Int32
	entered := make(chan struct{}, 8)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	errStop := errors.New("controlled repository stop")
	repo := &reconnectTestRepository{get: func(string) (*instance_model.Instance, error) {
		calls.Add(1)
		entered <- struct{}{}
		<-release
		return nil, errStop
	}}
	cfg := &config.Config{LogDirectory: t.TempDir()}
	w := &whatsmeowService{instanceRepository: repo, loggerWrapper: logger_wrapper.NewLoggerManager(cfg)}
	results := make(chan error, 2)
	go func() { results <- w.ReconnectClient("same-device") }()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first reconnect did not enter repository barrier")
	}
	secondStarted := make(chan struct{})
	go func() {
		close(secondStarted)
		results <- w.ReconnectClient("same-device")
	}()
	<-secondStarted
	select {
	case <-entered:
		t.Error("second reconnect entered cleanup while the first was still active")
	case <-time.After(150 * time.Millisecond):
	}
	unblock()
	for range 2 {
		select {
		case err := <-results:
			if err == nil || !strings.Contains(err.Error(), errStop.Error()) {
				t.Errorf("callers must share the reconnect result, got %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("reconnect caller did not finish")
		}
	}
	// One reconnect does the cache lookup and instance lookup, then stops.
	if got := calls.Load(); got != 2 {
		t.Fatalf("expected one cleanup/start attempt (2 lookups), got %d lookups", got)
	}
}

func TestReconnectWaitsForPreviousWorkerToStop(t *testing.T) {
	readyForReconnectTest(t)
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		<-ctx.Done()
		close(stopped)
	}()
	t.Cleanup(func() {
		cancel()
		<-stopped
	})
	errStop := errors.New("stop before replacement starts")
	repo := &reconnectTestRepository{get: func(string) (*instance_model.Instance, error) {
		select {
		case <-stopped:
		default:
			t.Error("replacement bookkeeping started while the previous worker was alive")
		}
		return nil, errStop
	}}
	client := whatsmeow.NewClient(&store.Device{}, nil)
	cfg := &config.Config{LogDirectory: t.TempDir()}
	w := &whatsmeowService{
		instanceRepository: repo,
		clientPointer:      runtime_registry.NewMap(map[string]*whatsmeow.Client{"test": client}),
		myClientPointer: runtime_registry.NewMap(map[string]*MyClient{"test": {
			WAClient: client, ctx: ctx, cancel: cancel, stopped: stopped,
		}}),
		loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
	}
	if err := w.ReconnectClient("test"); err == nil || !strings.Contains(err.Error(), errStop.Error()) {
		t.Fatalf("expected controlled stop after old worker shutdown, got %v", err)
	}
	if ctx.Err() == nil {
		t.Error("previous worker context was not canceled")
	}
}

func TestStaleDisconnectedDoesNotRestartReplacement(t *testing.T) {
	readyForReconnectTest(t)
	previous := whatsmeow.NewClient(&store.Device{}, nil)
	current := whatsmeow.NewClient(&store.Device{}, nil)
	var handlerCalls, repositoryCalls atomic.Int32
	current.AddEventHandler(func(any) { handlerCalls.Add(1) })
	cfg := &config.Config{LogDirectory: t.TempDir()}
	w := &whatsmeowService{
		clientPointer: runtime_registry.NewMap(map[string]*whatsmeow.Client{"test": current}),
		instanceRepository: &reconnectTestRepository{get: func(string) (*instance_model.Instance, error) {
			repositoryCalls.Add(1)
			return nil, errors.New("stale callback must not reach replacement bookkeeping")
		}},
		loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
	}
	if err := w.reconnectClient("test", previous); err != nil {
		t.Errorf("stale disconnect should be ignored, got %v", err)
	}
	if repositoryCalls.Load() != 0 || current.DangerousInternals().IsExpectedDisconnect() {
		t.Error("stale callback retired the replacement client")
	}
	current.DangerousInternals().DispatchEvent(&events.Archive{})
	if handlerCalls.Load() != 1 {
		t.Error("replacement event handler was removed by a stale callback")
	}
}

type qrTimeoutBarrierRepository struct {
	instance_repository.InstanceRepository
	entered chan struct{}
	release chan struct{}
}

func (r *qrTimeoutBarrierRepository) UpdateQrcodeContext(context.Context, string, string) error {
	close(r.entered)
	<-r.release
	return nil
}

func TestCanceledQRTimeoutCannotStopReplacement(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	oldKill := make(chan bool)
	replacementKill := make(chan bool, 1)
	channels := runtime_registry.NewMap(map[string]chan bool{"test": oldKill})
	repo := &qrTimeoutBarrierRepository{entered: make(chan struct{}), release: make(chan struct{})}
	var once sync.Once
	release := func() { once.Do(func() { close(repo.release) }) }
	t.Cleanup(release)
	cfg := &config.Config{LogDirectory: t.TempDir()}
	mycli := &MyClient{
		ctx: ctx, killSignal: oldKill, killChannel: channels, userID: "test",
		Instance:           &instance_model.Instance{Id: "test", Name: "QR regression"},
		instanceRepository: repo,
		config:             cfg,
		loggerWrapper:      logger_wrapper.NewLoggerManager(cfg),
		service:            &archiveCaptureService{calls: make(chan archiveWebhookCall, 1)},
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		mycli.teardownQR("", false)
	}()
	select {
	case <-repo.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("old QR timeout did not reach barrier")
	}
	cancel()
	// The replacement publishes its channel while the old DB operation finishes.
	channels.Set("test", replacementKill)
	release()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("canceled QR timeout did not finish")
	}
	if len(replacementKill) != 0 {
		t.Fatal("old QR timeout sent a stop signal to the replacement")
	}
}

type stalledQRExpiryRepository struct {
	instance_repository.InstanceRepository
	status  bool
	release <-chan struct{}
}

func (r *stalledQRExpiryRepository) UpdateQrcode(id, qr string) error {
	return r.UpdateQrcodeContext(context.Background(), id, qr)
}

func (r *stalledQRExpiryRepository) UpdateQrcodeContext(ctx context.Context, _, _ string) error {
	if !r.status {
		return r.wait(ctx)
	}
	return nil
}

func (r *stalledQRExpiryRepository) UpdateConnected(id string, connected bool, reason string) error {
	return r.UpdateConnectedContext(context.Background(), id, connected, reason)
}

func (r *stalledQRExpiryRepository) UpdateConnectedContext(ctx context.Context, _ string, _ bool, _ string) error {
	if r.status {
		return r.wait(ctx)
	}
	return nil
}

func (r *stalledQRExpiryRepository) wait(ctx context.Context) error {
	select {
	case <-r.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestExpiredQRSignalsRetirementWhenDatabaseWriteStalls(t *testing.T) {
	for _, name := range []string{"clear QR", "update status"} {
		t.Run(name, func(t *testing.T) {
			release := make(chan struct{})
			defer close(release)
			cfg := &config.Config{LogDirectory: t.TempDir()}
			stop := make(chan bool, 1)
			client := &MyClient{
				ctx: t.Context(), userID: "test", killSignal: stop,
				Instance:           &instance_model.Instance{Id: "test"},
				instanceRepository: &stalledQRExpiryRepository{status: name == "update status", release: release},
				loggerWrapper:      logger_wrapper.NewLoggerManager(cfg), config: cfg,
				service: &archiveCaptureService{calls: make(chan archiveWebhookCall, 1)},
			}
			go client.teardownQR("QR expired", false)
			select {
			case <-stop:
			case <-time.After(3 * time.Second):
				t.Fatal("expiry could not retire while the database write waited")
			}
		})
	}
}

type logoutBarrierRepository struct {
	instance_repository.InstanceRepository
	entered chan struct{}
	release chan struct{}
}

func (r *logoutBarrierRepository) UpdateConnected(string, bool, string) error {
	close(r.entered)
	<-r.release
	return nil
}

func TestCanceledLogoutHandlerDoesNotBlockRetirement(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	kill := make(chan bool)
	repo := &logoutBarrierRepository{entered: make(chan struct{}), release: make(chan struct{})}
	cfg := &config.Config{LogDirectory: t.TempDir()}
	mycli := &MyClient{
		ctx: ctx, killSignal: kill, killChannel: runtime_registry.NewMap(map[string]chan bool{"test": kill}), userID: "test",
		Instance: &instance_model.Instance{Id: "test"}, instanceRepository: repo, config: cfg,
		userInfoCache: cache.New(time.Minute, time.Minute), loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
		service: &archiveCaptureService{calls: make(chan archiveWebhookCall, 2)},
	}
	client := whatsmeow.NewClient(&store.Device{}, nil)
	client.AddEventHandler(mycli.myEventHandler)
	dispatched := make(chan struct{})
	go func() {
		client.DangerousInternals().DispatchEvent(&events.LoggedOut{Reason: events.ConnectFailureLoggedOut})
		close(dispatched)
	}()
	<-repo.entered
	cancel() // The lifecycle worker exits before the in-flight DB operation returns.
	retired := make(chan struct{})
	go func() { client.RemoveEventHandlers(); close(retired) }()
	close(repo.release)
	select {
	case <-retired:
	case <-time.After(time.Second):
		// Release the old blocking send so the red test does not leak goroutines.
		select {
		case <-kill:
		case <-time.After(time.Second):
		}
		<-dispatched
		<-retired
		t.Fatal("canceled logout handler blocked event-handler removal")
	}
	<-dispatched
}

func TestRejectedLogoutStopsWithoutOverwritingTheStoredReason(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	kill := make(chan bool, 1)
	cfg := &config.Config{LogDirectory: t.TempDir()}
	repo := &disconnectedRecordingRepository{}
	mycli := &MyClient{
		ctx: ctx, run: &clientRun{ctx: ctx, cancel: cancel}, killSignal: kill, userID: "test",
		Instance: &instance_model.Instance{Id: "test"}, instanceRepository: repo, config: cfg,
		userInfoCache: cache.New(time.Minute, time.Minute), loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
		service: &archiveCaptureService{calls: make(chan archiveWebhookCall, 1)},
	}
	mycli.myEventHandler(&events.LoggedOut{Reason: events.ConnectFailureMainDeviceGone})
	if ctx.Err() == nil || len(kill) != 0 || repo.writes.Load() != 1 ||
		mycli.Instance.DisconnectReason != events.ConnectFailureMainDeviceGone.String() {
		t.Fatal("the worker did not preserve the recorded primary-device rejection")
	}
}

func TestStartInstancePreservesActiveWorkerChannel(t *testing.T) {
	readyForReconnectTest(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	kill := make(chan bool)
	cfg := &config.Config{LogDirectory: t.TempDir()}
	w := &whatsmeowService{
		config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
		userInfoCache:   cache.New(time.Minute, time.Minute),
		killChannel:     runtime_registry.NewMap(map[string]chan bool{"test": kill}),
		myClientPointer: runtime_registry.NewMap(map[string]*MyClient{"test": {ctx: ctx, killSignal: kill}}),
		instanceRepository: &reconnectTestRepository{get: func(string) (*instance_model.Instance, error) {
			// Invalid proxy prevents the old code from launching any real client.
			return &instance_model.Instance{Id: "test", Proxy: "{"}, nil
		}},
	}
	_ = w.StartInstance("test")
	if w.killChannel.Get("test") != kill {
		t.Fatal("redundant start replaced the active worker's published stop channel")
	}
}

func TestStartQrInstanceRefreshesTheReservedWorker(t *testing.T) {
	readyForReconnectTest(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	id := "synthetic-instance"
	cfg := &config.Config{LogDirectory: t.TempDir()}
	instance := &instance_model.Instance{Id: id, Token: "synthetic", Webhook: "https://example.test/callback"}
	service := &whatsmeowService{
		config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
		userInfoCache:   cache.New(time.Minute, time.Minute),
		myClientPointer: new(runtime_registry.Map[*MyClient]),
		instanceRepository: &reconnectTestRepository{get: func(string) (*instance_model.Instance, error) {
			return instance, nil
		}},
	}
	run := &clientRun{ctx: ctx, data: &ClientData{Instance: &instance_model.Instance{Id: id}}}
	service.starts.Store(id, run)
	if err := service.StartQrInstance(id, instance.Webhook); err != nil {
		t.Fatal(err)
	}
	if run.data.Instance.Webhook != instance.Webhook {
		t.Fatal("worker published after the request would start with stale settings")
	}

	client := &MyClient{ctx: ctx}
	service.myClientPointer.Set(id, client)
	if err := service.StartQrInstance(id, instance.Webhook); err != nil {
		t.Fatal(err)
	}
	if client.webhookUrl != instance.Webhook {
		t.Fatal("already-published worker kept its stale settings")
	}
	if err := service.StartQrInstance(id, "https://different.example.test/webhook"); !errors.Is(err, instance_repository.ErrInstanceWebhookConflict) {
		t.Fatalf("the worker must reject a changed webhook claim: %v", err)
	}
	instance.ClientName = "synthetic-foreign-host"
	if err := service.StartQrInstance(id, instance.Webhook); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("an exact ID cannot reload an instance on a foreign host: %v", err)
	}
}

func TestClearCacheCancelsCallbacksWithoutClosingTheirSignal(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	kill := make(chan bool)
	mycli := &MyClient{ctx: ctx, cancel: cancel, killSignal: kill, userID: "test"}
	cfg := &config.Config{LogDirectory: t.TempDir()}
	w := &whatsmeowService{
		myClientPointer: runtime_registry.NewMap(map[string]*MyClient{"test": mycli}),
		killChannel:     runtime_registry.NewMap(map[string]chan bool{"test": kill}),
		userInfoCache:   cache.New(time.Minute, time.Minute),
		loggerWrapper:   logger_wrapper.NewLoggerManager(cfg),
	}
	if err := w.ClearInstanceCache("test", ""); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := recover(); err != nil {
			t.Fatalf("late callback panicked after cache deletion: %v", err)
		}
	}()
	mycli.signalStop()
	if ctx.Err() == nil {
		t.Fatal("deleted generation's callbacks were not canceled")
	}
}

func TestReconnectRetiresWorkerStillInitializingStore(t *testing.T) {
	readyForReconnectTest(t)
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	run := &clientRun{ctx: ctx, cancel: cancel, writes: &instanceWrites{}, stopped: stopped}
	go func() { <-ctx.Done(); close(stopped) }()
	t.Cleanup(func() { cancel(); <-stopped })
	errStop := errors.New("stop before replacement")
	cfg := &config.Config{LogDirectory: t.TempDir()}
	w := &whatsmeowService{loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
		instanceRepository: &reconnectTestRepository{get: func(string) (*instance_model.Instance, error) {
			select {
			case <-stopped:
			default:
				t.Error("replacement bookkeeping began while old store initialization could still publish a client")
			}
			return nil, errStop
		}}}
	w.starts.Store("test", run)
	_ = w.ReconnectClient("test")
}

func TestStartClientWaitsForRetiringReservation(t *testing.T) {
	t.Run("canceled", func(t *testing.T) { checkStartWaitsForRetirement(t, false) })
	t.Run("QR timeout", func(t *testing.T) { checkStartWaitsForRetirement(t, true) })
}

func TestStartClientReturnsPendingForStalledQRRetirement(t *testing.T) {
	checkPendingForStalledQRRetirement(t, func(w *whatsmeowService) error {
		unlock := w.lockLifecycle("test")
		defer unlock()
		return w.startClient(&ClientData{Instance: &instance_model.Instance{Id: "test"}}, false)
	})
}

func TestReconnectReturnsPendingForStalledQRRetirement(t *testing.T) {
	checkPendingForStalledQRRetirement(t, func(w *whatsmeowService) error {
		_, err := w.attemptReconnect("test", nil)
		return err
	})
}

func checkPendingForStalledQRRetirement(t *testing.T, restart func(*whatsmeowService) error) {
	t.Helper()
	resetWAVersionInitializationForTest()
	t.Cleanup(resetWAVersionInitializationForTest)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	old := &clientRun{ctx: ctx, cancel: cancel, stopped: make(chan struct{})}
	old.qrEnding.Store(true)
	cfg := &config.Config{LogDirectory: t.TempDir()}
	w := &whatsmeowService{
		config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
		instanceRepository: &reconnectTestRepository{get: func(string) (*instance_model.Instance, error) {
			return nil, gorm.ErrRecordNotFound
		}},
	}
	w.starts.Store("test", old)
	defer func() {
		w.starts.CompareAndDelete("test", old)
		close(old.stopped)
	}()
	result := make(chan error, 1)
	go func() { result <- restart(w) }()
	select {
	case err := <-result:
		if !errors.Is(err, ErrQRPairingPending) {
			t.Fatalf("restart should remain pending while the expired worker owns the slot: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("restart remained blocked waiting for the expired worker")
	}
	if current, _ := w.starts.Load("test"); current != old {
		t.Fatal("restart replaced a worker that had not finished retiring")
	}
}

func checkStartWaitsForRetirement(t *testing.T, qrTimeout bool) {
	t.Helper()
	resetWAVersionInitializationForTest()
	t.Cleanup(resetWAVersionInitializationForTest)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	old := &clientRun{ctx: ctx, cancel: cancel, writes: &instanceWrites{}, stopped: make(chan struct{})}
	if qrTimeout {
		old.qrEnding.Store(true)
	} else {
		cancel()
	}
	cfg := &config.Config{LogDirectory: t.TempDir()}
	w := &whatsmeowService{config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg)}
	w.starts.Store("test", old)
	returned := make(chan struct{})
	go func() { w.StartClient(&ClientData{Instance: &instance_model.Instance{Id: "test"}}); close(returned) }()
	select {
	case <-returned:
		t.Error("replacement was silently discarded while the old generation was retiring")
	case <-time.After(100 * time.Millisecond):
	}
	w.starts.Delete("test")
	close(old.stopped)
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("replacement did not proceed after retirement")
	}
	// The new worker exits at the readiness gate, before store/network work.
	if value, exists := w.starts.Load("test"); exists {
		<-value.(*clientRun).stopped
	}
}

type disconnectedRecordingRepository struct {
	instance_repository.InstanceRepository
	writes atomic.Int32
}

func (r *disconnectedRecordingRepository) UpdateConnected(string, bool, string) error {
	r.writes.Add(1)
	return nil
}

func TestCanceledDisconnectCannotOverwriteReplacementStatus(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cfg := &config.Config{LogDirectory: t.TempDir()}
	repo := &disconnectedRecordingRepository{}
	client := &MyClient{ctx: ctx, userID: "test", Instance: &instance_model.Instance{Id: "test"},
		instanceRepository: repo, userInfoCache: cache.New(time.Minute, time.Minute), config: cfg,
		loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
		service:       &disconnectedCaptureService{archiveCaptureService: archiveCaptureService{calls: make(chan archiveWebhookCall, 1)}},
	}
	client.myEventHandler(&events.Disconnected{})
	if repo.writes.Load() != 0 {
		t.Fatal("canceled generation overwrote the replacement's connection status")
	}
}

type disconnectedCaptureService struct{ archiveCaptureService }

func (*disconnectedCaptureService) ReconnectClient(string) error { return nil }

func TestReconnectDoesNotLoseNewGenerationJoiningOlderJob(t *testing.T) {
	readyForReconnectTest(t)
	old := whatsmeow.NewClient(&store.Device{}, nil)
	replacement := whatsmeow.NewClient(&store.Device{}, nil)
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	stop := errors.New("controlled store stop")
	cfg := &config.Config{LogDirectory: t.TempDir()}
	w := &whatsmeowService{clientPointer: runtime_registry.NewMap(map[string]*whatsmeow.Client{"test": old}),
		loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
		instanceRepository: &reconnectTestRepository{get: func(string) (*instance_model.Instance, error) {
			if calls.Add(1) == 1 {
				close(entered)
				<-release
			}
			return nil, stop
		}}}
	results := make(chan error, 2)
	go func() { results <- w.reconnectClient("test", old) }()
	<-entered
	// Another connect publishes a new generation during the first job's I/O.
	w.clientPointer.Set("test", replacement)
	joining := make(chan struct{})
	go func() { close(joining); results <- w.reconnectClient("test", replacement) }()
	<-joining
	time.Sleep(100 * time.Millisecond)
	close(release)
	for range 2 {
		select {
		case <-results:
		case <-time.After(2 * time.Second):
			t.Fatal("reconnect did not finish")
		}
	}
	if !replacement.DangerousInternals().IsExpectedDisconnect() {
		t.Fatal("new generation's recovery joined the old job and was silently lost")
	}
}

func TestRuntimeSettingsRejectRetiringGeneration(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	cfg := &config.Config{LogDirectory: t.TempDir()}
	w := &whatsmeowService{loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
		userInfoCache:   cache.New(time.Minute, time.Minute),
		myClientPointer: runtime_registry.NewMap(map[string]*MyClient{"test": {ctx: ctx, WAClient: whatsmeow.NewClient(&store.Device{}, nil)}}),
		instanceRepository: &reconnectTestRepository{get: func(string) (*instance_model.Instance, error) {
			return &instance_model.Instance{Id: "test"}, nil
		}}}
	if err := w.UpdateInstanceSettings("test"); err == nil {
		t.Fatal("connect fast path accepted a worker that is already retiring")
	}
}

func TestStartCannotOvertakeCompleteRetirement(t *testing.T) {
	readyForReconnectTest(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	run := &clientRun{ctx: ctx, cancel: cancel, writes: &instanceWrites{}, stopped: make(chan struct{})}
	client := whatsmeow.NewClient(&store.Device{}, nil)
	handlerEntered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	client.AddEventHandler(func(any) { close(handlerEntered); <-release })
	dispatched := make(chan struct{})
	go func() { client.DangerousInternals().DispatchEvent(&events.Archive{}); close(dispatched) }()
	<-handlerEntered
	getCalled := make(chan struct{}, 1)
	cfg := &config.Config{LogDirectory: t.TempDir()}
	w := &whatsmeowService{clientPointer: runtime_registry.NewMap(map[string]*whatsmeow.Client{"test": client}),
		loggerWrapper: logger_wrapper.NewLoggerManager(cfg), userInfoCache: cache.New(time.Minute, time.Minute),
		instanceRepository: &reconnectTestRepository{get: func(string) (*instance_model.Instance, error) {
			getCalled <- struct{}{}
			return nil, errors.New("stop before network")
		}}}
	w.starts.Store("test", run)
	go func() { <-ctx.Done(); w.starts.Delete("test"); close(run.stopped) }()
	retired := make(chan struct{})
	go func() { _ = w.ClearInstanceCache("test", ""); close(retired) }()
	deadline := time.Now().Add(time.Second)
	for !client.DangerousInternals().IsExpectedDisconnect() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if !client.DangerousInternals().IsExpectedDisconnect() {
		t.Fatal("retirement did not reach handler-drain barrier")
	}
	started := make(chan struct{})
	go func() { _ = w.StartInstance("test"); close(started) }()
	select {
	case <-getCalled:
		t.Error("new start entered while old generation cleanup still owned published pointers")
	case <-time.After(100 * time.Millisecond):
	}
	unblock()
	<-dispatched
	<-retired
	<-started
}

func TestRepeatedStartPreservesLatestPendingSettings(t *testing.T) {
	for _, published := range []bool{false, true} {
		t.Run(fmt.Sprint("published_", published), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			original := &ClientData{Instance: &instance_model.Instance{Id: "test", Webhook: "http://old.invalid"}}
			latest := &ClientData{Instance: &instance_model.Instance{Id: "test", Webhook: "http://new.invalid"}, Subscriptions: []string{"Archive"}}
			run := &clientRun{ctx: ctx, cancel: cancel, writes: &instanceWrites{}, stopped: make(chan struct{}), data: original}
			w := &whatsmeowService{config: &config.Config{}, myClientPointer: new(runtime_registry.Map[*MyClient]), userInfoCache: cache.New(time.Minute, time.Minute)}
			if published {
				w.myClientPointer.Set("test", &MyClient{ctx: ctx, Instance: original.Instance})
			}
			w.starts.Store("test", run)
			w.StartClient(latest)
			if run.data.Instance.Webhook != latest.Instance.Webhook || len(run.data.Subscriptions) != 1 {
				t.Fatal("successful repeated start discarded the pending webhook/subscription update")
			}
			if published && w.myClientPointer.Get("test").webhookUrl != latest.Instance.Webhook {
				t.Fatal("update arrived during publication but active worker kept stale webhook")
			}
		})
	}
}

func TestSharedStartPreservesGlobalProxyFallback(t *testing.T) {
	for _, tc := range []struct {
		name, proxy, global string
		want                bool
	}{
		{"null_global", "null", "global-proxy.invalid", true},
		{"empty_object_global", "{}", "global-proxy.invalid", true},
		{"empty_string_global", "", "global-proxy.invalid", true},
		{"no_proxy", "null", "", false},
		{"instance_proxy", `{"host":"instance-proxy.invalid","port":"8080"}`, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			readyForReconnectTest(t)
			cfg := &config.Config{LogDirectory: t.TempDir(), ProxyHost: tc.global, ProxyPort: "8080", ProxyProtocol: "http"}
			w := &whatsmeowService{config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg), userInfoCache: cache.New(time.Minute, time.Minute),
				instanceRepository: &reconnectTestRepository{get: func(string) (*instance_model.Instance, error) {
					return &instance_model.Instance{Id: "test", Proxy: tc.proxy}, nil
				}}}
			// Pause real startup before SQL/SDK work. Inspect the route chosen by
			// StartInstance, then cancel before releasing it: no network is used.
			entered, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
			go func() {
				defer close(finished)
				_, _ = w.deviceStore.get(t.Context(), false, func() (*qrauth.DeviceStore, error) {
					close(entered)
					<-release
					return nil, context.Canceled
				})
			}()
			<-entered
			var run *clientRun
			t.Cleanup(func() {
				if run != nil {
					run.cancel()
				}
				close(release)
				<-finished
				if run != nil {
					<-run.stopped
				}
			})
			if err := w.StartInstance("test"); err != nil {
				t.Fatal(err)
			}
			value, exists := w.starts.Load("test")
			if !exists {
				t.Fatal("start was not reserved")
			}
			run = value.(*clientRun)
			if run.data.IsProxy != tc.want {
				t.Fatalf("shared start proxy route=%v; want %v", run.data.IsProxy, tc.want)
			}
		})
	}
}

func TestQRRemovalProtectsAPublishedWorkerBeforeSocketConnects(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	run := &clientRun{ctx: ctx}
	service := &whatsmeowService{myClientPointer: runtime_registry.NewMap(map[string]*MyClient{
		"instance": {run: run, WAClient: whatsmeow.NewClient(&store.Device{}, nil)},
	})}
	service.starts.Store("instance", run)
	err := service.RemoveQRInstance(ctx, "instance", false, func(isLive func() bool) (string, *instance_model.Instance, error) {
		if !isLive() {
			t.Fatal("published worker lost its protection before the socket connected")
		}
		return instance_repository.QRKept, nil, nil
	})
	if err != nil {
		t.Fatalf("protected worker was retired: %v", err)
	}
}

func TestQRRemovalTimesOutWaitingForAPreviousGenerationWrite(t *testing.T) {
	service := &whatsmeowService{}
	writes := &instanceWrites{}
	service.instanceWrites.Store("instance", writes)
	writes.mu.RLock()
	defer writes.mu.RUnlock()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	err := service.RemoveQRInstance(ctx, "instance", false, func(func() bool) (string, *instance_model.Instance, error) {
		t.Fatal("delete went ahead while a previous generation could still write")
		return "", nil, nil
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting for data writes must honor the deadline: %v", err)
	}
}

func TestQRRemovalAndReconnectOnDifferentInstances(t *testing.T) {
	readyForReconnectTest(t)
	errNoSocket := errors.New("stop before opening a socket")
	cfg := &config.Config{LogDirectory: t.TempDir()}
	service := &whatsmeowService{
		loggerWrapper:   logger_wrapper.NewLoggerManager(cfg),
		clientPointer:   new(runtime_registry.Map[*whatsmeow.Client]),
		myClientPointer: new(runtime_registry.Map[*MyClient]),
		killChannel:     new(runtime_registry.Map[chan bool]),
		instanceRepository: &reconnectTestRepository{
			get: func(string) (*instance_model.Instance, error) { return nil, errNoSocket },
		},
	}
	untouched := make(chan bool)
	service.killChannel.Set("untouched", untouched)
	var work sync.WaitGroup
	for index := range 24 {
		work.Go(func() {
			id := fmt.Sprintf("delete-%d", index)
			service.killChannel.Set(id, make(chan bool))
			err := service.RemoveQRInstance(context.Background(), id, false,
				func(func() bool) (string, *instance_model.Instance, error) {
					return instance_repository.QRAbsent, nil, nil
				})
			if err != nil || service.killChannel.Get(id) != nil {
				t.Errorf("deletion of %s did not retire its runtime: %v", id, err)
			}
		})
		work.Go(func() {
			id := fmt.Sprintf("reconnect-%d", index)
			client := whatsmeow.NewClient(&store.Device{}, nil)
			service.clientPointer.Set(id, client)
			service.myClientPointer.Set(id, &MyClient{WAClient: client})
			service.killChannel.Set(id, make(chan bool))
			err := service.ReconnectClient(id)
			if err == nil || !strings.Contains(err.Error(), errNoSocket.Error()) {
				t.Errorf("unexpected reconnect result for %s: %v", id, err)
			}
			if service.clientPointer.Get(id) != nil || service.killChannel.Get(id) != nil {
				t.Errorf("reconnect left the old runtime for %s", id)
			}
		})
	}
	work.Wait()
	if service.killChannel.Get("untouched") != untouched {
		t.Fatal("parallel operations changed the untouched instance")
	}
}

func TestStartInstanceRejectsAnotherHostsRow(t *testing.T) {
	readyForReconnectTest(t)
	w := &whatsmeowService{
		instanceRepository: &reconnectTestRepository{get: func(id string) (*instance_model.Instance, error) {
			return &instance_model.Instance{Id: id, ClientName: "other-host"}, nil
		}},
		config: &config.Config{ClientName: "local-host"},
	}
	if err := w.StartInstance("other-host-id"); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("start accepted another host's session: %v", err)
	}
}

type qrCutoverTestRepository struct {
	reconnectTestRepository
}

func (*qrCutoverTestRepository) UpdateQrcode(string, string) error {
	return errors.New("attempted to write the QR before rejecting the cutover")
}

func TestQRReceiptStartRejectsIncompleteCutover(t *testing.T) {
	readyForReconnectTest(t)
	fingerprint := "fixture"
	instance := &instance_model.Instance{
		Id: "protected-session", ClientName: "fixture-host", Qrcode: "saved-qr", QRCredentialFingerprint: &fingerprint,
	}
	w := &whatsmeowService{
		instanceRepository: &qrCutoverTestRepository{reconnectTestRepository{get: func(string) (*instance_model.Instance, error) {
			return instance, nil
		}}},
		config: &config.Config{ClientName: "fixture-host", QRReceiptSchemasUnavailable: true},
	}
	if err := w.StartInstance(instance.Id); !errors.Is(err, ErrQRPairingPending) || instance.Qrcode != "saved-qr" {
		t.Fatalf("start did not reject the protected session before changing its QR: %v", err)
	}
	if err := w.startClient(&ClientData{Instance: instance}, false); !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("direct start accepted a protected session during an incomplete cutover: %v", err)
	}
}

func TestQRWorkerStopsProtectingInstanceAfterSocketCloses(t *testing.T) {
	w := &whatsmeowService{}
	run := &clientRun{ctx: context.Background()}
	w.starts.Store("pairing", run)
	if !w.HasQRWorker("pairing") {
		t.Fatal("worker must be protected while starting")
	}
	run.socket.Store(whatsmeow.NewClient(&store.Device{}, nil))
	run.connectFinished.Store(true)
	if w.HasQRWorker("pairing") {
		t.Fatal("worker with no live socket must not block cleanup")
	}
}

func TestQRRemovalDeadlineWhileLifecycleLocked(t *testing.T) {
	w := &whatsmeowService{}
	unlock := w.lockLifecycle("busy")
	defer unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- w.RemoveQRInstance(ctx, "busy", false, func(func() bool) (string, *instance_model.Instance, error) {
			return "", nil, errors.New("delete ran after deadline")
		})
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected the deletion deadline, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("delete remained blocked while acquiring the lifecycle lock")
	}
}

func TestForeignReconnectDoesNotAlterPersistedState(t *testing.T) {
	readyForReconnectTest(t)
	cfg := &config.Config{ClientName: "local-host", LogDirectory: t.TempDir()}
	w := &whatsmeowService{
		instanceRepository: &reconnectTestRepository{get: func(id string) (*instance_model.Instance, error) {
			return &instance_model.Instance{Id: id, ClientName: "other-host", Connected: true, Jid: "synthetic"}, nil
		}},
		config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
	}
	if err := w.ForceUpdateJid("other-host-id", ""); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("unexpected result of force-reconnect preparation: %v", err)
	}
	if err := w.ReconnectClient("other-host-id"); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("unexpected result of reconnect: %v", err)
	}
}

func TestUnnamedForceReconnectPreparationPreservesSavedLegacyJID(t *testing.T) {
	cfg := &config.Config{LogDirectory: t.TempDir()}
	instance := &instance_model.Instance{Id: "fixture", ClientName: "old-host", Jid: "saved-jid"}
	w := &whatsmeowService{
		instanceRepository: &reconnectTestRepository{get: func(string) (*instance_model.Instance, error) {
			return instance, nil
		}},
		config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
	}
	if err := w.ForceUpdateJid(instance.Id, "5550101"); err != nil {
		t.Fatalf("the unnamed host should leave the saved JID alone: %v", err)
	}
	if instance.Jid != "saved-jid" {
		t.Fatal("force-reconnect preparation changed the saved JID")
	}
	instance.Jid = ""
	if err := w.ForceUpdateJid(instance.Id, "5550101"); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("the unnamed host should not assign a JID to another host: %v", err)
	}
}

func TestQRRemovalReturnsAfterCommitWhileWorkerDrains(t *testing.T) {
	cfg := &config.Config{LogDirectory: t.TempDir()}
	w := &whatsmeowService{loggerWrapper: logger_wrapper.NewLoggerManager(cfg)}
	ctx, cancelWorker := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	w.starts.Store("draining", &clientRun{ctx: ctx, cancel: cancelWorker, stopped: stopped})
	operation, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := w.RemoveQRInstance(operation, "draining", false,
		func(func() bool) (string, *instance_model.Instance, error) {
			return instance_repository.QRAbsent, nil, nil
		}); err != nil {
		t.Error(err)
	}
	if w.lifecycles.TryLock("draining") {
		w.lifecycles.Unlock("draining")
		t.Error("replacement could start before the retirement finished")
	}
	close(stopped)
	unlock := w.lockLifecycle("draining")
	unlock()
}

func TestLegacyConnectRefreshesWorkerDuringStoreInitialization(t *testing.T) {
	readyForReconnectTest(t)
	cfg := &config.Config{ClientName: "local-host", LogDirectory: t.TempDir()}
	const id = "initializing"
	old := &instance_model.Instance{Id: id, ClientName: cfg.ClientName, Webhook: "https://old.invalid"}
	latest := &instance_model.Instance{Id: id, ClientName: cfg.ClientName, Webhook: "https://new.invalid", Events: "MESSAGE"}
	w := &whatsmeowService{
		config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
		instanceRepository: &reconnectTestRepository{get: func(string) (*instance_model.Instance, error) { return latest, nil }},
		userInfoCache:      cache.New(time.Minute, time.Minute),
	}
	run := &clientRun{ctx: context.Background(), data: &ClientData{Instance: old, IsProxy: true, Phone: "5511000000000"}}
	w.starts.Store(id, run)
	if err := w.UpdateInstanceSettings(id); err == nil {
		t.Fatal("fixture unexpectedly has a published client")
	}
	if run.data.Instance.Webhook != latest.Webhook || !run.data.IsProxy || run.data.Phone != "5511000000000" {
		t.Fatal("settings refresh discarded startup transport or pairing options")
	}
	if err := w.StartInstance(id); err != nil {
		t.Fatal(err)
	}
	if run.data.Instance.Webhook != latest.Webhook || len(run.data.Subscriptions) != 1 {
		t.Fatalf("pending worker retained stale settings: %+v", run.data)
	}
}

func TestRuntimeRefreshKeepsLatestSettingsForShutdown(t *testing.T) {
	cfg := &config.Config{LogDirectory: t.TempDir()}
	const id = "configured"
	old := &instance_model.Instance{Id: id, Webhook: "https://old.invalid"}
	latest := &instance_model.Instance{Id: id, Webhook: "https://new.invalid", Events: "MESSAGE"}
	run := &clientRun{ctx: t.Context(), data: &ClientData{Instance: old}}
	myClient := &MyClient{Instance: old, run: run, ctx: t.Context()}
	w := &whatsmeowService{
		loggerWrapper:   logger_wrapper.NewLoggerManager(cfg),
		userInfoCache:   cache.New(time.Minute, time.Minute),
		myClientPointer: runtime_registry.NewMap(map[string]*MyClient{id: myClient}),
		instanceRepository: &reconnectTestRepository{get: func(string) (*instance_model.Instance, error) {
			return latest, nil
		}},
	}
	w.starts.Store(id, run)
	if err := w.UpdateInstanceSettings(id); err != nil {
		t.Fatal(err)
	}
	if run.data.Instance.Webhook != latest.Webhook || myClient.Instance.Webhook != latest.Webhook {
		t.Fatal("the worker retained the old webhook for its shutdown notice")
	}
}

func TestPairCommitKeepsInstanceWithoutAConnectedSocket(t *testing.T) {
	w := &whatsmeowService{}
	run := &clientRun{ctx: context.Background()}
	run.connectFinished.Store(true)
	run.pairingCommit.Store(true)
	w.starts.Store("pairing", run)
	if err := w.RemoveQRInstance(context.Background(), "pairing", false,
		func(isLive func() bool) (string, *instance_model.Instance, error) {
			if !isLive() {
				t.Fatal("delete would remove a device while authentication is being persisted")
			}
			return instance_repository.QRKept, nil, nil
		}); err != nil {
		t.Fatal(err)
	}
}

func TestUncertainQRRemovalFencesWorkerUntilDatabaseRecovers(t *testing.T) {
	cfg := &config.Config{LogDirectory: t.TempDir()}
	w := &whatsmeowService{loggerWrapper: logger_wrapper.NewLoggerManager(cfg)}
	writes := &instanceWrites{}
	const id = "uncertain-delete"
	w.instanceWrites.Store(id, writes)
	confirmed := make(chan struct{})
	unavailable := errors.New("database temporarily unavailable")
	err := w.RemoveQRInstance(context.Background(), id, false,
		func(func() bool) (string, *instance_model.Instance, error) {
			return "", nil, &instance_repository.UncertainQRDelete{
				Err: unavailable,
				Resolve: func(ctx context.Context) (string, error) {
					select {
					case <-ctx.Done():
						return "", unavailable
					case <-confirmed:
						return instance_repository.QRDeleted, nil
					}
				},
			}
		})
	if !errors.Is(err, unavailable) {
		t.Fatalf("initial outcome must remain uncertain: %v", err)
	}

	myClient := &MyClient{run: &clientRun{ctx: context.Background(), writes: writes}}
	allowed := make(chan bool, 1)
	go func() { allowed <- myClient.waitForQRRemoval() }()
	select {
	case <-allowed:
		t.Error("worker processed an event while the deletion was unconfirmed")
	case <-time.After(25 * time.Millisecond):
	}
	close(confirmed)
	select {
	case accepted := <-allowed:
		if accepted {
			t.Error("worker accepted an event after the deletion was confirmed")
		}
	case <-time.After(time.Second):
		t.Fatal("worker did not observe the recovered receipt")
	}
	unlock := w.lockLifecycle(id)
	defer unlock()
	if _, found := w.instanceWrites.Load(id); found {
		t.Fatal("runtime was not retired after recovering the receipt")
	}
}

func TestRestartKeepsPairingThatIsWaitingForPersistence(t *testing.T) {
	w := &whatsmeowService{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	run := &clientRun{ctx: ctx, cancel: cancel, stopped: make(chan struct{}), writes: &instanceWrites{}}
	run.connectFinished.Store(true)
	run.pairingCommit.Store(true)
	w.starts.Store("synthetic", run)
	if err := w.retireClientForRestart("synthetic"); !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("restart did not wait for the paired device: %v", err)
	}
	if err := ctx.Err(); err != nil {
		t.Fatalf("restart canceled the pairing retry: %v", err)
	}
}

// ConnectContext keeps the SDK socket lock during proxy negotiation. A forced
// removal must cancel this generation before attempting to inspect its socket.
func TestForceQRRemovalCancelsHandshakeBeforeUnlinkCanResume(t *testing.T) {
	const id = "stalled-handshake"
	cfg := &config.Config{LogDirectory: t.TempDir()}
	client := whatsmeow.NewClient(&store.Device{}, nil)
	client.EnableAutoReconnect = false
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dialing := make(chan struct{})
	client.SetProxy(func(*http.Request) (*url.URL, error) {
		close(dialing)
		<-ctx.Done()
		return nil, ctx.Err()
	})
	stopped := make(chan struct{})
	w := &whatsmeowService{
		clientPointer: runtime_registry.NewMap(map[string]*whatsmeow.Client{id: client}),
		userInfoCache: cache.New(time.Minute, time.Minute),
		loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
	}
	run := &clientRun{ctx: ctx, cancel: cancel, stopped: stopped}
	run.socket.Store(client)
	w.starts.Store(id, run)
	go func() {
		defer close(stopped)
		_ = client.ConnectContext(ctx)
	}()
	select {
	case <-dialing:
	case <-time.After(time.Second):
		t.Fatal("fixture did not stall while holding the socket lock")
	}
	request, finish := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer finish()
	if err := w.RemoveQRInstance(request, id, true, func(func() bool) (string, *instance_model.Instance, error) {
		return instance_repository.QRDeleted, &instance_model.Instance{Id: id, Jid: "15551234567:7@s.whatsapp.net"}, nil
	}); err != nil {
		t.Fatal(err)
	}
	unlink, release := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer release()
	err := w.WithQRInstanceLifecycle(unlink, id, func() error {
		if ctx.Err() == nil || w.clientPointer.Get(id) != nil {
			return errors.New("old socket is still published")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("durable unlink could not acquire the lifecycle after commit: %v", err)
	}
}

type unlinkTestDeviceContainer struct {
	store.DeviceContainer
	deletions int
}

func (s *unlinkTestDeviceContainer) DeleteDevice(context.Context, *store.Device) error {
	s.deletions++
	return nil
}

func TestQRUnlinkRetainsAuthWhenAcknowledgementCannotBeSaved(t *testing.T) {
	local := &unlinkTestDeviceContainer{}
	failed := errors.New("acknowledgement database unavailable")
	ackErr := failed
	device := &store.Device{Container: confirmedLogoutStore{
		DeviceContainer: local,
		beforeDelete: func(context.Context, *store.Device) (func(context.Context), error) {
			return nil, ackErr
		},
	}}
	if err := device.Delete(context.Background()); !errors.Is(err, failed) || local.deletions != 0 || device.Deleted {
		t.Fatalf("lost local authentication before saving the acknowledgement: %v", err)
	}
	ackErr = nil
	if err := device.Delete(context.Background()); err != nil || local.deletions != 1 || !device.Deleted {
		t.Fatalf("confirmed unlink did not finish local cleanup: %v", err)
	}
}

func TestRestartDoesNotWaitForAnUnrelatedInstanceDataWrite(t *testing.T) {
	cfg := &config.Config{LogDirectory: t.TempDir()}
	w := &whatsmeowService{loggerWrapper: logger_wrapper.NewLoggerManager(cfg)}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		<-ctx.Done()
		close(stopped)
	}()
	writes := &instanceWrites{}
	writes.mu.RLock()
	defer writes.mu.RUnlock()
	w.starts.Store("fixture", &clientRun{ctx: ctx, cancel: cancel, stopped: stopped, writes: writes})
	result := make(chan error, 1)
	go func() { result <- w.retireClientForRestart("fixture") }()
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("restart waited behind an unrelated data write")
	}
}

func TestStartDoesNotCancelConfirmedLegacyLogoutRecovery(t *testing.T) {
	const id = "pending-legacy-logout"
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	run := &clientRun{ctx: ctx, cancel: cancel, stopped: make(chan struct{})}
	run.connectFinished.Store(true)
	run.remoteLogout.Store(true)
	cfg := &config.Config{LogDirectory: t.TempDir()}
	w := &whatsmeowService{config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg)}
	w.starts.Store(id, run)
	go func() {
		<-ctx.Done()
		w.starts.CompareAndDelete(id, run)
		close(run.stopped)
	}()
	if err := w.startClient(&ClientData{Instance: &instance_model.Instance{Id: id}}, true); !errors.Is(err, ErrQRPairingPending) || ctx.Err() != nil {
		t.Fatalf("connect discarded the confirmed logout recovery: %v", err)
	}
}

type confirmedLogoutTestRepository struct {
	instance_repository.InstanceRepository
	calls int
	err   error
}

func (r *confirmedLogoutTestRepository) UpdateLoggedOut(string, string, string, string, instance_model.QRUnlinkCredential) (string, error) {
	r.calls++
	return "", r.err
}

func TestFailedFirstPairingRollbackDoesNotRequireInstanceDatabase(t *testing.T) {
	dbUnavailable := errors.New("instance database unavailable")
	repo := &confirmedLogoutTestRepository{err: dbUnavailable}
	w := &whatsmeowService{instanceRepository: repo, config: &config.Config{}}
	run := &clientRun{}
	const jid = "15551234567:42@s.whatsapp.net"
	if confirmed, err := w.recordClientLogout(t.Context(), run, "fixture", jid, ""); confirmed != nil || err != nil || repo.calls != 0 {
		t.Fatalf("first pairing rollback unexpectedly needed the instance database: %v", err)
	}
	run.pairingWriteJID = jid
	if confirmed, err := w.recordClientLogout(t.Context(), run, "fixture", jid, ""); confirmed != nil || !errors.Is(err, dbUnavailable) || repo.calls != 1 {
		t.Fatalf("ambiguous pairing write did not preserve credentials: %v", err)
	}
}

func TestRecoveredPairingRejectsAnUnconfirmedSDKDelete(t *testing.T) {
	repo := &confirmedLogoutTestRepository{}
	w := &whatsmeowService{instanceRepository: repo, config: &config.Config{}}
	const jid = "15551234567:42@s.whatsapp.net"
	run := &clientRun{restoredPairing: true, pairingWriteJID: jid}
	run.pendingPairing.Store(&pendingQRPairing{jid: jid})
	if complete, err := w.recordClientLogout(t.Context(), run, "fixture", jid, "saved"); complete != nil || !errors.Is(err, errLegacyLogoutUnconfirmed) || repo.calls != 0 {
		t.Fatalf("an unconfirmed SDK deletion touched the recovered credential: %v", err)
	}
}

type unpersistedPairingRepository struct {
	confirmedLogoutTestRepository
}

func (*unpersistedPairingRepository) UpdatePairing(context.Context, string, string, string, func(context.Context, instance_model.QRPairingCheckpoint) error) error {
	return errors.New("temporary pairing database failure")
}

func TestPairSuccessFencesAnUnconfirmedDeleteBeforeThePairingCommits(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg := &config.Config{LogDirectory: t.TempDir()}
	repo := &unpersistedPairingRepository{}
	service := &whatsmeowService{instanceRepository: repo, config: cfg}
	jid := types.JID{User: "15551234567", Device: 42, Server: types.DefaultUserServer}
	run := &clientRun{ctx: ctx, cancel: cancel}
	run.pendingPairing.Store(&pendingQRPairing{jid: jid.String()})
	client := &MyClient{run: run, WAClient: whatsmeow.NewClient(&store.Device{ID: &jid}, nil),
		instanceRepository: repo, loggerWrapper: logger_wrapper.NewLoggerManager(cfg)}
	client.myEventHandler(&events.PairSuccess{ID: jid})
	if run.pairedJID.Load() != nil {
		t.Fatal("the fixture unexpectedly committed the pairing")
	}
	if complete, err := service.recordClientLogout(ctx, run, "fixture", jid.String(), "saved"); complete != nil || !errors.Is(err, errLegacyLogoutUnconfirmed) || repo.calls != 0 {
		t.Fatalf("unconfirmed deletion erased an acknowledged pairing: %v", err)
	}
}
