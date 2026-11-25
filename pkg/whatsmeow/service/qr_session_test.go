package whatsmeow_service

import (
	"bytes"
	"compress/zlib"
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/passkey/ceremony"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	runtime_registry "github.com/evolution-foundation/evolution-go/pkg/runtime"
	"github.com/patrickmn/go-cache"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"
)

func TestReceiptSocketRemainsPrivateBeforeAuthenticating(t *testing.T) {
	instance := &instance_model.Instance{Id: "pending-receipt"}
	jid := types.JID{User: "15551230000", Device: 42, Server: types.DefaultUserServer}
	socket := whatsmeow.NewClient(&store.Device{ID: &jid}, nil)
	service := &whatsmeowService{clientPointer: runtime_registry.NewMap[*whatsmeow.Client](nil)}
	run := &clientRun{ctx: t.Context(), writes: &instanceWrites{}, receiptSession: &receiptSession{ready: make(chan struct{})}}
	run.pendingPairing.Store(&pendingQRPairing{jid: jid.String()})
	run.pairingCommit.Store(true)
	run.socket.Store(socket)
	service.starts.Store(instance.Id, run)
	client := &MyClient{service: service, userID: instance.Id, WAClient: socket, run: run}

	if !client.handleReceiptEvent(&events.PairSuccess{ID: jid}) || run.pairingCommit.Load() {
		t.Fatal("the SDK acknowledgement did not release the first-write guard")
	}
	client.handleReceiptEvent(&events.Connected{})
	if service.PairingClient(instance.Id) != socket || service.clientPointer.Get(instance.Id) != nil {
		t.Fatal("a provisional client became available in the registry used by status and sending")
	}
	if len(run.receiptSession.events) != 1 || run.pendingPairing.Load() == nil {
		t.Fatal("the PairSuccess event was not retained with its pending attempt")
	}
}

func TestReceiptEventsWaitForSessionOrRetirement(t *testing.T) {
	cfg := &config.Config{LogDirectory: t.TempDir()}
	logger := logger_wrapper.NewLoggerManager(cfg)
	logger.GetLogger("receipt-events").LogInfo("Starting synthetic event capture")
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		capture := &archiveCaptureService{calls: make(chan archiveWebhookCall, 2)}
		instance := &instance_model.Instance{Id: "receipt-events"}
		run := &clientRun{ctx: ctx, receiptSession: &receiptSession{ready: make(chan struct{})}}
		client := &MyClient{service: capture, Instance: instance, userID: instance.Id, run: run, config: cfg, loggerWrapper: logger}
		archive := &events.Archive{}
		if !client.handleReceiptEvent(archive) {
			t.Fatal("the provisional event was rejected")
		}
		message := &events.UndecryptableMessage{UnavailableType: "view_once"}
		ack := make(chan bool, 1)
		go func() { ack <- client.handleReceiptEvent(message) }()
		synctest.Wait()
		if len(ack) != 0 || len(capture.calls) != 0 {
			t.Fatal("a provisional event or ACK escaped before session confirmation")
		}
		jid := "15551230000:42@s.whatsapp.net"
		run.pairedJID.Store(&jid)
		run.receiptSession.release(ctx, func(event any) { client.handleEvent(event, jid) })
		synctest.Wait()
		if !<-ack || len(capture.calls) != 2 {
			t.Fatal("the application did not receive both events after confirmation")
		}
	})
	synctest.Test(t, func(t *testing.T) {
		for _, event := range []any{&events.Message{}, &events.Receipt{}, &events.GroupInfo{}, &events.JoinedGroup{}} {
			ctx, cancel := context.WithCancel(t.Context())
			run := &clientRun{ctx: ctx, receiptSession: &receiptSession{ready: make(chan struct{})}}
			client := &MyClient{run: run}
			ack := make(chan bool, 1)
			go func() { ack <- client.handleReceiptEvent(event) }()
			synctest.Wait()
			cancel()
			if <-ack {
				t.Fatalf("the SDK was allowed to acknowledge an undelivered %T event", event)
			}
		}
	})
}

func TestReceiptHistoryUsesOriginalNotificationAfterReadiness(t *testing.T) {
	cfg := &config.Config{LogDirectory: t.TempDir()}
	capture := &archiveCaptureService{calls: make(chan archiveWebhookCall, 1)}
	instance := &instance_model.Instance{Id: "history-receipt", IgnoreStatus: true}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	run := &clientRun{ctx: ctx, receiptSession: &receiptSession{
		ready: make(chan struct{}), history: make(chan receiptHistory, 1), historyPending: map[types.MessageID]struct{}{},
	}}
	close(run.receiptSession.ready)
	jid := "15551230000:42@s.whatsapp.net"
	run.pairedJID.Store(&jid)
	client := &MyClient{
		service: capture, Instance: instance, userID: instance.Id, config: cfg, run: run,
		loggerWrapper: logger_wrapper.NewLoggerManager(cfg), WAClient: whatsmeow.NewClient(&store.Device{}, nil),
		processedMessages: cache.New(time.Minute, 0),
	}
	payload, err := proto.Marshal(&waHistorySync.HistorySync{SyncType: waHistorySync.HistorySync_INITIAL_BOOTSTRAP.Enum()})
	if err != nil {
		t.Fatal(err)
	}
	var compressed bytes.Buffer
	zip := zlib.NewWriter(&compressed)
	if _, err := zip.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := zip.Close(); err != nil {
		t.Fatal(err)
	}
	event := &events.Message{Info: types.MessageInfo{MessageSource: types.MessageSource{IsFromMe: true}}}
	event.Info.Chat, _ = types.ParseJID("status@broadcast")
	event.RawMessage = &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		HistorySyncNotification: &waE2E.HistorySyncNotification{InitialHistBootstrapInlinePayload: compressed.Bytes()},
	}}
	if client.handleReceiptEvent(event) || len(run.receiptSession.history) != 1 {
		t.Fatal("the SDK must retain the notification while the worker has it queued")
	}
	if client.handleReceiptEvent(event) || len(run.receiptSession.history) != 1 {
		t.Fatal("redelivery acknowledged or duplicated unfinished history")
	}
	go client.runReceiptHistory()
	select {
	case call := <-capture.calls:
		if call.queue != instance.Id+".historysync" {
			t.Fatalf("unexpected history event path: %s", call.queue)
		}
	case <-time.After(time.Second):
		t.Fatal("history did not reach the application")
	}
	deadline := time.Now().Add(time.Second)
	for !client.handleReceiptEvent(event) {
		if time.Now().After(deadline) {
			t.Fatal("a subsequent delivery could not acknowledge processed history")
		}
		time.Sleep(time.Millisecond)
	}
}

type appStateVersionRecorder struct {
	store.AppStateStore
	versions chan uint64
}

func (s appStateVersionRecorder) PutAppStateVersion(_ context.Context, _ string, version uint64, _ [128]byte) error {
	s.versions <- version
	return nil
}

func (s appStateVersionRecorder) DeleteAppStateVersion(context.Context, string) error {
	s.versions <- 0
	return nil
}

func TestReceiptAppStateCursorWaitsForConfirmation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, retire := range []bool{true, false} {
			ctx, cancel := context.WithCancel(t.Context())
			run := &clientRun{ctx: ctx, receiptSession: &receiptSession{ready: make(chan struct{})}}
			writes := make(chan uint64, 2)
			state := receiptAppStateStore{AppStateStore: appStateVersionRecorder{versions: writes}, run: run}
			done := make(chan error, 1)
			go func() {
				err := state.DeleteAppStateVersion(t.Context(), "regular")
				if err == nil {
					err = state.PutAppStateVersion(t.Context(), "regular", 42, [128]byte{})
				}
				done <- err
			}()
			synctest.Wait()
			if len(writes) != 0 || len(done) != 0 {
				t.Fatal("the SDK advanced its app-state cursor before confirmation")
			}
			if retire {
				cancel()
				if err := <-done; !errors.Is(err, context.Canceled) || len(writes) != 0 {
					t.Fatalf("retirement advanced the cursor: %v", err)
				}
			} else {
				close(run.receiptSession.ready)
				if err := <-done; err != nil || len(writes) != 2 || <-writes != 0 || <-writes != 42 {
					t.Fatalf("the ready session could not advance the cursor: %v", err)
				}
				cancel()
			}
		}
	})
}

type provisionalQRRepository struct {
	instance_repository.InstanceRepository
	cleared        string
	rotation       chan struct{}
	finishRotation chan struct{}
}

func (r *provisionalQRRepository) UpdateQrcode(id, qr string) error {
	return r.UpdateQrcodeContext(context.Background(), id, qr)
}

func (r *provisionalQRRepository) UpdateQrcodeContext(ctx context.Context, id, qr string) error {
	if qr != "" {
		close(r.rotation)
		select {
		case <-r.finishRotation:
		case <-ctx.Done():
			return ctx.Err()
		}
		r.cleared = ""
		return nil
	}
	r.cleared = id
	return nil
}

func TestReceiptLifecycleCanCancelQRBeforeScan(t *testing.T) {
	cfg := &config.Config{LogDirectory: t.TempDir()}
	repo := &provisionalQRRepository{rotation: make(chan struct{}), finishRotation: make(chan struct{})}
	w := &whatsmeowService{
		config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg), instanceRepository: repo,
		clientPointer: runtime_registry.NewMap[*whatsmeow.Client](nil), myClientPointer: runtime_registry.NewMap[*MyClient](nil),
		killChannel: runtime_registry.NewMap[chan bool](nil), passkeyCeremony: ceremony.NewStore(),
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	run := &clientRun{ctx: ctx, cancel: cancel, stopped: make(chan struct{}), writes: &instanceWrites{}}
	run.receiptAwaiting.Store(true)
	socket := whatsmeow.NewClient(&store.Device{}, nil)
	run.socket.Store(socket)
	const id = "provisional-cancel"
	w.starts.Store(id, run)
	go func() {
		<-ctx.Done()
		w.starts.CompareAndDelete(id, run)
		close(run.stopped)
	}()
	run.pendingPairing.Store(&pendingQRPairing{jid: "pending"})
	if err := w.CancelProvisionalQR(id, socket); !errors.Is(err, ErrQRPairingPending) || ctx.Err() != nil {
		t.Fatalf("a competing cancel interrupted a pairing already in progress: %v", err)
	}
	run.pendingPairing.Store(nil)
	client := &MyClient{run: run, userID: id, instanceRepository: repo}
	updated := make(chan error, 1)
	go func() { updated <- client.updateCurrentQR("fixture rotation") }()
	<-repo.rotation
	canceled := make(chan error, 1)
	go func() { canceled <- w.CancelProvisionalQR(id, socket) }()
	close(repo.finishRotation)
	if err := <-updated; err != nil {
		t.Fatal(err)
	}
	if err := <-canceled; err != nil || repo.cleared != id || w.PairingClient(id) != nil {
		t.Fatalf("an unscanned QR did not cancel cleanly: %v", err)
	}
	if err := client.updateCurrentQR("obsolete rotation"); err != nil || repo.cleared != id {
		t.Fatalf("a retired worker restored the canceled QR: %v", err)
	}
}

func TestReceiptQRRotationAndRemovalRespectDeadlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const id = "blocked-rotation"
		repo := &provisionalQRRepository{rotation: make(chan struct{}), finishRotation: make(chan struct{})}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		run := &clientRun{ctx: ctx, cancel: cancel, writes: &instanceWrites{}}
		w := &whatsmeowService{instanceRepository: repo}
		w.starts.Store(id, run)
		w.instanceWrites.Store(id, run.writes)
		client := &MyClient{run: run, userID: id, instanceRepository: repo}
		updated := make(chan error, 1)
		go func() { updated <- client.updateCurrentQR("pending QR database write") }()
		<-repo.rotation

		removeCtx, stop := context.WithTimeout(ctx, 30*time.Millisecond)
		defer stop()
		started := time.Now()
		err := w.RemoveQRInstance(removeCtx, id, true, func(func() bool) (string, *instance_model.Instance, error) {
			t.Fatal("the timed-out removal tried to commit")
			return "", nil, nil
		})
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(started) > 50*time.Millisecond || !run.writes.mu.TryLock() {
			t.Fatalf("removal did not honor its own deadline and release the fence: %v", err)
		}
		run.writes.mu.Unlock()
		if err := <-updated; !errors.Is(err, context.DeadlineExceeded) || !run.pairingGate.TryLock() {
			t.Fatalf("rotation did not release the pairing lock after its database deadline: %v", err)
		}
		run.pairingGate.Unlock()
	})
}

type terminalReceiptRepository struct {
	instance_repository.InstanceRepository
	restoreErr error
}

func (terminalReceiptRepository) UpdatePairing(context.Context, string, string, string, func(context.Context, instance_model.QRPairingCheckpoint) error) error {
	return gorm.ErrRecordNotFound
}

func (r terminalReceiptRepository) ConfirmQRRestoredSession(context.Context, *instance_model.Instance, func() error) error {
	return r.restoreErr
}

func TestReceiptTerminalConfirmationRetiresTheUnpublishedWorker(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	run := &clientRun{ctx: ctx, cancel: cancel, receiptSession: &receiptSession{ready: make(chan struct{})}}
	run.receiptAwaiting.Store(true)
	jid := types.JID{User: "15551230000", Device: 42, Server: types.DefaultUserServer}
	client := &MyClient{
		run: run, WAClient: whatsmeow.NewClient(&store.Device{ID: &jid}, nil), userID: "terminal-receipt",
		instanceRepository: terminalReceiptRepository{}, loggerWrapper: logger_wrapper.NewLoggerManager(&config.Config{LogDirectory: t.TempDir()}),
	}
	if client.confirmQRPairing(jid.String(), &events.Connected{}) || ctx.Err() == nil {
		t.Fatal("terminal confirmation left the unpublished worker running")
	}
}

func TestReceiptTerminatedOnDefinitiveRestoredCredentialMismatch(t *testing.T) {
	for _, err := range []error{qrauth.ErrPairingProof, context.DeadlineExceeded} {
		t.Run(err.Error(), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			jid := types.JID{User: "15551230000", Device: 42, Server: types.DefaultUserServer}
			device := &store.Device{ID: &jid}
			run := &clientRun{ctx: ctx, cancel: cancel, receiptSession: &receiptSession{
				ready: make(chan struct{}), restored: &qrauth.PairingAttempt{JID: jid, Fingerprint: qrauth.Fingerprint(device)},
			}}
			run.receiptAwaiting.Store(true)
			cfg := &config.Config{LogDirectory: t.TempDir()}
			client := &MyClient{
				run: run, WAClient: whatsmeow.NewClient(device, nil), userID: "restore-mismatch", config: cfg,
				instanceRepository: terminalReceiptRepository{restoreErr: err}, loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
			}
			if client.confirmQRPairing(jid.String(), &events.Connected{}) {
				t.Fatal("a failed confirmation published the restored socket")
			}
			if (ctx.Err() != nil) != errors.Is(err, qrauth.ErrPairingProof) {
				t.Fatalf("restored socket retirement did not match the error: %v", err)
			}
		})
	}
}

func TestReceiptSDKRestartRetiresThePublishedClient(t *testing.T) {
	readyForReconnectTest(t)
	cfg := &config.Config{LogDirectory: t.TempDir()}
	restarted := make(chan struct{}, 2)
	repo := &reconnectTestRepository{get: func(string) (*instance_model.Instance, error) {
		restarted <- struct{}{}
		return nil, errors.New("stop the fixture before any network connection")
	}}
	w := &whatsmeowService{
		config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg), instanceRepository: repo,
		clientPointer: runtime_registry.NewMap[*whatsmeow.Client](nil), myClientPointer: runtime_registry.NewMap[*MyClient](nil),
		killChannel: runtime_registry.NewMap[chan bool](nil),
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	run := &clientRun{ctx: ctx, cancel: cancel, stopped: make(chan struct{}), receiptSession: &receiptSession{ready: make(chan struct{})}}
	close(run.receiptSession.ready)
	run.receiptSession.opening = true
	jid := "15551230000:42@s.whatsapp.net"
	run.pairedJID.Store(&jid)
	socket := whatsmeow.NewClient(&store.Device{Deleted: true}, nil)
	run.socket.Store(socket)
	const id = "reconnect-fresh-gate"
	w.starts.Store(id, run)
	w.clientPointer.Set(id, socket)
	go func() {
		<-ctx.Done()
		w.starts.CompareAndDelete(id, run)
		close(run.stopped)
	}()
	client := &MyClient{service: w, run: run, userID: id, WAClient: socket, loggerWrapper: w.loggerWrapper}
	if !client.handleReceiptEvent(&events.UndecryptableMessage{Info: types.MessageInfo{ID: "66000001"}}) ||
		w.clientPointer.Get(id) != socket {
		t.Fatal("an undecryptable message interrupted the SDK before its retry")
	}
	client.handleReceiptEvent(&events.ManualLoginReconnect{})
	if w.clientPointer.Get(id) != nil {
		t.Fatal("a server-requested reconnect left the socket accessible")
	}
	select {
	case <-restarted:
		if ctx.Err() == nil || w.clientPointer.Get(id) != nil {
			t.Fatal("reconnection did not retire the original socket before replacement")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the receipt-backed client was reconnected directly")
	}
}

func TestReceiptSDKReconnectRetriesAfterJoiningRejectedRequest(t *testing.T) {
	readyForReconnectTest(t)
	const id = "reconnect-after-rejection"
	cfg := &config.Config{LogDirectory: t.TempDir()}
	logger := logger_wrapper.NewLoggerManager(cfg)
	logger.GetLogger(id).LogInfo("Starting synthetic reconnect")
	synctest.Test(t, func(t *testing.T) {
		errStop := errors.New("stop the fixture before any network connection")
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		w := &whatsmeowService{
			config: cfg, loggerWrapper: logger,
			instanceRepository: &reconnectTestRepository{get: func(string) (*instance_model.Instance, error) { return nil, errStop }},
		}
		run := &clientRun{ctx: ctx, cancel: cancel, stopped: make(chan struct{})}
		run.receiptAwaiting.Store(true)
		run.pendingPairing.Store(&pendingQRPairing{jid: "pending"})
		socket := whatsmeow.NewClient(&store.Device{Deleted: true}, nil)
		run.socket.Store(socket)
		w.starts.Store(id, run)
		go func() {
			<-ctx.Done()
			w.starts.CompareAndDelete(id, run)
			close(run.stopped)
		}()
		unblock := make(chan struct{})
		explicit := w.reconnects.DoChan(id, func() (any, error) {
			<-unblock
			return w.attemptReconnect(id, nil)
		})
		recovery := make(chan error, 1)
		go func() { recovery <- w.reconnectClient(id, socket) }()
		synctest.Wait()
		close(unblock)
		if result := <-explicit; !errors.Is(result.Err, ErrQRPairingPending) {
			t.Fatalf("the conflicting request should leave the first login alone: %v", result.Err)
		}
		if err := <-recovery; err == nil || !strings.Contains(err.Error(), errStop.Error()) || ctx.Err() == nil {
			t.Fatalf("the SDK reconnect did not retry after the rejected request: %v", err)
		}
	})
}
