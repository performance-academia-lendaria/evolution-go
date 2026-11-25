package whatsmeow_service

import (
	"bytes"
	"compress/zlib"
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/passkey/ceremony"
	runtime_registry "github.com/evolution-foundation/evolution-go/pkg/runtime"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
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
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		run := &clientRun{ctx: ctx, receiptSession: &receiptSession{ready: make(chan struct{})}}
		client := &MyClient{run: run}
		ack := make(chan bool, 1)
		go func() { ack <- client.handleReceiptEvent(&events.Message{}) }()
		synctest.Wait()
		cancel()
		if <-ack {
			t.Fatal("the SDK was allowed to acknowledge an undelivered message")
		}
	})
}

func TestReceiptHistoryUsesOriginalNotificationAfterReadiness(t *testing.T) {
	cfg := &config.Config{LogDirectory: t.TempDir()}
	capture := &archiveCaptureService{calls: make(chan archiveWebhookCall, 1)}
	instance := &instance_model.Instance{Id: "history-receipt"}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	run := &clientRun{ctx: ctx}
	jid := "15551230000:42@s.whatsapp.net"
	run.pairedJID.Store(&jid)
	client := &MyClient{
		service: capture, Instance: instance, userID: instance.Id, config: cfg, run: run,
		loggerWrapper: logger_wrapper.NewLoggerManager(cfg), WAClient: whatsmeow.NewClient(&store.Device{}, nil),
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
	event.RawMessage = &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		HistorySyncNotification: &waE2E.HistorySyncNotification{InitialHistBootstrapInlinePayload: compressed.Bytes()},
	}}
	if !client.deliverReceiptHistory(event, jid) {
		t.Fatal("the ready session rejected the original history notification")
	}
	select {
	case call := <-capture.calls:
		if call.queue != instance.Id+".historysync" {
			t.Fatalf("unexpected history event path: %s", call.queue)
		}
	case <-time.After(time.Second):
		t.Fatal("history did not reach the application")
	}
}

type provisionalQRRepository struct {
	instance_repository.InstanceRepository
	cleared string
}

func (r *provisionalQRRepository) UpdateQrcode(id, qr string) error {
	if qr != "" {
		return errors.New("expected the stale QR to be cleared")
	}
	r.cleared = id
	return nil
}

func TestReceiptLifecycleCanCancelQRBeforeScan(t *testing.T) {
	cfg := &config.Config{LogDirectory: t.TempDir()}
	repo := &provisionalQRRepository{}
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
	if err := w.CancelProvisionalQR(id, socket); err != nil || repo.cleared != id || w.PairingClient(id) != nil {
		t.Fatalf("an unscanned QR did not cancel cleanly: %v", err)
	}
}

func TestReceiptRecoveryRetiresTheOldClient(t *testing.T) {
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
	jid := "15551230000:42@s.whatsapp.net"
	run.pairedJID.Store(&jid)
	socket := whatsmeow.NewClient(&store.Device{}, nil)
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
	client.handleReceiptEvent(&events.UndecryptableMessage{Info: types.MessageInfo{ID: "66000001"}})
	select {
	case <-restarted:
		if ctx.Err() == nil || w.clientPointer.Get(id) != nil {
			t.Fatal("reconnection did not retire the original socket before replacement")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the receipt-backed client was reconnected directly")
	}
}
