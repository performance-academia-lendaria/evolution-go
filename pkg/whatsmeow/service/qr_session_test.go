package whatsmeow_service

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	runtime_registry "github.com/evolution-foundation/evolution-go/pkg/runtime"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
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
