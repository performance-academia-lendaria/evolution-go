package whatsmeow_service

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"github.com/evolution-foundation/evolution-go/pkg/runtime"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types/events"
)

func TestResumeQRSessionRefusesRevocationAndDifferentIdentity(t *testing.T) {
	readyForReconnectTest(t)
	const jid = "15550001838:2@s.whatsapp.net"
	const callback = "https://example.test/whatsapp/webhook"
	instance := &instance_model.Instance{Id: "qr", Jid: jid, ClientName: "test-host", Webhook: callback}
	w := &whatsmeowService{
		config: &config.Config{ClientName: "test-host"},
		instanceRepository: &reconnectTestRepository{get: func(string) (*instance_model.Instance, error) {
			return instance, nil
		}},
	}
	if err := w.ResumeQRSession(instance.Id, callback, "15550008378:2@s.whatsapp.net"); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Fatalf("different identity: %v", err)
	}
	instance.DisconnectReason = events.ConnectFailureLoggedOut.String()
	if err := w.ResumeQRSession(instance.Id, callback, jid); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Fatalf("revoked credential: %v", err)
	}
	instance.DisconnectReason = ""
	instance.PendingPairingJID = new(string)
	if err := w.ResumeQRSession(instance.Id, callback, jid); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Fatalf("pending replacement: %v", err)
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
		ClientName: cfg.ClientName, Webhook: "https://example.test/whatsapp/webhook",
	}
	w := &whatsmeowService{
		config: cfg, deviceStore: deviceStoreInitializer{store: devices},
		loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
		clientPointer: new(runtime_registry.Map[*whatsmeow.Client]),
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
