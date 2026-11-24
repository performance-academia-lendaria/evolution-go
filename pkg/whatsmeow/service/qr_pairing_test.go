package whatsmeow_service

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/passkey/ceremony"
	"github.com/patrickmn/go-cache"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"gorm.io/gorm"
)

type pairingTestRepository struct {
	instance_repository.InstanceRepository
	reservationError error
	reserved         *string
	confirmed        int
}

func (r *pairingTestRepository) ReserveQRPairing(_ context.Context, _, _, _, jid string) error {
	if r.reservationError != nil {
		return r.reservationError
	}
	r.reserved = &jid
	return nil
}

func (r *pairingTestRepository) ReleaseQRPairing(_ context.Context, _, _, jid string) error {
	if r.reserved == nil || *r.reserved != jid {
		return gorm.ErrRecordNotFound
	}
	r.reserved = nil
	return nil
}

func (r *pairingTestRepository) UpdatePairing(_ context.Context, _, jid string) error {
	if r.reserved == nil || *r.reserved != jid {
		return gorm.ErrRecordNotFound
	}
	r.confirmed++
	return nil
}

func TestQRPairingRecoversExactDeviceFromReopenedAuthStore(t *testing.T) {
	ctx := context.Background()
	jid := types.JID{User: "15551234567", Device: 42, Server: types.DefaultUserServer}
	instance := instance_model.Instance{Id: "fixture", ClientName: "host"}
	repo := &pairingTestRepository{reservationError: errors.New("instances unavailable")}
	cfg := &config.Config{ClientName: instance.ClientName, LogDirectory: t.TempDir()}
	w := whatsmeowService{config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg), instanceRepository: repo}
	run := &clientRun{ctx: ctx, writes: &instanceWrites{}}
	if w.reserveQRPairing(run, instance.Id, instance.ClientName, "", jid) || run.pairingCommit.Load() {
		t.Fatal("PrePairCallback would allow saving credentials without a durable assignment")
	}
	repo.reservationError = nil
	if !w.reserveQRPairing(run, instance.Id, instance.ClientName, "", jid) || repo.reserved == nil ||
		*repo.reserved != jid.String() || w.reserveQRPairing(run, instance.Id, instance.ClientName, "", jid) {
		t.Fatal("PrePairCallback did not reserve exactly one attempt")
	}
	instance.PendingPairingJID = repo.reserved

	dsn := "file:" + filepath.Join(t.TempDir(), "auth.db") + "?_pragma=foreign_keys(1)"
	devices, err := sqlstore.New(ctx, "sqlite", dsn, nil)
	if err != nil {
		t.Fatal(err)
	}
	if recovered, err := loadQRPairingDevice(ctx, &instance, cfg.ClientName, devices); recovered != nil || !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("interruption before the first save must leave the pairing pending: %v", err)
	}
	device := devices.NewDevice()
	device.Container = confirmedLogoutStore{
		DeviceContainer: device.Container,
		beforeDelete: func(_ context.Context, device *store.Device) error {
			return w.recordClientLogout(run, instance.Id, device.GetJID().String())
		},
	}
	device.ID = &jid
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	if err := device.Save(ctx); err != nil {
		t.Fatal(err)
	}
	// The SDK can try to roll back after sending the pairing acknowledgement,
	// even if the remote received it. Keep the key needed to find out.
	if err := device.Delete(ctx); !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("ambiguous pairing could erase its saved credential: %v", err)
	}
	if err := devices.Close(); err != nil {
		t.Fatal(err)
	}
	if recovered, err := loadQRPairingDevice(ctx, &instance, cfg.ClientName, devices); recovered != nil || err == nil {
		t.Fatal("unavailable storage looked like a known device state")
	}

	reopened, err := sqlstore.New(ctx, "sqlite", dsn, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if recovered, err := loadQRPairingDevice(ctx, &instance, "foreign-host", reopened); recovered != nil || !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("foreign host recovered a device: %v", err)
	}
	recovered, err := loadQRPairingDevice(ctx, &instance, cfg.ClientName, reopened)
	if err != nil || recovered.GetJID() != jid {
		t.Fatalf("restart did not load the original device: %v", err)
	}
	restarted := &clientRun{ctx: ctx, writes: &instanceWrites{}}
	restarted.pendingPairing.Store(instance.PendingPairingJID)
	client := MyClient{run: restarted, WAClient: whatsmeow.NewClient(recovered, nil), instanceRepository: repo}
	client.myEventHandler(&events.PushNameSetting{})
	if repo.confirmed != 0 || client.pendingQRPairing() == nil {
		t.Fatal("finding the credential or metadata prematurely promoted the pairing")
	}
	if !client.confirmQRPairing(jid.String(), &events.Connected{}) || repo.confirmed != 1 || client.pendingQRPairing() != nil {
		t.Fatal("authenticated reconnect did not promote the saved device")
	}
}

func TestQRPairingReleasesFailedSaveOnlyAfterCheckingOriginalStore(t *testing.T) {
	ctx := context.Background()
	jid := types.JID{User: "15551234567", Device: 42, Server: types.DefaultUserServer}
	value := jid.String()
	repo := &pairingTestRepository{reserved: &value}
	run := &clientRun{ctx: ctx}
	run.pendingPairing.Store(&value)
	run.pairingCommit.Store(true)
	devices, err := sqlstore.New(ctx, "sqlite", "file:"+filepath.Join(t.TempDir(), "auth.db")+"?_pragma=foreign_keys(1)", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer devices.Close()
	client := MyClient{
		run: run, Instance: &instance_model.Instance{ClientName: "host"},
		instanceRepository: repo, qrPairingStore: devices, qrPairingOwner: "host",
	}
	client.handleQRPairingError(&events.PairError{ID: jid, Error: whatsmeow.ErrPairRejectedLocally})
	if !run.pairingCommit.Load() || repo.reserved == nil {
		t.Fatal("a concurrent rejected callback cancelled the reserved pairing")
	}
	client.handleQRPairingError(&events.PairError{ID: jid, Error: &whatsmeow.PairDatabaseError{
		Message: "failed to save device store", DBErr: errors.New("fixture write failed"),
	}})
	if run.pairingCommit.Load() || repo.reserved != nil {
		t.Fatal("the owner could not release a failed save with no credential")
	}
}

type pairingWebhookCapture struct {
	WhatsmeowService
	sent chan string
}

func (w pairingWebhookCapture) CallWebhook(_ *instance_model.Instance, _ string, payload []byte) {
	w.sent <- string(payload)
}

func TestPairingRetryDeliversAfterTheSingleSuccessfulWrite(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	jid := types.JID{User: "15551234567", Device: 42, Server: types.DefaultUserServer}
	value := jid.String()
	repo := &pairingTestRepository{reserved: &value}
	run := &clientRun{ctx: ctx, writes: &instanceWrites{}}
	run.pendingPairing.Store(&value)
	cfg := &config.Config{LogDirectory: t.TempDir()}
	receiver := pairingWebhookCapture{sent: make(chan string, 1)}
	client := MyClient{
		run: run, WAClient: whatsmeow.NewClient(&store.Device{}, nil), instanceRepository: repo,
		service: receiver, config: cfg, Instance: &instance_model.Instance{}, passkeyCeremony: ceremony.NewStore(),
		loggerWrapper: logger_wrapper.NewLoggerManager(cfg), userInfoCache: cache.New(cache.NoExpiration, 0),
		userID: "fixture", token: "fixture-token",
	}
	originalInfo := Values{map[string]string{"Id": client.userID, "Token": client.token}}
	client.userInfoCache.Set(client.token, originalInfo, cache.NoExpiration)
	run.pairingRetry.Store(true)
	client.retryQRPairingPersistence(value, &events.PairSuccess{ID: jid}, &run.pairingRetry)
	select {
	case <-receiver.sent:
	case <-time.After(time.Second):
		t.Fatal("the successful retry did not publish the captured pairing confirmation")
	}
	if repo.confirmed != 1 {
		t.Fatalf("notification tried to persist the same pairing %d times", repo.confirmed)
	}
	info, ok := client.userInfoCache.Get(client.token)
	if !ok || info.(Values).Get("Jid") != value || originalInfo.Get("Jid") != "" {
		t.Fatal("the cache must retain the recovered JID without mutating an active reader's snapshot")
	}
	run.pairedJID.Store(nil) // A recorded remote logout overtook a deferred notification.
	client.handleEvent(&events.PairSuccess{ID: jid}, value)
	select {
	case <-receiver.sent:
		t.Fatal("a revoked pairing notification escaped")
	case <-time.After(20 * time.Millisecond):
	}
}
