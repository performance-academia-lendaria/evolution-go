package whatsmeow_service

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/passkey/ceremony"
	"github.com/lib/pq"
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
	checkpoint       *instance_model.QRPairingCheckpoint
	confirmed        int
}

func (r *pairingTestRepository) ReserveQRPairing(_ context.Context, _, _, _, jid, attempt string) error {
	if r.reservationError != nil {
		return r.reservationError
	}
	r.reserved = &jid
	r.checkpoint = &instance_model.QRPairingCheckpoint{AttemptID: attempt, Phase: instance_model.QRPairingReserved}
	return nil
}

func (r *pairingTestRepository) BeginQRPairingCredential(_ context.Context, _, _, jid, attempt, fingerprint string) error {
	if r.reserved == nil || *r.reserved != jid || r.checkpoint == nil || r.checkpoint.AttemptID != attempt ||
		r.checkpoint.Phase != instance_model.QRPairingReserved {
		return gorm.ErrRecordNotFound
	}
	r.checkpoint = &instance_model.QRPairingCheckpoint{
		AttemptID: attempt, Phase: instance_model.QRPairingWriting, CredentialFingerprint: fingerprint,
	}
	return nil
}

func (r *pairingTestRepository) ReleaseUnwrittenQRPairingCredential(_ context.Context, _, _, jid, attempt, fingerprint string) error {
	if r.reserved == nil || *r.reserved != jid || r.checkpoint == nil || r.checkpoint.AttemptID != attempt ||
		r.checkpoint.Phase != instance_model.QRPairingWriting || r.checkpoint.CredentialFingerprint != fingerprint {
		return gorm.ErrRecordNotFound
	}
	r.reserved, r.checkpoint = nil, nil
	return nil
}

func (r *pairingTestRepository) ResolveQRPairingReservation(ctx context.Context, _, _, jid, attempt string, check func(context.Context, instance_model.QRPairingCheckpoint) (bool, error)) error {
	if r.reserved == nil || *r.reserved != jid || r.checkpoint == nil || r.checkpoint.AttemptID != attempt {
		return gorm.ErrRecordNotFound
	}
	if r.checkpoint.Phase == instance_model.QRPairingReserved {
		r.reserved, r.checkpoint = nil, nil
		return nil
	}
	retained, err := check(ctx, *r.checkpoint)
	if err != nil {
		return err
	}
	switch {
	case r.checkpoint.Phase == instance_model.QRPairingWriting && retained:
		updated := *r.checkpoint
		updated.Phase = instance_model.QRPairingCanConfirm
		r.checkpoint = &updated
	case r.checkpoint.Phase == instance_model.QRPairingCanConfirm && retained:
	default:
		return instance_repository.ErrQRPairingCredentialUncertain
	}
	return nil
}

func (r *pairingTestRepository) UpdatePairing(_ context.Context, _, jid, attempt string, _ func(context.Context, instance_model.QRPairingCheckpoint) error) error {
	if r.reserved == nil || *r.reserved != jid {
		return gorm.ErrRecordNotFound
	}
	if r.checkpoint != nil && (r.checkpoint.AttemptID != attempt || r.checkpoint.Phase != instance_model.QRPairingCanConfirm) {
		return gorm.ErrRecordNotFound
	}
	r.confirmed++
	return nil
}

func TestQRExpiryAndPairingReserveAWorkerExclusively(t *testing.T) {
	cfg := &config.Config{ClientName: "host", LogDirectory: t.TempDir()}
	repo := &pairingTestRepository{}
	service := whatsmeowService{config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg), instanceRepository: repo}
	jid := types.JID{User: "15551234567", Device: 42, Server: types.DefaultUserServer}
	run := &clientRun{ctx: t.Context(), writes: &instanceWrites{}}
	session := MyClient{run: run}
	if !service.reserveQRPairing(run, "fixture", cfg.ClientName, "", jid) {
		t.Fatal("could not reserve a new pairing")
	}
	// An expiry callback may arrive after its rotation loop already checked
	// that no pairing was running. It must not reach the repo or the socket.
	session.teardownQR("QR count reached", true)
	if run.qrEnding.Load() || session.pendingQRPairing() == nil {
		t.Fatal("QR expiry terminated the reserved pairing")
	}

	run = &clientRun{ctx: t.Context(), writes: &instanceWrites{}}
	session.run = run
	if !session.claimQRExpiry() || session.claimQRExpiry() {
		t.Fatal("the expiry should claim the worker once")
	}
	if service.reserveQRPairing(run, "fixture", cfg.ClientName, "", jid) {
		t.Fatal("a late pairing reserved an expiring worker")
	}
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
	instance.PendingPairingCheckpoint = repo.checkpoint
	staleSnapshot := instance

	dsn := "file:" + filepath.Join(t.TempDir(), "auth.db") + "?_pragma=foreign_keys(1)"
	devices, err := sqlstore.New(ctx, "sqlite", dsn, nil)
	if err != nil {
		t.Fatal(err)
	}
	device := devices.NewDevice()
	device.Container = confirmedLogoutStore{
		DeviceContainer: device.Container,
		putDevice:       w.guardFirstQRDeviceSave(run, instance.Id, cfg.ClientName, devices, device.Container.PutDevice),
		beforeDelete: func(ctx context.Context, device *store.Device) (func(context.Context), error) {
			return w.recordClientLogout(ctx, run, instance.Id, device.GetJID().String(), "")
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
	instance.PendingPairingCheckpoint = repo.checkpoint
	if instance.PendingPairingCheckpoint.Phase != instance_model.QRPairingCanConfirm {
		t.Fatal("the first save returned before the confirmation gate was durable")
	}
	// The SDK can try to roll back after sending the pairing acknowledgement,
	// even if the remote received it. Keep the key needed to find out.
	if err := device.Delete(ctx); !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("ambiguous pairing could erase its saved credential: %v", err)
	}
	if err := devices.Close(); err != nil {
		t.Fatal(err)
	}
	if recovered, _, err := loadQRPairingDevice(ctx, repo, &instance, cfg.ClientName, devices); recovered != nil || err == nil {
		t.Fatal("unavailable storage looked like a known device state")
	}

	reopened, err := sqlstore.New(ctx, "sqlite", dsn, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	empty, err := sqlstore.New(ctx, "sqlite", "file:"+filepath.Join(t.TempDir(), "replacement.db")+"?_pragma=foreign_keys(1)", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer empty.Close()
	if recovered, _, err := loadQRPairingDevice(ctx, repo, &instance, cfg.ClientName, empty); recovered != nil || !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("an empty replacement store erased an authorized pairing: %v", err)
	}
	wrongDevice := empty.NewDevice()
	wrongDevice.ID, wrongDevice.Account = &jid, device.Account
	if err := wrongDevice.Save(ctx); err != nil {
		t.Fatal(err)
	}
	if recovered, _, err := loadQRPairingDevice(ctx, repo, &instance, cfg.ClientName, empty); recovered != nil || !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("a credential of the same JID but from a different attempt was recovered: %v", err)
	}
	if recovered, _, err := loadQRPairingDevice(ctx, repo, &instance, "foreign-host", reopened); recovered != nil || !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("foreign host recovered a device: %v", err)
	}
	recovered, _, err := loadQRPairingDevice(ctx, repo, &staleSnapshot, cfg.ClientName, reopened)
	if err != nil || recovered.GetJID() != jid {
		t.Fatalf("restart did not load the original device: %v", err)
	}
	restarted := &clientRun{ctx: ctx, writes: &instanceWrites{}}
	restarted.pendingPairing.Store(run.pendingPairing.Load())
	client := MyClient{run: restarted, WAClient: whatsmeow.NewClient(recovered, nil), instanceRepository: repo}
	client.myEventHandler(&events.PushNameSetting{})
	if repo.confirmed != 0 || client.pendingQRPairing() == nil {
		t.Fatal("finding the credential or metadata prematurely promoted the pairing")
	}
	if !client.confirmQRPairing(jid.String(), &events.Connected{}) || repo.confirmed != 1 || client.pendingQRPairing() != nil {
		t.Fatal("authenticated reconnect did not promote the saved device")
	}
}

func TestQRPairingReleasesAReservedAttemptWithoutTouchingTheAuthStore(t *testing.T) {
	ctx := context.Background()
	jid := types.JID{User: "15551234567", Device: 42, Server: types.DefaultUserServer}
	value := jid.String()
	repo := &pairingTestRepository{reserved: &value, checkpoint: &instance_model.QRPairingCheckpoint{
		AttemptID: "first-attempt", Phase: instance_model.QRPairingReserved,
	}}
	instance := instance_model.Instance{ClientName: "host", PendingPairingJID: &value, PendingPairingCheckpoint: repo.checkpoint}
	run := &clientRun{ctx: ctx}
	run.pendingPairing.Store(&pendingQRPairing{jid: value, attemptID: repo.checkpoint.AttemptID})
	run.pairingCommit.Store(true)
	client := MyClient{run: run, Instance: &instance, instanceRepository: repo}
	client.handleQRPairingError(&events.PairError{ID: jid, Error: whatsmeow.ErrPairRejectedLocally})
	if !run.pairingCommit.Load() || repo.reserved == nil {
		t.Fatal("a concurrent rejected callback cancelled the reserved pairing")
	}
	client.handleQRPairingError(&events.PairError{ID: jid, Error: &whatsmeow.PairDatabaseError{
		Message: "failed to save device store", DBErr: errors.New("fixture write failed"),
	}})
	if run.pairingCommit.Load() || repo.reserved == nil {
		t.Fatal("the SDK error should allow recovery to check the abandoned reservation")
	}
	if recovered, _, err := loadQRPairingDevice(ctx, repo, &instance, instance.ClientName, nil); recovered != nil || err != nil || repo.reserved != nil {
		t.Fatalf("an unstarted reservation did not release without an auth-store lookup: %v", err)
	}
}

func TestRejectedPairingWithoutReservationRetiresDisconnectedClient(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	run := &clientRun{ctx: ctx, cancel: cancel}
	const id = "rejected-pairing"
	ceremonies := ceremony.NewStore()
	oldToken := ceremonies.Start(id, nil)
	client := MyClient{run: run, userID: id, passkeyCeremony: ceremonies}
	client.handleQRPairingError(&events.PairError{Error: whatsmeow.ErrPairRejectedLocally})
	if ctx.Err() == nil {
		t.Fatal("the rejected pairing left the disconnected client registered")
	}
	if _, _, alive := ceremonies.Lookup(oldToken); alive {
		t.Fatal("a rejected pairing left the old ceremony active")
	}
	newToken := ceremonies.Start(id, nil)
	client.handleQRPairingError(&events.PairError{Error: whatsmeow.ErrPairRejectedLocally})
	if _, _, alive := ceremonies.Lookup(newToken); !alive {
		t.Fatal("an old callback invalidated the replacement ceremony")
	}
}

type failingPairingDeviceLookup struct {
	err        error
	calls      int
	successful int
}

func (s *failingPairingDeviceLookup) GetDevice(context.Context, types.JID) (*store.Device, error) {
	s.calls++
	if s.calls <= s.successful {
		return nil, nil
	}
	return nil, s.err
}

func TestFirstPairingSaveReleasesItsMarkerWhenItNeverInvokesTheWrite(t *testing.T) {
	ctx := context.Background()
	cfg := &config.Config{ClientName: "host", LogDirectory: t.TempDir()}
	repo := &pairingTestRepository{}
	w := whatsmeowService{config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg), instanceRepository: repo}
	run := &clientRun{ctx: ctx, writes: &instanceWrites{}}
	jid := types.JID{User: "15551234567", Device: 42, Server: types.DefaultUserServer}
	if !w.reserveQRPairing(run, "fixture", cfg.ClientName, "", jid) {
		t.Fatal("could not reserve pairing")
	}
	lookup := &failingPairingDeviceLookup{err: errors.New("auth store failed before write"), successful: 1}
	save := w.guardFirstQRDeviceSave(run, "fixture", cfg.ClientName, lookup, func(context.Context, *store.Device) error {
		t.Error("the auth write ran despite the storage error")
		return nil
	})
	devices, err := sqlstore.New(ctx, "sqlite", pairingRestartStore(t.TempDir(), "auth.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer devices.Close()
	device := devices.NewDevice()
	device.ID = &jid
	if err := save(ctx, device); !errors.Is(err, lookup.err) || repo.checkpoint != nil {
		t.Fatalf("the unused write marker was not released: %v", err)
	}
}

func TestFirstPairingSaveDistinguishesAWriteRejectionFromAnUncertainResult(t *testing.T) {
	for _, scenario := range []struct {
		name      string
		err       error
		reads     int
		keepProof bool
	}{
		{"postgres-rejection-and-confirmed-absence", &pq.Error{Code: "42501", Message: "permission denied"}, 3, false},
		{"postgres-rejection-and-lookup-failure", &pq.Error{Code: "42501", Message: "permission denied"}, 2, true},
		{"postgres-read-only-failover", &pq.Error{Code: "25006", Message: "read only"}, 3, true},
		{"connection-lost-during-write", io.ErrUnexpectedEOF, 2, true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx := context.Background()
			cfg := &config.Config{ClientName: "host", LogDirectory: t.TempDir()}
			repo := &pairingTestRepository{}
			w := whatsmeowService{config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg), instanceRepository: repo}
			run := &clientRun{ctx: ctx, writes: &instanceWrites{}}
			jid := types.JID{User: "15551234567", Device: 42, Server: types.DefaultUserServer}
			if !w.reserveQRPairing(run, "fixture", cfg.ClientName, "", jid) {
				t.Fatal("could not reserve pairing")
			}
			devices, err := sqlstore.New(ctx, "sqlite", pairingRestartStore(t.TempDir(), "auth.db"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer devices.Close()
			device := devices.NewDevice()
			device.ID = &jid
			lookup := &failingPairingDeviceLookup{err: errors.New("auth store lookup unavailable after write"), successful: scenario.reads}
			save := w.guardFirstQRDeviceSave(run, "fixture", cfg.ClientName, lookup,
				func(context.Context, *store.Device) error { return scenario.err })
			if err := save(ctx, device); !errors.Is(err, scenario.err) {
				t.Fatalf("unexpected result from the first credential save: %v", err)
			}
			if (repo.checkpoint != nil) != scenario.keepProof {
				t.Fatal("the reservation did not reflect the known outcome of the write")
			}
		})
	}
}

func TestFirstPairingSaveKeepsACredentialRetainedDespiteAnSQLiteError(t *testing.T) {
	ctx := context.Background()
	cfg := &config.Config{ClientName: "host", LogDirectory: t.TempDir()}
	repo := &pairingTestRepository{}
	w := whatsmeowService{config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg), instanceRepository: repo}
	run := &clientRun{ctx: ctx, writes: &instanceWrites{}}
	jid := types.JID{User: "15551234567", Device: 42, Server: types.DefaultUserServer}
	if !w.reserveQRPairing(run, "fixture", cfg.ClientName, "", jid) {
		t.Fatal("could not reserve pairing")
	}
	dsn := pairingRestartStore(t.TempDir(), "auth.db")
	devices, err := sqlstore.New(ctx, "sqlite", dsn, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer devices.Close()
	raw, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if _, err := raw.Exec(`CREATE TRIGGER fixture_fail_after_insert AFTER INSERT ON whatsmeow_device
		BEGIN SELECT RAISE(FAIL, 'fixture retained the inserted row'); END`); err != nil {
		t.Fatal(err)
	}
	device := devices.NewDevice()
	device.ID = &jid
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	save := w.guardFirstQRDeviceSave(run, "fixture", cfg.ClientName, devices, devices.PutDevice)
	if err := save(ctx, device); !canCheckRejectedCredentialWrite(err) {
		t.Fatalf("expected a constraint error from the credential write: %v", err)
	}
	persisted, err := devices.GetDevice(ctx, jid)
	if err != nil || persisted == nil || repo.checkpoint == nil || repo.checkpoint.Phase != instance_model.QRPairingWriting {
		t.Fatalf("a structured error discarded the proof of a saved credential: %v", err)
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
	run.pendingPairing.Store(&pendingQRPairing{jid: value})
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
