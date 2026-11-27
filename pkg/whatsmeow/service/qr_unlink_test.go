package whatsmeow_service

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"github.com/evolution-foundation/evolution-go/pkg/runtime"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	_ "modernc.org/sqlite"
)

type logoutFixtureRepository struct {
	instance_repository.InstanceRepository
	instance *instance_model.Instance
}

func (r logoutFixtureRepository) GetInstanceByIDContext(context.Context, string) (*instance_model.Instance, error) {
	return r.instance, nil
}

func (r logoutFixtureRepository) IsQRDeviceAssigned(context.Context, string) (bool, error) {
	return false, nil
}

func newQRUnlinkFixtureStore(t *testing.T) (string, *sql.DB, *qrauth.DeviceStore) {
	t.Helper()
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "dbdata"), 0700); err != nil {
		t.Fatal(err)
	}
	driver, dsn := qrauth.DeviceStoreConnection("", dir)
	raw, err := sql.Open(driver, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { raw.Close() })
	devices, err := qrauth.NewDeviceStore(t.Context(), raw, driver, nil)
	if err != nil {
		t.Fatal(err)
	}
	return dir, raw, devices
}

func TestQueuedUnlinkChecksTheOriginalCredential(t *testing.T) {
	ctx := t.Context()
	dir, _, devices := newQRUnlinkFixtureStore(t)
	jid := types.JID{User: "15551234567", Device: 46, Server: types.DefaultUserServer}
	original := devices.NewDevice()
	original.ID = &jid
	saveHistoryTestDevice(t, original)
	service := whatsmeowService{
		config:             &config.Config{},
		instanceRepository: logoutFixtureRepository{},
		exPath:             dir,
	}
	savedJID := jid.String()
	credential, err := service.QRUnlinkCredential(ctx, savedJID)
	fingerprint := credential.Fingerprint
	if err != nil || fingerprint != qrauth.Fingerprint(original) {
		t.Fatalf("could not identify the original credential: %v", err)
	}
	if err := devices.DeleteDevice(ctx, original); err != nil {
		t.Fatal(err)
	}
	replacement := devices.NewDevice()
	replacement.ID = &jid
	saveHistoryTestDevice(t, replacement)
	confirmed := time.Now()
	for _, tc := range []struct {
		name        string
		fingerprint *string
		confirmed   *time.Time
	}{
		{"queued", &fingerprint, nil},
		{"legacy receipt", nil, &confirmed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := instance_model.QRCommand{UnlinkJID: &savedJID, UnlinkCredentialFingerprint: tc.fingerprint, UnlinkCompletedAt: tc.confirmed}
			if err := service.unlinkStoredDevice(t.Context(), &job); !errors.Is(err, qrauth.ErrPairingProof) {
				t.Fatalf("unlink accepted a receipt without proof of the current credential: %v", err)
			}
			saved, err := devices.GetDevice(t.Context(), jid)
			if err != nil || qrauth.Fingerprint(saved) != qrauth.Fingerprint(replacement) {
				t.Fatalf("unlink changed the replacement credential: %v", err)
			}
		})
	}
	acknowledged := instance_model.QRCommand{UnlinkJID: &savedJID, UnlinkCredentialFingerprint: &fingerprint, UnlinkCompletedAt: &confirmed}
	if err := service.unlinkStoredDevice(ctx, &acknowledged); err != nil {
		t.Fatalf("the acknowledged unlink could not finish after the original credential disappeared: %v", err)
	}
	if saved, err := devices.GetDevice(ctx, jid); err != nil || qrauth.Fingerprint(saved) != qrauth.Fingerprint(replacement) {
		t.Fatalf("acknowledged cleanup changed the replacement credential: %v", err)
	}
	currentFingerprint := qrauth.Fingerprint(replacement)
	job := instance_model.QRCommand{UnlinkJID: &savedJID, UnlinkCredentialFingerprint: &currentFingerprint, UnlinkCompletedAt: &confirmed}
	if err := service.unlinkStoredDevice(ctx, &job); err != nil {
		t.Fatalf("could not clean up the acknowledged credential: %v", err)
	}
	if saved, err := devices.GetDevice(ctx, jid); err != nil || saved != nil {
		t.Fatalf("the acknowledged credential remained in storage: %v", err)
	}
}

func TestRequiredUnlinkProxyCanUseARotatedPasswordForTheSameRoute(t *testing.T) {
	service := whatsmeowService{config: &config.Config{
		ProxyHost: "fixture.test", ProxyPort: "1080", ProxyProtocol: "socks5",
		ProxyUsername: "fixture", ProxyPassword: "current",
	}}
	captured := ProxyConfig{
		Required: true, Host: "FIXTURE.test", Port: "1080", Protocol: "socks5",
		Username: "fixture", Password: "obsolete",
	}
	updated, ok := service.rotatedUnlinkProxy(captured)
	if !ok || !updated.Required || updated.Password != "current" || updated.Host != captured.Host || updated.Username != captured.Username {
		t.Fatal("the saved proxy route could not reuse the rotated password")
	}
	for _, changed := range []ProxyConfig{
		{Required: true, Host: "another.test", Port: "1080", Protocol: "socks5", Username: "fixture"},
		{Required: true, Host: "fixture.test", Port: "1080", Protocol: "socks5", Username: "another"},
		{Required: true, Host: "fixture.test", Port: "1080", Protocol: "http", Username: "fixture"},
	} {
		if _, ok := service.rotatedUnlinkProxy(changed); ok {
			t.Fatal("the updated credentials crossed proxy routes or logins")
		}
	}
}

func TestQRUnlinkCredentialLookupHonorsDeadlineDuringSQLiteWrite(t *testing.T) {
	dir, raw, devices := newQRUnlinkFixtureStore(t)
	jid := types.JID{User: "15551234567", Device: 46, Server: types.DefaultUserServer}
	device := devices.NewDevice()
	device.ID = &jid
	saveHistoryTestDevice(t, device)
	tx, err := raw.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(t.Context(), "UPDATE whatsmeow_device SET noise_key = noise_key WHERE jid = ?", jid.String()); err != nil {
		t.Fatal(err)
	}
	service := whatsmeowService{config: &config.Config{}, exPath: dir, deviceStore: deviceStoreInitializer{store: devices}}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		credential, err := service.QRUnlinkCredential(ctx, jid.String())
		fingerprint := credential.Fingerprint
		if err == nil && fingerprint != qrauth.Fingerprint(device) {
			err = errors.New("the lookup did not return the expected credential")
		}
		result <- err
	}()
	select {
	case err := <-result:
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("the lookup waited for a SQLite writer after its deadline")
	}
}

func TestQRUnlinkCredentialLookupHonorsDeadlineUnderExclusiveSQLiteLock(t *testing.T) {
	t.Run("held past deadline", func(t *testing.T) { checkQRUnlinkLookupUnderExclusiveSQLiteLock(t, 0) })
	t.Run("released before deadline", func(t *testing.T) { checkQRUnlinkLookupUnderExclusiveSQLiteLock(t, 100*time.Millisecond) })
}

func checkQRUnlinkLookupUnderExclusiveSQLiteLock(t *testing.T, releaseAfter time.Duration) {
	t.Helper()
	dir, raw, devices := newQRUnlinkFixtureStore(t)
	jid := types.JID{User: "15551234567", Device: 46, Server: types.DefaultUserServer}
	device := devices.NewDevice()
	device.ID = &jid
	saveHistoryTestDevice(t, device)
	writer, err := raw.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if _, err := writer.ExecContext(t.Context(), "PRAGMA journal_mode=DELETE; BEGIN EXCLUSIVE"); err != nil {
		t.Fatal(err)
	}
	deadline := 50 * time.Millisecond
	if releaseAfter == 0 {
		defer writer.ExecContext(t.Context(), "ROLLBACK")
	} else {
		deadline = time.Second
		released := make(chan error, 1)
		time.AfterFunc(releaseAfter, func() {
			_, err := writer.ExecContext(t.Context(), "ROLLBACK")
			released <- err
		})
		defer func() {
			if err := <-released; err != nil {
				t.Error(err)
			}
		}()
	}
	service := whatsmeowService{config: &config.Config{}, exPath: dir}
	ctx, cancel := context.WithTimeout(t.Context(), deadline)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		credential, err := service.QRUnlinkCredential(ctx, jid.String())
		fingerprint := credential.Fingerprint
		if err == nil && fingerprint != qrauth.Fingerprint(device) {
			err = errors.New("the lookup did not return the expected credential")
		}
		result <- err
	}()
	select {
	case err := <-result:
		if releaseAfter > 0 && err != nil {
			t.Fatalf("lookup did not retry a brief SQLite lock: %v", err)
		}
		if releaseAfter == 0 && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("lookup did not honor its deadline: %v", err)
		}
	case <-time.After(deadline + time.Second):
		t.Fatal("the lookup waited for an exclusive SQLite lock after its deadline")
	}
}

func TestQRUnlinkRejectsBlankAuthStore(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "dbdata"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "dbdata", "main.db"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	service := whatsmeowService{config: &config.Config{}, exPath: dir}
	if _, err := service.QRUnlinkCredential(t.Context(), "15551234567:46@s.whatsapp.net"); err == nil {
		t.Fatal("a blank authentication store was used as proof of absence")
	}
	driver, dsn := qrauth.DeviceStoreConnection("", dir)
	raw, err := sql.Open(driver, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	var initialized bool
	if err := raw.QueryRowContext(t.Context(), `SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE name = 'whatsmeow_device')`).Scan(&initialized); err != nil || initialized {
		t.Fatalf("the unlink initialized a blank authentication store: %v", err)
	}
}

func TestQRUnlinkUpgradesAnExistingLegacyAuthSchema(t *testing.T) {
	dir, raw, devices := newQRUnlinkFixtureStore(t)
	ctx := t.Context()
	jid := types.JID{User: "15551234567", Device: 46, Server: types.DefaultUserServer}
	device := devices.NewDevice()
	device.ID = &jid
	saveHistoryTestDevice(t, device)
	setUnlinkFixtureAuthVersion14(t, raw)
	service := whatsmeowService{config: &config.Config{}, exPath: dir}
	credential, err := service.QRUnlinkCredential(ctx, jid.String())
	fingerprint := credential.Fingerprint
	if err != nil || fingerprint != qrauth.Fingerprint(device) {
		t.Fatalf("unlink lookup could not read the credential in the older store: %v", err)
	}
}

func setUnlinkFixtureAuthVersion14(t *testing.T, raw *sql.DB) {
	t.Helper()
	for _, statement := range []string{
		"PRAGMA journal_mode=DELETE",
		"ALTER TABLE whatsmeow_device DROP COLUMN companion_meta_nonce",
		"ALTER TABLE whatsmeow_chat_settings DROP COLUMN wasa_root_secret_id",
		"UPDATE whatsmeow_version SET version = 14",
	} {
		if _, err := raw.ExecContext(t.Context(), statement); err != nil {
			t.Fatal(err)
		}
	}
}

func TestQRUnlinkCommitsCleanupAfterRetryingBlockedSQLiteUpgrade(t *testing.T) {
	dir, raw, devices := newQRUnlinkFixtureStore(t)
	ctx := t.Context()
	jid := types.JID{User: "15551234567", Device: 46, Server: types.DefaultUserServer}
	device := devices.NewDevice()
	device.ID = &jid
	saveHistoryTestDevice(t, device)
	setUnlinkFixtureAuthVersion14(t, raw)
	reader, err := raw.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Rollback()
	var count int
	if err := reader.QueryRowContext(ctx, "SELECT count(*) FROM whatsmeow_device").Scan(&count); err != nil || count != 1 {
		t.Fatalf("could not hold the fixture read lock: %v", err)
	}
	released := make(chan error, 1)
	time.AfterFunc(100*time.Millisecond, func() { released <- reader.Rollback() })
	defer func() {
		if err := <-released; err != nil {
			t.Error(err)
		}
	}()
	service := whatsmeowService{config: &config.Config{}, exPath: dir, instanceRepository: logoutFixtureRepository{}}
	savedJID, fingerprint, confirmed := jid.String(), qrauth.Fingerprint(device), time.Now()
	job := instance_model.QRCommand{UnlinkJID: &savedJID, UnlinkCredentialFingerprint: &fingerprint, UnlinkCompletedAt: &confirmed}
	attempt, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if err := service.unlinkStoredDevice(attempt, &job); err != nil {
		t.Fatalf("unlink failed after the read lock was released: %v", err)
	}
	if err := raw.QueryRowContext(ctx, "SELECT count(*) FROM whatsmeow_device").Scan(&count); err != nil || count != 0 {
		t.Fatalf("unlink acknowledged a deletion that did not commit: count=%d, err=%v", count, err)
	}
}

func TestLegacyLogoutFinishesDeviceCleanupAfterDeadline(t *testing.T) {
	t.Run("explicit", func(t *testing.T) { checkLegacyLogoutCleanupAfterDeadline(t, false) })
	t.Run("remote", func(t *testing.T) { checkLegacyLogoutCleanupAfterDeadline(t, true) })
}

func checkLegacyLogoutCleanupAfterDeadline(t *testing.T, confirmed bool) {
	t.Helper()
	container, err := sqlstore.New(t.Context(), "sqlite", "file::memory:?_pragma=foreign_keys(1)", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer container.Close()
	device := container.NewDevice()
	jid := types.JID{User: "15551234567", Device: 46, Server: types.DefaultUserServer}
	device.ID = &jid
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	if err := device.Save(t.Context()); err != nil {
		t.Fatal(err)
	}
	device.Container = confirmedLogoutStore{
		DeviceContainer: container,
		beforeDelete: func(context.Context, *store.Device) (func(context.Context), error) {
			if confirmed {
				return func(context.Context) {}, nil
			}
			return nil, nil
		},
	}
	const id = "logout-fixture"
	client := &whatsmeow.Client{Store: device}
	service := whatsmeowService{
		instanceRepository: logoutFixtureRepository{instance: &instance_model.Instance{Id: id, Jid: jid.String()}},
		clientPointer:      runtime_registry.NewMap(map[string]*whatsmeow.Client{id: client}),
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cleanup := func(networkCtx context.Context) error {
		// Simulate the deadline expiring after the server acknowledges logout.
		cancel()
		return device.Delete(networkCtx)
	}
	if confirmed {
		err = cleanup(ctx)
	} else {
		err = service.withLegacyQRLogout(ctx, id, client, cleanup)
	}
	if err != nil {
		t.Fatalf("acknowledged logout did not finish local cleanup: %v", err)
	}
	if device, err := container.GetDevice(t.Context(), jid); device != nil || err != nil {
		t.Fatalf("the acknowledged device remained in storage: %v", err)
	}
}

func TestLogoutGuardSurvivesTheFirstDeviceSave(t *testing.T) {
	ctx := context.Background()
	container, err := sqlstore.New(ctx, "sqlite", "file::memory:?_pragma=foreign_keys(1)", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer container.Close()
	device := container.NewDevice()
	jid := types.JID{User: "15551234567", Device: 42, Server: types.DefaultUserServer}
	device.ID = &jid
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	unavailable := errors.New("instance database unavailable")
	acknowledgement := unavailable
	device.Container = confirmedLogoutStore{
		DeviceContainer: device.Container,
		beforeDelete:    func(context.Context, *store.Device) (func(context.Context), error) { return nil, acknowledgement },
	}
	if err := device.Save(ctx); err != nil {
		t.Fatal(err)
	}
	if err := device.Delete(ctx); !errors.Is(err, unavailable) {
		t.Fatalf("first save bypassed the logout guard: %v", err)
	}
	if saved, err := container.GetDevice(ctx, jid); err != nil || saved == nil {
		t.Fatalf("failed acknowledgement lost the credential: %v", err)
	}
	acknowledgement = nil
	if err := device.Delete(ctx); err != nil {
		t.Fatal(err)
	}
	if saved, err := container.GetDevice(ctx, jid); err != nil || saved != nil {
		t.Fatalf("confirmed logout did not clear the credential: %v", err)
	}
}

func TestUnlinkWorkerDoesNotEraseCredentialsOnUnclassifiedSDKLogout(t *testing.T) {
	ctx := context.Background()
	container, err := sqlstore.New(ctx, "sqlite", "file::memory:?_pragma=foreign_keys(1)", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer container.Close()
	device := container.NewDevice()
	jid := types.JID{User: "15551234567", Device: 42, Server: types.DefaultUserServer}
	device.ID = &jid
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	if err := device.Save(ctx); err != nil {
		t.Fatal(err)
	}
	device.Container = retainedUnlinkStore{DeviceContainer: device.Container}
	if err := device.Delete(ctx); err != nil {
		t.Fatal(err)
	}
	if saved, err := container.GetDevice(ctx, jid); err != nil || saved == nil {
		t.Fatalf("unclassified logout erased the device's durable credentials: %v", err)
	}
}
