package whatsmeow_service

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	runtime_registry "github.com/evolution-foundation/evolution-go/pkg/runtime"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func TestQRPairingRecoversAcrossProcessDeath(t *testing.T) {
	dsn := os.Getenv("EVOLUTION_QR_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set EVOLUTION_QR_TEST_DATABASE_URL to run with disposable PostgreSQL")
	}
	target, err := pgx.ParseConfig(dsn)
	if err != nil || target.Host != "127.0.0.1" || target.Database != "evolution_qr_test" ||
		target.Port == 0 || len(target.Fallbacks) != 0 || target.TLSConfig != nil {
		t.Fatal("the fixture requires the disposable evolution_qr_test database on loopback")
	}
	mode := os.Getenv("EVOLUTION_PAIRING_TEST_CRASH")
	schema := os.Getenv("EVOLUTION_PAIRING_TEST_SCHEMA")
	if mode == "" {
		schema = "pairing_restart_" + uuid.NewString()[:8]
	}
	target.RuntimeParams["search_path"] = schema
	connection := stdlib.OpenDB(*target)
	defer connection.Close()
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: connection}), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	repo := instance_repository.NewInstanceRepository(db)
	if mode != "" {
		interruptPairingWorker(t, repo, mode)
		return
	}
	identifier := pgx.Identifier{schema}.Sanitize()
	if err := db.Exec("CREATE SCHEMA " + identifier).Error; err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP SCHEMA " + identifier + " CASCADE")
	if err := db.AutoMigrate(&instance_model.Instance{}, &instance_model.QRCommand{}); err != nil {
		t.Fatal(err)
	}
	t.Run("reuse JID after legacy logout", func(t *testing.T) {
		checkLegacyLogoutCleanupBeforeRePairing(t, repo, "")
	})
	t.Run("retry failed legacy logout cleanup", func(t *testing.T) {
		checkLegacyLogoutCleanupBeforeRePairing(t, repo, "credential")
	})
	t.Run("retry failed legacy logout receipt", func(t *testing.T) {
		checkLegacyLogoutCleanupBeforeRePairing(t, repo, "receipt")
	})
	t.Run("retry confirmed explicit logout", func(t *testing.T) {
		checkLegacyLogoutCleanupBeforeRePairing(t, repo, "explicit")
	})
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		mode string
		want instance_model.QRPairingPhase
	}{
		{"before-save", instance_model.QRPairingReserved},
		{"write-started", instance_model.QRPairingWriting},
		{"after-auth-write", instance_model.QRPairingWriting},
		{"after-instance-commit", instance_model.QRPairingCanConfirm},
	}
	for _, scenario := range cases {
		t.Run(scenario.mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			id := uuid.NewString()
			const host = "fixture-host"
			if _, err := repo.Create(instance_model.Instance{Id: id, Name: id, Token: id, ClientName: host}); err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			command := exec.CommandContext(ctx, binary, "-test.run=^TestQRPairingRecoversAcrossProcessDeath$")
			command.Env = append(os.Environ(), "EVOLUTION_PAIRING_TEST_CRASH="+scenario.mode,
				"EVOLUTION_PAIRING_TEST_SCHEMA="+schema, "EVOLUTION_PAIRING_TEST_INSTANCE="+id,
				"EVOLUTION_PAIRING_TEST_TMP="+dir)
			var diagnostics bytes.Buffer
			command.Stderr = &diagnostics
			stdout, err := command.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := command.Start(); err != nil {
				t.Fatal(err)
			}
			var output bytes.Buffer
			reader := bufio.NewScanner(stdout)
			reached := false
			for reader.Scan() {
				if reader.Text() == "pairing test checkpoint reached" {
					reached = true
					break
				}
				fmt.Fprintln(&output, reader.Text())
			}
			killErr := command.Process.Kill()
			_ = command.Wait()
			if !reached || killErr != nil {
				t.Fatalf("the worker did not stop at the requested phase: %v\n%s\n%s", killErr, &output, &diagnostics)
			}

			instance, err := repo.GetInstanceByID(id)
			if err != nil || instance.PendingPairingCheckpoint == nil || instance.PendingPairingCheckpoint.Phase != scenario.want {
				t.Fatalf("unexpected phase after process death: %v", err)
			}
			auth, err := sqlstore.New(ctx, "sqlite", pairingRestartStore(dir, "auth.db"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer auth.Close()
			device, _, err := loadQRPairingDevice(ctx, repo, instance, host, auth)
			if scenario.mode == "write-started" {
				current, loadErr := repo.GetInstanceByID(id)
				if device != nil || !errors.Is(err, ErrQRPairingPending) || loadErr != nil ||
					current.PendingPairingCheckpoint == nil || current.PendingPairingCheckpoint.Phase != instance_model.QRPairingWriting {
					t.Fatalf("an uncertain write was released: %v, %v", err, loadErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if scenario.mode == "before-save" {
				released, err := repo.GetInstanceByID(id)
				if err != nil || device != nil || released.PendingPairingJID != nil || released.PendingPairingCheckpoint != nil {
					t.Fatalf("the abandoned attempt still blocks a retry: %v", err)
				}
				return
			}
			current, err := repo.GetInstanceByID(id)
			if err != nil || device == nil || device.GetJID().String() != *instance.PendingPairingJID ||
				current.PendingPairingCheckpoint == nil || current.PendingPairingCheckpoint.Phase != instance_model.QRPairingCanConfirm ||
				current.Connected {
				t.Fatalf("the restarted worker lost the original credential or reported a connection prematurely: %v", err)
			}
			replacement, err := sqlstore.New(ctx, "sqlite", pairingRestartStore(dir, "replacement.db"), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer replacement.Close()
			if device, _, err := loadQRPairingDevice(ctx, repo, current, host, replacement); device != nil || !errors.Is(err, ErrQRPairingPending) {
				t.Fatalf("an empty replacement store was treated as a confirmed result: %v", err)
			}
		})
	}
}

func checkLegacyLogoutCleanupBeforeRePairing(t *testing.T, repo instance_repository.InstanceRepository, failure string) {
	ctx := t.Context()
	_, _, devices := newQRUnlinkFixtureStore(t)
	jid := types.JID{User: "15551234567", Device: 49, Server: types.DefaultUserServer}
	switch failure {
	case "credential":
		jid.Device = 50
	case "receipt":
		jid.Device = 51
	case "explicit":
		jid.Device = 52
	}
	original := devices.NewDevice()
	original.ID = &jid
	saveHistoryTestDevice(t, original)

	id, nextID := uuid.NewString(), uuid.NewString()
	if _, err := repo.Create(instance_model.Instance{Id: id, Name: id, Token: id, Jid: jid.String(), Connected: true}); err != nil {
		t.Fatal(err)
	}
	owner := "fixture-host"
	if _, err := repo.Create(instance_model.Instance{Id: nextID, Name: nextID, Token: nextID, ClientName: owner}); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{ClientName: owner, LogDirectory: t.TempDir()}
	service := whatsmeowService{config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg), instanceRepository: repo}
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	run := &clientRun{ctx: runCtx, cancel: stop}
	savedJID := jid.String()
	run.pairedJID.Store(&savedJID)
	guard := confirmedLogoutStore{
		DeviceContainer: devices,
		beforeDelete: func(ctx context.Context, device *store.Device) (func(context.Context), error) {
			return service.recordClientLogout(ctx, run, id, device.GetJID().String(), qrauth.Fingerprint(device))
		},
	}
	var cleanupErr error
	if failure == "credential" {
		cleanupErr = errors.New("authentication store unavailable")
		guard.deleteDevice = func(context.Context, *store.Device) error { return cleanupErr }
	}
	original.Container = guard
	if err := original.Delete(ctx); err == nil || original.Deleted {
		t.Fatal("an unclassified SDK deletion erased an assigned credential")
	}
	ctx = context.WithValue(ctx, legacyLogoutCleanupKey{}, &legacyLogoutConfirmation{})
	if cleanupErr != nil {
		if err := original.Delete(ctx); !errors.Is(err, cleanupErr) {
			t.Fatalf("expected the inline cleanup to fail: %v", err)
		}
		job, err := repo.ClaimQRUnlink(ctx, owner, time.Now().Add(time.Second))
		if err != nil || job == nil || job.InstanceID != id || job.UnlinkCompletedAt == nil {
			t.Fatalf("inline cleanup failure lost the pending receipt: %v", err)
		}
		return
	}
	client := whatsmeow.NewClient(original, nil)
	service.clientPointer = runtime_registry.NewMap(map[string]*whatsmeow.Client{id: client})
	if failure != "explicit" && !run.claimConfirmedLegacyLogout() {
		t.Fatal("could not accept the confirmed remote logout")
	}
	if failure == "receipt" || failure == "explicit" {
		failed := errors.New("temporary receipt failure")
		service.instanceRepository = &failFirstLegacyLogoutReceipt{InstanceRepository: repo, failure: failed}
		var err error
		if failure == "explicit" {
			service.starts.Store(id, run)
			err = service.withLegacyQRLogout(ctx, id, client, original.Delete)
		} else {
			err = service.applyConfirmedLegacyLogout(run, id, client)
			go service.retryConfirmedLegacyLogout(run, id, client)
		}
		if !errors.Is(err, failed) {
			t.Fatalf("the initial receipt failure was not retained: %v", err)
		}
		select {
		case <-runCtx.Done():
		case <-time.After(4 * time.Second):
			t.Fatal("the original logout did not retry and retire")
		}
	} else if err := service.applyConfirmedLegacyLogout(run, id, client); err != nil {
		t.Fatal(err)
	}
	if saved, err := devices.GetDevice(ctx, jid); saved != nil || err != nil {
		t.Fatalf("the confirmed remote logout left its credential saved: %v", err)
	}
	if err := repo.ReserveQRPairing(ctx, nextID, owner, "", savedJID, uuid.NewString()); err != nil {
		t.Fatalf("the finished legacy cleanup blocked a new pairing: %v", err)
	}
}

type failFirstLegacyLogoutReceipt struct {
	instance_repository.InstanceRepository
	failure error
}

func (r *failFirstLegacyLogoutReceipt) UpdateLoggedOut(id, jid, reason, host string, credential instance_model.QRUnlinkCredential) (string, error) {
	if r.failure != nil {
		err := r.failure
		r.failure = nil
		return "", err
	}
	return r.InstanceRepository.UpdateLoggedOut(id, jid, reason, host, credential)
}

func pairingRestartStore(dir, filename string) string {
	return "file:" + filepath.Join(dir, filename) + "?_pragma=foreign_keys(1)"
}

func interruptPairingWorker(t *testing.T, repo instance_repository.InstanceRepository, mode string) {
	ctx := context.Background()
	id, dir := os.Getenv("EVOLUTION_PAIRING_TEST_INSTANCE"), os.Getenv("EVOLUTION_PAIRING_TEST_TMP")
	const owner = "fixture-host"
	cfg := &config.Config{ClientName: owner, LogDirectory: dir}
	service := whatsmeowService{config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg), instanceRepository: repo}
	run := &clientRun{ctx: ctx, writes: &instanceWrites{}}
	deviceID := map[string]uint16{"before-save": 42, "after-auth-write": 43, "after-instance-commit": 44, "write-started": 45}[mode]
	jid := types.JID{User: "15551234567", Device: deviceID, Server: types.DefaultUserServer}
	if !service.reserveQRPairing(run, id, owner, "", jid) {
		t.Fatal("could not reserve the test pairing")
	}
	stop := func() {
		fmt.Println("pairing test checkpoint reached")
		time.Sleep(time.Minute)
		t.Fatal("test child was not interrupted")
	}
	if mode == "before-save" {
		stop()
	}
	devices, err := sqlstore.New(ctx, "sqlite", pairingRestartStore(dir, "auth.db"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer devices.Close()
	device := devices.NewDevice()
	put := func(ctx context.Context, device *store.Device) error {
		if mode == "write-started" {
			stop()
		}
		if err := devices.PutDevice(ctx, device); err != nil {
			return err
		}
		if mode == "after-auth-write" {
			stop()
		}
		return nil
	}
	device.Container = confirmedLogoutStore{
		DeviceContainer: device.Container, putDevice: service.guardFirstQRDeviceSave(run, id, owner, devices, put),
	}
	device.ID = &jid
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	if err := device.Save(ctx); err != nil {
		t.Fatal(err)
	}
	stop()
}
