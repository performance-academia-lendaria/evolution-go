package whatsmeow_service

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/types"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

const receiptCommitSignal = "SDK credential and receipt committed"
const receiptTestOwner = "receipt-fixture-host"

func TestQRReceiptRecoversAcrossProcessDeath(t *testing.T) {
	target, err := pgx.ParseConfig(os.Getenv("EVOLUTION_QR_TEST_DATABASE_URL"))
	if os.Getenv("EVOLUTION_QR_TEST_DATABASE_URL") == "" {
		t.Skip("set EVOLUTION_QR_TEST_DATABASE_URL to run with disposable PostgreSQL")
	}
	checkReceiptTestTarget(t, target, err, "evolution_qr_test")
	child := os.Getenv("EVOLUTION_QR_RECEIPT_CHILD")
	schema := os.Getenv("EVOLUTION_QR_RECEIPT_SCHEMA")
	if child == "" {
		schema = "receipt_restart_" + uuid.NewString()[:8]
	}
	target.RuntimeParams["search_path"] = pgx.Identifier{schema}.Sanitize()
	connection := stdlib.OpenDB(*target)
	defer connection.Close()
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: connection}), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	repo := instance_repository.NewInstanceRepository(db)
	if child != "" {
		stopAfterReceiptCommit(t, repo, child)
		return
	}
	if err := db.Exec("CREATE SCHEMA " + target.RuntimeParams["search_path"]).Error; err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP SCHEMA " + target.RuntimeParams["search_path"] + " CASCADE")
	if err := db.AutoMigrate(&instance_model.Instance{}, &instance_model.QRCommand{}); err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&instance_model.QRInstanceState{}, &instance_model.QRAuthStoreBinding{}); err != nil {
		t.Fatal(err)
	}
	for _, driver := range []string{"sqlite", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			checkReceiptAfterRestart(t, db, repo, schema, driver)
		})
	}
}

func checkReceiptTestTarget(t *testing.T, target *pgx.ConnConfig, err error, database string) {
	t.Helper()
	if err != nil || target.Host != "127.0.0.1" || target.Database != database ||
		target.Port == 0 || len(target.Fallbacks) != 0 || target.TLSConfig != nil {
		t.Fatalf("fixture requires the disposable %s database on loopback", database)
	}
}

func openReceiptFixtureStore(t *testing.T, driver, dir string) (*sql.DB, *qrauth.DeviceStore) {
	t.Helper()
	dsn := pairingRestartStore(dir, "receipt-auth.db")
	if driver == "postgres" {
		source := os.Getenv("EVOLUTION_QR_AUTH_TEST_DATABASE_URL")
		if source == "" {
			t.Skip("set EVOLUTION_QR_AUTH_TEST_DATABASE_URL for the disposable credential database")
		}
		target, err := pgx.ParseConfig(source)
		checkReceiptTestTarget(t, target, err, "evolution_qr_auth_test")
		address := url.URL{Scheme: "postgresql", Host: fmt.Sprintf("127.0.0.1:%d", target.Port),
			User: url.UserPassword(target.User, target.Password), Path: "/evolution_qr_auth_test", RawQuery: "sslmode=disable"}
		dsn = address.String()
	}
	raw, err := sql.Open(driver, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = raw.Close() })
	devices, err := qrauth.NewDeviceStore(t.Context(), raw, driver, nil)
	if err != nil {
		t.Fatal(err)
	}
	return raw, devices
}

func checkReceiptAfterRestart(t *testing.T, db *gorm.DB, repo instance_repository.InstanceRepository, schema, driver string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 18*time.Second)
	defer cancel()
	dir, id := t.TempDir(), uuid.NewString()
	raw, devices := openReceiptFixtureStore(t, driver, dir)
	if err := qrauth.Migrate(ctx, raw, driver); err != nil {
		t.Fatal(err)
	}
	identity := qrauth.Identity{StoreID: uuid.New(), Generation: uuid.New()}
	if _, err := raw.ExecContext(ctx, `INSERT INTO qr_auth_store_identity VALUES (1, $1, $2)
		ON CONFLICT (singleton) DO UPDATE SET store_id = excluded.store_id, generation = excluded.generation`,
		identity.StoreID, identity.Generation); err != nil {
		t.Fatal(err)
	}
	verified := time.Now().UTC()
	if err := db.Create(&instance_model.QRAuthStoreBinding{
		StoreID: identity.StoreID, Generation: identity.Generation, Status: "active", VerifiedAt: &verified,
	}).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Create(instance_model.Instance{Id: id, Name: id, Token: id, ClientName: receiptTestOwner}); err != nil {
		t.Fatal(err)
	}
	runReceiptChild(t, ctx, schema, driver, dir, id)

	instance, err := repo.GetInstanceByID(id)
	if err != nil {
		t.Fatal(err)
	}
	if instance.PendingPairingJID == nil || instance.PendingPairingCheckpoint == nil ||
		instance.PendingPairingCheckpoint.Phase != instance_model.QRPairingWriting || instance.Jid != "" {
		t.Fatalf("expected an interrupted instance transaction with a durable checkpoint: %+v", instance.PendingPairingCheckpoint)
	}
	cp := *instance.PendingPairingCheckpoint
	if err := db.Model(&instance_model.QRAuthStoreBinding{}).Where("store_id = ?", identity.StoreID).Update("status", "blocked").Error; err != nil {
		t.Fatal(err)
	}
	if device, err := loadQRPairingDevice(ctx, repo, instance, receiptTestOwner, devices); device != nil || !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("recovery ignored a revoked authorization: %v", err)
	}
	if err := db.Model(&instance_model.QRAuthStoreBinding{}).Where("store_id = ?", identity.StoreID).Update("status", "active").Error; err != nil {
		t.Fatal(err)
	}
	if _, err := raw.ExecContext(ctx, "UPDATE qr_auth_store_identity SET generation = $1", uuid.New()); err != nil {
		t.Fatal(err)
	}
	if device, err := loadQRPairingDevice(ctx, repo, instance, receiptTestOwner, devices); device != nil || !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("recovery used a different store generation: %v", err)
	}
	if _, err := raw.ExecContext(ctx, "UPDATE qr_auth_store_identity SET generation = $1", identity.Generation); err != nil {
		t.Fatal(err)
	}
	recovered, err := loadQRPairingDevice(ctx, repo, instance, receiptTestOwner, devices)
	if err != nil || qrauth.Fingerprint(recovered) != cp.CredentialFingerprint {
		t.Fatalf("recovery did not return the original SDK credential with its receipt: %v", err)
	}
	jid := *instance.PendingPairingJID
	if err := repo.UpdatePairing(ctx, id, jid, cp.AttemptID); err != nil {
		t.Fatal(err)
	}
	promoted, err := repo.GetInstanceByID(id)
	if err != nil || promoted.Jid != jid || !promoted.Connected || promoted.PendingPairingJID != nil ||
		promoted.QRAuthStoreID == nil || *promoted.QRAuthStoreID != identity.StoreID ||
		promoted.QRAuthGeneration == nil || *promoted.QRAuthGeneration != identity.Generation ||
		promoted.QRCredentialFingerprint == nil || *promoted.QRCredentialFingerprint != cp.CredentialFingerprint {
		t.Fatalf("instance promotion lost the credential identity: %v", err)
	}
	service := whatsmeowService{instanceRepository: repo}
	if restored, err := service.restoreReceiptDevice(ctx, devices, promoted); err != nil || qrauth.Fingerprint(restored) != cp.CredentialFingerprint {
		t.Fatalf("startup did not recover the exact promoted device: %v", err)
	}
	if _, _, err := repo.Delete(ctx, promoted); !errors.Is(err, instance_repository.ErrQRCommandConflict) {
		t.Fatalf("legacy DELETE did not preserve the protected credential: %v", err)
	}
	if err := repo.UpdateLoggedOut(id, jid, "fixture"); !errors.Is(err, instance_repository.ErrQRPairingCredentialUncertain) {
		t.Fatalf("legacy logout changed the protected credential: %v", err)
	}
	t.Log("interrupted after the SDK commit, verified generation, reopened the same device, and preserved the promoted proof")
}

func runReceiptChild(t *testing.T, ctx context.Context, schema, driver, dir, id string) {
	t.Helper()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, binary, "-test.run=^TestQRReceiptRecoversAcrossProcessDeath$")
	cmd.Env = append(os.Environ(), "EVOLUTION_QR_RECEIPT_CHILD="+driver, "EVOLUTION_QR_RECEIPT_SCHEMA="+schema,
		"EVOLUTION_QR_RECEIPT_DIR="+dir, "EVOLUTION_QR_RECEIPT_ID="+id)
	pipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var diagnostics bytes.Buffer
	cmd.Stderr = &diagnostics
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(pipe)
	var output strings.Builder
	for scanner.Scan() {
		if scanner.Text() == receiptCommitSignal {
			_ = cmd.Process.Kill()
			if err := cmd.Wait(); err == nil {
				t.Fatal("the process survived the forced interruption")
			}
			return
		}
		fmt.Fprintln(&output, scanner.Text())
	}
	_ = cmd.Wait()
	t.Fatalf("the process did not reach the credential commit: %s %s", output.String(), diagnostics.String())
}

type receiptCrashRepository struct {
	instance_repository.InstanceRepository
}

func (r receiptCrashRepository) ResolveQRPairingReservation(ctx context.Context, id, owner, jid, attempt string,
	check func(context.Context, instance_model.QRPairingCheckpoint) (bool, error),
) error {
	return r.InstanceRepository.ResolveQRPairingReservation(ctx, id, owner, jid, attempt,
		func(txCtx context.Context, checkpoint instance_model.QRPairingCheckpoint) (bool, error) {
			saved, err := check(txCtx, checkpoint)
			if saved && err == nil {
				fmt.Println(receiptCommitSignal)
				<-txCtx.Done()
				return false, txCtx.Err()
			}
			return saved, err
		})
}

func stopAfterReceiptCommit(t *testing.T, repo instance_repository.InstanceRepository, driver string) {
	ctx := t.Context()
	id, dir := os.Getenv("EVOLUTION_QR_RECEIPT_ID"), os.Getenv("EVOLUTION_QR_RECEIPT_DIR")
	_, devices := openReceiptFixtureStore(t, driver, dir)
	cfg := &config.Config{ClientName: receiptTestOwner, LogDirectory: dir, QRPairingReceipts: true}
	service := whatsmeowService{config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg), instanceRepository: receiptCrashRepository{repo}}
	run := &clientRun{ctx: ctx, writes: &instanceWrites{}}
	identity, err := service.authorizeReceiptStore(ctx, devices)
	if err != nil {
		t.Fatal(err)
	}
	// Use the instance UUID to avoid reusing the same synthetic JID across runs.
	jid := types.JID{User: strings.ReplaceAll(id, "-", ""), Device: 42, Server: types.DefaultUserServer}
	if !service.reserveQRPairing(run, id, receiptTestOwner, "", jid) {
		t.Fatal("could not reserve the synthetic QR")
	}
	device := devices.NewDevice()
	device.ID = &jid
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	device.Container = confirmedLogoutStore{
		DeviceContainer: devices, putDevice: service.guardReceiptDeviceSave(run, id, receiptTestOwner, devices, identity),
	}
	t.Fatalf("the process was expected to stop before the SDK received an outcome: %v", device.Save(ctx))
}
