package whatsmeow_service

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"github.com/evolution-foundation/evolution-go/pkg/runtime"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/keys"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

const receiptCommitSignal = "SDK credential and receipt committed"
const receiptReservedSignal = "auth reservation committed before SDK write"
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
		stopAfterReceiptCommit(t, repo, schema, child)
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
	if err := db.Exec(instance_repository.QRHistoryRevocationSchema).Error; err != nil {
		t.Fatal(err)
	}
	for _, driver := range []string{"sqlite", "postgres"} {
		t.Run(driver, func(t *testing.T) {
			checkReceiptAfterRestart(t, db, repo, schema, driver)
		})
		t.Run("legacy/"+driver, func(t *testing.T) {
			checkLegacyWriteAfterRestart(t, repo, schema, driver)
		})
	}
}

func checkLegacyWriteAfterRestart(t *testing.T, repo instance_repository.InstanceRepository, schema, driver string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	dir := t.TempDir()
	raw, devices, _ := openReceiptFixtureStore(t, driver, dir, schema, true)
	if err := qrauth.Migrate(ctx, raw, driver); err != nil {
		t.Fatal(err)
	}
	identity, err := devices.PrepareLegacyPairingIdentity(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, stopAt := range []string{receiptReservedSignal, receiptCommitSignal} {
		id := uuid.NewString()
		if _, err := repo.Create(instance_model.Instance{Id: id, Name: id, Token: id, ClientName: receiptTestOwner}); err != nil {
			t.Fatal(err)
		}
		runReceiptChild(t, ctx, schema, driver, dir, id, stopAt, true)
		instance, err := repo.GetInstanceByID(id)
		if err != nil || instance.PendingPairingJID == nil || !instance.PendingPairingCheckpoint.IsLegacyWrite() {
			t.Fatalf("interrupted legacy writer did not record an auth receipt: %v", err)
		}
		jid, err := types.ParseJID(*instance.PendingPairingJID)
		if err != nil {
			t.Fatal(err)
		}
		attempt, err := pairingAttempt(jid, *instance.PendingPairingCheckpoint)
		if err != nil || attempt.Identity != identity {
			t.Fatalf("legacy write lost the original store generation: %v", err)
		}
		if stopAt == receiptReservedSignal {
			if _, err := raw.ExecContext(ctx, "UPDATE qr_auth_store_identity SET generation = $1", uuid.New()); err != nil {
				t.Fatal(err)
			}
			if device, _, err := loadQRPairingDevice(ctx, repo, instance, receiptTestOwner, devices); device != nil || !errors.Is(err, ErrQRPairingPending) {
				t.Fatalf("the replacement generation could release a pending write: %v", err)
			}
			if _, err := raw.ExecContext(ctx, "UPDATE qr_auth_store_identity SET generation = $1", identity.Generation); err != nil {
				t.Fatal(err)
			}
			if device, _, err := loadQRPairingDevice(ctx, repo, instance, receiptTestOwner, devices); device != nil || err != nil {
				t.Fatalf("the original store did not recover the interrupted write: %v", err)
			}
			stale := restartReceiptDevice(devices, jid, true)
			if qrauth.Fingerprint(stale) != attempt.Fingerprint {
				t.Fatal("the synthetic stale writer did not use the original credential")
			}
			if err := devices.SavePairing(ctx, attempt, stale); !errors.Is(err, qrauth.ErrPairingProof) {
				t.Fatalf("a stale writer could save the abandoned attempt: %v", err)
			}
			if current, err := repo.GetInstanceByID(id); err != nil || current.PendingPairingJID != nil || current.PendingPairingCheckpoint != nil {
				t.Fatalf("the abandoned attempt still blocks a new QR: %v", err)
			}
			continue
		}
		device, proof, err := loadQRPairingDevice(ctx, repo, instance, receiptTestOwner, devices)
		if err != nil || proof != nil || qrauth.Fingerprint(device) != attempt.Fingerprint {
			t.Fatalf("the legacy recovery lost the committed credential: %v", err)
		}
		run := &clientRun{ctx: ctx, pairingDevices: devices}
		run.pendingPairing.Store(&pendingQRPairing{jid: jid.String(), attemptID: attempt.ID.String()})
		client := &MyClient{userID: id, WAClient: &whatsmeow.Client{Store: device}, instanceRepository: repo, run: run}
		if err := client.persistQRPairing(jid.String()); err != nil {
			t.Fatal(err)
		}
		if current, err := repo.GetInstanceByID(id); err != nil || !current.Connected || current.Jid != jid.String() || current.HasQRAuthProof() {
			t.Fatalf("legacy confirmation did not preserve the original runtime mode: %v", err)
		}
	}
}

func checkReceiptTestTarget(t *testing.T, target *pgx.ConnConfig, err error, database string) {
	t.Helper()
	if err != nil || target.Host != "127.0.0.1" || target.Database != database ||
		target.Port == 0 || len(target.Fallbacks) != 0 || target.TLSConfig != nil {
		t.Fatalf("fixture requires the disposable %s database on loopback", database)
	}
}

func openReceiptFixtureStore(t *testing.T, dialect, dir, schema string, initialize bool) (*sql.DB, *qrauth.DeviceStore, *atomic.Bool) {
	t.Helper()
	dsn := pairingRestartStore(dir, "receipt-auth.db")
	var raw *sql.DB
	var loseCommit atomic.Bool
	if dialect == "postgres" {
		source := os.Getenv("EVOLUTION_QR_AUTH_TEST_DATABASE_URL")
		if source == "" {
			t.Skip("set EVOLUTION_QR_AUTH_TEST_DATABASE_URL for the disposable credential database")
		}
		target, err := pgx.ParseConfig(source)
		checkReceiptTestTarget(t, target, err, "evolution_qr_auth_test")
		values := url.Values{"sslmode": {"disable"}, "search_path": {pgx.Identifier{schema}.Sanitize()},
			"default_transaction_isolation": {"repeatable read"}, "fallback_application_name": {"qr-receipt-fixture"},
			"binary_parameters": {"yes"}, "disable_prepared_binary_result": {"yes"}}
		address := url.URL{Scheme: "postgresql", Host: fmt.Sprintf("127.0.0.1:%d", target.Port),
			User: url.UserPassword(target.User, target.Password), Path: "/evolution_qr_auth_test", RawQuery: values.Encode()}
		connector, err := qrauth.ReceiptPostgresConnector(address.String())
		if err != nil {
			t.Fatal(err)
		}
		raw = sql.OpenDB(receiptCommitConnector{Connector: connector, loseCommit: &loseCommit})
		if initialize {
			legacy, err := sql.Open("postgres", address.String())
			if err != nil {
				t.Fatal(err)
			}
			defer legacy.Close()
			for _, connection := range []*sql.DB{legacy, raw} {
				var name string
				if err := connection.QueryRowContext(t.Context(), "SHOW application_name").Scan(&name); err != nil || name != "qr-receipt-fixture" {
					t.Fatalf("the DSN fallback application name was not preserved: %q, %v", name, err)
				}
			}
		}
	} else {
		var err error
		raw, err = sql.Open(dialect, dsn)
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { _ = raw.Close() })
	if dialect == "postgres" && initialize {
		var database string
		if err := raw.QueryRowContext(t.Context(), "SELECT current_database()").Scan(&database); err != nil || database != "evolution_qr_auth_test" {
			t.Fatalf("authentication fixture is outside its disposable database: %v", err)
		}
		identifier := pgx.Identifier{schema}.Sanitize()
		if _, err := raw.ExecContext(t.Context(), "CREATE SCHEMA "+identifier); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if _, err := raw.Exec("DROP SCHEMA " + identifier + " CASCADE"); err != nil {
				t.Error(err)
			}
		})
		// The SDK's catalog query is schema-unfiltered.
		if _, err := raw.ExecContext(t.Context(), "CREATE TABLE whatsmeow_version (version integer, compat integer)"); err != nil {
			t.Fatal(err)
		}
	}
	devices, err := qrauth.NewDeviceStore(t.Context(), raw, dialect, nil)
	if err != nil {
		t.Fatal(err)
	}
	return raw, devices, &loseCommit
}

type receiptCommitConnector struct {
	driver.Connector
	loseCommit *atomic.Bool
}

func (c receiptCommitConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return receiptCommitConn{Conn: conn.(*stdlib.Conn), loseCommit: c.loseCommit}, nil
}

type receiptCommitConn struct {
	*stdlib.Conn
	loseCommit *atomic.Bool
}

func (c receiptCommitConn) BeginTx(ctx context.Context, options driver.TxOptions) (driver.Tx, error) {
	tx, err := c.Conn.BeginTx(ctx, options)
	if err != nil {
		return nil, err
	}
	return receiptCommitTx{Tx: tx, loseCommit: c.loseCommit}, nil
}

type receiptCommitTx struct {
	driver.Tx
	loseCommit *atomic.Bool
}

func (t receiptCommitTx) Commit() error {
	err := t.Tx.Commit()
	if err == nil && t.loseCommit.Swap(false) {
		return errors.New("fixture lost the successful auth commit response")
	}
	return err
}

func checkReceiptAfterRestart(t *testing.T, db *gorm.DB, repo instance_repository.InstanceRepository, schema, driver string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 18*time.Second)
	defer cancel()
	dir, id := t.TempDir(), uuid.NewString()
	raw, devices, loseCommit := openReceiptFixtureStore(t, driver, dir, schema, true)
	if err := qrauth.Migrate(ctx, raw, driver); err != nil {
		t.Fatal(err)
	}
	identity := qrauth.Identity{StoreID: uuid.New(), Generation: uuid.New()}
	if _, err := raw.ExecContext(ctx, `INSERT INTO qr_auth_store_identity VALUES (1, $1, $2)`,
		identity.StoreID, identity.Generation); err != nil {
		t.Fatal(err)
	}
	if driver == "postgres" {
		if _, err := raw.ExecContext(ctx, "ALTER TABLE qr_auth_pairing_attempts RENAME COLUMN status TO retired_status"); err != nil {
			t.Fatal(err)
		}
		if _, err := devices.Identity(ctx); !errors.Is(err, qrauth.ErrPairingProof) {
			t.Fatalf("PostgreSQL authorized an incomplete receipt table: %v", err)
		}
		if _, err := raw.ExecContext(ctx, "ALTER TABLE qr_auth_pairing_attempts RENAME COLUMN retired_status TO status"); err != nil {
			t.Fatal(err)
		}
		if _, err := raw.ExecContext(ctx, "ALTER TABLE qr_auth_pairing_attempts DROP CONSTRAINT qr_auth_pairing_attempts_pkey"); err != nil {
			t.Fatal(err)
		}
		if _, err := devices.Identity(ctx); !errors.Is(err, qrauth.ErrPairingProof) {
			t.Fatalf("PostgreSQL authorized a receipt table without unique attempts: %v", err)
		}
		if _, err := raw.ExecContext(ctx, "ALTER TABLE qr_auth_pairing_attempts ADD PRIMARY KEY (attempt_id)"); err != nil {
			t.Fatal(err)
		}
		if _, err := raw.ExecContext(ctx, "ALTER TABLE whatsmeow_device RENAME COLUMN companion_meta_nonce TO retired_nonce"); err != nil {
			t.Fatal(err)
		}
		if _, err := devices.Identity(ctx); !errors.Is(err, qrauth.ErrPairingProof) {
			t.Fatalf("PostgreSQL authorized an incomplete SDK device table: %v", err)
		}
		if _, err := raw.ExecContext(ctx, "ALTER TABLE whatsmeow_device RENAME COLUMN retired_nonce TO companion_meta_nonce"); err != nil {
			t.Fatal(err)
		}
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
	runReceiptChild(t, ctx, schema, driver, dir, id, receiptCommitSignal, false)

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
	if device, _, err := loadQRPairingDevice(ctx, repo, instance, receiptTestOwner, devices); device != nil || !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("recovery ignored a revoked authorization: %v", err)
	}
	if err := db.Model(&instance_model.QRAuthStoreBinding{}).Where("store_id = ?", identity.StoreID).Update("status", "active").Error; err != nil {
		t.Fatal(err)
	}
	if _, err := raw.ExecContext(ctx, "UPDATE qr_auth_store_identity SET generation = $1", uuid.New()); err != nil {
		t.Fatal(err)
	}
	if device, _, err := loadQRPairingDevice(ctx, repo, instance, receiptTestOwner, devices); device != nil || !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("recovery used a different store generation: %v", err)
	}
	if _, err := raw.ExecContext(ctx, "UPDATE qr_auth_store_identity SET generation = $1", identity.Generation); err != nil {
		t.Fatal(err)
	}
	recovered, proof, err := loadQRPairingDevice(ctx, repo, instance, receiptTestOwner, devices)
	if err != nil || proof == nil || qrauth.Fingerprint(recovered) != cp.CredentialFingerprint {
		t.Fatalf("recovery did not return the original SDK credential with its receipt: %v", err)
	}
	jid := *instance.PendingPairingJID
	run := &clientRun{ctx: ctx, writes: &instanceWrites{}, pairingDevices: devices}
	run.pendingPairing.Store(&pendingQRPairing{jid: jid, attemptID: cp.AttemptID})
	client := &whatsmeow.Client{Store: recovered}
	session := MyClient{userID: id, WAClient: client, instanceRepository: repo, run: run}
	if _, err := raw.ExecContext(ctx, "UPDATE qr_auth_pairing_attempts SET status = 'reserved' WHERE attempt_id = $1", proof.ID); err != nil {
		t.Fatal(err)
	}
	if err := session.persistQRPairing(jid); !errors.Is(err, qrauth.ErrPairingProof) {
		t.Fatalf("the confirmation accepted an auth store without the committed receipt: %v", err)
	}
	if unpromoted, err := repo.GetInstanceByID(id); err != nil || unpromoted.Connected || unpromoted.PendingPairingCheckpoint == nil {
		t.Fatalf("the confirmation changed the pending instance without auth proof: %v", err)
	}
	if driver == "postgres" {
		checkReceiptWaitsForPostgresWriter(t, ctx, raw, devices, *proof)
	} else if _, err := raw.ExecContext(ctx, "UPDATE qr_auth_pairing_attempts SET status = 'committed' WHERE attempt_id = $1", proof.ID); err != nil {
		t.Fatal(err)
	}
	lateLegacyID := uuid.NewString()
	legacy := instance_model.Instance{Id: lateLegacyID, Name: lateLegacyID, Token: lateLegacyID, Jid: jid}
	if _, err := repo.Create(legacy); !errors.Is(err, instance_repository.ErrQRCommandConflict) {
		t.Fatalf("legacy creation assigned a companion with a receipt pending: %v", err)
	}
	// Simulate a row saved by an older producer during a database transition.
	if err := db.Create(&legacy).Error; err != nil {
		t.Fatal(err)
	}
	if loaded, _, err := loadQRPairingDevice(ctx, repo, instance, receiptTestOwner, devices); loaded != nil || !errors.Is(err, instance_repository.ErrQRCommandConflict) {
		t.Fatalf("pairing recovery returned a companion assigned to another instance: %v", err)
	}
	if err := session.persistQRPairing(jid); !errors.Is(err, instance_repository.ErrQRCommandConflict) {
		t.Fatalf("the receipt was promoted despite the legacy companion assignment: %v", err)
	}
	if err := db.Model(&legacy).Update("jid", "").Error; err != nil {
		t.Fatal(err)
	}
	if err := session.persistQRPairing(jid); err != nil {
		t.Fatal(err)
	}
	promoted, err := repo.GetInstanceByID(id)
	if err != nil || promoted.Jid != jid || !promoted.Connected || promoted.PendingPairingJID != nil ||
		promoted.QRAuthStoreID == nil || *promoted.QRAuthStoreID != identity.StoreID ||
		promoted.QRAuthGeneration == nil || *promoted.QRAuthGeneration != identity.Generation ||
		promoted.QRCredentialFingerprint == nil || *promoted.QRCredentialFingerprint != cp.CredentialFingerprint {
		t.Fatalf("instance promotion lost the credential identity: %v", err)
	}
	// A lost response leaves the caller's run waiting on the original attempt.
	retryRun := &clientRun{ctx: ctx, pairingDevices: devices}
	retryRun.pendingPairing.Store(&pendingQRPairing{jid: jid, attemptID: cp.AttemptID})
	retry := MyClient{userID: id, WAClient: client, instanceRepository: repo, run: retryRun}
	binding := db.WithContext(ctx).Model(&instance_model.QRAuthStoreBinding{}).Where("store_id = ?", identity.StoreID)
	if err := binding.Update("status", "blocked").Error; err != nil {
		t.Fatal(err)
	}
	if err := retry.persistQRPairing(jid); !errors.Is(err, instance_repository.ErrQRPairingCredentialUncertain) {
		t.Fatalf("a pairing retry accepted a revoked authorization: %v", err)
	}
	if err := binding.Update("status", "active").Error; err != nil {
		t.Fatal(err)
	}
	if _, err := raw.ExecContext(ctx, "UPDATE qr_auth_store_identity SET generation = $1", uuid.New()); err != nil {
		t.Fatal(err)
	}
	if err := retry.persistQRPairing(jid); !errors.Is(err, qrauth.ErrPairingProof) {
		t.Fatalf("a pairing retry accepted another auth generation: %v", err)
	}
	if _, err := raw.ExecContext(ctx, "UPDATE qr_auth_store_identity SET generation = $1", identity.Generation); err != nil {
		t.Fatal(err)
	}
	if err := retry.persistQRPairing(jid); err != nil {
		t.Fatalf("a pairing retry rejected the original authorized credential: %v", err)
	}
	service := whatsmeowService{instanceRepository: repo, config: &config.Config{ClientName: receiptTestOwner}}
	for _, foreignHost := range []string{"", "foreign-host"} {
		foreign := whatsmeowService{instanceRepository: repo, config: &config.Config{ClientName: foreignHost}}
		if restored, err := foreign.restoreReceiptDevice(ctx, devices, promoted, nil); restored != nil || !errors.Is(err, ErrQRPairingPending) {
			t.Fatalf("foreign or unnamed host %q restored the promoted companion: %v", foreignHost, err)
		}
	}
	if err := db.Model(&legacy).Update("jid", jid).Error; err != nil {
		t.Fatal(err)
	}
	if restored, err := service.restoreReceiptDevice(ctx, devices, promoted, nil); restored != nil || !errors.Is(err, instance_repository.ErrQRCommandConflict) {
		t.Fatalf("promoted recovery returned a companion assigned to another instance: %v", err)
	}
	if err := db.Model(&legacy).Update("jid", "").Error; err != nil {
		t.Fatal(err)
	}
	if driver == "postgres" {
		if err := repo.WithQRAuthStore(ctx, identity.StoreID, identity.Generation, func() error {
			var id uuid.UUID
			err := db.WithContext(ctx).Raw("SELECT store_id FROM qr_auth_store_bindings WHERE store_id = ? FOR UPDATE NOWAIT", identity.StoreID).
				Scan(&id).Error
			var pgError *pgconn.PgError
			if !errors.As(err, &pgError) || pgError.Code != "55P03" {
				return fmt.Errorf("store authorization was not held while reading: %v", err)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if restored, err := service.restoreReceiptDevice(ctx, devices, promoted, nil); err != nil || qrauth.Fingerprint(restored) != cp.CredentialFingerprint {
		t.Fatalf("startup did not recover the exact promoted device: %v", err)
	}
	if _, err := raw.ExecContext(ctx, "ALTER TABLE qr_auth_history_notifications RENAME TO fixture_history_uninstalled"); err != nil {
		t.Fatal(err)
	}
	if _, err := service.authorizeReceiptStore(ctx, devices); err == nil {
		t.Fatal("new pairing accepted an auth schema without the history queue")
	}
	if restored, err := service.restoreReceiptDevice(ctx, devices, promoted, nil); err != nil || qrauth.Fingerprint(restored) != cp.CredentialFingerprint {
		t.Fatalf("an existing credential could not restore before the new history migration: %v", err)
	}
	if _, err := raw.ExecContext(ctx, "ALTER TABLE fixture_history_uninstalled RENAME TO qr_auth_history_notifications"); err != nil {
		t.Fatal(err)
	}
	if driver == "postgres" {
		raw.SetMaxOpenConns(1)
		fallback := pgx.Identifier{"fallback_" + uuid.NewString()[:8]}.Sanitize()
		for _, statement := range []string{
			"CREATE SCHEMA " + fallback,
			"ALTER TABLE qr_auth_history_notifications SET SCHEMA " + fallback,
			"SET search_path TO " + pgx.Identifier{schema}.Sanitize() + ", " + fallback,
		} {
			if _, err := raw.ExecContext(ctx, statement); err != nil {
				t.Fatal(err)
			}
		}
		proof := qrauth.PairingAttempt{Identity: identity, JID: recovered.GetJID(), Fingerprint: cp.CredentialFingerprint}
		queue := devices.HistoryQueue(uuid.MustParse(id), proof)
		if err := queue.Enqueue(ctx, "fixture-history", []byte("synthetic")); !errors.Is(err, qrauth.ErrPairingProof) {
			t.Fatalf("a restored queue wrote to a different credential schema: %v", err)
		}
		var fallbackRows int
		if err := raw.QueryRowContext(ctx, "SELECT count(*) FROM "+fallback+".qr_auth_history_notifications").Scan(&fallbackRows); err != nil || fallbackRows != 0 {
			t.Fatalf("fallback schema acquired history: %d, error=%v", fallbackRows, err)
		}
		if restored, err := service.restoreReceiptDevice(ctx, devices, promoted, nil); err != nil || qrauth.Fingerprint(restored) != cp.CredentialFingerprint {
			t.Fatalf("fallback history schema prevented a saved session from restoring: %v", err)
		}
		if _, err := raw.ExecContext(ctx, "ALTER TABLE "+fallback+".qr_auth_history_notifications SET SCHEMA "+pgx.Identifier{schema}.Sanitize()); err != nil {
			t.Fatal(err)
		}
		if _, err := raw.ExecContext(ctx, "DROP SCHEMA "+fallback); err != nil {
			t.Fatal(err)
		}
	}

	if err := repo.UpdateConnected(id, false, "fixture socket disconnected"); err != nil {
		t.Fatal(err)
	}
	restoredRun := &clientRun{ctx: ctx, pairingDevices: devices, receiptSession: &receiptSession{
		restored: &qrauth.PairingAttempt{Identity: identity, JID: recovered.GetJID(), Fingerprint: cp.CredentialFingerprint},
	}}
	restoredSession := MyClient{userID: id, WAClient: client, instanceRepository: repo, config: service.config, run: restoredRun}
	if err := binding.Update("status", "blocked").Error; err != nil {
		t.Fatal(err)
	}
	if err := restoredSession.persistReceiptSession(jid); !errors.Is(err, instance_repository.ErrQRPairingCredentialUncertain) {
		t.Fatalf("a restored session ignored the revoked auth authorization: %v", err)
	}
	if disconnected, err := repo.GetInstanceByID(id); err != nil || disconnected.Connected {
		t.Fatalf("a rejected restore became visible: %v", err)
	}
	if err := binding.Update("status", "active").Error; err != nil {
		t.Fatal(err)
	}
	if err := restoredSession.persistReceiptSession(jid); err != nil {
		t.Fatalf("the authenticated restore could not record availability: %v", err)
	}
	if connected, err := repo.GetInstanceByID(id); err != nil || !connected.Connected || connected.DisconnectReason != "" {
		t.Fatalf("the restored session stayed disconnected in the database: %v", err)
	}
	recovered.Container = confirmedLogoutStore{
		DeviceContainer: devices, putDevice: service.guardRecoveredDeviceSave(run, devices, *proof),
	}
	checkPairedReceiptSave(t, ctx, db, raw, recovered, identity)
	if _, _, err := repo.Delete(ctx, promoted, promoted.ClientName, nil); !errors.Is(err, instance_repository.ErrQRCommandConflict) {
		t.Fatalf("legacy DELETE did not preserve the protected credential: %v", err)
	}
	if _, err := repo.UpdateLoggedOut(id, jid, "fixture", promoted.ClientName, instance_model.QRUnlinkCredential{}); !errors.Is(err, instance_repository.ErrQRPairingCredentialUncertain) {
		t.Fatalf("legacy logout changed the protected credential: %v", err)
	}
	alias := uuid.NewString()
	if _, err := repo.Create(instance_model.Instance{Id: alias, Name: alias, Token: alias, ClientName: receiptTestOwner}); err != nil {
		t.Fatal(err)
	}
	if err := repo.UpdateJid(alias, jid); !errors.Is(err, instance_repository.ErrQRCommandConflict) {
		t.Fatalf("legacy assignment reused a JID with promoted proof: %v", err)
	}
	staleCreateID := uuid.NewString()
	if _, err := repo.Create(instance_model.Instance{Id: staleCreateID, Name: staleCreateID, Token: staleCreateID, Jid: jid}); !errors.Is(err, instance_repository.ErrQRCommandConflict) {
		t.Fatalf("legacy create reused a JID with promoted proof: %v", err)
	}
	service.clientPointer = runtime_registry.NewMap(map[string]*whatsmeow.Client{id: client})
	if err := service.withLegacyQRLogout(ctx, id, client, func(context.Context) error {
		t.Fatal("stale request reached remote logout for a protected credential")
		return nil
	}); !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("stale logout did not observe the latest protected instance: %v", err)
	}
	t.Log("interrupted after the SDK commit, verified generation, reopened the same device, and preserved the promoted proof")
	if driver == "sqlite" {
		t.Run("interrupted before credential commit", func(t *testing.T) {
			pendingID := uuid.NewString()
			if _, err := repo.Create(instance_model.Instance{Id: pendingID, Name: pendingID, Token: pendingID, ClientName: receiptTestOwner}); err != nil {
				t.Fatal(err)
			}
			runReceiptChild(t, ctx, schema, driver, dir, pendingID, receiptReservedSignal, false)
			pending, err := repo.GetInstanceByID(pendingID)
			if err != nil || pending.PendingPairingJID == nil || pending.PendingPairingCheckpoint == nil ||
				pending.PendingPairingCheckpoint.Phase != instance_model.QRPairingWriting {
				t.Fatalf("expected a durable writing checkpoint: %v", err)
			}
			if recovered, _, err := loadQRPairingDevice(ctx, repo, pending, receiptTestOwner, devices); recovered != nil || !errors.Is(err, ErrQRPairingPending) {
				t.Fatalf("recovery cleared uncertainty without an external store continuity proof: %v", err)
			}
			t.Log("preserved the pending instance because the same reserved receipt can be observed after a restore")
		})
		t.Run("reservation failed before SDK write", func(t *testing.T) {
			checkReceiptFailureReleasesPairing(t, ctx, raw, devices, repo, identity, dir, `BEFORE INSERT ON qr_auth_pairing_attempts
				BEGIN SELECT RAISE(FAIL, 'fixture prohibits the reservation'); END`, false)
		})
		t.Run("credential rollback", func(t *testing.T) {
			checkReceiptFailureReleasesPairing(t, ctx, raw, devices, repo, identity, dir, `BEFORE UPDATE ON qr_auth_pairing_attempts
				WHEN NEW.status = 'committed' BEGIN SELECT RAISE(FAIL, 'fixture prohibits the receipt commit'); END`, true)
		})
		t.Run("Signal identity rollback", func(t *testing.T) {
			checkReceiptFailureReleasesPairing(t, ctx, raw, devices, repo, identity, dir, `BEFORE INSERT ON whatsmeow_identity_keys
				BEGIN SELECT RAISE(FAIL, 'fixture prohibits the initial Signal identity'); END`, true)
		})
	}
	t.Run("SDK saves and interruptions", func(t *testing.T) {
		one := func() (*whatsmeowService, *clientRun, *store.Device, string) {
			id := uuid.NewString()
			if _, err := repo.Create(instance_model.Instance{Id: id, Name: id, Token: id, ClientName: receiptTestOwner}); err != nil {
				t.Fatal(err)
			}
			cfg := &config.Config{ClientName: receiptTestOwner, LogDirectory: dir, QRPairingReceipts: true}
			service := &whatsmeowService{config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg), instanceRepository: repo}
			run := &clientRun{ctx: ctx, writes: &instanceWrites{}}
			jid := types.JID{User: strings.ReplaceAll(id, "-", ""), Device: 44, Server: types.DefaultUserServer}
			if !service.reserveQRPairing(run, id, receiptTestOwner, "", jid) {
				t.Fatal("could not reserve the synthetic pairing")
			}
			device := devices.NewDevice()
			device.ID = &jid
			device.Account = &waAdv.ADVSignedDeviceIdentity{
				Details: []byte{1}, AccountSignature: make([]byte, 64),
				AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
			}
			return service, run, device, id
		}
		t.Run("logout before Connected", func(t *testing.T) {
			service, run, device, id := one()
			service.instanceRepository = &receiptBookkeepingRepository{InstanceRepository: repo, failNext: true}
			run.receiptSession = &receiptSession{}
			run.pairingDevices = devices
			jid := device.GetJID()
			if err := service.guardReceiptDeviceSave(run, id, receiptTestOwner, devices, identity)(ctx, device); err != nil {
				t.Fatalf("could not save the pairing before login: %v", err)
			}
			client := MyClient{userID: id, config: service.config, instanceRepository: repo, service: service, run: run}
			if emitted, err := client.recordRevokedReceiptHistory(&events.LoggedOut{Reason: events.ConnectFailureLoggedOut, OnConnect: true}, acceptTestLogout); err != nil || emitted {
				t.Fatalf("logout before Connected used the live fallback: %t, %v", emitted, err)
			}
			saved, err := repo.GetInstanceByID(id)
			if err != nil || saved.Connected || saved.PendingPairingCheckpoint != nil {
				t.Fatalf("revocation left a pending pairing eligible for restoration: %+v, %v", saved, err)
			}
			if err := service.resumeQRHistoryRevocation(ctx, devices, receiptTestOwner); err != nil {
				t.Fatal(err)
			}
			if device, err := devices.GetDevice(ctx, jid); err != nil || device != nil {
				t.Fatalf("durable revocation cleanup retained the old credential: %v", err)
			}
		})
		service, run, device, id := one()
		device.Container = confirmedLogoutStore{
			DeviceContainer: devices, putDevice: service.guardReceiptDeviceSave(run, id, receiptTestOwner, devices, identity),
		}
		if err := device.Save(ctx); err != nil {
			t.Fatal(err)
		}
		address, key, err := qrauth.PairingSignalIdentity(device)
		if err != nil {
			t.Fatal(err)
		}
		identityWriter, ok := device.Identities.(*savedPairingIdentity)
		if !ok {
			t.Fatal("the SDK still has to repeat the initial Signal write")
		}
		ackCtx, cancelAck := context.WithCancel(ctx)
		cancelAck()
		if err := identityWriter.PutIdentity(ackCtx, address, key); err != nil {
			t.Fatalf("the duplicate Signal write prevented pairing acknowledgement: %v", err)
		}
		if err := identityWriter.PutIdentity(ackCtx, address, key); !errors.Is(err, context.Canceled) {
			t.Fatalf("the guard also bypassed a later identity write: %v", err)
		}
		checkPairedReceiptSave(t, ctx, db, raw, device, identity)

		service, run, device, id = one()
		saveCtx, cancelSave := context.WithCancel(ctx)
		defer cancelSave()
		service.instanceRepository = &beforeReceiptWriteRepository{InstanceRepository: repo, beforeWrite: cancelSave}
		attemptID := uuid.MustParse(run.pendingPairing.Load().attemptID)
		err = service.guardReceiptDeviceSave(run, id, receiptTestOwner, devices, identity)(saveCtx, device)
		if !errors.Is(err, context.Canceled) || !errors.Is(err, qrauth.ErrPairingRolledBack) {
			t.Fatalf("expected cancellation of a write before commit: %v", err)
		}
		checkAbandonedReceipt(t, ctx, raw, repo, id, attemptID)

		service, run, device, id = one()
		service.instanceRepository = &receiptBookkeepingRepository{InstanceRepository: repo, beforeWrite: true, failNext: true}
		attemptID = uuid.MustParse(run.pendingPairing.Load().attemptID)
		if err := service.guardReceiptDeviceSave(run, id, receiptTestOwner, devices, identity)(ctx, device); !errors.Is(err, errReceiptBookkeeping) {
			t.Fatalf("expected an instance DB failure before the save: %v", err)
		}
		checkAbandonedReceipt(t, ctx, raw, repo, id, attemptID)

		service, run, device, id = one()
		service.instanceRepository = &receiptBookkeepingRepository{InstanceRepository: repo, failNext: true}
		if err := service.guardReceiptDeviceSave(run, id, receiptTestOwner, devices, identity)(ctx, device); err != nil {
			t.Fatalf("operational DB failure should not reject a confirmed SDK save: %v", err)
		}
		pending, err := repo.GetInstanceByID(id)
		if err != nil || pending.Connected || pending.PendingPairingCheckpoint == nil ||
			pending.PendingPairingCheckpoint.Phase != instance_model.QRPairingWriting {
			t.Fatalf("expected to keep the pending writing checkpoint: %v", err)
		}
		run.pairingDevices = devices
		session := MyClient{userID: id, WAClient: &whatsmeow.Client{Store: device}, instanceRepository: repo, run: run}
		if err := session.persistQRPairing(device.GetJID().String()); err != nil {
			t.Fatalf("pair success could not promote the independently committed credential: %v", err)
		}

		service, run, device, id = one()
		setGeneration := func(generation uuid.UUID) {
			if _, err := raw.ExecContext(ctx, "UPDATE qr_auth_store_identity SET generation = $1", generation); err != nil {
				t.Fatal(err)
			}
		}
		service.instanceRepository = &beforeReceiptWriteRepository{InstanceRepository: repo, beforeWrite: func() { setGeneration(uuid.New()) }}
		save := service.guardReceiptDeviceSave(run, id, receiptTestOwner, devices, identity)
		if err := save(ctx, device); !errors.Is(err, qrauth.ErrPairingProof) {
			t.Fatalf("the SDK save should report the auth store proof error: %v", err)
		}
		setGeneration(identity.Generation)
		if err := save(ctx, device); err == nil {
			t.Fatal("the retry acknowledged an unconfirmed credential")
		}
		stillPending, err := repo.GetInstanceByID(id)
		if err != nil || stillPending.PendingPairingCheckpoint == nil ||
			stillPending.PendingPairingCheckpoint.Phase != instance_model.QRPairingWriting {
			t.Fatalf("a retry discarded the earlier uncertain write: %v", err)
		}
		t.Log("released confirmed pre-write failures, accepted independently committed SDK saves, and preserved uncertainty across retries")

		if driver == "sqlite" {
			for _, restart := range []bool{false, true} {
				service, run, device, id = one()
				saveCtx, cancelSave := context.WithCancel(ctx)
				rollbackRepo := &blockedReceiptRollbackRepository{InstanceRepository: repo}
				service.instanceRepository = &beforeReceiptWriteRepository{
					InstanceRepository: rollbackRepo, beforeWrite: cancelSave,
				}
				attemptID = uuid.MustParse(run.pendingPairing.Load().attemptID)
				if err := service.guardReceiptDeviceSave(run, id, receiptTestOwner, devices, identity)(saveCtx, device); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("expected the local rollback to exceed its request budget: %v", err)
				}
				pending, err := repo.GetInstanceByID(id)
				if err != nil || pending.PendingPairingCheckpoint == nil || !pending.PendingPairingCheckpoint.RollbackKnown {
					t.Fatalf("the known outcome was not recorded before cleanup timed out: %v", err)
				}
				if _, queued := service.receiptRollbacks.Load(attemptID); !queued {
					t.Fatal("the unfinished rollback was not queued")
				}
				if restart {
					other := &whatsmeowService{config: &config.Config{ClientName: "foreign-host"}, instanceRepository: repo}
					if err := other.restoreReceiptRollbacks(ctx); err != nil {
						t.Fatal(err)
					}
					if _, queued := other.receiptRollbacks.Load(attemptID); queued {
						t.Fatal("a foreign host loaded another host's pending rollback")
					}
					restarted := &whatsmeowService{
						config: service.config, instanceRepository: repo, deviceStore: deviceStoreInitializer{receipt: devices},
					}
					if err := restarted.restoreReceiptRollbacks(ctx); err != nil {
						t.Fatal(err)
					}
					restarted.retryReceiptRollbacks(ctx)
					if _, queued := restarted.receiptRollbacks.Load(attemptID); queued {
						t.Fatal("the durable rollback did not finish at restart without a socket")
					}
				} else {
					service.retryReceiptRollbacks(ctx)
					if _, queued := service.receiptRollbacks.Load(attemptID); queued {
						t.Fatal("the finished rollback was left queued")
					}
				}
				checkAbandonedReceipt(t, ctx, raw, repo, id, attemptID)
			}
			t.Log("finished known rollbacks after their request deadline, in the live worker and from the durable checkpoint")
		}

		if driver == "postgres" {
			service, run, device, id = one()
			service.instanceRepository = &beforeReceiptWriteRepository{
				InstanceRepository: repo, beforeWrite: func() { loseCommit.Store(true) },
			}
			if err := service.guardReceiptDeviceSave(run, id, receiptTestOwner, devices, identity)(ctx, device); err != nil {
				t.Fatalf("the exact committed receipt should recover the lost commit response: %v", err)
			}
			t.Log("recovered the exact SDK credential after the PostgreSQL driver lost the successful COMMIT response")

			service, run, device, id = one()
			for _, statement := range []string{
				`CREATE FUNCTION reject_fixture_commit() RETURNS trigger LANGUAGE plpgsql AS $$
					BEGIN RAISE EXCEPTION 'fixture deliberately rejected the commit'; END; $$`,
				`CREATE CONSTRAINT TRIGGER reject_fixture_commit AFTER UPDATE ON qr_auth_pairing_attempts
					DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.status = 'committed')
					EXECUTE FUNCTION reject_fixture_commit()`,
			} {
				if _, err := raw.ExecContext(ctx, statement); err != nil {
					t.Fatal(err)
				}
			}
			attemptID = uuid.MustParse(run.pendingPairing.Load().attemptID)
			if err := service.guardReceiptDeviceSave(run, id, receiptTestOwner, devices, identity)(ctx, device); !errors.Is(err, qrauth.ErrPairingRolledBack) ||
				errors.Is(err, qrauth.ErrPairingCommitUncertain) {
				t.Fatalf("the deferred PostgreSQL exception was not treated as rollback: %v", err)
			}
			checkAbandonedReceipt(t, ctx, raw, repo, id, attemptID)
		}
	})
}

func checkReceiptWaitsForPostgresWriter(t *testing.T, ctx context.Context, raw *sql.DB, devices *qrauth.DeviceStore, proof qrauth.PairingAttempt) {
	t.Helper()
	writer, err := raw.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Rollback()
	if _, err := writer.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 1852031))", proof.JID.String()); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.ExecContext(ctx, "UPDATE qr_auth_pairing_attempts SET status = 'committed' WHERE attempt_id = $1", proof.ID); err != nil {
		t.Fatal(err)
	}
	outcome := make(chan error, 1)
	recoveryCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	go func() {
		_, err := devices.RecoverPairing(recoveryCtx, proof)
		outcome <- err
	}()
	select {
	case err := <-outcome:
		t.Fatalf("recovery returned before the companion writer finished: %v", err)
	case <-time.After(40 * time.Millisecond):
	}
	if err := writer.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-outcome; err != nil {
		t.Fatalf("recovery did not see the writer's committed receipt: %v", err)
	}
}

func checkAbandonedReceipt(t *testing.T, ctx context.Context, raw *sql.DB, repo instance_repository.InstanceRepository, id string, attemptID uuid.UUID) {
	t.Helper()
	pending, err := repo.GetInstanceByID(id)
	if err != nil || pending.PendingPairingJID != nil || pending.PendingPairingCheckpoint != nil {
		t.Fatalf("the failed write left the QR pending: %v", err)
	}
	var status string
	if err := raw.QueryRowContext(ctx, "SELECT status FROM qr_auth_pairing_attempts WHERE attempt_id = $1", attemptID).Scan(&status); err != nil || status != "abandoned" {
		t.Fatalf("the failed write left auth reservation in %q: %v", status, err)
	}
}

func checkPairedReceiptSave(t *testing.T, ctx context.Context, db *gorm.DB, raw *sql.DB, device *store.Device, identity qrauth.Identity) {
	t.Helper()
	device.PushName = "Synthetic metadata update"
	if err := device.Save(ctx); err != nil {
		t.Fatalf("metadata update on the authorized credential failed: %v", err)
	}
	binding := db.WithContext(ctx).Model(&instance_model.QRAuthStoreBinding{}).Where("store_id = ?", identity.StoreID)
	if err := binding.Update("status", "blocked").Error; err != nil {
		t.Fatal(err)
	}
	if err := device.Save(ctx); !errors.Is(err, instance_repository.ErrQRPairingCredentialUncertain) {
		t.Fatalf("metadata update ignored the revoked authorization: %v", err)
	}
	if err := binding.Update("status", "active").Error; err != nil {
		t.Fatal(err)
	}
	if _, err := raw.ExecContext(ctx, "UPDATE qr_auth_store_identity SET generation = $1", uuid.New()); err != nil {
		t.Fatal(err)
	}
	if err := device.Save(ctx); !errors.Is(err, qrauth.ErrPairingProof) {
		t.Fatalf("metadata update accepted another auth generation: %v", err)
	}
	if _, err := raw.ExecContext(ctx, "UPDATE qr_auth_store_identity SET generation = $1", identity.Generation); err != nil {
		t.Fatal(err)
	}
}

type beforeReceiptWriteRepository struct {
	instance_repository.InstanceRepository
	beforeWrite func()
}

var errReceiptBookkeeping = errors.New("fixture interrupted the instance transaction")

type receiptBookkeepingRepository struct {
	instance_repository.InstanceRepository
	beforeWrite bool
	failNext    bool
}

type blockedReceiptRollbackRepository struct {
	instance_repository.InstanceRepository
	expired bool
}

func (r *blockedReceiptRollbackRepository) ResolveQRPairingReservation(ctx context.Context, id, owner, jid, attempt string,
	check func(context.Context, instance_model.QRPairingCheckpoint) (bool, error),
) error {
	return r.InstanceRepository.ResolveQRPairingReservation(ctx, id, owner, jid, attempt,
		func(txCtx context.Context, checkpoint instance_model.QRPairingCheckpoint) (bool, error) {
			if checkpoint.RollbackKnown && !r.expired {
				r.expired = true
				<-txCtx.Done()
				return false, txCtx.Err()
			}
			return check(txCtx, checkpoint)
		})
}

func (r *receiptBookkeepingRepository) ResolveQRPairingReservation(ctx context.Context, id, owner, jid, attempt string,
	check func(context.Context, instance_model.QRPairingCheckpoint) (bool, error),
) error {
	if !r.failNext {
		return r.InstanceRepository.ResolveQRPairingReservation(ctx, id, owner, jid, attempt, check)
	}
	r.failNext = false
	if r.beforeWrite {
		return errReceiptBookkeeping
	}
	return r.InstanceRepository.ResolveQRPairingReservation(ctx, id, owner, jid, attempt,
		func(txCtx context.Context, checkpoint instance_model.QRPairingCheckpoint) (bool, error) {
			saved, err := check(txCtx, checkpoint)
			if saved && err == nil {
				return false, errReceiptBookkeeping
			}
			return saved, err
		})
}

func (r *beforeReceiptWriteRepository) ResolveQRPairingReservation(ctx context.Context, id, owner, jid, attempt string,
	check func(context.Context, instance_model.QRPairingCheckpoint) (bool, error),
) error {
	return r.InstanceRepository.ResolveQRPairingReservation(ctx, id, owner, jid, attempt,
		func(txCtx context.Context, checkpoint instance_model.QRPairingCheckpoint) (bool, error) {
			if r.beforeWrite != nil {
				r.beforeWrite()
				r.beforeWrite = nil
			}
			return check(txCtx, checkpoint)
		})
}

func checkReceiptFailureReleasesPairing(t *testing.T, ctx context.Context, raw *sql.DB, devices *qrauth.DeviceStore, repo instance_repository.InstanceRepository, identity qrauth.Identity, dir, trigger string, expectAbandoned bool) {
	t.Helper()
	id := uuid.NewString()
	if _, err := repo.Create(instance_model.Instance{Id: id, Name: id, Token: id, ClientName: receiptTestOwner}); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.ExecContext(ctx, "CREATE TRIGGER reject_receipt_operation "+trigger); err != nil {
		t.Fatal(err)
	}
	defer raw.ExecContext(ctx, "DROP TRIGGER reject_receipt_operation")
	cfg := &config.Config{ClientName: receiptTestOwner, LogDirectory: dir, QRPairingReceipts: true}
	service := whatsmeowService{config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg), instanceRepository: repo}
	jid := types.JID{User: strings.ReplaceAll(id, "-", ""), Device: 44, Server: types.DefaultUserServer}
	run := &clientRun{ctx: ctx, writes: &instanceWrites{}}
	if !service.reserveQRPairing(run, id, receiptTestOwner, "", jid) {
		t.Fatal("could not reserve the synthetic pairing")
	}
	attemptID := uuid.MustParse(run.pendingPairing.Load().attemptID)
	device := devices.NewDevice()
	device.ID = &jid
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	err := service.guardReceiptDeviceSave(run, id, receiptTestOwner, devices, identity)(ctx, device)
	if err == nil || errors.Is(err, qrauth.ErrPairingRolledBack) != expectAbandoned {
		t.Fatalf("incorrect failure reported to the SDK: %v", err)
	}
	instance, err := repo.GetInstanceByID(id)
	if err != nil {
		t.Fatal(err)
	}
	if instance.PendingPairingCheckpoint != nil || instance.PendingPairingJID != nil {
		t.Fatalf("confirmed rollback left the instance pending: %v", err)
	}
	attempt := qrauth.PairingAttempt{ID: attemptID, Identity: identity, JID: jid, Fingerprint: qrauth.Fingerprint(device)}
	if err := devices.SavePairing(ctx, attempt, device); !errors.Is(err, qrauth.ErrPairingProof) {
		t.Fatalf("an obsolete writer was not fenced by the abandoned receipt: %v", err)
	}
	if expectAbandoned {
		t.Log("a confirmed rollback released the exact checkpoint and fenced a late writer")
	} else {
		t.Log("a failed auth reservation left no write to reconcile and a late save was refused")
	}
}

type stalledLogoutRepository struct {
	instance_repository.InstanceRepository
}

func TestReceiptAuthorizationRequiresAHostBeforeOpeningTheQR(t *testing.T) {
	for _, host := range []string{"", "  "} {
		service := whatsmeowService{config: &config.Config{ClientName: host}}
		if _, err := service.authorizeReceiptStore(t.Context(), nil); !errors.Is(err, ErrQRPairingPending) {
			t.Fatalf("nameless host proceeded with a receipt-backed QR: %v", err)
		}
	}
}

func (stalledLogoutRepository) GetInstanceByIDContext(ctx context.Context, _ string) (*instance_model.Instance, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestLegacyQRLogoutReleasesLifecycleAfterReadDeadline(t *testing.T) {
	id := uuid.NewString()
	client := &whatsmeow.Client{}
	service := whatsmeowService{
		instanceRepository: stalledLogoutRepository{},
		clientPointer:      runtime_registry.NewMap(map[string]*whatsmeow.Client{id: client}),
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := service.withLegacyQRLogout(ctx, id, client, func(context.Context) error {
		t.Fatal("remote logout ran after the guarded read expired")
		return nil
	}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected the repository deadline: %v", err)
	}
	nextCtx, nextCancel := context.WithTimeout(t.Context(), time.Second)
	defer nextCancel()
	if err := service.WithQRInstanceLifecycle(nextCtx, id, func() error { return nil }); err != nil {
		t.Fatalf("the next lifecycle operation could not proceed: %v", err)
	}
}

func runReceiptChild(t *testing.T, ctx context.Context, schema, driver, dir, id, stopAt string, legacy bool) {
	t.Helper()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, binary, "-test.run=^TestQRReceiptRecoversAcrossProcessDeath$")
	cmd.Env = append(os.Environ(), "EVOLUTION_QR_RECEIPT_CHILD="+driver, "EVOLUTION_QR_RECEIPT_SCHEMA="+schema,
		"EVOLUTION_QR_RECEIPT_DIR="+dir, "EVOLUTION_QR_RECEIPT_ID="+id, "EVOLUTION_QR_RECEIPT_STOP="+stopAt,
		fmt.Sprintf("EVOLUTION_QR_LEGACY_WRITE=%t", legacy))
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
		if scanner.Text() == stopAt {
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
	stopAt string
}

func (r receiptCrashRepository) ResolveQRPairingReservation(ctx context.Context, id, owner, jid, attempt string,
	check func(context.Context, instance_model.QRPairingCheckpoint) (bool, error),
) error {
	return r.InstanceRepository.ResolveQRPairingReservation(ctx, id, owner, jid, attempt,
		func(txCtx context.Context, checkpoint instance_model.QRPairingCheckpoint) (bool, error) {
			if r.stopAt == receiptReservedSignal {
				fmt.Println(receiptReservedSignal)
				<-txCtx.Done()
				return false, txCtx.Err()
			}
			saved, err := check(txCtx, checkpoint)
			if saved && err == nil {
				fmt.Println(receiptCommitSignal)
				<-txCtx.Done()
				return false, txCtx.Err()
			}
			return saved, err
		})
}

func stopAfterReceiptCommit(t *testing.T, repo instance_repository.InstanceRepository, schema, driver string) {
	ctx := t.Context()
	id, dir := os.Getenv("EVOLUTION_QR_RECEIPT_ID"), os.Getenv("EVOLUTION_QR_RECEIPT_DIR")
	_, devices, _ := openReceiptFixtureStore(t, driver, dir, schema, false)
	legacy := os.Getenv("EVOLUTION_QR_LEGACY_WRITE") == "true"
	cfg := &config.Config{ClientName: receiptTestOwner, LogDirectory: dir, QRPairingReceipts: !legacy}
	service := whatsmeowService{config: cfg, loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
		instanceRepository: receiptCrashRepository{InstanceRepository: repo, stopAt: os.Getenv("EVOLUTION_QR_RECEIPT_STOP")}}
	run := &clientRun{ctx: ctx, writes: &instanceWrites{}}
	var identity qrauth.Identity
	var err error
	if legacy {
		identity, err = devices.PrepareLegacyPairingIdentity(ctx)
	} else {
		identity, err = service.authorizeReceiptStore(ctx, devices)
	}
	if err != nil {
		t.Fatal(err)
	}
	// Use the instance UUID to avoid reusing the same synthetic JID across runs.
	jid := types.JID{User: strings.ReplaceAll(id, "-", ""), Device: 42, Server: types.DefaultUserServer}
	if !service.reserveQRPairing(run, id, receiptTestOwner, "", jid) {
		t.Fatal("could not reserve the synthetic QR")
	}
	device := restartReceiptDevice(devices, jid, legacy)
	device.Container = confirmedLogoutStore{
		DeviceContainer: devices, putDevice: service.guardPairingDeviceSave(run, id, receiptTestOwner, devices, identity, legacy),
	}
	t.Fatalf("the process was expected to stop before the SDK received an outcome: %v", device.Save(ctx))
}

func restartReceiptDevice(devices *qrauth.DeviceStore, jid types.JID, legacy bool) *store.Device {
	device := devices.NewDevice()
	device.ID = &jid
	if legacy {
		device.NoiseKey = keys.NewKeyPairFromPrivateKey([32]byte{1, 2, 3})
	}
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	return device
}
