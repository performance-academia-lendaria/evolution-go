package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	whatsmeow_service "github.com/evolution-foundation/evolution-go/pkg/whatsmeow/service"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func TestQRStartupHandlesSIGTERMInTheCorrectPhase(t *testing.T) {
	const fixtureMode = "EVOLUTION_QR_STARTUP_SIGNAL_FIXTURE"
	const ready = "ready for termination"
	if mode := os.Getenv(fixtureMode); mode != "" {
		if mode == "preflight" {
			err := startupQRCheck(func(ctx context.Context) error {
				fmt.Println(ready)
				<-ctx.Done()
				return ctx.Err()
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("QR startup missed termination: %v", err)
			}
			return
		}
		if err := startupQRCheck(func(context.Context) error { return nil }); err != nil {
			t.Fatal(err)
		}
		fmt.Println(ready)
		<-time.After(time.Minute)
		t.Fatal("the dependency startup did not terminate")
	}
	for _, phase := range []string{"preflight", "dependencies"} {
		t.Run(phase, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestQRStartupHandlesSIGTERMInTheCorrectPhase$")
			cmd.Env = append(os.Environ(), fixtureMode+"="+phase)
			cmd.Stderr = os.Stderr
			stdout, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer cmd.Wait()
			scan := bufio.NewScanner(stdout)
			for scan.Scan() && scan.Text() != ready {
			}
			if scan.Text() != ready {
				t.Fatalf("startup did not reach the requested phase: %v", scan.Err())
			}
			if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
				t.Fatal(err)
			}
			err = cmd.Wait()
			if phase == "preflight" {
				if err != nil {
					t.Fatalf("the preflight did not exit after cancellation: %v", err)
				}
				return
			}
			if status, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); !ok || status.Signal() != syscall.SIGTERM {
				t.Fatalf("dependency initialization outlived SIGTERM: %v", err)
			}
		})
	}
}

func newQRCutoverTestDB(t *testing.T) (*gorm.DB, *sql.DB) {
	t.Helper()
	dsn := os.Getenv("EVOLUTION_QR_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set EVOLUTION_QR_TEST_DATABASE_URL for disposable PostgreSQL")
	}
	target, err := pgx.ParseConfig(dsn)
	if err != nil || target.Host != "127.0.0.1" || target.Database != "evolution_qr_test" ||
		target.Port == 0 || len(target.Fallbacks) != 0 || target.TLSConfig != nil {
		t.Fatal("the fixture requires the disposable evolution_qr_test database on loopback")
	}
	schema := "cutover_" + uuid.NewString()[:8]
	target.RuntimeParams["search_path"] = schema
	connection := stdlib.OpenDB(*target)
	t.Cleanup(func() { connection.Close() })
	if _, err := connection.ExecContext(t.Context(), "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := connection.Exec("DROP SCHEMA " + schema + " CASCADE"); err != nil {
			t.Error(err)
		}
	})
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: connection}), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	return db, connection
}

func TestQRStartupRelayLeavesWebSocketPending(t *testing.T) {
	producers := newEventProducers(&config.Config{LogDirectory: t.TempDir()}, nil, true)
	if producers.websocket != nil || producers.serveWebsocket != nil {
		t.Fatal("startup recovery could confirm a WebSocket route before serving it")
	}
	if producers.webhook == nil || producers.rabbitmq == nil || producers.nats == nil {
		t.Fatal("startup recovery lost a routable producer")
	}
}

func TestHTTPBindsBeforeStartingQRWorkers(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if errors.Is(err, os.ErrPermission) {
		t.Skip("loopback unavailable")
	}
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	server := &http.Server{Addr: listener.Addr().String()}
	started := false
	if err := serveHTTP(server, func() { started = true }); err == nil || started {
		t.Error("QR workers started while the HTTP port was unavailable")
	}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	if err := serveHTTP(server, func() {
		conn, err := net.DialTimeout("tcp", server.Addr, time.Second)
		if err != nil {
			t.Errorf("QR workers started before HTTP was listening: %v", err)
		} else {
			_ = conn.Close()
		}
		_ = server.Close()
	}); !errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("unexpected HTTP shutdown: %v", err)
	}
}

func TestQROfflineMigrationPreparesLegacyCutover(t *testing.T) {
	ctx := t.Context()
	db, connection := newQRCutoverTestDB(t)
	id, host, jid := uuid.NewString(), "legacy-fixture", "15551234567:42@s.whatsapp.net"
	if err := db.Exec(`CREATE TABLE instances (id uuid PRIMARY KEY, name text, client_name text, jid text, connected boolean)`).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO instances VALUES (?, 'existing', ?, ?, true)`, id, host, jid).Error; err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := applyQRInstanceSchema(ctx, connection); err != nil {
			t.Fatal(err)
		}
	}
	if installed, err := pairingCheckpointGuardInstalled(db); err != nil || !installed {
		t.Fatalf("offline migration did not install the pairing checkpoint guard: %v", err)
	}
	stores, err := readSavedQRAuthStores(ctx, db, host)
	if err != nil || len(stores) != 0 {
		t.Fatalf("offline migration did not prepare the legacy host for preflight: stores=%v, err=%v", stores, err)
	}
	if err := instance_repository.CheckQRPairingReceiptSchema(ctx, db); err != nil {
		t.Fatalf("offline migration did not install the QR command schema: %v", err)
	}
	var instance instance_model.Instance
	if err := db.First(&instance, "id = ?", id).Error; err != nil || !instance.Connected || instance.Jid != jid ||
		instance.PendingPairingJID != nil || instance.PendingPairingCheckpoint != nil {
		t.Fatalf("offline migration changed the existing connection or created a pairing checkpoint: %v", err)
	}
	t.Run("legacy writes invalidate earlier logout authority", func(t *testing.T) {
		// The older two-column checkpoint guard did not touch the logout trigger.
		if err := db.Exec(`DROP TRIGGER instances_clear_stale_pairing_checkpoint ON instances;
			CREATE TRIGGER instances_clear_stale_pairing_checkpoint
			BEFORE UPDATE OF pending_pairing_jid, jid OR DELETE ON instances
			FOR EACH ROW EXECUTE FUNCTION clear_stale_pairing_checkpoint()`).Error; err != nil {
			t.Fatal(err)
		}
		if installed, err := pairingCheckpointGuardInstalled(db); err != nil || !installed {
			t.Fatalf("cutover rejected the compatible checkpoint trigger: %v", err)
		}
		for _, changed := range []string{"jid = 'new-jid'", "client_name = 'other-host'"} {
			fixture := uuid.New()
			if err := db.Exec("INSERT INTO instances (id, jid, client_name, legacy_logout_receipt_id) VALUES (?, '', ?, ?)",
				fixture, host, uuid.New()).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Exec("UPDATE instances SET "+changed+" WHERE id = ?", fixture).Error; err != nil {
				t.Fatal(err)
			}
			var cleared bool
			if err := db.Raw("SELECT legacy_logout_receipt_id IS NULL FROM instances WHERE id = ?", fixture).
				Scan(&cleared).Error; err != nil || !cleared {
				t.Fatalf("legacy write left earlier logout authority in place: %v", err)
			}
		}
	})
	t.Run("unverified pending unlink", func(t *testing.T) {
		due := time.Now()
		legacy := instance_model.QRCommand{
			InstanceID: uuid.NewString(), OperationID: uuid.NewString(), Action: "delete", ClientName: host,
			Fingerprint: strings.Repeat("a", 64), Outcome: "deleted", UnlinkJID: &jid, UnlinkDueAt: &due,
		}
		if err := db.Create(&legacy).Error; err != nil {
			t.Fatal(err)
		}
		err := applyQRInstanceSchema(t.Context(), connection)
		if err == nil || !strings.Contains(err.Error(), "pending device unlinks without credential proof") {
			t.Fatalf("offline migration accepted a pending unlink that cannot be retried safely: %v", err)
		}
		if err := migrate(db); err != nil {
			t.Fatalf("the shared startup migration rejected another host's unlink: %v", err)
		}
		basePath := t.TempDir()
		cfg := &config.Config{ClientName: host}
		if err := configureQRHost(t.Context(), db, cfg, basePath); err == nil || !strings.Contains(err.Error(), "pending device unlinks without credential proof") {
			t.Fatalf("server startup accepted a pending unlink that cannot be retried safely: %v", err)
		}
		if err := configureQRHost(t.Context(), db, &config.Config{ClientName: "other-host"}, basePath); err != nil {
			t.Fatalf("another host's unlink stopped startup: %v", err)
		}
		if err := db.Model(&legacy).Update("unlink_reconciliation_required", true).Error; err != nil {
			t.Fatal(err)
		}
		if err := configureQRHost(t.Context(), db, cfg, basePath); err != nil {
			t.Fatalf("a receipt waiting for reconciliation stopped startup: %v", err)
		}
	})
	t.Run("resume committed logout while intents are unavailable", func(t *testing.T) {
		proof := instance_model.QRHistoryRevocation{
			InstanceID: uuid.MustParse(id), AuthStoreID: uuid.New(), AuthGeneration: uuid.New(),
			JID: jid, CredentialFingerprint: strings.Repeat("a", 64), ClientName: host, NotifyLogout: true,
		}
		if err := db.Exec(`UPDATE instances SET qr_auth_store_id = ?, qr_auth_generation = ?, qr_credential_fingerprint = ?
			WHERE id = ?`, proof.AuthStoreID, proof.AuthGeneration, proof.CredentialFingerprint, proof.InstanceID).Error; err != nil {
			t.Fatal(err)
		}
		repo := instance_repository.NewInstanceRepository(db)
		if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
			t.Fatal(err)
		}
		if err := db.Exec("ALTER TABLE qr_logout_intents RENAME TO test_unavailable_intents").Error; err != nil {
			t.Fatal(err)
		}
		err := configureQRHost(t.Context(), db, &config.Config{ClientName: host, QRPairingReceipts: true}, t.TempDir())
		if !errors.Is(err, errQRCutoverAuth) || !errors.Is(err, instance_repository.ErrQRLogoutIntentSchema) {
			t.Fatalf("outbox startup ended instead of allowing recovery: %v", err)
		}
		notice, err := repo.ClaimQRLogoutNotification(t.Context(), host, time.Minute)
		if err != nil || notice == nil || notice.InstanceID != proof.InstanceID {
			t.Fatalf("the committed outbox could not drain during intent recovery: %v", err)
		}
	})
}

func TestQRHostCutoverRequiresBothSchemas(t *testing.T) {
	ctx := t.Context()
	db, connection := newQRCutoverTestDB(t)
	if err := migrate(db); err != nil {
		t.Fatal(err)
	}

	basePath := t.TempDir()
	cfg := &config.Config{ClientName: "fixture-host"}
	if err := configureQRHost(ctx, db, cfg, basePath); err != nil || !cfg.QRReceiptSchemasUnavailable {
		t.Fatalf("legacy startup on an older database must keep the receipt flow disabled: %v", err)
	}
	pendingHost := &config.Config{ClientName: "pending-fixture-host"}
	if err := db.Exec(`INSERT INTO instances (id, client_name, pending_pairing_jid, pending_pairing_checkpoint)
		VALUES (?, ?, '15551234567:44@s.whatsapp.net', jsonb_build_object('auth_store_id', ?::text))`,
		uuid.New(), pendingHost.ClientName, uuid.NewString()).Error; err != nil {
		t.Fatal(err)
	}
	if err := configureQRHost(ctx, db, pendingHost, basePath); !errors.Is(err, instance_repository.ErrQRHistoryRevocationSchema) {
		t.Fatalf("a pending receipt allowed startup before the instance migration: %v", err)
	}
	if err := applyQRInstanceSchema(ctx, connection); err != nil {
		t.Fatal(err)
	}
	id := uuid.New()
	storeID, generation := uuid.New(), uuid.New()
	if err := db.Exec(`INSERT INTO instances (id, jid, connected, client_name, qr_auth_store_id, qr_auth_generation, qr_credential_fingerprint)
		VALUES (?, '15551234567:42@s.whatsapp.net', true, ?, ?, ?, ?)`,
		id, cfg.ClientName, storeID, generation, strings.Repeat("a", 64)).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`INSERT INTO qr_auth_store_bindings (store_id, generation, status, verified_at)
		VALUES (?, ?, 'active', statement_timestamp())`, storeID, generation).Error; err != nil {
		t.Fatal(err)
	}
	var original string
	if err := db.Raw("SELECT xmin::text || to_jsonb(i)::text FROM instances i WHERE id = ?", id).Scan(&original).Error; err != nil {
		t.Fatal(err)
	}

	other := &config.Config{ClientName: "different-fixture-host"}
	if err := configureQRHost(ctx, db, other, basePath); err != nil || !other.QRReceiptSchemasUnavailable {
		t.Fatalf("another host's proof made ordinary startup depend on a migration: %v", err)
	}
	if err := configureQRHost(ctx, db, cfg, basePath); !errors.Is(err, errQRCutoverAuth) || !cfg.QRReceiptSchemasUnavailable {
		t.Fatalf("the instance database alone allowed the protected host to start: %v", err)
	}
	if _, err := os.Stat(filepath.Join(basePath, "dbdata")); !os.IsNotExist(err) {
		t.Fatalf("the check created a replacement authentication store: %v", err)
	}

	t.Run("committed logout during auth outage", func(t *testing.T) {
		recoverCommittedQRLogout(t, db, cfg, basePath, storeID, generation)
	})

	if err := os.Mkdir(filepath.Join(basePath, "dbdata"), 0751); err != nil {
		t.Fatal(err)
	}
	authDSN, err := qrauth.SQLiteMigrationDSN(basePath, true)
	if err != nil {
		t.Fatal(err)
	}
	auth, err := sql.Open("sqlite", authDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer auth.Close()
	if err := qrauth.Migrate(ctx, auth, "sqlite"); err != nil {
		t.Fatal(err)
	}
	if _, err := auth.Exec("ALTER TABLE qr_auth_history_revocation_outbox RENAME COLUMN on_connect TO fixture_on_connect"); err != nil {
		t.Fatal(err)
	}
	if err := configureQRHost(ctx, db, cfg, basePath); err == nil || !strings.Contains(err.Error(), "authentication database") ||
		!cfg.QRReceiptSchemasUnavailable {
		t.Fatalf("the older authentication outbox was accepted: %v", err)
	}

	if err := db.Exec("ALTER TABLE qr_history_revocations RENAME COLUMN notification_due_at TO fixture_due_at").Error; err != nil {
		t.Fatal(err)
	}
	for _, stage := range []string{"both older schemas", "only authentication ready"} {
		if stage == "only authentication ready" {
			if _, err := auth.Exec("ALTER TABLE qr_auth_history_revocation_outbox RENAME COLUMN fixture_on_connect TO on_connect"); err != nil {
				t.Fatal(err)
			}
		}
		if err := configureQRHost(ctx, db, cfg, basePath); !errors.Is(err, instance_repository.ErrQRLogoutNotificationSchema) ||
			!cfg.QRReceiptSchemasUnavailable {
			t.Fatalf("%s allowed the protected host to start: %v", stage, err)
		}
	}

	if err := db.Exec("ALTER TABLE qr_history_revocations RENAME COLUMN fixture_due_at TO notification_due_at").Error; err != nil {
		t.Fatal(err)
	}
	if err := configureQRHost(ctx, db, cfg, basePath); err == nil || !cfg.QRReceiptSchemasUnavailable {
		t.Error("cutover approved an empty authentication store for a host with an existing receipt")
	}
	if _, err := qrauth.NewDeviceStore(ctx, auth, "sqlite", nil); err != nil {
		t.Fatal(err)
	}
	wrongGeneration := uuid.New()
	if _, err := auth.Exec("INSERT INTO qr_auth_store_identity (singleton,store_id,generation) VALUES (1,$1,$2)", storeID, wrongGeneration); err != nil {
		t.Fatal(err)
	}
	if err := configureQRHost(ctx, db, cfg, basePath); err == nil || !cfg.QRReceiptSchemasUnavailable {
		t.Error("cutover approved the wrong authentication generation")
	}
	if _, err := auth.Exec("UPDATE qr_auth_store_identity SET generation = $1", generation); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("UPDATE qr_auth_store_bindings SET status = 'blocked' WHERE store_id = ?", storeID).Error; err != nil {
		t.Fatal(err)
	}
	if err := configureQRHost(ctx, db, cfg, basePath); err == nil || !cfg.QRReceiptSchemasUnavailable {
		t.Fatal("cutover approved a store with a blocked binding")
	}
	t.Run("legacy write checks its store without enabling history", func(t *testing.T) {
		const owner = "legacy-write-fixture"
		pendingID := uuid.New()
		if err := db.Exec(`INSERT INTO instances (id, client_name, pending_pairing_jid, pending_pairing_checkpoint)
			VALUES (?, ?, '15551234567:46@s.whatsapp.net', jsonb_build_object('legacy_write', true,
			'auth_store_id', ?::text, 'auth_generation', ?::text))`, pendingID, owner, storeID, generation).Error; err != nil {
			t.Fatal(err)
		}
		stores, err := readSavedQRAuthStores(ctx, db, owner)
		if err != nil || len(stores) != 1 || !stores[0].LegacyWrite {
			t.Fatalf("preflight lost the legacy writer's identity: %v", err)
		}
		if err := checkQRCutover(ctx, db, "", basePath, stores); err != nil {
			t.Fatalf("a legacy write depended on a history binding: %v", err)
		}
		stores[0].Generation = wrongGeneration.String()
		if err := checkQRCutover(ctx, db, "", basePath, stores); !errors.Is(err, errQRCutoverAuth) {
			t.Fatalf("preflight accepted a replacement store generation for a legacy write: %v", err)
		}
	})
	if err := db.Exec("UPDATE qr_auth_store_bindings SET status = 'active' WHERE store_id = ?", storeID).Error; err != nil {
		t.Fatal(err)
	}
	if err := configureQRHost(ctx, db, cfg, basePath); err != nil || cfg.QRReceiptSchemasUnavailable {
		t.Fatalf("the two migrations did not enable the receipt flow: %v", err)
	}
	if _, err := auth.Exec("ALTER TABLE whatsmeow_identity_keys RENAME TO fixture_identity_keys"); err != nil {
		t.Fatal(err)
	}
	if err := configureQRHost(ctx, db, cfg, basePath); err == nil || !cfg.QRReceiptSchemasUnavailable {
		t.Error("cutover approved a SQLite store without its identity keys")
	}
	if _, err := auth.Exec("ALTER TABLE fixture_identity_keys RENAME TO whatsmeow_identity_keys"); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`UPDATE instances SET pending_pairing_checkpoint = jsonb_build_object('auth_store_id', ?::text, 'auth_generation', ?::text)
		WHERE client_name = ?`, storeID.String(), generation.String(), pendingHost.ClientName).Error; err != nil {
		t.Fatal(err)
	}
	if err := configureQRHost(ctx, db, pendingHost, basePath); err != nil || pendingHost.QRReceiptSchemasUnavailable {
		t.Fatalf("cutover rejected a pending receipt in its original store: %v", err)
	}
	for _, layout := range []struct {
		name, hide, restore string
	}{
		{
			name:    "binding table",
			hide:    "ALTER TABLE qr_auth_store_bindings RENAME TO fixture_auth_store_bindings",
			restore: "ALTER TABLE fixture_auth_store_bindings RENAME TO qr_auth_store_bindings",
		},
		{
			name:    "instance proof column",
			hide:    "ALTER TABLE instances RENAME COLUMN qr_credential_fingerprint TO fixture_fingerprint",
			restore: "ALTER TABLE instances RENAME COLUMN fixture_fingerprint TO qr_credential_fingerprint",
		},
		{
			name:    "pairing checkpoint guard",
			hide:    "ALTER TABLE instances DISABLE TRIGGER instances_clear_stale_pairing_checkpoint",
			restore: "ALTER TABLE instances ENABLE TRIGGER instances_clear_stale_pairing_checkpoint",
		},
		{
			name:    "legacy logout receipt guard",
			hide:    "DROP TRIGGER instances_clear_stale_legacy_logout_receipt ON instances",
			restore: legacyLogoutReceiptGuardDDL,
		},
		{
			name: "pairing checkpoint guard omits jid",
			hide: `DROP TRIGGER instances_clear_stale_pairing_checkpoint ON instances;
				CREATE TRIGGER instances_clear_stale_pairing_checkpoint
				BEFORE UPDATE OF pending_pairing_jid OR DELETE ON instances
				FOR EACH ROW EXECUTE FUNCTION clear_stale_pairing_checkpoint()`,
			restore: pairingCheckpointGuardDDL,
		},
		{
			name:    "unlink receipts",
			hide:    "ALTER TABLE qr_instance_commands RENAME TO fixture_instance_commands",
			restore: "ALTER TABLE fixture_instance_commands RENAME TO qr_instance_commands",
		},
		{
			name:    "logout intent storage",
			hide:    "ALTER TABLE qr_logout_intents RENAME TO fixture_logout_intents",
			restore: "ALTER TABLE fixture_logout_intents RENAME TO qr_logout_intents",
		},
		{
			name:    "logout column type",
			hide:    "DROP INDEX idx_qr_logout_notifications_ready; ALTER TABLE qr_history_revocations ALTER COLUMN notification_due_at TYPE text USING notification_due_at::text",
			restore: "ALTER TABLE qr_history_revocations ALTER COLUMN notification_due_at TYPE timestamptz USING notification_due_at::timestamptz; " + instance_repository.QRHistoryRevocationSchema,
		},
		{
			name:    "base cleanup column",
			hide:    "ALTER TABLE qr_history_revocations RENAME COLUMN retry_at TO fixture_retry_at",
			restore: "ALTER TABLE qr_history_revocations RENAME COLUMN fixture_retry_at TO retry_at",
		},
		{
			name:    "base cleanup key",
			hide:    "ALTER TABLE qr_history_revocations DROP CONSTRAINT qr_history_revocations_pkey",
			restore: "ALTER TABLE qr_history_revocations ADD PRIMARY KEY (instance_id, auth_store_id, auth_generation, jid, credential_fingerprint)",
		},
		{
			name:    "base cleanup default",
			hide:    "ALTER TABLE qr_history_revocations ALTER COLUMN confirmed_at DROP DEFAULT",
			restore: "ALTER TABLE qr_history_revocations ALTER COLUMN confirmed_at SET DEFAULT statement_timestamp()",
		},
	} {
		t.Run(layout.name, func(t *testing.T) {
			if err := db.Exec(layout.hide).Error; err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := db.Exec(layout.restore).Error; err != nil {
					t.Error(err)
				}
			}()
			if err := configureQRHost(ctx, db, cfg, basePath); err == nil || !cfg.QRReceiptSchemasUnavailable {
				t.Fatalf("cutover approved an incomplete receipt schema: %v", err)
			}
		})
	}
	t.Run("auth receipt key", func(t *testing.T) {
		if _, err := auth.Exec(`ALTER TABLE qr_auth_pairing_attempts RENAME TO fixture_pairing_attempts;
			CREATE TABLE qr_auth_pairing_attempts AS SELECT * FROM fixture_pairing_attempts WHERE false;`); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if _, err := auth.Exec(`DROP TABLE qr_auth_pairing_attempts;
				ALTER TABLE fixture_pairing_attempts RENAME TO qr_auth_pairing_attempts;`); err != nil {
				t.Error(err)
			}
		}()
		if err := configureQRHost(ctx, db, cfg, basePath); err == nil || !cfg.QRReceiptSchemasUnavailable {
			t.Fatalf("cutover approved a receipt table without a primary key: %v", err)
		}
	})
	var after string
	if err := db.Raw("SELECT xmin::text || to_jsonb(i)::text FROM instances i WHERE id = ?", id).Scan(&after).Error; err != nil || after != original {
		t.Fatalf("the preflight changed the existing connection: %v", err)
	}
}

func recoverCommittedQRLogout(t *testing.T, db *gorm.DB, cfg *config.Config, basePath string, storeID, generation uuid.UUID) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	callbacks := make(chan string, 1)
	callback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var event struct {
			Event      string
			InstanceID string
			Data       struct{ OnConnect *bool }
		}
		if err := json.NewDecoder(r.Body).Decode(&event); err != nil || event.Event != "LoggedOut" || event.Data.OnConnect == nil || !*event.Data.OnConnect {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		callbacks <- event.InstanceID
		w.WriteHeader(http.StatusNoContent)
	}))
	defer callback.Close()

	id := uuid.New()
	jid := "15557654321:42@s.whatsapp.net"
	fingerprint := strings.Repeat("c", 64)
	if err := db.Exec(`INSERT INTO instances
		(id, name, token, jid, connected, client_name, qr_auth_store_id, qr_auth_generation, qr_credential_fingerprint, webhook, events)
		VALUES (?, 'fixture', 'fixture', ?, true, ?, ?, ?, ?, ?, 'CONNECTION')`,
		id, jid, cfg.ClientName, storeID, generation, fingerprint, callback.URL).Error; err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DELETE FROM instances WHERE id = ?", id)

	instances := instance_repository.NewInstanceRepository(db)
	onConnect := true
	proof := instance_model.QRHistoryRevocation{
		InstanceID: id, AuthStoreID: storeID, AuthGeneration: generation, JID: jid, CredentialFingerprint: fingerprint,
		ClientName: cfg.ClientName, NotifyLogout: true, OnConnect: &onConnect,
	}
	if err := db.Exec(`CREATE FUNCTION reject_recovery_schedule() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'fixture rejected scheduling'; END $$;
		CREATE TRIGGER reject_recovery_schedule BEFORE UPDATE OF notification_due_at ON qr_history_revocations
		FOR EACH ROW WHEN (NEW.notification_due_at IS NOT NULL) EXECUTE FUNCTION reject_recovery_schedule();
		CREATE TRIGGER reject_recovery_initial_schedule BEFORE INSERT ON qr_history_revocations
		FOR EACH ROW WHEN (NEW.notification_due_at IS NOT NULL) EXECUTE FUNCTION reject_recovery_schedule()`).Error; err != nil {
		t.Fatal(err)
	}
	if current, err := instances.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); err != nil || !current {
		t.Fatalf("fixture could not commit a notice before restart: %v", err)
	}
	var pendingIntent bool
	if err := db.Raw(`SELECT notification_due_at IS NULL AND EXISTS (
		SELECT FROM qr_logout_intents WHERE instance_id = ? AND on_connect IS TRUE)
		FROM qr_history_revocations WHERE instance_id = ?`, id, id).Scan(&pendingIntent).Error; err != nil || !pendingIntent {
		t.Fatalf("fixture did not leave an intent for recovery without scheduling the delivery: %v", err)
	}
	if err := db.Exec(`DROP TRIGGER reject_recovery_schedule ON qr_history_revocations;
		DROP TRIGGER reject_recovery_initial_schedule ON qr_history_revocations; DROP FUNCTION reject_recovery_schedule()`).Error; err != nil {
		t.Fatal(err)
	}

	cfg.LogDirectory = t.TempDir()
	cfg.NatsUrl = "nats://127.0.0.1:0"
	producers := newEventProducers(cfg, nil, true)
	done := make(chan error, 1)
	go func() {
		validate := func(check context.Context) error { return configureQRHost(check, db, cfg, basePath) }
		done <- waitForQRAuth(ctx, nil, validate, func(recovery context.Context, stopClaims <-chan struct{}) {
			whatsmeow_service.RecoverQRLogoutNotifications(recovery, stopClaims, cfg, instances,
				producers.rabbitmq, producers.webhook, producers.websocket, producers.nats, producers.logger)
		})
	}()
	defer func() {
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("the worker did not stay in recovery until canceled: %v", err)
		}
	}()

	select {
	case delivered := <-callbacks:
		if delivered != id.String() {
			t.Fatalf("the worker notified a different assignment: %s", delivered)
		}
	case <-ctx.Done():
		t.Fatal("a committed logout was stranded while authentication was unavailable")
	}
	for {
		var completed bool
		if err := db.WithContext(ctx).Raw(`SELECT notification_completed_at IS NOT NULL AND NOT EXISTS (
			SELECT FROM qr_logout_intents WHERE instance_id = ?)
			FROM qr_history_revocations WHERE instance_id = ?`, id, id).Scan(&completed).Error; err != nil {
			t.Fatal(err)
		}
		if completed {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("the worker did not commit the successful delivery")
		case <-time.After(10 * time.Millisecond):
		}
	}
	if _, err := os.Stat(filepath.Join(basePath, "dbdata")); !os.IsNotExist(err) {
		t.Fatalf("independent recovery created a replacement authentication store: %v", err)
	}
}

func TestQRHostCutoverChecksAgainAfterDraining(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		checks := 0
		resumed := make(chan struct{}, 2)
		err := waitForQRAuth(t.Context(), nil, func(context.Context) error {
			checks++
			if checks == 2 {
				return errQRCutoverAuth
			}
			return nil
		}, func(_ context.Context, stopClaims <-chan struct{}) {
			resumed <- struct{}{}
			<-stopClaims
		})
		if err != nil || checks != 4 || len(resumed) != 2 {
			t.Fatalf("recovery did not restart after auth became unavailable while draining: checks=%d, recoveries=%d, err=%v", checks, len(resumed), err)
		}
	})
}

func TestQRHostCutoverHonorsShutdownDuringDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, shutdown := context.WithCancel(t.Context())
		defer shutdown()
		err := waitForQRAuth(ctx, nil, func(context.Context) error { return nil },
			func(_ context.Context, stopClaims <-chan struct{}) {
				<-stopClaims
				shutdown()
			})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("shutdown during drain allowed normal startup: %v", err)
		}
	})
}
