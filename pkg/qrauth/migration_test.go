package qrauth

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	_ "modernc.org/sqlite"
)

func TestSQLiteDeviceConnectionWithWindowsDrive(t *testing.T) {
	driver, dsn := DeviceStoreConnection("", `C:\Evolution`)
	filename, _, _ := strings.Cut(dsn, "?")
	if driver != "sqlite" || filename != `file:C:\Evolution/dbdata/main.db` {
		t.Fatalf("unexpected SQLite drive path: %s", dsn)
	}
}

func TestAuthMigrationSQLite(t *testing.T) {
	t.Run("before SDK initialization", func(t *testing.T) {
		db := openTestSQLite(t)
		if err := Migrate(t.Context(), db, "sqlite"); err != nil {
			t.Fatal(err)
		}
		assertEmptyAuthSchema(t, db)
		if err := sqlstore.NewWithDB(db, "sqlite", nil).Upgrade(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("existing companion credential", func(t *testing.T) {
		testAuthUpgrade(t, openTestSQLite(t), "sqlite")
	})
	t.Run("existing UTF-16 store", func(t *testing.T) {
		db := openTestSQLite(t)
		if _, err := db.ExecContext(t.Context(), "PRAGMA encoding = 'UTF-16'"); err != nil {
			t.Fatal(err)
		}
		testAuthUpgrade(t, db, "sqlite")
	})
}

func TestSQLiteMigrationUsesLegacyDeviceStore(t *testing.T) {
	cases := map[string]string{"fragment": "Release#1", "percent encoding": "Release%2B1"}
	for name, directory := range cases {
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			basePath := filepath.Join(root, directory)
			for _, dir := range []string{basePath, filepath.Join(root, "Release+1")} {
				if err := os.MkdirAll(filepath.Join(dir, "dbdata"), 0751); err != nil {
					t.Fatal(err)
				}
			}
			legacyDSN := fmt.Sprintf("file:%s/dbdata/main.db?_pragma=foreign_keys(1)&_busy_timeout=5000&cache=shared&mode=rwc&_journal_mode=WAL", basePath)
			legacy, err := sqlstore.New(t.Context(), "sqlite", legacyDSN, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = legacy.Close() })
			device := saveTestDevice(t, legacy)
			if err := legacy.Close(); err != nil {
				t.Fatal(err)
			}

			dsn, err := SQLiteMigrationDSN(basePath, false)
			if err != nil {
				t.Fatal(err)
			}
			const driver = "sqlite"
			db, err := sql.Open(driver, dsn)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if err := Migrate(t.Context(), db, driver); err != nil {
				t.Fatal(err)
			}
			assertEmptyAuthSchema(t, db)
			upgraded := sqlstore.NewWithDB(db, driver, nil)
			if err := upgraded.Upgrade(t.Context()); err != nil {
				t.Fatal(err)
			}
			assertSavedDevice(t, upgraded, device)
		})
	}
}

func TestSQLiteMigrationRefusesImplicitStoreCreation(t *testing.T) {
	root := t.TempDir()
	basePath := filepath.Join(root, "Release#1")
	if err := os.MkdirAll(filepath.Join(basePath, "dbdata"), 0751); err != nil {
		t.Fatal(err)
	}
	dsn, err := SQLiteMigrationDSN(basePath, false)
	if err != nil {
		t.Fatal(err)
	}
	const driver = "sqlite"
	db, err := sql.Open(driver, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := Migrate(t.Context(), db, driver); err == nil {
		t.Fatal("migration succeeded without an existing SQLite store")
	}
	if _, err := os.Stat(filepath.Join(root, "Release")); !os.IsNotExist(err) {
		t.Fatalf("migration created or accessed an unexpected SQLite store: %v", err)
	}
}

func TestSQLiteMigrationRejectsAmbiguousPaths(t *testing.T) {
	if _, err := SQLiteMigrationDSN("Release?a=1#build&", false); err == nil {
		t.Fatal("migration accepted an executable path that can hide SQLite's opening mode")
	}
	for _, basePath := range []string{"Release#1", "Release%2B1"} {
		if _, err := SQLiteMigrationDSN(basePath, true); err == nil {
			t.Errorf("fresh initialization accepted a path that resolves elsewhere: %q", basePath)
		}
	}
}

func TestAuthMigrationPostgres(t *testing.T) {
	dsn := os.Getenv("EVOLUTION_QR_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set EVOLUTION_QR_TEST_DATABASE_URL to run with disposable PostgreSQL")
	}
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil || cfg.Host != "127.0.0.1" || cfg.Database != "evolution_qr_test" ||
		cfg.Port == 0 || len(cfg.Fallbacks) != 0 || cfg.TLSConfig != nil {
		t.Fatal("the fixture requires the disposable evolution_qr_test database on loopback")
	}
	admin := stdlib.OpenDB(*cfg)
	t.Cleanup(func() { _ = admin.Close() })
	openSchema := func(t *testing.T) *sql.DB {
		t.Helper()
		schema := "qr_auth_" + strings.ReplaceAll(uuid.NewString(), "-", "")
		identifier := pgx.Identifier{schema}.Sanitize()
		if _, err := admin.ExecContext(t.Context(), "CREATE SCHEMA "+identifier); err != nil {
			t.Fatal(err)
		}
		testConfig := cfg.Copy()
		testConfig.RuntimeParams["search_path"] = schema
		db := stdlib.OpenDB(*testConfig)
		t.Cleanup(func() {
			_ = db.Close()
			if _, err := admin.Exec("DROP SCHEMA " + identifier + " CASCADE"); err != nil {
				t.Error(err)
			}
		})
		return db
	}
	// The SDK's catalog query can see a version table in another schema.
	otherSchema := openSchema(t)
	if _, err := otherSchema.ExecContext(t.Context(), "CREATE TABLE whatsmeow_version (version integer, compat integer)"); err != nil {
		t.Fatal(err)
	}
	t.Run("rejects credentials from a fallback schema", func(t *testing.T) {
		credentials := openSchema(t)
		if _, err := credentials.ExecContext(t.Context(), "CREATE TABLE whatsmeow_device (jid text)"); err != nil {
			t.Fatal(err)
		}
		target := openSchema(t)
		target.SetMaxOpenConns(1)
		if _, err := target.ExecContext(t.Context(), "SET search_path = "+targetSchemaForTest(t, target)+", "+
			targetSchemaForTest(t, credentials)); err != nil {
			t.Fatal(err)
		}
		if err := Migrate(t.Context(), target, "postgres"); err == nil {
			t.Fatal("installed proof tables in a different schema from the credentials")
		}
	})
	t.Run("before SDK initialization", func(t *testing.T) {
		db := openSchema(t)
		if err := Migrate(t.Context(), db, "postgres"); err != nil {
			t.Fatal(err)
		}
		assertEmptyAuthSchema(t, db)
		upgradeTestAuthStore(t, db, "postgres")
	})
	t.Run("existing companion credential", func(t *testing.T) {
		testAuthUpgrade(t, openSchema(t), "postgres")
	})
	t.Run("legacy unlink after migration before store registration", func(t *testing.T) {
		db := openSchema(t)
		saveTestDevice(t, upgradeTestAuthStore(t, db, "postgres"))
		if err := Migrate(t.Context(), db, "postgres"); err != nil {
			t.Fatal(err)
		}
		store, err := wrapDeviceStore(db, "postgres", nil)
		if err != nil {
			t.Fatal(err)
		}
		if identity, err := store.UnlinkStoreIdentity(t.Context()); identity != "" || err != nil {
			t.Fatalf("legacy unlink could not use its host-local proof: %v", err)
		}
		generation := uuid.New()
		if _, err := db.ExecContext(t.Context(), "INSERT INTO qr_auth_store_identity VALUES (1, $1, $2)", uuid.Nil, generation); err != nil {
			t.Fatal(err)
		}
		if _, err := store.UnlinkStoreIdentity(t.Context()); !errors.Is(err, ErrPairingProof) {
			t.Fatalf("a malformed identity was accepted as legacy: %v", err)
		}
		storeID := uuid.New()
		if _, err := db.ExecContext(t.Context(), "UPDATE qr_auth_store_identity SET store_id = $1", storeID); err != nil {
			t.Fatal(err)
		}
		if identity, err := store.UnlinkStoreIdentity(t.Context()); identity != storeID.String()+":"+generation.String() || err != nil {
			t.Fatalf("a verified store identity was lost: %v", err)
		}
	})
	t.Run("timeout removes server waiter", func(t *testing.T) {
		target := url.URL{
			Scheme:   "postgresql",
			User:     url.UserPassword(cfg.User, cfg.Password),
			Host:     fmt.Sprintf("127.0.0.1:%d", cfg.Port),
			Path:     "/" + cfg.Database,
			RawQuery: "sslmode=disable",
		}
		testPostgresMigrationLockTimeout(t, admin, target.String())
	})
	t.Run("legacy writer requires insert permission", func(t *testing.T) {
		ctx := t.Context()
		db := openSchema(t)
		db.SetMaxOpenConns(1)
		upgradeTestAuthStore(t, db, "postgres")
		if err := Migrate(ctx, db, "postgres"); err != nil {
			t.Fatal(err)
		}
		store, err := wrapDeviceStore(db, "postgres", nil)
		if err != nil {
			t.Fatal(err)
		}
		identity, err := store.PrepareLegacyPairingIdentity(ctx)
		if err != nil {
			t.Fatal(err)
		}
		role := pgx.Identifier{"qr_legacy_writer_" + uuid.NewString()[:8]}.Sanitize()
		if _, err := admin.ExecContext(ctx, "CREATE ROLE "+role); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			_, _ = db.Exec("RESET ROLE")
			if _, err := admin.Exec("DROP OWNED BY " + role + "; DROP ROLE " + role); err != nil {
				t.Error(err)
			}
		})
		schema := targetSchemaForTest(t, db)
		for _, statement := range []string{"GRANT USAGE ON SCHEMA " + schema + " TO " + role,
			"GRANT SELECT, UPDATE ON ALL TABLES IN SCHEMA " + schema + " TO " + role,
			"SET ROLE " + role} {
			if _, err := db.ExecContext(ctx, statement); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := store.PrepareLegacyPairingIdentity(ctx); !errors.Is(err, ErrPairingProof) {
			t.Fatalf("a read-only receipt writer could be selected: %v", err)
		}
		if _, err := db.ExecContext(ctx, "RESET ROLE; GRANT INSERT (attempt_id,generation,jid,credential_fingerprint,status) ON qr_auth_pairing_attempts TO "+role+"; SET ROLE "+role); err != nil {
			t.Fatal(err)
		}
		if recovered, err := store.PrepareLegacyPairingIdentity(ctx); err != nil || recovered != identity {
			t.Fatalf("the authorized legacy writer did not recover its original identity: %v", err)
		}
	})
}

func targetSchemaForTest(t *testing.T, db *sql.DB) string {
	t.Helper()
	var schema string
	if err := db.QueryRowContext(t.Context(), "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	return pgx.Identifier{schema}.Sanitize()
}

func testPostgresMigrationLockTimeout(t *testing.T, admin *sql.DB, dsn string) {
	t.Helper()
	hold, err := admin.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Rollback()
	if _, err := hold.ExecContext(t.Context(), "SELECT pg_advisory_xact_lock(hashtextextended('qr_auth:migration', 0))"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	db, err := OpenPostgresMigration(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	var pid int
	var database string
	if err := db.QueryRowContext(ctx, "SELECT pg_backend_pid(), current_database()").Scan(&pid, &database); err != nil {
		t.Fatal(err)
	}
	if database != "evolution_qr_test" {
		t.Fatal("migration connection is outside the disposable test database")
	}
	waiting := func() bool {
		var found bool
		err := admin.QueryRowContext(t.Context(), `SELECT EXISTS (SELECT 1 FROM pg_locks
			WHERE pid = $1 AND locktype = 'advisory' AND NOT granted)`, pid).Scan(&found)
		if err != nil {
			t.Fatal(err)
		}
		return found
	}
	finished := make(chan error, 1)
	go func() { finished <- Migrate(ctx, db, "postgres") }()
	for !waiting() {
		if ctx.Err() != nil {
			t.Fatal("migration did not reach the held advisory lock")
		}
		time.Sleep(15 * time.Millisecond)
	}
	select {
	case err := <-finished:
		if err == nil {
			t.Fatal("migration passed a held advisory lock")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("migration exceeded the connection deadline")
	}
	releasedBy := time.Now().Add(time.Second)
	for waiting() {
		if time.Now().After(releasedBy) {
			t.Fatal("PostgreSQL kept the cancelled migration waiting for its lock")
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func openTestSQLite(t *testing.T) *sql.DB {
	t.Helper()
	basePath := filepath.Join(t.TempDir(), "with spaces")
	if err := os.MkdirAll(filepath.Join(basePath, "dbdata"), 0751); err != nil {
		t.Fatal(err)
	}
	driver, dsn := DeviceStoreConnection("", basePath)
	db, err := sql.Open(driver, dsn+"&_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func assertEmptyAuthSchema(t *testing.T, db *sql.DB) {
	t.Helper()
	var identities, attempts, revocations int
	if err := db.QueryRowContext(t.Context(), `SELECT
		(SELECT COUNT(*) FROM qr_auth_store_identity),
		(SELECT COUNT(*) FROM qr_auth_pairing_attempts),
		(SELECT COUNT(*) FROM qr_auth_history_revocation_outbox WHERE on_connect IS NULL)`).Scan(&identities, &attempts, &revocations); err != nil {
		t.Fatal(err)
	}
	if identities != 0 || attempts != 0 || revocations != 0 {
		t.Fatal("migration seeded identity, a pairing receipt, or a revocation")
	}
}

func testAuthUpgrade(t *testing.T, db *sql.DB, driver string) {
	t.Helper()
	container := upgradeTestAuthStore(t, db, driver)
	device := saveTestDevice(t, container)
	historySchema := sqliteHistorySchema
	if driver == "postgres" {
		historySchema = postgresHistorySchema
	}
	if _, err := db.ExecContext(t.Context(), historySchema); err != nil {
		t.Fatal(err)
	}
	payload := []byte("queued before the migration")
	if _, err := db.ExecContext(t.Context(), insertHistory+" VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
		uuid.New(), uuid.New(), uuid.New(), device.GetJID().String(), Fingerprint(device), "fixture", make([]byte, 32), payload, 0); err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	for range 2 {
		go func() { results <- Migrate(t.Context(), db, driver) }()
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	assertEmptyAuthSchema(t, db)
	assertAuthConstraints(t, db)
	assertSavedDevice(t, container, device)
	var saved []byte
	if err := db.QueryRowContext(t.Context(), "SELECT payload FROM qr_auth_history_notifications WHERE message_id = 'fixture'").Scan(&saved); err != nil || !bytes.Equal(saved, payload) {
		t.Fatalf("migration modified the queued fixture: %v", err)
	}
}

func upgradeTestAuthStore(t *testing.T, db *sql.DB, driver string) *sqlstore.Container {
	t.Helper()
	if driver == "postgres" {
		// Keep the SDK version lookup local even when another schema has a version table.
		if _, err := db.ExecContext(t.Context(), "CREATE TABLE whatsmeow_version (version integer, compat integer)"); err != nil {
			t.Fatal(err)
		}
	}
	container := sqlstore.NewWithDB(db, driver, nil)
	if err := container.Upgrade(t.Context()); err != nil {
		t.Fatal(err)
	}
	return container
}

func saveTestDevice(t *testing.T, container *sqlstore.Container) *store.Device {
	t.Helper()
	device := container.NewDevice()
	device.ID = &types.JID{User: "15551239999", Device: 42, Server: types.DefaultUserServer}
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	if err := device.Save(t.Context()); err != nil {
		t.Fatal(err)
	}
	return device
}

func assertSavedDevice(t *testing.T, container *sqlstore.Container, device *store.Device) {
	t.Helper()
	saved, err := container.GetDevice(t.Context(), *device.ID)
	if err != nil || saved == nil || !bytes.Equal(saved.IdentityKey.Pub[:], device.IdentityKey.Pub[:]) ||
		!bytes.Equal(saved.NoiseKey.Pub[:], device.NoiseKey.Pub[:]) {
		t.Fatalf("could not reopen the original companion credential: %v", err)
	}
}

func assertAuthConstraints(t *testing.T, db *sql.DB) {
	t.Helper()
	storeID, generation, attempt := uuid.NewString(), uuid.NewString(), uuid.NewString()
	const addIdentity = "INSERT INTO qr_auth_store_identity (singleton, store_id, generation) VALUES ($1, $2, $3)"
	if _, err := db.ExecContext(t.Context(), addIdentity, 1, storeID, generation); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(t.Context(), addIdentity, 2, uuid.NewString(), generation); err == nil {
		t.Fatal("stored a second identity")
	}
	const addAttempt = `INSERT INTO qr_auth_pairing_attempts (attempt_id, generation, jid, credential_fingerprint, status)
		VALUES ($1, $2, '15551239999:42@s.whatsapp.net', $3, $4)`
	fingerprint := strings.Repeat("a", 64)
	if _, err := db.ExecContext(t.Context(), addAttempt, "invalid-id", generation, fingerprint, "reserved"); err == nil {
		t.Fatal("stored a non-UUID attempt")
	}
	if _, err := db.ExecContext(t.Context(), addAttempt, attempt+"\x00junk", generation, fingerprint, "reserved"); err == nil {
		t.Fatal("stored a UUID followed by an embedded NUL")
	}
	if _, err := db.ExecContext(t.Context(), addAttempt, attempt, generation, fingerprint, "invalid"); err == nil {
		t.Fatal("stored an unknown receipt state")
	}
	if _, err := db.ExecContext(t.Context(), addAttempt, attempt, generation, fingerprint, "reserved"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(t.Context(), addAttempt, attempt, generation, fingerprint, "abandoned"); err == nil {
		t.Fatal("stored two receipts for one attempt")
	}
}
