package qrauth

import (
	"bytes"
	"database/sql"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	_ "modernc.org/sqlite"
)

func TestSQLiteDeviceConnectionWithWindowsDrive(t *testing.T) {
	driver, dsn := DeviceStoreConnection("", "C:/Evolution ? #")
	parsed, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	if driver != "sqlite" || parsed.Scheme != "file" || parsed.Host != "" || parsed.Path != "/C:/Evolution ? #/dbdata/main.db" {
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
	defer admin.Close()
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
	t.Run("before SDK initialization", func(t *testing.T) {
		db := openSchema(t)
		if err := Migrate(t.Context(), db, "postgres"); err != nil {
			t.Fatal(err)
		}
		assertEmptyAuthSchema(t, db)
		if err := sqlstore.NewWithDB(db, "postgres", nil).Upgrade(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("existing companion credential", func(t *testing.T) {
		testAuthUpgrade(t, openSchema(t), "postgres")
	})
}

func openTestSQLite(t *testing.T) *sql.DB {
	t.Helper()
	basePath := filepath.Join(t.TempDir(), "with spaces and #")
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
	var identities, attempts int
	if err := db.QueryRowContext(t.Context(), `SELECT
		(SELECT COUNT(*) FROM qr_auth_store_identity),
		(SELECT COUNT(*) FROM qr_auth_pairing_attempts)`).Scan(&identities, &attempts); err != nil {
		t.Fatal(err)
	}
	if identities != 0 || attempts != 0 {
		t.Fatal("migration seeded identity or a pairing receipt")
	}
}

func testAuthUpgrade(t *testing.T, db *sql.DB, driver string) {
	t.Helper()
	container := sqlstore.NewWithDB(db, driver, nil)
	if err := container.Upgrade(t.Context()); err != nil {
		t.Fatal(err)
	}
	device := container.NewDevice()
	device.ID = &types.JID{User: "15551239999", Device: 42, Server: types.DefaultUserServer}
	device.Account = &waAdv.ADVSignedDeviceIdentity{
		Details: []byte{1}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64),
	}
	if err := device.Save(t.Context()); err != nil {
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
