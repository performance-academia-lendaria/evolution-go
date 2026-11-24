package main

import (
	"os"
	"testing"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func TestPairingMigrationPreservesExistingInstances(t *testing.T) {
	dsn := os.Getenv("EVOLUTION_QR_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set EVOLUTION_QR_TEST_DATABASE_URL to run with disposable PostgreSQL")
	}
	target, err := pgx.ParseConfig(dsn)
	if err != nil || target.Host != "127.0.0.1" || target.Database != "evolution_qr_test" ||
		target.Port == 0 || len(target.Fallbacks) != 0 || target.TLSConfig != nil {
		t.Fatal("the fixture requires the disposable evolution_qr_test database on loopback")
	}
	target.RuntimeParams["search_path"] = "pairing_test_" + uuid.NewString()[:8]
	connection := stdlib.OpenDB(*target)
	defer connection.Close()
	schema := target.RuntimeParams["search_path"]
	if _, err := connection.Exec("CREATE SCHEMA " + schema); err != nil {
		t.Fatal(err)
	}
	defer connection.Exec("DROP SCHEMA " + schema + " CASCADE")
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: connection}), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := migrate(db); err != nil {
		t.Fatal(err)
	}
	// Use the previous physical layout of the instance table in this fixture.
	if err := db.Exec("DROP TRIGGER instances_clear_stale_pairing_checkpoint ON instances").Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("ALTER TABLE instances DROP COLUMN IF EXISTS pending_pairing_checkpoint").Error; err != nil {
		t.Fatal(err)
	}
	id := uuid.NewString()
	if err := db.Exec("INSERT INTO instances (id, name, jid, client_name, connected) VALUES (?, ?, ?, ?, ?)",
		id, "existing", "15551234567:42@s.whatsapp.net", "test-host", true).Error; err != nil {
		t.Fatal(err)
	}
	pendingID := uuid.NewString()
	pendingJID := "15551234567:43@s.whatsapp.net"
	if err := db.Exec("INSERT INTO instances (id, name, pending_pairing_jid, client_name, connected) VALUES (?, ?, ?, ?, ?)",
		pendingID, "legacy-pending", pendingJID, "test-host", false).Error; err != nil {
		t.Fatal(err)
	}
	var before, after string
	if err := db.Raw("SELECT xmin::text || to_jsonb(i)::text FROM instances i WHERE id = ?", id).Scan(&before).Error; err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	for range 2 {
		go func() { results <- migrate(db) }()
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	var column struct {
		DataType   string
		IsNullable string
		HasDefault bool
	}
	if err := db.Raw(`SELECT data_type, is_nullable, column_default IS NOT NULL AS has_default
		FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = 'instances' AND column_name = 'pending_pairing_checkpoint'`).
		Scan(&column).Error; err != nil {
		t.Fatal(err)
	}
	if column.DataType != "jsonb" || column.IsNullable != "YES" || column.HasDefault {
		t.Fatalf("unexpected pairing checkpoint column: %+v", column)
	}
	if err := db.Raw("SELECT xmin::text || (to_jsonb(i) - 'pending_pairing_checkpoint')::text FROM instances i WHERE id = ?", id).Scan(&after).Error; err != nil {
		t.Fatal(err)
	}
	var persisted instance_model.Instance
	if err := db.First(&persisted, "id = ?", id).Error; err != nil {
		t.Fatal(err)
	}
	if before == "" || before != after || persisted.PendingPairingJID != nil || persisted.PendingPairingCheckpoint != nil {
		t.Fatal("migration changed the existing instance or rewrote its row")
	}
	var legacyPending instance_model.Instance
	if err := db.First(&legacyPending, "id = ?", pendingID).Error; err != nil {
		t.Fatal(err)
	}
	if legacyPending.PendingPairingJID == nil || *legacyPending.PendingPairingJID != pendingJID || legacyPending.PendingPairingCheckpoint != nil {
		t.Fatal("migration manufactured proof about a pairing started by an older producer")
	}
	attempt := uuid.NewString()
	if err := db.Exec(`UPDATE instances SET pending_pairing_checkpoint = jsonb_build_object('attempt_id', ?::text, 'phase', 'reserved')
		WHERE id = ?`, attempt, pendingID).Error; err != nil {
		t.Fatal(err)
	}
	// Rollback must wait until the new writer resolves this attempt.
	if err := db.Exec("UPDATE instances SET pending_pairing_jid = NULL WHERE id = ?", pendingID).Error; err == nil {
		t.Fatal("the old writer cleared a checkpoint it cannot verify")
	}
	if err := db.Exec("UPDATE instances SET pending_pairing_jid = NULL, pending_pairing_checkpoint = NULL WHERE id = ?", pendingID).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("UPDATE instances SET pending_pairing_jid = ? WHERE id = ?", pendingJID, pendingID).Error; err != nil {
		t.Fatal(err)
	}
	legacyPending = instance_model.Instance{}
	if err := db.First(&legacyPending, "id = ?", pendingID).Error; err != nil ||
		legacyPending.PendingPairingJID == nil || *legacyPending.PendingPairingJID != pendingJID || legacyPending.PendingPairingCheckpoint != nil {
		t.Fatalf("legacy rollback reused stale authorization: %v", err)
	}
	if err := db.Exec(`UPDATE instances SET pending_pairing_checkpoint = jsonb_build_object('attempt_id', ?::text, 'phase', 'can_confirm')
		WHERE id = ?`, attempt, pendingID).Error; err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{
		"UPDATE instances SET jid = pending_pairing_jid, pending_pairing_jid = NULL, connected = true WHERE id = ?",
		"DELETE FROM instances WHERE id = ?",
	} {
		if err := db.Exec(statement, pendingID).Error; err == nil {
			t.Fatalf("an old writer bypassed an active checkpoint: %s", statement)
		}
	}
}
