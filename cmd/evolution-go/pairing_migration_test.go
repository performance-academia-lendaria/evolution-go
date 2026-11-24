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
	if err := db.Exec("ALTER TABLE instances DROP COLUMN IF EXISTS pending_pairing_jid").Error; err != nil {
		t.Fatal(err)
	}
	id := uuid.NewString()
	if err := db.Exec("INSERT INTO instances (id, name, jid, client_name, connected) VALUES (?, ?, ?, ?, ?)",
		id, "existing", "15551234567:42@s.whatsapp.net", "test-host", true).Error; err != nil {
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
	if !db.Migrator().HasColumn(&instance_model.Instance{}, "pending_pairing_jid") {
		t.Fatal("migration did not create the pending companion column")
	}
	if err := db.Raw("SELECT xmin::text || (to_jsonb(i) - 'pending_pairing_jid')::text FROM instances i WHERE id = ?", id).Scan(&after).Error; err != nil {
		t.Fatal(err)
	}
	var persisted instance_model.Instance
	if err := db.First(&persisted, "id = ?", id).Error; err != nil {
		t.Fatal(err)
	}
	if before == "" || before != after || persisted.PendingPairingJID != nil {
		t.Fatal("migration changed the existing instance or rewrote its row")
	}
}
