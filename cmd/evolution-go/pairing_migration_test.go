package main

import (
	"os"
	"strings"
	"testing"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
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
	target.RuntimeParams["default_transaction_isolation"] = "repeatable read"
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
	assertQRMigrationRejectsFallbackSchema(t, target, db)
	if err := qrauth.MigratePostgres(t.Context(), connection, qrInstanceSchema+instance_repository.QRHistoryRevocationSchema); err != nil {
		t.Fatal(err)
	}
	// Use the previous physical layout of the instance table in this fixture.
	if err := db.Exec("DROP TRIGGER instances_clear_stale_pairing_checkpoint ON instances").Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`ALTER TABLE instances DROP COLUMN pending_pairing_checkpoint,
		DROP COLUMN qr_auth_store_id, DROP COLUMN qr_auth_generation, DROP COLUMN qr_credential_fingerprint,
		DROP COLUMN qr_lease_owner, DROP COLUMN qr_lease_generation, DROP COLUMN qr_lease_expires_at`).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("DROP TABLE qr_auth_store_bindings, qr_device_unlink_jobs, qr_logout_intents, qr_history_revocations").Error; err != nil {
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
	if err := migrate(db); err != nil {
		t.Fatal(err)
	}
	if db.Migrator().HasColumn("instances", "qr_lease_generation") || db.Migrator().HasTable("qr_history_revocations") {
		t.Fatal("ordinary startup changed the instance result shape before the explicit QR migration")
	}
	results := make(chan error, 2)
	for range 2 {
		go func() {
			results <- qrauth.MigratePostgres(t.Context(), connection, qrInstanceSchema+instance_repository.QRHistoryRevocationSchema)
		}()
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	var historyIndex bool
	if err := db.Raw(`SELECT to_regclass('qr_history_revocations') IS NOT NULL
		AND to_regclass('idx_qr_history_revocations_pending') IS NOT NULL
		AND to_regclass('idx_qr_logout_notifications_pending') IS NOT NULL
		AND to_regclass('qr_logout_intents') IS NOT NULL
		AND to_regclass('idx_qr_logout_intents_pending') IS NOT NULL`).Scan(&historyIndex).Error; err != nil || !historyIndex {
		t.Fatalf("explicit QR migration did not install the revocation queue and due index: %v", err)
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
	if err := db.Raw(`SELECT xmin::text || (to_jsonb(i) - ARRAY[
		'pending_pairing_checkpoint', 'qr_auth_store_id', 'qr_auth_generation', 'qr_credential_fingerprint',
		'qr_lease_owner', 'qr_lease_generation', 'qr_lease_expires_at'])::text FROM instances i WHERE id = ?`, id).
		Scan(&after).Error; err != nil {
		t.Fatal(err)
	}
	var persisted instance_model.Instance
	if err := db.First(&persisted, "id = ?", id).Error; err != nil {
		t.Fatal(err)
	}
	if before == "" || before != after || persisted.PendingPairingJID != nil || persisted.PendingPairingCheckpoint != nil {
		t.Fatal("migration changed the existing instance or rewrote its row")
	}
	var qrState instance_model.QRInstanceState
	if err := db.First(&qrState, "id = ?", id).Error; err != nil {
		t.Fatal(err)
	}
	if qrState.QRAuthStoreID != nil || qrState.QRAuthGeneration != nil || qrState.QRCredentialFingerprint != nil ||
		qrState.QRLeaseOwner != nil || qrState.QRLeaseGeneration != 0 || qrState.QRLeaseExpiresAt != nil {
		t.Fatal("migration assigned credentials or a lease to an existing instance")
	}
	assertQRStorageMigration(t, db, id)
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

func assertQRMigrationRejectsFallbackSchema(t *testing.T, base *pgx.ConnConfig, db *gorm.DB) {
	t.Helper()
	baseSchema := base.RuntimeParams["search_path"]
	emptySchema := "qr_empty_" + uuid.NewString()[:8]
	if err := db.Exec("CREATE SCHEMA " + emptySchema).Error; err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP SCHEMA " + emptySchema + " CASCADE")

	target := base.Copy()
	target.RuntimeParams["search_path"] = emptySchema + "," + baseSchema
	connection := stdlib.OpenDB(*target)
	defer connection.Close()
	if err := qrauth.MigratePostgres(t.Context(), connection, qrInstanceSchema+instance_repository.QRHistoryRevocationSchema); err == nil {
		t.Fatal("migration accepted an instances table from a fallback schema")
	}
	if db.Migrator().HasColumn("instances", "qr_lease_generation") {
		t.Fatal("migration changed the fallback instance table")
	}
}

func assertQRStorageMigration(t *testing.T, db *gorm.DB, instanceID string) {
	t.Helper()
	var bindings, jobs, legacyJobs int64
	if err := db.Model(&instance_model.QRAuthStoreBinding{}).Count(&bindings).Error; err != nil || bindings != 0 {
		t.Fatalf("expected no authority seeded by the migration, got %d: %v", bindings, err)
	}
	if err := db.Model(&instance_model.QRDeviceUnlinkJob{}).Count(&jobs).Error; err != nil || jobs != 0 {
		t.Fatalf("expected no unlink jobs seeded by the migration, got %d: %v", jobs, err)
	}
	var index string
	if err := db.Raw(`SELECT indexdef FROM pg_indexes WHERE schemaname = current_schema()
		AND tablename = 'qr_device_unlink_jobs' AND indexname = 'idx_qr_device_unlink_pending'`).Scan(&index).Error; err != nil {
		t.Fatal(err)
	}
	const suffix = "USING btree (client_name, retry_at) WHERE (cleanup_completed_at IS NULL)"
	if !strings.HasSuffix(index, suffix) {
		t.Fatalf("unexpected pending work index: %s", index)
	}
	binding := instance_model.QRAuthStoreBinding{StoreID: uuid.New(), Generation: uuid.New(), Status: "active"}
	if err := db.Create(&binding).Error; err == nil {
		t.Fatal("authorized a generation without recording verification")
	}
	now := time.Now().UTC()
	binding.VerifiedAt = &now
	if err := db.Create(&binding).Error; err != nil {
		t.Fatal(err)
	}
	job := instance_model.QRDeviceUnlinkJob{
		InstanceID: uuid.MustParse(instanceID), OperationID: uuid.New(), Origin: "delete", ClientName: "test-host",
		AuthStoreID: binding.StoreID, AuthGeneration: binding.Generation, JID: "15551234567:42@s.whatsapp.net",
		CredentialFingerprint: strings.Repeat("a", 64), RetryAt: now,
	}
	if err := db.Create(&job).Error; err != nil {
		t.Fatal(err)
	}
	var jid string
	if err := db.Raw("SELECT jid FROM qr_device_unlink_jobs WHERE operation_id = ?", job.OperationID).Scan(&jid).Error; err != nil || jid != job.JID {
		t.Fatalf("expected the exact companion JID column, got %q: %v", jid, err)
	}
	if err := db.Create(&job).Error; err == nil {
		t.Fatal("created a duplicate unlink job")
	}
	if err := db.Delete(&instance_model.Instance{}, "id = ?", instanceID).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Model(&instance_model.QRDeviceUnlinkJob{}).Count(&jobs).Error; err != nil || jobs != 1 {
		t.Fatalf("expected the unlink obligation to survive instance removal, got %d: %v", jobs, err)
	}
	if err := db.Model(&job).Update("cleanup_completed_at", now).Error; err == nil {
		t.Fatal("recorded local cleanup without remote confirmation")
	}
	if err := db.Model(&instance_model.QRCommand{}).Where("unlink_due_at IS NOT NULL").Count(&legacyJobs).Error; err != nil || legacyJobs != 0 {
		t.Fatalf("expected the legacy queue to stay empty, got %d: %v", legacyJobs, err)
	}
}
