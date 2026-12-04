package main

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	label_model "github.com/evolution-foundation/evolution-go/pkg/label/model"
	label_repository "github.com/evolution-foundation/evolution-go/pkg/label/repository"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"gorm.io/gorm"
)

func TestQRMigrationProtectsWritesFromOlderHosts(t *testing.T) {
	ctx := t.Context()
	db, connection := newQRCutoverTestDB(t)
	if err := db.AutoMigrate(&instance_model.Instance{}, &label_model.Label{}); err != nil {
		t.Fatal(err)
	}
	labels := label_repository.NewLabelRepository(db)
	historicalOrphan := label_model.Label{InstanceID: uuid.NewString(), LabelID: "historical"}
	if err := labels.UpsertLabel(historicalOrphan); err != nil {
		t.Fatal(err)
	}
	if err := migrate(db); err != nil {
		t.Fatal(err)
	}
	if err := applyQRInstanceSchema(ctx, connection); err != nil {
		t.Fatal(err)
	}
	if kept, err := labels.GetAllLabelsByInstanceID(historicalOrphan.InstanceID); err != nil || len(kept) != 1 {
		t.Fatalf("migration changed existing label rows: %v", err)
	}
	t.Run("historical orphan update", func(t *testing.T) {
		historicalOrphan.LabelName = "late edit"
		var pgErr *pgconn.PgError
		if err := labels.UpsertLabel(historicalOrphan); !errors.As(err, &pgErr) || pgErr.Code != "23503" {
			t.Fatalf("legacy label edit changed a preserved orphan: %v", err)
		}
	})
	instance := instance_model.Instance{
		Id: uuid.NewString(), Name: "test-agent", Token: uuid.NewString(), ClientName: "named-host",
	}
	// Older binaries write directly through GORM without consulting QR receipts.
	if err := db.Create(&instance).Error; err != nil {
		t.Fatalf("legacy create of a fresh ID failed: %v", err)
	}
	if err := labels.UpsertLabel(label_model.Label{InstanceID: instance.Id, LabelID: "while active"}); err != nil {
		t.Fatalf("label of a live instance was blocked: %v", err)
	}
	repo := instance_repository.NewInstanceRepository(db)
	command := instance_repository.QRDelete{
		InstanceID: instance.Id, OperationID: uuid.NewString(), ClientName: instance.ClientName,
		Agent: instance.Name, Fingerprint: strings.Repeat("a", 64), Force: true,
	}
	if outcome, _, err := repo.DeleteQR(ctx, command, nil); err != nil || outcome != instance_repository.QRDeleted {
		t.Fatalf("fixture could not delete the instance: %q %v", outcome, err)
	}
	t.Run("late label", func(t *testing.T) {
		var pgErr *pgconn.PgError
		err := labels.UpsertLabel(label_model.Label{InstanceID: instance.Id, LabelID: "late"})
		if !errors.As(err, &pgErr) || pgErr.Code != "23503" {
			t.Fatalf("older host wrote a label after deletion: %v", err)
		}
	})
	t.Run("legacy recreation", func(t *testing.T) {
		var pgErr *pgconn.PgError
		if err := db.Create(&instance).Error; !errors.As(err, &pgErr) || pgErr.Code != "23514" {
			t.Fatalf("older binary recreated a retired instance: %v", err)
		}
	})
	if _, err := repo.GetInstanceByID(instance.Id); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("retired instance is present: %v", err)
	}
	if outcome, _, err := repo.DeleteQR(ctx, command, nil); err != nil || outcome != instance_repository.QRDeleted {
		t.Fatalf("replay no longer returns the original receipt: %q %v", outcome, err)
	}
	for _, isolation := range []sql.IsolationLevel{sql.LevelReadCommitted, sql.LevelRepeatableRead} {
		t.Run(isolation.String(), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			id := uuid.NewString()
			tx := db.WithContext(ctx).Begin(&sql.TxOptions{Isolation: sql.LevelReadCommitted})
			if tx.Error != nil {
				t.Fatal(tx.Error)
			}
			defer tx.Rollback()
			legacy := db.WithContext(ctx).Begin(&sql.TxOptions{Isolation: isolation})
			if legacy.Error != nil {
				t.Fatal(legacy.Error)
			}
			defer legacy.Rollback()
			// Take the legacy snapshot before the receipt's transaction commits.
			if err := legacy.Exec("SELECT 1 FROM instances WHERE id = ?", id).Error; err != nil {
				t.Fatal(err)
			}
			if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?::text, 1299755))", id).Error; err != nil {
				t.Fatal(err)
			}
			if err := tx.Create(&instance_model.QRCommand{
				InstanceID: id, OperationID: uuid.NewString(), ClientName: "named-host", Action: "delete",
				Fingerprint: strings.Repeat("b", 64), Outcome: instance_repository.QRAbsent,
			}).Error; err != nil {
				t.Fatal(err)
			}
			result := make(chan error, 1)
			go func() {
				result <- legacy.Create(&instance_model.Instance{Id: id, Token: uuid.NewString()}).Error
			}()
			select {
			case err := <-result:
				t.Fatalf("legacy create did not wait for the receipt transaction: %v", err)
			case <-time.After(100 * time.Millisecond):
			}
			if err := tx.Commit().Error; err != nil {
				t.Fatal(err)
			}
			var pgErr *pgconn.PgError
			if err := <-result; !errors.As(err, &pgErr) || (pgErr.Code != "23514" && pgErr.Code != "40001") {
				t.Fatalf("legacy create did not see the committed absent receipt: %v", err)
			}
		})
	}
}

func TestQRWriteGuardsAreInstalledOffline(t *testing.T) {
	db, _ := newQRCutoverTestDB(t)
	if err := migrate(db); err != nil {
		t.Fatal(err)
	}
	if installed, err := qrInstanceWriteGuardsInstalled(db); err != nil || installed {
		t.Fatalf("ordinary startup installed locks on live instance and label tables: %v", err)
	}
}

func TestQRWriteGuardPreflightChecksForeignKeyTriggers(t *testing.T) {
	db, connection := newQRCutoverTestDB(t)
	if err := migrate(db); err != nil {
		t.Fatal(err)
	}
	if err := applyQRInstanceSchema(t.Context(), connection); err != nil {
		t.Fatal(err)
	}
	var trigger string
	if err := db.Raw(`SELECT quote_ident(t.tgname) FROM pg_catalog.pg_trigger t
		JOIN pg_catalog.pg_constraint c ON c.oid = t.tgconstraint
		WHERE t.tgrelid = 'labels'::regclass AND c.conname = 'labels_qr_instance_fk' AND t.tgisinternal LIMIT 1`).Scan(&trigger).Error; err != nil || trigger == "" {
		t.Fatalf("could not select the foreign-key trigger: %v", err)
	}
	if err := db.Exec("ALTER TABLE labels DISABLE TRIGGER " + trigger).Error; err != nil {
		t.Fatal(err)
	}
	if installed, err := qrInstanceWriteGuardsInstalled(db); err != nil || installed {
		t.Fatalf("preflight accepted a foreign key with a disabled trigger: %v", err)
	}
}

func TestQRAuthMigrationPreparesEmptyPostgres(t *testing.T) {
	for _, fixture := range []string{"empty", "interrupted bootstrap", "version in another schema", "concurrent bootstrap"} {
		t.Run(fixture, func(t *testing.T) {
			db, connection := newQRCutoverTestDB(t)
			const versionTable = "whatsmeow_version (version integer, compat integer)"
			switch fixture {
			case "interrupted bootstrap":
				if err := db.Exec("CREATE TABLE " + versionTable).Error; err != nil {
					t.Fatal(err)
				}
			case "version in another schema":
				otherSchema := "auth_fixture_" + uuid.NewString()[:8]
				if err := db.Exec("CREATE SCHEMA " + otherSchema).Error; err != nil {
					t.Fatal(err)
				}
				defer db.Exec("DROP SCHEMA " + otherSchema + " CASCADE")
				if err := db.Exec("CREATE TABLE " + otherSchema + "." + versionTable).Error; err != nil {
					t.Fatal(err)
				}
			}
			attempts := 1
			if fixture == "concurrent bootstrap" {
				attempts = 5
			}
			results := make(chan error, attempts)
			for range attempts {
				go func() { results <- applyQRAuthPostgresSchema(t.Context(), connection) }()
			}
			for range attempts {
				if err := <-results; err != nil {
					t.Fatal(err)
				}
			}
			var ready bool
			if err := db.Raw(`SELECT to_regclass('whatsmeow_device') IS NOT NULL
				AND to_regclass('whatsmeow_identity_keys') IS NOT NULL`).Scan(&ready).Error; err != nil || !ready {
				t.Fatalf("blank PostgreSQL auth store was not prepared for cutover: %v", err)
			}
		})
	}
}

func TestQRWriteGuardPreflightChecksEveryLabelUpdate(t *testing.T) {
	db, connection := newQRCutoverTestDB(t)
	if err := migrate(db); err != nil {
		t.Fatal(err)
	}
	if err := applyQRInstanceSchema(t.Context(), connection); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`DROP TRIGGER labels_require_instance_on_update ON labels;
		CREATE TRIGGER labels_require_instance_on_update BEFORE UPDATE OF instance_id ON labels
		FOR EACH ROW WHEN (NEW.instance_id IS NOT NULL) EXECUTE FUNCTION require_qr_label_parent()`).Error; err != nil {
		t.Fatal(err)
	}
	if installed, err := qrInstanceWriteGuardsInstalled(db); err != nil || installed {
		t.Fatalf("preflight accepted a guard that misses label edits: %v", err)
	}
}

func TestQROfflineMigrationRejectsFallbackLabels(t *testing.T) {
	db, connection := newQRCutoverTestDB(t)
	connection.SetMaxOpenConns(1)
	fallback := "labels_" + uuid.NewString()[:8]
	if err := db.Exec("CREATE SCHEMA " + fallback).Error; err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP SCHEMA " + fallback + " CASCADE")
	var schema string
	if err := db.Raw("SELECT current_schema()").Scan(&schema).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("SET search_path TO " + schema + ", " + fallback).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("CREATE TABLE " + fallback + ".labels (id uuid PRIMARY KEY, instance_id uuid)").Error; err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&instance_model.Instance{}); err != nil {
		t.Fatal(err)
	}
	if err := applyQRInstanceSchema(t.Context(), connection); err == nil {
		t.Fatal("offline migration accepted an unguarded labels table from a fallback schema")
	}
}
