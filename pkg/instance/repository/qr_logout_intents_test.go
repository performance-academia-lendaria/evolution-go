package instance_repository

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/google/uuid"
	"gorm.io/gorm"
)

func TestQRLogoutIntentKeepsMetadataOnDirectRetry(t *testing.T) {
	ctx := t.Context()
	db := newQRLogoutIntentTestDB(t)
	different := false
	for _, input := range []struct {
		name  string
		value *bool
	}{
		{name: "unknown"},
		{name: "different value", value: &different},
	} {
		t.Run(input.name, func(t *testing.T) {
			owner := "intent-test-" + uuid.NewString()
			proof := insertQRLogoutIntentFixture(t, db, owner)
			rejectQRLogoutIntentSchedule(t, db)
			repo := NewInstanceRepository(db)
			if current, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); err != nil || !current {
				t.Fatalf("could not preserve the original intent: %v", err)
			}
			if err := db.Exec("DROP TRIGGER reject_test_intent_schedule ON qr_history_revocations").Error; err != nil {
				t.Fatal(err)
			}
			proof.OnConnect = input.value
			if _, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); err != nil {
				t.Fatal(err)
			}
			notice, err := repo.ClaimQRLogoutNotification(ctx, owner, time.Minute)
			if err != nil || notice == nil || notice.InstanceID != proof.InstanceID || notice.OnConnect == nil || !*notice.OnConnect {
				t.Fatalf("direct scheduling overtook the metadata saved in the intent: %v", err)
			}
		})
	}
}

func newQRLogoutIntentTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	db := newQRPostgresTestDB(t)
	if err := db.AutoMigrate(&instance_model.QRInstanceState{}); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(QRHistoryRevocationSchema).Error; err != nil {
		t.Fatal(err)
	}
	return db
}

func insertQRLogoutIntentFixture(t *testing.T, db *gorm.DB, owner string) instance_model.QRHistoryRevocation {
	t.Helper()
	id, store, generation := uuid.New(), uuid.New(), uuid.New()
	jid, fingerprint := "15551234567:42@s.whatsapp.net", strings.Repeat("a", 64)
	if err := db.Exec(`INSERT INTO instances (id, name, token, jid, client_name, connected,
		qr_auth_store_id, qr_auth_generation, qr_credential_fingerprint)
		VALUES (?, ?, ?, ?, ?, true, ?, ?, ?)`,
		id, id.String(), id.String(), jid, owner, store, generation, fingerprint).Error; err != nil {
		t.Fatal(err)
	}
	onConnect := true
	return instance_model.QRHistoryRevocation{
		InstanceID: id, AuthStoreID: store, AuthGeneration: generation, JID: jid, CredentialFingerprint: fingerprint,
		ClientName: owner, OnConnect: &onConnect, NotifyLogout: true,
	}
}

func rejectQRLogoutIntentSchedule(t *testing.T, db *gorm.DB) {
	t.Helper()
	if err := db.Exec(`CREATE FUNCTION reject_test_intent_schedule() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'fixture scheduling rejected'; END $$;
		CREATE TRIGGER reject_test_intent_schedule BEFORE INSERT ON qr_history_revocations
		FOR EACH ROW WHEN (NEW.notification_due_at IS NOT NULL) EXECUTE FUNCTION reject_test_intent_schedule()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("DROP TRIGGER IF EXISTS reject_test_intent_schedule ON qr_history_revocations; DROP FUNCTION IF EXISTS reject_test_intent_schedule()").Error; err != nil {
			t.Error(err)
		}
	})
}

func TestQRLogoutIntentRequiresDurableFallback(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	rejectQRLogoutIntentSchedule(t, db)
	if err := db.Exec(`CREATE FUNCTION suppress_test_intent() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
		CREATE TRIGGER suppress_test_intent BEFORE INSERT ON qr_logout_intents
		FOR EACH ROW EXECUTE FUNCTION suppress_test_intent()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("DROP TRIGGER suppress_test_intent ON qr_logout_intents; DROP FUNCTION suppress_test_intent()").Error; err != nil {
			t.Error(err)
		}
	})
	repo := NewInstanceRepository(db)
	if current, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); !current || err == nil {
		t.Fatalf("revocation acknowledged an intent that PostgreSQL suppressed: %v", err)
	}
	current, err := repo.GetInstanceByID(proof.InstanceID.String())
	if err != nil || current.Connected {
		t.Fatalf("failed intent capture rolled back the proof's offline state: %v", err)
	}
	var proofCount int64
	if err := qrHistoryScope(db.Model(&instance_model.QRHistoryRevocation{}), &proof).Count(&proofCount).Error; err != nil || proofCount != 1 {
		t.Fatalf("failed intent capture rolled back the revocation proof: %v", err)
	}
}

func TestQRLogoutIntentSkipsLockedInstance(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	for name, lock := range map[string]string{
		"advisory": "SELECT pg_advisory_xact_lock(hashtextextended(?::text, 1299755))",
		"row":      "SELECT id FROM instances WHERE id = ? FOR UPDATE",
	} {
		t.Run(name, func(t *testing.T) {
			owner := "intent-test-" + uuid.NewString()
			locked := insertQRLogoutIntentFixture(t, db, owner)
			ready := insertQRLogoutIntentFixture(t, db, owner)
			rejectQRLogoutIntentSchedule(t, db)
			repo := NewInstanceRepository(db)
			for _, proof := range []instance_model.QRHistoryRevocation{locked, ready} {
				if current, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil || !current {
					t.Fatalf("could not preserve the test intent: %v", err)
				}
			}
			if err := db.Exec("DROP TRIGGER reject_test_intent_schedule ON qr_history_revocations").Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Exec("UPDATE qr_logout_intents SET retry_at = statement_timestamp() - interval '1 minute' WHERE instance_id = ?", locked.InstanceID).Error; err != nil {
				t.Fatal(err)
			}
			block := db.Begin()
			defer block.Rollback()
			if err := block.Exec(lock, locked.InstanceID).Error; err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			if promoted, err := repo.PromoteQRLogoutIntent(ctx, owner); err != nil || !promoted {
				t.Fatalf("an earlier locked intent prevented recovery of a different instance: %v", err)
			}
			notice, err := repo.ClaimQRLogoutNotification(t.Context(), owner, time.Minute)
			if err != nil || notice == nil || notice.InstanceID != ready.InstanceID {
				t.Fatalf("wrong notice promoted while the older intent was locked: %v", err)
			}
		})
	}
}

func TestQRLogoutIntentBacksOffASuppressedDelete(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	rejectQRLogoutIntentSchedule(t, db)
	repo := NewInstanceRepository(db)
	if current, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil || !current {
		t.Fatalf("could not capture the intent: %v", err)
	}
	if err := db.Exec("UPDATE instances SET qr_credential_fingerprint = ? WHERE id = ?", strings.Repeat("b", 64), proof.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`CREATE FUNCTION suppress_test_removal() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
		CREATE TRIGGER suppress_test_removal BEFORE DELETE ON qr_logout_intents
		FOR EACH ROW EXECUTE FUNCTION suppress_test_removal()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("DROP TRIGGER suppress_test_removal ON qr_logout_intents; DROP FUNCTION suppress_test_removal()").Error; err != nil {
			t.Error(err)
		}
	})
	if promoted, err := repo.PromoteQRLogoutIntent(t.Context(), proof.ClientName); !promoted || !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("a suppressed delete falsely completed the stale intent: %v", err)
	}
	if promoted, err := repo.PromoteQRLogoutIntent(t.Context(), proof.ClientName); err != nil || promoted {
		t.Fatalf("a suppressed delete kept the same intent immediately eligible: %v", err)
	}
}

func TestQRLogoutIntentCapturesASilentlySuppressedSchedule(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	if err := db.Exec(`CREATE FUNCTION suppress_test_schedule() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
		CREATE TRIGGER suppress_test_schedule BEFORE INSERT ON qr_history_revocations
		FOR EACH ROW WHEN (NEW.notification_due_at IS NOT NULL) EXECUTE FUNCTION suppress_test_schedule()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("DROP TRIGGER suppress_test_schedule ON qr_history_revocations; DROP FUNCTION suppress_test_schedule()").Error; err != nil {
			t.Error(err)
		}
	})
	repo := NewInstanceRepository(db)
	if current, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil || !current {
		t.Fatalf("could not capture the intent: %v", err)
	}
	var intents int64
	if err := qrHistoryScope(db.Table(qrLogoutIntentTableName), &proof).Count(&intents).Error; err != nil || intents != 1 {
		t.Fatalf("a silently suppressed schedule did not create an intent: %v", err)
	}
}

func TestQRLogoutIntentSkipsAnItemThatCannotBePostponed(t *testing.T) {
	t.Run("another instance", func(t *testing.T) { checkQRLogoutIntentSkipsAnItemThatCannotBePostponed(t, false) })
	t.Run("another credential on the same instance", func(t *testing.T) { checkQRLogoutIntentSkipsAnItemThatCannotBePostponed(t, true) })
}

func checkQRLogoutIntentSkipsAnItemThatCannotBePostponed(t *testing.T, sameInstance bool) {
	t.Helper()
	db := newQRLogoutIntentTestDB(t)
	owner := "intent-test-" + uuid.NewString()
	broken := insertQRLogoutIntentFixture(t, db, owner)
	rejectQRLogoutIntentSchedule(t, db)
	repo := NewInstanceRepository(db)
	if current, err := repo.RecordQRHistoryRevocation(t.Context(), broken, "LoggedOut"); err != nil || !current {
		t.Fatalf("could not capture the first intent: %v", err)
	}
	var ready instance_model.QRHistoryRevocation
	if sameInstance {
		ready = broken
		ready.AuthGeneration = uuid.New()
		ready.CredentialFingerprint = strings.Repeat("b", 64)
		if err := db.Exec(`UPDATE instances SET qr_auth_generation = ?, qr_credential_fingerprint = ?, connected = true
			WHERE id = ?`, ready.AuthGeneration, ready.CredentialFingerprint, ready.InstanceID).Error; err != nil {
			t.Fatal(err)
		}
	} else {
		ready = insertQRLogoutIntentFixture(t, db, owner)
	}
	if current, err := repo.RecordQRHistoryRevocation(t.Context(), ready, "LoggedOut"); err != nil || !current {
		t.Fatalf("could not capture the second intent: %v", err)
	}
	if err := db.Exec("DROP TRIGGER reject_test_intent_schedule ON qr_history_revocations").Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("UPDATE qr_logout_intents SET retry_at = statement_timestamp() - interval '1 minute' WHERE auth_generation = ?", broken.AuthGeneration).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(fmt.Sprintf(`CREATE FUNCTION suppress_test_intent_change() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
		CREATE TRIGGER suppress_test_intent_change BEFORE UPDATE OR DELETE ON qr_logout_intents
		FOR EACH ROW WHEN (OLD.auth_generation = '%s') EXECUTE FUNCTION suppress_test_intent_change()`, broken.AuthGeneration)).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("DROP TRIGGER suppress_test_intent_change ON qr_logout_intents; DROP FUNCTION suppress_test_intent_change()").Error; err != nil {
			t.Error(err)
		}
	})
	if promoted, err := repo.PromoteQRLogoutIntent(t.Context(), owner); !promoted || !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("the blocked update prevented the next intent or went unreported: %v", err)
	}
	notice, err := repo.ClaimQRLogoutNotification(t.Context(), owner, time.Minute)
	if err != nil || notice == nil || notice.InstanceID != ready.InstanceID || notice.AuthGeneration != ready.AuthGeneration {
		t.Fatalf("the worker did not skip the intent with a failed retry write: %v", err)
	}
}

func TestQRLogoutIntentRejectsUnloggedStorage(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	if err := db.Exec("ALTER TABLE qr_logout_intents SET UNLOGGED").Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("ALTER TABLE qr_logout_intents SET LOGGED").Error; err != nil {
			t.Error(err)
		}
	})
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	rejectQRLogoutIntentSchedule(t, db)
	repo := NewInstanceRepository(db)

	if err := checkQRLogoutIntents(db); !errors.Is(err, ErrQRLogoutIntentSchema) {
		t.Errorf("cutover accepted storage without crash durability: %v", err)
	}
	if err := db.Exec(logoutIntentSchema).Error; err == nil {
		t.Error("the migration accepted a pre-existing unlogged table")
	}
	if current, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); !current || err == nil {
		t.Fatalf("revocation acknowledged an intent in storage without crash durability: %v", err)
	}
}

func TestQRLogoutIntentSurvivesLockedNotificationRow(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	repo := NewInstanceRepository(db)
	proof.NotifyLogout = false
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("UPDATE instances SET connected = true WHERE id = ?", proof.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	block := db.Begin()
	defer block.Rollback()
	if err := block.Exec("SELECT instance_id FROM qr_history_revocations WHERE instance_id = ? FOR UPDATE", proof.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	proof.NotifyLogout = true
	if current, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); err != nil || !current {
		t.Fatalf("a lock on the delivery row prevented saving the offline intent: %v", err)
	}
	var saved int64
	if err := qrHistoryScope(db.Table(qrLogoutIntentTableName), &proof).Count(&saved).Error; err != nil || saved != 1 {
		t.Fatalf("the callback did not durably capture the intent while scheduling was locked: %v", err)
	}
}

func TestQRLogoutIntentSurvivesSchedulingStatementTimeout(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	if err := db.Exec(`CREATE FUNCTION stall_test_schedule() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(2); RETURN NEW; END $$;
		CREATE TRIGGER stall_test_schedule BEFORE INSERT ON qr_history_revocations
		FOR EACH ROW WHEN (NEW.notification_due_at IS NOT NULL) EXECUTE FUNCTION stall_test_schedule()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("DROP TRIGGER stall_test_schedule ON qr_history_revocations; DROP FUNCTION stall_test_schedule()").Error; err != nil {
			t.Error(err)
		}
	})
	repo := NewInstanceRepository(db)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if current, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); err != nil || !current {
		t.Fatalf("the scheduling statement exhausted the whole transaction: %v", err)
	}
	var saved int64
	if err := qrHistoryScope(db.Table(qrLogoutIntentTableName), &proof).Count(&saved).Error; err != nil || saved != 1 {
		t.Fatalf("the canceled statement lost the durable intent: %v", err)
	}
}

func TestQRLogoutIntentPostponesASlowHandoff(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	owner := "intent-test-" + uuid.NewString()
	slow := insertQRLogoutIntentFixture(t, db, owner)
	ready := insertQRLogoutIntentFixture(t, db, owner)
	rejectQRLogoutIntentSchedule(t, db)
	repo := NewInstanceRepository(db)
	for _, proof := range []instance_model.QRHistoryRevocation{slow, ready} {
		if current, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil || !current {
			t.Fatalf("could not capture the test intent: %v", err)
		}
	}
	if err := db.Exec("DROP TRIGGER reject_test_intent_schedule ON qr_history_revocations").Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("UPDATE qr_logout_intents SET retry_at = statement_timestamp() - interval '1 minute' WHERE instance_id = ?", slow.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(fmt.Sprintf(`CREATE FUNCTION stall_test_handoff() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(2); RETURN NEW; END $$;
		CREATE TRIGGER stall_test_handoff BEFORE UPDATE OF notification_due_at ON qr_history_revocations
		FOR EACH ROW WHEN (OLD.instance_id = '%s') EXECUTE FUNCTION stall_test_handoff()`, slow.InstanceID)).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("DROP TRIGGER stall_test_handoff ON qr_history_revocations; DROP FUNCTION stall_test_handoff()").Error; err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if progressed, err := repo.PromoteQRLogoutIntent(ctx, owner); !progressed || err == nil || ctx.Err() != nil {
		t.Fatalf("the slow handoff used the worker's entire deadline: %v", err)
	}
	if progressed, err := repo.PromoteQRLogoutIntent(ctx, owner); !progressed || err != nil {
		t.Fatalf("the next intent was blocked by the slow handoff: %v", err)
	}
	notice, err := repo.ClaimQRLogoutNotification(ctx, owner, time.Minute)
	if err != nil || notice == nil || notice.InstanceID != ready.InstanceID {
		t.Fatalf("the worker did not offer the healthy intent: %v", err)
	}
}

func TestQRLogoutIntentPreservesStateIfInstanceSchemaIsMissing(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	rejectQRLogoutIntentSchedule(t, db)
	repo := NewInstanceRepository(db)
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	if err := db.Connection(func(conn *gorm.DB) error {
		other := "unrelated_" + uuid.NewString()[:8]
		if err := conn.Exec("CREATE SCHEMA " + other + "; CREATE TABLE " + other + ".instances (LIKE public.instances INCLUDING ALL)").Error; err != nil {
			return err
		}
		defer conn.Exec("DROP SCHEMA " + other + " CASCADE")
		if err := conn.Exec("SET search_path TO public, " + other).Error; err != nil {
			return err
		}
		defer conn.Exec("RESET search_path")
		if err := conn.Exec("ALTER TABLE public.instances RENAME TO fixture_instances").Error; err != nil {
			return err
		}
		defer conn.Exec("ALTER TABLE public.fixture_instances RENAME TO instances")
		relay := NewInstanceRepository(conn)
		if promoted, err := relay.PromoteQRLogoutIntent(t.Context(), proof.ClientName); promoted || !errors.Is(err, ErrQRHistoryRevocationSchema) {
			t.Errorf("the relay used instances from another schema: %v", err)
		}
		var saved int64
		if err := qrHistoryScope(conn.Table(qrLogoutIntentTableName), &proof).Count(&saved).Error; err != nil || saved != 1 {
			t.Errorf("the relay discarded the existing intent without its assignment schema: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
