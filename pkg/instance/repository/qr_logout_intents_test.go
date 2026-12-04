package instance_repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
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

func TestQRLogoutRevokesOnlyTheMatchingRecoveredPairing(t *testing.T) {
	for _, matches := range []bool{true, false} {
		name := "matching credential"
		if !matches {
			name = "replacement credential"
		}
		t.Run(name, func(t *testing.T) {
			db := newQRLogoutIntentTestDB(t)
			proof := insertQRLogoutIntentFixture(t, db, "pending-logout-"+uuid.NewString())
			fingerprint := proof.CredentialFingerprint
			if !matches {
				fingerprint = strings.Repeat("b", 64)
			}
			if err := db.Exec(`UPDATE instances SET jid = '', connected = false,
				qr_auth_store_id = NULL, qr_auth_generation = NULL, qr_credential_fingerprint = NULL,
				pending_pairing_jid = ?, pending_pairing_checkpoint = jsonb_build_object(
					'attempt_id', ?::text, 'phase', 'can_confirm', 'auth_store_id', ?::text,
					'auth_generation', ?::text, 'credential_fingerprint', ?::text) WHERE id = ?`,
				proof.JID, uuid.NewString(), proof.AuthStoreID, proof.AuthGeneration, fingerprint, proof.InstanceID).Error; err != nil {
				t.Fatal(err)
			}
			repo := NewInstanceRepository(db)
			if updated, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil || updated != matches {
				t.Fatalf("logout did not resolve the expected pending credential: updated=%t, err=%v", updated, err)
			}
			instance, err := repo.GetInstanceByID(proof.InstanceID.String())
			if err != nil || instance.Connected || (instance.PendingPairingCheckpoint == nil) != matches {
				t.Fatalf("logout changed the wrong checkpoint or left the instance connected: %+v, %v", instance, err)
			}
			notice, err := repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
			if err != nil || (notice != nil) != matches {
				t.Fatalf("logout queued a notice for the wrong credential: %+v, %v", notice, err)
			}
		})
	}
}

func TestQRDeleteCanRetireAnExactlyRevokedCredential(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	ctx := t.Context()
	repo := NewInstanceRepository(db)
	proof := insertQRLogoutIntentFixture(t, db, "retire-revoked-"+uuid.NewString())
	id := proof.InstanceID.String()
	if _, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	command := QRDelete{InstanceID: id, OperationID: uuid.NewString(), ClientName: proof.ClientName,
		Agent: id, Fingerprint: strings.Repeat("a", 64), Force: true}
	if _, _, err := repo.DeleteQR(ctx, command, nil); !errors.Is(err, ErrQRCommandConflict) {
		t.Fatalf("deleted a credential with pending cleanup and notification: %v", err)
	}
	row := qrHistoryScope(db.Model(&instance_model.QRHistoryRevocation{}), &proof)
	if err := row.Update("completed_at", time.Now()).Error; err != nil {
		t.Fatal(err)
	}
	if _, _, err := repo.DeleteQR(ctx, command, nil); !errors.Is(err, ErrQRCommandConflict) {
		t.Fatalf("deleted a credential with a pending notification: %v", err)
	}
	if err := row.Update("notification_completed_at", time.Now()).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("UPDATE instances SET qr_credential_fingerprint = ? WHERE id = ?", strings.Repeat("b", 64), id).Error; err != nil {
		t.Fatal(err)
	}
	if _, _, err := repo.DeleteQR(ctx, command, nil); !errors.Is(err, ErrQRCommandConflict) {
		t.Fatalf("used a completed notification for the wrong credential: %v", err)
	}
	if err := db.Exec("UPDATE instances SET qr_credential_fingerprint = ? WHERE id = ?", proof.CredentialFingerprint, id).Error; err != nil {
		t.Fatal(err)
	}
	if outcome, _, err := repo.DeleteQR(ctx, command, nil); err != nil || outcome != QRDeleted {
		t.Fatalf("could not retire the completely revoked credential: %q %v", outcome, err)
	}
	receipt, err := repo.ReadQRDeleteReceipt(ctx, id, command.OperationID, command.ClientName, "")
	if err != nil || receipt.UnlinkPending {
		t.Fatalf("deletion queued another unlink of the revoked credential: %v", err)
	}
}

func TestQRResetRequiresTheExactRevocationToBeComplete(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	ctx := t.Context()
	repo := NewInstanceRepository(db)
	proof := insertQRLogoutIntentFixture(t, db, "reset-revoked-"+uuid.NewString())
	id := proof.InstanceID.String()
	if _, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	if err := repo.ResetRejectedPairing(ctx, id, proof.ClientName); !errors.Is(err, ErrQRCommandConflict) {
		t.Fatalf("reset accepted an unfinished revocation: %v", err)
	}
	row := qrHistoryScope(db.Model(&instance_model.QRHistoryRevocation{}), &proof)
	if err := row.Updates(map[string]any{"completed_at": time.Now(), "notification_completed_at": time.Now()}).Error; err != nil {
		t.Fatal(err)
	}
	if err := repo.ResetRejectedPairing(ctx, id, proof.ClientName); err != nil {
		t.Fatalf("reset rejected a completed revocation: %v", err)
	}
	instance, err := repo.GetInstanceByID(id)
	if err != nil || instance.Jid != "" || instance.HasQRAuthProof() {
		t.Fatalf("the revoked credential remained assigned after reset: %v", err)
	}
}

func TestQRLiveLogoutRetryRequiresPersistedCompletion(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	ctx := t.Context()
	repo := NewInstanceRepository(db)
	proof := insertQRLogoutIntentFixture(t, db, "live-logout-"+uuid.NewString())
	proof.NotifyLogout = false
	if _, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`CREATE FUNCTION suppress_live_logout_completion() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
		CREATE TRIGGER suppress_live_logout_completion BEFORE UPDATE OF notification_completed_at ON qr_history_revocations
		FOR EACH ROW EXECUTE FUNCTION suppress_live_logout_completion()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("DROP TRIGGER IF EXISTS suppress_live_logout_completion ON qr_history_revocations; DROP FUNCTION IF EXISTS suppress_live_logout_completion()").Error; err != nil {
			t.Error(err)
		}
	})
	proof.LogoutHandledLive = true
	if _, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); err == nil {
		t.Fatal("a suppressed completion was acknowledged")
	}
	if err := db.Exec("DROP TRIGGER suppress_live_logout_completion ON qr_history_revocations").Error; err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); err != nil {
			t.Fatalf("the live completion could not be retried: %v", err)
		}
	}
	row := qrHistoryScope(db.Model(&instance_model.QRHistoryRevocation{}), &proof)
	if err := row.Update("completed_at", time.Now()).Error; err != nil {
		t.Fatal(err)
	}
	if err := repo.ResetRejectedPairing(ctx, proof.InstanceID.String(), proof.ClientName); err != nil {
		t.Fatalf("reset rejected the exact completed revocation: %v", err)
	}
}

func TestQRActiveHistoryFencesTheCurrentDestination(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	ctx := t.Context()
	if err := db.AutoMigrate(&instance_model.QRAuthStoreBinding{}); err != nil {
		t.Fatal(err)
	}
	repo := NewInstanceRepository(db)
	proof := insertQRLogoutIntentFixture(t, db, "history-route-"+uuid.NewString())
	proof.JID = proof.InstanceID.String() + ":42@s.whatsapp.net"
	if err := db.Exec("UPDATE instances SET jid = ? WHERE id = ?", proof.JID, proof.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	verified := time.Now()
	if err := db.Create(&instance_model.QRAuthStoreBinding{StoreID: proof.AuthStoreID, Generation: proof.AuthGeneration,
		Status: "active", VerifiedAt: &verified}).Error; err != nil {
		t.Fatal(err)
	}
	stale, err := repo.GetInstanceByID(proof.InstanceID.String())
	if err != nil {
		t.Fatal(err)
	}
	latest := *stale
	latest.Webhook = "https://fixture.test/current"
	if err := repo.UpdateConnectionSettings(ctx, &latest, false); err != nil {
		t.Fatal(err)
	}
	if err := repo.WithQRActiveHistory(ctx, stale, func(locked *instance_model.Instance) error {
		if locked.Webhook != latest.Webhook {
			t.Fatal("the history worker used an earlier webhook")
		}
		wait, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
		defer cancel()
		if err := repo.UpdateConnectionSettings(wait, stale, false); err == nil {
			t.Fatal("the webhook changed while the history worker held the delivery fence")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func rejectQRLogoutIntentSchedule(t *testing.T, db *gorm.DB) {
	t.Helper()
	if err := db.Exec(`CREATE FUNCTION reject_test_intent_schedule() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF (SELECT setting::bigint FROM pg_catalog.pg_settings WHERE name = 'statement_timeout') BETWEEN 1 AND 200
				OR NOT EXISTS (SELECT 1 FROM qr_logout_intents intent
				WHERE (intent.instance_id, intent.auth_store_id, intent.auth_generation, intent.jid, intent.credential_fingerprint)
				= (NEW.instance_id, NEW.auth_store_id, NEW.auth_generation, NEW.jid, NEW.credential_fingerprint)) THEN
				RAISE EXCEPTION 'fixture scheduling rejected';
			END IF;
			RETURN NEW;
		END $$;
		CREATE TRIGGER reject_test_intent_schedule BEFORE UPDATE OF notification_due_at ON qr_history_revocations
		FOR EACH ROW WHEN (NEW.notification_due_at IS NOT NULL AND NEW.notification_claim_id IS NOT DISTINCT FROM OLD.notification_claim_id)
		EXECUTE FUNCTION reject_test_intent_schedule();
		CREATE TRIGGER reject_test_initial_schedule BEFORE INSERT ON qr_history_revocations
		FOR EACH ROW WHEN (NEW.notification_due_at IS NOT NULL) EXECUTE FUNCTION reject_test_intent_schedule()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec(`DROP TRIGGER IF EXISTS reject_test_intent_schedule ON qr_history_revocations;
			DROP TRIGGER reject_test_initial_schedule ON qr_history_revocations; DROP FUNCTION reject_test_intent_schedule()`).Error; err != nil {
			t.Error(err)
		}
	})
}

func TestQRLogoutIntentFallsBackToAProofNoticeWhenBothWritesAreSuppressed(t *testing.T) {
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
	if current, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); !current || err != nil {
		t.Fatalf("revocation did not fall back to a notice on its proof: %v", err)
	}
	current, err := repo.GetInstanceByID(proof.InstanceID.String())
	if err != nil || current.Connected {
		t.Fatalf("failed intent capture rolled back the proof's offline state: %v", err)
	}
	var proofCount int64
	if err := qrHistoryScope(db.Model(&instance_model.QRHistoryRevocation{}), &proof).Count(&proofCount).Error; err != nil || proofCount != 1 {
		t.Fatalf("failed intent capture rolled back the revocation proof: %v", err)
	}
	notice, err := NewInstanceRepository(db).ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || notice == nil || notice.OnConnect == nil || !*notice.OnConnect {
		t.Fatalf("a new worker could not recover the fallback notice: %v", err)
	}
}

func TestQRLogoutIntentCommitsProofAndNoticeTogether(t *testing.T) {
	t.Run("notice rejected rolls back the revocation", func(t *testing.T) { checkAtomicProofNotice(t, false) })
	t.Run("no pending update required after insert", func(t *testing.T) { checkAtomicProofNotice(t, true) })
}

func TestQRLogoutOutboxSchedulesAtomicallyWhenPendingFormIsRejected(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	if err := db.Exec(`ALTER TABLE qr_history_revocations ADD CONSTRAINT reject_test_pending_notice
		CHECK (notification_pending_at IS NULL) NOT VALID`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("ALTER TABLE qr_history_revocations DROP CONSTRAINT reject_test_pending_notice").Error; err != nil {
			t.Error(err)
		}
	})
	block := db.Begin()
	defer block.Rollback()
	if err := block.Exec("LOCK TABLE qr_logout_intents IN ACCESS EXCLUSIVE MODE").Error; err != nil {
		t.Fatal(err)
	}
	repo := NewInstanceRepository(db)
	if changed, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); !changed || err != nil {
		t.Fatalf("the callback did not use the available atomic scheduled form: %v", err)
	}
	notice, err := repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || notice == nil || notice.OnConnect == nil || !*notice.OnConnect || notice.IntentMetadataPending {
		t.Fatalf("an atomic scheduled notice was not available: %v", err)
	}
}

func TestQRLogoutOutboxSchedulesAtomicallyWhenPendingInsertStalls(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	if err := db.Exec(`CREATE FUNCTION stall_test_pending_insert() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(1); RETURN NEW; END $$;
		CREATE TRIGGER stall_test_pending_insert BEFORE INSERT ON qr_history_revocations
		FOR EACH ROW WHEN (NEW.notification_pending_at IS NOT NULL) EXECUTE FUNCTION stall_test_pending_insert();
		CREATE FUNCTION delay_test_scheduled_insert() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(0.10); RETURN NEW; END $$;
		CREATE TRIGGER delay_test_scheduled_insert BEFORE INSERT ON qr_history_revocations
		FOR EACH ROW WHEN (NEW.notification_due_at IS NOT NULL) EXECUTE FUNCTION delay_test_scheduled_insert()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec(`DROP TRIGGER stall_test_pending_insert ON qr_history_revocations; DROP FUNCTION stall_test_pending_insert();
			DROP TRIGGER delay_test_scheduled_insert ON qr_history_revocations; DROP FUNCTION delay_test_scheduled_insert()`).Error; err != nil {
			t.Error(err)
		}
	})
	block := db.Begin()
	defer block.Rollback()
	if err := block.Exec("LOCK TABLE qr_logout_intents IN SHARE MODE").Error; err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 450*time.Millisecond)
	defer cancel()
	repo := NewInstanceRepository(db)
	if changed, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); !changed || err != nil {
		t.Fatalf("a stalled pending insert prevented the scheduled fallback: %v", err)
	}
	notice, err := repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || notice == nil {
		t.Fatalf("the scheduled fallback did not commit a recoverable notice: %v", err)
	}
}

func TestQRLogoutOutboxRejectsUnclaimablePendingNotice(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	if err := db.Exec(`CREATE FUNCTION hide_test_pending_notice() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN NEW.notification_due_at := 'infinity'; RETURN NEW; END $$;
		CREATE TRIGGER hide_test_pending_notice BEFORE INSERT ON qr_history_revocations
		FOR EACH ROW WHEN (NEW.notification_pending_at IS NOT NULL) EXECUTE FUNCTION hide_test_pending_notice()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec(`DROP TRIGGER hide_test_pending_notice ON qr_history_revocations;
			DROP FUNCTION hide_test_pending_notice()`).Error; err != nil {
			t.Error(err)
		}
	})
	block := db.Begin()
	defer block.Rollback()
	if err := block.Exec("LOCK TABLE qr_logout_intents IN SHARE MODE").Error; err != nil {
		t.Fatal(err)
	}
	repo := NewInstanceRepository(db)
	if changed, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); !changed || err != nil {
		t.Fatalf("the scheduled fallback could not retain the proof and notice: %v", err)
	}
	if notice, err := repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute); err != nil || notice == nil {
		t.Fatalf("the transaction accepted a notice a worker could not claim: %v", err)
	}
}

func TestQRLogoutOutboxWaitsForBriefIndexMaintenanceOnFreshProof(t *testing.T) {
	t.Run("share", func(t *testing.T) { checkQRLogoutOutboxWaitsForMaintenance(t, "SHARE") })
	t.Run("access exclusive", func(t *testing.T) { checkQRLogoutOutboxWaitsForMaintenance(t, "ACCESS EXCLUSIVE") })
}

func checkQRLogoutOutboxWaitsForMaintenance(t *testing.T, lockMode string) {
	t.Helper()
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	maintenance := db.Begin()
	if err := maintenance.Exec("LOCK TABLE qr_history_revocations IN " + lockMode + " MODE").Error; err != nil {
		maintenance.Rollback()
		t.Fatal(err)
	}
	released := make(chan error, 1)
	time.AfterFunc(100*time.Millisecond, func() { released <- maintenance.Commit().Error })
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	repo := NewInstanceRepository(db)
	changed, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut")
	if releaseErr := <-released; releaseErr != nil {
		t.Fatal(releaseErr)
	}
	if !changed || err != nil {
		t.Fatalf("brief index maintenance prevented a fresh revocation: %v", err)
	}
	notice, err := repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || notice == nil {
		t.Fatalf("the proof commit did not retain a notice: %v", err)
	}
}

func TestQRLogoutOutboxStagesExistingProofDuringIndexMaintenance(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	repo := NewInstanceRepository(db)
	initial := proof
	initial.NotifyLogout = false
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), initial, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	maintenance := db.Begin()
	defer maintenance.Rollback()
	if err := maintenance.Exec("LOCK TABLE qr_history_revocations IN SHARE MODE").Error; err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); err != nil {
		t.Fatalf("index maintenance blocked an intent that did not need a proof write: %v", err)
	}
	var retained int64
	if err := qrHistoryScope(db.Table(qrLogoutIntentTableName), &proof).Count(&retained).Error; err != nil || retained != 1 {
		t.Fatalf("the intent was not staged during index maintenance: %v", err)
	}
}

func checkAtomicProofNotice(t *testing.T, stall bool) {
	t.Helper()
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	rejectQRLogoutIntentSchedule(t, db)
	create := `ALTER TABLE qr_history_revocations ADD CONSTRAINT reject_test_pending_notice
		CHECK (notification_pending_at IS NULL) NOT VALID`
	cleanup := "ALTER TABLE qr_history_revocations DROP CONSTRAINT reject_test_pending_notice"
	if stall {
		create = `CREATE FUNCTION stall_test_pending_notice() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN PERFORM pg_sleep(1); RETURN NEW; END $$;
			CREATE TRIGGER stall_test_pending_notice BEFORE UPDATE OF notification_pending_at ON qr_history_revocations
			FOR EACH ROW WHEN (NEW.notification_pending_at IS NOT NULL) EXECUTE FUNCTION stall_test_pending_notice()`
		cleanup = "DROP TRIGGER stall_test_pending_notice ON qr_history_revocations; DROP FUNCTION stall_test_pending_notice()"
	}
	if err := db.Exec(create).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec(cleanup).Error; err != nil {
			t.Error(err)
		}
	})
	// Force the proof-row outbox by preventing a separate intent write.
	block := db.Begin()
	defer block.Rollback()
	if err := block.Exec("LOCK TABLE qr_logout_intents IN SHARE MODE").Error; err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	repo := NewInstanceRepository(db)
	changed, recordErr := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut")
	if changed != stall || (recordErr == nil) != stall || ctx.Err() != nil {
		t.Fatalf("unexpected revocation result: changed=%t, err=%v", changed, recordErr)
	}
	instance, err := repo.GetInstanceByID(proof.InstanceID.String())
	if err != nil || instance.Connected == stall {
		t.Fatalf("the instance status did not follow the revocation transaction: %v", err)
	}
	notice, err := repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || (notice != nil) != stall {
		t.Fatalf("the notice did not follow the revocation transaction: %v", err)
	}
	if !stall {
		exists, err := qrHistoryRevocationExists(db, proof)
		if err != nil || exists {
			t.Fatalf("a rejected notice left a proof without its outbox: %v", err)
		}
	}
}

func TestQRLogoutNotificationSkipsPendingNoticeWhenLeaseIsSuppressed(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	owner := "intent-test-" + uuid.NewString()
	pending := insertQRLogoutIntentFixture(t, db, owner)
	pending.NotifyLogout = false
	healthy := insertQRLogoutIntentFixture(t, db, owner)
	repo := NewInstanceRepository(db)
	for _, proof := range []instance_model.QRHistoryRevocation{pending, healthy} {
		if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Exec(`UPDATE qr_history_revocations SET notification_pending_at = statement_timestamp() - interval '1 minute'
		WHERE instance_id = ?`, pending.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`CREATE FUNCTION suppress_test_pending_lease() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RETURN NULL; END $$;
		CREATE TRIGGER suppress_test_pending_lease BEFORE UPDATE OF notification_due_at ON qr_history_revocations
		FOR EACH ROW WHEN (OLD.notification_pending_at IS NOT NULL AND NEW.notification_due_at IS NOT NULL)
		EXECUTE FUNCTION suppress_test_pending_lease()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("DROP TRIGGER suppress_test_pending_lease ON qr_history_revocations; DROP FUNCTION suppress_test_pending_lease()").Error; err != nil {
			t.Error(err)
		}
	})
	notice, err := repo.ClaimQRLogoutNotification(t.Context(), owner, time.Minute)
	if err != nil || notice == nil || notice.InstanceID != healthy.InstanceID {
		t.Fatalf("the unleaseable notice blocked a healthy notice: %v", err)
	}
	var postponed bool
	if err := db.Raw(`SELECT notification_pending_at > statement_timestamp() AND notification_claim_id IS NULL
		FROM qr_history_revocations WHERE instance_id = ?`, pending.InstanceID).Scan(&postponed).Error; err != nil || !postponed {
		t.Fatalf("the unleaseable notice was not deferred: %v", err)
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
			if promoted, err := repo.PromoteQRLogoutIntent(ctx, owner, &QRLogoutIntentCursor{}); err != nil || !promoted {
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
	if promoted, err := repo.PromoteQRLogoutIntent(t.Context(), proof.ClientName, &QRLogoutIntentCursor{}); !promoted || !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("a suppressed delete falsely completed the stale intent: %v", err)
	}
	if promoted, err := repo.PromoteQRLogoutIntent(t.Context(), proof.ClientName, &QRLogoutIntentCursor{}); err != nil || promoted {
		t.Fatalf("a suppressed delete kept the same intent immediately eligible: %v", err)
	}
}

func TestQRLogoutIntentCapturesASilentlySuppressedSchedule(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	if err := db.Exec(`CREATE FUNCTION suppress_test_schedule() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
		CREATE TRIGGER suppress_test_schedule BEFORE UPDATE OF notification_due_at ON qr_history_revocations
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
	if promoted, err := repo.PromoteQRLogoutIntent(t.Context(), owner, &QRLogoutIntentCursor{}); !promoted || !errors.Is(err, gorm.ErrRecordNotFound) {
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
	if current, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); !current || err != nil {
		t.Fatalf("revocation did not use the durable proof when intent storage was unlogged: %v", err)
	}
	notice, err := NewInstanceRepository(db).ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || notice == nil || notice.OnConnect == nil || !*notice.OnConnect {
		t.Fatalf("the notice was lost when the intent table was unlogged: %v", err)
	}
}

func TestQRLogoutOutboxRechecksIntentDurabilityUnderTableLock(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	converted := false
	if err := db.Callback().Raw().Before("gorm:raw").Register("test:convert_before_intent_table_lock", func(tx *gorm.DB) {
		if converted || tx.Statement.SQL.String() != "LOCK TABLE qr_logout_intents IN ROW EXCLUSIVE MODE NOWAIT" {
			return
		}
		converted = true
		if err := db.Exec("ALTER TABLE qr_logout_intents SET UNLOGGED").Error; err != nil {
			tx.AddError(err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("ALTER TABLE qr_logout_intents SET LOGGED").Error; err != nil {
			t.Error(err)
		}
	})
	repo := NewInstanceRepository(db)
	if changed, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); !converted || !changed || err != nil {
		t.Fatalf("the callback did not fall back to the logged proof outbox: %v", err)
	}
	notice, err := repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || notice == nil {
		t.Fatalf("an unlogged intent was the only copy of the notice: %v", err)
	}
}

func TestQRLogoutOutboxRejectsUnloggedProofStorage(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	repo := NewInstanceRepository(db)
	proof.NotifyLogout = false
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("UPDATE qr_history_revocations SET notification_due_at = statement_timestamp(), on_connect = ? WHERE instance_id = ?",
		proof.OnConnect, proof.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	if scheduled, err := repo.HasScheduledQRLogoutNotification(t.Context(), proof); err != nil || !scheduled {
		t.Fatalf("the logged notice was not ready for handoff: %v", err)
	}
	if err := db.Exec("ALTER TABLE qr_history_revocations SET UNLOGGED").Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("ALTER TABLE qr_history_revocations SET LOGGED").Error; err != nil {
			t.Error(err)
		}
	})
	if err := repo.CheckQRHistoryRevocations(t.Context()); !errors.Is(err, ErrQRHistoryRevocationSchema) {
		t.Fatalf("cutover accepted an unlogged proof outbox: %v", err)
	}
	if scheduled, err := repo.HasScheduledQRLogoutNotification(t.Context(), proof); err != nil || scheduled {
		t.Fatalf("an unlogged notice incorrectly acknowledged its auth copy: %v", err)
	}
	if changed, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); changed || !errors.Is(err, ErrQRHistoryRevocationSchema) {
		t.Fatalf("callback reported a durable revocation on an unlogged table: changed=%t, err=%v", changed, err)
	}
	instance, err := repo.GetInstanceByID(proof.InstanceID.String())
	if err != nil {
		t.Fatal(err)
	}
	if err := checkQRHistoryNotRevoked(db, instance, false); !errors.Is(err, ErrQRHistoryRevoked) {
		t.Fatalf("restoring a session ignored its stored revocation: %v", err)
	}
	unrecorded := insertQRLogoutIntentFixture(t, db, proof.ClientName)
	instance, err = repo.GetInstanceByID(unrecorded.InstanceID.String())
	if err != nil {
		t.Fatal(err)
	}
	if err := checkQRHistoryNotRevoked(db, instance, false); !errors.Is(err, ErrQRHistoryRevocationSchema) {
		t.Fatalf("an unlogged ledger without a matching proof allowed restore: %v", err)
	}
}

func TestQRLogoutOutboxPromotionRechecksLoggedStorageUnderTableLock(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	rejectQRLogoutIntentSchedule(t, db)
	if _, err := NewInstanceRepository(db).RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	converted := false
	if err := db.Callback().Raw().Before("gorm:raw").Register("test:convert_before_proof_table_lock", func(tx *gorm.DB) {
		if converted || tx.Statement.SQL.String() != "LOCK TABLE qr_history_revocations IN ROW EXCLUSIVE MODE NOWAIT" {
			return
		}
		converted = true
		if err := db.Exec("ALTER TABLE qr_history_revocations SET UNLOGGED").Error; err != nil {
			tx.AddError(err)
		}
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("ALTER TABLE qr_history_revocations SET LOGGED").Error; err != nil {
			t.Error(err)
		}
	})
	_, err := tryPromoteQRLogoutIntent(db.WithContext(t.Context()), proof, true)
	if !converted || !errors.Is(err, ErrQRHistoryRevocationSchema) {
		t.Fatalf("promotion did not detect the unlogged table under the write lock: %v", err)
	}
	var retained int64
	if err := qrHistoryScope(db.Table(qrLogoutIntentTableName), &proof).Count(&retained).Error; err != nil || retained != 1 {
		t.Fatalf("promotion discarded the logged intent: %v", err)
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

func TestQRLogoutIntentSuppliesKnownMetadataBeforeRelay(t *testing.T) {
	t.Run("during claim", func(t *testing.T) { checkQRLogoutIntentSuppliesMetadata(t, false) })
	t.Run("after claim", func(t *testing.T) { checkQRLogoutIntentSuppliesMetadata(t, true) })
}

func TestQRLogoutIntentLookupFailureDoesNotBlockOtherClaims(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	owner := "intent-test-" + uuid.NewString()
	unknown := insertQRLogoutIntentFixture(t, db, owner)
	unknown.OnConnect = nil
	known := insertQRLogoutIntentFixture(t, db, owner)
	repo := NewInstanceRepository(db)
	for _, proof := range []instance_model.QRHistoryRevocation{unknown, known} {
		if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Exec("UPDATE qr_history_revocations SET notification_due_at = statement_timestamp() - interval '1 minute' WHERE instance_id = ?", unknown.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	block := db.Begin()
	defer block.Rollback()
	if err := block.Exec("LOCK TABLE qr_logout_intents IN ACCESS EXCLUSIVE MODE").Error; err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 800*time.Millisecond)
	defer cancel()
	first, err := repo.ClaimQRLogoutNotification(ctx, owner, time.Minute)
	if err != nil || first == nil || first.InstanceID != unknown.InstanceID {
		t.Fatalf("metadata lookup exhausted the claim before it could advance its lease: %v", err)
	}
	read, stop := context.WithTimeout(t.Context(), 150*time.Millisecond)
	err = repo.WithQRLogoutAssignment(read, first, func(*instance_model.Instance, *bool) error {
		return errors.New("the notice was authorized with unresolved metadata")
	})
	stop()
	if !errors.Is(err, ErrQRLogoutMetadataBusy) {
		t.Fatalf("the metadata lookup did not report the table lock: %v", err)
	}
	if err := repo.RetryQRLogoutNotification(ctx, first); err != nil {
		t.Fatal(err)
	}
	next, err := repo.ClaimQRLogoutNotification(ctx, owner, time.Minute)
	if err != nil || next == nil || next.InstanceID != known.InstanceID {
		t.Fatalf("the delayed first notice kept the later notice from claiming: %v", err)
	}
}

func TestQRLogoutIntentRetiresACompletedNoticeWithoutUpdatingIt(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	rejectQRLogoutIntentSchedule(t, db)
	repo := NewInstanceRepository(db)
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("UPDATE qr_history_revocations SET notification_completed_at = statement_timestamp() WHERE instance_id = ?", proof.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`CREATE FUNCTION reject_test_completed_update() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'fixture completed notification metadata update rejected'; END $$;
		CREATE TRIGGER reject_test_completed_update BEFORE UPDATE OF on_connect ON qr_history_revocations
		FOR EACH ROW WHEN (OLD.notification_completed_at IS NOT NULL) EXECUTE FUNCTION reject_test_completed_update()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("DROP TRIGGER reject_test_completed_update ON qr_history_revocations; DROP FUNCTION reject_test_completed_update()").Error; err != nil {
			t.Error(err)
		}
	})
	if progressed, err := repo.PromoteQRLogoutIntent(t.Context(), proof.ClientName, &QRLogoutIntentCursor{}); !progressed || err != nil {
		t.Fatalf("retiring an intent retried a completed notification: %v", err)
	}
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
		t.Fatalf("recording a repeated revocation retried a completed notice: %v", err)
	}
	var remaining int64
	if err := qrHistoryScope(db.Table(qrLogoutIntentTableName), &proof).Count(&remaining).Error; err != nil || remaining != 0 {
		t.Fatalf("the completed notification still has a pending intent: %v", err)
	}
}

func TestQRLogoutIntentPreflightRejectsIncludedFingerprint(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	fixture := db.Begin()
	defer fixture.Rollback()
	if err := fixture.Exec(`ALTER TABLE qr_logout_intents DROP CONSTRAINT qr_logout_intents_pkey,
		ADD PRIMARY KEY (instance_id, auth_store_id, auth_generation, jid, client_name) INCLUDE (credential_fingerprint)`).Error; err != nil {
		t.Fatal(err)
	}
	if err := checkQRLogoutIntents(fixture); !errors.Is(err, ErrQRLogoutIntentSchema) {
		t.Fatalf("preflight accepted an included column in place of a key column: %v", err)
	}
}

func TestQRLogoutIntentSchedulesNewRowsIndependentlyOfDefaults(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	rejectQRLogoutIntentSchedule(t, db)
	if err := db.Exec(`ALTER TABLE qr_logout_intents ALTER COLUMN retry_at SET DEFAULT 'infinity',
		ALTER COLUMN created_at SET DEFAULT 'infinity'`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec(`ALTER TABLE qr_logout_intents ALTER COLUMN retry_at SET DEFAULT statement_timestamp(),
			ALTER COLUMN created_at SET DEFAULT statement_timestamp()`).Error; err != nil {
			t.Error(err)
		}
	})
	repo := NewInstanceRepository(db)
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	var eligible bool
	if err := db.Raw(`SELECT created_at = retry_at AND retry_at <= statement_timestamp()
		FROM qr_logout_intents WHERE instance_id = ?`, proof.InstanceID).Scan(&eligible).Error; err != nil || !eligible {
		t.Fatalf("the committed intent inherited an ineligible timestamp: %v", err)
	}
	if promoted, err := repo.PromoteQRLogoutIntent(t.Context(), proof.ClientName, &QRLogoutIntentCursor{}); !promoted || err != nil {
		t.Fatalf("the relay did not find the new intent: %v", err)
	}
}

func TestQRLogoutIntentFreshProofIgnoresLegacyDeliveryDefaults(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	if err := db.Exec(`ALTER TABLE qr_history_revocations ALTER COLUMN on_connect SET DEFAULT false,
		ALTER COLUMN notification_due_at SET DEFAULT 'infinity',
		ALTER COLUMN notification_completed_at SET DEFAULT statement_timestamp()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec(`ALTER TABLE qr_history_revocations ALTER COLUMN on_connect DROP DEFAULT,
			ALTER COLUMN notification_due_at DROP DEFAULT, ALTER COLUMN notification_completed_at DROP DEFAULT`).Error; err != nil {
			t.Error(err)
		}
	})
	repo := NewInstanceRepository(db)
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	notice, err := repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || notice == nil || notice.OnConnect == nil || !*notice.OnConnect {
		t.Fatalf("legacy defaults replaced the metadata or hid the new delivery: %v", err)
	}
}

func checkQRLogoutIntentSuppliesMetadata(t *testing.T, claimFirst bool) {
	t.Helper()
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	legacy := proof
	legacy.OnConnect = nil
	repo := NewInstanceRepository(db)
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), legacy, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	var notice *instance_model.QRLogoutNotification
	if claimFirst {
		var err error
		notice, err = repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
		if err != nil || notice == nil || notice.OnConnect != nil {
			t.Fatalf("the test did not claim the legacy payload first: %v", err)
		}
	}
	block := db.Begin()
	defer block.Rollback()
	if err := block.Exec("SELECT instance_id FROM qr_history_revocations WHERE instance_id = ? FOR UPDATE", proof.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
		t.Fatalf("the queued notice did not allow durable fallback metadata: %v", err)
	}
	if err := block.Commit().Error; err != nil {
		t.Fatal(err)
	}
	if !claimFirst {
		var err error
		notice, err = repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
		if err != nil || notice == nil {
			t.Fatalf("could not claim the legacy payload: %v", err)
		}
	}
	if err := repo.WithQRLogoutAssignment(t.Context(), notice, func(_ *instance_model.Instance, onConnect *bool) error {
		if onConnect == nil || !*onConnect {
			return errors.New("delivery was authorized without the metadata saved by the callback")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestQRLogoutIntentSurvivesSchedulingStatementTimeout(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	repo := NewInstanceRepository(db)
	initial := proof
	initial.NotifyLogout = false
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), initial, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`CREATE FUNCTION stall_test_schedule() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(2); RETURN NEW; END $$;
		CREATE TRIGGER stall_test_schedule BEFORE UPDATE OF notification_due_at ON qr_history_revocations
		FOR EACH ROW WHEN (NEW.notification_due_at IS NOT NULL) EXECUTE FUNCTION stall_test_schedule()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("DROP TRIGGER stall_test_schedule ON qr_history_revocations; DROP FUNCTION stall_test_schedule()").Error; err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); err != nil {
		t.Fatalf("the scheduling statement exhausted the whole transaction: %v", err)
	}
	var saved int64
	if err := qrHistoryScope(db.Table(qrLogoutIntentTableName), &proof).Count(&saved).Error; err != nil || saved != 1 {
		t.Fatalf("the canceled statement lost the durable intent: %v", err)
	}
}

func TestQRLogoutIntentSurvivesAStalledFreshSchedule(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	if err := db.Exec(`CREATE FUNCTION stall_test_fresh_schedule() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(2); RETURN NEW; END $$;
		CREATE TRIGGER stall_test_fresh_insert BEFORE INSERT ON qr_history_revocations
		FOR EACH ROW WHEN (NEW.notification_due_at IS NOT NULL) EXECUTE FUNCTION stall_test_fresh_schedule();
		CREATE TRIGGER stall_test_fresh_update BEFORE UPDATE OF notification_due_at ON qr_history_revocations
		FOR EACH ROW EXECUTE FUNCTION stall_test_fresh_schedule()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec(`DROP TRIGGER stall_test_fresh_insert ON qr_history_revocations;
			DROP TRIGGER stall_test_fresh_update ON qr_history_revocations; DROP FUNCTION stall_test_fresh_schedule()`).Error; err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	repo := NewInstanceRepository(db)
	if current, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); !current || err != nil {
		t.Fatalf("fresh scheduling used the deadline for the durable intent: %v", err)
	}
	var waiting bool
	if err := db.Raw(`SELECT notification_due_at IS NULL AND EXISTS (
		SELECT FROM qr_logout_intents WHERE instance_id = ? AND on_connect IS TRUE)
		FROM qr_history_revocations WHERE instance_id = ?`, proof.InstanceID, proof.InstanceID).Scan(&waiting).Error; err != nil || !waiting {
		t.Fatalf("a stalled fresh schedule left no recoverable intent: %v", err)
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
	var cursor QRLogoutIntentCursor
	if progressed, err := repo.PromoteQRLogoutIntent(ctx, owner, &cursor); !progressed || err == nil || ctx.Err() != nil {
		t.Fatalf("the slow handoff used the worker's entire deadline: %v", err)
	}
	if progressed, err := repo.PromoteQRLogoutIntent(ctx, owner, &cursor); !progressed || err != nil {
		t.Fatalf("the next intent was blocked by the slow handoff: %v", err)
	}
	notice, err := repo.ClaimQRLogoutNotification(ctx, owner, time.Minute)
	if err != nil || notice == nil || notice.InstanceID != ready.InstanceID {
		t.Fatalf("the worker did not offer the healthy intent: %v", err)
	}
}

func TestQRLogoutIntentAllowsABoundedSlowHandoff(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	rejectQRLogoutIntentSchedule(t, db)
	repo := NewInstanceRepository(db)
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`CREATE FUNCTION delay_test_handoff() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(0.6); RETURN NEW; END $$;
		CREATE TRIGGER delay_test_handoff BEFORE UPDATE OF notification_due_at ON qr_history_revocations
		FOR EACH ROW EXECUTE FUNCTION delay_test_handoff()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("DROP TRIGGER delay_test_handoff ON qr_history_revocations; DROP FUNCTION delay_test_handoff()").Error; err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if progressed, err := repo.PromoteQRLogoutIntent(ctx, proof.ClientName, &QRLogoutIntentCursor{}); !progressed || err != nil {
		t.Fatalf("a 600 ms handoff was canceled even with two seconds available: %v", err)
	}
	notice, err := repo.ClaimQRLogoutNotification(ctx, proof.ClientName, time.Minute)
	if err != nil || notice == nil || notice.InstanceID != proof.InstanceID {
		t.Fatalf("the bounded handoff did not schedule a delivery: %v", err)
	}
}

func TestQRLogoutIntentLetsASlowHandoffFinishOnRetry(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	rejectQRLogoutIntentSchedule(t, db)
	repo := NewInstanceRepository(db)
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`CREATE FUNCTION slow_test_retry_handoff() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(3); RETURN NEW; END $$;
		CREATE TRIGGER slow_test_retry_handoff BEFORE UPDATE OF on_connect ON qr_history_revocations
		FOR EACH ROW EXECUTE FUNCTION slow_test_retry_handoff();
		CREATE FUNCTION delay_test_retry_timestamp() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(0.7); RETURN NEW; END $$;
		CREATE TRIGGER delay_test_retry_timestamp BEFORE UPDATE OF retry_at ON qr_logout_intents
		FOR EACH ROW EXECUTE FUNCTION delay_test_retry_timestamp()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec(`DROP TRIGGER slow_test_retry_handoff ON qr_history_revocations; DROP FUNCTION slow_test_retry_handoff();
			DROP TRIGGER delay_test_retry_timestamp ON qr_logout_intents; DROP FUNCTION delay_test_retry_timestamp()`).Error; err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	if advanced, err := repo.PromoteQRLogoutIntent(ctx, proof.ClientName, &QRLogoutIntentCursor{}); !advanced || err == nil {
		cancel()
		t.Fatalf("the first handoff did not defer the slow write: %v", err)
	}
	cancel()
	if err := db.Exec("UPDATE qr_logout_intents SET retry_at = statement_timestamp() WHERE instance_id = ?", proof.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	retry, stop := context.WithTimeout(t.Context(), 12*time.Second)
	defer stop()
	if advanced, err := repo.PromoteQRLogoutIntent(retry, proof.ClientName, &QRLogoutIntentCursor{}); !advanced || err != nil {
		t.Fatalf("a valid slow handoff was canceled again on retry: %v", err)
	}
	notice, err := repo.ClaimQRLogoutNotification(retry, proof.ClientName, time.Minute)
	if err != nil || notice == nil || notice.OnConnect == nil || !*notice.OnConnect {
		t.Fatalf("the retried handoff did not publish the original metadata: %v", err)
	}
}

func TestQRLogoutIntentCanRetryWhenBackoffWasNotSaved(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	rejectQRLogoutIntentSchedule(t, db)
	repo := NewInstanceRepository(db)
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	// The previous attempt could not update retry_at. Only time has advanced.
	if err := db.Exec(`UPDATE qr_logout_intents SET created_at = statement_timestamp() - interval '6 seconds',
		retry_at = statement_timestamp() - interval '6 seconds' WHERE instance_id = ?`, proof.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`CREATE FUNCTION delay_test_unsaved_backoff() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(2.2); RETURN NEW; END $$;
		CREATE TRIGGER delay_test_unsaved_backoff BEFORE UPDATE OF retry_at ON qr_logout_intents
		FOR EACH ROW EXECUTE FUNCTION delay_test_unsaved_backoff();
		CREATE TRIGGER delay_test_aged_handoff BEFORE UPDATE OF on_connect ON qr_history_revocations
		FOR EACH ROW EXECUTE FUNCTION delay_test_unsaved_backoff()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec(`DROP TRIGGER delay_test_unsaved_backoff ON qr_logout_intents;
			DROP TRIGGER delay_test_aged_handoff ON qr_history_revocations; DROP FUNCTION delay_test_unsaved_backoff()`).Error; err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	if advanced, err := repo.PromoteQRLogoutIntent(ctx, proof.ClientName, &QRLogoutIntentCursor{}); !advanced || err != nil {
		t.Fatalf("the aged intent needed a saved backoff to finish a slow handoff: %v", err)
	}
}

func TestQRLogoutIntentCommitsASlowRevocationProofOnlyOnce(t *testing.T) {
	t.Run("fast intent", func(t *testing.T) { checkSlowRevocationProof(t, false) })
	t.Run("slow intent", func(t *testing.T) { checkSlowRevocationProof(t, true) })
}

func checkSlowRevocationProof(t *testing.T, slowIntent bool) {
	t.Helper()
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	if slowIntent {
		if err := db.Exec(`CREATE FUNCTION delay_test_intent_before_slow_proof() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN PERFORM pg_sleep(0.05); RETURN NEW; END $$;
			CREATE TRIGGER delay_test_intent_before_slow_proof BEFORE INSERT ON qr_logout_intents
			FOR EACH ROW EXECUTE FUNCTION delay_test_intent_before_slow_proof()`).Error; err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := db.Exec("DROP TRIGGER delay_test_intent_before_slow_proof ON qr_logout_intents; DROP FUNCTION delay_test_intent_before_slow_proof()").Error; err != nil {
				t.Error(err)
			}
		})
	}
	if err := db.Exec(`CREATE FUNCTION delay_test_proof_creation() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(1.87); RETURN NEW; END $$;
		CREATE TRIGGER delay_test_proof_creation BEFORE INSERT ON qr_history_revocations
		FOR EACH ROW EXECUTE FUNCTION delay_test_proof_creation()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("DROP TRIGGER delay_test_proof_creation ON qr_history_revocations; DROP FUNCTION delay_test_proof_creation()").Error; err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	repo := NewInstanceRepository(db)
	if current, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); !current || ctx.Err() != nil {
		t.Fatalf("the attempt to schedule delivery used the revocation proof deadline: %v", err)
	}
	var retained int64
	if err := qrHistoryScope(db.Model(&instance_model.QRHistoryRevocation{}), &proof).Count(&retained).Error; err != nil || retained != 1 {
		t.Fatalf("the revocation proof did not commit: %v", err)
	}
	notice, err := repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err == nil && notice == nil {
		if promoted, err := repo.PromoteQRLogoutIntent(t.Context(), proof.ClientName, &QRLogoutIntentCursor{}); err != nil || !promoted {
			t.Fatalf("the proof commit did not preserve the notice for the relay: %v", err)
		}
		notice, err = repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	}
	if err != nil || notice == nil || notice.OnConnect == nil || !*notice.OnConnect {
		t.Fatalf("the committed proof lost the notice when the callback had little time left: %v", err)
	}
}

func TestQRLogoutIntentBudgetsTheWholeRelayTransfer(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	rejectQRLogoutIntentSchedule(t, db)
	repo := NewInstanceRepository(db)
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("UPDATE qr_logout_intents SET retry_at = statement_timestamp() WHERE instance_id = ?", proof.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`CREATE FUNCTION delay_test_relay_transfer() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(1.6); IF TG_OP = 'DELETE' THEN RETURN OLD; END IF; RETURN NEW; END $$;
		CREATE TRIGGER delay_test_relay_update BEFORE UPDATE OF on_connect ON qr_history_revocations
		FOR EACH ROW EXECUTE FUNCTION delay_test_relay_transfer();
		CREATE TRIGGER delay_test_relay_removal BEFORE DELETE ON qr_logout_intents
		FOR EACH ROW EXECUTE FUNCTION delay_test_relay_transfer()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec(`DROP TRIGGER delay_test_relay_update ON qr_history_revocations;
			DROP TRIGGER delay_test_relay_removal ON qr_logout_intents; DROP FUNCTION delay_test_relay_transfer()`).Error; err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if promoted, err := repo.PromoteQRLogoutIntent(ctx, proof.ClientName, &QRLogoutIntentCursor{}); !promoted || err == nil || ctx.Err() != nil {
		t.Fatalf("the combined delay consumed the time to postpone the intent: %v", err)
	}
	var postponed bool
	if err := db.Raw(`SELECT retry_at > statement_timestamp() FROM qr_logout_intents WHERE instance_id = ?`, proof.InstanceID).Scan(&postponed).Error; err != nil || !postponed {
		t.Fatalf("the failed transfer did not persist its backoff: %v", err)
	}
}

func TestQRLogoutIntentPreservesRevocationWhenFallbackStalls(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	rejectQRLogoutIntentSchedule(t, db)
	if err := db.Exec(`CREATE FUNCTION stall_test_intent_insert() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(2); RETURN NEW; END $$;
		CREATE TRIGGER stall_test_intent_insert BEFORE INSERT ON qr_logout_intents
		FOR EACH ROW EXECUTE FUNCTION stall_test_intent_insert()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("DROP TRIGGER stall_test_intent_insert ON qr_logout_intents; DROP FUNCTION stall_test_intent_insert()").Error; err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	repo := NewInstanceRepository(db)
	if current, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); !current || err != nil || ctx.Err() != nil {
		t.Fatalf("the stalled fallback consumed the revocation transaction: %v", err)
	}
	instance, err := repo.GetInstanceByID(proof.InstanceID.String())
	if err != nil || instance.Connected {
		t.Fatalf("the fallback timeout did not preserve the offline state: %v", err)
	}
	var saved int64
	if err := qrHistoryScope(db.Model(&instance_model.QRHistoryRevocation{}), &proof).Count(&saved).Error; err != nil || saved != 1 {
		t.Fatalf("the fallback timeout did not preserve the revocation proof: %v", err)
	}
	notice, err := NewInstanceRepository(db).ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || notice == nil {
		t.Fatalf("the fallback timeout did not preserve the pending notice: %v", err)
	}
}

func TestQRLogoutIntentUsesTheAvailableCallbackBudget(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	repo := NewInstanceRepository(db)
	initial := proof
	initial.NotifyLogout = false
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), initial, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`CREATE FUNCTION delay_test_intent_write() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(0.7); RETURN NEW; END $$;
		CREATE TRIGGER delay_test_direct_schedule BEFORE UPDATE OF notification_due_at ON qr_history_revocations
		FOR EACH ROW WHEN (NEW.notification_due_at IS NOT NULL) EXECUTE FUNCTION delay_test_intent_write();
		CREATE TRIGGER delay_test_fallback_write BEFORE INSERT ON qr_logout_intents
		FOR EACH ROW EXECUTE FUNCTION delay_test_intent_write()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec(`DROP TRIGGER delay_test_direct_schedule ON qr_history_revocations;
			DROP TRIGGER delay_test_fallback_write ON qr_logout_intents; DROP FUNCTION delay_test_intent_write()`).Error; err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	if _, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); err != nil {
		t.Fatalf("the fallback rejected a 700 ms write within the callback deadline: %v", err)
	}
	var retained int64
	if err := qrHistoryScope(db.Table(qrLogoutIntentTableName), &proof).Count(&retained).Error; err != nil || retained != 1 {
		t.Fatalf("the callback did not commit the recoverable intent: %v", err)
	}
}

func TestQRLogoutIntentReservesTimeToCommitTheRevocation(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	rejectQRLogoutIntentSchedule(t, db)
	if err := db.Exec(`CREATE FUNCTION delay_test_revocation_proof() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(0.47); RETURN NEW; END $$;
		CREATE TRIGGER delay_test_revocation_proof BEFORE INSERT ON qr_history_revocations
		FOR EACH ROW WHEN (NEW.notification_due_at IS NULL) EXECUTE FUNCTION delay_test_revocation_proof()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("DROP TRIGGER delay_test_revocation_proof ON qr_history_revocations; DROP FUNCTION delay_test_revocation_proof()").Error; err != nil {
			t.Error(err)
		}
	})
	// The proof can still commit. Another savepoint would spend the remaining time on the connection.
	intentLocked := false
	if err := db.Callback().Raw().Before("gorm:raw").Register("test:delay_second_savepoint", func(tx *gorm.DB) {
		statement := tx.Statement.SQL.String()
		if statement == "LOCK TABLE qr_logout_intents IN ROW EXCLUSIVE MODE NOWAIT" {
			intentLocked = true
		}
		if intentLocked && strings.HasPrefix(statement, "SAVEPOINT ") {
			<-tx.Statement.Context.Done()
		}
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 620*time.Millisecond)
	defer cancel()
	repo := NewInstanceRepository(db)
	if current, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); !current || err != nil || ctx.Err() != nil {
		t.Fatalf("the fallback used the time reserved to commit the revocation: %v", err)
	}
	var saved int64
	if err := qrHistoryScope(db.Model(&instance_model.QRHistoryRevocation{}), &proof).Count(&saved).Error; err != nil || saved != 1 {
		t.Fatalf("the proof was not committed: %v", err)
	}
	if err := qrHistoryScope(db.Table(qrLogoutIntentTableName), &proof).Count(&saved).Error; err != nil || saved != 1 {
		t.Fatalf("the callback skipped transfer without preserving the intent: %v", err)
	}
}

func TestQRLogoutIntentCommitsBeforeAttemptingTheTransfer(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	if err := db.Exec(`CREATE FUNCTION delay_test_commit_proof() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(0.5); RETURN NEW; END $$;
		CREATE TRIGGER delay_test_commit_proof BEFORE INSERT ON qr_history_revocations
		FOR EACH ROW EXECUTE FUNCTION delay_test_commit_proof()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("DROP TRIGGER delay_test_commit_proof ON qr_history_revocations; DROP FUNCTION delay_test_commit_proof()").Error; err != nil {
			t.Error(err)
		}
	})
	intentLocked := false
	if err := db.Callback().Raw().Before("gorm:raw").Register("test:delay_optional_transfer", func(tx *gorm.DB) {
		statement := tx.Statement.SQL.String()
		if statement == "LOCK TABLE qr_logout_intents IN ROW EXCLUSIVE MODE NOWAIT" {
			intentLocked = true
		}
		if intentLocked && strings.HasPrefix(statement, "SAVEPOINT ") {
			<-tx.Statement.Context.Done()
		}
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 820*time.Millisecond)
	defer cancel()
	repo := NewInstanceRepository(db)
	if current, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); !current || err != nil {
		t.Fatalf("the optional transfer rolled back proof and intent: %v", err)
	}
	var waiting bool
	if err := db.Raw(`SELECT notification_due_at IS NULL AND EXISTS (SELECT FROM qr_logout_intents WHERE instance_id = ?)
		FROM qr_history_revocations WHERE instance_id = ?`, proof.InstanceID, proof.InstanceID).Scan(&waiting).Error; err != nil || !waiting {
		t.Fatalf("the successful callback did not leave durable work after timeout: %v", err)
	}
}

func TestQRLogoutIntentLockDoesNotRepeatASlowProofInsert(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	if err := db.Exec(`CREATE FUNCTION delay_test_locked_intent_proof() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(1.75); RETURN NEW; END $$;
		CREATE TRIGGER delay_test_locked_intent_proof BEFORE INSERT ON qr_history_revocations
		FOR EACH ROW EXECUTE FUNCTION delay_test_locked_intent_proof()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("DROP TRIGGER delay_test_locked_intent_proof ON qr_history_revocations; DROP FUNCTION delay_test_locked_intent_proof()").Error; err != nil {
			t.Error(err)
		}
	})
	lock := db.Begin()
	defer lock.Rollback()
	if err := lock.Exec("LOCK TABLE qr_logout_intents IN ACCESS EXCLUSIVE MODE").Error; err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	repo := NewInstanceRepository(db)
	if current, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); !current || err != nil {
		t.Fatalf("the locked intent table caused a slow proof insert to roll back: %v", err)
	}
	notice, err := repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || notice == nil || notice.OnConnect == nil || !*notice.OnConnect {
		t.Fatalf("the slow proof did not commit with a deliverable notice: %v", err)
	}
}

func TestQRLogoutIntentTableLockStillAllowsFreshDirectScheduling(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	lock := db.Begin()
	defer lock.Rollback()
	if err := lock.Exec("LOCK TABLE qr_logout_intents IN ACCESS EXCLUSIVE MODE").Error; err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	repo := NewInstanceRepository(db)
	if current, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); !current || err != nil {
		t.Fatalf("the fresh notice relied on the locked intent table: %v", err)
	}
	notice, err := repo.ClaimQRLogoutNotification(ctx, proof.ClientName, time.Minute)
	if err != nil || notice == nil || notice.OnConnect == nil || !*notice.OnConnect {
		t.Fatalf("the direct path did not keep the known metadata: %v", err)
	}
	if err := repo.WithQRLogoutAssignment(ctx, notice, func(_ *instance_model.Instance, metadata *bool) error {
		if metadata == nil || !*metadata {
			return errors.New("delivery lost the authoritative OnConnect value")
		}
		return nil
	}); err != nil {
		t.Fatalf("the fresh notice could not be delivered while intents were locked: %v", err)
	}
}

func TestQRLogoutIntentExistingProofSchedulesWhileTableLocked(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	repo := NewInstanceRepository(db)
	initial := proof
	initial.NotifyLogout = false
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), initial, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	rejectQRLogoutIntentSchedule(t, db)
	firstValue := false
	earlier := proof
	earlier.OnConnect = &firstValue
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), earlier, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("DROP TRIGGER reject_test_intent_schedule ON qr_history_revocations").Error; err != nil {
		t.Fatal(err)
	}
	lock := db.Begin()
	defer lock.Rollback()
	if err := lock.Exec("LOCK TABLE qr_logout_intents IN ACCESS EXCLUSIVE MODE").Error; err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	attempts := 0
	if err := db.Callback().Raw().Before("gorm:raw").Register("test:stop_before_second_transaction", func(tx *gorm.DB) {
		if strings.HasPrefix(tx.Statement.SQL.String(), "SELECT pg_advisory_xact_lock(") {
			attempts++
			if attempts == 2 {
				tx.AddError(errors.New("fixture stops after the offline commit"))
			}
		}
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); err != nil {
		t.Fatalf("the existing proof could not schedule while the intent table was locked: %v", err)
	}
	notice, err := repo.ClaimQRLogoutNotification(ctx, proof.ClientName, time.Minute)
	if err != nil || notice == nil || !notice.IntentMetadataPending || notice.NotificationConfirmedDestinations != "{}" {
		t.Fatalf("the direct notice was not persisted: %v", err)
	}
	if err := repo.SaveQRLogoutProgress(ctx, notice, `{"synthetic_destination":true}`); err != nil {
		t.Fatal(err)
	}
	if err := lock.Commit().Error; err != nil {
		t.Fatal(err)
	}
	if err := repo.WithQRLogoutAssignment(ctx, notice, func(_ *instance_model.Instance, metadata *bool) error {
		if metadata == nil || *metadata {
			return errors.New("the earlier intent's false value was lost")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if promoted, err := repo.PromoteQRLogoutIntent(ctx, proof.ClientName, &QRLogoutIntentCursor{}); err != nil || !promoted {
		t.Fatalf("the relay did not resolve the metadata after the lock was released: %v", err)
	}
	var resolved bool
	if err := db.Raw(`SELECT on_connect IS FALSE AND NOT jsonb_exists(notification_confirmed_destinations, ?)
		AND jsonb_exists(notification_confirmed_destinations, 'synthetic_destination')
		FROM qr_history_revocations WHERE instance_id = ?`, qrLogoutIntentMetadataKey, proof.InstanceID).Scan(&resolved).Error; err != nil || !resolved {
		t.Fatalf("the relay did not preserve the earlier metadata and delivery progress: %v", err)
	}
}

func TestQRLogoutIntentClaimsLegacyJSONNull(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	repo := NewInstanceRepository(db)
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`UPDATE qr_history_revocations SET notification_confirmed_destinations = 'null'::jsonb
		WHERE instance_id = ?`, proof.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	notice, err := repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || notice == nil || notice.NotificationConfirmedDestinations != "{}" {
		t.Fatalf("legacy JSON null blocked the notice: %v", err)
	}
}

func TestQRLogoutNotificationReleasesLeaseWhenIntentMetadataIsLocked(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	proof.OnConnect = nil
	repo := NewInstanceRepository(db)
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	notice, err := repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || notice == nil {
		t.Fatalf("claim: %v", err)
	}
	lock := db.Begin()
	defer lock.Rollback()
	if err := lock.Exec("LOCK TABLE qr_logout_intents IN ACCESS EXCLUSIVE MODE").Error; err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	err = repo.WithQRLogoutAssignment(ctx, notice, func(*instance_model.Instance, *bool) error {
		return errors.New("delivery did not wait for the unavailable metadata")
	})
	if !errors.Is(err, ErrQRLogoutMetadataBusy) || ctx.Err() != nil {
		t.Fatalf("metadata lock did not fail immediately: %v", err)
	}
	if err := repo.RetryQRLogoutNotification(ctx, notice); err != nil {
		t.Fatal(err)
	}
	var released bool
	if err := db.Raw(`SELECT notification_claim_id IS NULL AND notification_due_at < statement_timestamp() + interval '2 seconds'
		FROM qr_history_revocations WHERE instance_id = ?`, proof.InstanceID).Scan(&released).Error; err != nil || !released {
		t.Fatalf("notification lease did not release for a quick retry: %v", err)
	}
}

func TestQRLogoutWebhookPayloadSurvivesProgressAndReclaim(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	peer := newQRLogoutIntentTestDB(t)
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	pool.SetMaxOpenConns(1)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	repo := NewInstanceRepository(db)
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	notice, err := repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || notice == nil {
		t.Fatalf("claim: %v", err)
	}
	const body = `{"first":true}`
	validate := func(_ *instance_model.Instance, metadata *bool) error {
		if metadata == nil || !*metadata {
			return errors.New("pin did not validate the assigned metadata")
		}
		var writerCanEnter bool
		if err := peer.Raw("SELECT pg_try_advisory_xact_lock(hashtextextended(?::text, ?))",
			proof.InstanceID.String(), qrInstanceLockNamespace).Scan(&writerCanEnter).Error; err != nil {
			return err
		}
		if writerCanEnter {
			return errors.New("a metadata writer could enter while the payload was being pinned")
		}
		return nil
	}
	pinContext, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if saved, created, err := repo.PinQRLogoutWebhookPayload(pinContext, notice, body, validate); err != nil || !created || saved != body {
		t.Fatalf("pin: %v", err)
	}
	if err := repo.FinalizeQRLogoutWebhookPayload(pinContext, notice, body, validate); err != nil {
		t.Fatalf("finalize: %v", err)
	}
	if err := repo.SaveQRLogoutProgress(t.Context(), notice, `{"one":true}`); err != nil {
		t.Fatal(err)
	}
	var legacyProgress string
	if err := db.Raw("SELECT notification_confirmed_destinations FROM qr_history_revocations WHERE instance_id = ?",
		proof.InstanceID).Scan(&legacyProgress).Error; err != nil {
		t.Fatal(err)
	}
	var legacyConfirmed map[string]bool
	if err := json.Unmarshal([]byte(legacyProgress), &legacyConfirmed); err != nil || !legacyConfirmed["one"] {
		t.Fatalf("the previous worker cannot decode the progress after pinning a payload: %v", err)
	}
	if err := db.Exec(`UPDATE qr_history_revocations SET notification_due_at = statement_timestamp()
		WHERE instance_id = ?`, proof.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	reclaimed, err := NewInstanceRepository(db).ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || reclaimed == nil || reclaimed.NotificationConfirmedDestinations != `{"one": true}` {
		t.Fatalf("reclaim: %v", err)
	}
	if reclaimed.WebhookPayload != body {
		t.Fatal("saved body did not survive reclaim")
	}
	if saved, created, err := repo.PinQRLogoutWebhookPayload(pinContext, reclaimed, "{}", validate); err != nil || created || saved != body {
		t.Fatalf("retry replaced the pinned body: %v", err)
	}
	if err := repo.DiscardUnsentQRLogoutWebhookPayload(pinContext, reclaimed, "wrong body"); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("a mismatched body discarded the snapshot: %v", err)
	}
	if err := repo.DiscardUnsentQRLogoutWebhookPayload(pinContext, reclaimed, body); err != nil {
		t.Fatalf("could not discard the known-unsent snapshot: %v", err)
	}
	if saved, created, err := repo.PinQRLogoutWebhookPayload(pinContext, reclaimed, "{}", validate); err != nil || !created || saved != "{}" {
		t.Fatalf("discard did not allow a fresh snapshot: %v", err)
	}
	if err := db.Exec(`UPDATE qr_history_revocations SET notification_due_at = statement_timestamp()
		WHERE instance_id = ?`, proof.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	unfinalized, err := repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || unfinalized == nil || unfinalized.WebhookPayload != "" {
		t.Fatalf("a provisional body became authoritative before authorization: %v", err)
	}
	if saved, created, err := repo.PinQRLogoutWebhookPayload(pinContext, unfinalized, body, validate); err != nil || !created || saved != body {
		t.Fatalf("retry could not refresh the unfinalized snapshot: %v", err)
	}
}

func TestQRLogoutIntentLeasesMalformedProgressWithoutBlockingNextNotice(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	owner := "intent-test-" + uuid.NewString()
	first := insertQRLogoutIntentFixture(t, db, owner)
	second := insertQRLogoutIntentFixture(t, db, owner)
	repo := NewInstanceRepository(db)
	for _, proof := range []instance_model.QRHistoryRevocation{first, second} {
		if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Exec(`UPDATE qr_history_revocations SET notification_confirmed_destinations = 'false'::jsonb,
		notification_due_at = statement_timestamp() - interval '1 minute' WHERE instance_id = ?`, first.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	notice, err := repo.ClaimQRLogoutNotification(t.Context(), owner, time.Minute)
	if err != nil || notice == nil || notice.InstanceID != first.InstanceID || notice.NotificationConfirmedDestinations != "false" {
		t.Fatalf("could not lease the notice with malformed progress: %v", err)
	}
	notice, err = repo.ClaimQRLogoutNotification(t.Context(), owner, time.Minute)
	if err != nil || notice == nil || notice.InstanceID != second.InstanceID {
		t.Fatalf("malformed progress blocked the next notice: %v", err)
	}
}

func TestQRLogoutIntentSchedulesWithoutIntentTablePermission(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	initial := proof
	initial.NotifyLogout = false
	if _, err := NewInstanceRepository(db).RecordQRHistoryRevocation(t.Context(), initial, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	role := pgx.Identifier{"qr_logout_" + strings.ReplaceAll(uuid.NewString(), "-", "")}.Sanitize()
	if err := db.Exec("CREATE ROLE " + role).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("DROP OWNED BY " + role + "; DROP ROLE " + role).Error; err != nil {
			t.Error(err)
		}
	})
	if err := db.Exec("GRANT SELECT, UPDATE ON instances, qr_history_revocations TO " + role).Error; err != nil {
		t.Fatal(err)
	}
	var schema string
	if err := db.Raw("SELECT current_schema()").Scan(&schema).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("GRANT USAGE ON SCHEMA " + (pgx.Identifier{schema}).Sanitize() + " TO " + role).Error; err != nil {
		t.Fatal(err)
	}
	err := db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("SET LOCAL ROLE " + role).Error; err != nil {
			return err
		}
		_, err := NewInstanceRepository(tx).RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut")
		return err
	})
	if err != nil {
		t.Fatalf("intent table permissions blocked direct scheduling: %v", err)
	}
	notice, err := NewInstanceRepository(db).ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || notice == nil || !notice.IntentMetadataPending {
		t.Fatalf("direct scheduling did not leave a notice with pending metadata: %v", err)
	}
	err = db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("SET LOCAL ROLE " + role).Error; err != nil {
			return err
		}
		return NewInstanceRepository(tx).WithQRLogoutAssignment(t.Context(), notice, func(_ *instance_model.Instance, metadata *bool) error {
			if metadata == nil || !*metadata {
				return errors.New("the persisted fallback metadata was not used")
			}
			return nil
		})
	})
	if err != nil {
		t.Fatalf("intent table permissions blocked delivery: %v", err)
	}
}

func TestQRLogoutIntentReplayPreservesMetadataSavedDuringTableLock(t *testing.T) {
	t.Run("writable intent table", func(t *testing.T) {
		checkQRLogoutIntentReplayPreservesMetadataSavedDuringTableLock(t, false)
	})
	t.Run("read only intent table", func(t *testing.T) {
		checkQRLogoutIntentReplayPreservesMetadataSavedDuringTableLock(t, true)
	})
}

func checkQRLogoutIntentReplayPreservesMetadataSavedDuringTableLock(t *testing.T, blockWrites bool) {
	t.Helper()
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	repo := NewInstanceRepository(db)
	unknown := proof
	unknown.OnConnect = nil
	rejectQRLogoutIntentSchedule(t, db)
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), unknown, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("DROP TRIGGER reject_test_intent_schedule ON qr_history_revocations").Error; err != nil {
		t.Fatal(err)
	}
	lock := db.Begin()
	defer lock.Rollback()
	if err := lock.Exec("LOCK TABLE qr_logout_intents IN ACCESS EXCLUSIVE MODE").Error; err != nil {
		t.Fatal(err)
	}
	original := false
	earliest := proof
	earliest.OnConnect = &original
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), earliest, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	if err := lock.Commit().Error; err != nil {
		t.Fatal(err)
	}
	if blockWrites {
		readOnly := db.Begin()
		defer readOnly.Rollback()
		if err := readOnly.Exec("LOCK TABLE qr_logout_intents IN SHARE MODE").Error; err != nil {
			t.Fatal(err)
		}
	}
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	notice, err := repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || notice == nil || notice.OnConnect == nil || *notice.OnConnect {
		t.Fatalf("a later replay replaced the metadata persisted during the lock: %v", err)
	}
}

func TestQRLogoutIntentDirectRetryAllowsSlowScheduling(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	repo := NewInstanceRepository(db)
	initial := proof
	initial.NotifyLogout = false
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), initial, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`CREATE FUNCTION reject_test_direct_intent() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'fixture rejects intent recording'; END $$;
		CREATE TRIGGER reject_test_direct_intent BEFORE INSERT ON qr_logout_intents FOR EACH ROW EXECUTE FUNCTION reject_test_direct_intent();
		CREATE FUNCTION delay_test_direct_retry() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(3); RETURN NEW; END $$;
		CREATE TRIGGER delay_test_direct_retry BEFORE UPDATE OF on_connect ON qr_history_revocations
		FOR EACH ROW EXECUTE FUNCTION delay_test_direct_retry()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec(`DROP TRIGGER reject_test_direct_intent ON qr_logout_intents;
			DROP TRIGGER delay_test_direct_retry ON qr_history_revocations;
			DROP FUNCTION reject_test_direct_intent(); DROP FUNCTION delay_test_direct_retry()`).Error; err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	if _, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); err != nil {
		t.Fatalf("the direct retry rejected a healthy three-second update: %v", err)
	}
}

func TestQRLogoutIntentDirectRetryWaitsForTransientProofLock(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	repo := NewInstanceRepository(db)
	initial := proof
	initial.NotifyLogout = false
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), initial, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	intentLock := db.Begin()
	defer intentLock.Rollback()
	if err := intentLock.Exec("LOCK TABLE qr_logout_intents IN SHARE MODE").Error; err != nil {
		t.Fatal(err)
	}
	proofLock := db.Begin()
	if err := proofLock.Exec("SELECT instance_id FROM qr_history_revocations WHERE instance_id = ? FOR UPDATE", proof.InstanceID).Error; err != nil {
		proofLock.Rollback()
		t.Fatal(err)
	}
	released := make(chan error, 1)
	time.AfterFunc(200*time.Millisecond, func() { released <- proofLock.Commit().Error })
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, recordErr := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut")
	if err := <-released; err != nil {
		t.Fatal(err)
	}
	if recordErr != nil {
		t.Fatalf("direct scheduling gave up before the transient proof lock was released: %v", recordErr)
	}
	notice, err := repo.ClaimQRLogoutNotification(ctx, proof.ClientName, time.Minute)
	if err != nil || notice == nil {
		t.Fatalf("direct scheduling did not leave a durable notice: %v", err)
	}
}

func TestQRLogoutPendingProofUsesMetadataCommittedBeforeDelivery(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	proof.OnConnect = nil
	lock := db.Begin()
	defer lock.Rollback()
	if err := lock.Exec("LOCK TABLE qr_logout_intents IN ACCESS EXCLUSIVE MODE").Error; err != nil {
		t.Fatal(err)
	}
	repo := NewInstanceRepository(db)
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	if err := lock.Commit().Error; err != nil {
		t.Fatal(err)
	}
	known := false
	proof.OnConnect = &known
	if err := db.Transaction(func(writer *gorm.DB) error {
		_, err := recordQRLogoutIntent(writer, proof)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	notice, err := repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || notice == nil {
		t.Fatalf("could not claim the pending proof notice: %v", err)
	}
	if err := repo.WithQRLogoutAssignment(t.Context(), notice, func(_ *instance_model.Instance, metadata *bool) error {
		if metadata == nil || *metadata {
			return errors.New("delivery ignored the metadata committed after the proof")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestQRLogoutIntentSlowCaptureLeavesTimeForTheProof(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	if err := db.Exec(`CREATE FUNCTION delay_test_early_intent() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(0.3); RETURN NEW; END $$;
		CREATE TRIGGER delay_test_early_intent BEFORE INSERT ON qr_logout_intents FOR EACH ROW EXECUTE FUNCTION delay_test_early_intent();
		CREATE FUNCTION delay_test_proof_after_intent() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(1.8); RETURN NEW; END $$;
		CREATE TRIGGER delay_test_proof_after_intent BEFORE INSERT ON qr_history_revocations
		FOR EACH ROW EXECUTE FUNCTION delay_test_proof_after_intent()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec(`DROP TRIGGER delay_test_early_intent ON qr_logout_intents;
			DROP TRIGGER delay_test_proof_after_intent ON qr_history_revocations;
			DROP FUNCTION delay_test_early_intent(); DROP FUNCTION delay_test_proof_after_intent()`).Error; err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	repo := NewInstanceRepository(db)
	if current, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); !current {
		t.Fatalf("the intent consumed the time needed to write the proof: %v", err)
	}
	var retained int64
	if err := qrHistoryScope(db.Model(&instance_model.QRHistoryRevocation{}), &proof).Count(&retained).Error; err != nil || retained != 1 {
		t.Fatalf("the proof did not survive the slow intent write: %v", err)
	}
}

func TestQRLogoutIntentDirectFallbackSurvivesInterruptionAfterProofCommit(t *testing.T) {
	t.Run("short deadline", func(t *testing.T) {
		checkQRLogoutIntentDirectFallbackSurvivesInterruption(t, time.Second, 0)
	})
	t.Run("slow proof with short deadline", func(t *testing.T) {
		checkQRLogoutIntentDirectFallbackSurvivesInterruption(t, 2*time.Second, 1900*time.Millisecond)
	})
	t.Run("slow proof", func(t *testing.T) {
		checkQRLogoutIntentDirectFallbackSurvivesInterruption(t, 12*time.Second, 2500*time.Millisecond)
	})
}

func TestQRLogoutOutboxClaimsRecheckLoggedStorageUnderTableLock(t *testing.T) {
	for _, kind := range []string{"notice", "revocation"} {
		t.Run(kind, func(t *testing.T) {
			db := newQRLogoutIntentTestDB(t)
			proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
			repo := NewInstanceRepository(db)
			if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
				t.Fatal(err)
			}
			converted := false
			convert := func(tx *gorm.DB) {
				if converted || (tx.Statement.Table != "qr_history_revocations" && tx.Statement.SQL.String() != qrHistoryRevocationsWriteLock) {
					return
				}
				converted = true
				if err := db.Exec("ALTER TABLE qr_history_revocations SET UNLOGGED").Error; err != nil {
					tx.AddError(err)
				}
			}
			if err := db.Callback().Query().Before("gorm:query").Register("test:convert_before_revocation_claim", convert); err != nil {
				t.Fatal(err)
			}
			if err := db.Callback().Raw().Before("gorm:raw").Register("test:convert_before_claim_table_lock", convert); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := db.Exec("ALTER TABLE qr_history_revocations SET LOGGED").Error; err != nil {
					t.Error(err)
				}
			})
			if kind == "notice" {
				job, err := repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
				if !converted || job != nil || err != nil {
					t.Fatalf("the worker leased an unlogged notice: job=%v err=%v", job, err)
				}
			} else {
				job, err := repo.ClaimQRHistoryRevocation(t.Context(), proof.ClientName)
				if !converted || job != nil || err != nil {
					t.Fatalf("the worker leased an unlogged revocation: job=%v err=%v", job, err)
				}
			}
		})
	}
}

func TestQRLogoutIntentVeryShortDeadlineLeavesTheProofTimeToCommit(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	if err := db.Exec(`CREATE FUNCTION delay_test_very_short_proof() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN PERFORM pg_sleep(0.155); RETURN NEW; END $$;
		CREATE TRIGGER delay_test_very_short_proof BEFORE INSERT ON qr_history_revocations
		FOR EACH ROW EXECUTE FUNCTION delay_test_very_short_proof()`).Error; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Exec("DROP TRIGGER delay_test_very_short_proof ON qr_history_revocations; DROP FUNCTION delay_test_very_short_proof()").Error; err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 180*time.Millisecond)
	defer cancel()
	repo := NewInstanceRepository(db)
	if current, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); !current {
		t.Fatalf("the proof did not commit in the very short deadline: %v", err)
	}
	var retained int64
	if err := qrHistoryScope(db.Model(&instance_model.QRHistoryRevocation{}), &proof).Count(&retained).Error; err != nil || retained != 1 {
		t.Fatalf("the database did not retain the proof: %v", err)
	}
	notice, err := NewInstanceRepository(db).ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || notice == nil || notice.OnConnect == nil || !*notice.OnConnect {
		t.Fatalf("the committed proof did not leave a recoverable notice: %v", err)
	}
}

func checkQRLogoutIntentDirectFallbackSurvivesInterruption(t *testing.T, deadline, proofDelay time.Duration) {
	t.Helper()
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	if proofDelay > 0 {
		if err := db.Exec(fmt.Sprintf(`CREATE FUNCTION delay_test_direct_proof() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN PERFORM pg_sleep(TG_ARGV[0]::double precision); RETURN NEW; END $$;
			CREATE TRIGGER delay_test_direct_proof BEFORE INSERT ON qr_history_revocations
			FOR EACH ROW EXECUTE FUNCTION delay_test_direct_proof('%.3f')`, proofDelay.Seconds())).Error; err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := db.Exec(`DROP TRIGGER delay_test_direct_proof ON qr_history_revocations;
				DROP FUNCTION delay_test_direct_proof()`).Error; err != nil {
				t.Error(err)
			}
		})
	}
	lock := db.Begin()
	defer lock.Rollback()
	if err := lock.Exec("LOCK TABLE qr_logout_intents IN ACCESS EXCLUSIVE MODE").Error; err != nil {
		t.Fatal(err)
	}
	attempts := 0
	if err := db.Callback().Raw().Before("gorm:raw").Register("test:stop_after_first_commit", func(tx *gorm.DB) {
		if strings.HasPrefix(tx.Statement.SQL.String(), "SELECT pg_advisory_xact_lock(") {
			attempts++
			if attempts == 2 {
				<-tx.Statement.Context.Done()
			}
		}
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), deadline)
	defer cancel()
	repo := NewInstanceRepository(db)
	if current, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); !current || err != nil {
		t.Fatalf("the fallback depended on another transaction after recording the proof: %v", err)
	}
	notice, err := repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || notice == nil || notice.OnConnect == nil || !*notice.OnConnect {
		t.Fatalf("the direct fallback did not commit a deliverable notice with the proof: %v", err)
	}
}

func TestQRLogoutIntentPromotionSkipsLockedTable(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	lock := db.Begin()
	defer lock.Rollback()
	if err := lock.Exec("LOCK TABLE qr_logout_intents IN ACCESS EXCLUSIVE MODE").Error; err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	processed, err := tryPromoteQRLogoutIntent(db.WithContext(ctx), proof, true)
	if processed || !qrLogoutIntentLockUnavailable(err) {
		t.Fatalf("promotion did not skip the locked intent table: processed=%t, err=%v", processed, err)
	}
}

func TestQRLogoutIntentPromotionSkipsRevocationTableWriteLock(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	rejectQRLogoutIntentSchedule(t, db)
	if _, err := NewInstanceRepository(db).RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	lock := db.Begin()
	defer lock.Rollback()
	if err := lock.Exec("LOCK TABLE qr_history_revocations IN SHARE MODE").Error; err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	processed, err := tryPromoteQRLogoutIntent(db.WithContext(ctx), proof, true)
	if processed || !qrLogoutIntentLockUnavailable(err) {
		t.Fatalf("promotion did not skip the write-locked revocation table: processed=%t, err=%v", processed, err)
	}
}

func TestQRLogoutIntentRevisitsOlderWorkWhileNewWorkArrives(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	owner := "intent-test-" + uuid.NewString()
	rejectQRLogoutIntentSchedule(t, db)
	repo := NewInstanceRepository(db)
	capture := func() instance_model.QRHistoryRevocation {
		proof := insertQRLogoutIntentFixture(t, db, owner)
		if current, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); !current || err != nil {
			t.Fatalf("could not capture the test intent: %v", err)
		}
		return proof
	}
	older := capture()
	ready := capture()
	if err := db.Exec("UPDATE qr_logout_intents SET retry_at = statement_timestamp() - interval '1 minute' WHERE instance_id = ?", older.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	block := db.Begin()
	defer block.Rollback()
	if err := block.Exec("SELECT id FROM instances WHERE id = ? FOR UPDATE", older.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	var cursor QRLogoutIntentCursor
	if progressed, err := repo.PromoteQRLogoutIntent(t.Context(), owner, &cursor); !progressed || err != nil {
		t.Fatalf("the unlocked intent did not advance: %v", err)
	}
	if err := block.Commit().Error; err != nil {
		t.Fatal(err)
	}
	notice, err := repo.ClaimQRLogoutNotification(t.Context(), owner, time.Minute)
	if err != nil || notice == nil || notice.InstanceID != ready.InstanceID {
		t.Fatalf("the test did not start with the older intent locked: %v", err)
	}
	capture()
	if progressed, err := repo.PromoteQRLogoutIntent(t.Context(), owner, &cursor); progressed || err != nil {
		t.Fatalf("the cursor consumed new work instead of finishing the current scan: %v", err)
	}
	if progressed, err := repo.PromoteQRLogoutIntent(t.Context(), owner, &cursor); !progressed || err != nil {
		t.Fatalf("the worker did not revisit the unlocked intent: %v", err)
	}
	notice, err = repo.ClaimQRLogoutNotification(t.Context(), owner, time.Minute)
	if err != nil || notice == nil || notice.InstanceID != older.InstanceID {
		t.Fatalf("the worker skipped the unlocked older intent: %v", err)
	}
}

func TestQRLogoutIntentSurvivesASuppressedMetadataUpdate(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	proof := insertQRLogoutIntentFixture(t, db, "intent-test-"+uuid.NewString())
	rejectQRLogoutIntentSchedule(t, db)
	repo := NewInstanceRepository(db)
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`UPDATE qr_history_revocations SET notification_due_at = statement_timestamp(), on_connect = NULL
		WHERE instance_id = ?`, proof.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`CREATE FUNCTION suppress_test_metadata() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END $$;
		CREATE TRIGGER suppress_test_metadata BEFORE UPDATE OF on_connect ON qr_history_revocations
		FOR EACH ROW EXECUTE FUNCTION suppress_test_metadata()`).Error; err != nil {
		t.Fatal(err)
	}
	removeTrigger := func() error {
		return db.Exec("DROP TRIGGER IF EXISTS suppress_test_metadata ON qr_history_revocations; DROP FUNCTION IF EXISTS suppress_test_metadata()").Error
	}
	t.Cleanup(func() {
		if err := removeTrigger(); err != nil {
			t.Error(err)
		}
	})
	if progressed, err := repo.PromoteQRLogoutIntent(t.Context(), proof.ClientName, &QRLogoutIntentCursor{}); !progressed || err == nil {
		t.Fatalf("a due date without the known metadata was accepted as a handoff: %v", err)
	}
	var retained bool
	if err := db.Raw("SELECT on_connect AND retry_at > statement_timestamp() FROM qr_logout_intents WHERE instance_id = ?", proof.InstanceID).Scan(&retained).Error; err != nil || !retained {
		t.Fatalf("the only copy of known metadata was lost: %v", err)
	}
	if err := removeTrigger(); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("UPDATE qr_logout_intents SET retry_at = statement_timestamp() WHERE instance_id = ?", proof.InstanceID).Error; err != nil {
		t.Fatal(err)
	}
	if progressed, err := repo.PromoteQRLogoutIntent(t.Context(), proof.ClientName, &QRLogoutIntentCursor{}); !progressed || err != nil {
		t.Fatalf("restoring writes did not allow the handoff: %v", err)
	}
	notice, err := repo.ClaimQRLogoutNotification(t.Context(), proof.ClientName, time.Minute)
	if err != nil || notice == nil || notice.OnConnect == nil || !*notice.OnConnect {
		t.Fatalf("the retried delivery did not receive the original metadata: %v", err)
	}
}

func TestQRLogoutIntentResumesAfterABoundedScan(t *testing.T) {
	db := newQRLogoutIntentTestDB(t)
	owner := "intent-test-" + uuid.NewString()
	rejectQRLogoutIntentSchedule(t, db)
	repo := NewInstanceRepository(db)
	blocked := make([]uuid.UUID, 0, 36)
	for range cap(blocked) {
		proof := insertQRLogoutIntentFixture(t, db, owner)
		if _, err := repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut"); err != nil {
			t.Fatal(err)
		}
		blocked = append(blocked, proof.InstanceID)
	}
	healthy := insertQRLogoutIntentFixture(t, db, owner)
	if _, err := repo.RecordQRHistoryRevocation(t.Context(), healthy, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`UPDATE qr_logout_intents SET retry_at = statement_timestamp() - interval '1 minute'
		WHERE instance_id IN ?`, blocked).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`UPDATE qr_logout_intents SET created_at = statement_timestamp() - interval '2 minutes'
		WHERE client_name = ?`, owner).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("DROP TRIGGER reject_test_intent_schedule ON qr_history_revocations").Error; err != nil {
		t.Fatal(err)
	}
	block := db.Begin()
	defer block.Rollback()
	if err := block.Exec("SELECT id FROM instances WHERE id IN ? FOR UPDATE", blocked).Error; err != nil {
		t.Fatal(err)
	}
	// Force each scan to take several worker calls even on a fast local database.
	if err := db.Callback().Query().Before("gorm:query").Register("test:slow_intent_scan", func(query *gorm.DB) {
		if _, ordered := query.Statement.Clauses["ORDER BY"]; query.Statement.Table == qrLogoutIntentTableName && ordered {
			timer := time.NewTimer(12 * time.Millisecond)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-query.Statement.Context.Done():
			}
		}
	}); err != nil {
		t.Fatal(err)
	}
	var cursor QRLogoutIntentCursor
	for range 8 {
		ctx, cancel := context.WithTimeout(t.Context(), 180*time.Millisecond)
		progressed, err := repo.PromoteQRLogoutIntent(ctx, owner, &cursor)
		cancel()
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		if progressed {
			break
		}
	}
	notice, err := repo.ClaimQRLogoutNotification(t.Context(), owner, time.Minute)
	if err != nil || notice == nil || notice.InstanceID != healthy.InstanceID {
		t.Fatalf("successive bounded polls all started at the locked head: %v", err)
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
	fixture := db.Begin()
	defer fixture.Rollback()
	var fixtureSchema string
	if err := fixture.Raw("SELECT current_schema()").Row().Scan(&fixtureSchema); err != nil {
		t.Fatal(err)
	}
	fixtureTable := pgx.Identifier{fixtureSchema, "instances"}.Sanitize()
	other := pgx.Identifier{"unrelated_" + uuid.NewString()[:8]}.Sanitize()
	if err := fixture.Exec("CREATE SCHEMA " + other).Error; err != nil {
		t.Fatal(err)
	}
	if err := fixture.Exec("CREATE TABLE " + other + ".instances (LIKE " + fixtureTable + " INCLUDING ALL)").Error; err != nil {
		t.Fatal(err)
	}
	if err := fixture.Exec("SELECT set_config('search_path', ?, true)", pgx.Identifier{fixtureSchema}.Sanitize()+", "+other).Error; err != nil {
		t.Fatal(err)
	}
	if err := fixture.Exec("ALTER TABLE " + fixtureTable + " RENAME TO fixture_instances").Error; err != nil {
		t.Fatal(err)
	}
	relay := NewInstanceRepository(fixture)
	if promoted, err := relay.PromoteQRLogoutIntent(t.Context(), proof.ClientName, &QRLogoutIntentCursor{}); promoted || !errors.Is(err, ErrQRHistoryRevocationSchema) {
		t.Errorf("the relay used instances from another schema: %v", err)
	}
	var saved int64
	if err := qrHistoryScope(fixture.Table(qrLogoutIntentTableName), &proof).Count(&saved).Error; err != nil || saved != 1 {
		t.Errorf("the relay discarded the existing intent without its assignment schema: %v", err)
	}
}
