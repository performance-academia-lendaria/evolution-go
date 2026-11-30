package whatsmeow_service

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	webhook_producer "github.com/evolution-foundation/evolution-go/pkg/events/webhook"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/patrickmn/go-cache"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

const revocationCommitted = "QR history revocation committed"

func acceptTestLogout() bool { return true }

func TestQRHistoryRevocationResumesAfterProcessDeath(t *testing.T) {
	dsn := os.Getenv("EVOLUTION_QR_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set EVOLUTION_QR_TEST_DATABASE_URL for disposable PostgreSQL")
	}
	target, err := pgx.ParseConfig(dsn)
	checkReceiptTestTarget(t, target, err, "evolution_qr_test")
	childID := os.Getenv("EVOLUTION_QR_REVOCATION_ID")
	schema := os.Getenv("EVOLUTION_QR_REVOCATION_SCHEMA")
	if childID == "" {
		schema = "qr_revocation_" + uuid.NewString()[:8]
	}
	identifier := pgx.Identifier{schema}.Sanitize()
	target.RuntimeParams["search_path"] = identifier
	// This fixture simulates cutover while its own database pool stays open.
	target.DefaultQueryExecMode = pgx.QueryExecModeDescribeExec
	connection := stdlib.OpenDB(*target)
	defer connection.Close()
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: connection}), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	repo := instance_repository.NewInstanceRepository(db)
	if childID != "" {
		if os.Getenv("EVOLUTION_QR_ATOMIC_LOGOUT") == "1" {
			instance, err := repo.GetInstanceByID(childID)
			if err != nil {
				t.Fatal(err)
			}
			onConnect := true
			proof := instance_model.QRHistoryRevocation{
				InstanceID: uuid.MustParse(childID), ClientName: instance.ClientName, JID: instance.Jid,
				AuthStoreID: *instance.QRAuthStoreID, AuthGeneration: *instance.QRAuthGeneration,
				CredentialFingerprint: *instance.QRCredentialFingerprint, NotifyLogout: true, OnConnect: &onConnect,
			}
			// The child has no authentication store. Even an error after a
			// committed offline change must leave enough for a fresh worker.
			_, _ = repo.RecordQRHistoryRevocation(t.Context(), proof, "LoggedOut")
			if saved, err := repo.GetInstanceByID(childID); err != nil || saved.Connected {
				t.Fatalf("the child did not commit the offline change: %v", err)
			}
			fmt.Println(revocationCommitted)
			time.Sleep(30 * time.Second)
			return
		}
		if os.Getenv("EVOLUTION_QR_LOGOUT_CLAIM") == "1" {
			job, err := repo.ClaimQRLogoutNotification(t.Context(), receiptTestOwner, logoutClaimLease)
			if err != nil || job == nil || job.InstanceID.String() != childID {
				t.Fatalf("the child did not reserve the durable logout: %v", err)
			}
			fmt.Println(revocationCommitted)
			time.Sleep(30 * time.Second)
			return
		}
		if dialect := os.Getenv("EVOLUTION_QR_REVOCATION_AUTH_DIALECT"); dialect != "" {
			if err := connection.Close(); err != nil {
				t.Fatal(err)
			}
			_, devices, loseCommit := openReceiptFixtureStore(t, dialect,
				os.Getenv("EVOLUTION_QR_REVOCATION_AUTH_DIR"), os.Getenv("EVOLUTION_QR_REVOCATION_AUTH_SCHEMA"), false)
			client := historyFixtureClient(t, devices, uuid.MustParse(childID), "")
			client.instanceRepository = repo
			client.run.pairingDevices = devices
			loseCommit.Store(dialect == "postgres")
			_, err := client.recordRevokedReceiptHistory(&events.LoggedOut{Reason: events.ConnectFailureLoggedOut, OnConnect: dialect == "postgres"}, acceptTestLogout)
			if err == nil || !strings.Contains(err.Error(), "database is closed") {
				t.Fatalf("the instance database must be unavailable to the callback: %v", err)
			}
			if dialect == "postgres" && !strings.Contains(err.Error(), "fixture lost the successful auth commit response") {
				t.Fatalf("the callback did not encounter the injected auth commit response loss: %v", err)
			}
			fmt.Println(revocationCommitted)
			time.Sleep(30 * time.Second)
			return
		}
		recordQRHistoryRevocationChild(t, repo, childID)
		return
	}
	if err := db.Exec("CREATE SCHEMA " + identifier).Error; err != nil {
		t.Fatal(err)
	}
	defer db.Exec("DROP SCHEMA " + identifier + " CASCADE")
	if err := db.AutoMigrate(&instance_model.Instance{}, &instance_model.QRCommand{}); err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&instance_model.QRInstanceState{}, &instance_model.QRAuthStoreBinding{}); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(instance_repository.QRHistoryRevocationSchema).Error; err != nil {
		t.Fatal(err)
	}
	t.Run("atomic instance outbox", func(t *testing.T) {
		checkAtomicLogoutAfterProcessDeath(t, db, schema)
	})
	t.Run("fallback notice survives offline cutover", func(t *testing.T) {
		checkStagedLiveLogoutAfterProcessDeath(t, db, repo, schema)
	})
	t.Run("WebSocket retry survives failed write and restart", func(t *testing.T) {
		checkLogoutWebSocketRetrySurvivesFailedWriteAndRestart(t, db)
	})
	for _, dialect := range []string{"sqlite", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			ctx := t.Context()
			id := uuid.New()
			dir, authSchema := t.TempDir(), schema+"_auth_"+uuid.NewString()[:8]
			raw, devices, _ := openReceiptFixtureStore(t, dialect, dir, authSchema, true)
			if err := qrauth.Migrate(ctx, raw, dialect); err != nil {
				t.Fatal(err)
			}
			identity := qrauth.Identity{StoreID: uuid.New(), Generation: uuid.New()}
			if _, err := raw.ExecContext(ctx, "INSERT INTO qr_auth_store_identity VALUES (1, $1, $2)", identity.StoreID, identity.Generation); err != nil {
				t.Fatal(err)
			}
			verified := time.Now()
			if err := db.Create(&instance_model.QRAuthStoreBinding{StoreID: identity.StoreID, Generation: identity.Generation, Status: "active", VerifiedAt: &verified}).Error; err != nil {
				t.Fatal(err)
			}
			jid, _ := types.ParseJID(historyFixtureJID)
			device := devices.NewDevice()
			device.ID = &jid
			saveHistoryTestDevice(t, device)
			fingerprint := qrauth.Fingerprint(device)
			opened := &instance_model.Instance{
				Id: id.String(), Name: id.String(), Token: id.String(), ClientName: receiptTestOwner, Connected: true,
				Jid: jid.String(), QRAuthStoreID: &identity.StoreID, QRAuthGeneration: &identity.Generation,
				QRCredentialFingerprint: &fingerprint,
			}
			if err := db.Create(opened).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Exec("UPDATE instances SET qr_auth_store_id = ?, qr_auth_generation = ?, qr_credential_fingerprint = ? WHERE id = ?",
				identity.StoreID, identity.Generation, fingerprint, id).Error; err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := db.Exec("DELETE FROM qr_logout_intents WHERE instance_id = ?", id).Error; err != nil {
					t.Error(err)
				}
				if err := db.Exec("DELETE FROM qr_history_revocations WHERE instance_id = ?", id).Error; err != nil {
					t.Error(err)
				}
				if err := db.Exec("DELETE FROM instances WHERE id = ?", id).Error; err != nil {
					t.Error(err)
				}
			})
			client := historyFixtureClient(t, devices, id, "")
			client.instanceRepository = repo
			if !client.handleReceiptEvent(receiptHistoryMessage(t, "retained")) {
				t.Fatal("the protected history intake failed before revocation")
			}
			sending, sent := make(chan struct{}), make(chan struct{})
			result := make(chan error, 1)
			fence, release := context.WithCancel(ctx)
			defer release()
			go func() {
				result <- repo.WithQRActiveHistory(fence, opened, func(*instance_model.Instance) error {
					close(sending)
					select {
					case <-fence.Done():
						return fence.Err()
					case <-sent:
						return nil
					}
				})
			}()
			select {
			case <-sending:
			case err := <-result:
				t.Fatalf("could not begin the delivery fence: %v", err)
			}
			if !client.handleReceiptEvent(receiptHistoryMessage(t, "parallel-intake")) {
				t.Fatal("a slow history delivery blocked intake on the same instance")
			}
			var revocationCanEnter bool
			if err := db.Raw("SELECT pg_try_advisory_xact_lock(hashtextextended(?::text, 1299755))", id).Scan(&revocationCanEnter).Error; err != nil || revocationCanEnter {
				t.Fatalf("revocation did not wait for in-flight history delivery: %v", err)
			}
			close(sent)
			if err := <-result; err != nil {
				t.Fatal(err)
			}
			if _, err := client.recordRevokedReceiptHistory(&events.LoggedOut{Reason: events.ConnectFailureMainDeviceGone}, acceptTestLogout); err != nil {
				t.Fatal(err)
			}
			if job, err := repo.ClaimQRHistoryRevocation(ctx, receiptTestOwner); err != nil || job != nil {
				t.Fatalf("ambiguous logout scheduled cleanup: %v", err)
			}
			allowScheduling := rejectQRHistoryNotificationScheduling(t, db)
			killAfterQRHistoryRevocation(t, schema, id)
			var intentCount int64
			if err := db.Table("qr_logout_intents").
				Where("instance_id = ? AND auth_store_id = ? AND auth_generation = ? AND jid = ? AND credential_fingerprint = ? AND client_name = ? AND on_connect = FALSE",
					id, identity.StoreID, identity.Generation, jid.String(), fingerprint, receiptTestOwner).
				Count(&intentCount).Error; err != nil || intentCount != 1 {
				t.Fatalf("process death lost the exact logout intent: %v", err)
			}
			if promoted, err := repo.PromoteQRLogoutIntent(ctx, "other-host", &instance_repository.QRLogoutIntentCursor{}); err != nil || promoted {
				t.Fatalf("another host promoted the intent: %v", err)
			}
			var cursor instance_repository.QRLogoutIntentCursor
			if promoted, err := repo.PromoteQRLogoutIntent(ctx, receiptTestOwner, &cursor); !promoted ||
				err == nil || !strings.Contains(err.Error(), "fixture notification update rejected") {
				t.Fatalf("the relay did not preserve the intent after a rejected handoff: %v", err)
			}
			if promoted, err := repo.PromoteQRLogoutIntent(ctx, receiptTestOwner, &cursor); err != nil || promoted {
				t.Fatalf("the failed intent ignored its retry time: %v", err)
			}
			allowScheduling()
			if err := db.Exec("UPDATE qr_logout_intents SET retry_at = statement_timestamp() WHERE instance_id = ?", id).Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Exec(`CREATE FUNCTION reject_intent_removal() RETURNS trigger LANGUAGE plpgsql AS $$
				BEGIN RAISE EXCEPTION 'fixture intent removal rejected'; END $$;
				CREATE TRIGGER reject_intent_removal BEFORE DELETE ON qr_logout_intents
				FOR EACH ROW EXECUTE FUNCTION reject_intent_removal()`).Error; err != nil {
				t.Fatal(err)
			}
			removeBlockingTrigger := func() error {
				return db.Exec("DROP TRIGGER IF EXISTS reject_intent_removal ON qr_logout_intents; DROP FUNCTION IF EXISTS reject_intent_removal()").Error
			}
			t.Cleanup(func() {
				if err := removeBlockingTrigger(); err != nil {
					t.Error(err)
				}
			})
			if _, err := repo.PromoteQRLogoutIntent(ctx, receiptTestOwner, &cursor); err == nil || !strings.Contains(err.Error(), "fixture intent removal rejected") {
				t.Fatalf("intent handoff committed when intent removal failed: %v", err)
			}
			if notice, err := repo.ClaimQRLogoutNotification(ctx, receiptTestOwner, logoutClaimLease); err != nil || notice != nil {
				t.Fatalf("notification became reservable after the handoff rolled back: %v", err)
			}
			if promoted, err := repo.PromoteQRLogoutIntent(ctx, receiptTestOwner, &cursor); err != nil || promoted {
				t.Fatalf("rejected intent removal bypassed its retry time: %v", err)
			}
			if err := removeBlockingTrigger(); err != nil {
				t.Fatal(err)
			}
			if err := db.Exec("UPDATE qr_logout_intents SET retry_at = statement_timestamp() WHERE instance_id = ?", id).Error; err != nil {
				t.Fatal(err)
			}
			type promotionResult struct {
				promoted bool
				err      error
			}
			promotions := make(chan promotionResult, 2)
			for range 2 {
				go func() {
					promoted, err := repo.PromoteQRLogoutIntent(ctx, receiptTestOwner, &instance_repository.QRLogoutIntentCursor{})
					promotions <- promotionResult{promoted: promoted, err: err}
				}()
			}
			promotionCount := 0
			for range 2 {
				result := <-promotions
				if result.err != nil {
					t.Fatal(result.err)
				}
				if result.promoted {
					promotionCount++
				}
			}
			if promotionCount != 1 {
				t.Fatalf("concurrent relays promoted the same intent %d times, want one", promotionCount)
			}
			t.Log("the exact logout intent survived process death and a rejected retry")
			notice, err := repo.ClaimQRLogoutNotification(ctx, receiptTestOwner, logoutClaimLease)
			if err != nil || notice == nil || notice.InstanceID != id || notice.OnConnect == nil || *notice.OnConnect {
				t.Fatalf("the process stopped without a durable notification while auth was unavailable: %v", err)
			}
			if current, err := repo.GetInstanceByID(id.String()); err != nil || current.Connected {
				t.Fatalf("same commit did not mark the revoked credential offline: %v", err)
			}
			if err := repo.WithQRActiveHistory(ctx, opened, func(*instance_model.Instance) error {
				t.Fatal("a stale session could use history after revocation")
				return nil
			}); !errors.Is(err, instance_repository.ErrQRHistoryRevoked) {
				t.Fatalf("history revoked fence missing: %v", err)
			}
			if job, err := repo.ClaimQRHistoryRevocation(ctx, "other-host"); err != nil || job != nil {
				t.Fatalf("another host claimed the revocation: %v", err)
			}

			// The replacement worker runs while the authentication database
			// is still unreachable. There is no device store in the child.
			missing := t.TempDir()
			if err := os.Mkdir(filepath.Join(missing, "dbdata"), 0751); err != nil {
				t.Fatal(err)
			}
			empty, err := qrauth.OpenDeviceStoreForRevocation("", missing)
			if err != nil {
				t.Fatal(err)
			}
			defer empty.Close()
			offline := &whatsmeowService{config: client.config, instanceRepository: repo}
			if err := offline.resumeQRHistoryRevocation(ctx, empty, receiptTestOwner); err == nil {
				t.Fatal("the worker completed cleanup with an unavailable auth store")
			}
			if _, err := os.Stat(filepath.Join(missing, "dbdata", "main.db")); !os.IsNotExist(err) {
				t.Fatalf("revocation cleanup created a replacement SQLite store: %v", err)
			}
			if next, err := repo.ClaimQRHistoryRevocation(ctx, receiptTestOwner); err != nil || next != nil {
				t.Fatalf("failed work was immediately claimable despite its retry lease: %v", err)
			}

			// The old credential can disappear independently. Replacing it
			// under the same JID must not block cleanup or erase the new queue.
			if err := devices.DeleteDevice(ctx, device); err != nil {
				t.Fatal(err)
			}
			replacement := devices.NewDevice()
			replacement.ID = &jid
			saveHistoryTestDevice(t, replacement)
			newFingerprint := qrauth.Fingerprint(replacement)
			if err := db.Exec("UPDATE instances SET qr_credential_fingerprint = ?, connected = true WHERE id = ?", newFingerprint, id).Error; err != nil {
				t.Fatal(err)
			}
			newClient := historyFixtureClient(t, devices, id, "")
			newClient.instanceRepository = repo
			if !newClient.handleReceiptEvent(receiptHistoryMessage(t, "replacement")) {
				t.Fatal("the tombstone blocked another credential using the same JID")
			}
			live, stop := context.WithCancel(ctx)
			defer stop()
			client.run.ctx, client.run.cancel = live, stop
			client.ctx = live
			client.killSignal = make(chan bool, 1)
			client.Instance = opened
			client.userInfoCache = cache.New(cache.NoExpiration, 0)
			client.handleReceiptEvent(&events.LoggedOut{Reason: events.ConnectFailureLoggedOut})
			if live.Err() == nil || len(client.killSignal) != 0 {
				t.Fatal("the old socket used the generic shutdown status write")
			}
			if current, err := repo.GetInstanceByID(id.String()); err != nil || !current.Connected {
				t.Fatalf("replayed revocation marked the replacement offline: %v", err)
			}

			expireLease := func() {
				t.Helper()
				if err := db.Exec("UPDATE qr_history_revocations SET retry_at = statement_timestamp() WHERE instance_id = ?", id).Error; err != nil {
					t.Fatal(err)
				}
			}
			expireLease()
			oldClaim, err := repo.ClaimQRHistoryRevocation(ctx, receiptTestOwner)
			if err != nil || oldClaim == nil {
				t.Fatalf("the replacement could not claim the expired lease: %v", err)
			}
			expireLease()
			recovery := client.service.(*whatsmeowService)
			recovery.instanceRepository = repo
			if err := recovery.resumeQRHistoryRevocation(ctx, devices, receiptTestOwner); err != nil {
				t.Fatal(err)
			}
			if err := repo.CompleteQRHistoryRevocation(ctx, oldClaim); !errors.Is(err, gorm.ErrRecordNotFound) {
				t.Fatalf("an obsolete claim could complete a recovered job: %v", err)
			}
			var retired, kept int
			if err := raw.QueryRowContext(ctx, "SELECT count(*) FROM qr_auth_history_notifications WHERE instance_id = $1 AND credential_fingerprint = $2", id, fingerprint).Scan(&retired); err != nil || retired != 0 {
				t.Fatalf("revoked history remained after recovery: count=%d error=%v", retired, err)
			}
			if err := raw.QueryRowContext(ctx, "SELECT count(*) FROM qr_auth_history_notifications WHERE instance_id = $1 AND credential_fingerprint = $2", id, newFingerprint).Scan(&kept); err != nil || kept != 1 {
				t.Fatalf("recovery affected the replacement history: count=%d error=%v", kept, err)
			}
			if saved, err := devices.GetDevice(ctx, jid); err != nil || qrauth.Fingerprint(saved) != newFingerprint {
				t.Fatalf("cleanup changed the replacement credential: %v", err)
			}
			if _, err := client.recordRevokedReceiptHistory(&events.LoggedOut{Reason: events.ConnectFailureLoggedOut}, acceptTestLogout); err != nil {
				t.Fatal(err)
			}
			var completed int64
			if err := db.Model(&instance_model.QRHistoryRevocation{}).Where("instance_id = ? AND completed_at IS NOT NULL", id).Count(&completed).Error; err != nil || completed != 1 {
				t.Fatalf("an exact duplicate reopened the cleanup: %v", err)
			}
			newClient.service = recovery
			newClient.run.pairingDevices = devices
			if err := db.Exec("ALTER TABLE qr_history_revocations RENAME TO fixture_history_revocations").Error; err != nil {
				t.Fatal(err)
			}
			if _, err := raw.ExecContext(ctx, "ALTER TABLE qr_auth_history_revocation_outbox RENAME TO fixture_revocation_outbox"); err != nil {
				t.Fatal(err)
			}
			stopped, stop := context.WithCancel(newClient.run.ctx)
			stop()
			newClient.run.ctx = stopped
			if dispatch, err := newClient.recordRevokedReceiptHistory(&events.LoggedOut{Reason: historyRevocationReason}, acceptTestLogout); dispatch || !errors.Is(err, instance_repository.ErrQRHistoryRevocationSchema) {
				t.Fatalf("missing schemas did not stage an exact logout: %v", err)
			}
			if err := raw.QueryRowContext(ctx, "SELECT count(*) FROM qr_auth_history_notifications WHERE instance_id = $1", id).Scan(&kept); err != nil || kept != 0 {
				t.Fatalf("missing migration left reachable revoked history on disk: count=%d error=%v", kept, err)
			}
			assignment, err := repo.GetInstanceByID(id.String())
			if err != nil || assignment.Connected {
				t.Fatalf("fallback left the revoked credential marked online: %v", err)
			}
			if jobs, err := repo.PendingQRLogoutFallbacks(ctx, receiptTestOwner); err != nil || len(jobs) != 1 ||
				jobs[0].InstanceID != id || jobs[0].CredentialFingerprint != newFingerprint {
				t.Fatalf("the cancelled socket did not retain the exact notice durably: %v", err)
			}
			if err := db.Exec("ALTER TABLE qr_logout_fallbacks SET UNLOGGED").Error; err != nil {
				t.Fatal(err)
			}
			if err := repo.WithQRPromotedDevice(ctx, assignment, func() error {
				t.Fatal("the fallback let a revoked credential reconnect before the outbox returned")
				return nil
			}); !errors.Is(err, instance_repository.ErrQRHistoryRevoked) {
				t.Fatalf("the existing fallback did not fence the revoked credential: %v", err)
			}
			if err := db.Exec("ALTER TABLE qr_logout_fallbacks SET LOGGED").Error; err != nil {
				t.Fatal(err)
			}
			if err := db.Exec("ALTER TABLE fixture_history_revocations RENAME TO qr_history_revocations").Error; err != nil {
				t.Fatal(err)
			}
			var received atomic.Int64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Idempotency-Key") == "" {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				received.Add(1)
				w.WriteHeader(http.StatusNoContent)
			}))
			defer server.Close()
			if err := db.Exec("UPDATE instances SET webhook = ?, events = 'CONNECTION' WHERE id = ?", server.URL, id).Error; err != nil {
				t.Fatal(err)
			}
			// A fresh worker transfers and delivers even while the auth outbox is absent.
			recovery = &whatsmeowService{config: client.config, instanceRepository: repo,
				webhookProducer: webhook_producer.NewWebhookProducer("", nil)}
			if err := recovery.resumeQRLogoutFallbacks(ctx, receiptTestOwner, nil); err != nil {
				t.Fatal(err)
			}
			if delivered, err := recovery.deliverNextQRLogout(ctx, receiptTestOwner); !delivered || err != nil || received.Load() != 1 {
				t.Fatalf("the worker did not deliver the retained notice during the auth outage: %v", err)
			}
			if jobs, err := repo.PendingQRLogoutFallbacks(ctx, receiptTestOwner); err != nil || len(jobs) != 0 {
				t.Fatalf("the transferred notice remained pending: %v", err)
			}
			if _, err := raw.ExecContext(ctx, "ALTER TABLE fixture_revocation_outbox RENAME TO qr_auth_history_revocation_outbox"); err != nil {
				t.Fatal(err)
			}
			if err := recovery.resumeQRHistoryRevocation(ctx, devices, receiptTestOwner); err != nil {
				t.Fatal(err)
			}
			var fallbackCompleted int64
			if err := db.Model(&instance_model.QRHistoryRevocation{}).
				Where("instance_id = ? AND auth_store_id = ? AND auth_generation = ? AND jid = ? AND credential_fingerprint = ? AND client_name = ? AND completed_at IS NOT NULL AND notification_completed_at IS NOT NULL",
					id, identity.StoreID, identity.Generation, jid.String(), newFingerprint, receiptTestOwner).
				Count(&fallbackCompleted).Error; err != nil || fallbackCompleted != 1 {
				t.Fatalf("deferred cleanup did not complete the durable entry for the replacement credential: %v", err)
			}
			t.Log("recovered durable cleanup after killing the socket process, covering failed attempts and replacement isolation")
			checkRevocationWithUnavailableInstanceStore(t, db, repo, raw, devices, replacement, schema, authSchema, dir, dialect, id)
		})
	}
}

type revocationLookupFailure struct {
	instance_repository.InstanceRepository
}

type delayedRevocationWrite struct {
	instance_repository.InstanceRepository
	delay time.Duration
}

func (r delayedRevocationWrite) RecordQRHistoryRevocation(ctx context.Context, job instance_model.QRHistoryRevocation, reason string) (bool, error) {
	timer := time.NewTimer(r.delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case <-timer.C:
		return r.InstanceRepository.RecordQRHistoryRevocation(ctx, job, reason)
	}
}

type successfulRevocationWrite struct {
	instance_repository.InstanceRepository
}

func (successfulRevocationWrite) RecordQRHistoryRevocation(context.Context, instance_model.QRHistoryRevocation, string) (bool, error) {
	return true, nil
}

func TestHistoryRevocationBudgetCoversIntentAndProofWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		repo := delayedRevocationWrite{InstanceRepository: successfulRevocationWrite{}, delay: 8300 * time.Millisecond}
		job := deferredHistoryRevocation{QRHistoryRevocation: instance_model.QRHistoryRevocation{NotifyLogout: true}}
		if durable, err := persistHistoryRevocation(t.Context(), repo, job); !durable || err != nil {
			t.Fatalf("the callback deadline could not cover both writes: %v", err)
		}
	})
}

func (revocationLookupFailure) WithQRLogoutAssignment(context.Context, *instance_model.QRLogoutNotification, func(*instance_model.Instance, *bool) error) error {
	return context.DeadlineExceeded
}

type logoutFixtureBroker struct {
	publish func(context.Context, string, string) error
}

type logoutRouteChangeBeforeCompletion struct {
	instance_repository.InstanceRepository
	change func() error
}

func (r logoutRouteChangeBeforeCompletion) CompleteQRLogoutNotification(ctx context.Context, job *instance_model.QRLogoutNotification, check func(*instance_model.Instance) error) error {
	if err := r.change(); err != nil {
		return err
	}
	return r.InstanceRepository.CompleteQRLogoutNotification(ctx, job, check)
}

func (logoutFixtureBroker) Produce(string, []byte, string, string) error {
	return errors.New("unexpected legacy publisher")
}

func (logoutFixtureBroker) CreateGlobalQueues() error { return nil }

func (p logoutFixtureBroker) PublishLogout(ctx context.Context, target string, _ []byte, key string) error {
	return p.publish(ctx, target, key)
}

func checkRevocationWithUnavailableInstanceStore(t *testing.T, db *gorm.DB, repo instance_repository.InstanceRepository,
	raw *sql.DB, devices *qrauth.DeviceStore, previous *store.Device, schema, authSchema, dir, dialect string, id uuid.UUID) {
	t.Helper()
	ctx := t.Context()
	if err := devices.DeleteDevice(ctx, previous); err != nil {
		t.Fatal(err)
	}
	companion := previous.GetJID()
	device := devices.NewDevice()
	device.ID = &companion
	saveHistoryTestDevice(t, device)
	fingerprint := qrauth.Fingerprint(device)
	if err := db.Exec("UPDATE instances SET qr_credential_fingerprint = ?, connected = true WHERE id = ?", fingerprint, id).Error; err != nil {
		t.Fatal(err)
	}
	client := historyFixtureClient(t, devices, id, "")
	client.instanceRepository = repo
	recovery := client.service.(*whatsmeowService)
	recovery.instanceRepository = repo
	// Retire older notifications from the preceding fixture. Neither has
	// a destination, and one refers to a superseded credential.
	for range 2 {
		if _, err := recovery.deliverNextQRLogout(ctx, receiptTestOwner); err != nil {
			t.Fatal(err)
		}
	}
	if !client.handleReceiptEvent(receiptHistoryMessage(t, "outbox-retained")) {
		t.Fatal("history intake failed before the outage")
	}
	session := client.run.receiptSession
	claimed, _, err := session.history.Claim(ctx, time.Now(), 30*time.Second)
	if err != nil || claimed == nil {
		t.Fatalf("claim the old item before revocation: %v", err)
	}
	checkAuthDeliveryFence(t, session.history, claimed, id, session.historyProof, authSchema, dir, dialect)
	if dialect == "sqlite" {
		if _, err := raw.ExecContext(ctx, `CREATE TRIGGER fail_qr_purge BEFORE DELETE ON qr_auth_history_notifications
			BEGIN SELECT RAISE(ABORT, 'fixture rejects the purge'); END`); err != nil {
			t.Fatal(err)
		}
	}

	killAfterQRHistoryRevocation(t, schema, id,
		"EVOLUTION_QR_REVOCATION_AUTH_DIALECT="+dialect,
		"EVOLUTION_QR_REVOCATION_AUTH_SCHEMA="+authSchema,
		"EVOLUTION_QR_REVOCATION_AUTH_DIR="+dir,
	)
	var pending, retained int
	if err := raw.QueryRowContext(ctx, `SELECT
		(SELECT count(*) FROM qr_auth_history_revocation_outbox WHERE instance_id = $1 AND credential_fingerprint = $2 AND reconciled_at IS NULL),
		(SELECT count(*) FROM qr_auth_history_notifications WHERE instance_id = $1 AND credential_fingerprint = $2)`,
		id, fingerprint).Scan(&pending, &retained); err != nil || pending != 1 || retained != 1 {
		t.Fatalf("interrupted purge did not retain only the pending proof and inaccessible history: pending=%d retained=%d %v", pending, retained, err)
	}
	var onConnect *bool
	if err := raw.QueryRowContext(ctx, "SELECT on_connect FROM qr_auth_history_revocation_outbox WHERE instance_id = $1 AND credential_fingerprint = $2",
		id, fingerprint).Scan(&onConnect); err != nil || onConnect == nil || *onConnect != (dialect == "postgres") {
		t.Fatalf("auth outbox lost the original OnConnect flag: %v", err)
	}
	saved, err := repo.GetInstanceByID(id.String())
	if err != nil || !saved.Connected {
		t.Fatalf("the child unexpectedly updated the unavailable instance database: %v", err)
	}
	if _, err := devices.RecoverPromotedDevice(ctx, id, session.historyProof); !errors.Is(err, qrauth.ErrHistoryRevoked) {
		t.Fatalf("restoration could use a revoked credential before reconciliation: %v", err)
	}
	if err := session.history.CheckClaim(ctx, claimed); !errors.Is(err, qrauth.ErrHistoryRevoked) ||
		client.handleReceiptEvent(receiptHistoryMessage(t, "stale-replay")) {
		t.Fatalf("a different process could continue revoked history: %v", err)
	}
	if err := session.history.WithPublication(ctx, claimed, func(context.Context) error {
		t.Fatal("the publisher passed the durable auth revocation")
		return nil
	}); !errors.Is(err, qrauth.ErrHistoryRevoked) {
		t.Fatalf("the publisher did not respect the auth fence: %v", err)
	}
	if dialect == "sqlite" {
		if _, err := raw.ExecContext(ctx, "DROP TRIGGER fail_qr_purge"); err != nil {
			t.Fatal(err)
		}
	}
	makeDue := func() {
		t.Helper()
		if _, err := raw.ExecContext(ctx, "UPDATE qr_auth_history_revocation_outbox SET retry_at = 0 WHERE instance_id = $1 AND credential_fingerprint = $2", id, fingerprint); err != nil {
			t.Fatal(err)
		}
	}
	makeDue()
	payloads := make(chan map[string]any, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var data map[string]any
		if err := json.NewDecoder(r.Body).Decode(&data); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		// Model a callback that must mutate the very same instance before
		// acknowledging. The publisher must have released its DB fences.
		update := db.WithContext(r.Context()).Transaction(func(tx *gorm.DB) error {
			if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?::text, 1299755))", id).Error; err != nil {
				return err
			}
			return tx.Exec("UPDATE instances SET connected = false WHERE id = ?", id).Error
		})
		if update != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		data["key"] = r.Header.Get("Idempotency-Key")
		payloads <- data
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	if err := db.Exec("UPDATE instances SET webhook = ?, events = 'CONNECTION', rabbitmq_enable = 'enabled' WHERE id = ?", server.URL, id).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("ALTER TABLE qr_history_revocations RENAME TO fixture_history_revocations").Error; err != nil {
		t.Fatal(err)
	}
	if err := recovery.reconcileQRHistoryRevocation(ctx, devices, receiptTestOwner); !errors.Is(err, instance_repository.ErrQRHistoryRevocationSchema) {
		t.Fatalf("reconciliation acknowledged work without the instance ledger: %v", err)
	}
	if current, err := repo.GetInstanceByID(id.String()); err != nil || current.Connected {
		t.Fatalf("the deferred scoped fallback did not mark the revoked assignment offline: %v", err)
	}
	if err := db.Exec("ALTER TABLE fixture_history_revocations RENAME TO qr_history_revocations").Error; err != nil {
		t.Fatal(err)
	}
	if err := raw.QueryRowContext(ctx, "SELECT count(*) FROM qr_auth_history_notifications WHERE instance_id = $1 AND credential_fingerprint = $2", id, fingerprint).Scan(&retained); err != nil || retained != 0 {
		t.Fatalf("reconciliation did not purge history with the instance ledger unavailable: %v", err)
	}
	legacyRecovery := &whatsmeowService{config: &config.Config{QRReceiptSchemasUnavailable: true}, instanceRepository: repo}
	makeDue()
	if err := legacyRecovery.reconcileQRHistoryRevocation(ctx, devices, receiptTestOwner); err != nil {
		t.Fatalf("the incomplete cutover blocked the legacy auth handoff: %v", err)
	}
	var awaitingHandoff bool
	if err := raw.QueryRowContext(ctx, "SELECT reconciled_at IS NULL FROM qr_auth_history_revocation_outbox WHERE instance_id = $1 AND credential_fingerprint = $2",
		id, fingerprint).Scan(&awaitingHandoff); err != nil || !awaitingHandoff {
		t.Fatalf("legacy cleanup acknowledged an undelivered notice: %v", err)
	}
	if job, err := repo.ClaimQRLogoutNotification(ctx, receiptTestOwner, logoutClaimLease); err != nil || job != nil {
		t.Fatalf("legacy cleanup scheduled delivery while cutover was incomplete: %v", err)
	}
	makeDue()
	if job, err := devices.ClaimHistoryRevocation(ctx, "other-host", time.Minute); err != nil || job != nil {
		t.Fatalf("another host claimed the outbox: %v", err)
	}
	stale, err := devices.ClaimHistoryRevocation(ctx, receiptTestOwner, time.Minute)
	if err != nil || stale == nil {
		t.Fatalf("the original host could not claim the outbox: %v", err)
	}
	if next, err := devices.ClaimHistoryRevocation(ctx, receiptTestOwner, time.Minute); err != nil || next != nil {
		t.Fatalf("a second worker could claim an active lease: %v", err)
	}
	makeDue()
	if err := db.Exec("UPDATE instances SET connected = true WHERE id = ?", id).Error; err != nil {
		t.Fatal(err)
	}
	allowNotificationUpdates := rejectQRHistoryNotificationScheduling(t, db)
	makeDue()
	recovery.instanceRepository = delayedRevocationWrite{InstanceRepository: repo, delay: 2100 * time.Millisecond}
	if err := recovery.reconcileQRHistoryRevocation(ctx, devices, receiptTestOwner); err != nil {
		t.Fatalf("the intent did not retain the handoff after scheduling was rejected: %v", err)
	}
	recovery.instanceRepository = repo
	allowNotificationUpdates()
	if current, err := repo.GetInstanceByID(id.String()); err != nil || current.Connected {
		t.Fatalf("rejected notification scheduling rolled back the offline revocation: %v", err)
	}
	var recorded int64
	if err := db.Model(&instance_model.QRHistoryRevocation{}).Where("instance_id = ? AND credential_fingerprint = ?", id, fingerprint).
		Count(&recorded).Error; err != nil || recorded != 1 {
		t.Fatalf("rejected notification scheduling rolled back the exact proof: %v", err)
	}
	var handedOff bool
	if err := raw.QueryRowContext(ctx, "SELECT reconciled_at IS NOT NULL FROM qr_auth_history_revocation_outbox WHERE instance_id = $1 AND credential_fingerprint = $2",
		id, fingerprint).Scan(&handedOff); err != nil || handedOff {
		t.Fatalf("the auth outbox stopped replaying before the intent was promoted: %v", err)
	}
	if promoted, err := repo.PromoteQRLogoutIntent(ctx, receiptTestOwner, &instance_repository.QRLogoutIntentCursor{}); err != nil || !promoted {
		t.Fatalf("the relay did not hand off the rejected notification: %v", err)
	}
	makeDue()
	if err := recovery.reconcileQRHistoryRevocation(ctx, devices, receiptTestOwner); err != nil {
		t.Fatalf("the promoted notification could not be reconciled: %v", err)
	}
	expireNotificationLease := func() {
		t.Helper()
		if err := db.Exec(`UPDATE qr_history_revocations SET notification_due_at = statement_timestamp()
			WHERE instance_id = ? AND credential_fingerprint = ? AND notification_completed_at IS NULL`, id, fingerprint).Error; err != nil {
			t.Fatal(err)
		}
	}
	killAfterQRHistoryRevocation(t, schema, id, "EVOLUTION_QR_LOGOUT_CLAIM=1")
	if job, err := repo.ClaimQRLogoutNotification(ctx, receiptTestOwner, logoutClaimLease); err != nil || job != nil {
		t.Fatalf("a second worker raced the terminated notifier's active lease: %v", err)
	}
	expireNotificationLease()
	recovery.instanceRepository = revocationLookupFailure{repo}
	if _, err := recovery.deliverNextQRLogout(ctx, receiptTestOwner); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the notification worker did not retain its job after a failed lookup: %v", err)
	}
	recovery.instanceRepository = repo
	expireNotificationLease()

	entered, release := make(chan string, 1), make(chan struct{})
	brokerRejected := errors.New("fixture broker rejected the notification")
	recovery.rabbitmqProducer = logoutFixtureBroker{publish: func(attempt context.Context, subject, key string) error {
		if _, bounded := attempt.Deadline(); !bounded || subject != id.String()+".loggedout" {
			return errors.New("missing deadline or wrong broker route")
		}
		entered <- key
		select {
		case <-release:
			return brokerRejected
		case <-attempt.Done():
			return attempt.Err()
		}
	}}
	delivery := make(chan error, 1)
	go func() {
		_, err := recovery.deliverNextQRLogout(ctx, receiptTestOwner)
		delivery <- err
	}()
	var eventID string
	select {
	case eventID = <-entered:
	case err := <-delivery:
		t.Fatalf("notification did not reach the broker: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("notification did not attempt the broker")
	}
	var locked uuid.UUID
	lockErr := db.Raw("SELECT id FROM instances WHERE id = ? FOR UPDATE NOWAIT", id).Scan(&locked).Error
	var conflict interface{ SQLState() string }
	if !errors.As(lockErr, &conflict) || conflict.SQLState() != "55P03" {
		t.Fatalf("a route update could pass the dispatch fence: %v", lockErr)
	}
	if err := recovery.resumeQRHistoryRevocation(ctx, devices, receiptTestOwner); err != nil {
		t.Fatalf("broker activity blocked revocation cleanup: %v", err)
	}
	var cleaned int64
	if err := db.Model(&instance_model.QRHistoryRevocation{}).
		Where("instance_id = ? AND credential_fingerprint = ? AND completed_at IS NOT NULL", id, fingerprint).
		Count(&cleaned).Error; err != nil || cleaned != 1 {
		t.Fatalf("cleanup did not complete while the broker was blocked: %v", err)
	}
	close(release)
	if err := <-delivery; !errors.Is(err, brokerRejected) {
		t.Fatalf("broker rejection was acknowledged: %v", err)
	}
	select {
	case event := <-payloads:
		data, _ := event["data"].(map[string]any)
		if event["event"] != "LoggedOut" || event["instanceId"] != id.String() ||
			data["OnConnect"] != (dialect == "postgres") || eventID == "" || event["key"] != eventID {
			t.Fatalf("unexpected recovered connection event type=%v, OnConnect=%v, matching key=%v",
				event["event"], data["OnConnect"], event["key"] == eventID)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no LoggedOut notification after the instance database recovered")
	}
	expireNotificationLease()
	recovery.rabbitmqProducer = logoutFixtureBroker{publish: func(_ context.Context, _, key string) error {
		if key != eventID {
			return errors.New("notification retry changed the event identity")
		}
		return nil
	}}
	recovery.instanceRepository = logoutRouteChangeBeforeCompletion{InstanceRepository: repo, change: func() error {
		return db.Exec("UPDATE instances SET events = 'ALL' WHERE id = ?", id).Error
	}}
	if _, err := recovery.deliverNextQRLogout(ctx, receiptTestOwner); !errors.Is(err, ErrQRPairingPending) {
		t.Fatalf("completion ignored a route changed before the acknowledgement: %v", err)
	}
	recovery.instanceRepository = repo
	expireNotificationLease()
	recovery.rabbitmqProducer = logoutFixtureBroker{publish: func(context.Context, string, string) error {
		t.Fatal("completion retry resent an already confirmed broker notification")
		return nil
	}}
	if _, err := recovery.deliverNextQRLogout(ctx, receiptTestOwner); err != nil {
		t.Fatal(err)
	}
	var notified bool
	if err := db.Raw(`SELECT notification_completed_at IS NOT NULL FROM qr_history_revocations
		WHERE instance_id = ? AND credential_fingerprint = ?`, id, fingerprint).Scan(&notified).Error; err != nil || !notified {
		t.Fatalf("confirmed destinations did not complete the notification: %v", err)
	}
	select {
	case event := <-payloads:
		t.Fatalf("the retry resent a confirmed webhook: %+v", event)
	default:
	}
	if err := devices.DeleteDevice(ctx, device); err != nil {
		t.Fatal(err)
	}
	replacement := devices.NewDevice()
	replacement.ID = &companion
	saveHistoryTestDevice(t, replacement)
	if err := db.Exec("UPDATE instances SET qr_credential_fingerprint = ?, connected = true WHERE id = ?", qrauth.Fingerprint(replacement), id).Error; err != nil {
		t.Fatal(err)
	}
	fresh := historyFixtureClient(t, devices, id, "")
	fresh.instanceRepository = repo
	if !fresh.handleReceiptEvent(receiptHistoryMessage(t, "outbox-replacement")) {
		t.Fatal("auth revocation blocked a different credential with the same JID")
	}
	if err := devices.CompleteHistoryRevocation(ctx, stale); !errors.Is(err, qrauth.ErrHistoryClaim) {
		t.Fatalf("a stale claim could acknowledge the outbox: %v", err)
	}
	if err := recovery.resumeQRHistoryRevocation(ctx, devices, receiptTestOwner); err != nil {
		t.Fatal(err)
	}
	var reconciled bool
	if err := raw.QueryRowContext(ctx, "SELECT reconciled_at IS NOT NULL FROM qr_auth_history_revocation_outbox WHERE instance_id = $1 AND credential_fingerprint = $2", id, fingerprint).Scan(&reconciled); err != nil || !reconciled {
		t.Fatalf("the auth outbox did not acknowledge reconciliation: %v", err)
	}
	var tombstones int64
	if err := db.Model(&instance_model.QRHistoryRevocation{}).Where("instance_id = ? AND credential_fingerprint = ? AND completed_at IS NOT NULL", id, fingerprint).Count(&tombstones).Error; err != nil || tombstones != 1 {
		t.Fatalf("the instance ledger did not complete the exact revocation: %v", err)
	}
	if current, err := repo.GetInstanceByID(id.String()); err != nil || !current.Connected || *current.QRCredentialFingerprint != qrauth.Fingerprint(replacement) {
		t.Fatalf("reconciliation changed the replacement's assignment or status: %v", err)
	}
	if job, _, err := fresh.run.receiptSession.history.Claim(ctx, time.Now(), 30*time.Second); err != nil || job == nil || job.MessageID != "outbox-replacement" {
		t.Fatalf("the replay interfered with the replacement's queue: %v", err)
	}
	if _, err := fresh.run.receiptSession.history.RecordRevocation(ctx, receiptTestOwner, nil); err != nil {
		t.Fatal(err)
	}
	if err := recovery.reconcileQRHistoryRevocation(ctx, devices, receiptTestOwner); err != nil {
		t.Fatal(err)
	}
	legacy, err := repo.ClaimQRLogoutNotification(ctx, receiptTestOwner, logoutClaimLease)
	if err != nil || legacy == nil || legacy.CredentialFingerprint != qrauth.Fingerprint(replacement) || legacy.OnConnect != nil {
		t.Fatalf("a pending pre-upgrade logout was lost or given an invented OnConnect flag: %v", err)
	}
	t.Log("revocation and purge survived process death with the instance store unavailable and reconciled without altering a replacement credential")
}

func rejectQRHistoryNotificationScheduling(t *testing.T, db *gorm.DB) func() {
	t.Helper()
	if err := db.Exec(`CREATE FUNCTION reject_fixture_notification() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN RAISE EXCEPTION 'fixture notification update rejected'; END;
		$$;
		CREATE TRIGGER reject_fixture_notification BEFORE UPDATE OF notification_due_at ON qr_history_revocations
		FOR EACH ROW EXECUTE FUNCTION reject_fixture_notification();
		CREATE TRIGGER reject_fixture_notification_insert BEFORE INSERT ON qr_history_revocations
		FOR EACH ROW WHEN (NEW.notification_due_at IS NOT NULL) EXECUTE FUNCTION reject_fixture_notification()`).Error; err != nil {
		t.Fatal(err)
	}
	return func() {
		if err := db.Exec(`DROP TRIGGER reject_fixture_notification ON qr_history_revocations;
			DROP TRIGGER reject_fixture_notification_insert ON qr_history_revocations; DROP FUNCTION reject_fixture_notification()`).Error; err != nil {
			t.Fatal(err)
		}
	}
}

func checkAuthDeliveryFence(t *testing.T, queue *qrauth.HistoryQueue, job *qrauth.HistoryJob,
	id uuid.UUID, proof qrauth.PairingAttempt, schema, dir, dialect string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	_, other, _ := openReceiptFixtureStore(t, dialect, dir, schema, false)
	started, release := make(chan struct{}), make(chan struct{})
	result := make(chan error, 1)
	go func() {
		result <- queue.WithPublication(ctx, job, func(ctx context.Context) error {
			close(started)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-started:
	case err := <-result:
		t.Fatalf("could not start a fenced history delivery: %v", err)
	}
	probe, stop := context.WithTimeout(ctx, 120*time.Millisecond)
	_, err := other.HistoryQueue(id, proof).RecordRevocation(probe, receiptTestOwner, nil)
	stop()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("another authentication pool committed a revocation during a delivery: %v", err)
	}
	if err := other.HistoryQueue(uuid.New(), proof).Enqueue(ctx, "unrelated", []byte("fixture")); err != nil {
		t.Fatalf("an in-flight delivery blocked another SQLite/PostgreSQL history write: %v", err)
	}
	close(release)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func checkAtomicLogoutAfterProcessDeath(t *testing.T, db *gorm.DB, schema string) {
	t.Helper()
	ctx := t.Context()
	id, storeID, generation := uuid.New(), uuid.New(), uuid.New()
	fingerprint := strings.Repeat("a", 64)
	owner := "atomic-logout-" + id.String()
	received := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var event struct {
			Event      string
			InstanceID string
			Data       struct{ OnConnect bool }
		}
		if err := json.NewDecoder(r.Body).Decode(&event); err != nil ||
			event.Event != "LoggedOut" || event.InstanceID != id.String() || !event.Data.OnConnect {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		received <- r.Header.Get("Idempotency-Key")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	if err := db.Create(&instance_model.Instance{
		Id: id.String(), Name: id.String(), Token: id.String(), ClientName: owner, Connected: true,
		Jid: "15551234567:42@s.whatsapp.net", Events: "CONNECTION", Webhook: server.URL,
	}).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("UPDATE instances SET qr_auth_store_id = ?, qr_auth_generation = ?, qr_credential_fingerprint = ? WHERE id = ?",
		storeID, generation, fingerprint, id).Error; err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(`CREATE FUNCTION reject_separate_atomic_logout_write() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'fixture rejects scheduling outside the proof insert'; END $$;
		CREATE TRIGGER reject_atomic_logout_due BEFORE INSERT OR UPDATE OF notification_due_at ON qr_history_revocations
		FOR EACH ROW WHEN (NEW.notification_due_at IS NOT NULL) EXECUTE FUNCTION reject_separate_atomic_logout_write();
		CREATE TRIGGER reject_atomic_logout_pending_update BEFORE UPDATE OF notification_pending_at ON qr_history_revocations
		FOR EACH ROW WHEN (NEW.notification_pending_at IS NOT NULL) EXECUTE FUNCTION reject_separate_atomic_logout_write()`).Error; err != nil {
		t.Fatal(err)
	}
	defer db.Exec(`DROP TRIGGER reject_atomic_logout_due ON qr_history_revocations;
		DROP TRIGGER reject_atomic_logout_pending_update ON qr_history_revocations; DROP FUNCTION reject_separate_atomic_logout_write()`)
	lock := db.Begin()
	defer lock.Rollback()
	if err := lock.Exec("LOCK TABLE qr_logout_intents IN ACCESS EXCLUSIVE MODE").Error; err != nil {
		t.Fatal(err)
	}
	killAfterQRHistoryRevocation(t, schema, id, "EVOLUTION_QR_ATOMIC_LOGOUT=1")
	repo := instance_repository.NewInstanceRepository(db)
	if saved, err := repo.GetInstanceByID(id.String()); err != nil || saved.Connected {
		t.Fatalf("the instance did not stay disconnected after process death: %v", err)
	}
	if err := db.Exec("ALTER TABLE qr_history_revocations DISABLE TRIGGER reject_atomic_logout_due").Error; err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{ClientName: owner, LogDirectory: t.TempDir()}
	worker := &whatsmeowService{
		config: cfg, instanceRepository: repo, loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
		webhookProducer: webhook_producer.NewWebhookProducer("", nil),
	}
	if delivered, err := worker.deliverNextQRLogout(ctx, owner); err != nil || !delivered {
		t.Fatalf("a new worker could not recover the committed LoggedOut notice: %v", err)
	}
	select {
	case key := <-received:
		if key == "" {
			t.Fatal("the recovered webhook had no idempotency key")
		}
	default:
		t.Fatal("the recovered notice did not reach the webhook")
	}
	if delivered, err := worker.deliverNextQRLogout(ctx, owner); err != nil || delivered {
		t.Fatalf("the completed notice was still available: delivered=%t, err=%v", delivered, err)
	}
}

func recordQRHistoryRevocationChild(t *testing.T, repo instance_repository.InstanceRepository, id string) {
	t.Helper()
	instance, err := repo.GetInstanceByID(id)
	if err != nil {
		t.Fatal(err)
	}
	jid, err := types.ParseJID(instance.Jid)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cfg := &config.Config{ClientName: instance.ClientName, LogDirectory: t.TempDir()}
	client := &MyClient{
		userID: id, config: cfg, instanceRepository: repo, loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
		run: &clientRun{ctx: ctx, cancel: cancel, writes: &instanceWrites{}, receiptSession: &receiptSession{
			restored: &qrauth.PairingAttempt{
				Identity: qrauth.Identity{StoreID: *instance.QRAuthStoreID, Generation: *instance.QRAuthGeneration},
				JID:      jid, Fingerprint: *instance.QRCredentialFingerprint,
			},
		}},
	}
	if os.Getenv("EVOLUTION_QR_INTERRUPT_LIVE_LOGOUT") == "1" {
		onConnect := true
		updated, err := repo.RecordQRHistoryRevocation(ctx, instance_model.QRHistoryRevocation{
			InstanceID: uuid.MustParse(id), AuthStoreID: *instance.QRAuthStoreID, AuthGeneration: *instance.QRAuthGeneration,
			JID: jid.String(), CredentialFingerprint: *instance.QRCredentialFingerprint, ClientName: instance.ClientName,
			OnConnect: &onConnect, NotifyLogout: true,
		}, historyRevocationReason.String())
		if err != nil || !updated {
			t.Fatalf("the revocation transaction did not commit the fallback: %v", err)
		}
		fmt.Println(revocationCommitted)
		time.Sleep(30 * time.Second)
		return
	}
	cancel()
	client.run.writes.mu.Lock()
	client.handleReceiptEvent(&events.LoggedOut{Reason: events.ConnectFailureLoggedOut})
	client.run.writes.mu.Unlock()
	if saved, err := repo.GetInstanceByID(id); err != nil || saved.Connected {
		t.Fatalf("the callback did not persist revocation: %v", err)
	}
	fmt.Println(revocationCommitted)
	time.Sleep(30 * time.Second)
}

func checkStagedLiveLogoutAfterProcessDeath(t *testing.T, db *gorm.DB, repo instance_repository.InstanceRepository, schema string) {
	t.Helper()
	ctx, id := t.Context(), uuid.New()
	const owner = "staged-logout-fixture"
	received := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var notice struct {
			Event, InstanceID string
			Data              struct{ OnConnect bool }
		}
		if err := json.NewDecoder(r.Body).Decode(&notice); err != nil || notice.Event != "LoggedOut" ||
			notice.InstanceID != id.String() || !notice.Data.OnConnect {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		received <- r.Header.Get("Idempotency-Key")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	instance := instance_model.Instance{Id: id.String(), Name: id.String(), Token: id.String(), ClientName: owner,
		Jid: "15551234567:47@s.whatsapp.net", Connected: true, Events: "CONNECTION", Webhook: server.URL}
	if err := db.Create(&instance).Error; err != nil {
		t.Fatal(err)
	}
	proof := instance_model.QRHistoryRevocation{
		InstanceID: id, AuthStoreID: uuid.New(), AuthGeneration: uuid.New(), JID: instance.Jid,
		CredentialFingerprint: strings.Repeat("b", 64), ClientName: owner, NotifyLogout: true,
	}
	if err := db.Exec("UPDATE instances SET qr_auth_store_id = ?, qr_auth_generation = ?, qr_credential_fingerprint = ? WHERE id = ?",
		proof.AuthStoreID, proof.AuthGeneration, proof.CredentialFingerprint, id).Error; err != nil {
		t.Fatal(err)
	}
	if err := repo.RecordQRLogoutFallback(ctx, proof); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec("ALTER TABLE qr_history_revocations RENAME COLUMN notification_due_at TO fixture_due_at; ALTER TABLE qr_logout_intents RENAME TO fixture_logout_intents").Error; err != nil {
		t.Fatal(err)
	}
	killAfterQRHistoryRevocation(t, schema, id, "EVOLUTION_QR_INTERRUPT_LIVE_LOGOUT=1")
	cfg := &config.Config{ClientName: owner, LogDirectory: t.TempDir()}
	worker := &whatsmeowService{config: cfg, instanceRepository: repo, loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
		webhookProducer: webhook_producer.NewWebhookProducer("", nil)}
	// Polling before the outbox schema returns must keep the only notice.
	_ = worker.resumeQRLogoutFallbacks(ctx, owner, nil)
	if pending, err := repo.PendingQRLogoutFallbacks(ctx, owner); err != nil || len(pending) != 1 {
		t.Fatalf("the relay discarded a notice before the outbox was ready: %v", err)
	}
	saved := proof
	saved.InstanceID = uuid.New()
	saved.ClientName = "staged-auth-fixture"
	saved.JID = "15551234567:48@s.whatsapp.net"
	saved.AuthNoticeRetained = true
	if err := db.Exec(`INSERT INTO instances (id, name, token, jid, client_name, connected,
		qr_auth_store_id, qr_auth_generation, qr_credential_fingerprint) VALUES (?, ?, ?, ?, ?, true, ?, ?, ?)`,
		saved.InstanceID, saved.InstanceID.String(), saved.InstanceID.String(), saved.JID, saved.ClientName,
		saved.AuthStoreID, saved.AuthGeneration, saved.CredentialFingerprint).Error; err != nil {
		t.Fatal(err)
	}
	if err := repo.RecordQRLogoutFallback(ctx, saved); err != nil {
		t.Fatal(err)
	}
	t.Run("replaying a retained notice skips the duplicate write", func(t *testing.T) {
		lock := db.Begin()
		defer lock.Rollback()
		if err := lock.Exec("SELECT 1 FROM qr_logout_fallbacks WHERE instance_id = ? FOR UPDATE", saved.InstanceID).Error; err != nil {
			t.Fatal(err)
		}
		deadline, cancel := context.WithTimeout(t.Context(), 350*time.Millisecond)
		defer cancel()
		retained := saved
		retained.AuthNoticeRetained = false
		if updated, err := repo.RecordQRHistoryRevocation(deadline, retained, historyRevocationReason.String()); !updated || err != nil {
			t.Fatalf("replaying a durable notice waited for a duplicate write: %v", err)
		}
	})
	t.Run("busy fallback leaves time to commit the proof", func(t *testing.T) {
		if err := db.Exec("UPDATE instances SET connected = true WHERE id = ?", saved.InstanceID).Error; err != nil {
			t.Fatal(err)
		}
		lock := db.Begin()
		defer lock.Rollback()
		if err := lock.Exec("SELECT 1 FROM qr_logout_fallbacks WHERE instance_id = ? FOR UPDATE", saved.InstanceID).Error; err != nil {
			t.Fatal(err)
		}
		deadline, cancel := context.WithTimeout(t.Context(), 800*time.Millisecond)
		defer cancel()
		withMetadata := saved
		onConnect := true
		withMetadata.OnConnect = &onConnect
		if updated, err := repo.RecordQRHistoryRevocation(deadline, withMetadata, historyRevocationReason.String()); !updated || !errors.Is(err, instance_repository.ErrQRLogoutNotificationSchema) {
			t.Fatalf("the durable auth notice did not allow the offline update: %v", err)
		}
		if instance, err := repo.GetInstanceByID(saved.InstanceID.String()); err != nil || instance.Connected {
			t.Fatalf("the fallback lock rolled back the offline update: %v", err)
		}
	})
	t.Run("the only notice keeps the remaining write budget", func(t *testing.T) {
		if err := db.Exec("UPDATE instances SET connected = true WHERE id = ?", saved.InstanceID).Error; err != nil {
			t.Fatal(err)
		}
		lock := db.Begin()
		if err := lock.Exec("SELECT 1 FROM qr_logout_fallbacks WHERE instance_id = ? FOR UPDATE", saved.InstanceID).Error; err != nil {
			lock.Rollback()
			t.Fatal(err)
		}
		released := make(chan error, 1)
		time.AfterFunc(650*time.Millisecond, func() { released <- lock.Rollback().Error })
		deadline, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		onlyCopy := saved
		onlyCopy.AuthNoticeRetained = false
		onConnect := true
		onlyCopy.OnConnect = &onConnect
		updated, err := repo.RecordQRHistoryRevocation(deadline, onlyCopy, historyRevocationReason.String())
		if releaseErr := <-released; releaseErr != nil {
			t.Fatal(releaseErr)
		}
		if !updated || err != nil {
			t.Fatalf("the only fallback could not use the remaining write budget: %v", err)
		}
		if err := repo.ClearQRLogoutFallback(t.Context(), onlyCopy); err != nil {
			t.Fatal(err)
		}
	})
	if err := db.Exec("ALTER TABLE qr_history_revocations RENAME COLUMN fixture_due_at TO notification_due_at; ALTER TABLE fixture_logout_intents RENAME TO qr_logout_intents").Error; err != nil {
		t.Fatal(err)
	}
	var staged instance_model.QRLogoutFallback
	if err := db.Where("instance_id = ?", id).Take(&staged).Error; err != nil || staged.OnConnect == nil || !*staged.OnConnect {
		t.Fatalf("a retryable notice with its metadata was not retained: %v", err)
	}
	stopClaims := make(chan struct{})
	close(stopClaims)
	if err := worker.resumeQRLogoutFallbacks(ctx, owner, stopClaims); err != nil {
		t.Fatal(err)
	}
	if pending, err := repo.PendingQRLogoutFallbacks(ctx, owner); err != nil || len(pending) != 1 {
		t.Fatalf("the startup worker transferred the notice after being stopped: %v", err)
	}
	authReplay := staged.Revocation()
	authReplay.OnConnect = nil
	t.Run("a locked fallback preserves its first metadata", func(t *testing.T) {
		lock := db.Begin()
		defer lock.Rollback()
		if err := lock.Exec("LOCK TABLE qr_logout_fallbacks IN ACCESS EXCLUSIVE MODE").Error; err != nil {
			t.Fatal(err)
		}
		deadline, cancel := context.WithTimeout(t.Context(), 350*time.Millisecond)
		defer cancel()
		if _, err := repo.RecordQRHistoryRevocation(deadline, authReplay, historyRevocationReason.String()); !errors.Is(err, instance_repository.ErrQRLogoutMetadataBusy) {
			t.Fatalf("the replay scheduled before it could verify the first metadata: %v", err)
		}
	})
	aLaterValue := false
	authReplay.OnConnect = &aLaterValue
	if _, err := repo.RecordQRHistoryRevocation(ctx, authReplay, historyRevocationReason.String()); err != nil {
		t.Fatal(err)
	}
	if delivered, err := worker.deliverNextQRLogout(ctx, owner); err != nil || !delivered {
		t.Fatalf("the interrupted live notice could not be retried after cutover: %v", err)
	}
	select {
	case key := <-received:
		if key == "" {
			t.Fatal("the recovered notice lacked an idempotency key")
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	default:
		t.Fatal("the recovered notice did not reach the webhook")
	}
	if err := worker.resumeQRLogoutFallbacks(ctx, owner, nil); err != nil {
		t.Fatal(err)
	}
	if delivered, err := worker.deliverNextQRLogout(ctx, owner); err != nil || delivered {
		t.Fatalf("transferring the fallback published a duplicate notice: %v", err)
	}
	t.Run("fallback metadata arrives after scheduling", func(t *testing.T) {
		ctx := t.Context()
		if _, err := repo.RecordQRHistoryRevocation(ctx, saved, historyRevocationReason.String()); err != nil {
			t.Fatal(err)
		}
		job, err := repo.ClaimQRLogoutNotification(ctx, saved.ClientName, time.Minute)
		if err != nil || job == nil || job.OnConnect != nil {
			t.Fatalf("expected to claim a notification with missing metadata: %v", err)
		}
		newer := saved
		onConnect := true
		newer.OnConnect = &onConnect
		if err := repo.RecordQRLogoutFallback(ctx, newer); err != nil {
			t.Fatal(err)
		}
		if err := repo.ClearQRLogoutFallback(ctx, saved); err != nil {
			t.Fatal(err)
		}
		if rows, err := repo.PendingQRLogoutFallbacks(ctx, saved.ClientName); err != nil || len(rows) != 1 {
			t.Fatalf("the stale relay discarded newer metadata: %v", err)
		}
		t.Run("busy metadata lets the worker release the lease", func(t *testing.T) {
			lock := db.Begin()
			defer lock.Rollback()
			if err := lock.Exec("LOCK TABLE qr_logout_fallbacks IN ACCESS EXCLUSIVE MODE").Error; err != nil {
				t.Fatal(err)
			}
			read, cancel := context.WithTimeout(t.Context(), 350*time.Millisecond)
			defer cancel()
			err := repo.WithQRLogoutAssignment(read, job, func(_ *instance_model.Instance, _ *bool) error {
				return errors.New("the locked metadata could not be read")
			})
			if !errors.Is(err, instance_repository.ErrQRLogoutMetadataBusy) || read.Err() != nil {
				t.Fatalf("metadata lock did not leave time to retry the claim: %v", err)
			}
		})
		if err := repo.WithQRLogoutAssignment(ctx, job, func(_ *instance_model.Instance, value *bool) error {
			if value == nil || !*value {
				return errors.New("the claimed notification did not recover the newer metadata")
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
}

func killAfterQRHistoryRevocation(t *testing.T, schema string, id uuid.UUID, extra ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestQRHistoryRevocationResumesAfterProcessDeath$")
	cmd.Env = append(os.Environ(), "EVOLUTION_QR_REVOCATION_SCHEMA="+schema, "EVOLUTION_QR_REVOCATION_ID="+id.String())
	cmd.Env = append(cmd.Env, extra...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(stdout)
	var diagnostics string
	for scanner.Scan() {
		if scanner.Text() == revocationCommitted {
			if err := cmd.Process.Kill(); err != nil {
				_ = cmd.Wait()
				t.Fatal(err)
			}
			if err := cmd.Wait(); err == nil {
				t.Fatal("the revocation process unexpectedly exited cleanly")
			}
			return
		}
		diagnostics += scanner.Text() + "\n"
	}
	_ = cmd.Wait()
	t.Fatalf("the revocation process exited before its durable write: %s", diagnostics)
}

func TestQRHistoryRevocationPersistsWithoutAuthMetadata(t *testing.T) {
	for _, dialect := range []string{"sqlite", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			ctx := t.Context()
			schema := "revocation_metadata_" + uuid.NewString()[:8]
			raw, devices, _ := openReceiptFixtureStore(t, dialect, t.TempDir(), schema, true)
			if err := qrauth.Migrate(ctx, raw, dialect); err != nil {
				t.Fatal(err)
			}
			identity := qrauth.Identity{StoreID: uuid.New(), Generation: uuid.New()}
			if _, err := raw.ExecContext(ctx, "INSERT INTO qr_auth_store_identity VALUES (1, $1, $2)", identity.StoreID, identity.Generation); err != nil {
				t.Fatal(err)
			}
			var fixtures []string
			if dialect == "postgres" {
				fixtures = []string{
					`CREATE FUNCTION reject_auth_notice() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
						IF NEW.on_connect IS NOT NULL THEN RAISE EXCEPTION 'fixture metadata rejected'; END IF;
						RETURN NEW;
					END $$`,
					`CREATE TRIGGER reject_auth_notice BEFORE INSERT OR UPDATE ON qr_auth_history_revocation_outbox
						FOR EACH ROW EXECUTE FUNCTION reject_auth_notice()`,
				}
			} else {
				fixtures = []string{
					`CREATE TRIGGER reject_auth_notice BEFORE INSERT ON qr_auth_history_revocation_outbox
						WHEN NEW.on_connect IS NOT NULL BEGIN SELECT RAISE(ABORT, 'fixture metadata rejected'); END`,
				}
			}
			for _, statement := range fixtures {
				if _, err := raw.ExecContext(ctx, statement); err != nil {
					t.Fatal(err)
				}
			}
			jid, err := types.ParseJID(historyFixtureJID)
			if err != nil {
				t.Fatal(err)
			}
			id := uuid.New()
			proof := qrauth.PairingAttempt{Identity: identity, JID: jid, Fingerprint: strings.Repeat("a", 64)}
			onConnect := true
			saved, err := devices.HistoryQueue(id, proof).RecordRevocation(ctx, receiptTestOwner, &onConnect)
			if err != nil || saved {
				t.Fatalf("expected the proof to commit without its rejected metadata, saved=%t: %v", saved, err)
			}
			job, err := devices.ClaimHistoryRevocation(ctx, receiptTestOwner, time.Minute)
			if err != nil || job == nil || job.InstanceID != id || job.Proof != proof || job.OnConnect != nil {
				t.Fatalf("a new worker could not claim the exact persisted proof: %+v, %v", job, err)
			}
		})
	}
}
