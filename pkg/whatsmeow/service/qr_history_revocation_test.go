package whatsmeow_service

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/patrickmn/go-cache"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

const revocationCommitted = "QR history revocation committed"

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
	connection := stdlib.OpenDB(*target)
	defer connection.Close()
	db, err := gorm.Open(postgres.New(postgres.Config{Conn: connection}), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	repo := instance_repository.NewInstanceRepository(db)
	if childID != "" {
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
	for _, dialect := range []string{"sqlite", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			ctx := t.Context()
			id := uuid.New()
			raw, devices, _ := openReceiptFixtureStore(t, dialect, t.TempDir(), schema+"_auth_"+uuid.NewString()[:8], true)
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
				result <- repo.WithQRActiveHistory(fence, opened, func() error {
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
			if _, err := client.recordRevokedReceiptHistory(&events.LoggedOut{Reason: events.ConnectFailureMainDeviceGone}); err != nil {
				t.Fatal(err)
			}
			if job, err := repo.ClaimQRHistoryRevocation(ctx, receiptTestOwner); err != nil || job != nil {
				t.Fatalf("ambiguous logout scheduled cleanup: %v", err)
			}
			killAfterQRHistoryRevocation(t, schema, id)
			if current, err := repo.GetInstanceByID(id.String()); err != nil || current.Connected {
				t.Fatalf("same commit did not mark the revoked credential offline: %v", err)
			}
			if err := repo.WithQRActiveHistory(ctx, opened, func() error {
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
			offline := &whatsmeowService{config: client.config, instanceRepository: repo, exPath: t.TempDir()}
			if err := offline.resumeQRHistoryRevocation(ctx, receiptTestOwner); err == nil {
				t.Fatal("the worker completed cleanup with an unavailable auth store")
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
			recovery := &whatsmeowService{config: client.config, instanceRepository: repo, deviceStore: deviceStoreInitializer{receipt: devices}}
			if err := recovery.resumeQRHistoryRevocation(ctx, receiptTestOwner); err != nil {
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
			if _, err := client.recordRevokedReceiptHistory(&events.LoggedOut{Reason: events.ConnectFailureLoggedOut}); err != nil {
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
			if _, err := newClient.recordRevokedReceiptHistory(&events.LoggedOut{Reason: events.ConnectFailureLoggedOut}); !errors.Is(err, instance_repository.ErrQRHistoryRevocationSchema) {
				t.Fatalf("missing migration did not defer the exact verified revocation: %v", err)
			}
			if err := raw.QueryRowContext(ctx, "SELECT count(*) FROM qr_auth_history_notifications WHERE instance_id = $1", id).Scan(&kept); err != nil || kept != 0 {
				t.Fatalf("missing migration left reachable revoked history on disk: count=%d error=%v", kept, err)
			}
			if current, err := repo.GetInstanceByID(id.String()); err != nil || current.Connected {
				t.Fatalf("fallback left the exact revoked credential marked online: %v", err)
			}
			if err := db.Exec("ALTER TABLE fixture_history_revocations RENAME TO qr_history_revocations").Error; err != nil {
				t.Fatal(err)
			}
			recovery.retryDeferredHistoryRevocations(ctx)
			if current, err := repo.GetInstanceByID(id.String()); err != nil || current.Connected {
				t.Fatalf("the socket-independent retry did not record the revocation: %v", err)
			}
			if err := recovery.resumeQRHistoryRevocation(ctx, receiptTestOwner); err != nil {
				t.Fatal(err)
			}
			var fallbackCompleted int64
			if err := db.Model(&instance_model.QRHistoryRevocation{}).
				Where("instance_id = ? AND auth_store_id = ? AND auth_generation = ? AND jid = ? AND credential_fingerprint = ? AND client_name = ? AND completed_at IS NOT NULL",
					id, identity.StoreID, identity.Generation, jid.String(), newFingerprint, receiptTestOwner).
				Count(&fallbackCompleted).Error; err != nil || fallbackCompleted != 1 {
				t.Fatalf("deferred cleanup did not complete the durable entry for the replacement credential: %v", err)
			}
			t.Log("recovered durable cleanup after killing the socket process, covering failed attempts and replacement isolation")
		})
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
	cancel()
	cfg := &config.Config{ClientName: receiptTestOwner, LogDirectory: t.TempDir()}
	client := &MyClient{
		userID: id, config: cfg, instanceRepository: repo, loggerWrapper: logger_wrapper.NewLoggerManager(cfg),
		run: &clientRun{ctx: ctx, cancel: cancel, writes: &instanceWrites{}, receiptSession: &receiptSession{
			restored: &qrauth.PairingAttempt{
				Identity: qrauth.Identity{StoreID: *instance.QRAuthStoreID, Generation: *instance.QRAuthGeneration},
				JID:      jid, Fingerprint: *instance.QRCredentialFingerprint,
			},
		}},
	}
	client.run.writes.mu.Lock()
	client.handleReceiptEvent(&events.LoggedOut{Reason: events.ConnectFailureLoggedOut})
	client.run.writes.mu.Unlock()
	if saved, err := repo.GetInstanceByID(id); err != nil || saved.Connected {
		t.Fatalf("the callback did not persist revocation: %v", err)
	}
	fmt.Println(revocationCommitted)
	time.Sleep(30 * time.Second)
}

func killAfterQRHistoryRevocation(t *testing.T, schema string, id uuid.UUID) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, exe, "-test.run=^TestQRHistoryRevocationResumesAfterProcessDeath$")
	cmd.Env = append(os.Environ(), "EVOLUTION_QR_REVOCATION_SCHEMA="+schema, "EVOLUTION_QR_REVOCATION_ID="+id.String())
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
