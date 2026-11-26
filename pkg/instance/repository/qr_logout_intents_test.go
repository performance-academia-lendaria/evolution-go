package instance_repository

import (
	"strings"
	"testing"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/google/uuid"
)

func TestQRLogoutIntentKeepsMetadataOnDirectRetry(t *testing.T) {
	ctx := t.Context()
	db := newQRPostgresTestDB(t)
	if err := db.AutoMigrate(&instance_model.QRInstanceState{}); err != nil {
		t.Fatal(err)
	}
	if err := db.Exec(QRHistoryRevocationSchema).Error; err != nil {
		t.Fatal(err)
	}
	id, store, generation := uuid.New(), uuid.New(), uuid.New()
	owner := "intent-test-" + id.String()
	jid, fingerprint := "15551234567:42@s.whatsapp.net", strings.Repeat("a", 64)
	if err := db.Exec(`INSERT INTO instances (id, name, token, jid, client_name, connected,
		qr_auth_store_id, qr_auth_generation, qr_credential_fingerprint)
		VALUES (?, ?, ?, ?, ?, true, ?, ?, ?)`,
		id, owner, owner, jid, owner, store, generation, fingerprint).Error; err != nil {
		t.Fatal(err)
	}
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
	repo := NewInstanceRepository(db)
	onConnect := true
	proof := instance_model.QRHistoryRevocation{
		InstanceID: id, AuthStoreID: store, AuthGeneration: generation, JID: jid, CredentialFingerprint: fingerprint,
		ClientName: owner, OnConnect: &onConnect, NotifyLogout: true,
	}
	if current, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); err != nil || !current {
		t.Fatalf("could not preserve the original intent: %v", err)
	}
	if err := db.Exec("DROP TRIGGER reject_test_intent_schedule ON qr_history_revocations").Error; err != nil {
		t.Fatal(err)
	}
	proof.OnConnect = nil // The auth outbox could save the proof without metadata.
	if _, err := repo.RecordQRHistoryRevocation(ctx, proof, "LoggedOut"); err != nil {
		t.Fatal(err)
	}
	notice, err := repo.ClaimQRLogoutNotification(ctx, owner, time.Minute)
	if err != nil || notice == nil || notice.InstanceID != id || notice.OnConnect == nil || !*notice.OnConnect {
		t.Fatalf("direct scheduling overtook the metadata saved in the intent: %v", err)
	}
}
