package instance_repository

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.mau.fi/whatsmeow/types/events"
	"gorm.io/gorm"
)

func credentialSaved(context.Context, instance_model.QRPairingCheckpoint) (bool, error) {
	return true, nil
}

func TestResetRejectedPairingDetachesWithoutConfirmingUnlink(t *testing.T) {
	db := newQRPostgresTestDB(t)
	if err := db.AutoMigrate(&instance_model.QRInstanceState{}); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	repo := NewInstanceRepository(db)
	id, alias, owner := uuid.NewString(), uuid.NewString(), "reset-fixture-"+uuid.NewString()
	jid, reason := id+":49@s.whatsapp.net", events.ConnectFailureMainDeviceGone.String()
	fingerprint := strings.Repeat("a", 64)
	for _, instanceID := range []string{id, alias} {
		if _, err := repo.Create(instance_model.Instance{Id: instanceID, Name: instanceID, Token: instanceID,
			ClientName: owner, Jid: jid, Connected: instanceID == id, DisconnectReason: reason}); err != nil {
			t.Fatal(err)
		}
	}
	command := QRDelete{InstanceID: alias, OperationID: uuid.NewString(), ClientName: owner, Agent: alias, Fingerprint: fingerprint,
		Force: true, LookupUnlinkCredential: func(context.Context, string) (instance_model.QRUnlinkCredential, error) {
			return instance_model.QRUnlinkCredential{Fingerprint: fingerprint}, nil
		}}
	if outcome, _, err := repo.DeleteQR(ctx, command, nil); err != nil || outcome != QRDeleted {
		t.Fatalf("could not retain the alias's pending unlink: %v", err)
	}
	if err := repo.ResetRejectedPairing(ctx, id, owner); !errors.Is(err, ErrQRCommandConflict) {
		t.Fatalf("the reset accepted a connected instance: %v", err)
	}
	if err := db.Exec(`UPDATE instances SET connected = false, qr_auth_store_id = ?,
		qr_auth_generation = ?, qr_credential_fingerprint = ?, qr_lease_owner = ?, qr_lease_expires_at = ? WHERE id = ?`,
		uuid.New(), uuid.New(), fingerprint, uuid.New(), time.Now().Add(time.Minute), id).Error; err != nil {
		t.Fatal(err)
	}
	if err := repo.ResetRejectedPairing(ctx, id, owner); !errors.Is(err, ErrQRCommandConflict) {
		t.Fatalf("the reset detached an active lease: %v", err)
	}
	if err := db.Exec("UPDATE instances SET qr_lease_owner = NULL WHERE id = ?", id).Error; err != nil {
		t.Fatal(err)
	}
	if err := repo.ResetRejectedPairing(ctx, id, "different-host"); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("the reset allowed a foreign host: %v", err)
	}
	if err := repo.UpdateConnected(id, false, "unclassified pairing failure"); err != nil {
		t.Fatal(err)
	}
	if err := repo.ResetRejectedPairing(ctx, id, owner); !errors.Is(err, ErrQRCommandConflict) {
		t.Fatalf("the reset accepted a different reason: %v", err)
	}
	if err := repo.UpdateConnected(id, false, reason); err != nil {
		t.Fatal(err)
	}
	if err := repo.UpdateConnected(id, false, "Reconnecting"); err != nil {
		t.Fatal(err)
	}
	if err := repo.ResetRejectedPairing(ctx, id, owner); err != nil {
		t.Fatal(err)
	}
	current, err := repo.GetInstanceByID(id)
	if err != nil || current.Jid != "" || current.HasQRAuthProof() {
		t.Fatalf("the rejected companion was still assigned: %v", err)
	}
	job, err := repo.ClaimQRUnlink(ctx, owner, time.Now())
	if err != nil || job == nil || job.InstanceID != alias || job.UnlinkCompletedAt != nil {
		t.Fatalf("the reset acknowledged the unverified device unlink: %v", err)
	}
	nextJID, attempt := id+":50@s.whatsapp.net", uuid.NewString()
	if err := repo.ReserveQRPairing(ctx, id, owner, "", nextJID, attempt); err != nil {
		t.Fatalf("a new companion could not reserve pairing: %v", err)
	}
	if err := repo.ResetRejectedPairing(ctx, id, owner); !errors.Is(err, ErrQRCommandConflict) {
		t.Fatalf("the reset cleared a still-unverified reservation: %v", err)
	}
	if err := repo.BeginQRPairingCredential(ctx, id, owner, nextJID, attempt, fingerprint); err != nil {
		t.Fatal(err)
	}
	if err := repo.ResolveQRPairingReservation(ctx, id, owner, nextJID, attempt, credentialSaved); err != nil {
		t.Fatal(err)
	}
	unknownLogout := events.ConnectFailureUnknownLogout.String()
	if err := repo.UpdateConnected(id, false, unknownLogout); err != nil {
		t.Fatal(err)
	}
	if err := repo.UpdateConnected(id, false, "Reconnecting"); err != nil {
		t.Fatal(err)
	}
	if err := repo.ResetRejectedPairing(ctx, id, owner); err != nil {
		t.Fatalf("the 406 rejection could not detach the recovered assignment: %v", err)
	}
	current, err = repo.GetInstanceByID(id)
	if err != nil || current.PendingPairingJID != nil || current.PendingPairingCheckpoint != nil {
		t.Fatalf("the 406 rejection left the verified credential assigned: %v", err)
	}
}

func TestQRAdvisoryTransactionsReadAfterAcquiringTheLock(t *testing.T) {
	db := newQRPostgresTestDB(t)
	if err := db.Connection(func(conn *gorm.DB) error {
		if err := conn.Exec("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ").Error; err != nil {
			return err
		}
		defer conn.Exec("RESET default_transaction_isolation")
		repo := &instanceRepository{db: conn}
		return repo.withQRInstance(t.Context(), uuid.NewString(), func(tx *gorm.DB) error {
			var isolation string
			if err := tx.Raw("SHOW transaction_isolation").Scan(&isolation).Error; err != nil {
				return err
			}
			if isolation != "read committed" {
				t.Errorf("a lock-based transaction can keep an old snapshot: %q", isolation)
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
}

func TestQRReceiptRequiresProofColumnsAndBindingInTheInstanceSchema(t *testing.T) {
	db := newQRPostgresTestDB(t)
	ctx := t.Context()
	fixtureDone := errors.New("roll back private fixture schemas")
	err := db.Transaction(func(tx *gorm.DB) error {
		primary := pgx.Identifier{"qr_owner_" + uuid.NewString()[:8]}.Sanitize()
		fallback := pgx.Identifier{"qr_binding_" + uuid.NewString()[:8]}.Sanitize()
		if err := tx.Exec("CREATE SCHEMA " + primary).Error; err != nil {
			return err
		}
		if err := tx.Exec("SET LOCAL search_path TO " + primary).Error; err != nil {
			return err
		}
		if err := tx.AutoMigrate(&instance_model.Instance{}); err != nil {
			return err
		}
		if err := tx.Exec("CREATE SCHEMA " + fallback).Error; err != nil {
			return err
		}
		if err := tx.Exec("SET LOCAL search_path TO " + fallback).Error; err != nil {
			return err
		}
		if err := tx.AutoMigrate(&instance_model.QRAuthStoreBinding{}); err != nil {
			return err
		}
		verified := time.Now().UTC()
		binding := instance_model.QRAuthStoreBinding{
			StoreID: uuid.New(), Generation: uuid.New(), Status: "active", VerifiedAt: &verified,
		}
		if err := tx.Create(&binding).Error; err != nil {
			return err
		}
		if err := tx.Exec("SET LOCAL search_path TO " + primary + ", " + fallback).Error; err != nil {
			return err
		}
		repo := NewInstanceRepository(tx)
		if err := repo.CheckQRAuthStore(ctx, binding.StoreID, binding.Generation); !errors.Is(err, ErrQRPairingCredentialUncertain) {
			t.Errorf("authorization fell back to another schema: %v", err)
		}
		if err := tx.Exec("ALTER TABLE " + fallback + ".qr_auth_store_bindings SET SCHEMA " + primary).Error; err != nil {
			return err
		}
		if err := repo.CheckQRAuthStore(ctx, binding.StoreID, binding.Generation); !errors.Is(err, ErrQRPairingCredentialUncertain) {
			t.Errorf("authorization accepted a schema without promoted proof columns: %v", err)
		}
		if err := tx.AutoMigrate(&instance_model.QRInstanceState{}); err != nil {
			return err
		}
		if err := repo.CheckQRAuthStore(ctx, binding.StoreID, binding.Generation); err != nil {
			t.Errorf("authorization rejected the complete instance schema: %v", err)
		}
		if err := tx.Exec("ALTER TABLE instances ALTER COLUMN qr_credential_fingerprint TYPE varchar(64)").Error; err != nil {
			return err
		}
		if err := repo.CheckQRAuthStore(ctx, binding.StoreID, binding.Generation); !errors.Is(err, ErrQRPairingCredentialUncertain) {
			t.Errorf("authorization accepted the wrong physical column type: %v", err)
		}
		return fixtureDone
	})
	if !errors.Is(err, fixtureDone) {
		t.Fatal(err)
	}
}

func TestPendingQRPairingSurvivesRestartAndProtectsRemoval(t *testing.T) {
	ctx := context.Background()
	db := newQRPostgresTestDB(t)
	repo := NewInstanceRepository(db)
	id, owner, attempt := uuid.NewString(), uuid.NewString(), uuid.NewString()
	jid := owner + ":42@s.whatsapp.net"
	if _, err := repo.Create(instance_model.Instance{Id: id, Name: id, Token: id, ClientName: owner, Qrcode: "original"}); err != nil {
		t.Fatal(err)
	}
	if err := repo.ReserveQRPairing(ctx, id, "other-host", "", jid, attempt); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("foreign host reserved pairing: %v", err)
	}
	if err := repo.ReserveQRPairing(ctx, id, owner, "", jid, attempt); err != nil {
		t.Fatal(err)
	}
	if err := repo.BeginQRPairingCredential(ctx, id, owner, jid, attempt, "fixture"); err != nil {
		t.Fatal(err)
	}
	if err := repo.ResolveQRPairingReservation(ctx, id, owner, jid, attempt, credentialSaved); err != nil {
		t.Fatal(err)
	}

	restarted := NewInstanceRepository(db.Session(&gorm.Session{NewDB: true}))
	instances, err := restarted.GetInstancesToRestore(owner)
	if err != nil || len(instances) != 1 || instances[0].Id != id {
		t.Fatalf("startup missed the pending pairing: %v", err)
	}
	if err := restarted.UpdateQrcode(id, "stale"); err != nil {
		t.Fatal(err)
	}
	pending, err := restarted.GetInstanceByID(id)
	if err != nil || pending.Connected || pending.Jid != "" || pending.Qrcode != "" ||
		pending.PendingPairingJID == nil || *pending.PendingPairingJID != jid {
		t.Fatalf("checkpoint did not survive restart or was prematurely confirmed: %v", err)
	}
	if err := restarted.UpdatePairing(ctx, id, "different", attempt, nil); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("another device confirmed this pairing: %v", err)
	}
	alias := uuid.NewString()
	if _, err := repo.Create(instance_model.Instance{Id: alias, Name: alias, Token: alias, ClientName: owner}); err != nil {
		t.Fatal(err)
	}
	if err := restarted.UpdateJid(alias, jid); !errors.Is(err, ErrQRCommandConflict) {
		t.Fatalf("alias could claim a pending companion: %v", err)
	}
	command := QRDelete{InstanceID: id, OperationID: uuid.NewString(), ClientName: owner, Agent: id, Fingerprint: "synthetic"}
	if outcome, _, err := restarted.DeleteQR(ctx, command, func() bool { return false }); err != nil || outcome != QRKept {
		t.Fatalf("automatic cleanup did not keep the pending companion: %s, %v", outcome, err)
	}
	command.OperationID, command.Force = uuid.NewString(), true
	if _, _, err := restarted.DeleteQR(ctx, command, nil); !errors.Is(err, ErrQRCommandConflict) {
		t.Fatalf("force deletion discarded pending credential proof: %v", err)
	}
	if err := restarted.UpdatePairing(ctx, id, jid, attempt, nil); err != nil {
		t.Fatal(err)
	}
	command.LookupUnlinkCredential = func(context.Context, string) (instance_model.QRUnlinkCredential, error) {
		return instance_model.QRUnlinkCredential{Fingerprint: strings.Repeat("c", 64)}, nil
	}
	if outcome, _, err := restarted.DeleteQR(ctx, command, nil); err != nil || outcome != QRDeleted {
		t.Fatalf("explicit removal did not enqueue a device unlink: %s, %v", outcome, err)
	}
	job, err := restarted.ClaimQRUnlink(ctx, owner, time.Now().UTC().Add(time.Second))
	if err != nil || job == nil || job.InstanceID != id || job.UnlinkJID == nil || *job.UnlinkJID != jid ||
		job.UnlinkCompletedAt != nil {
		t.Fatalf("explicit removal lost the pending device or invented an acknowledgement: %v", err)
	}
	if err := restarted.UpdateJid(alias, jid); !errors.Is(err, ErrQRDeviceUnlinkPending) {
		t.Fatalf("alias could claim a companion pending unlink: %v", err)
	}
}

func TestQRPairingConfirmationIsAtomicAndCanBeRetriedAfterRestart(t *testing.T) {
	ctx := context.Background()
	db := newQRPostgresTestDB(t)
	id, owner, jid, attempt := uuid.NewString(), "test-host", uuid.NewString(), uuid.NewString()
	repo := NewInstanceRepository(db)
	if _, err := repo.Create(instance_model.Instance{Id: id, Name: id, Token: id, ClientName: owner}); err != nil {
		t.Fatal(err)
	}
	if err := repo.ReserveQRPairing(ctx, id, owner, "", jid, attempt); err != nil {
		t.Fatal(err)
	}
	if err := repo.ResolveQRPairingReservation(ctx, id, owner, jid+"-different", attempt, credentialSaved); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("another device cleared the pending assignment: %v", err)
	}
	if err := repo.UpdatePairing(ctx, id, jid, attempt, nil); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("an unstarted credential was marked connected: %v", err)
	}
	if err := repo.BeginQRPairingCredential(ctx, id, owner, jid, attempt, "fixture"); err != nil {
		t.Fatal(err)
	}
	if err := repo.ResolveQRPairingReservation(ctx, id, owner, jid, attempt, credentialSaved); err != nil {
		t.Fatal(err)
	}
	if err := repo.UpdatePairing(ctx, id, jid, attempt, nil); err != nil {
		t.Fatal(err)
	}
	restarted := NewInstanceRepository(db.Session(&gorm.Session{NewDB: true}))
	if err := restarted.UpdatePairing(ctx, id, jid, attempt, nil); err != nil {
		t.Fatal(err)
	}
	saved, err := restarted.GetInstanceByID(id)
	if err != nil || saved.Jid != jid || !saved.Connected || saved.PendingPairingJID != nil || saved.PendingPairingCheckpoint != nil {
		t.Fatalf("confirmed device was not promoted atomically: %v", err)
	}
	if _, err := restarted.UpdateLoggedOut(id, jid, "confirmed logout", "", instance_model.QRUnlinkCredential{}); err != nil {
		t.Fatal(err)
	}
	if err := restarted.UpdatePairing(ctx, id, jid, attempt, nil); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("stale event revived a revoked pairing: %v", err)
	}
}

func TestLegacyQRPairingClaimsUnownedInstanceWithExactPreviousJID(t *testing.T) {
	ctx := context.Background()
	repo := NewInstanceRepository(newQRPostgresTestDB(t))
	id, owner, previous, replacement := uuid.NewString(), "owner", uuid.NewString(), uuid.NewString()
	attempt := uuid.NewString()
	if _, err := repo.Create(instance_model.Instance{Id: id, Name: id, Token: id, Jid: previous}); err != nil {
		t.Fatal(err)
	}
	if err := repo.ReserveQRPairing(ctx, id, owner, "", replacement, attempt); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("pairing disregarded the current device assignment: %v", err)
	}
	if err := repo.ReserveQRPairing(ctx, id, owner, previous, replacement, attempt); err != nil {
		t.Fatalf("legacy instance could not replace the missing device: %v", err)
	}
	if err := repo.ResolveQRPairingReservation(ctx, id, owner, replacement, attempt, func(context.Context, instance_model.QRPairingCheckpoint) (bool, error) {
		return false, nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := repo.ReserveQRPairing(ctx, id, "other-host", "", replacement, uuid.NewString()); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("another host could take over a claimed legacy instance: %v", err)
	}
}

func TestAbandonedPairingDoesNotAllowAnOldCredentialWriterOnPostgres(t *testing.T) {
	ctx := context.Background()
	db := newQRPostgresTestDB(t)
	repo := NewInstanceRepository(db)
	id, owner, jid, oldAttempt := uuid.NewString(), "owner", uuid.NewString(), uuid.NewString()
	if _, err := repo.Create(instance_model.Instance{Id: id, Name: id, Token: id, ClientName: owner}); err != nil {
		t.Fatal(err)
	}
	if err := repo.ReserveQRPairing(ctx, id, owner, "", jid, oldAttempt); err != nil {
		t.Fatal(err)
	}
	restarted := NewInstanceRepository(db.Session(&gorm.Session{NewDB: true}))
	if err := restarted.ResolveQRPairingReservation(ctx, id, owner, jid, oldAttempt, func(context.Context, instance_model.QRPairingCheckpoint) (bool, error) {
		t.Error("a reserved attempt should not read or change the auth store")
		return false, nil
	}); err != nil {
		t.Fatalf("the restarted service could not release the abandoned reservation: %v", err)
	}
	newAttempt := uuid.NewString()
	if err := restarted.ReserveQRPairing(ctx, id, owner, "", jid, newAttempt); err != nil {
		t.Fatalf("the same companion could not start a new attempt: %v", err)
	}
	if err := repo.ResolveQRPairingReservation(ctx, id, owner, jid, oldAttempt, func(context.Context, instance_model.QRPairingCheckpoint) (bool, error) {
		t.Error("stale generation reached the credential store")
		return true, nil
	}); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("stale generation could write the credential: %v", err)
	}
	if err := restarted.BeginQRPairingCredential(ctx, id, owner, jid, newAttempt, "fixture"); err != nil {
		t.Fatal(err)
	}
	authUnavailable := errors.New("auth store unavailable")
	if err := restarted.ResolveQRPairingReservation(ctx, id, owner, jid, newAttempt, func(context.Context, instance_model.QRPairingCheckpoint) (bool, error) {
		return false, authUnavailable
	}); !errors.Is(err, authUnavailable) {
		t.Fatalf("a failed lookup lost its error: %v", err)
	}
	if err := restarted.ResolveQRPairingReservation(ctx, id, owner, jid, newAttempt, func(context.Context, instance_model.QRPairingCheckpoint) (bool, error) {
		return false, nil
	}); !errors.Is(err, ErrQRPairingCredentialUncertain) {
		t.Fatalf("an empty read released a write with an uncertain outcome: %v", err)
	}
	if err := restarted.ResolveQRPairingReservation(ctx, id, owner, jid, newAttempt, credentialSaved); err != nil {
		t.Fatal(err)
	}
	if err := restarted.ResolveQRPairingReservation(ctx, id, owner, jid, newAttempt, func(context.Context, instance_model.QRPairingCheckpoint) (bool, error) {
		return false, nil
	}); !errors.Is(err, ErrQRPairingCredentialUncertain) {
		t.Fatalf("authorized pairing was treated as abandoned: %v", err)
	}
}

func TestForceDeletionSerializesWithFirstCredentialSaveOnPostgres(t *testing.T) {
	for _, saved := range []bool{false, true} {
		name := "before-confirmation-allowed"
		if saved {
			name = "after-confirmation-allowed"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			repo := NewInstanceRepository(newQRPostgresTestDB(t))
			id, owner, jid, attempt := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
			if _, err := repo.Create(instance_model.Instance{Id: id, Name: id, Token: id, ClientName: owner}); err != nil {
				t.Fatal(err)
			}
			if err := repo.ReserveQRPairing(ctx, id, owner, "", jid, attempt); err != nil {
				t.Fatal(err)
			}
			if err := repo.BeginQRPairingCredential(ctx, id, owner, jid, attempt, "fixture"); err != nil {
				t.Fatal(err)
			}
			entered, proceed := make(chan struct{}), make(chan struct{})
			results := make(chan error, 1)
			writeError := errors.New("first credential save interrupted")
			go func() {
				results <- repo.ResolveQRPairingReservation(ctx, id, owner, jid, attempt, func(writeCtx context.Context, _ instance_model.QRPairingCheckpoint) (bool, error) {
					close(entered)
					select {
					case <-proceed:
					case <-writeCtx.Done():
						return false, writeCtx.Err()
					}
					if !saved {
						return false, writeError
					}
					return true, nil
				})
			}()
			select {
			case <-entered:
			case err := <-results:
				t.Fatalf("could not enter authenticated write: %v", err)
			case <-time.After(time.Second):
				t.Fatal("timed out entering credential write")
			}
			force := make(chan error, 1)
			operation := uuid.NewString()
			go func() {
				command := QRDelete{InstanceID: id, OperationID: operation, ClientName: owner, Agent: id, Force: true, Fingerprint: "fixture"}
				_, _, err := repo.DeleteQR(ctx, command, nil)
				force <- err
			}()
			select {
			case err := <-force:
				close(proceed)
				t.Fatalf("force deleted the instance during the credential write: %v", err)
			case <-time.After(30 * time.Millisecond):
				close(proceed)
			}
			if err := <-results; saved && err != nil || !saved && !errors.Is(err, writeError) {
				t.Fatalf("unexpected first save outcome: %v", err)
			}
			if err := <-force; !errors.Is(err, ErrQRCommandConflict) {
				t.Fatalf("force deletion discarded credential proof: %v", err)
			}
		})
	}
}

func TestForceDeletionOfReservationDoesNotScheduleCredentialRemoval(t *testing.T) {
	ctx := context.Background()
	repo := NewInstanceRepository(newQRPostgresTestDB(t))
	id, owner, jid, attempt := uuid.NewString(), uuid.NewString(), uuid.NewString(), uuid.NewString()
	if _, err := repo.Create(instance_model.Instance{Id: id, Name: id, Token: id, ClientName: owner}); err != nil {
		t.Fatal(err)
	}
	if err := repo.ReserveQRPairing(ctx, id, owner, "", jid, attempt); err != nil {
		t.Fatal(err)
	}
	command := QRDelete{InstanceID: id, OperationID: uuid.NewString(), ClientName: owner, Agent: id, Force: true, Fingerprint: "fixture"}
	if outcome, _, err := repo.DeleteQR(ctx, command, nil); err != nil || outcome != QRDeleted {
		t.Fatalf("an unstarted reservation could not be retired: %v %v", outcome, err)
	}
	if job, err := repo.ClaimQRUnlink(ctx, owner, time.Now().UTC().Add(time.Second)); err != nil || job != nil {
		t.Fatalf("force deletion scheduled removal of a credential the attempt did not write: %v", err)
	}
	if err := repo.BeginQRPairingCredential(ctx, id, owner, jid, attempt, "fixture"); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("retired instance could resume writing a credential: %v", err)
	}
}

func TestLegacyResumeRefusesAmbiguousCompanionOnPostgres(t *testing.T) {
	repo := NewInstanceRepository(openQRPostgresTestDB(t, "resume_"+strings.ReplaceAll(uuid.NewString(), "-", "")))
	const jid = "15550001838:2@s.whatsapp.net"
	selected := instance_model.Instance{
		Id: uuid.NewString(), Name: "selected", Token: uuid.NewString(),
		ClientName: "qa-host", Jid: jid, Webhook: "https://example.test/selected",
	}
	neighbor := instance_model.Instance{
		Id: uuid.NewString(), Name: "neighbor", Token: uuid.NewString(),
		ClientName: "qa-other-host", Webhook: "https://example.test/neighbor",
	}
	for _, instance := range []instance_model.Instance{selected, neighbor} {
		if _, err := repo.Create(instance); err != nil {
			t.Fatal(err)
		}
	}
	reads := 0
	read := func() error { reads++; return nil }
	if err := repo.WithQRLegacyDevice(t.Context(), &selected, read); err != nil {
		t.Fatalf("unique assignment should qualify: %v", err)
	}
	if err := repo.UpdateJid(neighbor.Id, jid); err != nil {
		t.Fatalf("legacy duplicate fixture was not created: %v", err)
	}
	if err := repo.WithQRLegacyDevice(t.Context(), &selected, read); !errors.Is(err, ErrQRCommandConflict) {
		t.Fatalf("ambiguous assignment should be refused: %v", err)
	}
	if reads != 1 {
		t.Fatalf("ambiguous assignment allowed a credential lookup: %d reads", reads)
	}
}

func TestResumeRestoresOnlyClearedMessageSubscriptionOnPostgres(t *testing.T) {
	repo := NewInstanceRepository(openQRPostgresTestDB(t, "resume_"+strings.ReplaceAll(uuid.NewString(), "-", "")))
	instance := instance_model.Instance{
		Id: uuid.NewString(), Name: "saved-session", Token: uuid.NewString(),
		ClientName: "qa-host", Jid: "15550001838:2@s.whatsapp.net", Webhook: "https://example.test/original",
	}
	if _, err := repo.Create(instance); err != nil {
		t.Fatal(err)
	}
	unrelated := instance
	unrelated.Webhook = "https://example.test/unrelated"
	if err := repo.RestoreQRMessageSubscription(t.Context(), &unrelated); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("wrong callback should be refused: %v", err)
	}
	if err := repo.RestoreQRMessageSubscription(t.Context(), &instance); err != nil {
		t.Fatal(err)
	}
	stored, err := repo.GetInstanceByID(instance.Id)
	if err != nil || stored.Events != "MESSAGE" || stored.Jid != instance.Jid || stored.Webhook != instance.Webhook {
		t.Fatalf("only MESSAGE should have been restored: %v", err)
	}
	stored.Events = "CONNECTION"
	if err := repo.UpdateConnectionSettings(t.Context(), stored, true); err != nil {
		t.Fatal(err)
	}
	if err := repo.RestoreQRMessageSubscription(t.Context(), &instance); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("an explicit subscription should remain in place: %v", err)
	}
}
