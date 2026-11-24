package instance_repository

import (
	"context"
	"errors"
	"testing"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/google/uuid"
	"gorm.io/gorm"
)

func TestPendingQRPairingSurvivesRestartAndProtectsRemoval(t *testing.T) {
	ctx := context.Background()
	db := newQRPostgresTestDB(t)
	repo := NewInstanceRepository(db)
	id, owner := uuid.NewString(), uuid.NewString()
	jid := owner + ":42@s.whatsapp.net"
	if _, err := repo.Create(instance_model.Instance{Id: id, Name: id, Token: id, ClientName: owner, Qrcode: "original"}); err != nil {
		t.Fatal(err)
	}
	if err := repo.ReserveQRPairing(ctx, id, "other-host", "", jid); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("foreign host reserved pairing: %v", err)
	}
	if err := repo.ReserveQRPairing(ctx, id, owner, "", jid); err != nil {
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
	if err := restarted.UpdatePairing(ctx, id, "different"); !errors.Is(err, gorm.ErrRecordNotFound) {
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
	id, owner, jid := uuid.NewString(), "test-host", uuid.NewString()
	repo := NewInstanceRepository(db)
	if _, err := repo.Create(instance_model.Instance{Id: id, Name: id, Token: id, ClientName: owner}); err != nil {
		t.Fatal(err)
	}
	if err := repo.ReserveQRPairing(ctx, id, owner, "", jid); err != nil {
		t.Fatal(err)
	}
	if err := repo.ReleaseQRPairing(ctx, id, owner, jid+"-different"); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("another device cleared the pending assignment: %v", err)
	}
	if err := repo.UpdatePairing(ctx, id, jid); err != nil {
		t.Fatal(err)
	}
	restarted := NewInstanceRepository(db.Session(&gorm.Session{NewDB: true}))
	if err := restarted.UpdatePairing(ctx, id, jid); err != nil {
		t.Fatal(err)
	}
	saved, err := restarted.GetInstanceByID(id)
	if err != nil || saved.Jid != jid || !saved.Connected || saved.PendingPairingJID != nil {
		t.Fatalf("confirmed device was not promoted atomically: %v", err)
	}
	if err := restarted.UpdateLoggedOut(id, jid, "confirmed logout"); err != nil {
		t.Fatal(err)
	}
	if err := restarted.UpdatePairing(ctx, id, jid); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("stale event revived a revoked pairing: %v", err)
	}
}

func TestLegacyQRPairingClaimsUnownedInstanceWithExactPreviousJID(t *testing.T) {
	ctx := context.Background()
	repo := NewInstanceRepository(newQRPostgresTestDB(t))
	id, owner, previous, replacement := uuid.NewString(), "owner", uuid.NewString(), uuid.NewString()
	if _, err := repo.Create(instance_model.Instance{Id: id, Name: id, Token: id, Jid: previous}); err != nil {
		t.Fatal(err)
	}
	if err := repo.ReserveQRPairing(ctx, id, owner, "", replacement); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("pairing disregarded the current device assignment: %v", err)
	}
	if err := repo.ReserveQRPairing(ctx, id, owner, previous, replacement); err != nil {
		t.Fatalf("legacy instance could not replace the missing device: %v", err)
	}
	if err := repo.ReleaseQRPairing(ctx, id, owner, replacement); err != nil {
		t.Fatal(err)
	}
	if err := repo.ReserveQRPairing(ctx, id, "other-host", "", replacement); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("another host could take over a claimed legacy instance: %v", err)
	}
}
