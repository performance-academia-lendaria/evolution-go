package instance_repository

import (
	"context"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

func (i *instanceRepository) ReserveQRPairing(ctx context.Context, id, owner, expectedJID, jid, attemptID string) error {
	attempt, err := uuid.Parse(attemptID)
	if err != nil || attempt == uuid.Nil {
		return ErrQRCommandConflict
	}
	return i.withQRDeviceAssignment(ctx, id, jid, func(tx *gorm.DB) error {
		var assigned bool
		if err := tx.Raw("SELECT EXISTS (SELECT 1 FROM instances WHERE jid = ? AND id <> ?)", jid, id).Scan(&assigned).Error; err != nil {
			return err
		}
		if assigned {
			return ErrQRCommandConflict
		}
		return updateExistingInstance(tx.Model(&instance_model.Instance{}).
			Where("id = ? AND COALESCE(client_name, '') IN ('', ?) AND COALESCE(jid, '') = ? AND pending_pairing_jid IS NULL", id, owner, expectedJID).
			Updates(map[string]any{
				"client_name": owner, "jid": "", "pending_pairing_jid": jid, "qrcode": "", "connected": false,
				"pending_pairing_checkpoint": pairingCheckpoint(attemptID, instance_model.QRPairingReserved),
			}))
	})
}

func pairingCheckpoint(attemptID string, phase instance_model.QRPairingPhase) clause.Expr {
	return gorm.Expr("jsonb_build_object('attempt_id', ?::text, 'phase', ?::text)", attemptID, phase)
}

// The first SDK save and recovery both take this lock. An old callback can't
// save credentials after its reservation was released, even if WhatsApp
// returns the same JID on a subsequent pairing.
func (i *instanceRepository) ResolveQRPairingReservation(ctx context.Context, id, owner, jid, attemptID string, checkCredential func(context.Context) (bool, error)) error {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	return i.withQRInstance(ctx, id, func(tx *gorm.DB) error {
		var instance instance_model.Instance
		if err := tx.Select("id").
			Where("id = ? AND COALESCE(client_name, '') = ? AND pending_pairing_jid = ?", id, owner, jid).
			Where("pending_pairing_checkpoint = ?", pairingCheckpoint(attemptID, instance_model.QRPairingReserved)).
			Take(&instance).Error; err != nil {
			return err
		}
		saved, err := checkCredential(ctx)
		if err != nil {
			return err
		}
		if saved {
			return updateExistingInstance(tx.Model(&instance).
				Update("pending_pairing_checkpoint", pairingCheckpoint(attemptID, instance_model.QRPairingCanConfirm)))
		}
		return updateExistingInstance(tx.Model(&instance).
			Updates(map[string]any{"pending_pairing_jid": nil, "pending_pairing_checkpoint": nil}))
	})
}

func (i *instanceRepository) UpdatePairing(ctx context.Context, id, jid, attemptID string) error {
	return i.withQRDeviceAssignment(ctx, id, jid, func(tx *gorm.DB) error {
		var instance instance_model.Instance
		if err := tx.Select("id", "jid", "pending_pairing_jid", "pending_pairing_checkpoint").Where("id = ?", id).Take(&instance).Error; err != nil {
			return err
		}
		if instance.PendingPairingJID == nil && instance.Jid == jid {
			// A retry after an ambiguous commit must also succeed.
			return nil
		}
		if instance.PendingPairingJID == nil || *instance.PendingPairingJID != jid {
			return gorm.ErrRecordNotFound
		}
		if checkpoint := instance.PendingPairingCheckpoint; checkpoint != nil {
			if checkpoint.AttemptID != attemptID || checkpoint.Phase != instance_model.QRPairingCanConfirm {
				return gorm.ErrRecordNotFound
			}
		} else if attemptID != "" {
			return gorm.ErrRecordNotFound
		}
		return updateExistingInstance(tx.Model(&instance).Updates(map[string]any{
			"qrcode": "", "connected": true, "disconnect_reason": "", "jid": jid,
			"pending_pairing_jid": nil, "pending_pairing_checkpoint": nil,
		}))
	})
}
