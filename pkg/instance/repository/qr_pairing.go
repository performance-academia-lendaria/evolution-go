package instance_repository

import (
	"context"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"gorm.io/gorm"
)

func (i *instanceRepository) ReserveQRPairing(ctx context.Context, id, owner, expectedJID, jid string) error {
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
			Updates(map[string]any{"client_name": owner, "jid": "", "pending_pairing_jid": jid, "qrcode": ""}))
	})
}

func (i *instanceRepository) ReleaseQRPairing(ctx context.Context, id, owner, jid string) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return i.withQRInstance(ctx, id, func(tx *gorm.DB) error {
		return updateExistingInstance(tx.Model(&instance_model.Instance{}).
			Where("id = ? AND COALESCE(client_name, '') = ? AND pending_pairing_jid = ?", id, owner, jid).
			Update("pending_pairing_jid", nil))
	})
}

func (i *instanceRepository) UpdatePairing(ctx context.Context, id, jid string) error {
	return i.withQRDeviceAssignment(ctx, id, jid, func(tx *gorm.DB) error {
		var instance instance_model.Instance
		if err := tx.Select("id", "jid", "pending_pairing_jid").Where("id = ?", id).Take(&instance).Error; err != nil {
			return err
		}
		if instance.PendingPairingJID == nil && instance.Jid == jid {
			// A retry after an ambiguous commit must also succeed.
			return nil
		}
		if instance.PendingPairingJID == nil || *instance.PendingPairingJID != jid {
			return gorm.ErrRecordNotFound
		}
		return updateExistingInstance(tx.Model(&instance).Updates(map[string]any{
			"qrcode": "", "connected": true, "disconnect_reason": "", "jid": jid, "pending_pairing_jid": nil,
		}))
	})
}
