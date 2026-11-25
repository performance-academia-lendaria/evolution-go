package instance_repository

import (
	"context"
	"errors"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// ClaimQRUnlink defers the next attempt before any network call. If the
// process stops after claiming, another pass can pick up the same job.
func (i *instanceRepository) ClaimQRUnlink(ctx context.Context, owner string, now time.Time) (*instance_model.QRCommand, error) {
	var job instance_model.QRCommand
	err := i.db.Session(&gorm.Session{Logger: qrDBLogger}).WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
			Where("client_name = ? AND unlink_due_at <= ?", owner, now).
			Order("unlink_due_at, instance_id").Take(&job).Error; err != nil {
			return err
		}
		return qrUnlinkPending(tx, &job).
			Update("unlink_due_at", now.Add(time.Minute)).Error
	})
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &job, nil
}

func qrUnlinkPending(db *gorm.DB, job *instance_model.QRCommand) *gorm.DB {
	return db.Model(&instance_model.QRCommand{}).Where(
		"instance_id = ? AND operation_id = ? AND client_name = ? AND action = 'delete' AND unlink_due_at IS NOT NULL",
		job.InstanceID, job.OperationID, job.ClientName,
	)
}

func (i *instanceRepository) AcknowledgeQRUnlink(ctx context.Context, job *instance_model.QRCommand) error {
	if job.UnlinkJID == nil {
		return gorm.ErrRecordNotFound
	}
	db := i.db.Session(&gorm.Session{Logger: qrDBLogger}).WithContext(ctx)
	return db.Transaction(func(tx *gorm.DB) error {
		if err := lockQRDevice(tx, *job.UnlinkJID); err != nil {
			return err
		}
		var pending instance_model.QRCommand
		if err := qrUnlinkPending(tx, job).Where("unlink_jid = ?", *job.UnlinkJID).Take(&pending).Error; err != nil {
			return err
		}
		// The same host can have more than one pending receipt for the
		// same saved companion. Persist the shared proof before erasing it.
		return acknowledgeQRDeviceUnlinks(tx, job.ClientName, *job.UnlinkJID)
	})
}

func acknowledgeQRDeviceUnlinks(tx *gorm.DB, owner, jid string) error {
	return tx.Model(&instance_model.QRCommand{}).
		Where("client_name = ? AND unlink_jid = ? AND unlink_due_at IS NOT NULL", owner, jid).
		Update("unlink_completed_at", gorm.Expr("COALESCE(unlink_completed_at, CURRENT_TIMESTAMP)")).Error
}

func (i *instanceRepository) CompleteQRUnlink(ctx context.Context, job *instance_model.QRCommand) error {
	return qrUnlinkPending(i.db.Session(&gorm.Session{Logger: qrDBLogger}).WithContext(ctx), job).
		Where("unlink_completed_at IS NOT NULL").
		Updates(map[string]any{"unlink_due_at": nil, "unlink_jid": nil, "unlink_proxy": nil}).Error
}

func (i *instanceRepository) IsQRDeviceAssigned(ctx context.Context, jid string) (bool, error) {
	var assigned bool
	err := i.db.WithContext(ctx).Raw("SELECT EXISTS (SELECT 1 FROM instances WHERE jid = ? OR pending_pairing_jid = ?)", jid, jid).Scan(&assigned).Error
	return assigned, err
}

var ErrQRDeviceUnlinkPending = errors.New("companion device unlink pending")

func lockQRDevice(tx *gorm.DB, jid string) error {
	return tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?::text, 7808121))", jid).Error
}

func (i *instanceRepository) withQRDeviceAssignment(ctx context.Context, id, jid string, assign func(*gorm.DB) error) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return i.withQRDeviceAssignmentContext(ctx, id, jid, assign)
}

func (i *instanceRepository) withQRDeviceAssignmentContext(ctx context.Context, id, jid string, assign func(*gorm.DB) error) error {
	return i.withQRInstance(ctx, id, func(tx *gorm.DB) error {
		if jid != "" {
			if err := lockQRDevice(tx, jid); err != nil {
				return err
			}
			var pending bool
			if err := tx.Raw("SELECT EXISTS (SELECT 1 FROM qr_instance_commands WHERE unlink_jid = ? AND unlink_due_at IS NOT NULL)", jid).
				Scan(&pending).Error; err != nil {
				return err
			}
			if pending {
				return ErrQRDeviceUnlinkPending
			}
			if err := tx.Raw(`SELECT EXISTS (SELECT 1 FROM instances WHERE id <> ?
				AND (pending_pairing_jid = ? OR (jid = ? AND NOT (`+qrInstanceWithoutPromotedProof+`))))`, id, jid, jid).
				Scan(&pending).Error; err != nil {
				return err
			}
			if pending {
				return ErrQRCommandConflict
			}
		}
		return assign(tx)
	})
}
