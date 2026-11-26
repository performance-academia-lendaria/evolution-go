package instance_repository

import (
	"context"
	"errors"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var ErrQRHistoryRevocationSchema = errors.New("QR history revocation store is unavailable")
var ErrQRHistoryRevoked = errors.New("QR history credential was revoked")

func qrHistoryRevocationTable(db *gorm.DB) (bool, error) {
	var colocated bool
	err := db.Raw(`SELECT EXISTS (
		SELECT 1 FROM pg_catalog.pg_class AS revocation
		JOIN pg_catalog.pg_class AS instance ON instance.relnamespace = revocation.relnamespace
		WHERE revocation.oid = pg_catalog.to_regclass('qr_history_revocations')
		AND instance.oid = pg_catalog.to_regclass('instances'))`).Scan(&colocated).Error
	return colocated, err
}

func (i *instanceRepository) CheckQRHistoryRevocations(ctx context.Context) error {
	db := i.db.WithContext(ctx)
	available, err := qrHistoryRevocationTable(db)
	if err != nil {
		return err
	}
	if !available {
		return ErrQRHistoryRevocationSchema
	}
	err = db.Raw(`SELECT count(*) = 10 AND EXISTS (
			SELECT 1 FROM pg_catalog.pg_index AS key
			WHERE key.indrelid = pg_catalog.to_regclass('qr_history_revocations')
				AND key.indisprimary AND key.indisvalid AND key.indimmediate AND key.indnkeyatts = 5
				AND (SELECT count(*) FROM pg_catalog.pg_attribute AS key_column
					WHERE key_column.attrelid = key.indrelid AND key_column.attnum = ANY(key.indkey)
						AND key_column.attname IN ('instance_id', 'auth_store_id', 'auth_generation', 'jid', 'credential_fingerprint')) = 5
		) FROM pg_catalog.pg_attribute
		WHERE attrelid = pg_catalog.to_regclass('qr_history_revocations')
			AND attnum > 0 AND NOT attisdropped AND (
				(attname IN ('instance_id', 'auth_store_id', 'auth_generation') AND attnotnull AND atttypid = 'pg_catalog.uuid'::pg_catalog.regtype)
				OR (attname IN ('jid', 'credential_fingerprint', 'client_name') AND attnotnull AND atttypid = 'pg_catalog.text'::pg_catalog.regtype)
				OR (attname IN ('confirmed_at', 'retry_at') AND attnotnull AND atthasdef
					AND atttypid = 'pg_catalog.timestamptz'::pg_catalog.regtype)
				OR (attname = 'claim_id' AND NOT attnotnull AND atttypid = 'pg_catalog.uuid'::pg_catalog.regtype)
				OR (attname = 'completed_at' AND NOT attnotnull AND atttypid = 'pg_catalog.timestamptz'::pg_catalog.regtype)
			)`).Scan(&available).Error
	if err != nil {
		return err
	}
	if !available {
		return ErrQRHistoryRevocationSchema
	}
	var allowed bool
	err = db.Raw(`SELECT pg_catalog.has_table_privilege('qr_history_revocations', 'SELECT')
		AND pg_catalog.has_table_privilege('qr_history_revocations', 'INSERT')
		AND pg_catalog.has_table_privilege('qr_history_revocations', 'UPDATE')`).Scan(&allowed).Error
	if err == nil && !allowed {
		return ErrQRHistoryRevocationSchema
	}
	if err != nil {
		return err
	}
	available, err = qrLogoutSchemaPresent(db)
	if err == nil && !available {
		return ErrQRLogoutNotificationSchema
	}
	if err != nil {
		return err
	}
	return checkQRLogoutIntents(db)
}

func qrHistoryScope(db *gorm.DB, job *instance_model.QRHistoryRevocation) *gorm.DB {
	return db.Where("instance_id = ? AND auth_store_id = ? AND auth_generation = ? AND jid = ? AND credential_fingerprint = ?",
		job.InstanceID, job.AuthStoreID, job.AuthGeneration, job.JID, job.CredentialFingerprint)
}

func checkQRHistoryNotRevoked(tx *gorm.DB, instance *instance_model.Instance, required bool) error {
	available, err := qrHistoryRevocationTable(tx)
	if err != nil {
		return err
	}
	if !available {
		if required {
			return ErrQRHistoryRevocationSchema
		}
		return nil
	}
	var revoked int64
	err = tx.Model(&instance_model.QRHistoryRevocation{}).
		Where("instance_id = ? AND auth_store_id = ? AND auth_generation = ? AND jid = ? AND credential_fingerprint = ?",
			instance.Id, instance.QRAuthStoreID, instance.QRAuthGeneration, instance.Jid, instance.QRCredentialFingerprint).
		Count(&revoked).Error
	if err == nil && revoked != 0 {
		return ErrQRHistoryRevoked
	}
	return err
}

func (i *instanceRepository) RecordQRHistoryRevocation(ctx context.Context, job instance_model.QRHistoryRevocation, reason string) (bool, error) {
	// The socket can report the old credential after the instance's
	// assignment changed. Retain its exact cleanup without updating the
	// status of a replacement connection.
	var updated bool
	var pending bool
	var proofNotice bool
	var notificationFields bool
	var existing bool
	var notificationErr error
	err := i.withQRInstance(ctx, job.InstanceID.String(), func(tx *gorm.DB) error {
		available, err := qrHistoryRevocationTable(tx)
		if err != nil {
			return err
		}
		if !available {
			return ErrQRHistoryRevocationSchema
		}
		updated, err = markQRHistoryRevocationOffline(tx, job, reason)
		if err != nil {
			return err
		}
		notificationFields, err = qrLogoutSchemaPresent(tx)
		if err != nil {
			return err
		}
		existing, err = qrHistoryRevocationExists(tx, job)
		if err != nil {
			return err
		}
		if job.NotifyLogout {
			// Stage the intent before the proof can consume the remaining time.
			pending, notificationErr = tryRecordQRLogoutIntent(tx, job, !existing)
		}
		if !existing {
			if notificationFields && notificationErr != nil {
				// Without an intent, a fresh proof can still carry the scheduled
				// notice in the same commit. Keep time for a proof-only fallback.
				if err := tryScheduleNewQRLogoutNotification(tx, job); err == nil {
					notificationErr = nil
					return nil
				} else {
					notificationErr = errors.Join(notificationErr, err)
				}
			}
			if notificationFields && notificationErr != nil {
				if deadline, bounded := ctx.Deadline(); bounded && time.Until(deadline) <= 2*qrLogoutRevocationCommitReserve {
					// A slow proof may use the remaining time. Store the pending
					// notice in that same insert when there is no time for an update.
					err := tx.Transaction(func(fallback *gorm.DB) error {
						return insertQRHistoryRevocation(fallback, job, true, false, true)
					})
					if err == nil {
						proofNotice = true
						return nil
					}
					notificationErr = errors.Join(notificationErr, err)
				}
			}
			if err := insertQRHistoryRevocation(tx, job, notificationFields, false, false); err != nil {
				return err
			}
			if notificationFields && notificationErr != nil {
				err := stagePendingQRLogoutProofNotice(tx, job)
				proofNotice = err == nil
				notificationErr = errors.Join(notificationErr, err)
			}
			return nil
		}
		if notificationFields && notificationErr != nil {
			// Try to make the notice durable with the offline change while the
			// instance is still locked. A failed attempt rolls back to its savepoint.
			if err := tryScheduleQRLogoutNotification(tx, job, false); err == nil {
				notificationErr = nil
			} else {
				notificationErr = errors.Join(notificationErr, err)
			}
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	if notificationErr == nil {
		if pending && notificationFields && ctx.Err() == nil {
			// The durable commit has succeeded. A stalled handoff can only leave
			// the intent for the relay, even if the caller's context expires.
			i.tryTransferCommittedQRLogoutIntent(ctx, job)
		}
		return updated, nil
	}
	if !notificationFields {
		if errors.Is(notificationErr, ErrQRLogoutIntentSchema) {
			return updated, ErrQRLogoutNotificationSchema
		}
		return updated, errors.Join(ErrQRLogoutNotificationSchema, notificationErr)
	}
	// The intent store could not accept the notice. Direct scheduling in a
	// separate transaction preserves the proof even if that attempt also fails.
	err = i.withQRInstance(ctx, job.InstanceID.String(), func(tx *gorm.DB) error {
		return tryScheduleQRLogoutNotification(tx, job, true)
	})
	if err == nil || proofNotice {
		return updated, nil
	}
	return updated, errors.Join(err, notificationErr)
}

func qrHistoryRevocationExists(tx *gorm.DB, proof instance_model.QRHistoryRevocation) (bool, error) {
	var retained bool
	// A plain read avoids waiting for a notification worker holding the proof row.
	row := qrHistoryScope(tx.Model(&instance_model.QRHistoryRevocation{}), &proof).Select("1")
	err := tx.Raw("SELECT EXISTS (?)", row).Scan(&retained).Error
	return retained, err
}

func insertQRHistoryRevocation(tx *gorm.DB, proof instance_model.QRHistoryRevocation, notificationFields, schedule, pendingNotice bool) error {
	values := map[string]any{
		"instance_id": proof.InstanceID, "auth_store_id": proof.AuthStoreID, "auth_generation": proof.AuthGeneration,
		"jid": proof.JID, "credential_fingerprint": proof.CredentialFingerprint, "client_name": proof.ClientName,
		"claim_id": proof.ClaimID, "completed_at": proof.CompletedAt,
	}
	if !proof.ConfirmedAt.IsZero() {
		values["confirmed_at"] = proof.ConfirmedAt
	}
	if !proof.RetryAt.IsZero() {
		values["retry_at"] = proof.RetryAt
	}
	if notificationFields {
		// Notification state starts empty even if the database has legacy defaults.
		values["on_connect"] = nil
		values["notification_due_at"] = nil
		values["notification_pending_at"] = nil
		values["notification_completed_at"] = nil
		values["notification_claim_id"] = nil
		values["notification_confirmed_destinations"] = nil
		values["notification_webhook_payload"] = nil
		values["notification_webhook_payload_finalized"] = nil
	}
	if schedule {
		assignment := qrRevokedAssignment(tx.Session(&gorm.Session{NewDB: true}), proof).Select("1").Where("connected = false")
		values["on_connect"] = proof.OnConnect
		values["notification_due_at"] = gorm.Expr("CASE WHEN EXISTS (?) THEN statement_timestamp() END", assignment)
	}
	if pendingNotice {
		values["on_connect"] = proof.OnConnect
		values["notification_pending_at"] = gorm.Expr("statement_timestamp()")
	}
	insert := tx.Table("qr_history_revocations").Clauses(clause.OnConflict{DoNothing: true}).Create(values)
	if insert.Error != nil {
		return insert.Error
	}
	if schedule {
		return verifyQRLogoutNotification(tx, proof)
	}
	if pendingNotice {
		var retained instance_model.QRHistoryRevocation
		return qrHistoryScope(tx.Model(&instance_model.QRHistoryRevocation{}), &proof).
			Where("isfinite(notification_pending_at)").Select("instance_id").Take(&retained).Error
	}
	retained, err := qrHistoryRevocationExists(tx, proof)
	if err != nil {
		return err
	}
	if !retained {
		return errors.New("QR history revocation was not retained")
	}
	return nil
}

func markQRHistoryRevocationOffline(tx *gorm.DB, job instance_model.QRHistoryRevocation, reason string) (bool, error) {
	result := qrRevokedAssignment(tx, job).
		Where("connected IS DISTINCT FROM false OR disconnect_reason IS DISTINCT FROM ?", reason).
		Updates(map[string]any{"connected": false, "disconnect_reason": reason})
	return result.RowsAffected == 1, result.Error
}

func (i *instanceRepository) MarkQRHistoryRevocationOffline(ctx context.Context, job instance_model.QRHistoryRevocation, reason string) (bool, error) {
	var updated bool
	err := i.withQRInstance(ctx, job.InstanceID.String(), func(tx *gorm.DB) error {
		var err error
		updated, err = markQRHistoryRevocationOffline(tx, job, reason)
		return err
	})
	return updated && err == nil, err
}

func (i *instanceRepository) ClaimQRHistoryRevocation(ctx context.Context, owner string) (*instance_model.QRHistoryRevocation, error) {
	var job instance_model.QRHistoryRevocation
	db := i.db.Session(&gorm.Session{Logger: qrDBLogger}).WithContext(ctx)
	err := db.Transaction(func(tx *gorm.DB) error {
		available, err := qrHistoryRevocationTable(tx)
		if err != nil || !available {
			return err
		}
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
			Where("client_name = ? AND completed_at IS NULL AND retry_at <= statement_timestamp()", owner).
			Order("retry_at, instance_id").Take(&job).Error; err != nil {
			return err
		}
		token := uuid.New()
		job.ClaimID = &token
		// This also schedules the retry if the worker dies or the auth
		// store is unavailable. It exceeds the worker's I/O deadline.
		return qrHistoryScope(tx.Model(&instance_model.QRHistoryRevocation{}), &job).Updates(map[string]any{
			"claim_id": token,
			"retry_at": gorm.Expr("statement_timestamp() + interval '30 seconds'"),
		}).Error
	})
	if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && job.ClaimID == nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &job, nil
}

func (i *instanceRepository) CompleteQRHistoryRevocation(ctx context.Context, job *instance_model.QRHistoryRevocation) error {
	query := qrHistoryScope(i.db.WithContext(ctx).Model(&instance_model.QRHistoryRevocation{}), job).
		Where("client_name = ? AND claim_id = ? AND completed_at IS NULL", job.ClientName, job.ClaimID)
	return updateExistingInstance(query.Updates(map[string]any{
		"completed_at": gorm.Expr("statement_timestamp()"), "claim_id": nil,
	}))
}
