package instance_repository

import (
	"context"
	"errors"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var ErrQRHistoryRevocationSchema = errors.New("QR history revocation store is unavailable")
var ErrQRHistoryRevoked = errors.New("QR history credential was revoked")

func qrHistoryRevocationTable(db *gorm.DB, requireLogged bool) (bool, error) {
	return qrInstanceTable(db, "qr_history_revocations", requireLogged)
}

func qrInstanceTable(db *gorm.DB, name string, requireLogged bool) (bool, error) {
	var colocated bool
	err := db.Raw(`SELECT EXISTS (
		SELECT 1 FROM pg_catalog.pg_class AS revocation
		JOIN pg_catalog.pg_class AS instance ON instance.relnamespace = revocation.relnamespace
		WHERE revocation.oid = pg_catalog.to_regclass(?)
		AND (NOT ? OR revocation.relpersistence = 'p')
		AND instance.oid = pg_catalog.to_regclass('instances'))`, name, requireLogged).Scan(&colocated).Error
	return colocated, err
}

func (i *instanceRepository) CheckQRHistoryRevocations(ctx context.Context) error {
	db := i.db.WithContext(ctx)
	available, err := qrHistoryRevocationTable(db, true)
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

const qrLogoutFallbacks = "qr_logout_fallbacks"

func EnsureQRLogoutFallbackTable(db *gorm.DB) error {
	present, err := qrInstanceTable(db, qrLogoutFallbacks, false)
	if err != nil || present {
		return err
	}
	return db.Exec(logoutFallbackSchema).Error
}

func CheckQRLogoutFallbackTable(ctx context.Context, db *gorm.DB) error {
	db = db.WithContext(ctx)
	if err := checkQRLogoutFallbackTable(db); err != nil {
		return err
	}
	var allowed bool
	err := db.Raw(`SELECT pg_catalog.has_table_privilege('qr_logout_fallbacks', 'SELECT')
		AND pg_catalog.has_table_privilege('qr_logout_fallbacks', 'INSERT')
		AND pg_catalog.has_column_privilege('qr_logout_fallbacks', 'on_connect', 'UPDATE')
		AND pg_catalog.has_table_privilege('qr_logout_fallbacks', 'DELETE')`).Scan(&allowed).Error
	if err == nil && !allowed {
		return errors.New("QR fallback logout storage requires SELECT, INSERT, UPDATE on on_connect, and DELETE privileges")
	}
	if err != nil {
		return err
	}
	return db.Table(qrLogoutFallbacks).
		Select("instance_id, auth_store_id, auth_generation, jid, credential_fingerprint, client_name, on_connect").
		Where("false").Find(&[]instance_model.QRLogoutFallback{}).Error
}

func checkQRLogoutFallbackTable(db *gorm.DB) error {
	available, err := qrInstanceTable(db, qrLogoutFallbacks, true)
	if err == nil && !available {
		return errors.New("QR fallback logout storage is unavailable")
	}
	return err
}

func qrLogoutFallbackScope(db *gorm.DB, job instance_model.QRHistoryRevocation) *gorm.DB {
	return qrHistoryScope(db.Model(&instance_model.QRLogoutFallback{}), &job).Where("client_name = ?", job.ClientName)
}

func lookupQRLogoutFallback(db *gorm.DB, job instance_model.QRHistoryRevocation) (*instance_model.QRLogoutFallback, error) {
	available, err := qrInstanceTable(db, qrLogoutFallbacks, false)
	if err != nil || !available {
		return nil, err
	}
	return readQRLogoutFallback(db, job)
}

func readQRLogoutFallback(db *gorm.DB, job instance_model.QRHistoryRevocation) (*instance_model.QRLogoutFallback, error) {
	var row instance_model.QRLogoutFallback
	err := qrLogoutFallbackScope(db, job).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	return &row, err
}

func lookupQRLogoutFallbackForReplay(tx *gorm.DB, proof instance_model.QRHistoryRevocation) (*instance_model.QRLogoutFallback, error) {
	available, err := qrInstanceTable(tx, qrLogoutFallbacks, false)
	if err != nil || !available {
		return nil, err
	}
	var fallback *instance_model.QRLogoutFallback
	err = tx.Transaction(func(read *gorm.DB) error {
		if err := read.Exec("LOCK TABLE qr_logout_fallbacks IN ACCESS SHARE MODE NOWAIT").Error; err != nil {
			return err
		}
		var err error
		fallback, err = readQRLogoutFallback(read, proof)
		return err
	})
	if qrLogoutIntentPermissionDenied(err) {
		return nil, nil
	}
	if qrLogoutIntentLockUnavailable(err) {
		return nil, ErrQRLogoutMetadataBusy
	}
	return fallback, err
}

func (i *instanceRepository) RecordQRLogoutFallback(ctx context.Context, job instance_model.QRHistoryRevocation) error {
	return recordQRLogoutFallback(i.db.WithContext(ctx), job)
}

func recordQRLogoutFallback(db *gorm.DB, job instance_model.QRHistoryRevocation) error {
	if err := checkQRLogoutFallbackTable(db); err != nil {
		return err
	}
	row := instance_model.QRLogoutFallback{
		InstanceID: job.InstanceID, AuthStoreID: job.AuthStoreID, AuthGeneration: job.AuthGeneration,
		JID: job.JID, CredentialFingerprint: job.CredentialFingerprint, ClientName: job.ClientName, OnConnect: job.OnConnect,
	}
	insert := db.Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "instance_id"}, {Name: "auth_store_id"}, {Name: "auth_generation"},
			{Name: "jid"}, {Name: "credential_fingerprint"}},
		DoUpdates: clause.AssignmentColumns([]string{"on_connect"}),
		Where: clause.Where{Exprs: []clause.Expression{gorm.Expr(`qr_logout_fallbacks.client_name = excluded.client_name
			AND qr_logout_fallbacks.on_connect IS NULL AND excluded.on_connect IS NOT NULL`)}},
	}).Create(&row)
	if insert.Error != nil || insert.RowsAffected == 1 {
		return insert.Error
	}
	if found, err := lookupQRLogoutFallback(db, job); err != nil || found != nil {
		return err
	}
	return errors.New("QR fallback logout notice was not retained")
}

func (i *instanceRepository) PendingQRLogoutFallbacks(ctx context.Context, owner string) ([]instance_model.QRLogoutFallback, error) {
	db := i.db.WithContext(ctx)
	available, err := qrInstanceTable(db, qrLogoutFallbacks, true)
	if err != nil || !available {
		return nil, err
	}
	var pending []instance_model.QRLogoutFallback
	err = db.Where("client_name = ?", owner).Find(&pending).Error
	return pending, err
}

func (i *instanceRepository) ClearQRLogoutFallback(ctx context.Context, job instance_model.QRHistoryRevocation) error {
	db := i.db.WithContext(ctx)
	return qrLogoutFallbackScope(db, job).Where("on_connect IS NOT DISTINCT FROM ?", job.OnConnect).
		Delete(&instance_model.QRLogoutFallback{}).Error
}

func qrReceiptRevocationComplete(tx *gorm.DB, instance *instance_model.Instance) (bool, error) {
	if instance.Connected || instance.PendingPairingJID != nil || instance.PendingPairingCheckpoint != nil ||
		instance.Jid == "" || instance.QRAuthStoreID == nil || instance.QRAuthGeneration == nil || instance.QRCredentialFingerprint == nil {
		return false, nil
	}
	available, err := qrHistoryRevocationTable(tx, true)
	if err != nil || !available {
		return false, err
	}
	if err := lockLoggedQRHistoryRevocations(tx, qrHistoryRevocationsReadLock); err != nil {
		return false, err
	}
	id, err := uuid.Parse(instance.Id)
	if err != nil {
		return false, err
	}
	proof := instance_model.QRHistoryRevocation{
		InstanceID: id, AuthStoreID: *instance.QRAuthStoreID, AuthGeneration: *instance.QRAuthGeneration,
		JID: instance.Jid, CredentialFingerprint: *instance.QRCredentialFingerprint,
	}
	row := qrHistoryScope(tx.Model(&instance_model.QRHistoryRevocation{}), &proof).Select("1").
		Where("client_name = ? AND completed_at IS NOT NULL AND notification_completed_at IS NOT NULL", instance.ClientName)
	var completed bool
	err = tx.Raw("SELECT EXISTS (?)", row).Scan(&completed).Error
	return completed, err
}

func checkQRHistoryNotRevoked(tx *gorm.DB, instance *instance_model.Instance, required bool) error {
	if instance.QRAuthStoreID != nil && instance.QRAuthGeneration != nil && instance.QRCredentialFingerprint != nil {
		id, err := uuid.Parse(instance.Id)
		if err != nil {
			return err
		}
		found, err := lookupQRLogoutFallback(tx, instance_model.QRHistoryRevocation{
			InstanceID: id, AuthStoreID: *instance.QRAuthStoreID, AuthGeneration: *instance.QRAuthGeneration,
			JID: instance.Jid, CredentialFingerprint: *instance.QRCredentialFingerprint, ClientName: instance.ClientName,
		})
		if err != nil {
			return err
		}
		if found != nil {
			return ErrQRHistoryRevoked
		}
	}
	// Existing proofs still fence credentials if storage stops being logged.
	available, err := qrHistoryRevocationTable(tx, false)
	if err != nil {
		return err
	}
	if !available {
		if required {
			return ErrQRHistoryRevocationSchema
		}
		return nil
	}
	var state struct {
		Revoked int64
		Logged  bool
	}
	err = tx.Model(&instance_model.QRHistoryRevocation{}).
		Select(`count(*) AS revoked, EXISTS (
			SELECT 1 FROM pg_catalog.pg_class
			WHERE oid = pg_catalog.to_regclass('qr_history_revocations') AND relpersistence = 'p'
		) AS logged`).
		Where("instance_id = ? AND auth_store_id = ? AND auth_generation = ? AND jid = ? AND credential_fingerprint = ?",
			instance.Id, instance.QRAuthStoreID, instance.QRAuthGeneration, instance.Jid, instance.QRCredentialFingerprint).
		Scan(&state).Error
	if err != nil {
		return err
	}
	if state.Revoked != 0 {
		return ErrQRHistoryRevoked
	}
	if !state.Logged {
		return ErrQRHistoryRevocationSchema
	}
	return nil
}

const (
	qrHistoryRevocationsReadLock  = "LOCK TABLE qr_history_revocations IN ACCESS SHARE MODE"
	qrHistoryRevocationsWriteLock = "LOCK TABLE qr_history_revocations IN ROW EXCLUSIVE MODE"
	qrHistoryRevocationsRelayLock = "LOCK TABLE qr_history_revocations IN ROW EXCLUSIVE MODE NOWAIT"
)

// Caller must establish that the table exists before taking the lock.
func lockLoggedQRHistoryRevocations(tx *gorm.DB, lockSQL string) error {
	lockCtx, cancel := context.WithTimeout(tx.Statement.Context, qrLogoutProofWriteReserve)
	defer cancel()
	if err := tx.WithContext(lockCtx).Exec(lockSQL).Error; err != nil {
		return err
	}
	logged, err := qrHistoryRevocationTable(tx, true)
	if err == nil && !logged {
		return ErrQRHistoryRevocationSchema
	}
	return err
}

func (i *instanceRepository) RecordQRHistoryRevocation(ctx context.Context, job instance_model.QRHistoryRevocation, reason string) (bool, error) {
	// The socket can report the old credential after the instance's
	// assignment changed. Retain its exact cleanup without updating the
	// status of a replacement connection.
	var updated bool
	var pending bool
	var notificationFields bool
	var notificationErr error
	err := i.withQRInstance(ctx, job.InstanceID.String(), func(tx *gorm.DB) error {
		available, err := qrHistoryRevocationTable(tx, true)
		if err != nil {
			return err
		}
		if !available {
			return ErrQRHistoryRevocationSchema
		}
		if err := lockLoggedQRHistoryRevocations(tx, qrHistoryRevocationsReadLock); err != nil {
			return err
		}
		var fallback *instance_model.QRLogoutFallback
		if job.NotifyLogout {
			fallback, err = lookupQRLogoutFallbackForReplay(tx, job)
			if err != nil {
				return err
			}
			if fallback != nil && fallback.OnConnect != nil {
				job.OnConnect = fallback.OnConnect
			}
		}
		updated, err = markQRHistoryRevocationOffline(tx, job, reason)
		if err != nil {
			return err
		}
		if !updated {
			updated, err = resolveRevokedQRPairing(tx, job, reason)
			if err != nil {
				return err
			}
		}
		notificationFields, err = qrLogoutSchemaPresent(tx)
		if err != nil {
			return err
		}
		existing, err := qrHistoryRevocationExists(tx, job)
		if err != nil {
			return err
		}
		if job.LogoutHandledLive && !notificationFields {
			notificationErr = ErrQRLogoutNotificationSchema
		} else if job.NotifyLogout && !job.LogoutHandledLive {
			// Stage the intent before the proof can consume the remaining time.
			pending, notificationErr = tryRecordQRLogoutIntent(tx, job, !existing)
			if notificationErr != nil && !notificationFields {
				// Commit the fallback with the proof while regular notice storage is missing.
				var err error
				switch {
				case fallback != nil && (fallback.OnConnect != nil || job.OnConnect == nil):
					// The existing row already retains the notice and its metadata.
				case job.AuthNoticeRetained:
					err = withQRLogoutSavepoint(tx, qrLogoutCallbackStatementLimit, qrLogoutFallbackBudgetDivisor,
						qrLogoutRevocationCommitReserve, func(save *gorm.DB) error { return recordQRLogoutFallback(save, job) })
				default:
					err = recordQRLogoutFallback(tx, job)
				}
				if err == nil {
					notificationErr = nil
				} else {
					notificationErr = errors.Join(notificationErr, err)
					if !job.AuthNoticeRetained {
						return errors.Join(ErrQRLogoutNotificationSchema, notificationErr)
					}
				}
			}
		}
		if !existing {
			if err := lockLoggedQRHistoryRevocations(tx, qrHistoryRevocationsWriteLock); err != nil {
				return err
			}
			// A failed intent write makes the proof itself the outbox. The
			// proof, pending notice and offline state share one commit.
			if notificationFields && notificationErr != nil {
				pendingErr := tryInsertPendingQRLogoutProof(tx, job)
				if pendingErr != nil {
					// Some layouts accept a scheduled notice but reject the
					// pending form. This insert must still include the notice.
					if err := insertQRHistoryRevocation(tx, job, true, qrProofScheduledNotice); err != nil {
						return errors.Join(notificationErr, pendingErr, err)
					}
				}
				notificationErr = nil
				return nil
			}
			if err := insertQRHistoryRevocation(tx, job, notificationFields, qrProofWithoutNotice); err != nil {
				return errors.Join(notificationErr, err)
			}
			return nil
		}
		if job.LogoutHandledLive && notificationFields {
			result := qrHistoryScope(tx.Model(&instance_model.QRHistoryRevocation{}), &job).
				Where("client_name = ? AND notification_completed_at IS NULL", job.ClientName).
				Updates(qrLogoutCompletion())
			if result.Error != nil {
				return result.Error
			}
			return verifyQRLiveLogoutCompletion(tx, job)
		}
		if notificationFields && notificationErr != nil {
			// A proof recorded previously may still need its first notice.
			if err := lockLoggedQRHistoryRevocations(tx, qrHistoryRevocationsWriteLock); err != nil {
				return err
			}
			if err := tryScheduleQRLogoutNotification(tx, job); err != nil {
				if stageErr := stagePendingQRLogoutProofNotice(tx, job); stageErr != nil {
					return errors.Join(notificationErr, err, stageErr)
				}
			}
			notificationErr = nil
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
	// A host using the legacy schema leaves notification recovery to the
	// authentication store or the live callback until cutover completes.
	if errors.Is(notificationErr, ErrQRLogoutIntentSchema) {
		return updated, ErrQRLogoutNotificationSchema
	}
	return updated, errors.Join(ErrQRLogoutNotificationSchema, notificationErr)
}

func qrHistoryRevocationExists(tx *gorm.DB, proof instance_model.QRHistoryRevocation) (bool, error) {
	var retained bool
	// A plain read avoids waiting for a notification worker holding the proof row.
	row := qrHistoryScope(tx.Model(&instance_model.QRHistoryRevocation{}), &proof).Select("1")
	err := tx.Raw("SELECT EXISTS (?)", row).Scan(&retained).Error
	return retained, err
}

type qrProofNoticeState uint8

const (
	qrProofWithoutNotice qrProofNoticeState = iota
	qrProofPendingNotice
	qrProofScheduledNotice
)

func insertQRHistoryRevocation(tx *gorm.DB, proof instance_model.QRHistoryRevocation, notificationFields bool, notice qrProofNoticeState) error {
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
		// Only proofs written by an aware relay can prove that no WebSocket has been attempted.
		values["on_connect"] = nil
		values["notification_due_at"] = nil
		values["notification_pending_at"] = nil
		values["notification_completed_at"] = nil
		values["notification_claim_id"] = nil
		values["notification_confirmed_destinations"] = gorm.Expr("jsonb_build_object(?::text, true)", qrLogoutWebSocketTrackingKey)
		values["notification_webhook_payload"] = nil
		values["notification_webhook_payload_finalized"] = nil
		if proof.LogoutHandledLive {
			values["notification_completed_at"] = gorm.Expr("statement_timestamp()")
		}
	}
	if notice != qrProofWithoutNotice {
		assignment := qrRevokedAssignment(tx.Session(&gorm.Session{NewDB: true}), proof).Select("1").Where("connected = false")
		values["on_connect"] = proof.OnConnect
		due := gorm.Expr("CASE WHEN EXISTS (?) THEN statement_timestamp() END", assignment)
		if notice == qrProofScheduledNotice {
			values["notification_due_at"] = due
		} else {
			values["notification_pending_at"] = due
		}
		if notice == qrProofPendingNotice && proof.OnConnect != nil {
			// No older proof can have supplied competing metadata. An
			// explicit false distinguishes this from a legacy pending row.
			values["notification_confirmed_destinations"] = gorm.Expr("jsonb_build_object(?::text, false, ?::text, true)",
				qrLogoutIntentMetadataKey, qrLogoutWebSocketTrackingKey)
		}
	}
	insert := tx.Table("qr_history_revocations").Clauses(clause.OnConflict{DoNothing: true}).Create(values)
	if insert.Error != nil {
		return insert.Error
	}
	if notice == qrProofScheduledNotice {
		return verifyQRLogoutNotification(tx, proof)
	}
	if notice == qrProofPendingNotice {
		return verifyPendingQRLogoutProofNotice(tx, proof)
	}
	if proof.LogoutHandledLive && notificationFields {
		return verifyQRLiveLogoutCompletion(tx, proof)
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

func verifyQRLiveLogoutCompletion(tx *gorm.DB, proof instance_model.QRHistoryRevocation) error {
	completed, err := lockQRLogoutNotificationProof(tx, proof, true)
	if err == nil && !completed {
		return errors.New("QR live logout completion was not retained")
	}
	return err
}

func markQRHistoryRevocationOffline(tx *gorm.DB, job instance_model.QRHistoryRevocation, reason string) (bool, error) {
	result := qrRevokedAssignment(tx, job).
		Where("connected IS DISTINCT FROM false OR disconnect_reason IS DISTINCT FROM ?", reason).
		Updates(map[string]any{"connected": false, "disconnect_reason": reason})
	return result.RowsAffected == 1, result.Error
}

func resolveRevokedQRPairing(tx *gorm.DB, job instance_model.QRHistoryRevocation, reason string) (bool, error) {
	// Attribute this exact pending credential to the instance for the offline
	// notice and revocation fence, without ever reporting it as connected.
	result := tx.Table("instances").
		Where("id = ? AND client_name = ? AND pending_pairing_jid = ?", job.InstanceID, job.ClientName, job.JID).
		Where(`pending_pairing_checkpoint->>'auth_store_id' = ? AND pending_pairing_checkpoint->>'auth_generation' = ?
			AND pending_pairing_checkpoint->>'credential_fingerprint' = ?`, job.AuthStoreID.String(), job.AuthGeneration.String(), job.CredentialFingerprint).
		Where("pending_pairing_checkpoint->>'phase' IN (?, ?) AND pending_pairing_checkpoint->>'rollback_known' IS DISTINCT FROM 'true'",
			instance_model.QRPairingWriting, instance_model.QRPairingCanConfirm).
		Where(`((qr_auth_store_id IS NULL AND qr_auth_generation IS NULL AND qr_credential_fingerprint IS NULL)
			OR (jid = ? AND qr_auth_store_id = ? AND qr_auth_generation = ? AND qr_credential_fingerprint = ?))
		`, job.JID, job.AuthStoreID, job.AuthGeneration, job.CredentialFingerprint).
		Updates(map[string]any{
			"pending_pairing_jid": nil, "pending_pairing_checkpoint": nil, "qrcode": "",
			"connected": false, "disconnect_reason": reason, "jid": job.JID,
			"qr_auth_store_id": job.AuthStoreID, "qr_auth_generation": job.AuthGeneration, "qr_credential_fingerprint": job.CredentialFingerprint,
		})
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
		available, err := qrHistoryRevocationTable(tx, true)
		if err != nil || !available {
			return err
		}
		if err := lockLoggedQRHistoryRevocations(tx, qrHistoryRevocationsWriteLock); err != nil {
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
	if errors.Is(err, gorm.ErrRecordNotFound) || errors.Is(err, ErrQRHistoryRevocationSchema) || (err == nil && job.ClaimID == nil) {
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
