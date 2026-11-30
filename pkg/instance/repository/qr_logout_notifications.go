package instance_repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/google/uuid"
	"github.com/lib/pq"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var ErrQRLogoutNotificationSchema = errors.New("QR logout notification schema is unavailable")
var ErrQRLogoutAssignmentChanged = errors.New("QR logout credential is no longer assigned")
var ErrQRLogoutMetadataBusy = errors.New("QR logout metadata is temporarily locked")

func qrLogoutSchemaPresent(tx *gorm.DB) (bool, error) {
	var present bool
	err := tx.Raw(`SELECT count(*) = 8 FROM pg_catalog.pg_attribute
		WHERE attrelid = pg_catalog.to_regclass('qr_history_revocations')
			AND attnum > 0 AND NOT attisdropped AND NOT attnotnull
			AND (
				(attname IN ('on_connect', 'notification_webhook_payload_finalized') AND atttypid = 'pg_catalog.bool'::pg_catalog.regtype)
				OR (attname IN ('notification_due_at', 'notification_pending_at', 'notification_completed_at') AND atttypid = 'pg_catalog.timestamptz'::pg_catalog.regtype)
				OR (attname = 'notification_claim_id' AND atttypid = 'pg_catalog.uuid'::pg_catalog.regtype)
				OR (attname = 'notification_confirmed_destinations' AND atttypid = 'pg_catalog.jsonb'::pg_catalog.regtype)
				OR (attname = 'notification_webhook_payload' AND atttypid = 'pg_catalog.text'::pg_catalog.regtype)
			)`).Scan(&present).Error
	return present, err
}

func qrRevokedAssignment(tx *gorm.DB, proof instance_model.QRHistoryRevocation) *gorm.DB {
	return tx.Model(&instance_model.Instance{}).
		Where("id = ? AND client_name = ? AND jid = ? AND pending_pairing_jid IS NULL", proof.InstanceID, proof.ClientName, proof.JID).
		Where("qr_auth_store_id = ? AND qr_auth_generation = ? AND qr_credential_fingerprint = ?",
			proof.AuthStoreID, proof.AuthGeneration, proof.CredentialFingerprint)
}

const qrLogoutWriteBudgetDivisor = 3
const qrLogoutCallbackStatementLimit = 500 * time.Millisecond
const qrLogoutRelayStatementLimit = 2 * time.Second
const qrLogoutRelayRetryStatementLimit = 8 * time.Second
const qrLogoutRevocationCommitReserve = 100 * time.Millisecond
const qrLogoutFallbackBudgetDivisor = 5
const qrLogoutIntentWriteStatementLimit = 2 * time.Second
const qrLogoutProofWriteReserve = 8 * time.Second
const qrLogoutNoticeDueAt = "COALESCE(notification_due_at, notification_pending_at)"
const qrLogoutIntentMetadataKey = "intent_metadata_pending"
const qrLogoutWebSocketRetryKey = "websocket_retry_started"
const qrLogoutWebSocketDeferredKey = "websocket_retry_deferred"
const qrLogoutWebSocketCooldown = 30 * time.Second
const qrLogoutConfirmedDestinations = `COALESCE(NULLIF(notification_confirmed_destinations, 'null'::jsonb), '{}'::jsonb)`
const qrLogoutProgressWithoutMarker = `CASE WHEN jsonb_typeof(notification_confirmed_destinations) = 'object'
	THEN notification_confirmed_destinations - ?::text ELSE ` + qrLogoutConfirmedDestinations + ` END`
const qrLogoutIntentMetadataPending = `COALESCE((notification_confirmed_destinations -> ?::text) = 'true'::jsonb, notification_pending_at IS NOT NULL)`
const qrLogoutResolvedOnConnect = `CASE WHEN ` + qrLogoutIntentMetadataPending + `
	THEN COALESCE(?, on_connect) ELSE COALESCE(on_connect, ?) END`

func withQRLogoutSavepoint(db *gorm.DB, statementLimit, deadlineDivisor, commitReserve time.Duration, work func(*gorm.DB) error) error {
	deadline, bounded := db.Statement.Context.Deadline()
	if bounded && time.Until(deadline) <= 2*commitReserve {
		return context.DeadlineExceeded
	}
	return db.Transaction(func(tx *gorm.DB) error {
		if bounded && time.Until(deadline) <= commitReserve {
			return context.DeadlineExceeded
		}
		var previous struct {
			Value        string
			Milliseconds int64
		}
		if err := tx.Raw(`SELECT current_setting('statement_timeout') AS value, setting::bigint AS milliseconds
			FROM pg_catalog.pg_settings WHERE name = 'statement_timeout'`).Scan(&previous).Error; err != nil {
			return err
		}
		budget := statementLimit
		if bounded {
			budget = min(budget, (time.Until(deadline)-commitReserve)/deadlineDivisor)
		}
		if previous.Milliseconds > 0 {
			budget = min(budget, time.Duration(previous.Milliseconds)*time.Millisecond)
		}
		if budget < time.Millisecond {
			return context.DeadlineExceeded
		}
		if err := tx.Exec("SELECT set_config('statement_timeout', ?, true)", fmt.Sprintf("%dms", budget.Milliseconds())).Error; err != nil {
			return err
		}
		// Use the server timeout so a canceled scheduling statement can roll
		// back to the savepoint without canceling the transaction's context.
		if err := work(tx); err != nil {
			return err
		}
		return tx.Exec("SELECT set_config('statement_timeout', ?, true)", previous.Value).Error
	})
}

func tryInsertPendingQRLogoutProof(tx *gorm.DB, proof instance_model.QRHistoryRevocation) error {
	insert := func(pending *gorm.DB) error {
		return insertQRHistoryRevocation(pending, proof, true, qrProofPendingNotice)
	}
	reserve := 50 * time.Millisecond
	if deadline, bounded := tx.Statement.Context.Deadline(); bounded {
		remaining := time.Until(deadline)
		if remaining <= 2*qrLogoutRevocationCommitReserve {
			// Let the one-statement proof use the caller's deadline. A
			// savepoint still lets an immediate rejection try the other form.
			return tx.Transaction(insert)
		}
		if remaining < time.Second {
			// Subsecond callers split the time above the minimum proof budget
			// so a stalled pending-only write leaves time for the alternative.
			reserve = max(5*time.Millisecond, min(150*time.Millisecond, (remaining-150*time.Millisecond)/2))
		} else {
			// Both forms write the proof. Give that common write its budget
			// and leave any time beyond it for the scheduled fallback.
			reserve = max(reserve, remaining-qrLogoutProofWriteReserve)
		}
	}
	return withQRLogoutSavepoint(tx, qrLogoutProofWriteReserve, 1, reserve, insert)
}

func stagePendingQRLogoutProofNotice(tx *gorm.DB, proof instance_model.QRHistoryRevocation) error {
	current := qrRevokedAssignment(tx.Session(&gorm.Session{NewDB: true}), proof).Select("1").Where("connected = false")
	if err := qrHistoryScope(tx.Model(&instance_model.QRHistoryRevocation{}), &proof).
		Where("client_name = ? AND notification_completed_at IS NULL AND EXISTS (?)", proof.ClientName, current).
		Where("isfinite(notification_due_at) IS NOT TRUE").
		Updates(map[string]any{
			"on_connect":              gorm.Expr("COALESCE(on_connect, ?)", proof.OnConnect),
			"notification_due_at":     nil,
			"notification_pending_at": gorm.Expr("CASE WHEN isfinite(notification_pending_at) THEN notification_pending_at ELSE statement_timestamp() END"),
		}).Error; err != nil {
		return err
	}
	return verifyPendingQRLogoutProofNotice(tx, proof)
}

func tryScheduleQRLogoutNotification(tx *gorm.DB, proof instance_model.QRHistoryRevocation) error {
	return withQRLogoutSavepoint(tx, qrLogoutProofWriteReserve, 1, qrLogoutRevocationCommitReserve, func(schedule *gorm.DB) error {
		completed, err := lockQRLogoutNotificationProof(schedule, proof, true)
		if err != nil || completed {
			return err
		}
		// An older intent may already contain the first known metadata.
		intent := proof
		intent.OnConnect = nil
		metadataPending, err := tryRestoreQRLogoutIntentMetadata(schedule, &intent)
		if err != nil {
			return err
		}
		if intent.OnConnect != nil {
			proof.OnConnect = intent.OnConnect
		}
		if err := scheduleQRLogoutNotification(schedule, proof, intent.OnConnect, metadataPending); err != nil {
			return err
		}
		return verifyQRLogoutNotification(schedule, proof)
	})
}

func lockQRLogoutNotificationProof(tx *gorm.DB, proof instance_model.QRHistoryRevocation, wait bool) (bool, error) {
	var saved struct {
		ClientName              string
		NotificationCompletedAt *time.Time
	}
	lock := clause.Locking{Strength: "UPDATE"}
	if !wait {
		lock.Options = "NOWAIT"
	}
	err := qrHistoryScope(tx.Model(&instance_model.QRHistoryRevocation{}), &proof).
		Select("client_name", "notification_completed_at").Clauses(lock).Take(&saved).Error
	return saved.ClientName == proof.ClientName && saved.NotificationCompletedAt != nil, err
}

func verifyQRLogoutNotification(tx *gorm.DB, proof instance_model.QRHistoryRevocation) error {
	return verifyQRLogoutNotice(tx, proof, false)
}

func verifyPendingQRLogoutProofNotice(tx *gorm.DB, proof instance_model.QRHistoryRevocation) error {
	return verifyQRLogoutNotice(tx, proof, true)
}

func verifyQRLogoutNotice(tx *gorm.DB, proof instance_model.QRHistoryRevocation, includePending bool) error {
	durable, err := qrLogoutNoticeRetained(tx, proof, includePending)
	if err == nil && !durable {
		return errors.New("QR logout notification was not retained")
	}
	return err
}

func (i *instanceRepository) HasScheduledQRLogoutNotification(ctx context.Context, proof instance_model.QRHistoryRevocation) (bool, error) {
	return qrLogoutNoticeRetained(i.db.WithContext(ctx), proof, false)
}

func qrLogoutNoticeRetained(tx *gorm.DB, proof instance_model.QRHistoryRevocation, includePending bool) (bool, error) {
	current := qrRevokedAssignment(tx.Session(&gorm.Session{NewDB: true}), proof).Select("1").Where("connected = false")
	retained := qrHistoryScope(tx.Model(&instance_model.QRHistoryRevocation{}), &proof).
		Select("1").Where("client_name = ?", proof.ClientName).
		Where(`EXISTS (SELECT 1 FROM pg_catalog.pg_class
			WHERE oid = pg_catalog.to_regclass('qr_history_revocations') AND relpersistence = 'p')`).
		Where(`(notification_completed_at IS NOT NULL OR NOT EXISTS (?) OR
			(isfinite(CASE WHEN ? THEN `+qrLogoutNoticeDueAt+` ELSE notification_due_at END)
				AND (NOT ? OR on_connect IS NOT NULL)))`, current, includePending, proof.OnConnect != nil)
	var durable bool
	err := tx.Raw("SELECT EXISTS (?)", retained).Scan(&durable).Error
	return durable, err
}

func scheduleQRLogoutNotification(tx *gorm.DB, proof instance_model.QRHistoryRevocation, savedIntentOnConnect *bool, metadataPending bool) error {
	query := qrHistoryScope(tx.Model(&instance_model.QRHistoryRevocation{}), &proof).Where("client_name = ?", proof.ClientName)
	updates := map[string]any{
		"on_connect":                          gorm.Expr(qrLogoutResolvedOnConnect, qrLogoutIntentMetadataKey, savedIntentOnConnect, proof.OnConnect),
		"notification_confirmed_destinations": gorm.Expr(qrLogoutProgressWithoutMarker, qrLogoutIntentMetadataKey),
		"notification_pending_at":             nil,
	}
	if savedIntentOnConnect == nil {
		updates["on_connect"] = gorm.Expr("COALESCE(on_connect, ?)", proof.OnConnect)
	}
	if metadataPending {
		updates["on_connect"] = gorm.Expr("COALESCE(on_connect, ?)", proof.OnConnect)
		updates["notification_confirmed_destinations"] = gorm.Expr(`CASE WHEN on_connect IS NULL OR `+qrLogoutIntentMetadataPending+` THEN
			(CASE WHEN jsonb_typeof(notification_confirmed_destinations) = 'object'
				THEN notification_confirmed_destinations ELSE '{}'::jsonb END) || jsonb_build_object(?::text, true)
			ELSE `+qrLogoutProgressWithoutMarker+` END`, qrLogoutIntentMetadataKey, qrLogoutIntentMetadataKey, qrLogoutIntentMetadataKey)
	}
	current := qrRevokedAssignment(tx.Session(&gorm.Session{NewDB: true}), proof).Select("1").Where("connected = false")
	updates["notification_due_at"] = gorm.Expr(`CASE WHEN notification_completed_at IS NULL AND EXISTS (?)
			AND isfinite(notification_due_at) IS NOT TRUE THEN statement_timestamp() ELSE notification_due_at END`, current)
	return query.Updates(updates).Error
}

func (i *instanceRepository) ClaimQRLogoutNotification(ctx context.Context, owner string, lease time.Duration) (*instance_model.QRLogoutNotification, error) {
	return i.ClaimQRLogoutWithWebSocketReceivers(ctx, owner, lease, nil, false)
}

func (i *instanceRepository) ClaimQRLogoutWithWebSocketReceivers(ctx context.Context, owner string, lease time.Duration, instanceIDs []string, broadcast bool) (*instance_model.QRLogoutNotification, error) {
	receivers := make([]string, 0, len(instanceIDs))
	for _, id := range instanceIDs {
		if parsed, err := uuid.Parse(id); err == nil && parsed.String() == id {
			receivers = append(receivers, id)
		}
	}
	var job instance_model.QRLogoutNotification
	db := i.db.Session(&gorm.Session{Logger: qrDBLogger}).WithContext(ctx)
	err := db.Transaction(func(tx *gorm.DB) error {
		colocated, err := qrHistoryRevocationTable(tx, true)
		if err != nil || !colocated {
			return err
		}
		if err := lockLoggedQRHistoryRevocations(tx, qrHistoryRevocationsWriteLock); err != nil {
			return err
		}
		available, err := qrLogoutSchemaPresent(tx)
		if err != nil || !available {
			return err
		}
		var skipped [][]any
		for range 8 {
			query := tx.Table("qr_history_revocations").Select(`instance_id, auth_store_id, auth_generation, jid,
				credential_fingerprint, client_name, on_connect,
				`+qrLogoutProgressWithoutMarker+` AS notification_confirmed_destinations,
				`+qrLogoutIntentMetadataPending+` AS intent_metadata_pending,
				CASE WHEN notification_webhook_payload_finalized THEN notification_webhook_payload ELSE '' END AS webhook_payload`,
				qrLogoutIntentMetadataKey, qrLogoutIntentMetadataKey).
				Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
				Where(`client_name = ? AND notification_completed_at IS NULL
					AND (notification_due_at IS NOT NULL OR notification_pending_at IS NOT NULL)`, owner).
				Order(qrLogoutNoticeDueAt + ", instance_id")
			if broadcast || len(receivers) != 0 {
				query = query.Where(qrLogoutNoticeDueAt+` <= statement_timestamp() + ? * interval '1 millisecond'`, qrLogoutWebSocketCooldown.Milliseconds()).
					Where(`(`+qrLogoutNoticeDueAt+` <= statement_timestamp() OR (
					notification_claim_id IS NULL AND notification_confirmed_destinations -> ?::text = 'true'::jsonb
					AND notification_due_at - ? * interval '1 millisecond' <= statement_timestamp()
					AND (? OR instance_id = ANY(?::uuid[]))))`,
						qrLogoutWebSocketDeferredKey, qrLogoutWebSocketCooldown.Milliseconds(), broadcast, pq.Array(receivers))
			} else {
				query = query.Where(qrLogoutNoticeDueAt + ` <= statement_timestamp()`)
			}
			if len(skipped) != 0 {
				query = query.Where("(instance_id, auth_store_id, auth_generation, jid, credential_fingerprint) NOT IN ?", skipped)
			}
			job = instance_model.QRLogoutNotification{}
			switch err := query.Take(&job).Error; {
			case errors.Is(err, gorm.ErrRecordNotFound):
				return nil
			case err != nil:
				return err
			}
			token := uuid.New()
			scope := qrHistoryScope(tx.Model(&instance_model.QRHistoryRevocation{}), &job.QRHistoryRevocation)
			result := scope.Updates(map[string]any{
				"notification_claim_id":   token,
				"notification_due_at":     gorm.Expr("statement_timestamp() + ? * interval '1 millisecond'", lease.Milliseconds()),
				"notification_pending_at": nil,
				"notification_confirmed_destinations": gorm.Expr(`CASE
					WHEN notification_pending_at IS NULL THEN notification_confirmed_destinations
					WHEN `+qrLogoutIntentMetadataPending+` THEN
					`+qrLogoutConfirmedDestinations+` || jsonb_build_object(?::text, true)
					ELSE `+qrLogoutProgressWithoutMarker+` END`, qrLogoutIntentMetadataKey, qrLogoutIntentMetadataKey, qrLogoutIntentMetadataKey),
			})
			if result.Error != nil {
				return result.Error
			}
			if result.RowsAffected != 0 {
				job.NotificationClaimID = token
				return nil
			}
			if err := qrHistoryScope(tx.Model(&instance_model.QRHistoryRevocation{}), &job.QRHistoryRevocation).
				Where("notification_due_at IS NULL AND notification_pending_at IS NOT NULL").
				Update("notification_pending_at", gorm.Expr("statement_timestamp() + interval '1 second'")).Error; err != nil {
				return err
			}
			skipped = append(skipped, []any{job.InstanceID, job.AuthStoreID, job.AuthGeneration, job.JID, job.CredentialFingerprint})
		}
		return nil
	})
	if errors.Is(err, gorm.ErrRecordNotFound) || errors.Is(err, ErrQRHistoryRevocationSchema) || (err == nil && job.NotificationClaimID == uuid.Nil) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &job, nil
}

func qrLogoutClaim(tx *gorm.DB, job *instance_model.QRLogoutNotification) *gorm.DB {
	return qrHistoryScope(tx.Model(&instance_model.QRHistoryRevocation{}), &job.QRHistoryRevocation).
		Where("client_name = ? AND notification_claim_id = ? AND notification_completed_at IS NULL AND notification_due_at > statement_timestamp()",
			job.ClientName, job.NotificationClaimID)
}

func (i *instanceRepository) RetryQRLogoutNotification(ctx context.Context, job *instance_model.QRLogoutNotification) error {
	return updateExistingInstance(qrLogoutClaim(i.db.WithContext(ctx), job).Updates(map[string]any{
		"notification_claim_id": nil,
		"notification_due_at":   gorm.Expr("statement_timestamp() + interval '1 second'"),
		"notification_confirmed_destinations": gorm.Expr(`CASE WHEN jsonb_typeof(notification_confirmed_destinations) = 'object'
			THEN notification_confirmed_destinations - ?::text ELSE notification_confirmed_destinations END`, qrLogoutWebSocketDeferredKey),
	}))
}

func (i *instanceRepository) RetryQRLogoutWebSocket(ctx context.Context, job *instance_model.QRLogoutNotification, delay time.Duration) error {
	return updateExistingInstance(qrLogoutClaim(i.db.WithContext(ctx), job).Updates(map[string]any{
		"notification_claim_id": nil,
		"notification_due_at": gorm.Expr(`statement_timestamp() + ? * interval '1 millisecond'
			+ CASE WHEN notification_confirmed_destinations -> ?::text = 'true'::jsonb
				THEN ? * interval '1 millisecond' ELSE interval '0 seconds' END`,
			delay.Milliseconds(), qrLogoutWebSocketRetryKey, qrLogoutWebSocketCooldown.Milliseconds()),
		"notification_confirmed_destinations": gorm.Expr(qrLogoutConfirmedDestinations+` || jsonb_build_object(?::text, true,
			?::text, COALESCE(notification_confirmed_destinations -> ?::text = 'true'::jsonb, false))`,
			qrLogoutWebSocketRetryKey, qrLogoutWebSocketDeferredKey, qrLogoutWebSocketRetryKey),
	}))
}

func (i *instanceRepository) WithQRLogoutAssignment(ctx context.Context, job *instance_model.QRLogoutNotification, use func(*instance_model.Instance, *bool) error) error {
	return i.withQRLogoutAssignment(ctx, job, func(_ *gorm.DB, current *instance_model.Instance, metadata *bool) error {
		return use(current, metadata)
	})
}

func (i *instanceRepository) WithQRLogoutRoute(ctx context.Context, job *instance_model.QRLogoutNotification, use func(*instance_model.Instance) error) error {
	return i.withQRLogoutNotification(ctx, job, func(_ *gorm.DB, current *instance_model.Instance) error {
		if current == nil {
			return ErrQRLogoutAssignmentChanged
		}
		return use(current)
	})
}

func (i *instanceRepository) withQRLogoutAssignment(ctx context.Context, job *instance_model.QRLogoutNotification, use func(*gorm.DB, *instance_model.Instance, *bool) error) error {
	return i.withQRLogoutNotification(ctx, job, func(tx *gorm.DB, current *instance_model.Instance) error {
		if current == nil {
			return ErrQRLogoutAssignmentChanged
		}
		proof := job.QRHistoryRevocation
		if proof.OnConnect == nil || job.IntentMetadataPending {
			// A replay may have supplied metadata after this delivery was claimed.
			var pending bool
			if err := qrLogoutClaim(tx, job).Select(`on_connect, COALESCE(jsonb_exists(notification_confirmed_destinations, ?), false)`,
				qrLogoutIntentMetadataKey).Row().Scan(&proof.OnConnect, &pending); err != nil {
				return err
			}
			if proof.OnConnect == nil || pending {
				if err := restoreQRLogoutIntentMetadata(tx, &proof); err != nil {
					return err
				}
			}
			if proof.OnConnect == nil {
				fallback, err := lookupQRLogoutFallbackForReplay(tx, proof)
				if err != nil {
					return err
				}
				if fallback != nil {
					proof.OnConnect = fallback.OnConnect
				}
			}
		}
		return use(tx, current, proof.OnConnect)
	})
}

func (i *instanceRepository) withQRLogoutNotification(ctx context.Context, job *instance_model.QRLogoutNotification, use func(*gorm.DB, *instance_model.Instance) error) error {
	return i.withQRInstanceLock(ctx, job.InstanceID.String(), true, func(tx *gorm.DB) error {
		var claimed int64
		if err := qrLogoutClaim(tx, job).Count(&claimed).Error; err != nil {
			return err
		}
		if claimed != 1 {
			return gorm.ErrRecordNotFound
		}
		var current instance_model.Instance
		// Ordinary config writes also take a row lock. Hold a share lock
		// through dispatch, even if the writer doesn't use QR advisory locks.
		err := qrRevokedAssignment(tx, job.QRHistoryRevocation).Where("connected = false").
			Clauses(clause.Locking{Strength: "SHARE"}).Take(&current).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return use(tx, nil)
		}
		if err != nil {
			return err
		}
		return use(tx, &current)
	})
}

func (i *instanceRepository) SaveQRLogoutProgress(ctx context.Context, job *instance_model.QRLogoutNotification, confirmed string) error {
	return updateExistingInstance(qrLogoutClaim(i.db.WithContext(ctx), job).
		Update("notification_confirmed_destinations", gorm.Expr(`(?::jsonb - ?::text) || CASE
			WHEN jsonb_exists(notification_confirmed_destinations, ?) THEN jsonb_build_object(?::text, true)
			ELSE '{}'::jsonb END`, confirmed, qrLogoutIntentMetadataKey, qrLogoutIntentMetadataKey, qrLogoutIntentMetadataKey)))
}

func (i *instanceRepository) PinQRLogoutWebhookPayload(ctx context.Context, job *instance_model.QRLogoutNotification, payload string, validate func(*instance_model.Instance, *bool) error) (string, bool, error) {
	var row struct{ NotificationWebhookPayload string }
	var created bool
	err := i.withQRLogoutAssignment(ctx, job, func(tx *gorm.DB, current *instance_model.Instance, metadata *bool) error {
		if err := validate(current, metadata); err != nil {
			return err
		}
		db := tx.Session(&gorm.Session{Logger: qrDBLogger})
		result := qrLogoutClaim(db, job).Model(&row).Table("qr_history_revocations").
			Where("notification_webhook_payload_finalized IS NOT TRUE").
			Clauses(clause.Returning{Columns: []clause.Column{{Name: "notification_webhook_payload"}}}).
			Update("notification_webhook_payload", payload)
		if result.Error != nil {
			return result.Error
		}
		created = result.RowsAffected != 0
		if created {
			return nil
		}
		return qrLogoutClaim(db, job).Select("notification_webhook_payload").Take(&row).Error
	})
	if err != nil {
		return "", false, err
	}
	if saved := row.NotificationWebhookPayload; saved != "" {
		return saved, created, nil
	}
	return "", false, errors.New("QR logout webhook payload was not retained")
}

func (i *instanceRepository) FinalizeQRLogoutWebhookPayload(ctx context.Context, job *instance_model.QRLogoutNotification, payload string, validate func(*instance_model.Instance, *bool) error) error {
	return i.withQRLogoutAssignment(ctx, job, func(tx *gorm.DB, current *instance_model.Instance, metadata *bool) error {
		if err := validate(current, metadata); err != nil {
			return err
		}
		db := tx.Session(&gorm.Session{Logger: qrDBLogger})
		return updateExistingInstance(qrLogoutClaim(db, job).
			Where("notification_webhook_payload = ?", payload).
			Update("notification_webhook_payload_finalized", true))
	})
}

func (i *instanceRepository) DiscardUnsentQRLogoutWebhookPayload(ctx context.Context, job *instance_model.QRLogoutNotification, payload string) error {
	db := i.db.Session(&gorm.Session{Logger: qrDBLogger}).WithContext(ctx)
	return updateExistingInstance(qrLogoutClaim(db, job).
		Where("notification_webhook_payload = ?", payload).
		Updates(map[string]any{"notification_webhook_payload": nil, "notification_webhook_payload_finalized": nil}))
}

func (i *instanceRepository) CompleteQRLogoutNotification(ctx context.Context, job *instance_model.QRLogoutNotification, check func(*instance_model.Instance) error) error {
	return i.withQRLogoutNotification(ctx, job, func(tx *gorm.DB, current *instance_model.Instance) error {
		if current != nil {
			if err := check(current); err != nil {
				return err
			}
		}
		return updateExistingInstance(qrLogoutClaim(tx, job).Updates(qrLogoutCompletion()))
	})
}

func qrLogoutCompletion() map[string]any {
	return map[string]any{
		"notification_completed_at":              gorm.Expr("statement_timestamp()"),
		"notification_due_at":                    nil,
		"notification_pending_at":                nil,
		"notification_claim_id":                  nil,
		"notification_confirmed_destinations":    nil,
		"notification_webhook_payload":           nil,
		"notification_webhook_payload_finalized": nil,
	}
}
