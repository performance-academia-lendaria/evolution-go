package instance_repository

import (
	"context"
	"database/sql"
	"errors"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var ErrQRLogoutIntentSchema = errors.New("QR logout intent store is unavailable")
var errQRLogoutIntentBusy = errors.New("QR logout intent is locked")

const qrLogoutIntentTableName = "qr_logout_intents"
const qrLogoutIntentColumns = "instance_id, auth_store_id, auth_generation, jid, credential_fingerprint, client_name, on_connect"
const qrLogoutIntentOrder = "retry_at, instance_id, auth_store_id, auth_generation, jid, credential_fingerprint"
const maxQRLogoutIntentsPerPoll = 32
const qrLogoutIntentRetryDelay = 5 * time.Second

type qrLogoutIntentCandidate struct {
	instance_model.QRHistoryRevocation `gorm:"embedded"`
	RetryAt                            time.Time
	ScannedAt                          time.Time
}

// QRLogoutIntentCursor belongs to one relay and advances through its host's eligible intents.
type QRLogoutIntentCursor struct {
	last    qrLogoutIntentCandidate
	through time.Time
}

func qrLogoutIntentTable(db *gorm.DB) (bool, error) {
	var present bool
	err := db.Raw(`SELECT EXISTS (
		SELECT 1 FROM pg_catalog.pg_class AS intent
		JOIN pg_catalog.pg_class AS revocation ON revocation.relnamespace = intent.relnamespace
		WHERE intent.oid = pg_catalog.to_regclass('qr_logout_intents') AND intent.relkind = 'r' AND intent.relpersistence = 'p'
		AND revocation.oid = pg_catalog.to_regclass('qr_history_revocations')
		AND NOT EXISTS (SELECT FROM pg_catalog.pg_constraint WHERE conrelid = intent.oid AND contype = 'f'))`).Scan(&present).Error
	return present, err
}

func checkQRLogoutIntents(db *gorm.DB) error {
	present, err := qrLogoutIntentTable(db)
	if err != nil {
		return err
	}
	if !present {
		return ErrQRLogoutIntentSchema
	}
	err = db.Raw(`SELECT count(*) = 9 AND EXISTS (
			SELECT 1 FROM pg_catalog.pg_index AS key
			WHERE key.indrelid = pg_catalog.to_regclass('qr_logout_intents')
			AND key.indisprimary AND key.indisvalid AND key.indimmediate AND key.indnkeyatts = 5
			AND (SELECT count(*) FROM unnest(key.indkey) WITH ORDINALITY AS key_entry(column_number, index_position)
				JOIN pg_catalog.pg_attribute AS key_column ON key_column.attrelid = key.indrelid AND key_column.attnum = key_entry.column_number
				WHERE key_entry.index_position <= key.indnkeyatts
				AND key_column.attname IN ('instance_id', 'auth_store_id', 'auth_generation', 'jid', 'credential_fingerprint')) = 5
		) FROM pg_catalog.pg_attribute
		WHERE attrelid = pg_catalog.to_regclass('qr_logout_intents') AND attnum > 0 AND NOT attisdropped AND (
			(attname IN ('instance_id', 'auth_store_id', 'auth_generation') AND attnotnull AND atttypid = 'pg_catalog.uuid'::pg_catalog.regtype)
			OR (attname IN ('jid', 'credential_fingerprint', 'client_name') AND attnotnull AND atttypid = 'pg_catalog.text'::pg_catalog.regtype)
			OR (attname IN ('created_at', 'retry_at') AND attnotnull AND atthasdef AND atttypid = 'pg_catalog.timestamptz'::pg_catalog.regtype)
			OR (attname = 'on_connect' AND NOT attnotnull AND atttypid = 'pg_catalog.bool'::pg_catalog.regtype)
		)`).Scan(&present).Error
	if err != nil {
		return err
	}
	if !present {
		return ErrQRLogoutIntentSchema
	}
	err = db.Raw(`SELECT pg_catalog.has_table_privilege('qr_logout_intents', 'SELECT')
		AND pg_catalog.has_table_privilege('qr_logout_intents', 'INSERT')
		AND pg_catalog.has_table_privilege('qr_logout_intents', 'UPDATE')
		AND pg_catalog.has_table_privilege('qr_logout_intents', 'DELETE')`).Scan(&present).Error
	if err == nil && !present {
		return ErrQRLogoutIntentSchema
	}
	return err
}

func tryRecordQRLogoutIntent(tx *gorm.DB, proof instance_model.QRHistoryRevocation, freshProof bool) (bool, error) {
	var pending bool
	limit := qrLogoutIntentWriteStatementLimit
	if deadline, bounded := tx.Statement.Context.Deadline(); bounded && freshProof {
		remaining := time.Until(deadline)
		// Leave the former proof budget available. Short callers get only
		// a quick staging attempt before writing the proof.
		limit = min(limit, max(remaining-qrLogoutProofWriteReserve-2*qrLogoutRevocationCommitReserve, remaining/100))
	}
	// Leave room for timeout restoration, savepoint rollback and commit.
	err := withQRLogoutSavepoint(tx, limit, qrLogoutFallbackBudgetDivisor, qrLogoutRevocationCommitReserve, func(intent *gorm.DB) error {
		var err error
		pending, err = recordQRLogoutIntent(intent, proof)
		return err
	})
	return pending, err
}

func recordQRLogoutIntent(tx *gorm.DB, proof instance_model.QRHistoryRevocation) (bool, error) {
	available, err := qrLogoutIntentTable(tx)
	if err != nil {
		return false, err
	}
	if !available {
		return false, ErrQRLogoutIntentSchema
	}
	if err := tx.Exec("LOCK TABLE qr_logout_intents IN ROW EXCLUSIVE MODE NOWAIT").Error; err != nil {
		return false, err
	}
	// Recheck under the lock before relying on this table as the durable copy.
	available, err = qrLogoutIntentTable(tx)
	if err != nil {
		return false, err
	}
	if !available {
		return false, ErrQRLogoutIntentSchema
	}
	assignment := func() *gorm.DB {
		return qrRevokedAssignment(tx.Session(&gorm.Session{NewDB: true}), proof).Select("1")
	}
	saved := qrHistoryScope(tx.Table(qrLogoutIntentTableName), &proof).
		Select("1").Where("client_name = ? AND isfinite(created_at) AND isfinite(retry_at)", proof.ClientName)
	if proof.OnConnect != nil {
		saved = saved.Where("on_connect IS NOT NULL")
	}
	// A direct fallback may have recorded the first known value while the
	// intent was locked. Read it without waiting for the delivery row lock.
	priorMetadata := qrHistoryScope(tx.Model(&instance_model.QRHistoryRevocation{}), &proof).
		Where("client_name = ?", proof.ClientName).Select("(to_jsonb(qr_history_revocations)->>'on_connect')::boolean")
	var state struct {
		Current  bool
		Retained bool
	}
	err = tx.Raw(`WITH written AS (
		INSERT INTO qr_logout_intents (`+qrLogoutIntentColumns+`, created_at, retry_at)
		SELECT ?, ?, ?, ?, ?, ?, COALESCE((?), ?), statement_timestamp(), statement_timestamp() WHERE EXISTS (?)
		ON CONFLICT (instance_id, auth_store_id, auth_generation, jid, credential_fingerprint)
		DO UPDATE SET on_connect = excluded.on_connect
		WHERE qr_logout_intents.client_name = excluded.client_name AND qr_logout_intents.on_connect IS NULL
			AND excluded.on_connect IS NOT NULL
		RETURNING client_name, on_connect, created_at, retry_at
	) SELECT EXISTS (?) AS current, (EXISTS (
		SELECT FROM written WHERE client_name = ? AND isfinite(created_at) AND isfinite(retry_at)
			AND (NOT ? OR on_connect IS NOT NULL)
	) OR EXISTS (?)) AS retained`, proof.InstanceID, proof.AuthStoreID, proof.AuthGeneration, proof.JID,
		proof.CredentialFingerprint, proof.ClientName, priorMetadata, proof.OnConnect, assignment().Where("connected = false"),
		assignment(), proof.ClientName, proof.OnConnect != nil, saved).Scan(&state).Error
	if err == nil && state.Current && !state.Retained {
		return false, errors.New("QR logout intent was not persisted")
	}
	return state.Current && state.Retained, err
}

func restoreQRLogoutIntentMetadata(tx *gorm.DB, proof *instance_model.QRHistoryRevocation) error {
	err := lookupQRLogoutIntentMetadata(tx, proof)
	if qrLogoutIntentPermissionDenied(err) {
		return nil
	}
	if qrLogoutIntentLockUnavailable(err) {
		return ErrQRLogoutMetadataBusy
	}
	return err
}

func tryRestoreQRLogoutIntentMetadata(tx *gorm.DB, proof *instance_model.QRHistoryRevocation) (bool, error) {
	err := lookupQRLogoutIntentMetadata(tx, proof)
	if qrLogoutIntentLockUnavailable(err) || qrLogoutIntentPermissionDenied(err) {
		return true, nil
	}
	return false, err
}

func lookupQRLogoutIntentMetadata(tx *gorm.DB, proof *instance_model.QRHistoryRevocation) error {
	available, err := qrLogoutIntentTable(tx)
	if err != nil || !available {
		return err
	}
	return tx.Transaction(func(lookup *gorm.DB) error {
		if err := lookup.Exec("LOCK TABLE qr_logout_intents IN ACCESS SHARE MODE NOWAIT").Error; err != nil {
			return err
		}
		return readQRLogoutIntentMetadata(lookup, proof)
	})
}

func qrLogoutIntentPermissionDenied(err error) bool {
	var pgError interface{ SQLState() string }
	return errors.As(err, &pgError) && pgError.SQLState() == "42501"
}

func readQRLogoutIntentMetadata(tx *gorm.DB, proof *instance_model.QRHistoryRevocation) error {
	var saved bool
	err := qrHistoryScope(tx.Table(qrLogoutIntentTableName), proof).
		Where("client_name = ? AND on_connect IS NOT NULL", proof.ClientName).
		Select("on_connect").Row().Scan(&saved)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err == nil {
		proof.OnConnect = &saved
	}
	return err
}

func (i *instanceRepository) tryTransferCommittedQRLogoutIntent(ctx context.Context, proof instance_model.QRHistoryRevocation) {
	if deadline, bounded := ctx.Deadline(); bounded && time.Until(deadline) < 2*qrLogoutRevocationCommitReserve {
		return
	}
	quick, cancel := context.WithTimeout(ctx, qrLogoutCallbackStatementLimit)
	defer cancel()
	db := i.db.Session(&gorm.Session{Logger: qrDBLogger}).WithContext(quick)
	if available, err := qrLogoutIntentTable(db); err == nil && available {
		_, _ = tryPromoteQRLogoutIntent(db, proof, false)
	}
}

func (i *instanceRepository) PromoteQRLogoutIntent(ctx context.Context, owner string, cursor *QRLogoutIntentCursor) (bool, error) {
	db := i.db.Session(&gorm.Session{Logger: qrDBLogger}).WithContext(ctx)
	available, err := qrLogoutIntentTable(db)
	if err != nil || !available {
		return false, err
	}
	var skippedInstances []uuid.UUID
	var earlierFailure error
	for range maxQRLogoutIntentsPerPoll {
		query := db.Table(qrLogoutIntentTableName).Select(qrLogoutIntentColumns+", retry_at, statement_timestamp() AS scanned_at").
			Where("client_name = ?", owner)
		if cursor.through.IsZero() {
			query = query.Where("retry_at <= statement_timestamp()")
		} else {
			query = query.Where("retry_at <= ?", cursor.through)
		}
		if len(skippedInstances) != 0 {
			query = query.Where("instance_id NOT IN ?", skippedInstances)
		}
		if last := cursor.last; !last.RetryAt.IsZero() {
			query = query.Where("("+qrLogoutIntentOrder+") > (?, ?, ?, ?, ?, ?)", last.RetryAt, last.InstanceID,
				last.AuthStoreID, last.AuthGeneration, last.JID, last.CredentialFingerprint)
		}
		var candidate qrLogoutIntentCandidate
		err := query.Order(qrLogoutIntentOrder).Take(&candidate).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			*cursor = QRLogoutIntentCursor{}
			return false, earlierFailure
		}
		if err != nil {
			return false, errors.Join(earlierFailure, err)
		}
		if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < 25*time.Millisecond {
			return false, earlierFailure
		}
		// A fixed cutoff prevents continuous arrivals from hiding work skipped earlier.
		if cursor.through.IsZero() {
			cursor.through = candidate.ScannedAt
		}
		cursor.last = candidate
		processed, err := tryPromoteQRLogoutIntent(db, candidate.QRHistoryRevocation, true)
		if processed {
			return true, errors.Join(earlierFailure, err)
		}
		if errors.Is(err, ErrQRHistoryRevocationSchema) {
			return false, err
		}
		if earlierFailure == nil && !qrLogoutIntentLockUnavailable(err) {
			earlierFailure = err
		}
		if errors.Is(err, errQRLogoutIntentBusy) {
			skippedInstances = append(skippedInstances, candidate.InstanceID)
		}
	}
	return false, earlierFailure
}

func qrLogoutIntentLockUnavailable(err error) bool {
	var pgError interface{ SQLState() string }
	return errors.Is(err, errQRLogoutIntentBusy) || (errors.As(err, &pgError) && pgError.SQLState() == "55P03")
}

func tryPromoteQRLogoutIntent(db *gorm.DB, candidate instance_model.QRHistoryRevocation, postponeOnFailure bool) (bool, error) {
	var processed bool
	var scheduleErr error
	err := db.Transaction(func(tx *gorm.DB) error {
		// Keep the same lock order as the writer. The first scan is only
		// advisory. Another relay may already have handed off its candidate.
		var locked bool
		if err := tx.Raw("SELECT pg_try_advisory_xact_lock(hashtextextended(?::text, ?))",
			candidate.InstanceID.String(), qrInstanceLockNamespace).Scan(&locked).Error; err != nil {
			return err
		}
		if !locked {
			return errQRLogoutIntentBusy
		}
		colocated, err := qrHistoryRevocationTable(tx, true)
		if err != nil {
			return err
		}
		if !colocated {
			return ErrQRHistoryRevocationSchema
		}
		// A table lock acquired after the candidate scan must not block
		// promotion while it holds the instance advisory lock.
		if err := tx.Exec("LOCK TABLE qr_logout_intents IN ROW EXCLUSIVE MODE NOWAIT").Error; err != nil {
			return err
		}
		scope := func(db *gorm.DB) *gorm.DB {
			return qrHistoryScope(db.Table(qrLogoutIntentTableName), &candidate).
				Where("client_name = ?", candidate.ClientName)
		}
		lockIntent := func(db *gorm.DB) error {
			var row instance_model.QRHistoryRevocation
			return scope(db).Select("instance_id").
				Clauses(clause.Locking{Strength: "UPDATE", Options: "NOWAIT"}).Take(&row).Error
		}
		postpone := func() error {
			return withQRLogoutSavepoint(tx, qrLogoutRelayStatementLimit, qrLogoutWriteBudgetDivisor, 0, func(retry *gorm.DB) error {
				if err := lockIntent(retry); err != nil {
					return err
				}
				if err := updateExistingInstance(scope(retry).Update("retry_at",
					gorm.Expr("statement_timestamp() + ? * interval '1 millisecond'", qrLogoutIntentRetryDelay.Milliseconds()))); err != nil {
					return err
				}
				var postponed instance_model.QRHistoryRevocation
				return scope(retry).Where("retry_at > statement_timestamp()").Select("instance_id").Take(&postponed).Error
			})
		}
		var intent struct {
			instance_model.QRHistoryRevocation `gorm:"embedded"`
			Retrying                           bool
		}
		err = scope(tx).Where("retry_at <= statement_timestamp()").
			Select(qrLogoutIntentColumns+`, (retry_at > created_at OR
				created_at <= statement_timestamp() - ? * interval '1 millisecond') AS retrying`, qrLogoutIntentRetryDelay.Milliseconds()).Take(&intent).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		processed = true
		var active instance_model.Instance
		err = qrRevokedAssignment(tx, intent.QRHistoryRevocation).Select("id", "connected").
			Clauses(clause.Locking{Strength: "UPDATE", Options: "NOWAIT"}).Take(&active).Error
		if qrLogoutIntentLockUnavailable(err) {
			return errQRLogoutIntentBusy
		}
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		hasAssignment := err == nil
		if hasAssignment && active.Connected {
			if !postponeOnFailure {
				return nil
			}
			return postpone()
		}
		statementLimit, deadlineDivisor, commitReserve := qrLogoutRelayStatementLimit, time.Duration(qrLogoutWriteBudgetDivisor), time.Duration(0)
		if intent.Retrying {
			// Age also allows a longer handoff when a prior backoff could not be saved.
			statementLimit, deadlineDivisor, commitReserve = qrLogoutRelayRetryStatementLimit, 1, time.Second
			if deadline, bounded := tx.Statement.Context.Deadline(); bounded {
				commitReserve = min(commitReserve, max(0, time.Until(deadline)/4))
			}
		}
		scheduleErr = withQRLogoutSavepoint(tx, statementLimit, deadlineDivisor, commitReserve, func(schedule *gorm.DB) error {
			if hasAssignment {
				removed, err := handoffQRLogoutIntent(schedule, intent.QRHistoryRevocation, lockIntent)
				if removed || err != nil {
					return err
				}
			}
			// Keep the revocation and delivery records after either outcome.
			if err := lockIntent(schedule); err != nil {
				return err
			}
			return updateExistingInstance(scope(schedule).Delete(&instance_model.QRHistoryRevocation{}))
		})
		if qrLogoutIntentLockUnavailable(scheduleErr) {
			return scheduleErr
		}
		if scheduleErr != nil && postponeOnFailure {
			return postpone()
		}
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return processed && err == nil, errors.Join(err, scheduleErr)
}

func handoffQRLogoutIntent(tx *gorm.DB, intent instance_model.QRHistoryRevocation, lockIntent func(*gorm.DB) error) (bool, error) {
	available, err := qrLogoutSchemaPresent(tx)
	if err != nil {
		return false, err
	}
	if !available {
		return false, ErrQRLogoutNotificationSchema
	}
	if err := lockLoggedQRHistoryRevocations(tx, qrHistoryRevocationsRelayLock); err != nil {
		return false, err
	}
	completed, err := lockQRLogoutNotificationProof(tx, intent, false)
	if err != nil || completed {
		return false, err
	}
	if err := lockIntent(tx); err != nil {
		return false, err
	}
	return true, transferQRLogoutIntent(tx, intent)
}

func transferQRLogoutIntent(tx *gorm.DB, intent instance_model.QRHistoryRevocation) error {
	// Share one statement deadline across scheduling and removing the intent.
	result := tx.Exec(`WITH scheduled AS (
		UPDATE qr_history_revocations
		SET on_connect = `+qrLogoutResolvedOnConnect+`,
			notification_confirmed_destinations = `+qrLogoutProgressWithoutMarker+`,
			notification_pending_at = NULL,
			notification_due_at = CASE WHEN isfinite(notification_due_at) THEN notification_due_at ELSE statement_timestamp() END
		WHERE (instance_id, auth_store_id, auth_generation, jid, credential_fingerprint, client_name) = (?, ?, ?, ?, ?, ?)
			AND notification_completed_at IS NULL
		RETURNING on_connect, notification_due_at
	) DELETE FROM qr_logout_intents
	WHERE (instance_id, auth_store_id, auth_generation, jid, credential_fingerprint, client_name) = (?, ?, ?, ?, ?, ?)
		AND EXISTS (SELECT FROM scheduled WHERE isfinite(notification_due_at) AND (NOT ? OR on_connect IS NOT NULL))`,
		qrLogoutIntentMetadataKey, intent.OnConnect, intent.OnConnect, qrLogoutIntentMetadataKey,
		intent.InstanceID, intent.AuthStoreID, intent.AuthGeneration, intent.JID, intent.CredentialFingerprint, intent.ClientName,
		intent.InstanceID, intent.AuthStoreID, intent.AuthGeneration, intent.JID, intent.CredentialFingerprint, intent.ClientName, intent.OnConnect != nil)
	return updateExistingInstance(result)
}
