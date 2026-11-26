package instance_repository

import (
	"context"
	"database/sql"
	"errors"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/google/uuid"
)

var ErrQRLogoutIntentSchema = errors.New("QR logout intent store is unavailable")
var errQRLogoutIntentBusy = errors.New("QR logout intent is locked")

const qrLogoutIntentTableName = "qr_logout_intents"
const qrLogoutIntentColumns = "instance_id, auth_store_id, auth_generation, jid, credential_fingerprint, client_name, on_connect"

func qrLogoutIntentTable(db *gorm.DB) (bool, error) {
	var present bool
	err := db.Raw(`SELECT EXISTS (
		SELECT 1 FROM pg_catalog.pg_class AS intent
		JOIN pg_catalog.pg_class AS revocation ON revocation.relnamespace = intent.relnamespace
		WHERE intent.oid = pg_catalog.to_regclass('qr_logout_intents') AND intent.relkind = 'r'
		AND revocation.oid = pg_catalog.to_regclass('qr_history_revocations'))`).Scan(&present).Error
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
			AND (SELECT count(*) FROM pg_catalog.pg_attribute AS key_column
				WHERE key_column.attrelid = key.indrelid AND key_column.attnum = ANY(key.indkey)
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

func recordQRLogoutIntent(tx *gorm.DB, proof instance_model.QRHistoryRevocation) error {
	available, err := qrLogoutIntentTable(tx)
	if err != nil {
		return err
	}
	if !available {
		return ErrQRLogoutIntentSchema
	}
	assignment := func() *gorm.DB {
		return qrRevokedAssignment(tx.Session(&gorm.Session{NewDB: true}), proof).Select("1")
	}
	if err := tx.Exec(`INSERT INTO qr_logout_intents (`+qrLogoutIntentColumns+`)
		SELECT ?, ?, ?, ?, ?, ?, ? WHERE EXISTS (?)
		ON CONFLICT (instance_id, auth_store_id, auth_generation, jid, credential_fingerprint)
		DO UPDATE SET on_connect = excluded.on_connect
		WHERE qr_logout_intents.client_name = excluded.client_name AND qr_logout_intents.on_connect IS NULL
			AND excluded.on_connect IS NOT NULL`,
		proof.InstanceID, proof.AuthStoreID, proof.AuthGeneration, proof.JID, proof.CredentialFingerprint,
		proof.ClientName, proof.OnConnect, assignment().Where("connected = false")).Error; err != nil {
		return err
	}
	saved := qrHistoryScope(tx.Table(qrLogoutIntentTableName), &proof).
		Select("1").Where("client_name = ?", proof.ClientName)
	if proof.OnConnect != nil {
		saved = saved.Where("on_connect IS NOT NULL")
	}
	var durable bool
	err = tx.Raw("SELECT NOT EXISTS (?) OR EXISTS (?)", assignment(), saved).Scan(&durable).Error
	if err == nil && !durable {
		return errors.New("QR logout intent was not persisted")
	}
	return err
}

func restoreQRLogoutIntentMetadata(tx *gorm.DB, proof *instance_model.QRHistoryRevocation) error {
	if proof.OnConnect != nil {
		return nil
	}
	available, err := qrLogoutIntentTable(tx)
	if err != nil || !available {
		return err
	}
	err = qrHistoryScope(tx.Table(qrLogoutIntentTableName), proof).
		Where("client_name = ? AND on_connect IS NOT NULL", proof.ClientName).
		Select("on_connect").Row().Scan(&proof.OnConnect)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	return err
}

func (i *instanceRepository) PromoteQRLogoutIntent(ctx context.Context, owner string) (bool, error) {
	db := i.db.Session(&gorm.Session{Logger: qrDBLogger}).WithContext(ctx)
	available, err := qrLogoutIntentTable(db)
	if err != nil || !available {
		return false, err
	}
	var skipped []uuid.UUID
	for {
		query := db.Table(qrLogoutIntentTableName).Select(qrLogoutIntentColumns).
			Where("client_name = ? AND retry_at <= statement_timestamp()", owner)
		if len(skipped) != 0 {
			query = query.Where("instance_id NOT IN ?", skipped)
		}
		var candidate instance_model.QRHistoryRevocation
		err := query.Order("retry_at, instance_id").Take(&candidate).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		processed, err := tryPromoteQRLogoutIntent(db, candidate)
		if !qrLogoutIntentLockUnavailable(err) && (processed || err != nil) {
			return processed, err
		}
		skipped = append(skipped, candidate.InstanceID)
	}
}

func qrLogoutIntentLockUnavailable(err error) bool {
	var pgError interface{ SQLState() string }
	return errors.Is(err, errQRLogoutIntentBusy) || (errors.As(err, &pgError) && pgError.SQLState() == "55P03")
}

func tryPromoteQRLogoutIntent(db *gorm.DB, candidate instance_model.QRHistoryRevocation) (bool, error) {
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
		scope := func(db *gorm.DB) *gorm.DB {
			return qrHistoryScope(db.Table(qrLogoutIntentTableName), &candidate).
				Where("client_name = ?", candidate.ClientName)
		}
		postpone := func() error {
			return scope(tx).Update("retry_at", gorm.Expr("statement_timestamp() + interval '5 seconds'")).Error
		}
		var intent instance_model.QRHistoryRevocation
		err := scope(tx).Where("retry_at <= statement_timestamp()").
			Select(qrLogoutIntentColumns).Take(&intent).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		processed = true
		var active instance_model.Instance
		err = qrRevokedAssignment(tx, intent).Select("id", "connected").
			Clauses(clause.Locking{Strength: "UPDATE", Options: "NOWAIT"}).Take(&active).Error
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		hasAssignment := err == nil
		if hasAssignment && active.Connected {
			return postpone()
		}
		scheduleErr = tx.Transaction(func(schedule *gorm.DB) error {
			if hasAssignment {
				if err := handoffQRLogoutIntent(schedule, intent); err != nil {
					return err
				}
			}
			// Keep the revocation and delivery records after either outcome.
			if err := scope(schedule).Select("instance_id").
				Clauses(clause.Locking{Strength: "UPDATE", Options: "NOWAIT"}).Take(&intent).Error; err != nil {
				return err
			}
			return scope(schedule).Delete(&instance_model.QRHistoryRevocation{}).Error
		})
		if qrLogoutIntentLockUnavailable(scheduleErr) {
			return scheduleErr
		}
		if scheduleErr != nil {
			return postpone()
		}
		return nil
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	return processed && err == nil, errors.Join(err, scheduleErr)
}

func handoffQRLogoutIntent(tx *gorm.DB, intent instance_model.QRHistoryRevocation) error {
	available, err := qrLogoutSchemaPresent(tx)
	if err != nil {
		return err
	}
	if !available {
		return ErrQRLogoutNotificationSchema
	}
	var proof instance_model.QRHistoryRevocation
	if err := qrHistoryScope(tx.Model(&instance_model.QRHistoryRevocation{}), &intent).
		Where("client_name = ?", intent.ClientName).Select("instance_id").
		Clauses(clause.Locking{Strength: "UPDATE", Options: "NOWAIT"}).Take(&proof).Error; err != nil {
		return err
	}
	if err := scheduleQRLogoutNotification(tx, intent); err != nil {
		return err
	}
	var accepted int64
	err = qrHistoryScope(tx.Model(&instance_model.QRHistoryRevocation{}), &intent).
		Where("client_name = ? AND (notification_due_at IS NOT NULL OR notification_completed_at IS NOT NULL)", intent.ClientName).
		Count(&accepted).Error
	if err == nil && accepted != 1 {
		return errors.New("QR logout intent was not handed off")
	}
	return err
}
