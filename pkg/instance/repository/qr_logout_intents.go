package instance_repository

import (
	"context"
	"database/sql"
	"errors"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
)

var ErrQRLogoutIntentSchema = errors.New("QR logout intent store is unavailable")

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
	assignment := qrRevokedAssignment(tx.Session(&gorm.Session{NewDB: true}), proof).
		Select("1").Where("connected = false")
	return tx.Exec(`INSERT INTO qr_logout_intents (`+qrLogoutIntentColumns+`)
		SELECT ?, ?, ?, ?, ?, ?, ? WHERE EXISTS (?)
		ON CONFLICT (instance_id, auth_store_id, auth_generation, jid, credential_fingerprint)
		DO UPDATE SET on_connect = excluded.on_connect
		WHERE qr_logout_intents.client_name = excluded.client_name AND qr_logout_intents.on_connect IS NULL
			AND excluded.on_connect IS NOT NULL`,
		proof.InstanceID, proof.AuthStoreID, proof.AuthGeneration, proof.JID, proof.CredentialFingerprint,
		proof.ClientName, proof.OnConnect, assignment).Error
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
	var candidate instance_model.QRHistoryRevocation
	err = db.Table(qrLogoutIntentTableName).Select(qrLogoutIntentColumns).
		Where("client_name = ? AND retry_at <= statement_timestamp()", owner).
		Order("retry_at, instance_id").Take(&candidate).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	var processed bool
	var scheduleErr error
	err = i.withQRInstance(ctx, candidate.InstanceID.String(), func(tx *gorm.DB) error {
		// Keep the same lock order as the writer. The first scan is only
		// advisory. Another relay may already have handed off its candidate.
		scope := func(db *gorm.DB) *gorm.DB {
			return qrHistoryScope(db.Table(qrLogoutIntentTableName), &candidate).
				Where("client_name = ?", owner)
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
			Clauses(clause.Locking{Strength: "UPDATE"}).Take(&active).Error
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
			return scope(schedule).Delete(&instance_model.QRHistoryRevocation{}).Error
		})
		if scheduleErr != nil {
			return postpone()
		}
		return nil
	})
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
