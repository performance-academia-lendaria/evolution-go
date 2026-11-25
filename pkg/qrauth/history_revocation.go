package qrauth

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow/types"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

var ErrHistoryRevoked = errors.New("QR history credential was revoked in the device store")

type HistoryRevocation struct {
	InstanceID uuid.UUID
	Proof      PairingAttempt
	OnConnect  *bool
	claimID    uuid.UUID
}

const authRevocationTable = "qr_auth_history_revocation_outbox"
const authRevocationKey = "store_id, generation, instance_id, jid, credential_fingerprint"
const authRevocationOnConnectConflict = "DO UPDATE SET on_connect = excluded.on_connect WHERE " +
	authRevocationTable + ".on_connect IS NULL AND excluded.on_connect IS NOT NULL"

func (s *DeviceStore) historyRevocationTable() string {
	if s.db.Dialect == dbutil.SQLite {
		return "main." + authRevocationTable
	}
	return authRevocationTable
}

func (s *DeviceStore) historyRevocationTablePresent(ctx context.Context) (bool, error) {
	if s.db.Dialect == dbutil.SQLite {
		var present bool
		err := s.db.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM main.sqlite_schema WHERE type = 'table' AND name = '"+authRevocationTable+"')").Scan(&present)
		return present, err
	}
	var present, colocated bool
	err := s.db.QueryRow(ctx, `SELECT outbox.oid IS NOT NULL,
		COALESCE(outbox.relnamespace = device.relnamespace AND outbox.relkind = 'r', false)
		FROM (SELECT pg_catalog.to_regclass('qr_auth_history_revocation_outbox') AS relation) AS selected
		LEFT JOIN pg_catalog.pg_class AS outbox ON outbox.oid = selected.relation
		LEFT JOIN pg_catalog.pg_class AS device ON device.oid = pg_catalog.to_regclass('whatsmeow_device')`).Scan(&present, &colocated)
	if err == nil && present && !colocated {
		return false, ErrPairingProof
	}
	return present, err
}

func (s *DeviceStore) authLogoutStatePresent(ctx context.Context) (bool, error) {
	query := `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute
		WHERE attrelid = pg_catalog.to_regclass('qr_auth_history_revocation_outbox')
		AND attname = 'on_connect' AND attnum > 0 AND NOT attisdropped AND NOT attnotnull
		AND atttypid = 'pg_catalog.bool'::pg_catalog.regtype)`
	if s.db.Dialect == dbutil.SQLite {
		query = `SELECT EXISTS (SELECT 1 FROM pragma_table_info('qr_auth_history_revocation_outbox', 'main')
			WHERE name = 'on_connect' AND upper(type) = 'INTEGER' AND "notnull" = 0)`
	}
	var present bool
	err := s.db.QueryRow(ctx, query).Scan(&present)
	return present, err
}

func (s *DeviceStore) checkHistoryRevocationOutbox(ctx context.Context) error {
	present, err := s.historyRevocationTablePresent(ctx)
	if err != nil {
		return err
	}
	if !present {
		return ErrPairingProof
	}
	available, err := s.authLogoutStatePresent(ctx)
	if err != nil {
		return err
	}
	if !available {
		return ErrPairingProof
	}
	table := s.historyRevocationTable()
	rows, err := s.db.Query(ctx, "SELECT "+authRevocationKey+", client_name, confirmed_at, retry_at, claim_id, reconciled_at, on_connect FROM "+table+" LIMIT 0")
	if err != nil {
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	for _, query := range []string{
		"INSERT INTO " + table + " (" + authRevocationKey + ", client_name, confirmed_at, retry_at, on_connect, reconciled_at)" +
			" SELECT NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL WHERE 1 = 0 ON CONFLICT (" + authRevocationKey + ") " + authRevocationOnConnectConflict,
		"UPDATE " + table + " SET reconciled_at = NULL, retry_at = 0, claim_id = NULL WHERE 1 = 0",
	} {
		if _, err := s.db.Exec(ctx, query); err != nil {
			return err
		}
	}
	return nil
}

func (q *HistoryQueue) checkNotRevoked(ctx context.Context, required bool) error {
	present, err := q.devices.historyRevocationTablePresent(ctx)
	if err != nil {
		return err
	}
	if !present {
		if required {
			return ErrPairingProof
		}
		return nil
	}
	var revoked bool
	err = q.devices.db.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM "+q.devices.historyRevocationTable()+" WHERE "+historyScopeSQL+")", q.args()...).Scan(&revoked)
	if err == nil && revoked {
		return ErrHistoryRevoked
	}
	return err
}

// RecordRevocation persists the fence independently of cleanup. A failed
// purge must not undo the proof needed to retry it after a restart.
func (q *HistoryQueue) RecordRevocation(ctx context.Context, owner string, onConnect *bool) (bool, error) {
	return q.recordRevocation(ctx, owner, onConnect, false)
}

// RecordHandledRevocation retains the proof when the legacy socket has
// already purged its history and started the logout notice.
func (q *HistoryQueue) RecordHandledRevocation(ctx context.Context, owner string, onConnect *bool) error {
	_, err := q.recordRevocation(ctx, owner, onConnect, true)
	return err
}

func (q *HistoryQueue) recordRevocation(ctx context.Context, owner string, onConnect *bool, handled bool) (bool, error) {
	now := time.Now()
	var metadataSaved bool
	err := q.devices.retryAuthWrite(ctx, func() error {
		return q.withHistoryDeliveryLock(ctx, func(fence context.Context) error {
			s := q.devices
			if s.db.Dialect == dbutil.Postgres {
				if _, err := s.db.Exec(fence, "SAVEPOINT qr_revocation_metadata"); err != nil {
					return err
				}
			}
			withMetadata, err := q.writeRevocation(fence, owner, onConnect, now, handled, true)
			metadataSaved = withMetadata && err == nil
			if err == nil || !withMetadata || q.devices.isRetryableAuthWrite(err) || fence.Err() != nil {
				return err
			}
			// Keep the credential fence durable even when the extra
			// notification fields were rejected. In PostgreSQL the lock
			// owns the transaction. SQLite keeps its file lock across writes.
			if s.db.Dialect == dbutil.Postgres {
				if _, undoErr := s.db.Exec(fence, "ROLLBACK TO SAVEPOINT qr_revocation_metadata"); undoErr != nil {
					return errors.Join(err, undoErr)
				}
			}
			_, proofErr := q.writeRevocation(fence, owner, onConnect, now, handled, false)
			if proofErr != nil {
				return errors.Join(err, proofErr)
			}
			return nil
		})
	})
	return err == nil && metadataSaved, err
}

func (q *HistoryQueue) writeRevocation(ctx context.Context, owner string, onConnect *bool, now time.Time, handled, tryMetadata bool) (bool, error) {
	var withMetadata bool
	err := q.withProofStore(ctx, func(tx context.Context) error {
		s := q.devices
		present, err := s.historyRevocationTablePresent(tx)
		if err != nil {
			return err
		}
		if !present {
			return ErrPairingProof
		}
		if tryMetadata {
			withMetadata, err = s.authLogoutStatePresent(tx)
			if err != nil {
				return err
			}
		}
		table := s.historyRevocationTable()
		columns := authRevocationKey + ", client_name, confirmed_at, retry_at"
		values := "$1, $2, $3, $4, $5, $6, $7, $8"
		args := q.args(owner, now.UnixMilli(), now.UnixMilli())
		conflict := "DO NOTHING"
		if withMetadata {
			columns += ", on_connect"
			values += ", $9"
			args = append(args, onConnect)
			conflict = authRevocationOnConnectConflict
		}
		if handled {
			columns += ", reconciled_at"
			values += ", $7"
			conflict = "DO NOTHING"
		}
		_, err = s.db.Exec(tx, "INSERT INTO "+table+" ("+columns+") VALUES ("+values+") ON CONFLICT ("+authRevocationKey+") "+conflict, args...)
		return err
	})
	return withMetadata, err
}

func (s *DeviceStore) ClaimHistoryRevocation(ctx context.Context, owner string, lease time.Duration) (job *HistoryRevocation, err error) {
	now := time.Now()
	table := s.historyRevocationTable()
	lock := ""
	if s.db.Dialect == dbutil.Postgres {
		lock = " FOR UPDATE SKIP LOCKED"
	}
	err = s.retryAuthWrite(ctx, func() error {
		job = nil
		return s.doPairingTxn(ctx, func(tx context.Context) error {
			present, err := s.historyRevocationTablePresent(tx)
			if err != nil || !present {
				return err
			}
			identity, err := s.identity(tx, true)
			if errors.Is(err, ErrPairingProof) {
				return nil
			}
			if err != nil {
				return err
			}
			claimID := uuid.New()
			var instanceID uuid.UUID
			var jid, fingerprint string
			var onConnect *bool
			source := "NULL"
			available, err := s.authLogoutStatePresent(tx)
			if err != nil {
				return err
			}
			if available {
				source = "on_connect"
			}
			err = s.db.QueryRow(tx, "UPDATE "+table+` SET claim_id = $5, retry_at = $6
				WHERE (`+authRevocationKey+`) = (SELECT `+authRevocationKey+` FROM `+table+`
					WHERE client_name = $1 AND store_id = $2 AND generation = $3 AND reconciled_at IS NULL AND retry_at <= $4
					ORDER BY retry_at, instance_id LIMIT 1`+lock+`)
					AND client_name = $1 AND reconciled_at IS NULL AND retry_at <= $4
				RETURNING instance_id, jid, credential_fingerprint, `+source,
				owner, identity.StoreID, identity.Generation, now.UnixMilli(), claimID, now.Add(lease).UnixMilli()).
				Scan(&instanceID, &jid, &fingerprint, &onConnect)
			if errors.Is(err, sql.ErrNoRows) {
				return nil
			}
			if err != nil {
				return err
			}
			companion, err := types.ParseJID(jid)
			if err != nil {
				return err
			}
			job = &HistoryRevocation{InstanceID: instanceID, Proof: PairingAttempt{
				Identity: identity, JID: companion, Fingerprint: fingerprint,
			}, OnConnect: onConnect, claimID: claimID}
			return nil
		})
	})
	if err != nil {
		// An unopened store has no outbox to poll. The worker must not create
		// a device store on a host that has never paired a device.
		var unavailable *sqlite.Error
		if s.db.Dialect == dbutil.SQLite && errors.As(err, &unavailable) && unavailable.Code() == sqlite3.SQLITE_CANTOPEN {
			return nil, nil
		}
		return nil, err
	}
	return job, nil
}

func (s *DeviceStore) CompleteHistoryRevocation(ctx context.Context, job *HistoryRevocation) error {
	queue := s.HistoryQueue(job.InstanceID, job.Proof)
	return s.retryAuthWrite(ctx, func() error {
		return queue.withProofStore(ctx, func(tx context.Context) error {
			present, err := s.historyRevocationTablePresent(tx)
			if err != nil {
				return err
			}
			if !present {
				return ErrPairingProof
			}
			result, err := s.db.Exec(tx, "UPDATE "+s.historyRevocationTable()+
				" SET reconciled_at = $7, claim_id = NULL WHERE "+historyScopeSQL+" AND claim_id = $6 AND reconciled_at IS NULL",
				queue.args(job.claimID, time.Now().UnixMilli())...)
			if err != nil {
				return err
			}
			rows, err := result.RowsAffected()
			if err == nil && rows != 1 {
				return ErrHistoryClaim
			}
			return err
		})
	})
}
