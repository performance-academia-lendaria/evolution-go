package qrauth

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

const historyScopeSQL = "store_id = $1 AND generation = $2 AND instance_id = $3 AND jid = $4 AND credential_fingerprint = $5"
const historyJobSQL = historyScopeSQL + " AND message_id = $6"
const activeHistorySQL = " AND state <> 'complete'"

var ErrHistoryClaim = errors.New("QR history notification claim is no longer current")
var ErrHistoryConflict = errors.New("QR history notification differs from the accepted notification")

type HistoryQueue struct {
	devices    *DeviceStore
	instanceID uuid.UUID
	proof      PairingAttempt
}

type HistoryJob struct {
	MessageID             string
	Payload               []byte
	ConfirmedDestinations string
	Failures              int
	State                 string
	claimID               uuid.UUID
}

const HistoryPending = "pending"
const HistoryReady = "ready"
const HistoryReceiptPending = "receipt_pending"

func (s *DeviceStore) historyTableInCredentialSchema(ctx context.Context) (bool, error) {
	query := "SELECT EXISTS (SELECT 1 FROM main.sqlite_schema WHERE type = 'table' AND name = 'qr_auth_history_notifications')"
	if s.db.Dialect == dbutil.Postgres {
		query = `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class AS history
			JOIN pg_catalog.pg_class AS device ON history.relnamespace = device.relnamespace
			WHERE history.oid = pg_catalog.to_regclass('qr_auth_history_notifications')
			AND device.oid = pg_catalog.to_regclass('whatsmeow_device'))`
	}
	var exists bool
	err := s.db.QueryRow(ctx, query).Scan(&exists)
	return exists, err
}

const insertHistory = `INSERT INTO qr_auth_history_notifications
	(store_id, generation, instance_id, jid, credential_fingerprint, message_id, digest, payload, retry_at)`
const ignoreExistingHistory = ` ON CONFLICT (store_id, generation, instance_id, jid, credential_fingerprint, message_id) DO NOTHING`

func (s *DeviceStore) HistoryQueueReady(ctx context.Context) error {
	return s.retryAuthWrite(ctx, func() error {
		return s.doPairingTxn(ctx, func(tx context.Context) error {
			exists, err := s.historyTableInCredentialSchema(tx)
			if err != nil {
				return err
			}
			if !exists {
				return ErrPairingProof
			}
			rows, err := s.db.Query(tx, `SELECT store_id, generation, instance_id, jid, credential_fingerprint, message_id,
				digest, payload, state, retry_at, failures, confirmed_destinations, claim_id FROM qr_auth_history_notifications LIMIT 0`)
			if err != nil {
				return err
			}
			if err := rows.Close(); err != nil {
				return err
			}
			// Statements affecting zero rows verify write permissions and the
			// insert conflict target without retaining synthetic history.
			for _, statement := range []string{
				insertHistory + " SELECT NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL WHERE 1 = 0" + ignoreExistingHistory,
				"UPDATE qr_auth_history_notifications SET payload = NULL, state = 'complete', retry_at = 0, failures = 0, confirmed_destinations = '{}', claim_id = NULL WHERE 1 = 0",
				"DELETE FROM qr_auth_history_notifications WHERE 1 = 0",
			} {
				if _, err := s.db.Exec(tx, statement); err != nil {
					return err
				}
			}
			return s.checkHistoryRevocationOutbox(tx)
		})
	})
}

func (s *DeviceStore) HistoryQueue(instanceID uuid.UUID, proof PairingAttempt) *HistoryQueue {
	return &HistoryQueue{devices: s, instanceID: instanceID, proof: proof}
}

func (q *HistoryQueue) args(extra ...any) []any {
	return append([]any{q.proof.StoreID, q.proof.Generation, q.instanceID, q.proof.JID.String(), q.proof.Fingerprint}, extra...)
}

func (q *HistoryQueue) withStore(ctx context.Context, work func(context.Context) error) error {
	return q.withProofStore(ctx, func(tx context.Context) error {
		if q.devices.db.Dialect == dbutil.Postgres {
			exists, err := q.devices.historyTableInCredentialSchema(tx)
			if err != nil {
				return err
			}
			if !exists {
				return ErrPairingProof
			}
		}
		return work(tx)
	})
}

func (q *HistoryQueue) withProofStore(ctx context.Context, work func(context.Context) error) error {
	s := q.devices
	return s.doPairingTxn(ctx, func(tx context.Context) error {
		if s.db.Dialect == dbutil.Postgres {
			if err := s.lockPairingJID(tx, q.proof.JID); err != nil {
				return err
			}
		}
		if err := s.verifyIdentity(tx, q.proof.Identity); err != nil {
			return err
		}
		return work(tx)
	})
}

func (q *HistoryQueue) withCredential(ctx context.Context, work func(context.Context) error) error {
	return q.withStore(ctx, func(tx context.Context) error {
		if err := q.checkNotRevoked(tx, true); err != nil {
			return err
		}
		if _, err := q.devices.matchingDevice(tx, q.proof); err != nil {
			return err
		}
		return work(tx)
	})
}

// Enqueue only returns success after a commit or an exact durable duplicate.
func (q *HistoryQueue) Enqueue(ctx context.Context, messageID string, payload []byte) error {
	digest := sha256.Sum256(payload)
	return q.devices.retryAuthWrite(ctx, func() error {
		return q.enqueue(ctx, messageID, payload, digest)
	})
}

func (s *DeviceStore) retryAuthWrite(ctx context.Context, write func() error) error {
	return retryAuthContention(ctx, s.db.Dialect, write)
}

func retryAuthContention(ctx context.Context, dialect dbutil.Dialect, operation func() error) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := operation()
		if !isRetryableAuthContention(dialect, err) {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), err)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func (s *DeviceStore) isRetryableAuthWrite(err error) bool {
	return isRetryableAuthContention(s.db.Dialect, err)
}

func isRetryableAuthContention(dialect dbutil.Dialect, err error) bool {
	if dialect == dbutil.Postgres {
		// Both PostgreSQL drivers implement SQLState. A serialization
		// failure aborts the write before it can commit.
		var rejection interface{ SQLState() string }
		return errors.As(err, &rejection) && rejection.SQLState() == "40001"
	}
	var contention *sqlite.Error
	return errors.As(err, &contention) &&
		(contention.Code()&0xff == sqlite3.SQLITE_BUSY || contention.Code()&0xff == sqlite3.SQLITE_LOCKED)
}

func (q *HistoryQueue) enqueue(ctx context.Context, messageID string, payload []byte, digest [sha256.Size]byte) error {
	return q.withCredential(ctx, func(tx context.Context) error {
		db := q.devices.db
		_, err := db.Exec(tx, insertHistory+" VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)"+ignoreExistingHistory,
			q.args(messageID, digest[:], payload, time.Now().UnixMilli())...)
		if err != nil {
			return err
		}
		var stored []byte
		if err := db.QueryRow(tx, `SELECT digest FROM qr_auth_history_notifications WHERE `+historyJobSQL, q.args(messageID)...).Scan(&stored); err != nil {
			return err
		}
		if !bytes.Equal(stored, digest[:]) {
			return ErrHistoryConflict
		}
		return nil
	})
}

// Claim releases the database transaction before any media or publisher I/O.
// The stored retry time also acts as the claim deadline after process death.
func (q *HistoryQueue) Claim(ctx context.Context, now time.Time, lease time.Duration) (*HistoryJob, time.Time, error) {
	return q.claim(ctx, now, lease, "", true)
}

func (q *HistoryQueue) ClaimTransport(ctx context.Context, now time.Time, lease time.Duration) (*HistoryJob, time.Time, error) {
	return q.claim(ctx, now, lease, " AND state IN ('pending', 'receipt_pending')", true)
}

func (q *HistoryQueue) ClaimReady(ctx context.Context, now time.Time, lease time.Duration, loadPayload bool) (*HistoryJob, time.Time, error) {
	return q.claim(ctx, now, lease, " AND state = 'ready'", loadPayload)
}

// ReadyAt reads metadata only. The publisher waits for capacity before it
// claims the job and loads the cached history chunk.
func (q *HistoryQueue) ReadyAt(ctx context.Context) (time.Time, error) {
	var retryAt sql.NullInt64
	err := q.devices.retryAuthWrite(ctx, func() error {
		retryAt = sql.NullInt64{}
		return q.withCredential(ctx, func(tx context.Context) error {
			return q.devices.db.QueryRow(tx, "SELECT MIN(retry_at) FROM qr_auth_history_notifications WHERE "+
				historyScopeSQL+activeHistorySQL+" AND state = 'ready'", q.args()...).Scan(&retryAt)
		})
	})
	if err != nil || !retryAt.Valid {
		return time.Time{}, err
	}
	return time.UnixMilli(retryAt.Int64), nil
}

func (q *HistoryQueue) claim(ctx context.Context, now time.Time, lease time.Duration, filter string, loadPayload bool) (job *HistoryJob, due time.Time, err error) {
	payloadColumn := "payload"
	if !loadPayload {
		payloadColumn = "NULL"
	}
	err = q.devices.retryAuthWrite(ctx, func() error {
		job, due = nil, time.Time{}
		return q.withCredential(ctx, func(tx context.Context) error {
			db := q.devices.db
			var deadline int64
			item := HistoryJob{}
			err := db.QueryRow(tx, `SELECT message_id, retry_at FROM qr_auth_history_notifications WHERE `+
				historyScopeSQL+activeHistorySQL+filter+` ORDER BY retry_at, message_id LIMIT 1`, q.args()...).Scan(&item.MessageID, &deadline)
			if errors.Is(err, sql.ErrNoRows) {
				return nil
			}
			if err != nil {
				return err
			}
			if deadline > now.UnixMilli() {
				due = time.UnixMilli(deadline)
				return nil
			}
			item.claimID = uuid.New()
			err = db.QueryRow(tx, `UPDATE qr_auth_history_notifications SET claim_id = $7, retry_at = $8 WHERE `+
				historyJobSQL+activeHistorySQL+filter+` AND retry_at <= $9 RETURNING `+payloadColumn+`, failures, state, confirmed_destinations`,
				q.args(item.MessageID, item.claimID, now.Add(lease).UnixMilli(), now.UnixMilli())...).
				Scan(&item.Payload, &item.Failures, &item.State, &item.ConfirmedDestinations)
			if err == nil {
				job = &item
			}
			return err
		})
	})
	if err != nil {
		return nil, time.Time{}, err
	}
	return job, due, nil
}

func (q *HistoryQueue) SaveDownloaded(ctx context.Context, job *HistoryJob, payload []byte) error {
	return q.updateClaim(ctx, job, "state = 'ready', payload = $9, failures = 0, claim_id = NULL, retry_at = $10",
		" AND state = 'pending'", payload, time.Now().UnixMilli())
}

func (q *HistoryQueue) SaveDeliveryProgress(ctx context.Context, job *HistoryJob, confirmations string) error {
	return q.updateClaim(ctx, job, "confirmed_destinations = $9", " AND state = 'ready'", confirmations)
}

func (q *HistoryQueue) Accepted(ctx context.Context, job *HistoryJob) error {
	return q.updateClaim(ctx, job, "state = 'receipt_pending', payload = NULL, confirmed_destinations = '{}', failures = 0, claim_id = NULL, retry_at = $9",
		" AND state = 'ready'", time.Now().UnixMilli())
}

// DeleteDevice checks the exact SDK credential and requires no access to history.
func (s *DeviceStore) DeleteDevice(ctx context.Context, device *store.Device) error {
	return s.deleteDevice(ctx, device, false)
}

// DeleteDeviceWithHistory erases history together with the exact SDK credential.
func (s *DeviceStore) DeleteDeviceWithHistory(ctx context.Context, device *store.Device) error {
	return s.deleteDevice(ctx, device, true)
}

func (s *DeviceStore) deleteDevice(ctx context.Context, device *store.Device, withHistory bool) error {
	jid, fingerprint := device.GetJID(), Fingerprint(device)
	if jid.IsEmpty() || fingerprint == "" || device.NoiseKey.Priv == nil {
		return ErrPairingProof
	}
	if _, bounded := ctx.Deadline(); !bounded {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
	}
	// The legacy delete is a single atomic statement. A socket shutdown
	// after its successful execution cannot roll back an open transaction.
	if !withHistory {
		return s.retryAuthWrite(ctx, func() error { return s.deleteExactCredential(ctx, jid, device.NoiseKey.Priv) })
	}
	return s.retryAuthWrite(ctx, func() error {
		return s.doPairingTxn(ctx, func(tx context.Context) error {
			if s.db.Dialect == dbutil.Postgres {
				if err := s.lockPairingJID(tx, jid); err != nil {
					return err
				}
			}
			if err := s.deleteExactCredential(tx, jid, device.NoiseKey.Priv); err != nil {
				return err
			}
			exists, err := s.historyTableInCredentialSchema(tx)
			if err != nil || !exists {
				return err
			}
			_, err = s.db.Exec(tx, `DELETE FROM qr_auth_history_notifications WHERE jid = $1 AND credential_fingerprint = $2`,
				jid.String(), fingerprint)
			return err
		})
	})
}

func (s *DeviceStore) deleteExactCredential(ctx context.Context, jid types.JID, noiseKey *[32]byte) error {
	// The pinned SDK stores the Noise private key in noise_key. Match it
	// in the statement so a reused JID cannot erase another device.
	result, err := s.db.Exec(ctx, `DELETE FROM whatsmeow_device WHERE jid = $1 AND noise_key = $2`, jid.String(), noiseKey[:])
	if err != nil {
		return err
	}
	deleted, err := result.RowsAffected()
	if err != nil || deleted != 0 {
		return err
	}
	var exists bool
	err = s.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM whatsmeow_device WHERE jid = $1)`, jid.String()).Scan(&exists)
	if err == nil && exists {
		return ErrPairingProof
	}
	return err
}

// PurgeRevoked removes only the history belonging to this authorized proof.
func (q *HistoryQueue) PurgeRevoked(ctx context.Context) error {
	return q.devices.retryAuthWrite(ctx, func() error {
		return q.withStore(ctx, q.purgeHistory)
	})
}

// CleanupRevoked erases the exact revoked credential and its queued history.
func (q *HistoryQueue) CleanupRevoked(ctx context.Context) error {
	return q.devices.retryAuthWrite(ctx, func() error {
		return q.withStore(ctx, func(tx context.Context) error {
			device, err := q.devices.GetDevice(tx, q.proof.JID)
			if err != nil {
				return err
			}
			if device != nil && Fingerprint(device) == q.proof.Fingerprint {
				if device.NoiseKey == nil || device.NoiseKey.Priv == nil {
					return ErrPairingProof
				}
				if err := q.devices.deleteExactCredential(tx, q.proof.JID, device.NoiseKey.Priv); err != nil {
					return err
				}
			}
			return q.purgeHistory(tx)
		})
	})
}

func (q *HistoryQueue) purgeHistory(ctx context.Context) error {
	table := "qr_auth_history_notifications"
	if q.devices.db.Dialect == dbutil.SQLite {
		table = "main." + table
	}
	_, err := q.devices.db.Exec(ctx, "DELETE FROM "+table+" WHERE "+historyScopeSQL, q.args()...)
	return err
}

func (q *HistoryQueue) Complete(ctx context.Context, job *HistoryJob) error {
	return q.updateClaim(ctx, job, "state = 'complete', claim_id = NULL", " AND state = 'receipt_pending'")
}

func (q *HistoryQueue) CheckClaim(ctx context.Context, job *HistoryJob) error {
	return q.withCredential(ctx, func(tx context.Context) error {
		return q.checkClaim(tx, job)
	})
}

func (q *HistoryQueue) checkClaim(ctx context.Context, job *HistoryJob) error {
	var valid bool
	err := q.devices.db.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM qr_auth_history_notifications WHERE "+
		historyJobSQL+" AND claim_id = $7 AND retry_at > $8)", q.args(job.MessageID, job.claimID, time.Now().UnixMilli())...).Scan(&valid)
	if err == nil && !valid {
		return ErrHistoryClaim
	}
	return err
}

func (q *HistoryQueue) Retry(ctx context.Context, job *HistoryJob, at time.Time) error {
	return q.updateClaim(ctx, job, "retry_at = $9, failures = CASE WHEN failures < 16 THEN failures + 1 ELSE failures END, claim_id = NULL", "", at.UnixMilli())
}

func (q *HistoryQueue) updateClaim(ctx context.Context, job *HistoryJob, updates, extraWhere string, extra ...any) error {
	return q.devices.retryAuthWrite(ctx, func() error {
		args := q.args(job.MessageID, job.claimID, time.Now().UnixMilli())
		args = append(args, extra...)
		return q.withCredential(ctx, func(tx context.Context) error {
			result, err := q.devices.db.Exec(tx, "UPDATE qr_auth_history_notifications SET "+updates+" WHERE "+
				historyJobSQL+" AND claim_id = $7 AND retry_at > $8"+extraWhere, args...)
			if err != nil {
				return err
			}
			count, err := result.RowsAffected()
			if err == nil && count != 1 {
				return ErrHistoryClaim
			}
			return err
		})
	})
}
