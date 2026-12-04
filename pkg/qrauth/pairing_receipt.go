package qrauth

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

var (
	ErrPairingProof           = errors.New("QR pairing credential proof unavailable")
	ErrPairingRolledBack      = errors.New("QR pairing write ended before commit")
	ErrPairingAbandoned       = errors.New("QR pairing attempt was abandoned")
	ErrPairingCommitUncertain = errors.New("QR pairing credential commit outcome is unknown")
)

type Identity struct {
	StoreID    uuid.UUID
	Generation uuid.UUID
}

type PairingAttempt struct {
	ID uuid.UUID
	Identity
	JID         types.JID
	Fingerprint string
}

func Fingerprint(device *store.Device) string {
	if device == nil || device.NoiseKey == nil || device.NoiseKey.Pub == nil {
		return ""
	}
	hash := sha256.Sum256(device.NoiseKey.Pub[:])
	return hex.EncodeToString(hash[:])
}

func (s *DeviceStore) Identity(ctx context.Context) (Identity, error) {
	var identity Identity
	err := s.doPairingTxn(ctx, func(txCtx context.Context) error {
		var err error
		identity, err = s.identity(txCtx, false)
		if err == nil {
			_, deviceErr := s.GetDevice(txCtx, types.EmptyJID)
			if deviceErr != nil {
				return errors.Join(ErrPairingProof, deviceErr)
			}
		}
		return err
	})
	return identity, err
}

// PrepareLegacyPairingIdentity initializes an empty, migrated auth store.
// An identity already present is retained, without enrolling it for history delivery.
func (s *DeviceStore) PrepareLegacyPairingIdentity(ctx context.Context) (Identity, error) {
	if s.db.Dialect == dbutil.Postgres {
		var allowed bool
		err := s.db.QueryRow(ctx, `SELECT COALESCE(
			pg_catalog.has_column_privilege(pg_catalog.to_regclass('qr_auth_pairing_attempts'), 'status', 'UPDATE') AND
			(SELECT bool_and(pg_catalog.has_column_privilege(pg_catalog.to_regclass('qr_auth_pairing_attempts'), name, 'INSERT'))
			 FROM unnest(ARRAY['attempt_id','generation','jid','credential_fingerprint','status']) AS cols(name)), false)`).Scan(&allowed)
		if err != nil {
			return Identity{}, err
		}
		if !allowed {
			return Identity{}, ErrPairingProof
		}
	}
	identity, err := s.Identity(ctx)
	if !errors.Is(err, ErrPairingProof) {
		return identity, err
	}
	if err := s.CheckPairingReceiptSchema(ctx); err != nil {
		return Identity{}, err
	}
	if err := s.retryAuthWrite(ctx, func() error {
		_, err := s.db.Exec(ctx, `INSERT INTO qr_auth_store_identity (singleton, store_id, generation)
			VALUES (1, $1, $2) ON CONFLICT (singleton) DO NOTHING`, uuid.New(), uuid.New())
		return err
	}); err != nil {
		return Identity{}, err
	}
	return s.Identity(ctx)
}

// UnlinkStoreIdentity scopes confirmation across hosts sharing a verified
// PostgreSQL store. An older store can still use host-local receipts.
func (s *DeviceStore) UnlinkStoreIdentity(ctx context.Context) (string, error) {
	if s.db.Dialect != dbutil.Postgres {
		return "", nil
	}
	var available bool
	err := s.db.QueryRow(ctx, "SELECT to_regclass('qr_auth_store_identity') IS NOT NULL").Scan(&available)
	if err != nil || !available {
		return "", err
	}
	identity, err := s.Identity(ctx)
	if errors.Is(err, ErrPairingProof) {
		var empty bool
		// Offline migration installs the identity table before a receipt
		// host registers it. Only a valid, genuinely empty table can fall
		// back to host-local cleanup.
		checkErr := s.db.QueryRow(ctx, "SELECT NOT EXISTS (SELECT singleton, store_id, generation FROM qr_auth_store_identity) AND "+
			s.pairingReceiptSchemaPredicate()).Scan(&empty)
		if checkErr != nil {
			return "", checkErr
		}
		if empty {
			return "", nil
		}
	}
	if err != nil {
		return "", err
	}
	return identity.StoreID.String() + ":" + identity.Generation.String(), nil
}

func (s *DeviceStore) CheckPairingReceiptSchema(ctx context.Context) error {
	var available bool
	if err := s.db.QueryRow(ctx, "SELECT "+s.pairingReceiptSchemaPredicate()).Scan(&available); err != nil {
		return err
	}
	if !available {
		return ErrPairingProof
	}
	query := "SELECT singleton, store_id, generation FROM qr_auth_store_identity LIMIT 0"
	if s.db.Dialect == dbutil.Postgres {
		query += " FOR SHARE"
	}
	for _, probe := range []string{
		query,
		"SELECT attempt_id, generation, jid, credential_fingerprint, status FROM qr_auth_pairing_attempts LIMIT 0",
	} {
		rows, err := s.db.Query(ctx, probe)
		if err != nil {
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
	}
	_, err := s.db.Exec(ctx, "UPDATE qr_auth_pairing_attempts SET status = 'abandoned' WHERE 1 = 0")
	return err
}

// CutoverIdentity checks the saved identity and SDK tables used by an
// existing device. The SDK still owns updates to its schema at startup.
func (s *DeviceStore) CutoverIdentity(ctx context.Context) (Identity, error) {
	identity, err := s.identity(ctx, false)
	if err != nil {
		return Identity{}, err
	}
	for _, query := range []string{
		"SELECT jid FROM whatsmeow_device LIMIT 0",
		"SELECT our_jid, their_id, identity FROM whatsmeow_identity_keys LIMIT 0",
	} {
		rows, err := s.db.Query(ctx, query)
		if err != nil {
			return Identity{}, err
		}
		if err := rows.Close(); err != nil {
			return Identity{}, err
		}
	}
	return identity, nil
}

func (s *DeviceStore) pairingReceiptSchemaPredicate() string {
	if s.db.Dialect == dbutil.Postgres {
		return `(SELECT count(*) = 4 AND count(DISTINCT relnamespace) = 1
			FROM pg_catalog.pg_class WHERE oid IN (
				to_regclass('whatsmeow_device'), to_regclass('whatsmeow_identity_keys'),
				to_regclass('qr_auth_store_identity'), to_regclass('qr_auth_pairing_attempts')
			))
			AND (SELECT count(*) FROM pg_catalog.pg_attribute
				WHERE attrelid = pg_catalog.to_regclass('qr_auth_pairing_attempts')
				AND attnum > 0 AND NOT attisdropped AND attnotnull
				AND (
					(attname IN ('attempt_id', 'generation') AND atttypid = 'pg_catalog.uuid'::pg_catalog.regtype)
					OR (attname IN ('jid', 'credential_fingerprint', 'status') AND atttypid = 'pg_catalog.text'::pg_catalog.regtype)
				)) = 5
			AND EXISTS (
				SELECT 1 FROM pg_catalog.pg_index AS key
				JOIN pg_catalog.pg_attribute AS column_info
					ON column_info.attrelid = key.indrelid AND column_info.attnum = key.indkey[0]
				WHERE key.indrelid = pg_catalog.to_regclass('qr_auth_pairing_attempts')
				AND key.indisprimary AND key.indisvalid AND key.indimmediate AND key.indnkeyatts = 1
				AND column_info.attname = 'attempt_id'
			)`
	}
	return `EXISTS (SELECT 1 FROM main.sqlite_schema WHERE name = 'qr_auth_pairing_attempts' AND type = 'table')
		AND (SELECT count(*) FROM pragma_table_info('qr_auth_pairing_attempts', 'main')
			WHERE name IN ('attempt_id', 'generation', 'jid', 'credential_fingerprint', 'status')) = 5
		AND EXISTS (SELECT 1 FROM pragma_table_info('qr_auth_pairing_attempts', 'main') WHERE name = 'attempt_id' AND pk = 1)
		AND (SELECT count(*) FROM pragma_table_info('qr_auth_pairing_attempts', 'main') WHERE pk > 0) = 1`
}

func (s *DeviceStore) identity(ctx context.Context, lock bool) (Identity, error) {
	query := "SELECT store_id, generation FROM qr_auth_store_identity WHERE singleton = 1 AND " + s.pairingReceiptSchemaPredicate()
	if lock && s.db.Dialect == dbutil.Postgres {
		query += " FOR SHARE"
	}
	var identity Identity
	err := s.db.QueryRow(ctx, query).Scan(&identity.StoreID, &identity.Generation)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && (identity.StoreID == uuid.Nil || identity.Generation == uuid.Nil)) {
		return Identity{}, ErrPairingProof
	}
	return identity, err
}

func (s *DeviceStore) verifyIdentity(ctx context.Context, expected Identity) error {
	identity, err := s.identity(ctx, true)
	if err != nil {
		return err
	}
	if identity != expected {
		return ErrPairingProof
	}
	return nil
}

func (s *DeviceStore) receiptStatus(ctx context.Context, attempt PairingAttempt) (string, error) {
	var status string
	err := s.db.QueryRow(ctx, `SELECT status FROM qr_auth_pairing_attempts
		WHERE attempt_id = $1 AND generation = $2 AND jid = $3 AND credential_fingerprint = $4`,
		attempt.ID, attempt.Generation, attempt.JID.String(), attempt.Fingerprint).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return "", ErrPairingProof
	}
	return status, err
}

func (s *DeviceStore) matchingDevice(ctx context.Context, attempt PairingAttempt) (*store.Device, error) {
	device, err := s.GetDevice(ctx, attempt.JID)
	if err != nil {
		return nil, err
	}
	if device == nil || attempt.Fingerprint == "" || Fingerprint(device) != attempt.Fingerprint {
		return nil, ErrPairingProof
	}
	return device, nil
}

// PairingSignalIdentity is the prerequisite written by the SDK immediately
// after Device.Save, before it sends the pairing confirmation.
func PairingSignalIdentity(device *store.Device) (string, [32]byte, error) {
	var key [32]byte
	if device == nil || device.Account == nil || len(device.Account.AccountSignatureKey) != len(key) {
		return "", key, ErrPairingProof
	}
	main := device.LID
	main.Device = 0
	copy(key[:], device.Account.AccountSignatureKey)
	return main.SignalAddress().String(), key, nil
}

// SavePairing commits everything needed before the SDK can acknowledge the pair.
func (s *DeviceStore) SavePairing(ctx context.Context, attempt PairingAttempt, device *store.Device) error {
	if attempt.ID == uuid.Nil || attempt.JID.Device == 0 || attempt.Fingerprint == "" ||
		device == nil || device.GetJID() != attempt.JID || Fingerprint(device) != attempt.Fingerprint {
		return ErrPairingProof
	}
	address, key, err := PairingSignalIdentity(device)
	if err != nil {
		return errors.Join(ErrPairingRolledBack, err)
	}
	err = s.writeAttempt(ctx, attempt, false, func(txCtx context.Context, status string) error {
		if status == "committed" {
			_, err := s.matchingDevice(txCtx, attempt)
			return err
		}
		if status != "reserved" {
			return ErrPairingProof
		}
		if err := s.requireMissingDevice(txCtx, attempt.JID); err != nil {
			return err
		}
		if err := s.Container.PutDevice(txCtx, device); err != nil {
			return err
		}
		if err := device.Identities.PutIdentity(txCtx, address, key); err != nil {
			return err
		}
		if _, err := s.matchingDevice(txCtx, attempt); err != nil {
			return err
		}
		// The receipt attests to the first write. The SDK can move or
		// replace identities after that, including during the first login.
		return s.updateReceipt(txCtx, attempt, "committed")
	})
	switch {
	case err == nil, errors.Is(err, ErrPairingProof), errors.Is(err, ErrPairingRolledBack):
		return err
	case errors.Is(err, dbutil.ErrTxnCommit):
		if s.db.Dialect == dbutil.Postgres && postgresCommitRejected(err) {
			return errors.Join(ErrPairingRolledBack, err)
		}
		return errors.Join(ErrPairingCommitUncertain, err)
	default:
		// DoTxn only sends COMMIT when the transaction body succeeds.
		return errors.Join(ErrPairingRolledBack, err)
	}
}

func postgresCommitRejected(err error) bool {
	if errors.Is(err, pgx.ErrTxCommitRollback) {
		return true
	}
	var rejection *pgconn.PgError
	if !errors.As(err, &rejection) {
		return false
	}
	switch rejection.Code {
	case "40001", "40002", "40P01", "P0001":
		return true
	default:
		return strings.HasPrefix(rejection.Code, "23")
	}
}

// ReservePairing confirms the auth-side reservation before the instance can
// enter its writing phase. A missing receipt after that phase stays uncertain.
func (s *DeviceStore) ReservePairing(ctx context.Context, attempt PairingAttempt) error {
	return s.writeAttempt(ctx, attempt, true, func(txCtx context.Context, status string) error {
		if status != "reserved" {
			return ErrPairingProof
		}
		return s.requireMissingDevice(txCtx, attempt.JID)
	})
}

// AbandonPairing records the outcome of a known rollback before the instance
// can release its checkpoint. An old writer observes the durable tombstone.
func (s *DeviceStore) AbandonPairing(ctx context.Context, attempt PairingAttempt) error {
	for {
		err := s.writeAttempt(ctx, attempt, false, func(txCtx context.Context, status string) error {
			if status != "reserved" && status != "abandoned" {
				return ErrPairingProof
			}
			if err := s.requireMissingDevice(txCtx, attempt.JID); err != nil {
				return err
			}
			if status == "abandoned" {
				return nil
			}
			return s.updateReceipt(txCtx, attempt, "abandoned")
		})
		var contention *sqlite.Error
		if s.db.Dialect != dbutil.SQLite || !errors.As(err, &contention) ||
			(contention.Code()&0xff != sqlite3.SQLITE_BUSY && contention.Code()&0xff != sqlite3.SQLITE_LOCKED) {
			return err
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), err)
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// UpdatePairedDevice allows SDK metadata updates only while the original
// credential still exists in the authorized generation.
func (s *DeviceStore) UpdatePairedDevice(ctx context.Context, proof PairingAttempt, device *store.Device) error {
	if proof.JID.Device == 0 || proof.Fingerprint == "" || device == nil ||
		device.GetJID() != proof.JID || Fingerprint(device) != proof.Fingerprint {
		return ErrPairingProof
	}
	return s.doPairingTxn(ctx, func(txCtx context.Context) error {
		if s.db.Dialect == dbutil.SQLite {
			if _, err := s.db.Exec(txCtx, "UPDATE qr_auth_store_identity SET generation = generation WHERE singleton = 1"); err != nil {
				return err
			}
		} else if err := s.lockPairingJID(txCtx, proof.JID); err != nil {
			return err
		}
		if err := s.verifyIdentity(txCtx, proof.Identity); err != nil {
			return err
		}
		if s.db.Dialect == dbutil.Postgres {
			// Keep even older writers that don't take the advisory lock
			// from deleting the row between verification and the SDK update.
			var present int
			err := s.db.QueryRow(txCtx, "SELECT 1 FROM whatsmeow_device WHERE jid = $1 FOR UPDATE", proof.JID.String()).Scan(&present)
			if errors.Is(err, sql.ErrNoRows) {
				return ErrPairingProof
			}
			if err != nil {
				return err
			}
		}
		if _, err := s.matchingDevice(txCtx, proof); err != nil {
			return err
		}
		return s.Container.PutDevice(txCtx, device)
	})
}

func (s *DeviceStore) lockPairingJID(ctx context.Context, jid types.JID) error {
	_, err := s.db.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 1852031))", jid.String())
	return err
}

func (s *DeviceStore) writeAttempt(ctx context.Context, attempt PairingAttempt, reserve bool, process func(context.Context, string) error) error {
	return s.doPairingTxn(ctx, func(txCtx context.Context) error {
		if s.db.Dialect == dbutil.Postgres {
			// Serialize first saves for a companion, including across processes.
			if err := s.lockPairingJID(txCtx, attempt.JID); err != nil {
				return err
			}
			if err := s.verifyIdentity(txCtx, attempt.Identity); err != nil {
				return err
			}
		}
		if reserve {
			if _, err := s.db.Exec(txCtx, `INSERT INTO qr_auth_pairing_attempts
				(attempt_id, generation, jid, credential_fingerprint, status)
				SELECT $1, generation, $3, $4, 'reserved' FROM qr_auth_store_identity
				WHERE singleton = 1 AND store_id = $5 AND generation = $2
				ON CONFLICT (attempt_id) DO NOTHING`,
				attempt.ID, attempt.Generation, attempt.JID.String(), attempt.Fingerprint, attempt.StoreID); err != nil {
				return err
			}
		} else if s.db.Dialect == dbutil.SQLite {
			// Take the SQLite writer lock before reading the store generation.
			if _, err := s.db.Exec(txCtx, "UPDATE qr_auth_pairing_attempts SET status = status WHERE attempt_id = $1", attempt.ID); err != nil {
				return err
			}
		}
		if s.db.Dialect == dbutil.SQLite {
			if err := s.verifyIdentity(txCtx, attempt.Identity); err != nil {
				return err
			}
		}
		status, err := s.receiptStatus(txCtx, attempt)
		if err != nil {
			return err
		}
		return process(txCtx, status)
	})
}

func (s *DeviceStore) doPairingTxn(ctx context.Context, work func(context.Context) error) error {
	if s.db.Dialect == dbutil.Postgres {
		return s.db.DoTxn(ctx, &dbutil.TxnOptions{Isolation: sql.LevelReadCommitted}, work)
	}
	conn, err := s.db.AcquireConn(ctx)
	if err != nil {
		return err
	}
	// dbutil wraps the pinned *sql.Conn in LoggingExecable.
	rawConn := conn.(*dbutil.LoggingExecable).UnderlyingExecable.(*sql.Conn)
	defer rawConn.Close()
	var busyTimeout int
	if err := rawConn.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busyTimeout); err != nil {
		return err
	}
	discard := func() error { return rawConn.Raw(func(any) error { return driver.ErrBadConn }) }
	if _, err := rawConn.ExecContext(ctx, "PRAGMA busy_timeout = 0"); err != nil {
		_ = discard()
		return err
	}
	err = s.db.DoTxn(ctx, &dbutil.TxnOptions{Conn: conn}, work)
	if errors.Is(err, dbutil.ErrTxnCommit) {
		// SQLite can leave the transaction open on a failed COMMIT. Discard
		// this connection so database/sql cannot pool its uncommitted rows.
		discardErr := discard()
		var sqliteError *sqlite.Error
		if errors.Is(discardErr, driver.ErrBadConn) && errors.As(err, &sqliteError) {
			switch sqliteError.Code() & 0xff {
			case sqlite3.SQLITE_BUSY, sqlite3.SQLITE_CONSTRAINT:
				// These rejections leave the transaction open. Once the
				// connection is discarded it cannot later commit.
				return errors.Join(ErrPairingRolledBack, err)
			}
		}
		return err
	}
	resetCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	if _, resetErr := rawConn.ExecContext(resetCtx, fmt.Sprintf("PRAGMA busy_timeout = %d", busyTimeout)); resetErr != nil {
		_ = discard()
	}
	return err
}

func (s *DeviceStore) requireMissingDevice(ctx context.Context, jid types.JID) error {
	device, err := s.GetDevice(ctx, jid)
	if err == nil && device != nil {
		return ErrPairingProof
	}
	return err
}

func (s *DeviceStore) updateReceipt(ctx context.Context, attempt PairingAttempt, status string) error {
	updated, err := s.db.Exec(ctx, `UPDATE qr_auth_pairing_attempts SET status = $5
		WHERE attempt_id = $1 AND generation = $2 AND jid = $3 AND credential_fingerprint = $4 AND status = 'reserved'`,
		attempt.ID, attempt.Generation, attempt.JID.String(), attempt.Fingerprint, status)
	if err != nil {
		return err
	}
	rows, err := updated.RowsAffected()
	if err == nil && rows != 1 {
		return ErrPairingProof
	}
	return err
}

func (s *DeviceStore) RecoverPairing(ctx context.Context, attempt PairingAttempt) (*store.Device, error) {
	return s.recoverCredential(ctx, attempt, uuid.Nil, true)
}

func (s *DeviceStore) RecoverPromotedDevice(ctx context.Context, instanceID uuid.UUID, proof PairingAttempt) (*store.Device, error) {
	return s.recoverCredential(ctx, proof, instanceID, false)
}

func (s *DeviceStore) recoverCredential(ctx context.Context, attempt PairingAttempt, instanceID uuid.UUID, requireReceipt bool) (*store.Device, error) {
	var device *store.Device
	err := s.doPairingTxn(ctx, func(txCtx context.Context) error {
		if s.db.Dialect == dbutil.Postgres {
			// An uncertain COMMIT can still be in progress. Read the
			// receipt only after that writer releases the companion lock.
			if err := s.lockPairingJID(txCtx, attempt.JID); err != nil {
				return err
			}
		}
		if err := s.verifyIdentity(txCtx, attempt.Identity); err != nil {
			return err
		}
		if requireReceipt {
			status, err := s.receiptStatus(txCtx, attempt)
			if err != nil {
				return err
			}
			if status == "abandoned" {
				if err := s.requireMissingDevice(txCtx, attempt.JID); err != nil {
					return err
				}
				return ErrPairingAbandoned
			}
			if status != "committed" {
				return ErrPairingProof
			}
		} else if err := s.HistoryQueue(instanceID, attempt).checkNotRevoked(txCtx, false); err != nil {
			return err
		}
		var err error
		device, err = s.matchingDevice(txCtx, attempt)
		return err
	})
	if err != nil {
		return nil, err
	}
	return device, nil
}
