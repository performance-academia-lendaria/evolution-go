package qrauth

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"

	"github.com/google/uuid"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

var ErrPairingProof = errors.New("QR pairing credential proof unavailable")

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
	return s.identity(ctx, false)
}

func (s *DeviceStore) identity(ctx context.Context, lock bool) (Identity, error) {
	query := "SELECT store_id, generation FROM qr_auth_store_identity WHERE singleton = 1"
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

// SavePairing commits the first SDK credential and its receipt together.
func (s *DeviceStore) SavePairing(ctx context.Context, attempt PairingAttempt, device *store.Device) error {
	if attempt.ID == uuid.Nil || attempt.JID.Device == 0 || attempt.Fingerprint == "" ||
		device == nil || device.GetJID() != attempt.JID || Fingerprint(device) != attempt.Fingerprint {
		return ErrPairingProof
	}
	var options *dbutil.TxnOptions
	if s.db.Dialect == dbutil.Postgres {
		options = &dbutil.TxnOptions{Isolation: sql.LevelReadCommitted}
	}
	return s.db.DoTxn(ctx, options, func(txCtx context.Context) error {
		if s.db.Dialect == dbutil.Postgres {
			// Serialize first saves for a companion, including across processes.
			if _, err := s.db.Exec(txCtx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 1852031))", attempt.JID.String()); err != nil {
				return err
			}
			if err := s.verifyIdentity(txCtx, attempt.Identity); err != nil {
				return err
			}
		}
		// SQLite acquires its write lock before taking a read snapshot.
		if _, err := s.db.Exec(txCtx, `INSERT INTO qr_auth_pairing_attempts
			(attempt_id, generation, jid, credential_fingerprint, status)
			SELECT $1, generation, $3, $4, 'reserved' FROM qr_auth_store_identity
			WHERE singleton = 1 AND store_id = $5 AND generation = $2
			ON CONFLICT (attempt_id) DO NOTHING`,
			attempt.ID, attempt.Generation, attempt.JID.String(), attempt.Fingerprint, attempt.StoreID); err != nil {
			return err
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
		if status == "committed" {
			_, err := s.matchingDevice(txCtx, attempt)
			return err
		}
		if status != "reserved" {
			return ErrPairingProof
		}
		existing, err := s.GetDevice(txCtx, attempt.JID)
		if err != nil {
			return err
		}
		if existing != nil {
			return ErrPairingProof
		}
		if err := s.Container.PutDevice(txCtx, device); err != nil {
			return err
		}
		if _, err := s.matchingDevice(txCtx, attempt); err != nil {
			return err
		}
		updated, err := s.db.Exec(txCtx, `UPDATE qr_auth_pairing_attempts SET status = 'committed'
			WHERE attempt_id = $1 AND generation = $2 AND jid = $3 AND credential_fingerprint = $4 AND status = 'reserved'`,
			attempt.ID, attempt.Generation, attempt.JID.String(), attempt.Fingerprint)
		if err != nil {
			return err
		}
		rows, err := updated.RowsAffected()
		if err == nil && rows != 1 {
			return ErrPairingProof
		}
		return err
	})
}

func (s *DeviceStore) RecoverPairing(ctx context.Context, attempt PairingAttempt) (*store.Device, error) {
	return s.recoverCredential(ctx, attempt, true)
}

func (s *DeviceStore) RecoverPromotedDevice(ctx context.Context, identity Identity, jid types.JID, fingerprint string) (*store.Device, error) {
	return s.recoverCredential(ctx, PairingAttempt{Identity: identity, JID: jid, Fingerprint: fingerprint}, false)
}

func (s *DeviceStore) recoverCredential(ctx context.Context, attempt PairingAttempt, requireReceipt bool) (*store.Device, error) {
	var device *store.Device
	err := s.db.DoTxn(ctx, nil, func(txCtx context.Context) error {
		if err := s.verifyIdentity(txCtx, attempt.Identity); err != nil {
			return err
		}
		if requireReceipt {
			status, err := s.receiptStatus(txCtx, attempt)
			if err != nil {
				return err
			}
			if status != "committed" {
				return ErrPairingProof
			}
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
