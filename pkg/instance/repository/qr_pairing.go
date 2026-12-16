package instance_repository

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/google/uuid"
	"go.mau.fi/whatsmeow/types/events"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

func (i *instanceRepository) ReserveQRPairing(ctx context.Context, id, owner, expectedJID, jid, attemptID string) error {
	attempt, err := uuid.Parse(attemptID)
	if err != nil || attempt == uuid.Nil {
		return ErrQRCommandConflict
	}
	return i.withQRDeviceAssignment(ctx, id, jid, func(tx *gorm.DB) error {
		if err := checkQRCompanionUnassigned(tx, id, jid); err != nil {
			return err
		}
		return updateExistingInstance(tx.Model(&instance_model.Instance{}).
			Where("id = ? AND COALESCE(client_name, '') IN ('', ?) AND COALESCE(jid, '') = ? AND pending_pairing_jid IS NULL", id, owner, expectedJID).
			Where(qrInstanceWithoutPromotedProof).
			Updates(map[string]any{
				"client_name": owner, "jid": "", "pending_pairing_jid": jid, "qrcode": "", "connected": false,
				"pending_pairing_checkpoint": pairingCheckpoint(attemptID, instance_model.QRPairingReserved),
			}))
	})
}

func checkQRCompanionUnassigned(tx *gorm.DB, id, jid string) error {
	var assigned bool
	if err := tx.Raw("SELECT EXISTS (SELECT 1 FROM instances WHERE jid = ? AND id <> ?)", jid, id).Scan(&assigned).Error; err != nil {
		return err
	}
	if assigned {
		return ErrQRCommandConflict
	}
	return nil
}

func pairingCheckpoint(attemptID string, phase instance_model.QRPairingPhase) clause.Expr {
	return gorm.Expr("jsonb_build_object('attempt_id', ?::text, 'phase', ?::text)", attemptID, phase)
}

var ErrQRPairingCredentialUncertain = errors.New("companion credential write has no verified outcome")
var ErrQRPairingAbandoned = errors.New("companion pairing attempt was durably abandoned")

// Read the optional columns through the row to support databases where the
// additive QR schema has not been installed yet.
const qrInstanceWithoutPromotedProof = `to_jsonb(instances)->>'qr_auth_store_id' IS NULL
	AND to_jsonb(instances)->>'qr_auth_generation' IS NULL AND to_jsonb(instances)->>'qr_credential_fingerprint' IS NULL`

const qrAuthStoreSchemaPresent = `EXISTS (
	SELECT 1 FROM pg_catalog.pg_class AS instance_table
	JOIN pg_catalog.pg_class AS binding_table ON binding_table.relnamespace = instance_table.relnamespace
	WHERE instance_table.oid = pg_catalog.to_regclass('instances')
	AND binding_table.oid = pg_catalog.to_regclass('qr_auth_store_bindings')
	AND (SELECT count(*) FROM pg_catalog.pg_attribute
		WHERE attrelid = instance_table.oid AND attnum > 0 AND NOT attisdropped AND NOT attnotnull
		AND (
			(attname IN ('qr_auth_store_id', 'qr_auth_generation') AND atttypid = 'pg_catalog.uuid'::pg_catalog.regtype)
			OR (attname = 'qr_credential_fingerprint' AND atttypid = 'pg_catalog.text'::pg_catalog.regtype)
		)) = 3
)`

func CheckQRPairingReceiptSchema(ctx context.Context, db *gorm.DB) error {
	db = db.WithContext(ctx)
	var available bool
	if err := db.Raw("SELECT " + qrAuthStoreSchemaPresent).Scan(&available).Error; err != nil {
		return err
	}
	if !available {
		return errors.New("QR pairing receipt schema is unavailable")
	}
	for _, query := range []string{
		"SELECT id, jid, client_name, pending_pairing_jid, pending_pairing_checkpoint FROM instances WHERE false FOR UPDATE",
		"SELECT store_id, generation, status, verified_at FROM qr_auth_store_bindings WHERE false FOR SHARE",
		"SELECT unlink_jid, unlink_credential_fingerprint, unlink_auth_store, unlink_reconciliation_required, unlink_due_at FROM qr_instance_commands LIMIT 0",
	} {
		if err := db.Exec(query).Error; err != nil {
			return err
		}
	}
	return nil
}

func (i *instanceRepository) CheckQRAuthStore(ctx context.Context, storeID, generation uuid.UUID) error {
	return checkQRAuthStore(i.db.WithContext(ctx), &storeID, &generation)
}

func (i *instanceRepository) WithQRAuthStore(ctx context.Context, storeID, generation uuid.UUID, read func() error) error {
	return i.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := checkQRAuthStore(tx, &storeID, &generation); err != nil {
			return err
		}
		return read()
	})
}

func (i *instanceRepository) WithQRPromotedDevice(ctx context.Context, expected *instance_model.Instance, read func(*instance_model.Instance) error) error {
	return i.withQRPromotedDevice(ctx, expected, false, true, func(_ *gorm.DB, current *instance_model.Instance) error { return read(current) })
}

// WithQRLegacyDevice verifies that the exact legacy companion is assigned
// only to this instance while the caller reads its credential.
func (i *instanceRepository) WithQRLegacyDevice(ctx context.Context, expected *instance_model.Instance, read func(*instance_model.Instance) error) error {
	return i.withQRLegacyDevice(ctx, expected, "SHARE", true, func(_ *gorm.DB, current *instance_model.Instance) error {
		return read(current)
	})
}

// WithQRLegacyAssignment reads the current delivery settings for the exact
// legacy companion without pinning a previous webhook.
func (i *instanceRepository) WithQRLegacyAssignment(ctx context.Context, expected *instance_model.Instance, read func(*instance_model.Instance) error) error {
	return i.withQRLegacyDevice(ctx, expected, "SHARE", false, func(_ *gorm.DB, current *instance_model.Instance) error {
		return read(current)
	})
}

func (i *instanceRepository) ConfirmQRLegacySession(ctx context.Context, expected *instance_model.Instance, verify func(*instance_model.Instance) error) error {
	return i.withQRLegacyDevice(ctx, expected, "UPDATE", false, func(tx *gorm.DB, current *instance_model.Instance) error {
		if err := verify(current); err != nil || (current.Connected && current.DisconnectReason == "" && current.Qrcode == "") {
			return err
		}
		return updateExistingInstance(tx.Model(&instance_model.Instance{}).Where("id = ?", current.Id).
			Updates(map[string]any{"connected": true, "disconnect_reason": "", "qrcode": ""}))
	})
}

func (i *instanceRepository) withQRLegacyDevice(ctx context.Context, expected *instance_model.Instance, rowLock string, matchWebhook bool, use func(*gorm.DB, *instance_model.Instance) error) error {
	return i.withQRDeviceAssignmentContext(ctx, expected.Id, expected.Jid, true, func(tx *gorm.DB) error {
		var current instance_model.Instance
		assignment := tx.Clauses(clause.Locking{Strength: rowLock}).
			Where("id = ? AND client_name = ? AND jid = ? AND pending_pairing_jid IS NULL", expected.Id, expected.ClientName, expected.Jid).
			Where(qrInstanceWithoutPromotedProof)
		if matchWebhook {
			assignment = assignment.Where("webhook = ?", expected.Webhook)
		}
		if err := assignment.Take(&current).Error; err != nil {
			return err
		}
		if err := checkQRCompanionUnassigned(tx, expected.Id, expected.Jid); err != nil {
			return err
		}
		return use(tx, &current)
	})
}

var qrPairingRejections = [...]string{events.ConnectFailureMainDeviceGone.String(), events.ConnectFailureUnknownLogout.String()}

func confirmedLegacyWriteLogout(instance *instance_model.Instance, jid, reason, executingHost string, credential instance_model.QRUnlinkCredential) bool {
	checkpoint := instance.PendingPairingCheckpoint
	if !checkpoint.IsLegacyWrite() || checkpoint.RollbackKnown || checkpoint.Phase != instance_model.QRPairingCanConfirm ||
		checkpoint.AuthStoreID == nil || checkpoint.AuthGeneration == nil || checkpoint.CredentialFingerprint == "" ||
		instance.PendingPairingJID == nil || *instance.PendingPairingJID != jid || instance.ClientName != executingHost ||
		instance.QRAuthStoreID != nil || instance.QRAuthGeneration != nil || instance.QRCredentialFingerprint != nil ||
		reason != events.ConnectFailureLoggedOut.String() || credential.Fingerprint != checkpoint.CredentialFingerprint {
		return false
	}
	return credential.AuthStore == "" || credential.AuthStore == checkpoint.AuthStoreID.String()+":"+checkpoint.AuthGeneration.String()
}

func (i *instanceRepository) ResetRejectedPairing(ctx context.Context, instanceID, owner string) error {
	return i.withQRInstance(ctx, instanceID, func(tx *gorm.DB) error {
		var current instance_model.Instance
		if err := tx.Where("id = ? AND (COALESCE(client_name, '') = '' OR client_name = ?)", instanceID, owner).
			Take(&current).Error; err != nil {
			return err
		}
		if current.Connected {
			return ErrQRCommandConflict
		}
		jid := current.Jid
		if current.PendingPairingJID != nil || current.PendingPairingCheckpoint != nil {
			checkpoint := current.PendingPairingCheckpoint
			if current.PendingPairingJID == nil || checkpoint == nil || checkpoint.Phase != instance_model.QRPairingCanConfirm ||
				checkpoint.RollbackKnown || checkpoint.CredentialFingerprint == "" {
				return ErrQRCommandConflict
			}
			jid = *current.PendingPairingJID
		}
		if jid == "" && !current.HasQRAuthProof() {
			return nil
		}
		if jid == "" {
			return ErrQRCommandConflict
		}
		if err := lockQRDevice(tx, jid); err != nil {
			return err
		}
		allowReset := slices.Contains(qrPairingRejections[:], current.DisconnectReason)
		promoted := current.QRAuthStoreID != nil || current.QRAuthGeneration != nil || current.QRCredentialFingerprint != nil
		if promoted {
			err := checkQRHistoryNotRevoked(tx, &current, false)
			if errors.Is(err, ErrQRHistoryRevoked) {
				allowReset, err = qrReceiptRevocationComplete(tx, &current)
			}
			if err != nil {
				return err
			}
		}
		if !allowReset {
			return ErrQRCommandConflict
		}
		// This operator action detaches the assignment. Only a confirmed
		// revocation is allowed to erase or acknowledge the old credential.
		updates := map[string]any{"jid": "", "qrcode": "", "disconnect_reason": "",
			"pending_pairing_jid": nil, "pending_pairing_checkpoint": nil}
		target := tx.Table("instances").Where("id = ?", instanceID)
		if promoted {
			target = target.Where("qr_lease_owner IS NULL OR qr_lease_expires_at <= statement_timestamp()")
			updates["qr_auth_store_id"] = nil
			updates["qr_auth_generation"] = nil
			updates["qr_credential_fingerprint"] = nil
			updates["qr_lease_owner"] = nil
			updates["qr_lease_expires_at"] = nil
		}
		result := target.Updates(updates)
		if result.Error == nil && result.RowsAffected == 0 {
			return ErrQRCommandConflict
		}
		return result.Error
	})
}

func (i *instanceRepository) WithQRActiveHistory(ctx context.Context, expected *instance_model.Instance, use func(*instance_model.Instance) error) error {
	return i.withQRPromotedDevice(ctx, expected, true, true, func(_ *gorm.DB, current *instance_model.Instance) error { return use(current) })
}

func (i *instanceRepository) ConfirmQRRestoredSession(ctx context.Context, expected *instance_model.Instance, verify func() error) error {
	return i.withQRPromotedDevice(ctx, expected, false, false, func(tx *gorm.DB, _ *instance_model.Instance) error {
		if err := verify(); err != nil {
			return err
		}
		return updateExistingInstance(tx.Model(&instance_model.Instance{}).Where("id = ?", expected.Id).
			Updates(map[string]any{"connected": true, "disconnect_reason": "", "qrcode": ""}))
	})
}

func (i *instanceRepository) withQRPromotedDevice(ctx context.Context, expected *instance_model.Instance, requireHistorySchema, lockRouting bool, use func(*gorm.DB, *instance_model.Instance) error) error {
	if !requireHistorySchema {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
	}
	return i.withQRDeviceAssignmentContext(ctx, expected.Id, expected.Jid, requireHistorySchema, func(tx *gorm.DB) error {
		if err := checkQRCompanionUnassigned(tx, expected.Id, expected.Jid); err != nil {
			return err
		}
		var current instance_model.Instance
		assignment := tx
		if lockRouting {
			// Configuration writes also acquire a row lock. Keep the
			// current routes stable through the bounded send.
			assignment = assignment.Clauses(clause.Locking{Strength: "SHARE"})
		} else {
			assignment = assignment.Select("id", "qr_auth_store_id", "qr_auth_generation")
		}
		if err := assignment.
			Where("id = ? AND jid = ? AND client_name = ? AND pending_pairing_jid IS NULL",
				expected.Id, expected.Jid, expected.ClientName).
			Where("qr_auth_store_id = ? AND qr_auth_generation = ? AND qr_credential_fingerprint = ?",
				expected.QRAuthStoreID, expected.QRAuthGeneration, expected.QRCredentialFingerprint).
			Take(&current).Error; err != nil {
			return err
		}
		if err := checkQRAuthStore(tx, current.QRAuthStoreID, current.QRAuthGeneration); err != nil {
			return err
		}
		if err := checkQRHistoryNotRevoked(tx, expected, requireHistorySchema); err != nil {
			return err
		}
		return use(tx, &current)
	})
}

func checkQRAuthStore(db *gorm.DB, storeID, generation *uuid.UUID) error {
	if storeID == nil || generation == nil || *storeID == uuid.Nil || *generation == uuid.Nil {
		return ErrQRPairingCredentialUncertain
	}
	var binding instance_model.QRAuthStoreBinding
	err := db.Clauses(clause.Locking{Strength: "SHARE"}).
		Where("store_id = ? AND generation = ? AND status = 'active' AND verified_at IS NOT NULL", *storeID, *generation).
		Where(qrAuthStoreSchemaPresent).
		Take(&binding).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return ErrQRPairingCredentialUncertain
	}
	return err
}

func (i *instanceRepository) BeginQRPairingReceipt(ctx context.Context, id, owner, jid string, checkpoint instance_model.QRPairingCheckpoint, reserve func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	checkpoint.Phase = instance_model.QRPairingWriting
	value, err := json.Marshal(checkpoint)
	if err != nil {
		return err
	}
	return i.withQRDeviceAssignment(ctx, id, jid, func(tx *gorm.DB) error {
		if err := checkQRCompanionUnassigned(tx, id, jid); err != nil {
			return err
		}
		if err := checkQRPairingWriteStore(tx, checkpoint); err != nil {
			return err
		}
		if err := updateExistingInstance(tx.Model(&instance_model.Instance{}).
			Where("id = ? AND COALESCE(client_name, '') = ? AND pending_pairing_jid = ?", id, owner, jid).
			Where("pending_pairing_checkpoint = ?", pairingCheckpoint(checkpoint.AttemptID, instance_model.QRPairingReserved)).
			Update("pending_pairing_checkpoint", gorm.Expr("?::jsonb", string(value)))); err != nil {
			return err
		}
		// Keep the writing checkpoint invisible until the auth store has
		// acknowledged the reservation. Before this step there is no SDK write.
		return reserve(ctx)
	})
}

func (i *instanceRepository) BeginQRPairingCredential(ctx context.Context, id, owner, jid, attemptID, fingerprint string) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return i.withQRInstance(ctx, id, func(tx *gorm.DB) error {
		return updateExistingInstance(tx.Model(&instance_model.Instance{}).
			Where("id = ? AND COALESCE(client_name, '') = ? AND pending_pairing_jid = ?", id, owner, jid).
			Where("pending_pairing_checkpoint = ?", pairingCheckpoint(attemptID, instance_model.QRPairingReserved)).
			Update("pending_pairing_checkpoint", gorm.Expr(
				"jsonb_build_object('attempt_id', ?::text, 'phase', ?::text, 'credential_fingerprint', ?::text)",
				attemptID, instance_model.QRPairingWriting, fingerprint)))
	})
}

// The caller proved the auth store write did not happen. A stale caller
// cannot clear a different attempt or a credential verified in the meantime.
func (i *instanceRepository) ReleaseUnwrittenQRPairingCredential(ctx context.Context, id, owner, jid, attemptID, fingerprint string) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return i.withQRInstance(ctx, id, func(tx *gorm.DB) error {
		return updateExistingInstance(tx.Model(&instance_model.Instance{}).
			Where("id = ? AND COALESCE(client_name, '') = ? AND pending_pairing_jid = ?", id, owner, jid).
			Where("pending_pairing_checkpoint ->> 'attempt_id' = ? AND pending_pairing_checkpoint ->> 'phase' = ? AND pending_pairing_checkpoint ->> 'credential_fingerprint' = ?",
				attemptID, instance_model.QRPairingWriting, fingerprint).
			Where("pending_pairing_checkpoint ->> 'auth_store_id' IS NULL AND pending_pairing_checkpoint ->> 'auth_generation' IS NULL").
			Updates(map[string]any{"pending_pairing_jid": nil, "pending_pairing_checkpoint": nil}))
	})
}

// RememberQRPairingRollback fences a retry of a credential write which its
// original worker knows rolled back. Absence in the auth store is insufficient.
func (i *instanceRepository) RememberQRPairingRollback(ctx context.Context, id, owner, jid string, checkpoint instance_model.QRPairingCheckpoint) error {
	return i.withQRInstance(ctx, id, func(tx *gorm.DB) error {
		return updateExistingInstance(tx.Model(&instance_model.Instance{}).
			Where("id = ? AND client_name = ? AND pending_pairing_jid = ?", id, owner, jid).
			Where("pending_pairing_checkpoint ->> 'attempt_id' = ? AND pending_pairing_checkpoint ->> 'phase' = ?",
				checkpoint.AttemptID, instance_model.QRPairingWriting).
			Where("pending_pairing_checkpoint ->> 'auth_store_id' = ? AND pending_pairing_checkpoint ->> 'auth_generation' = ? AND pending_pairing_checkpoint ->> 'credential_fingerprint' = ?",
				checkpoint.AuthStoreID, checkpoint.AuthGeneration, checkpoint.CredentialFingerprint).
			Update("pending_pairing_checkpoint", gorm.Expr("jsonb_set(pending_pairing_checkpoint, '{rollback_known}', 'true'::jsonb)")))
	})
}

func (i *instanceRepository) ListQRPairingRollbacks(ctx context.Context, owner string) ([]instance_model.Instance, error) {
	var instances []instance_model.Instance
	err := i.db.WithContext(ctx).Select("id", "client_name", "pending_pairing_jid", "pending_pairing_checkpoint").
		Where("client_name = ? AND pending_pairing_jid IS NOT NULL", owner).
		Where("to_jsonb(instances) -> 'pending_pairing_checkpoint' ->> 'rollback_known' = 'true'").
		Find(&instances).Error
	return instances, err
}

// The first SDK save and recovery both take the instance lock. The durable
// writing phase remains even if the lock is lost before the auth store settles.
func (i *instanceRepository) ResolveQRPairingReservation(ctx context.Context, id, owner, jid, attemptID string, checkCredential func(context.Context, instance_model.QRPairingCheckpoint) (bool, error)) error {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	return i.withQRInstance(ctx, id, func(tx *gorm.DB) error {
		var instance instance_model.Instance
		if err := tx.Select("id", "pending_pairing_checkpoint").
			Where("id = ? AND COALESCE(client_name, '') = ? AND pending_pairing_jid = ?", id, owner, jid).
			Where("pending_pairing_checkpoint ->> 'attempt_id' = ?", attemptID).
			Take(&instance).Error; err != nil {
			return err
		}
		checkpoint := *instance.PendingPairingCheckpoint
		if checkpoint.Phase == instance_model.QRPairingReserved {
			if checkpoint.HasQRAuthProof() {
				return ErrQRPairingCredentialUncertain
			}
			// No auth write can start without advancing this exact attempt
			// under this same lock. An unrelated credential is untouched.
			return updateExistingInstance(tx.Model(&instance).
				Updates(map[string]any{"pending_pairing_jid": nil, "pending_pairing_checkpoint": nil}))
		}
		if checkpoint.HasQRAuthProof() {
			if err := lockQRDevice(tx, jid); err != nil {
				return err
			}
			if err := checkQRCompanionUnassigned(tx, id, jid); err != nil {
				return err
			}
			if err := checkQRPairingWriteStore(tx, checkpoint); err != nil {
				return err
			}
		}
		saved, err := checkCredential(ctx, checkpoint)
		if errors.Is(err, ErrQRPairingAbandoned) && checkpoint.HasQRAuthProof() && checkpoint.Phase == instance_model.QRPairingWriting {
			return updateExistingInstance(tx.Model(&instance).
				Updates(map[string]any{"pending_pairing_jid": nil, "pending_pairing_checkpoint": nil}))
		}
		if err != nil {
			return err
		}
		switch {
		case checkpoint.Phase == instance_model.QRPairingWriting && !checkpoint.RollbackKnown && saved:
			return updateExistingInstance(tx.Model(&instance).
				Update("pending_pairing_checkpoint", gorm.Expr("jsonb_set(pending_pairing_checkpoint, '{phase}', to_jsonb(?::text))",
					instance_model.QRPairingCanConfirm)))
		case checkpoint.Phase == instance_model.QRPairingCanConfirm && saved:
			return nil
		default:
			return ErrQRPairingCredentialUncertain
		}
	})
}

func (i *instanceRepository) UpdatePairing(ctx context.Context, id, jid, attemptID string, verifyReceipt func(context.Context, instance_model.QRPairingCheckpoint) error) error {
	return i.withQRDeviceAssignment(ctx, id, jid, func(tx *gorm.DB) error {
		var instance instance_model.Instance
		if err := tx.Select(`id, jid, pending_pairing_jid, pending_pairing_checkpoint,
			to_jsonb(instances)->>'qr_auth_store_id' AS qr_auth_store_id,
			to_jsonb(instances)->>'qr_auth_generation' AS qr_auth_generation,
			to_jsonb(instances)->>'qr_credential_fingerprint' AS qr_credential_fingerprint`).
			Where("id = ?", id).Take(&instance).Error; err != nil {
			return err
		}
		if instance.PendingPairingJID == nil && instance.Jid == jid {
			// A retry after an ambiguous commit must also succeed.
			if !instance.HasQRAuthProof() {
				return nil
			}
			if instance.QRCredentialFingerprint == nil {
				return ErrQRPairingCredentialUncertain
			}
			if err := checkQRCompanionUnassigned(tx, id, jid); err != nil {
				return err
			}
			return verifyQRPairingReceipt(tx, instance_model.QRPairingCheckpoint{
				AttemptID: attemptID, AuthStoreID: instance.QRAuthStoreID, AuthGeneration: instance.QRAuthGeneration,
				CredentialFingerprint: *instance.QRCredentialFingerprint,
			}, verifyReceipt)
		}
		if instance.PendingPairingJID == nil || *instance.PendingPairingJID != jid {
			return gorm.ErrRecordNotFound
		}
		checkpoint := instance.PendingPairingCheckpoint
		if checkpoint != nil {
			canConfirm := !checkpoint.RollbackKnown && (checkpoint.Phase == instance_model.QRPairingCanConfirm ||
				(checkpoint.Phase == instance_model.QRPairingWriting && checkpoint.HasQRAuthProof()))
			if checkpoint.AttemptID != attemptID || !canConfirm {
				return gorm.ErrRecordNotFound
			}
		} else if attemptID != "" {
			return gorm.ErrRecordNotFound
		}
		updates := map[string]any{
			"qrcode": "", "connected": true, "disconnect_reason": "", "jid": jid,
			"pending_pairing_jid": nil, "pending_pairing_checkpoint": nil,
		}
		if checkpoint.HasQRAuthProof() {
			if err := checkQRCompanionUnassigned(tx, id, jid); err != nil {
				return err
			}
			if err := verifyQRPairingReceipt(tx, *checkpoint, verifyReceipt); err != nil {
				return err
			}
			if !checkpoint.LegacyWrite {
				updates["qr_auth_store_id"] = checkpoint.AuthStoreID
				updates["qr_auth_generation"] = checkpoint.AuthGeneration
				updates["qr_credential_fingerprint"] = checkpoint.CredentialFingerprint
			}
		}
		return updateExistingInstance(tx.Table("instances").Where("id = ?", id).Updates(updates))
	})
}

func verifyQRPairingReceipt(tx *gorm.DB, checkpoint instance_model.QRPairingCheckpoint, verify func(context.Context, instance_model.QRPairingCheckpoint) error) error {
	if verify == nil {
		return ErrQRPairingCredentialUncertain
	}
	if err := checkQRPairingWriteStore(tx, checkpoint); err != nil {
		return err
	}
	return verify(tx.Statement.Context, checkpoint)
}

func checkQRPairingWriteStore(tx *gorm.DB, checkpoint instance_model.QRPairingCheckpoint) error {
	if checkpoint.LegacyWrite {
		// The auth-side receipt verifies its own identity at each write.
		// A legacy write never enrolls that store for history delivery.
		return nil
	}
	return checkQRAuthStore(tx, checkpoint.AuthStoreID, checkpoint.AuthGeneration)
}
