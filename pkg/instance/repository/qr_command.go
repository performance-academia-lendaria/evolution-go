package instance_repository

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"os"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	gorm_logger "gorm.io/gorm/logger"
)

var (
	ErrQRCommandConflict = errors.New("QR command parameters conflict")
	ErrQRInstanceRetired = errors.New("QR instance was retired")
)

const (
	QRCreated = "created"
	QRDeleted = "deleted"
	QRAbsent  = "absent"
	QRKept    = "kept"
)

// UncertainQRDelete means the transaction reached COMMIT but its outcome
// could not be confirmed. Resolve observes the same database lock.
type UncertainQRDelete struct {
	Err     error
	Resolve func(context.Context) (string, error)
}

func (e *UncertainQRDelete) Error() string { return e.Err.Error() }
func (e *UncertainQRDelete) Unwrap() error { return e.Err }

type QRDelete struct {
	InstanceID             string
	OperationID            string
	ClientName             string
	Agent                  string
	Fingerprint            string
	Force                  bool
	Cancel                 bool
	AbsentOnly             bool
	LookupUnlinkCredential QRUnlinkCredentialLookup
	legacyOwner            *string
	legacyJID              string
}

// QRUnlinkCredentialLookup reads the saved credential while its instance and JID are locked.
// An empty fingerprint without an error means no saved credential was found.
type QRUnlinkCredentialLookup func(context.Context, string) (instance_model.QRUnlinkCredential, error)

var qrDBLogger = gorm_logger.New(log.New(os.Stderr, "", log.LstdFlags), gorm_logger.Config{
	LogLevel: gorm_logger.Error, IgnoreRecordNotFoundError: true, ParameterizedQueries: true,
})

const qrInstanceLockNamespace = 1299755

// The lock also covers an absent row, including a create racing a retirement.
func (i *instanceRepository) withQRInstance(ctx context.Context, id string, run func(*gorm.DB) error) error {
	return i.withQRInstanceLock(ctx, id, false, run)
}

func (i *instanceRepository) withQRInstanceLock(ctx context.Context, id string, shared bool, run func(*gorm.DB) error) error {
	if parsed, err := uuid.Parse(id); err == nil {
		id = parsed.String()
	}
	return i.db.Session(&gorm.Session{Logger: qrDBLogger}).WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := lockQRScope(tx, id, qrInstanceLockNamespace, shared); err != nil {
			return err
		}
		return run(tx)
	}, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
}

func lockQRScope(tx *gorm.DB, key string, namespace int, shared bool) error {
	if shared {
		return tx.Exec("SELECT pg_advisory_xact_lock_shared(hashtextextended(?::text, ?))", key, namespace).Error
	}
	return tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?::text, ?))", key, namespace).Error
}

func lockInstanceName(tx *gorm.DB, name string) error {
	return tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?::text, 1493269))", name).Error
}

func qrReceipt(tx *gorm.DB, id, action, command string) (instance_model.QRCommand, error) {
	var receipt instance_model.QRCommand
	err := tx.Where("instance_id = ? AND action = ? AND operation_id = ?", id, action, command).First(&receipt).Error
	return receipt, err
}

func checkQRRetirement(tx *gorm.DB, id string) error {
	var receipt instance_model.QRCommand
	err := tx.Where("instance_id = ? AND action = ? AND outcome IN ?", id, "delete", []string{QRDeleted, QRAbsent}).Take(&receipt).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	return ErrQRInstanceRetired
}

type QRProxyPin struct {
	LegacyFingerprint string
	Match             func(string) (matches, required bool)
	HasWorker         func() bool
}

func (i *instanceRepository) CreateQR(ctx context.Context, requested instance_model.Instance, fingerprint string, useHostProxy bool, pins ...QRProxyPin) error {
	var pin *QRProxyPin
	if len(pins) != 0 {
		pin = &pins[0]
	}
	return i.withQRInstance(ctx, requested.Id, func(tx *gorm.DB) error {
		if err := checkQRRetirement(tx, requested.Id); err != nil {
			return err
		}
		receipt, recordErr := qrReceipt(tx, requested.Id, "create", requested.Id)
		if recordErr != nil && !errors.Is(recordErr, gorm.ErrRecordNotFound) {
			return recordErr
		}
		if recordErr == nil && (receipt.ClientName != requested.ClientName ||
			(receipt.Fingerprint != fingerprint && (pin == nil || receipt.Fingerprint != pin.LegacyFingerprint))) {
			return ErrQRCommandConflict
		}
		var current instance_model.Instance
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", requested.Id).Take(&current).Error
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if recordErr == nil && errors.Is(err, gorm.ErrRecordNotFound) {
			return ErrQRInstanceRetired
		}
		if err == nil {
			if current.ClientName != requested.ClientName || current.Name != requested.Name || current.Token != requested.Token {
				return ErrQRCommandConflict
			}
			if recordErr == nil && receipt.Fingerprint == fingerprint {
				return nil
			}
			if recordErr != nil &&
				(current.AlwaysOnline != requested.AlwaysOnline || current.RejectCall != requested.RejectCall ||
					current.MsgRejectCall != requested.MsgRejectCall || current.ReadMessages != requested.ReadMessages ||
					current.IgnoreGroups != requested.IgnoreGroups || current.IgnoreStatus != requested.IgnoreStatus) {
				return ErrQRCommandConflict
			}
			if pin == nil {
				if !useHostProxy && current.Proxy != requested.Proxy {
					return ErrQRCommandConflict
				}
			} else {
				matches, required := pin.Match(current.Proxy)
				if !matches {
					return ErrQRCommandConflict
				}
				if !required {
					if current.Connected || current.Jid != "" || current.PendingPairingJID != nil || pin.HasWorker() {
						return ErrQRCommandConflict
					}
					if matchesDefault, _ := pin.Match(requested.Proxy); !matchesDefault {
						return ErrQRCommandConflict
					}
					if err := tx.Model(&current).Updates(map[string]any{"proxy": requested.Proxy, "qrcode": ""}).Error; err != nil {
						return err
					}
				}
			}
			if recordErr == nil {
				if pin != nil && receipt.Fingerprint != fingerprint {
					return tx.Model(&receipt).Update("fingerprint", fingerprint).Error
				}
				return nil
			}
		} else {
			if pin != nil {
				if matches, _ := pin.Match(requested.Proxy); !matches {
					return ErrQRCommandConflict
				}
			}
			if err := lockInstanceName(tx, requested.Name); err != nil {
				return err
			}
			var duplicate instance_model.Instance
			err := tx.Where("name = ? OR token = ?", requested.Name, requested.Token).Take(&duplicate).Error
			if err == nil {
				return ErrQRCommandConflict
			}
			if !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
			if err := tx.Create(&requested).Error; err != nil {
				var pgError *pgconn.PgError
				if errors.Is(err, gorm.ErrDuplicatedKey) || (errors.As(err, &pgError) && pgError.Code == "23505") {
					return ErrQRCommandConflict
				}
				return err
			}
		}
		return tx.Create(&instance_model.QRCommand{
			InstanceID: requested.Id, OperationID: requested.Id, Action: "create",
			ClientName: requested.ClientName, Fingerprint: fingerprint, Outcome: QRCreated,
		}).Error
	})
}

func (i *instanceRepository) ReadQRDelete(ctx context.Context, instanceID, operationID, clientName, fingerprint string) (string, error) {
	receipt, err := i.ReadQRDeleteReceipt(ctx, instanceID, operationID, clientName, fingerprint)
	return receipt.Outcome, err
}

func (i *instanceRepository) ReadQRDeleteReceipt(ctx context.Context, instanceID, operationID, clientName, fingerprint string) (instance_model.QRDeleteReceipt, error) {
	var status instance_model.QRDeleteReceipt
	load := func(tx *gorm.DB) error {
		receipt, err := qrReceipt(tx, instanceID, "delete", operationID)
		if err != nil {
			return err
		}
		if receipt.ClientName != clientName {
			return gorm.ErrRecordNotFound
		}
		if fingerprint != "" && receipt.Fingerprint != fingerprint {
			return ErrQRCommandConflict
		}
		status.Outcome = receipt.Outcome
		status.UnlinkPending = receipt.UnlinkDueAt != nil
		status.UnlinkReconciliationRequired = status.UnlinkPending && receipt.UnlinkReconciliationRequired
		if (status.Outcome == QRAbsent || status.Outcome == QRDeleted) && !status.UnlinkPending {
			// Another receipt on the same host can still own the cleanup.
			var pending struct {
				UnlinkPending                bool
				UnlinkReconciliationRequired bool
			}
			if err := tx.Raw(`SELECT count(*) > 0 AS unlink_pending,
				COALESCE(bool_or(unlink_reconciliation_required), false) AS unlink_reconciliation_required
				FROM qr_instance_commands WHERE instance_id = ? AND client_name = ? AND unlink_due_at IS NOT NULL`, instanceID, clientName).
				Scan(&pending).Error; err != nil {
				return err
			}
			status.UnlinkPending = pending.UnlinkPending
			status.UnlinkReconciliationRequired = pending.UnlinkReconciliationRequired
		}
		return nil
	}
	if fingerprint != "" {
		// When recovering a write, wait for its transaction to finish before
		// consulting the receipt. Ordinary read-only calls use a snapshot.
		err := i.withQRInstance(ctx, instanceID, load)
		return status, err
	}
	err := load(i.db.WithContext(ctx))
	return status, err
}

func (i *instanceRepository) ReadQRCreate(ctx context.Context, id, clientName string) (*instance_model.Instance, error) {
	db := i.db.WithContext(ctx)
	receipt, err := qrReceipt(db, id, "create", id)
	if err != nil {
		return nil, err
	}
	if receipt.ClientName != clientName {
		return nil, gorm.ErrRecordNotFound
	}
	var instance instance_model.Instance
	err = db.Where("id = ? AND client_name = ?", id, clientName).Take(&instance).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, ErrQRInstanceRetired
	}
	return &instance, err
}

func (i *instanceRepository) DeleteQR(ctx context.Context, command QRDelete, isLive func() bool) (string, *instance_model.Instance, error) {
	var outcome string
	var removed *instance_model.Instance
	var unlinkJID string
	var unlinkCredential instance_model.QRUnlinkCredential
	var committing bool
	err := i.withQRInstance(ctx, command.InstanceID, func(tx *gorm.DB) error {
		receipt, err := qrReceipt(tx, command.InstanceID, "delete", command.OperationID)
		if err == nil {
			if receipt.ClientName != command.ClientName || receipt.Fingerprint != command.Fingerprint {
				return ErrQRCommandConflict
			}
			outcome = receipt.Outcome
			return nil
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		var current instance_model.Instance
		err = tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", command.InstanceID).Take(&current).Error
		switch {
		case err == nil:
			ownerMatches := current.ClientName == command.ClientName ||
				(command.Force && current.ClientName == "" && current.AllowsLegacyHost(command.ClientName))
			if command.legacyOwner != nil {
				ownerMatches = current.ClientName == *command.legacyOwner && current.AllowsLegacyHost(command.ClientName)
			}
			if !ownerMatches || current.Name != command.Agent {
				return ErrQRCommandConflict
			}
			restoredOnUnnamedHost := command.legacyOwner != nil && command.ClientName == "" && current.ClientName != ""
			if restoredOnUnnamedHost {
				if current.Jid != command.legacyJID {
					return ErrQRPairingCredentialUncertain
				}
				if current.Jid == "" {
					if current.Connected || current.LegacyLogoutReceiptID == nil {
						return ErrQRPairingCredentialUncertain
					}
					logout, err := qrReceipt(tx, command.InstanceID, "delete", current.LegacyLogoutReceiptID.String())
					if errors.Is(err, gorm.ErrRecordNotFound) {
						return ErrQRPairingCredentialUncertain
					}
					if err != nil {
						return err
					}
					if logout.Outcome != QRKept || logout.ClientName != command.ClientName || logout.UnlinkCompletedAt == nil {
						return ErrQRPairingCredentialUncertain
					}
				}
			}
			unlinkJID = current.Jid
			if current.PendingPairingJID != nil {
				unlinkJID = *current.PendingPairingJID
			}
			if command.Cancel || command.AbsentOnly || (!command.Force && (current.Connected || unlinkJID != "" || isLive())) {
				outcome = QRKept
			} else {
				if current.HasQRAuthProof() {
					completed, err := qrReceiptRevocationComplete(tx, &current)
					if err != nil {
						return err
					}
					if !completed {
						return ErrQRCommandConflict
					}
					unlinkJID = ""
				}
				if checkpoint := current.PendingPairingCheckpoint; current.PendingPairingJID != nil && checkpoint != nil {
					switch checkpoint.Phase {
					case instance_model.QRPairingReserved:
						// This attempt never wrote a credential. Any auth
						// row for this JID belongs to another attempt.
						unlinkJID = ""
						if err := tx.Model(&current).Updates(map[string]any{"pending_pairing_jid": nil, "pending_pairing_checkpoint": nil}).Error; err != nil {
							return err
						}
					default:
						// The unlink receipt cannot carry the credential
						// proof across deletion of this instance yet.
						return ErrQRCommandConflict
					}
				}
				if command.Force && unlinkJID != "" {
					if err := lockQRDevice(tx, unlinkJID); err != nil {
						return err
					}
					if command.LookupUnlinkCredential == nil {
						return ErrQRPairingCredentialUncertain
					}
					unlinkCredential, err = command.LookupUnlinkCredential(ctx, unlinkJID)
					if err != nil {
						return err
					}
					if restoredOnUnnamedHost && unlinkCredential.Fingerprint == "" {
						return ErrQRPairingCredentialUncertain
					}
				}
				if err := deleteInstance(tx, command.InstanceID); err != nil {
					return err
				}
				removed = &current
				outcome = QRDeleted
			}
		case errors.Is(err, gorm.ErrRecordNotFound):
			var foreignRemoval bool
			if err := tx.Raw(`SELECT EXISTS (SELECT 1 FROM qr_instance_commands
				WHERE instance_id = ? AND action = 'delete' AND outcome = 'deleted' AND client_name <> ?)`,
				command.InstanceID, command.ClientName).Scan(&foreignRemoval).Error; err != nil {
				return err
			}
			if foreignRemoval {
				return ErrQRCommandConflict
			}
			outcome = QRAbsent
			if command.Cancel {
				outcome = QRKept
			}
		default:
			return err
		}
		receipt = instance_model.QRCommand{
			InstanceID: command.InstanceID, OperationID: command.OperationID, Action: "delete",
			ClientName: command.ClientName, Fingerprint: command.Fingerprint, Outcome: outcome,
		}
		if command.Force && removed != nil && unlinkJID != "" {
			now := time.Now().UTC()
			receipt.UnlinkJID = &unlinkJID
			if unlinkCredential.Fingerprint == "" {
				receipt.UnlinkReconciliationRequired = true
			} else {
				receipt.UnlinkCredentialFingerprint = &unlinkCredential.Fingerprint
				if unlinkCredential.AuthStore != "" {
					receipt.UnlinkAuthStore = &unlinkCredential.AuthStore
				}
				if removed.Proxy != "" && removed.Proxy != "null" {
					receipt.UnlinkProxy = &removed.Proxy
				}
			}
			receipt.UnlinkDueAt = &now
		}
		if err := tx.Create(&receipt).Error; err != nil {
			return err
		}
		committing = true
		return nil
	})
	if err != nil {
		if committing {
			err = &UncertainQRDelete{Err: err, Resolve: func(ctx context.Context) (string, error) {
				return i.ReadQRDelete(ctx, command.InstanceID, command.OperationID, command.ClientName, command.Fingerprint)
			}}
		}
		return "", nil, err
	}
	return outcome, removed, nil
}
