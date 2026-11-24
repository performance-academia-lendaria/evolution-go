package instance_repository

import (
	"context"
	"errors"
	"log"
	"os"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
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

type QRDelete struct {
	InstanceID  string
	OperationID string
	ClientName  string
	Agent       string
	Fingerprint string
	Force       bool
	Cancel      bool
}

var qrDBLogger = gorm_logger.New(log.New(os.Stderr, "", log.LstdFlags), gorm_logger.Config{
	LogLevel: gorm_logger.Error, IgnoreRecordNotFoundError: true, ParameterizedQueries: true,
})

// The lock also covers an absent row, including a create racing a retirement.
func (i *instanceRepository) withQRInstance(ctx context.Context, id string, run func(*gorm.DB) error) error {
	return i.db.Session(&gorm.Session{Logger: qrDBLogger}).WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?::text, 1299755))", id).Error; err != nil {
			return err
		}
		return run(tx)
	})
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

func (i *instanceRepository) CreateQR(ctx context.Context, requested instance_model.Instance, fingerprint string, useHostProxy bool) error {
	return i.withQRInstance(ctx, requested.Id, func(tx *gorm.DB) error {
		if err := checkQRRetirement(tx, requested.Id); err != nil {
			return err
		}
		receipt, recordErr := qrReceipt(tx, requested.Id, "create", requested.Id)
		if recordErr != nil && !errors.Is(recordErr, gorm.ErrRecordNotFound) {
			return recordErr
		}
		if recordErr == nil && (receipt.ClientName != requested.ClientName || receipt.Fingerprint != fingerprint) {
			return ErrQRCommandConflict
		}
		var current instance_model.Instance
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", requested.Id).Take(&current).Error
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		if recordErr == nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return ErrQRInstanceRetired
			}
			if current.ClientName != requested.ClientName || current.Name != requested.Name || current.Token != requested.Token ||
				(!useHostProxy && current.Proxy != requested.Proxy) {
				return ErrQRCommandConflict
			}
			return nil
		}
		if err == nil {
			// Adopt an exact legacy creation that completed before the coordinated
			// retry. Keep its live session fields and compare the creation inputs.
			if current.ClientName != requested.ClientName || current.Name != requested.Name || current.Token != requested.Token ||
				(!useHostProxy && current.Proxy != requested.Proxy) || current.AlwaysOnline != requested.AlwaysOnline ||
				current.RejectCall != requested.RejectCall || current.MsgRejectCall != requested.MsgRejectCall ||
				current.ReadMessages != requested.ReadMessages || current.IgnoreGroups != requested.IgnoreGroups ||
				current.IgnoreStatus != requested.IgnoreStatus {
				return ErrQRCommandConflict
			}
		} else {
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
	var outcome string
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
		outcome = receipt.Outcome
		return nil
	}
	if fingerprint != "" {
		// When recovering a write, wait for its transaction to finish before
		// consulting the receipt. Ordinary read-only calls use a snapshot.
		err := i.withQRInstance(ctx, instanceID, load)
		return outcome, err
	}
	err := load(i.db.WithContext(ctx))
	return outcome, err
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
			if current.ClientName != command.ClientName || current.Name != command.Agent {
				return ErrQRCommandConflict
			}
			if command.Cancel || (!command.Force && (current.Connected || isLive())) {
				outcome = QRKept
			} else {
				if err := deleteInstance(tx, command.InstanceID); err != nil {
					return err
				}
				removed = &current
				outcome = QRDeleted
			}
		case errors.Is(err, gorm.ErrRecordNotFound):
			// An absent target is terminal too. A delayed create of this ID
			// cannot run after we confirm its absence to the caller.
			outcome = QRAbsent
		default:
			return err
		}
		return tx.Create(&instance_model.QRCommand{
			InstanceID: command.InstanceID, OperationID: command.OperationID, Action: "delete",
			ClientName: command.ClientName, Fingerprint: command.Fingerprint, Outcome: outcome,
		}).Error
	})
	if err != nil {
		return "", nil, err
	}
	return outcome, removed, nil
}
