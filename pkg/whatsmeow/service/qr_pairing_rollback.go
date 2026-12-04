package whatsmeow_service

import (
	"context"
	"errors"
	"strings"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"go.mau.fi/whatsmeow/types"
	"gorm.io/gorm"
)

type receiptRollback struct {
	id, owner string
	proof     qrauth.PairingAttempt
	devices   *qrauth.DeviceStore
}

func (w *whatsmeowService) finishReceiptRollback(ctx context.Context, cleanup *receiptRollback) error {
	proof := cleanup.proof
	checkpoint := instance_model.QRPairingCheckpoint{
		AttemptID: proof.ID.String(), AuthStoreID: &proof.StoreID,
		AuthGeneration: &proof.Generation, CredentialFingerprint: proof.Fingerprint,
	}
	jid := proof.JID.String()
	err := w.instanceRepository.RememberQRPairingRollback(ctx, cleanup.id, cleanup.owner, jid, checkpoint)
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	// A reservation that never reached the writing phase can be cleared by
	// the repository without ever authorizing an auth-store write.
	return w.instanceRepository.ResolveQRPairingReservation(ctx, cleanup.id, cleanup.owner, jid, checkpoint.AttemptID,
		func(writeCtx context.Context, current instance_model.QRPairingCheckpoint) (bool, error) {
			expected, err := pairingAttempt(proof.JID, current)
			if err != nil || expected != proof || !current.RollbackKnown {
				return false, instance_repository.ErrQRPairingCredentialUncertain
			}
			return false, abandonReceipt(writeCtx, cleanup.devices, proof)
		})
}

func abandonReceipt(ctx context.Context, devices qrReceiptReader, proof qrauth.PairingAttempt) error {
	if err := devices.AbandonPairing(ctx, proof); err != nil {
		return err
	}
	return instance_repository.ErrQRPairingAbandoned
}

// ResumeQRPairingRollbacks runs independently of a socket lifecycle. Only
// attempts with a definite local result are enqueued.
func (w *whatsmeowService) ResumeQRPairingRollbacks(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	restored := false
	for {
		if !restored && ctx.Err() == nil {
			scanCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			restored = w.restoreReceiptRollbacks(scanCtx) == nil
			cancel()
		}
		w.retryReceiptRollbacks(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (w *whatsmeowService) restoreReceiptRollbacks(ctx context.Context) error {
	owner := w.config.ClientName
	if strings.TrimSpace(owner) == "" {
		return nil
	}
	instances, err := w.instanceRepository.ListQRPairingRollbacks(ctx, owner)
	if err != nil || len(instances) == 0 {
		return err
	}
	devices, err := w.openCredentialStore(ctx, true)
	if err != nil {
		return err
	}
	for _, instance := range instances {
		w.enqueueRememberedRollback(&instance, devices)
	}
	return nil
}

func (w *whatsmeowService) enqueueRememberedRollback(instance *instance_model.Instance, devices *qrauth.DeviceStore) {
	checkpoint := instance.PendingPairingCheckpoint
	if instance.ClientName != w.config.ClientName || instance.PendingPairingJID == nil || checkpoint == nil || !checkpoint.RollbackKnown {
		return
	}
	jid, err := types.ParseJID(*instance.PendingPairingJID)
	if err != nil {
		return
	}
	proof, err := pairingAttempt(jid, *checkpoint)
	if err == nil {
		w.receiptRollbacks.LoadOrStore(proof.ID, &receiptRollback{id: instance.Id, owner: instance.ClientName, proof: proof, devices: devices})
	}
}

func (w *whatsmeowService) retryReceiptRollbacks(ctx context.Context) {
	w.receiptRollbacks.Range(func(key, value any) bool {
		if ctx.Err() != nil {
			return false
		}
		attemptCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		cleanup := value.(*receiptRollback)
		err := w.finishReceiptRollback(attemptCtx, cleanup)
		cancel()
		if err == nil || errors.Is(err, gorm.ErrRecordNotFound) {
			w.receiptRollbacks.CompareAndDelete(key, cleanup)
		}
		return true
	})
}
