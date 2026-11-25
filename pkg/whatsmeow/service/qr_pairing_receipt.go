package whatsmeow_service

import (
	"context"
	"errors"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"github.com/google/uuid"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
)

type qrReceiptReader interface {
	RecoverPairing(context.Context, qrauth.PairingAttempt) (*store.Device, error)
}

func pairingAttempt(jid types.JID, checkpoint instance_model.QRPairingCheckpoint) (qrauth.PairingAttempt, error) {
	attemptID, err := uuid.Parse(checkpoint.AttemptID)
	if err != nil || attemptID == uuid.Nil || checkpoint.AuthStoreID == nil ||
		checkpoint.AuthGeneration == nil || checkpoint.CredentialFingerprint == "" {
		return qrauth.PairingAttempt{}, ErrQRPairingPending
	}
	return qrauth.PairingAttempt{
		ID:          attemptID,
		Identity:    qrauth.Identity{StoreID: *checkpoint.AuthStoreID, Generation: *checkpoint.AuthGeneration},
		JID:         jid,
		Fingerprint: checkpoint.CredentialFingerprint,
	}, nil
}

func (w *whatsmeowService) guardReceiptDeviceSave(run *clientRun, id, owner string, devices *qrauth.DeviceStore, identity qrauth.Identity) func(context.Context, *store.Device) error {
	saved := false // Protected by pairingWrite.
	return func(ctx context.Context, device *store.Device) error {
		run.pairingWrite.Lock()
		defer run.pairingWrite.Unlock()
		if err := run.ctx.Err(); err != nil {
			return err
		}
		if saved {
			return devices.PutDevice(ctx, device)
		}
		pending := run.pendingPairing.Load()
		if pending == nil || pending.jid != device.GetJID().String() {
			return ErrQRPairingPending
		}
		checkpoint := instance_model.QRPairingCheckpoint{
			AttemptID: pending.attemptID, CredentialFingerprint: qrauth.Fingerprint(device),
			AuthStoreID: &identity.StoreID, AuthGeneration: &identity.Generation,
		}
		attempt, err := pairingAttempt(device.GetJID(), checkpoint)
		if err != nil {
			return err
		}
		saveCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(run.ctx, cancel)
		defer stop()
		if err := w.instanceRepository.BeginQRPairingReceipt(saveCtx, id, owner, pending.jid, checkpoint,
			func(reserveCtx context.Context) error { return devices.ReservePairing(reserveCtx, attempt) }); err != nil {
			return err
		}
		var rejected error
		err = w.instanceRepository.ResolveQRPairingReservation(saveCtx, id, owner, pending.jid, pending.attemptID,
			func(writeCtx context.Context, current instance_model.QRPairingCheckpoint) (bool, error) {
				expected, err := pairingAttempt(device.GetJID(), current)
				if err != nil || current.Phase != instance_model.QRPairingWriting || expected != attempt {
					return false, instance_repository.ErrQRPairingCredentialUncertain
				}
				err = devices.SavePairing(writeCtx, attempt, device)
				if errors.Is(err, qrauth.ErrPairingRolledBack) {
					if abandonErr := devices.AbandonPairing(writeCtx, attempt); abandonErr != nil {
						return false, errors.Join(err, abandonErr)
					}
					rejected = err
					return false, instance_repository.ErrQRPairingAbandoned
				}
				return err == nil, err
			})
		if rejected != nil {
			return errors.Join(rejected, err)
		}
		saved = err == nil
		return err
	}
}

func (w *whatsmeowService) authorizeReceiptStore(ctx context.Context, devices *qrauth.DeviceStore) (qrauth.Identity, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	identity, err := devices.Identity(ctx)
	if err != nil {
		return qrauth.Identity{}, err
	}
	err = w.instanceRepository.CheckQRAuthStore(ctx, identity.StoreID, identity.Generation)
	return identity, err
}

func (w *whatsmeowService) restoreReceiptDevice(ctx context.Context, devices *qrauth.DeviceStore, instance *instance_model.Instance) (*store.Device, error) {
	if instance.QRAuthStoreID == nil || instance.QRAuthGeneration == nil || instance.QRCredentialFingerprint == nil {
		return nil, ErrQRPairingPending
	}
	jid, err := types.ParseJID(instance.Jid)
	if err != nil || jid.User == "" || jid.Device == 0 {
		return nil, ErrQRPairingPending
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	identity := qrauth.Identity{StoreID: *instance.QRAuthStoreID, Generation: *instance.QRAuthGeneration}
	var device *store.Device
	err = w.instanceRepository.WithQRAuthStore(ctx, identity.StoreID, identity.Generation, func() error {
		var err error
		device, err = devices.RecoverPromotedDevice(ctx, identity, jid, *instance.QRCredentialFingerprint)
		return err
	})
	if err != nil {
		return nil, err
	}
	return device, nil
}
