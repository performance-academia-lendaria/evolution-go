package whatsmeow_service

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"github.com/google/uuid"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"gorm.io/gorm"
)

type qrReceiptReader interface {
	RecoverPairing(context.Context, qrauth.PairingAttempt) (*store.Device, error)
	AbandonPairing(context.Context, qrauth.PairingAttempt) error
}

type savedPairingIdentity struct {
	store.IdentityStore
	address string
	key     [32]byte
	called  atomic.Bool
}

func (s *savedPairingIdentity) PutIdentity(ctx context.Context, address string, key [32]byte) error {
	// The SDK repeats this exact write before sending the pairing response.
	// SavePairing has already committed it together with the device and receipt.
	if address == s.address && key == s.key && s.called.CompareAndSwap(false, true) {
		return nil
	}
	return s.IdentityStore.PutIdentity(ctx, address, key)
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
	return w.guardPairingDeviceSave(run, id, owner, devices, identity, false)
}

func (w *whatsmeowService) guardPairingDeviceSave(run *clientRun, id, owner string, devices *qrauth.DeviceStore, identity qrauth.Identity, legacy bool) func(context.Context, *store.Device) error {
	var verified *qrauth.PairingAttempt // Protected by pairingWrite.
	writeMayHaveCommitted := false
	return func(ctx context.Context, device *store.Device) error {
		run.pairingWrite.Lock()
		defer run.pairingWrite.Unlock()
		if err := run.ctx.Err(); err != nil {
			return err
		}
		saveCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(run.ctx, cancel)
		defer stop()
		if verified != nil {
			if legacy {
				return devices.UpdatePairedDevice(saveCtx, *verified, device)
			}
			return w.updateReceiptDevice(saveCtx, devices, *verified, device)
		}
		pending := run.pendingPairing.Load()
		if pending == nil || pending.jid != device.GetJID().String() {
			return ErrQRPairingPending
		}
		checkpoint := instance_model.QRPairingCheckpoint{
			AttemptID: pending.attemptID, CredentialFingerprint: qrauth.Fingerprint(device),
			AuthStoreID: &identity.StoreID, AuthGeneration: &identity.Generation, LegacyWrite: legacy,
		}
		attempt, err := pairingAttempt(device.GetJID(), checkpoint)
		if err != nil {
			return err
		}
		resolve := func(resolveCtx context.Context, write func(context.Context) (bool, error)) error {
			return w.instanceRepository.ResolveQRPairingReservation(resolveCtx, id, owner, pending.jid, pending.attemptID,
				func(writeCtx context.Context, current instance_model.QRPairingCheckpoint) (bool, error) {
					expected, err := pairingAttempt(device.GetJID(), current)
					if err != nil || current.Phase != instance_model.QRPairingWriting || current.RollbackKnown || expected != attempt || current.LegacyWrite != legacy {
						return false, instance_repository.ErrQRPairingCredentialUncertain
					}
					return write(writeCtx)
				})
		}
		var committed bool
		err = w.instanceRepository.BeginQRPairingReceipt(saveCtx, id, owner, pending.jid, checkpoint,
			func(reserveCtx context.Context) error { return devices.ReservePairing(reserveCtx, attempt) })
		if err == nil {
			err = resolve(saveCtx, func(writeCtx context.Context) (bool, error) {
				err := devices.SavePairing(writeCtx, attempt, device)
				if !errors.Is(err, qrauth.ErrPairingRolledBack) {
					writeMayHaveCommitted = true
				}
				committed = err == nil
				return committed, err
			})
		}
		if !committed && errors.Is(err, qrauth.ErrPairingCommitUncertain) {
			proofCtx, cancelProof := context.WithTimeout(run.ctx, 2*time.Second)
			verify := func() error {
				_, err := devices.RecoverPairing(proofCtx, attempt)
				return err
			}
			var proofErr error
			if legacy {
				proofErr = verify()
			} else {
				proofErr = w.instanceRepository.WithQRAuthStore(proofCtx, attempt.StoreID, attempt.Generation, verify)
			}
			cancelProof()
			committed = proofErr == nil
			err = errors.Join(err, proofErr)
		}
		if committed {
			// Let the SDK acknowledge the pair. The event handler verifies
			// the receipt again before publishing the instance as connected.
			verified = &attempt
			if session := run.receiptSession; session != nil {
				session.mu.Lock()
				session.savedPairing = verified
				session.mu.Unlock()
			}
			address, key, err := qrauth.PairingSignalIdentity(device)
			if err != nil {
				return err
			}
			device.Identities = &savedPairingIdentity{IdentityStore: device.Identities, address: address, key: key}
			if run.receiptSession != nil {
				device.AppState = receiptAppStateStore{AppStateStore: device.AppState, run: run}
			}
			return nil
		}
		if !writeMayHaveCommitted {
			cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
			cleanup := &receiptRollback{id: id, owner: owner, proof: attempt, devices: devices}
			cleanupErr := w.finishReceiptRollback(cleanupCtx, cleanup)
			if cleanupErr != nil && !errors.Is(cleanupErr, gorm.ErrRecordNotFound) {
				w.receiptRollbacks.Store(attempt.ID, cleanup)
			}
			err = errors.Join(err, cleanupErr)
		}
		if err == nil {
			return ErrQRPairingPending
		}
		return err
	}
}

func (w *whatsmeowService) updateReceiptDevice(ctx context.Context, devices *qrauth.DeviceStore, proof qrauth.PairingAttempt, device *store.Device) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return w.instanceRepository.WithQRAuthStore(ctx, proof.StoreID, proof.Generation, func() error {
		return devices.UpdatePairedDevice(ctx, proof, device)
	})
}

func (w *whatsmeowService) guardRecoveredDeviceSave(run *clientRun, devices *qrauth.DeviceStore, proof qrauth.PairingAttempt) func(context.Context, *store.Device) error {
	return func(ctx context.Context, device *store.Device) error {
		run.pairingWrite.Lock()
		defer run.pairingWrite.Unlock()
		if err := run.ctx.Err(); err != nil {
			return err
		}
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(run.ctx, cancel)
		defer stop()
		return w.updateReceiptDevice(ctx, devices, proof, device)
	}
}

func (w *whatsmeowService) authorizeReceiptStore(ctx context.Context, devices *qrauth.DeviceStore) (qrauth.Identity, error) {
	if strings.TrimSpace(w.config.ClientName) == "" {
		return qrauth.Identity{}, ErrQRPairingPending
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	identity, err := devices.Identity(ctx)
	if err != nil {
		return qrauth.Identity{}, err
	}
	// Require the inbox before a new pairing. A previously saved session
	// still reconnects if the history migration has not run yet.
	if err := devices.HistoryQueueReady(ctx); err != nil {
		return qrauth.Identity{}, err
	}
	if err := w.instanceRepository.CheckQRHistoryRevocations(ctx); err != nil {
		return qrauth.Identity{}, err
	}
	err = w.instanceRepository.CheckQRAuthStore(ctx, identity.StoreID, identity.Generation)
	return identity, err
}

func (w *whatsmeowService) restoreReceiptDevice(ctx context.Context, devices *qrauth.DeviceStore, instance *instance_model.Instance, qualify func(*instance_model.Instance) error) (*store.Device, error) {
	if strings.TrimSpace(w.config.ClientName) == "" || instance.ClientName != w.config.ClientName ||
		instance.QRAuthStoreID == nil || instance.QRAuthGeneration == nil || instance.QRCredentialFingerprint == nil {
		return nil, ErrQRPairingPending
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var device *store.Device
	err := w.instanceRepository.WithQRPromotedDevice(ctx, instance, func(current *instance_model.Instance) error {
		if qualify != nil {
			if err := qualify(current); err != nil {
				return err
			}
		}
		var err error
		device, err = recoverPromotedQRDevice(ctx, devices, current)
		return err
	})
	if err != nil {
		return nil, err
	}
	return device, nil
}

// Read the exact credential and its durable logout fence while the caller
// still holds the promoted assignment in the instance database.
func recoverPromotedQRDevice(ctx context.Context, devices *qrauth.DeviceStore, instance *instance_model.Instance) (*store.Device, error) {
	if instance.QRAuthStoreID == nil || instance.QRAuthGeneration == nil || instance.QRCredentialFingerprint == nil {
		return nil, ErrQRPairingPending
	}
	jid, err := types.ParseJID(instance.Jid)
	if err != nil || jid.User == "" || jid.Device == 0 {
		return nil, ErrQRPairingPending
	}
	id, err := uuid.Parse(instance.Id)
	if err != nil {
		return nil, err
	}
	proof := qrauth.PairingAttempt{
		Identity: qrauth.Identity{StoreID: *instance.QRAuthStoreID, Generation: *instance.QRAuthGeneration},
		JID:      jid, Fingerprint: *instance.QRCredentialFingerprint,
	}
	return devices.RecoverPromotedDevice(ctx, id, proof)
}
