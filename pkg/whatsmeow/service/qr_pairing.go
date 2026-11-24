package whatsmeow_service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"sync/atomic"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	"github.com/google/uuid"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"gorm.io/gorm"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

type qrPairingDeviceStore interface {
	GetDevice(context.Context, types.JID) (*store.Device, error)
}

type pendingQRPairing struct {
	jid       string
	attemptID string
}

func loadQRPairingDevice(ctx context.Context, repo instance_repository.InstanceRepository, instance *instance_model.Instance, owner string, devices qrPairingDeviceStore) (*store.Device, error) {
	if instance.ClientName != owner {
		return nil, gorm.ErrRecordNotFound
	}
	jid, err := types.ParseJID(*instance.PendingPairingJID)
	if err != nil || jid.User == "" || jid.Device == 0 {
		return nil, errors.New("invalid pending companion device")
	}
	if checkpoint := instance.PendingPairingCheckpoint; checkpoint != nil {
		var device *store.Device
		err := repo.ResolveQRPairingReservation(ctx, instance.Id, owner, jid.String(), checkpoint.AttemptID,
			func(checkCtx context.Context, current instance_model.QRPairingCheckpoint) (bool, error) {
				var err error
				device, err = devices.GetDevice(checkCtx, jid)
				if err == nil && device != nil && current.Phase != instance_model.QRPairingReserved &&
					(current.CredentialFingerprint == "" || deviceFingerprint(device) != current.CredentialFingerprint) {
					return false, instance_repository.ErrQRPairingCredentialUncertain
				}
				return device != nil, err
			})
		if errors.Is(err, instance_repository.ErrQRPairingCredentialUncertain) {
			return nil, ErrQRPairingPending
		}
		return device, err
	}
	device, err := devices.GetDevice(ctx, jid)
	if err != nil {
		return nil, err
	}
	if device == nil {
		// The original worker may already have contacted WhatsApp.
		return nil, ErrQRPairingPending
	}
	return device, nil
}

func (w *whatsmeowService) reserveQRPairing(run *clientRun, id, owner, staleJID string, jid types.JID) bool {
	run.pairingGate.Lock()
	defer run.pairingGate.Unlock()
	if run.writes.fence.Load() != nil || run.ctx.Err() != nil || run.pendingPairing.Load() != nil ||
		owner != w.config.ClientName || jid.User == "" || jid.Device == 0 {
		return false
	}
	pending := &pendingQRPairing{jid: jid.String(), attemptID: uuid.NewString()}
	if err := w.instanceRepository.ReserveQRPairing(run.ctx, id, owner, staleJID, pending.jid, pending.attemptID); err != nil {
		w.loggerWrapper.GetLogger(id).LogWarn("[%s] Could not reserve pending device pairing", id)
		return false
	}
	run.pendingPairing.Store(pending)
	run.pairingCommit.Store(true)
	return true
}

func (mycli *MyClient) pendingQRPairing() *pendingQRPairing {
	if mycli.run == nil {
		return nil
	}
	return mycli.run.pendingPairing.Load()
}

func deviceFingerprint(device *store.Device) string {
	if device == nil || device.NoiseKey == nil || device.NoiseKey.Pub == nil {
		return ""
	}
	hash := sha256.Sum256(device.NoiseKey.Pub[:])
	return hex.EncodeToString(hash[:])
}

// A rejected PostgreSQL statement is atomic. Connection failures and
// client-side deadlines carry no such proof.
func postgresCredentialWriteRejected(err error) bool {
	var postgresError interface{ SQLState() string }
	if errors.As(err, &postgresError) {
		state := postgresError.SQLState()
		return state == "25006" || strings.HasPrefix(state, "23") || strings.HasPrefix(state, "42")
	}
	return false
}

func canCheckSQLiteCredentialWrite(err error) bool {
	var sqliteError *sqlite.Error
	if errors.As(err, &sqliteError) {
		switch sqliteError.Code() & 0xff {
		case sqlite3.SQLITE_AUTH, sqlite3.SQLITE_PERM, sqlite3.SQLITE_CONSTRAINT, sqlite3.SQLITE_READONLY:
			return true
		}
	}
	return false
}

func (w *whatsmeowService) guardFirstQRDeviceSave(run *clientRun, id, owner string, devices qrPairingDeviceStore, put func(context.Context, *store.Device) error) func(context.Context, *store.Device) error {
	saved := false // Protected by pairingWrite.
	writeMayHaveCommitted := false
	return func(ctx context.Context, device *store.Device) error {
		run.pairingWrite.Lock()
		defer run.pairingWrite.Unlock()
		if err := run.ctx.Err(); err != nil {
			return err
		}
		if saved {
			return put(ctx, device)
		}
		pending := run.pendingPairing.Load()
		if pending == nil || device.GetJID().String() != pending.jid {
			return ErrQRPairingPending
		}
		saveCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		stop := context.AfterFunc(run.ctx, cancel)
		defer stop()
		fingerprint := deviceFingerprint(device)
		if fingerprint == "" {
			return ErrQRPairingPending
		}
		jid := device.GetJID()
		checkCtx, cancelCheck := context.WithTimeout(saveCtx, 2*time.Second)
		existing, err := devices.GetDevice(checkCtx, jid)
		cancelCheck()
		if err != nil {
			return err
		}
		if existing != nil {
			return ErrQRPairingPending
		}
		defer func() {
			if !writeMayHaveCommitted {
				err := w.instanceRepository.ReleaseUnwrittenQRPairingCredential(context.WithoutCancel(saveCtx), id, owner, pending.jid, pending.attemptID, fingerprint)
				if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
					w.loggerWrapper.GetLogger(id).LogWarn("[%s] Could not release the pairing before the credential write", id)
				}
			}
		}()
		if err := w.instanceRepository.BeginQRPairingCredential(saveCtx, id, owner, pending.jid, pending.attemptID, fingerprint); err != nil {
			return err
		}
		err = w.instanceRepository.ResolveQRPairingReservation(saveCtx, id, owner, pending.jid, pending.attemptID,
			func(writeCtx context.Context, current instance_model.QRPairingCheckpoint) (bool, error) {
				if current.Phase != instance_model.QRPairingWriting || current.CredentialFingerprint != fingerprint {
					return false, instance_repository.ErrQRPairingCredentialUncertain
				}
				existing, err := devices.GetDevice(writeCtx, jid)
				if err != nil {
					return false, err
				}
				if existing != nil {
					return false, instance_repository.ErrQRPairingCredentialUncertain
				}
				if err := writeCtx.Err(); err != nil {
					return false, err
				}
				writeMayHaveCommitted = true
				if err := put(writeCtx, device); err != nil {
					if postgresCredentialWriteRejected(err) {
						writeMayHaveCommitted = false
					} else if canCheckSQLiteCredentialWrite(err) {
						// SQLite may retain an insert when a trigger reports
						// a constraint error. Verify the actual store first.
						persisted, readErr := devices.GetDevice(writeCtx, jid)
						writeMayHaveCommitted = readErr != nil || persisted != nil
					}
					return false, err
				}
				persisted, err := devices.GetDevice(writeCtx, jid)
				return deviceFingerprint(persisted) == fingerprint, err
			})
		saved = err == nil
		return err
	}
}

func (mycli *MyClient) handleQRPairingError(event *events.PairError) {
	pending := mycli.pendingQRPairing()
	if pending == nil || pending.jid != event.ID.String() || errors.Is(event.Error, whatsmeow.ErrPairRejectedLocally) {
		return
	}
	mycli.run.pairingCommit.Store(false)
	if service, ok := mycli.service.(*whatsmeowService); ok {
		go service.reconnectClient(mycli.userID, mycli.WAClient)
	}
}

func (mycli *MyClient) confirmQRPairing(jid string, event any) bool {
	if mycli.WAClient.Store.GetJID().String() != jid {
		return false
	}
	err := mycli.persistQRPairing(jid)
	if err == nil {
		return true
	}
	mycli.loggerWrapper.GetLogger(mycli.userID).LogWarn("[%s] Could not confirm saved device pairing", mycli.userID)
	if mycli.run != nil && !terminalQRPairingError(err) {
		retrying := &mycli.run.pairingRetry
		if _, ok := event.(*events.Connected); ok {
			retrying = &mycli.run.connectedRetry
		}
		if retrying.CompareAndSwap(false, true) {
			go mycli.retryQRPairingPersistence(jid, event, retrying)
		}
	}
	return false
}

func terminalQRPairingError(err error) bool {
	return errors.Is(err, gorm.ErrRecordNotFound) || errors.Is(err, instance_repository.ErrQRCommandConflict)
}

func (mycli *MyClient) hasConfirmedPairing(jid string) bool {
	if mycli.run == nil || mycli.run.ctx.Err() != nil {
		return false
	}
	saved := mycli.run.pairedJID.Load()
	return saved != nil && *saved == jid
}

func (mycli *MyClient) persistQRPairing(jid string) error {
	if mycli.run == nil {
		return mycli.instanceRepository.UpdatePairing(context.Background(), mycli.userID, jid, "")
	}
	mycli.run.pairingWrite.Lock()
	defer mycli.run.pairingWrite.Unlock()
	if err := mycli.run.ctx.Err(); err != nil {
		return err
	}
	if mycli.hasConfirmedPairing(jid) {
		return nil
	}
	mycli.run.pairingWriteJID = jid
	var attemptID string
	if pending := mycli.pendingQRPairing(); pending != nil && pending.jid == jid {
		attemptID = pending.attemptID
	}
	err := mycli.instanceRepository.UpdatePairing(mycli.run.ctx, mycli.userID, jid, attemptID)
	if err == nil {
		mycli.run.pairedJID.Store(&jid)
		mycli.run.pairingSaved.Store(true)
		mycli.run.pendingPairing.Store(nil)
	}
	if err == nil || terminalQRPairingError(err) {
		mycli.run.pairingCommit.Store(false)
	}
	return err
}

func (mycli *MyClient) retryQRPairingPersistence(jid string, event any, retrying *atomic.Bool) {
	defer retrying.Store(false)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-mycli.run.ctx.Done():
			return
		case <-ticker.C:
			err := mycli.persistQRPairing(jid)
			if err == nil {
				if _, connected := event.(*events.Connected); connected && !mycli.WAClient.IsLoggedIn() {
					return
				}
				mycli.handleEvent(event, jid)
				return
			}
			if terminalQRPairingError(err) {
				return
			}
		}
	}
}
