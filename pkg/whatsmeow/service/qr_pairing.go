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

func loadQRPairingDevice(ctx context.Context, repo instance_repository.InstanceRepository, instance *instance_model.Instance, owner string, devices qrPairingDeviceStore) (*store.Device, *qrauth.PairingAttempt, error) {
	if instance.ClientName != owner {
		return nil, nil, gorm.ErrRecordNotFound
	}
	jid, err := types.ParseJID(*instance.PendingPairingJID)
	if err != nil || jid.User == "" || jid.Device == 0 {
		return nil, nil, errors.New("invalid pending companion device")
	}
	if checkpoint := instance.PendingPairingCheckpoint; checkpoint != nil {
		var device *store.Device
		var proof *qrauth.PairingAttempt
		err := repo.ResolveQRPairingReservation(ctx, instance.Id, owner, jid.String(), checkpoint.AttemptID,
			func(checkCtx context.Context, current instance_model.QRPairingCheckpoint) (bool, error) {
				if current.HasQRAuthProof() {
					reader, ok := devices.(qrReceiptReader)
					if !ok {
						return false, ErrQRPairingPending
					}
					attempt, err := pairingAttempt(jid, current)
					if err != nil {
						return false, err
					}
					if current.RollbackKnown {
						return false, abandonReceipt(checkCtx, reader, attempt)
					}
					device, err = reader.RecoverPairing(checkCtx, attempt)
					if errors.Is(err, qrauth.ErrPairingAbandoned) {
						return false, instance_repository.ErrQRPairingAbandoned
					}
					if current.LegacyWrite && current.Phase == instance_model.QRPairingWriting && errors.Is(err, qrauth.ErrPairingProof) {
						// The auth store only abandons an exact, unattached reservation.
						// Its durable tombstone fences any writer that still tries to save it.
						return false, abandonReceipt(checkCtx, reader, attempt)
					}
					if err == nil && device != nil && !current.LegacyWrite {
						proof = &attempt
					}
					return device != nil, err
				}
				var err error
				device, err = devices.GetDevice(checkCtx, jid)
				if err == nil && device != nil && current.Phase != instance_model.QRPairingReserved &&
					(current.CredentialFingerprint == "" || qrauth.Fingerprint(device) != current.CredentialFingerprint) {
					return false, instance_repository.ErrQRPairingCredentialUncertain
				}
				return device != nil, err
			})
		if errors.Is(err, instance_repository.ErrQRPairingCredentialUncertain) || errors.Is(err, qrauth.ErrPairingProof) {
			return nil, nil, ErrQRPairingPending
		}
		return device, proof, err
	}
	device, err := devices.GetDevice(ctx, jid)
	if err != nil {
		return nil, nil, err
	}
	if device == nil {
		// The original worker may already have contacted WhatsApp.
		return nil, nil, ErrQRPairingPending
	}
	return device, nil, nil
}

func (w *whatsmeowService) reserveQRPairing(run *clientRun, id, owner, staleJID string, jid types.JID) bool {
	run.pairingGate.Lock()
	defer run.pairingGate.Unlock()
	if run.writes.fence.Load() != nil || run.ctx.Err() != nil || run.pendingPairing.Load() != nil ||
		run.qrEnding.Load() || owner != w.config.ClientName || jid.User == "" || jid.Device == 0 {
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

// A structured error permits checking whether the credential is absent.
// A transport error cannot establish when the server finished the write.
func canCheckRejectedCredentialWrite(err error) bool {
	var postgresError interface{ SQLState() string }
	if errors.As(err, &postgresError) {
		state := postgresError.SQLState()
		return strings.HasPrefix(state, "23") || strings.HasPrefix(state, "42")
	}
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
		fingerprint := qrauth.Fingerprint(device)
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
				if current.HasQRAuthProof() || current.Phase != instance_model.QRPairingWriting || current.CredentialFingerprint != fingerprint {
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
					if canCheckRejectedCredentialWrite(err) {
						// A driver retry can mask a lost PostgreSQL response.
						// SQLite can report an error after retaining the row.
						persisted, readErr := devices.GetDevice(writeCtx, jid)
						writeMayHaveCommitted = readErr != nil || persisted != nil
					}
					return false, err
				}
				persisted, err := devices.GetDevice(writeCtx, jid)
				return qrauth.Fingerprint(persisted) == fingerprint, err
			})
		saved = err == nil
		return err
	}
}

func (mycli *MyClient) handleQRPairingError(event *events.PairError) {
	if errors.Is(event.Error, whatsmeow.ErrPairRejectedLocally) {
		if run := mycli.run; run != nil {
			run.pairingGate.Lock()
			defer run.pairingGate.Unlock()
			if run.ctx.Err() == nil && run.pendingPairing.Load() == nil && run.pairedJID.Load() == nil && !run.pairingCommit.Load() {
				// The SDK disconnected without posting a Disconnected event.
				if mycli.passkeyCeremony != nil {
					mycli.passkeyCeremony.Clear(mycli.userID)
				}
				run.cancel()
			}
		}
		return
	}
	pending := mycli.pendingQRPairing()
	if pending == nil || pending.jid != event.ID.String() {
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
	err := mycli.persistPairingEvent(jid, event)
	if err == nil {
		return true
	}
	mycli.loggerWrapper.GetLogger(mycli.userID).LogWarn("[%s] Could not confirm saved device pairing", mycli.userID)
	if mycli.run != nil && mycli.terminalPairingConfirmation(err) {
		mycli.retireFailedReceiptSession()
	} else if mycli.run != nil {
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

func (mycli *MyClient) persistPairingEvent(jid string, event any) error {
	if _, connected := event.(*events.Connected); connected && mycli.run != nil && mycli.run.receiptSession != nil {
		return mycli.persistReceiptSession(jid)
	}
	return mycli.persistQRPairing(jid)
}

func terminalQRPairingError(err error) bool {
	return errors.Is(err, gorm.ErrRecordNotFound) || errors.Is(err, instance_repository.ErrQRCommandConflict) ||
		errors.Is(err, instance_repository.ErrQRHistoryRevoked) || errors.Is(err, qrauth.ErrHistoryRevoked)
}

func (mycli *MyClient) terminalPairingConfirmation(err error) bool {
	session := mycli.run.receiptSession
	return terminalQRPairingError(err) ||
		(session != nil && session.restored != nil && session.restored.ID == uuid.Nil && errors.Is(err, qrauth.ErrPairingProof))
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
		return mycli.instanceRepository.UpdatePairing(context.Background(), mycli.userID, jid, "", nil)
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
	ctx, cancel := context.WithTimeout(mycli.run.ctx, 4*time.Second)
	defer cancel()
	err := mycli.instanceRepository.UpdatePairing(ctx, mycli.userID, jid, attemptID,
		func(verifyCtx context.Context, checkpoint instance_model.QRPairingCheckpoint) error {
			if mycli.run.pairingDevices == nil || mycli.WAClient == nil || mycli.WAClient.Store == nil {
				return ErrQRPairingPending
			}
			attempt, err := pairingAttempt(mycli.WAClient.Store.GetJID(), checkpoint)
			if err != nil {
				return err
			}
			if attempt.JID.String() != jid || attempt.Fingerprint != qrauth.Fingerprint(mycli.WAClient.Store) {
				return ErrQRPairingPending
			}
			_, err = mycli.run.pairingDevices.RecoverPairing(verifyCtx, attempt)
			return err
		})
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
			connected, isConnectedEvent := event.(*events.Connected)
			if isConnectedEvent && mycli.run.receiptSession != nil && !mycli.WAClient.IsLoggedIn() {
				return
			}
			err := mycli.persistPairingEvent(jid, event)
			if err == nil {
				if isConnectedEvent && !mycli.WAClient.IsLoggedIn() {
					return
				}
				if isConnectedEvent && mycli.run.receiptSession != nil {
					mycli.openReceiptSession(connected, jid)
				} else {
					mycli.handleEvent(event, jid)
				}
				return
			}
			if mycli.terminalPairingConfirmation(err) {
				mycli.retireFailedReceiptSession()
				return
			}
		}
	}
}

func (mycli *MyClient) retireFailedReceiptSession() {
	if mycli.run.receiptAwaiting.Load() {
		mycli.run.cancel()
	}
}
