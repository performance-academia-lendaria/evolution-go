package whatsmeow_service

import (
	"context"
	"errors"
	"sync/atomic"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"gorm.io/gorm"
)

type qrPairingDeviceStore interface {
	GetDevice(context.Context, types.JID) (*store.Device, error)
}

func loadQRPairingDevice(ctx context.Context, instance *instance_model.Instance, owner string, devices qrPairingDeviceStore) (*store.Device, error) {
	if instance.ClientName != owner {
		return nil, gorm.ErrRecordNotFound
	}
	jid, err := types.ParseJID(*instance.PendingPairingJID)
	if err != nil || jid.User == "" || jid.Device == 0 {
		return nil, errors.New("invalid pending companion device")
	}
	device, err := devices.GetDevice(ctx, jid)
	if err != nil {
		return nil, err
	}
	if device == nil {
		// Absence can also mean that this host's auth store was replaced.
		// Only a result from the original ceremony can safely clear it.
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
	savedJID := jid.String()
	if err := w.instanceRepository.ReserveQRPairing(run.ctx, id, owner, staleJID, savedJID); err != nil {
		w.loggerWrapper.GetLogger(id).LogWarn("[%s] Could not reserve pending device pairing", id)
		return false
	}
	run.pendingPairing.Store(&savedJID)
	run.pairingCommit.Store(true)
	return true
}

func (mycli *MyClient) pendingQRPairing() *string {
	if mycli.run == nil {
		return nil
	}
	return mycli.run.pendingPairing.Load()
}

func (mycli *MyClient) handleQRPairingError(event *events.PairError) {
	pending := mycli.pendingQRPairing()
	if pending == nil || *pending != event.ID.String() || errors.Is(event.Error, whatsmeow.ErrPairRejectedLocally) {
		return
	}
	defer mycli.run.pairingCommit.Store(false)
	ctx, cancel := context.WithTimeout(mycli.run.ctx, 2*time.Second)
	defer cancel()
	device, err := mycli.qrPairingStore.GetDevice(ctx, event.ID)
	if err != nil {
		return
	}
	if device != nil {
		if service, ok := mycli.service.(*whatsmeowService); ok {
			mycli.run.pairingCommit.Store(false)
			go service.reconnectClient(mycli.userID, mycli.WAClient)
		}
		return
	}
	// Only storage failures before sending the pairing confirmation can be
	// released here. Keep any saved credential for an authenticated retry.
	var storeError *whatsmeow.PairDatabaseError
	if !errors.As(event.Error, &storeError) {
		return
	}
	if err := mycli.instanceRepository.ReleaseQRPairing(ctx, mycli.userID, mycli.qrPairingOwner, *pending); err == nil {
		mycli.run.pendingPairing.CompareAndSwap(pending, nil)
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
		return mycli.instanceRepository.UpdatePairing(context.Background(), mycli.userID, jid)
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
	err := mycli.instanceRepository.UpdatePairing(mycli.run.ctx, mycli.userID, jid)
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
				mycli.handleEvent(event, jid)
				return
			}
			if terminalQRPairingError(err) {
				return
			}
		}
	}
}
