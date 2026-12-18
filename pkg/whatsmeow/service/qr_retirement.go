package whatsmeow_service

import (
	"context"
	"errors"
	"sync"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types/events"
	"gorm.io/gorm"
)

const qrStateWriteTimeout = 2 * time.Second

func (run *clientRun) awaitRetirement() error {
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-run.stopped:
		return nil
	case <-timer.C:
		return ErrQRPairingPending
	}
}

type qrRemovalFence struct {
	done    chan struct{}
	retired bool // read only after done closes
}

func (mycli *MyClient) waitForQRRemoval() bool {
	if mycli.run == nil || mycli.run.writes == nil {
		return true
	}
	fence := mycli.run.writes.fence.Load()
	if fence == nil {
		return true
	}
	select {
	case <-fence.done:
		return !fence.retired
	case <-mycli.run.ctx.Done():
		return false
	}
}

// Keep event routing settings independent from the instance state that the
// socket handlers update. Writers publish a fresh, immutable snapshot.
func webhookDeliverySettings(instance *instance_model.Instance) *instance_model.Instance {
	return &instance_model.Instance{
		Id: instance.Id, Token: instance.Token, Webhook: instance.Webhook, Events: instance.Events,
		RabbitmqEnable: instance.RabbitmqEnable, NatsEnable: instance.NatsEnable, WebSocketEnable: instance.WebSocketEnable,
	}
}

func (mycli *MyClient) webhookDeliveryInstance() *instance_model.Instance {
	if settings := mycli.deliverySettings.Load(); settings != nil {
		return settings
	}
	return mycli.Instance
}

func (mycli *MyClient) callQRGuardedWebhook(queue string, data []byte) {
	if mycli.waitForQRRemoval() {
		mycli.service.CallWebhook(mycli.webhookDeliveryInstance(), queue, data)
	}
}

func (mycli *MyClient) dispatchReceiptLogoutFallback(queue string, data []byte) bool {
	accepted := make(chan bool)
	go func() {
		if mycli.run.ctx.Err() != nil || !mycli.waitForQRRemoval() || mycli.run.ctx.Err() != nil {
			accepted <- false
			return
		}
		// Once admitted, the legacy publishers own this attempt. The
		// socket can retire without cancelling their handoff.
		if mycli.config.AmqpGlobalEnabled || mycli.config.NatsGlobalEnabled {
			go mycli.service.SendToGlobalQueues("LoggedOut", data, mycli.userID)
		}
		accepted <- true
		mycli.service.CallWebhook(mycli.webhookDeliveryInstance(), queue, data)
	}()
	return <-accepted
}

func (mycli *MyClient) claimQRExpiry() bool {
	run := mycli.run
	if run != nil {
		run.pairingGate.Lock()
		defer run.pairingGate.Unlock()
		if run.ctx.Err() != nil || run.pendingPairing.Load() != nil || run.pairingCommit.Load() || run.pairedJID.Load() != nil {
			return false
		}
	}
	if mycli.WAClient != nil && mycli.WAClient.Store != nil && !mycli.WAClient.Store.GetJID().IsEmpty() {
		return false
	}
	if mycli.passkeyCeremony != nil && mycli.passkeyCeremony.HasActiveByInstance(mycli.userID) {
		return false
	}
	return run == nil || run.qrEnding.CompareAndSwap(false, true)
}

func (mycli *MyClient) updateCurrentQR(code string) error {
	if mycli.run != nil {
		mycli.run.pairingGate.Lock()
		defer mycli.run.pairingGate.Unlock()
		if mycli.run.ctx.Err() != nil || mycli.pendingQRPairing() != nil {
			return nil
		}
		ctx, cancel := context.WithTimeout(mycli.run.ctx, qrStateWriteTimeout)
		defer cancel()
		return mycli.instanceRepository.UpdateQrcodeContext(ctx, mycli.userID, code)
	}
	return mycli.instanceRepository.UpdateQrcode(mycli.userID, code)
}

func (w *whatsmeowService) lockQRInstance(ctx context.Context, id string) error {
	for !w.lifecycles.TryLock(id) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	if err := ctx.Err(); err != nil {
		w.lifecycles.Unlock(id)
		return err
	}
	return nil
}

func (w *whatsmeowService) WithQRInstanceLifecycle(ctx context.Context, id string, run func() error) error {
	if err := w.lockQRInstance(ctx, id); err != nil {
		return err
	}
	defer w.lifecycles.Unlock(id)
	return run()
}

func (w *whatsmeowService) LogoutClient(ctx context.Context, id string, client *whatsmeow.Client) error {
	return w.withLegacyQRLogout(ctx, id, client, client.Logout)
}

func (w *whatsmeowService) ResetRejectedPairing(ctx context.Context, id string) error {
	return w.WithQRInstanceLifecycle(ctx, id, func() error {
		if w.HasQRWorker(id) {
			return ErrQRPairingPending
		}
		if _, running := w.starts.Load(id); running {
			if err := w.retireClientForRestart(id); err != nil {
				return err
			}
		}
		return w.instanceRepository.ResetRejectedPairing(ctx, id, w.config.ClientName)
	})
}

func (w *whatsmeowService) CancelProvisionalQR(id string, client *whatsmeow.Client) error {
	unlock := w.lockLifecycle(id)
	defer unlock()
	value, found := w.starts.Load(id)
	if !found || client == nil || w.PairingClient(id) != client {
		return ErrQRPairingPending
	}
	run := value.(*clientRun)
	run.pairingGate.Lock()
	if !run.receiptAwaiting.Load() || run.pendingPairing.Load() != nil || run.pairedJID.Load() != nil {
		run.pairingGate.Unlock()
		return ErrQRPairingPending
	}
	run.cancel()
	run.pairingGate.Unlock()
	w.retireClient(id)
	w.passkeyCeremony.Clear(id)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return w.instanceRepository.UpdateQrcodeContext(ctx, id, "")
}

func (w *whatsmeowService) withLegacyQRLogout(ctx context.Context, id string, client *whatsmeow.Client, logout func(context.Context) error) error {
	// Match the SDK's normal IQ request limit, including the runtime guard.
	ctx, cancel := context.WithTimeout(ctx, 75*time.Second)
	defer cancel()
	return w.WithQRInstanceLifecycle(ctx, id, func() error {
		if client == nil || w.clientPointer.Get(id) != client {
			return ErrQRPairingPending
		}
		var run *clientRun
		if value, found := w.starts.Load(id); found {
			run = value.(*clientRun)
			for !run.pairingGate.TryLock() {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(10 * time.Millisecond):
				}
			}
			defer run.pairingGate.Unlock()
		}
		readCtx, cancelRead := context.WithTimeout(ctx, 2*time.Second)
		defer cancelRead()
		instance, err := w.instanceRepository.GetInstanceByIDContext(readCtx, id)
		if err != nil {
			return err
		}
		if instance.HasQRAuthProof() || instance.PendingPairingJID != nil ||
			instance.Jid == "" || client.Store.GetJID().String() != instance.Jid {
			return ErrQRPairingPending
		}
		confirmation := &legacyLogoutConfirmation{}
		err = logout(context.WithValue(ctx, legacyLogoutCleanupKey{}, confirmation))
		if err != nil && confirmation.received && run != nil && run.remoteLogout.CompareAndSwap(false, true) {
			w.loggerWrapper.GetLogger(id).LogWarn("[%s] Confirmed legacy logout cleanup will retry", id)
			go w.retryConfirmedLegacyLogout(run, id, client)
		}
		return err
	})
}

func (w *whatsmeowService) QRPairingPending(id string) bool {
	value, found := w.starts.Load(id)
	if !found {
		return false
	}
	run := value.(*clientRun)
	return run.pairingCommit.Load() || run.pendingPairing.Load() != nil
}

func (w *whatsmeowService) QRInstanceWorkerReserved(id string) bool {
	value, found := w.starts.Load(id)
	return found && value.(*clientRun).ctx.Err() == nil
}

func (mycli *MyClient) sendQRGuardedGlobal(event string, data []byte) {
	if mycli.waitForQRRemoval() {
		mycli.service.SendToGlobalQueues(event, data, mycli.userID)
	}
}

func (w *whatsmeowService) QRRetirementScheduled(id string) bool {
	_, scheduled := w.qrRetirements.Load(id)
	return scheduled
}

// Snapshot socket state before holding a database row lock. A socket in
// the middle of a handshake is conservatively treated as live.
func (w *whatsmeowService) qrRemovalWorker(ctx context.Context, id string) (bool, *clientRun) {
	value, found := w.starts.Load(id)
	if !found {
		return false, nil
	}
	run := value.(*clientRun)
	if run.pairingCommit.Load() || !run.connectFinished.Load() {
		return run.ctx.Err() == nil, run
	}
	if run.ctx.Err() != nil || run.qrEnding.Load() {
		return false, run
	}
	connected, observed := run.probeSocket(ctx, run.socket.Load())
	return !observed || connected, run
}

func (run *clientRun) probeSocket(ctx context.Context, client *whatsmeow.Client) (connected, observed bool) {
	if client == nil {
		return false, true
	}
	if ctx.Err() != nil || !run.socketProbe.TryLock() {
		return false, false
	}
	result := make(chan bool, 1)
	go func() {
		connected := client.IsConnected()
		run.socketProbe.Unlock()
		result <- connected
	}()
	timer := time.NewTimer(50 * time.Millisecond)
	defer timer.Stop()
	select {
	case live := <-result:
		return live, true
	case <-timer.C:
		return false, false
	case <-ctx.Done():
		return false, false
	}
}

func lockQRWrite(ctx context.Context, gate *sync.RWMutex) error {
	for !gate.TryLock() {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	if err := ctx.Err(); err != nil {
		gate.Unlock()
		return err
	}
	return nil
}

func (w *whatsmeowService) RemoveQRInstance(ctx context.Context, id string, force bool, commit func(func() bool) (string, *instance_model.Instance, error)) error {
	if err := w.lockQRInstance(ctx, id); err != nil {
		return err
	}
	handedOff := false
	defer func() {
		if !handedOff {
			w.lifecycles.Unlock(id)
		}
	}()

	var live bool
	var run *clientRun
	if !force {
		live, run = w.qrRemovalWorker(ctx, id)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	var writes *instanceWrites
	var fence *qrRemovalFence
	if value, found := w.instanceWrites.Load(id); found {
		writes = value.(*instanceWrites)
		if err := lockQRWrite(ctx, &writes.mu); err != nil {
			return err
		}
		fence = &qrRemovalFence{done: make(chan struct{})}
		if value, running := w.starts.Load(id); running {
			active := value.(*clientRun)
			for !active.pairingGate.TryLock() {
				select {
				case <-ctx.Done():
					writes.mu.Unlock()
					return ctx.Err()
				case <-time.After(10 * time.Millisecond):
				}
			}
			if err := ctx.Err(); err != nil {
				active.pairingGate.Unlock()
				writes.mu.Unlock()
				return err
			}
			if force && active.pairingCommit.Load() {
				active.pairingGate.Unlock()
				writes.mu.Unlock()
				return ErrQRPairingPending
			}
			writes.fence.Store(fence)
			active.pairingGate.Unlock()
		} else {
			writes.fence.Store(fence)
		}
	}
	finish := func(retired bool) {
		if writes == nil {
			return
		}
		writes.retired, fence.retired = retired, retired
		close(fence.done)
		if !retired {
			writes.fence.CompareAndSwap(fence, nil)
		}
		writes.mu.Unlock()
	}
	outcome, removed, err := commit(func() bool {
		return live || (run != nil && run.pairingCommit.Load())
	})
	var uncertain *instance_repository.UncertainQRDelete
	if errors.As(err, &uncertain) {
		handedOff = true
		go func() {
			defer w.lifecycles.Unlock(id)
			for {
				check, cancel := context.WithTimeout(context.Background(), time.Second)
				saved, verifyErr := uncertain.Resolve(check)
				cancel()
				if verifyErr == nil {
					retired := terminalQRRemoval(saved)
					if retired {
						w.qrRetirements.Store(id, struct{}{})
					}
					finish(retired)
					if retired {
						w.finishQRRetirement(id, removed, writes)
					}
					return
				}
				if errors.Is(verifyErr, gorm.ErrRecordNotFound) || errors.Is(verifyErr, instance_repository.ErrQRCommandConflict) {
					finish(false)
					return
				}
				time.Sleep(time.Second)
			}
		}()
		return err
	}

	retired := err == nil && terminalQRRemoval(outcome)
	if !retired {
		finish(false)
		return err
	}
	w.qrRetirements.Store(id, struct{}{})
	finish(true)
	handedOff = true
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer w.lifecycles.Unlock(id)
		w.finishQRRetirement(id, removed, writes)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
	return nil
}

func terminalQRRemoval(outcome string) bool {
	return outcome == instance_repository.QRDeleted || outcome == instance_repository.QRAbsent
}

func (w *whatsmeowService) finishQRRetirement(id string, removed *instance_model.Instance, writes *instanceWrites) {
	defer w.qrRetirements.Delete(id)
	// Force deletion persisted the device unlink with the receipt. Cancel
	// the previous worker before the queue opens a fresh socket.
	w.retireClient(id)
	if previous, found := w.starts.Load(id); found {
		run := previous.(*clientRun)
		select {
		case <-run.stopped:
			// A terminal deletion no longer needs a retained offline write.
			w.starts.CompareAndDelete(id, run)
		default:
		}
	}
	if writes != nil {
		w.instanceWrites.CompareAndDelete(id, writes)
	}
	if removed != nil {
		if info, found := w.userInfoCache.Get(removed.Token); found && info.(Values).Get("Id") == id {
			w.userInfoCache.Delete(removed.Token)
		}
	}
}

func (run *clientRun) stopPairingWrites() {
	run.cancel()
	run.pairingWrite.Lock()
	run.pairingWrite.Unlock()
}

var errLegacyLogoutUnconfirmed = errors.New("WhatsApp did not confirm companion revocation")

func (run *clientRun) claimConfirmedLegacyLogout() bool {
	run.pairingGate.Lock()
	defer run.pairingGate.Unlock()
	return run.ctx.Err() == nil && run.remoteLogout.CompareAndSwap(false, true)
}

func (w *whatsmeowService) applyConfirmedLegacyLogout(run *clientRun, id string, client *whatsmeow.Client) error {
	if run == nil || run.receiptSession != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(run.ctx), 2*time.Second)
	defer cancel()
	return w.WithQRInstanceLifecycle(ctx, id, func() error {
		if w.clientPointer.Get(id) != client {
			return nil
		}
		if container, ok := client.Store.Container.(confirmedLogoutStore); ok {
			return container.DeleteDevice(context.WithValue(ctx, legacyLogoutCleanupKey{}, &legacyLogoutConfirmation{}), client.Store)
		}
		return nil
	})
}

func (w *whatsmeowService) retryConfirmedLegacyLogout(run *clientRun, id string, client *whatsmeow.Client) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-run.ctx.Done():
			return
		case <-ticker.C:
			err := w.applyConfirmedLegacyLogout(run, id, client)
			if err == nil || errors.Is(err, gorm.ErrRecordNotFound) {
				run.cancel()
				return
			}
		}
	}
}

func (w *whatsmeowService) recordClientLogout(ctx context.Context, run *clientRun, id, jid, credentialFingerprint string) (func(context.Context), error) {
	run.pairingWrite.Lock()
	defer run.pairingWrite.Unlock()
	saved := run.pairedJID.Load()
	established := saved != nil && *saved == jid
	confirmation, _ := ctx.Value(legacyLogoutCleanupKey{}).(*legacyLogoutConfirmation)
	observed := run.pairSuccessJID.Load()
	pairSucceeded := observed != nil && *observed == jid
	if confirmation == nil && (established || pairSucceeded || run.restoredPairing || run.remoteLogout.Load()) {
		// The SDK also requests deletion after ambiguous login failures.
		return nil, errLegacyLogoutUnconfirmed
	}
	pending := run.pendingPairing.Load()
	// A failed write of the pairing acknowledgement can have reached
	// WhatsApp. Keep saved credentials until the remote outcome is known.
	if pending != nil && pending.jid == jid && !established && run.pairingWriteJID != jid {
		return nil, ErrQRPairingPending
	}
	if !established && run.pairingWriteJID != jid {
		return nil, nil
	}
	if confirmation == nil {
		// A provisional pairing can still use its own local rollback.
		credentialFingerprint = ""
	}
	credential := instance_model.QRUnlinkCredential{Fingerprint: credentialFingerprint}
	if credential.Fingerprint != "" && run.pairingDevices != nil {
		lookup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		identity, err := run.pairingDevices.UnlinkStoreIdentity(lookup)
		cancel()
		if err != nil {
			return nil, err
		}
		credential.AuthStore = identity
	}
	reason := ""
	if run.remoteLogout.Load() {
		reason = events.ConnectFailureLoggedOut.String()
	}
	owner, err := w.instanceRepository.UpdateLoggedOut(id, jid, reason, w.config.ClientName, credential)
	if errors.Is(err, gorm.ErrRecordNotFound) && !established && pending == nil {
		return nil, nil
	}
	if err == nil && pending != nil && pending.jid == jid {
		run.pendingPairing.Store(nil)
		run.pairingCommit.Store(false)
	}
	if err == nil && established {
		run.pairedJID.CompareAndSwap(saved, nil)
	}
	if err != nil || credentialFingerprint == "" {
		return nil, err
	}
	return func(ctx context.Context) {
		if err := w.instanceRepository.CompleteQRLogoutCleanup(ctx, owner, jid, credential); err != nil {
			w.loggerWrapper.GetLogger(id).LogWarn("[%s] Could not confirm device unlink", id)
		}
	}, nil
}
