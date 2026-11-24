package whatsmeow_service

import (
	"context"
	"errors"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	"gorm.io/gorm"
)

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

func (mycli *MyClient) callQRGuardedWebhook(queue string, data []byte) {
	if mycli.waitForQRRemoval() {
		mycli.service.CallWebhook(mycli.Instance, queue, data)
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
	result := make(chan bool, 1)
	go func() { result <- run.live() }()
	timer := time.NewTimer(50 * time.Millisecond)
	defer timer.Stop()
	select {
	case live := <-result:
		return live, run
	case <-timer.C:
		return true, run
	case <-ctx.Done():
		return true, run
	}
}

func (w *whatsmeowService) RemoveQRInstance(ctx context.Context, id string, force bool, commit func(func() bool) (string, *instance_model.Instance, error)) error {
	for !w.lifecycles.TryLock(id) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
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
		for !writes.mu.TryLock() {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(10 * time.Millisecond):
			}
		}
		if value, running := w.starts.Load(id); force && running && value.(*clientRun).pairingCommit.Load() {
			writes.mu.Unlock()
			return errors.New("device pairing still being persisted")
		}
		fence = &qrRemovalFence{done: make(chan struct{})}
		writes.fence.Store(fence)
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
						w.finishQRRetirement(id, force, removed, writes)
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
		w.finishQRRetirement(id, force, removed, writes)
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

func (w *whatsmeowService) finishQRRetirement(id string, force bool, removed *instance_model.Instance, writes *instanceWrites) {
	defer w.qrRetirements.Delete(id)
	if force {
		w.logoutRemovedClient(id)
	}
	w.retireClient(id)
	if writes != nil {
		w.instanceWrites.CompareAndDelete(id, writes)
	}
	if removed != nil {
		if info, found := w.userInfoCache.Get(removed.Token); found && info.(Values).Get("Id") == id {
			w.userInfoCache.Delete(removed.Token)
		}
	}
}

func (w *whatsmeowService) logoutRemovedClient(id string) {
	client := w.clientPointer.Get(id)
	if client == nil || !client.IsConnected() || !client.IsLoggedIn() {
		return
	}
	for attempt := 0; attempt < 2; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := client.Logout(ctx)
		cancel()
		if err == nil {
			w.completeQRUnlink(id)
			return
		}
		w.loggerWrapper.GetLogger(id).LogWarn("[%s] Logout of retired instance failed: %v", id, err)
		if !client.IsConnected() {
			return
		}
	}
}

func (w *whatsmeowService) completeQRUnlink(id string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := w.instanceRepository.CompleteQRUnlink(ctx, id); err != nil {
		w.loggerWrapper.GetLogger(id).LogWarn("[%s] Could not confirm device unlink", id)
	}
}
