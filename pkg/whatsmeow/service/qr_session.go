package whatsmeow_service

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"github.com/google/uuid"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types/events"
)

const pendingSessionEvents = 128

type receiptSession struct {
	ready            chan struct{}
	restored         *qrauth.PairingAttempt
	authIdentity     qrauth.Identity
	savedPairing     *qrauth.PairingAttempt // Protected by mu until the session opens.
	historyProof     qrauth.PairingAttempt
	history          *qrauth.HistoryQueue
	historyWake      chan struct{}
	historyReadyWake chan struct{}
	historyRevoked   atomic.Bool
	mu               sync.Mutex
	opening          bool
	events           []any
}

type receiptAppStateStore struct {
	store.AppStateStore
	run *clientRun
}

func (s receiptAppStateStore) PutAppStateVersion(ctx context.Context, name string, version uint64, hash [128]byte) error {
	// The SDK saves the collection cursor before dispatching app-state events.
	// Keep it at the old version if this worker retires before confirmation.
	if err := s.run.waitReceiptReady(ctx); err != nil {
		return err
	}
	return s.AppStateStore.PutAppStateVersion(ctx, name, version, hash)
}

func (s receiptAppStateStore) DeleteAppStateVersion(ctx context.Context, name string) error {
	if err := s.run.waitReceiptReady(ctx); err != nil {
		return err
	}
	return s.AppStateStore.DeleteAppStateVersion(ctx, name)
}

func (run *clientRun) waitReceiptReady(ctx context.Context) error {
	select {
	case <-run.ctx.Done():
		return run.ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	case <-run.receiptSession.ready:
		if err := run.ctx.Err(); err != nil {
			return err
		}
		return ctx.Err()
	}
}

func (s *receiptSession) deferEvent(event any) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-s.ready:
		return false
	default:
	}
	if len(s.events) == pendingSessionEvents {
		return false
	}
	s.events = append(s.events, event)
	return true
}

func (s *receiptSession) release(ctx context.Context, dispatch func(any)) {
	for {
		s.mu.Lock()
		batch := s.events
		s.events = nil
		if len(batch) == 0 {
			close(s.ready)
			s.mu.Unlock()
			return
		}
		s.mu.Unlock()
		for _, event := range batch {
			if ctx.Err() != nil {
				return
			}
			dispatch(event)
		}
	}
}

func (mycli *MyClient) handleReceiptEvent(event any) bool {
	run := mycli.run
	if logout, ok := event.(*events.LoggedOut); ok && logout.Reason == events.ConnectFailureLoggedOut {
		_, err := mycli.recordRevokedReceiptHistory(logout, func() bool {
			if run.ctx.Err() != nil {
				return false
			}
			var dispatched bool
			mycli.handleEventWithLogoutDispatch(logout, "", &dispatched)
			return dispatched
		})
		if err != nil {
			mycli.loggerWrapper.GetLogger(mycli.userID).LogWarn("[%s] QR history revocation needs reconciliation", mycli.userID)
		}
		if run.receiptSession.historyRevoked.Load() {
			if mycli.userInfoCache != nil && mycli.Instance != nil {
				mycli.userInfoCache.Delete(mycli.Instance.Token)
			}
			run.cancel()
		}
		return true
	}
	if run.receiptSession.historyRevoked.Load() {
		return false
	}
	if _, disconnected := event.(*events.Disconnected); disconnected {
		mycli.handleEvent(event, "")
		return true
	}
	if run.ctx.Err() != nil {
		return false
	}
	switch evt := event.(type) {
	case *events.ManualLoginReconnect:
		mycli.restartReceiptSocket()
		return true
	case *events.Connected:
		if mycli.WAClient.IsLoggedIn() && mycli.waitForQRRemoval() {
			jid := mycli.WAClient.Store.GetJID().String()
			if jid != "" && mycli.confirmQRPairing(jid, evt) {
				mycli.openReceiptSession(evt, jid)
			}
		}
		return true
	case *events.QR, *events.PairError, *events.PairPasskeyRequest, *events.PairPasskeyConfirmation,
		*events.PairPasskeyError, *events.ConnectFailure, *events.LoggedOut,
		*events.TemporaryBan, *events.StreamReplaced:
		mycli.handleEvent(event, "")
		return true
	case *events.PairSuccess:
		if pending := mycli.pendingQRPairing(); pending != nil && pending.jid == evt.ID.String() {
			run.pairSuccessJID.Store(&pending.jid)
			run.pairingCommit.Store(false)
		} else if !mycli.hasConfirmedPairing(evt.ID.String()) {
			return false
		}
	case *events.Message, *events.UndecryptableMessage, *events.Receipt, *events.GroupInfo, *events.JoinedGroup:
		// Keep the SDK's ACK and event-buffer cleanup pending until the
		// application sees the message. On retirement return failure to it.
		return mycli.dispatchWhenReceiptReady(event)
	}
	if run.receiptSession.deferEvent(event) {
		return true
	}
	return mycli.dispatchWhenReceiptReady(event)
}

func (mycli *MyClient) dispatchWhenReceiptReady(event any) bool {
	if err := mycli.run.waitReceiptReady(mycli.run.ctx); err != nil {
		return false
	}
	jid := mycli.run.pairedJID.Load()
	if jid == nil || !mycli.hasConfirmedPairing(*jid) || !mycli.waitForQRRemoval() {
		return false
	}
	if msg, ok := event.(*events.Message); ok {
		if notification := historyNotification(msg); notification != nil {
			return mycli.queueReceiptHistory(msg.Info.ID, notification)
		}
	}
	mycli.handleEvent(event, *jid)
	return mycli.hasConfirmedPairing(*jid)
}

func (mycli *MyClient) restartReceiptSocket() {
	w := mycli.service.(*whatsmeowService)
	session := mycli.run.receiptSession
	session.mu.Lock()
	published := session.opening
	if published {
		w.clientPointer.DeleteIf(mycli.userID, mycli.WAClient)
	}
	session.mu.Unlock()
	if published {
		go w.reconnectClient(mycli.userID, mycli.WAClient)
		return
	}
	// A 515 is also the normal transition from QR acceptance to the
	// first authenticated login. The gate is still closed and keeps its
	// pending PairSuccess event when the SDK socket changes.
	go func() {
		unlock := w.lockLifecycle(mycli.userID)
		defer unlock()
		if w.PairingClient(mycli.userID) != mycli.WAClient {
			return
		}
		mycli.WAClient.Disconnect()
		if err := mycli.WAClient.ConnectContext(mycli.run.ctx); err != nil {
			mycli.run.cancel()
		}
	}()
}

func (mycli *MyClient) openReceiptSession(event *events.Connected, jid string) {
	run := mycli.run
	session := run.receiptSession
	session.mu.Lock()
	if session.opening || session.historyRevoked.Load() {
		session.mu.Unlock()
		return
	}
	instanceID, err := uuid.Parse(mycli.userID)
	if err != nil {
		session.mu.Unlock()
		run.cancel()
		return
	}
	if !mycli.publishReceiptSocket(jid) {
		session.mu.Unlock()
		return
	}
	session.historyProof = qrauth.PairingAttempt{
		Identity: session.authIdentity, JID: mycli.WAClient.Store.GetJID(), Fingerprint: qrauth.Fingerprint(mycli.WAClient.Store),
	}
	session.history = run.pairingDevices.HistoryQueue(instanceID, session.historyProof)
	session.savedPairing = nil
	session.historyReadyWake = make(chan struct{}, 1)
	session.opening = true
	session.mu.Unlock()

	mycli.handleEvent(event, jid)
	session.release(run.ctx, func(event any) { mycli.handleEvent(event, jid) })
	run.receiptAwaiting.Store(false)
}

func (run *clientRun) confirmingReceipt() bool {
	return run.receiptAwaiting.Load() && (run.pendingPairing.Load() != nil || run.pairedJID.Load() != nil) && run.live()
}

func (mycli *MyClient) publishReceiptSocket(jid string) bool {
	run := mycli.run
	w := mycli.service.(*whatsmeowService)
	run.writes.mu.RLock()
	defer run.writes.mu.RUnlock()
	run.dataMu.Lock()
	defer run.dataMu.Unlock()
	current, _ := w.starts.Load(mycli.userID)
	if current != run || run.writes.retired || !mycli.hasConfirmedPairing(jid) ||
		run.socket.Load() != mycli.WAClient || !mycli.WAClient.IsLoggedIn() || !mycli.WAClient.IsConnected() {
		return false
	}
	w.clientPointer.Set(mycli.userID, mycli.WAClient)
	return true
}

func (mycli *MyClient) persistReceiptSession(jid string) error {
	run := mycli.run
	proof := run.receiptSession.restored
	if proof == nil || proof.ID != uuid.Nil {
		return mycli.persistQRPairing(jid)
	}
	if proof.JID.String() != jid || qrauth.Fingerprint(mycli.WAClient.Store) != proof.Fingerprint {
		return ErrQRPairingPending
	}
	ctx, cancel := context.WithTimeout(run.ctx, 4*time.Second)
	defer cancel()
	expected := &instance_model.Instance{
		Id: mycli.userID, Jid: jid, ClientName: mycli.config.ClientName,
		QRAuthStoreID: &proof.StoreID, QRAuthGeneration: &proof.Generation, QRCredentialFingerprint: &proof.Fingerprint,
	}
	err := mycli.instanceRepository.ConfirmQRRestoredSession(ctx, expected, func() error {
		id, err := uuid.Parse(mycli.userID)
		if err != nil {
			return err
		}
		_, err = run.pairingDevices.RecoverPromotedDevice(ctx, id, *proof)
		return err
	})
	if err == nil {
		run.pairingSaved.Store(true)
	}
	return err
}
