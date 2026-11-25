package whatsmeow_service

import (
	"context"
	"sync"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

const pendingSessionEvents = 128

type receiptSession struct {
	ready          chan struct{}
	restored       *qrauth.PairingAttempt
	history        chan receiptHistory
	mu             sync.Mutex
	opening        bool
	events         []any
	historyPending map[types.MessageID]struct{}
}

type receiptHistory struct {
	event        *events.Message
	notification *waE2E.HistorySyncNotification
	jid          string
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
		*events.PairPasskeyError, *events.Disconnected, *events.ConnectFailure, *events.LoggedOut,
		*events.TemporaryBan, *events.StreamReplaced:
		mycli.handleEvent(event, "")
		return true
	case *events.PairSuccess:
		if pending := mycli.pendingQRPairing(); pending != nil && pending.jid == evt.ID.String() {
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
			return mycli.queueReceiptHistory(receiptHistory{event: msg, notification: notification, jid: *jid})
		}
	}
	mycli.handleEvent(event, *jid)
	return mycli.hasConfirmedPairing(*jid)
}

func historyNotification(event *events.Message) *waE2E.HistorySyncNotification {
	if !event.Info.IsFromMe {
		return nil
	}
	msg := event.RawMessage
	if sent := msg.GetDeviceSentMessage().GetMessage(); sent != nil {
		msg = sent
	}
	return msg.GetProtocolMessage().GetHistorySyncNotification()
}

func (mycli *MyClient) queueReceiptHistory(job receiptHistory) bool {
	session := mycli.run.receiptSession
	id := job.event.Info.ID
	session.mu.Lock()
	defer session.mu.Unlock()
	if _, done := mycli.processedMessages.Get(mycli.historyKey(job)); done {
		return true
	}
	if _, running := session.historyPending[id]; !running {
		select {
		case session.history <- job:
			session.historyPending[id] = struct{}{}
		default:
		}
	}
	// Let the SDK retain the original decrypted notification until a replay
	// observes that the bounded history worker has accepted it.
	return false
}

func (mycli *MyClient) historyKey(job receiptHistory) string {
	return "history:" + mycli.userID + ":" + job.jid + ":" + job.event.Info.ID
}

func (mycli *MyClient) runReceiptHistory() {
	session := mycli.run.receiptSession
	for {
		select {
		case <-mycli.run.ctx.Done():
			return
		case job := <-session.history:
			ok := mycli.deliverReceiptHistory(job)
			session.mu.Lock()
			if ok {
				mycli.processedMessages.SetDefault(mycli.historyKey(job), true)
			}
			delete(session.historyPending, job.event.Info.ID)
			session.mu.Unlock()
		}
	}
}

func (mycli *MyClient) deliverReceiptHistory(job receiptHistory) bool {
	ctx, cancel := context.WithTimeout(mycli.run.ctx, 45*time.Second)
	defer cancel()
	history, err := mycli.WAClient.DownloadHistorySync(ctx, job.notification, true)
	if err != nil {
		mycli.loggerWrapper.GetLogger(mycli.userID).LogWarn("[%s] Could not download receipt-backed history sync: %v", mycli.userID, err)
		return false
	}
	if !mycli.hasConfirmedPairing(job.jid) || !mycli.waitForQRRemoval() {
		return false
	}
	mycli.handleEvent(&events.HistorySync{Data: history, Notification: job.notification}, job.jid)
	mycli.handleEvent(job.event, job.jid)
	// Leave the media to WhatsApp's retention policy. Dispatch schedules
	// the webhook but cannot confirm that the subscriber received it.
	return mycli.WAClient.SendProtocolMessageReceipt(ctx, job.event.Info.ID, types.ReceiptTypeHistorySync) == nil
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
	if session.opening {
		session.mu.Unlock()
		return
	}
	if !mycli.publishReceiptSocket(jid) {
		session.mu.Unlock()
		return
	}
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
	if proof == nil {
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
		_, err := run.pairingDevices.RecoverPromotedDevice(ctx, proof.Identity, proof.JID, proof.Fingerprint)
		return err
	})
	if err == nil {
		run.pairingSaved.Store(true)
	}
	return err
}
