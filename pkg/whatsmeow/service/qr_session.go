package whatsmeow_service

import (
	"context"
	"sync"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

const pendingSessionEvents = 128

type receiptSession struct {
	ready    chan struct{}
	restored *qrauth.PairingAttempt
	mu       sync.Mutex
	opening  bool
	events   []any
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
	case *events.Message, *events.UndecryptableMessage:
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
	select {
	case <-mycli.run.ctx.Done():
		return false
	case <-mycli.run.receiptSession.ready:
	}
	jid := mycli.run.pairedJID.Load()
	if jid == nil || !mycli.hasConfirmedPairing(*jid) || !mycli.waitForQRRemoval() {
		return false
	}
	if msg, ok := event.(*events.Message); ok && !mycli.deliverReceiptHistory(msg, *jid) {
		return false
	}
	mycli.handleEvent(event, *jid)
	return mycli.hasConfirmedPairing(*jid)
}

func (mycli *MyClient) deliverReceiptHistory(event *events.Message, jid string) bool {
	msg := event.RawMessage
	if sent := msg.GetDeviceSentMessage().GetMessage(); sent != nil {
		msg = sent
	}
	notification := msg.GetProtocolMessage().GetHistorySyncNotification()
	if !event.Info.IsFromMe || notification == nil {
		return true
	}
	ctx, cancel := context.WithTimeout(mycli.run.ctx, 45*time.Second)
	defer cancel()
	history, err := mycli.WAClient.DownloadHistorySync(ctx, notification, true)
	if err != nil {
		mycli.loggerWrapper.GetLogger(mycli.userID).LogWarn("[%s] Could not download receipt-backed history sync: %v", mycli.userID, err)
		return false
	}
	if !mycli.hasConfirmedPairing(jid) || !mycli.waitForQRRemoval() {
		return false
	}
	mycli.handleEvent(&events.HistorySync{Data: history, Notification: notification}, jid)
	// Leave the media to WhatsApp's retention policy. Dispatch schedules
	// the webhook but cannot confirm that the subscriber received it.
	return mycli.WAClient.SendProtocolMessageReceipt(ctx, event.Info.ID, types.ReceiptTypeHistorySync) == nil
}

func (mycli *MyClient) openReceiptSession(event *events.Connected, jid string) {
	run := mycli.run
	session := run.receiptSession
	session.mu.Lock()
	if session.opening {
		session.mu.Unlock()
		return
	}
	if !mycli.WAClient.IsLoggedIn() || !mycli.publishReceiptSocket(jid) {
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
		run.socket.Load() != mycli.WAClient || !mycli.WAClient.IsLoggedIn() {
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
