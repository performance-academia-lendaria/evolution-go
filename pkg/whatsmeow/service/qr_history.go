package whatsmeow_service

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

const historyDatabaseTimeout = 2 * time.Second
const historyWorkTimeout = 45 * time.Second
const historyClaimTimeout = 2 * time.Minute

type historySocket interface {
	DownloadHistorySync(context.Context, *waE2E.HistorySyncNotification, bool) (*waHistorySync.HistorySync, error)
	SendProtocolMessageReceipt(context.Context, types.MessageID, types.ReceiptType) error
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

func (mycli *MyClient) queueReceiptHistory(messageID types.MessageID, notification *waE2E.HistorySyncNotification) bool {
	if messageID == "" {
		return false
	}
	payload, err := proto.MarshalOptions{Deterministic: true}.Marshal(notification)
	if err != nil {
		return false
	}
	session := mycli.run.receiptSession
	ctx, cancel := context.WithTimeout(mycli.run.ctx, historyDatabaseTimeout)
	defer cancel()
	_, err = mycli.withHistoryInstance(ctx, func() error {
		return session.history.Enqueue(ctx, messageID, payload)
	})
	select {
	case session.historyWake <- struct{}{}:
	default:
	}
	if err != nil {
		mycli.loggerWrapper.GetLogger(mycli.userID).LogWarn("[%s] Could not confirm retention of QR history notification", mycli.userID)
		return false
	}
	return true
}

func (mycli *MyClient) withHistoryInstance(ctx context.Context, check func() error) (*instance_model.Instance, error) {
	proof := &mycli.run.receiptSession.historyProof
	jid := proof.JID.String()
	if !mycli.hasConfirmedPairing(jid) || !mycli.waitForQRRemoval() {
		return nil, ErrQRPairingPending
	}
	instance, err := mycli.instanceRepository.GetInstanceByIDContext(ctx, mycli.userID)
	if err != nil {
		return nil, err
	}
	if instance.Jid != jid || instance.ClientName != mycli.config.ClientName ||
		instance.QRAuthStoreID == nil || *instance.QRAuthStoreID != proof.StoreID ||
		instance.QRAuthGeneration == nil || *instance.QRAuthGeneration != proof.Generation ||
		instance.QRCredentialFingerprint == nil || *instance.QRCredentialFingerprint != proof.Fingerprint {
		return nil, qrauth.ErrPairingProof
	}
	return instance, mycli.instanceRepository.WithQRPromotedDevice(ctx, instance, check)
}

func (mycli *MyClient) runReceiptHistory() {
	run := mycli.run
	if err := run.waitReceiptReady(run.ctx); err != nil {
		return
	}
	session := run.receiptSession
	ctx := run.ctx
	for ctx.Err() == nil {
		claimCtx, cancel := context.WithTimeout(ctx, historyDatabaseTimeout)
		job, due, err := session.history.Claim(claimCtx, time.Now(), historyClaimTimeout)
		cancel()
		if err != nil {
			due = time.Now().Add(5 * time.Second)
			if ctx.Err() == nil {
				mycli.loggerWrapper.GetLogger(mycli.userID).LogWarn("[%s] Could not read QR history queue", mycli.userID)
			}
		}
		if job != nil {
			workCtx, cancel := context.WithTimeout(ctx, historyWorkTimeout)
			err := mycli.processReceiptHistory(workCtx, mycli.WAClient, job)
			cancel()
			if err != nil && ctx.Err() == nil {
				mycli.loggerWrapper.GetLogger(mycli.userID).LogWarn("[%s] QR history job remains pending", mycli.userID)
				retryCtx, cancel := context.WithTimeout(ctx, historyDatabaseTimeout)
				delay := min(5*time.Second<<min(job.Failures, 6), 5*time.Minute)
				_ = session.history.Retry(retryCtx, job, time.Now().Add(delay))
				cancel()
			}
			continue
		}
		var timer *time.Timer
		var dueSignal <-chan time.Time
		if !due.IsZero() {
			timer = time.NewTimer(time.Until(due))
			dueSignal = timer.C
		}
		select {
		case <-ctx.Done():
		case <-session.historyWake:
		case <-dueSignal:
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

func (mycli *MyClient) processReceiptHistory(ctx context.Context, socket historySocket, job *qrauth.HistoryJob) error {
	session := mycli.run.receiptSession
	inspect := func() (*instance_model.Instance, error) {
		return mycli.withHistoryInstance(ctx, func() error { return session.history.CheckClaim(ctx, job) })
	}
	if _, err := inspect(); err != nil {
		return err
	}
	if job.Payload != nil {
		var notification waE2E.HistorySyncNotification
		if err := proto.Unmarshal(job.Payload, &notification); err != nil {
			return err
		}
		history, err := socket.DownloadHistorySync(ctx, &notification, true)
		if err != nil {
			return err
		}
		instance, err := inspect()
		if err != nil {
			return err
		}
		w := mycli.service.(*whatsmeowService)
		if err := w.publishReceiptHistory(ctx, instance, job.MessageID, &events.HistorySync{Data: history, Notification: &notification}); err != nil {
			return err
		}
		if err := session.history.Accepted(ctx, job); err != nil {
			return err
		}
		if _, err := inspect(); err != nil {
			return err
		}
	}
	if err := socket.SendProtocolMessageReceipt(ctx, job.MessageID, types.ReceiptTypeHistorySync); err != nil {
		return err
	}
	return session.history.Complete(ctx, job)
}

type confirmedWebhook interface {
	DeliverHistory(context.Context, []byte, string, string) error
}

func (w *whatsmeowService) publishReceiptHistory(ctx context.Context, instance *instance_model.Instance, messageID string, event *events.HistorySync) error {
	const eventType = "HistorySync"
	payload, err := json.Marshal(map[string]any{
		"event": eventType, "data": event, "historyNotificationId": messageID,
		"instanceId": instance.Id, "instanceToken": instance.Token, "instanceName": instance.Name,
	})
	if err != nil {
		return err
	}
	subscriptions := w.eventSubscriptions(instance)
	if contains(subscriptions, "ALL") || contains(subscriptions, "HISTORY_SYNC") {
		err := w.publishInstanceEvent(instance, instance.Id+".historysync", payload, func() error {
			webhook, ok := w.webhookProducer.(confirmedWebhook)
			if !ok {
				return errors.New("QR history webhook producer cannot confirm delivery")
			}
			return webhook.DeliverHistory(ctx, payload, instance.Webhook, instance.Id+":"+messageID)
		})
		if err != nil {
			return err
		}
	}
	return w.publishGlobalEvent(eventType, payload, instance.Id)
}
