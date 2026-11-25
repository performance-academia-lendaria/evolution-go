package whatsmeow_service

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	producer_interfaces "github.com/evolution-foundation/evolution-go/pkg/events/interfaces"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"github.com/evolution-foundation/evolution-go/pkg/utils"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

const historyDatabaseTimeout = 2 * time.Second
const historyWorkTimeout = 45 * time.Second
const historyClaimTimeout = 2 * time.Minute
const historyDeliveryTimeout = 5 * time.Second
const historyDeliveryLimit = 4
const historyIdleRecheck = 30 * time.Second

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
	err = mycli.withReceiptHistoryGate(ctx, func(ctx context.Context) error {
		_, err := mycli.withHistoryInstance(ctx, func(*instance_model.Instance) error {
			return session.history.Enqueue(ctx, messageID, payload)
		})
		return err
	})
	wakeHistoryWorker(session.historyWake)
	if err != nil {
		mycli.loggerWrapper.GetLogger(mycli.userID).LogWarn("[%s] Could not confirm retention of QR history notification", mycli.userID)
		return false
	}
	return true
}

func (mycli *MyClient) withHistoryInstance(ctx context.Context, check func(*instance_model.Instance) error) (*instance_model.Instance, error) {
	proof := &mycli.run.receiptSession.historyProof
	jid := proof.JID.String()
	run := mycli.run
	if run.receiptSession.historyRevoked.Load() || !mycli.hasConfirmedPairing(jid) || (run.writes != nil && run.writes.fence.Load() != nil) {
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
	return instance, mycli.instanceRepository.WithQRActiveHistory(ctx, instance, func() error { return check(instance) })
}

func (mycli *MyClient) runReceiptHistory() {
	run := mycli.run
	if err := run.waitReceiptReady(run.ctx); err != nil {
		return
	}
	ctx, cancel := context.WithCancel(run.ctx)
	defer cancel()
	published := make(chan struct{})
	go func() {
		defer close(published)
		mycli.consumeReceiptHistory(ctx, run.receiptSession.historyReadyWake, mycli.claimHistoryPublication)
	}()
	mycli.consumeReceiptHistory(ctx, run.receiptSession.historyWake, mycli.claimHistoryTransport)
	cancel()
	<-published
}

func (mycli *MyClient) consumeReceiptHistory(ctx context.Context, wake <-chan struct{},
	claim func(context.Context) (*qrauth.HistoryJob, time.Time, func(), error)) {
	session := mycli.run.receiptSession
	for ctx.Err() == nil && !session.historyRevoked.Load() {
		job, due, release, err := claim(ctx)
		if err != nil {
			due = time.Now().Add(5 * time.Second)
			if ctx.Err() == nil {
				mycli.loggerWrapper.GetLogger(mycli.userID).LogWarn("[%s] Could not read QR history queue", mycli.userID)
			}
		}
		if job != nil {
			workCtx, cancel := context.WithTimeout(ctx, historyWorkTimeout)
			err := mycli.processReceiptHistory(workCtx, mycli.WAClient, job, release != nil)
			cancel()
			if release != nil {
				release()
			}
			if err != nil && ctx.Err() == nil {
				mycli.loggerWrapper.GetLogger(mycli.userID).LogWarn("[%s] QR history job remains pending", mycli.userID)
				retryCtx, cancel := context.WithTimeout(ctx, historyDatabaseTimeout)
				delay := min(5*time.Second<<min(job.Failures, 6), 5*time.Minute)
				_ = session.history.Retry(retryCtx, job, time.Now().Add(delay))
				cancel()
			}
			continue
		}
		// A different process can advance the durable queue without waking
		// this worker, even when this phase currently has no matching rows.
		delay := historyIdleRecheck
		if !due.IsZero() {
			delay = min(delay, time.Until(due))
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
		case <-wake:
		case <-timer.C:
		}
		timer.Stop()
	}
}

func (mycli *MyClient) claimHistoryTransport(ctx context.Context) (*qrauth.HistoryJob, time.Time, func(), error) {
	read, cancel := context.WithTimeout(ctx, historyDatabaseTimeout)
	defer cancel()
	job, due, err := mycli.run.receiptSession.history.ClaimTransport(read, time.Now(), historyClaimTimeout)
	return job, due, nil, err
}

func (mycli *MyClient) claimHistoryPublication(ctx context.Context) (*qrauth.HistoryJob, time.Time, func(), error) {
	session := mycli.run.receiptSession
	read, cancel := context.WithTimeout(ctx, historyDatabaseTimeout)
	due, err := session.history.ReadyAt(read)
	cancel()
	if err != nil || due.IsZero() || time.Now().Before(due) {
		return nil, due, nil, err
	}
	read, cancel = context.WithTimeout(ctx, historyDatabaseTimeout)
	instance, err := mycli.instanceRepository.GetInstanceByIDContext(read, mycli.userID)
	cancel()
	if err != nil {
		return nil, time.Time{}, nil, err
	}
	w := mycli.service.(*whatsmeowService)
	var release func()
	if w.hasHistoryDestination(instance) {
		release, err = w.reserveHistoryDelivery(ctx)
		if err != nil {
			return nil, time.Time{}, nil, err
		}
	}
	read, cancel = context.WithTimeout(ctx, historyDatabaseTimeout)
	job, due, err := session.history.ClaimReady(read, time.Now(), historyClaimTimeout, release != nil)
	cancel()
	if job == nil || err != nil {
		if release != nil {
			release()
		}
		return nil, due, nil, err
	}
	return job, due, release, nil
}

func wakeHistoryWorker(wake chan<- struct{}) {
	select {
	case wake <- struct{}{}:
	default:
	}
}

func (mycli *MyClient) processReceiptHistory(ctx context.Context, socket historySocket, job *qrauth.HistoryJob, publishAllowed bool) error {
	session := mycli.run.receiptSession
	inspect := func() (*instance_model.Instance, error) {
		inspection, cancel := context.WithTimeout(ctx, historyDatabaseTimeout)
		defer cancel()
		return mycli.withHistoryInstance(inspection, func(*instance_model.Instance) error { return session.history.CheckClaim(inspection, job) })
	}
	instance, err := inspect()
	if err != nil {
		return err
	}
	switch job.State {
	case qrauth.HistoryPending:
		var notification waE2E.HistorySyncNotification
		if err := proto.Unmarshal(job.Payload, &notification); err != nil {
			return err
		}
		history, err := socket.DownloadHistorySync(ctx, &notification, true)
		if err != nil {
			return err
		}
		if _, err := inspect(); err != nil {
			return err
		}
		data, err := json.Marshal(&events.HistorySync{Data: history, Notification: &notification})
		if err != nil {
			return err
		}
		err = session.history.SaveDownloaded(ctx, job, data)
		wakeHistoryWorker(session.historyReadyWake)
		return err
	case qrauth.HistoryReady:
		delivery := historyDelivery{Data: job.Payload}
		if err := json.Unmarshal([]byte(job.ConfirmedDestinations), &delivery.Confirmed); err != nil {
			return err
		}
		save := func() error {
			confirmations, err := json.Marshal(delivery.Confirmed)
			if err != nil {
				return err
			}
			return session.history.SaveDeliveryProgress(ctx, job, string(confirmations))
		}
		w := mycli.service.(*whatsmeowService)
		withCurrentRoute := func(ctx context.Context, use func(context.Context) error) error {
			return mycli.withReceiptHistoryGate(ctx, func(ctx context.Context) error {
				routes := &mycli.run.writes.historyRoutes
				if !routes.TryRLock() {
					return ErrQRPairingPending
				}
				defer routes.RUnlock()
				// Keep the per-instance database lock until the bounded send
				// finishes. A revocation from another process uses this lock.
				_, err := mycli.withHistoryInstance(ctx, func(current *instance_model.Instance) error {
					if current.Webhook != instance.Webhook || current.Events != instance.Events ||
						current.RabbitmqEnable != instance.RabbitmqEnable || current.NatsEnable != instance.NatsEnable ||
						current.WebSocketEnable != instance.WebSocketEnable || current.Token != instance.Token {
						return ErrQRPairingPending
					}
					if err := session.history.CheckClaim(ctx, job); err != nil {
						return err
					}
					return use(ctx)
				})
				return err
			})
		}
		if w.hasHistoryDestination(instance) {
			if !publishAllowed {
				return ErrQRPairingPending
			}
			send := func(ctx context.Context, use func(context.Context) error) error {
				return withCurrentRoute(ctx, func(ctx context.Context) error {
					return session.history.WithPublication(ctx, job, use)
				})
			}
			if err := w.publishReceiptHistory(ctx, instance, job.MessageID, &delivery, send, save); err != nil {
				return err
			}
		}
		finish, cancel := context.WithTimeout(ctx, historyDatabaseTimeout)
		defer cancel()
		return withCurrentRoute(finish, func(ctx context.Context) error {
			err := session.history.Accepted(ctx, job)
			// A lost commit response or a failure closing the instance
			// fence can still leave a durable receipt.
			wakeHistoryWorker(session.historyWake)
			return err
		})
	case qrauth.HistoryReceiptPending:
		if err := socket.SendProtocolMessageReceipt(ctx, job.MessageID, types.ReceiptTypeHistorySync); err != nil {
			return err
		}
		return session.history.Complete(ctx, job)
	default:
		return errors.New("unknown QR history job state")
	}
}

// Serialize history intake and work with retirement without locking its delivery routes.
func (mycli *MyClient) withReceiptHistoryGate(ctx context.Context, use func(context.Context) error) error {
	writes := mycli.run.writes
	if writes == nil || !writes.mu.TryRLock() {
		return ErrQRPairingPending
	}
	defer writes.mu.RUnlock()
	if writes.retired || writes.fence.Load() != nil {
		return ErrQRPairingPending
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return use(ctx)
}

type confirmedWebhook interface {
	HistoryDestinations(string) []string
	DeliverHistory(context.Context, []byte, string, string) error
}

type historyPublisher interface {
	PublishHistory(context.Context, string, []byte, string) error
}

type historyDelivery struct {
	Data      json.RawMessage     `json:"data"`
	Confirmed map[string]struct{} `json:"confirmed,omitempty"`
}

func (w *whatsmeowService) reserveHistoryDelivery(ctx context.Context) (func(), error) {
	w.historyDeliverySlotsOnce.Do(func() {
		w.historyDeliverySlots = make(chan struct{}, historyDeliveryLimit)
	})
	select {
	case w.historyDeliverySlots <- struct{}{}:
		return func() { <-w.historyDeliverySlots }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (w *whatsmeowService) publishReceiptHistory(ctx context.Context, instance *instance_model.Instance, messageID string, delivery *historyDelivery, send func(context.Context, func(context.Context) error) error, save func() error) error {
	const eventType = "HistorySync"
	eventID := instance.Id + ":" + messageID
	if delivery.Confirmed == nil {
		delivery.Confirmed = make(map[string]struct{})
	}
	payload, err := json.Marshal(map[string]any{
		"event": eventType, "data": delivery.Data, "historyNotificationId": messageID,
		"instanceId": instance.Id, "instanceToken": instance.Token, "instanceName": instance.Name,
	})
	if err != nil {
		return err
	}
	var deliveryErr error
	attempt := func(kind, endpoint, destination string, publish func(context.Context) error) {
		// Keep a stable destination identity without writing a broker URL or webhook token alongside the media.
		digest := sha256.Sum256([]byte(kind + "\x00" + endpoint + "\x00" + destination))
		key := fmt.Sprintf("%x", digest)
		if _, confirmed := delivery.Confirmed[key]; confirmed {
			return
		}
		// The transaction has a separate budget, so a successful response
		// at the publisher deadline can still release its read fence.
		fence, release := context.WithTimeout(ctx, historyDeliveryTimeout+time.Second)
		fenceDeadline, _ := fence.Deadline()
		attemptCtx, cancel := context.WithDeadline(fence, fenceDeadline.Add(-time.Second))
		confirmed := false
		err := send(fence, func(context.Context) error {
			if err := attemptCtx.Err(); err != nil {
				return err
			}
			err := publish(attemptCtx)
			confirmed = err == nil
			return err
		})
		cancel()
		release()
		// The fence does not write durable state. A closing error does
		// not invalidate the acceptance already returned by a destination.
		if !confirmed {
			if err == nil {
				err = ErrQRPairingPending
			}
			deliveryErr = errors.Join(deliveryErr, err)
			return
		}
		delivery.Confirmed[key] = struct{}{}
		if err := save(); err != nil {
			delete(delivery.Confirmed, key)
			deliveryErr = errors.Join(deliveryErr, err)
		}
	}
	publish := func(producer producer_interfaces.Producer, kind, endpoint, destination string) {
		attempt(kind, endpoint, destination, func(ctx context.Context) error {
			publisher, ok := producer.(historyPublisher)
			if !ok {
				return errors.New("history producer cannot confirm publication")
			}
			return publisher.PublishHistory(ctx, destination, payload, eventID)
		})
	}
	if w.receiptHistorySubscribed(instance) {
		queueName := instanceHistorySubject(instance)
		if historyDestinationEnabled(instance.RabbitmqEnable) {
			publish(w.rabbitmqProducer, "rabbitmq", w.config.AmqpUrl, queueName)
		}
		if historyDestinationEnabled(instance.NatsEnable) {
			publish(w.natsProducer, "nats", w.config.NatsUrl, queueName)
		}
		if historyDestinationEnabled(instance.WebSocketEnable) {
			publish(w.websocketProducer, "websocket", "", instance.Id)
		}
		if instance.Webhook != "" && instance.Webhook != "disabled" {
			webhook, ok := w.webhookProducer.(confirmedWebhook)
			if !ok {
				deliveryErr = errors.Join(deliveryErr, errors.New("history webhook cannot confirm delivery"))
			} else {
				for _, endpoint := range webhook.HistoryDestinations(instance.Webhook) {
					attempt("webhook", endpoint, "", func(ctx context.Context) error {
						return webhook.DeliverHistory(ctx, payload, endpoint, eventID)
					})
				}
			}
		}
	}
	if w.receiptHistoryAMQPGlobal() {
		publish(w.rabbitmqProducer, "rabbitmq", w.config.AmqpUrl, "historysync")
	}
	if w.receiptHistoryNATSGlobal() {
		publish(w.natsProducer, "nats", w.config.NatsUrl, "historysync")
	}
	return deliveryErr
}

func (w *whatsmeowService) receiptHistorySubscribed(instance *instance_model.Instance) bool {
	subscriptions := w.eventSubscriptions(instance)
	return contains(subscriptions, "ALL") || contains(subscriptions, "HISTORY_SYNC")
}

func (w *whatsmeowService) hasHistoryDestination(instance *instance_model.Instance) bool {
	if w.receiptHistoryAMQPGlobal() || w.receiptHistoryNATSGlobal() {
		return true
	}
	return w.receiptHistorySubscribed(instance) &&
		(historyDestinationEnabled(instance.RabbitmqEnable) || historyDestinationEnabled(instance.NatsEnable) ||
			historyDestinationEnabled(instance.WebSocketEnable) || (instance.Webhook != "" && instance.Webhook != "disabled"))
}

func (w *whatsmeowService) receiptHistoryAMQPGlobal() bool {
	return w.config.AmqpGlobalEnabled && (utils.Find(w.config.AmqpSpecificEvents, "HistorySync") ||
		len(w.config.AmqpSpecificEvents) == 0 && utils.Find(w.config.AmqpGlobalEvents, "HISTORY_SYNC"))
}

func (w *whatsmeowService) receiptHistoryNATSGlobal() bool {
	return w.config.NatsGlobalEnabled && utils.Find(w.config.NatsGlobalEvents, "HISTORY_SYNC")
}

func instanceHistorySubject(instance *instance_model.Instance) string {
	return instance.Id + ".historysync"
}

func (w *whatsmeowService) ConfigureReceiptHistory(ctx context.Context, desired *instance_model.Instance, preserveWebhook bool) error {
	return w.WithQRInstanceLifecycle(ctx, desired.Id, func() error {
		if value, active := w.instanceWrites.Load(desired.Id); active {
			writes := value.(*instanceWrites)
			if err := lockQRWrite(ctx, &writes.historyRoutes); err != nil {
				return err
			}
			defer writes.historyRoutes.Unlock()
		}
		current, err := w.instanceRepository.GetInstanceByIDContext(ctx, desired.Id)
		if err != nil {
			return err
		}
		if current.Jid == "" && current.PendingPairingJID == nil && w.config.QRPairingReceipts {
			current = nil // Global coverage is required before a new pairing.
		}
		if err := w.validateReceiptHistoryRoutes(ctx, desired, current); err != nil {
			return err
		}
		return w.instanceRepository.UpdateConnectionSettings(ctx, desired, preserveWebhook)
	})
}

func (w *whatsmeowService) validateReceiptHistoryRoutes(ctx context.Context, instance, current *instance_model.Instance) error {
	var subjects []string
	instanceHistoryEnabled := func(inst *instance_model.Instance) bool {
		return inst != nil && historyDestinationEnabled(inst.NatsEnable) && w.receiptHistorySubscribed(inst)
	}
	if instanceHistoryEnabled(instance) && !instanceHistoryEnabled(current) {
		subjects = append(subjects, instanceHistorySubject(instance))
	}
	if current == nil && w.receiptHistoryNATSGlobal() {
		subjects = append(subjects, "historysync")
	}
	if len(subjects) == 0 {
		return nil
	}
	publisher, ok := w.natsProducer.(interface {
		ValidateHistory(context.Context, string) error
	})
	if !ok {
		return errors.New("NATS history publisher is unconfigured")
	}
	ctx, cancel := context.WithTimeout(ctx, historyDatabaseTimeout)
	defer cancel()
	for _, subject := range subjects {
		if err := publisher.ValidateHistory(ctx, subject); err != nil {
			return fmt.Errorf("cannot enable receipt-backed history on NATS subject %q: %w", subject, err)
		}
	}
	return nil
}

func historyDestinationEnabled(value string) bool {
	return value == "enabled" || value == "true"
}
