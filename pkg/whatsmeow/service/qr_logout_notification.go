package whatsmeow_service

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	producer_interfaces "github.com/evolution-foundation/evolution-go/pkg/events/interfaces"
	webhook_producer "github.com/evolution-foundation/evolution-go/pkg/events/webhook"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/utils"
	"gorm.io/gorm"
)

type logoutPublisher interface {
	PublishLogout(context.Context, string, []byte, string) error
}

type confirmedLogoutWebhook interface {
	HistoryDestinations(string) []string
	DeliverLogoutWithRequestFence(context.Context, []byte, string, string, func(bool, func() error) error) error
}

type logoutSend func(context.Context, []byte, string, func(bool, func() error) error) error

type logoutDestination struct {
	key     string
	webhook bool
	send    logoutSend
}

// There are three instance transports, two webhook endpoints and two
// global broker routes. Every route gets its own send and commit budget.
const maxLogoutDestinations = 7
const logoutWorkTimeout = maxLogoutDestinations*(historyDeliveryTimeout+time.Second+historyDatabaseTimeout) +
	historyDeliveryTimeout + time.Second + 4*historyDatabaseTimeout // One destination may require a metadata refresh.
const logoutClaimLease = logoutWorkTimeout + 15*time.Second
const logoutWorkerLimit = 4
const logoutPollInterval = 2 * time.Second

// Leave room for an eight-second retried handoff, rollback and rescheduling.
const logoutIntentPollTimeout = 12 * time.Second

type qrLogoutPayloadChanged struct {
	onConnect  *bool
	pinnedBody string
}

type qrLogoutPayload struct {
	body      []byte
	onConnect *bool
}

func (qrLogoutPayloadChanged) Error() string { return "QR logout payload changed before delivery" }

type qrLogoutWebSocketFailure struct{ cause error }

func (e *qrLogoutWebSocketFailure) Error() string { return e.cause.Error() }
func (e *qrLogoutWebSocketFailure) Unwrap() error { return e.cause }

// RecoverQRLogoutNotifications only uses the instance ledger and event
// producers. It can deliver committed notices before opening the device store.
func RecoverQRLogoutNotifications(ctx context.Context, stopClaims <-chan struct{}, cfg *config.Config, instances instance_repository.InstanceRepository,
	rabbitmq, webhook, websocket, nats producer_interfaces.Producer, logger *logger_wrapper.LoggerManager,
) {
	worker := &whatsmeowService{
		config: cfg, instanceRepository: instances, rabbitmqProducer: rabbitmq, webhookProducer: webhook,
		websocketProducer: websocket, natsProducer: nats, loggerWrapper: logger,
	}
	worker.resumeQRLogoutNotificationsUntil(ctx, cfg.ClientName, stopClaims)
}

func (w *whatsmeowService) resumeQRLogoutNotifications(ctx context.Context, owner string) {
	w.resumeQRLogoutNotificationsUntil(ctx, owner, nil)
}

func (w *whatsmeowService) resumeQRLogoutNotificationsUntil(ctx context.Context, owner string, stopClaims <-chan struct{}) {
	var workers sync.WaitGroup
	workers.Go(func() {
		w.drainQRLogoutWork(ctx, owner, stopClaims, func(ctx context.Context, owner string) (bool, error) {
			return false, w.resumeQRLogoutFallbacks(ctx, owner, stopClaims)
		})
	})
	workers.Go(func() {
		var cursor instance_repository.QRLogoutIntentCursor
		w.drainQRLogoutWork(ctx, owner, stopClaims, func(ctx context.Context, owner string) (bool, error) {
			move, stop := context.WithTimeout(ctx, logoutIntentPollTimeout)
			defer stop()
			return w.instanceRepository.PromoteQRLogoutIntent(move, owner, &cursor)
		})
	})
	for range logoutWorkerLimit {
		workers.Go(func() { w.drainQRLogoutWork(ctx, owner, stopClaims, w.deliverNextQRLogout) })
	}
	workers.Wait()
}

func (w *whatsmeowService) drainQRLogoutWork(ctx context.Context, owner string, stopClaims <-chan struct{}, next func(context.Context, string) (bool, error)) {
	ticker := time.NewTicker(logoutPollInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		select {
		case <-stopClaims:
			return
		default:
		}
		claimed, err := next(ctx, owner)
		if err != nil && ctx.Err() == nil {
			w.loggerWrapper.GetLogger(owner).LogWarn("QR logout notification remains pending")
		}
		if claimed {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-stopClaims:
			return
		case <-ticker.C:
		}
	}
}

func (w *whatsmeowService) deliverNextQRLogout(ctx context.Context, owner string) (bool, error) {
	claim, stop := context.WithTimeout(ctx, historyDatabaseTimeout)
	claimNotice := w.instanceRepository.ClaimQRLogoutNotification
	if local, ok := w.websocketProducer.(interface{ LogoutWebSocketReceivers() ([]string, bool) }); ok {
		instanceIDs, broadcast := local.LogoutWebSocketReceivers()
		if broadcast || len(instanceIDs) != 0 {
			claimNotice = func(ctx context.Context, owner string, lease time.Duration) (*instance_model.QRLogoutNotification, error) {
				return w.instanceRepository.ClaimQRLogoutWithWebSocketReceivers(ctx, owner, lease, instanceIDs, broadcast)
			}
		}
	}
	job, err := claimNotice(claim, owner, logoutClaimLease)
	stop()
	if err != nil || job == nil {
		return false, err
	}

	work, cancel := context.WithTimeout(ctx, logoutWorkTimeout)
	defer cancel()
	err = w.deliverQRLogout(work, job)
	_, onlyWebSocketFailed := err.(*qrLogoutWebSocketFailure)
	if onlyWebSocketFailed {
		retry, stop := context.WithTimeout(ctx, historyDatabaseTimeout)
		defer stop()
		// A new claim ID jitters the deadline across one polling interval.
		// Workers without local subscribers must not win at the same phase indefinitely.
		jitterMillis := int64(binary.BigEndian.Uint16(job.NotificationClaimID[:2])) % logoutPollInterval.Milliseconds()
		delay := time.Second + time.Duration(jitterMillis)*time.Millisecond
		return true, w.instanceRepository.RetryQRLogoutWebSocket(retry, job, delay)
	}
	if errors.Is(err, instance_repository.ErrQRLogoutMetadataBusy) {
		retry, stop := context.WithTimeout(ctx, historyDatabaseTimeout)
		defer stop()
		return true, w.instanceRepository.RetryQRLogoutNotification(retry, job)
	}
	if !errors.Is(err, instance_repository.ErrQRLogoutAssignmentChanged) {
		return true, err
	}
	ack, stop := context.WithTimeout(ctx, historyDatabaseTimeout)
	defer stop()
	return true, w.instanceRepository.CompleteQRLogoutNotification(ack, job, func(*instance_model.Instance) error {
		// If the exact assignment reappeared, retry against its routes.
		return ErrQRPairingPending
	})
}

func (w *whatsmeowService) deliverQRLogout(ctx context.Context, job *instance_model.QRLogoutNotification) error {
	var instance *instance_model.Instance
	onConnect := job.OnConnect
	read, stop := context.WithTimeout(ctx, historyDatabaseTimeout)
	var err error
	rememberRoute := func(current *instance_model.Instance) error {
		instance = current
		return nil
	}
	if job.WebhookPayload == "" {
		err = w.instanceRepository.WithQRLogoutAssignment(read, job, func(current *instance_model.Instance, metadata *bool) error {
			onConnect = metadata
			return rememberRoute(current)
		})
	} else {
		err = w.instanceRepository.WithQRLogoutRoute(read, job, rememberRoute)
	}
	stop()
	if err != nil {
		return err
	}
	if w.userInfoCache != nil {
		w.userInfoCache.Delete(instance.Token)
	}

	payload, err := logoutPayload(instance, onConnect)
	if err != nil {
		return err
	}
	proof := job.QRHistoryRevocation
	eventID := fmt.Sprintf("%x", sha256.Sum256([]byte(proof.InstanceID.String()+"\x00"+proof.AuthStoreID.String()+
		"\x00"+proof.AuthGeneration.String()+"\x00"+proof.JID+"\x00"+proof.CredentialFingerprint)))
	confirmed := make(map[string]bool)
	if err := json.Unmarshal([]byte(job.NotificationConfirmedDestinations), &confirmed); err != nil {
		return err
	}
	if confirmed == nil {
		confirmed = make(map[string]bool)
	}

	checkRoute := func(current *instance_model.Instance) error {
		if current.Token != instance.Token || current.Name != instance.Name || current.Events != instance.Events ||
			current.Webhook != instance.Webhook || current.RabbitmqEnable != instance.RabbitmqEnable ||
			current.NatsEnable != instance.NatsEnable || current.WebSocketEnable != instance.WebSocketEnable {
			return ErrQRPairingPending
		}
		return nil
	}
	var deliveryErr error
	var websocketErr *qrLogoutWebSocketFailure
	var progressErr error
	saveProgress := func() error {
		progress, err := json.Marshal(confirmed)
		if err != nil {
			return err
		}
		job.NotificationConfirmedDestinations = string(progress)
		save, stop := context.WithTimeout(ctx, historyDatabaseTimeout)
		defer stop()
		return w.instanceRepository.SaveQRLogoutProgress(save, job, job.NotificationConfirmedDestinations)
	}
	var pinnedWebhookPayload atomic.Pointer[string]
	webhookWrite := make(chan struct{}, 1)
	if job.WebhookPayload != "" {
		pinnedWebhookPayload.Store(&job.WebhookPayload)
	}
	for _, destination := range w.logoutDestinations(instance) {
		if confirmed[destination.key] {
			continue
		}
		sendDestination := func(attempt qrLogoutPayload) error {
			hold, cancel := context.WithTimeout(ctx, historyDeliveryTimeout+time.Second)
			defer cancel()
			deadline, _ := hold.Deadline()
			send, stop := context.WithDeadline(hold, deadline.Add(-time.Second))
			defer stop()
			var dispatched atomic.Bool
			checkPayload := func(metadata *bool) error {
				if metadata != nil && (attempt.onConnect == nil || *metadata != *attempt.onConnect) {
					return qrLogoutPayloadChanged{onConnect: metadata}
				}
				return nil
			}
			validatePayload := func(current *instance_model.Instance, metadata *bool) error {
				if err := checkRoute(current); err != nil {
					return err
				}
				return checkPayload(metadata)
			}
			return destination.send(send, attempt.body, eventID, func(requestWrite bool, dispatch func() error) error {
				var newSnapshot bool
				if requestWrite && destination.webhook && !dispatched.Load() {
					select {
					case webhookWrite <- struct{}{}:
						defer func() { <-webhookWrite }()
					case <-send.Done():
						return send.Err()
					}
					pinned := pinnedWebhookPayload.Load()
					if pinned == nil {
						saved, created, err := w.instanceRepository.PinQRLogoutWebhookPayload(send, job, string(attempt.body), validatePayload)
						if err != nil {
							return err
						}
						if created {
							// A prepared body cannot survive a failed authorization as a finalized body.
							if err := w.instanceRepository.FinalizeQRLogoutWebhookPayload(send, job, saved, validatePayload); err != nil {
								return err
							}
						}
						pinnedWebhookPayload.Store(&saved)
						pinned = &saved
						newSnapshot = created
					}
					if *pinned != string(attempt.body) {
						return qrLogoutPayloadChanged{pinnedBody: *pinned}
					}
				}
				if destination.webhook {
					write := func(current *instance_model.Instance) error {
						if err := checkRoute(current); err != nil {
							return err
						}
						if requestWrite {
							dispatched.Store(true)
						}
						return dispatch()
					}
					var err error
					if newSnapshot {
						err = w.instanceRepository.WithQRLogoutAssignment(hold, job, func(current *instance_model.Instance, metadata *bool) error {
							if err := checkPayload(metadata); err != nil {
								return err
							}
							return write(current)
						})
					} else {
						// A body that may already have been sent stays fixed for this key.
						err = w.instanceRepository.WithQRLogoutRoute(hold, job, write)
					}
					if err != nil && newSnapshot && !dispatched.Load() {
						cleanup, stop := context.WithTimeout(ctx, historyDatabaseTimeout)
						discardErr := w.instanceRepository.DiscardUnsentQRLogoutWebhookPayload(cleanup, job, string(attempt.body))
						stop()
						if discardErr != nil {
							return errors.Join(err, discardErr)
						}
						pinnedWebhookPayload.Store(nil)
					}
					return err
				}
				return w.instanceRepository.WithQRLogoutAssignment(hold, job, func(current *instance_model.Instance, metadata *bool) error {
					if err := checkRoute(current); err != nil {
						return err
					}
					if requestWrite && !dispatched.Load() {
						if err := checkPayload(metadata); err != nil {
							return err
						}
						// Redirects recheck the route but keep the original body and key.
						dispatched.Store(true)
					}
					return dispatch()
				})
			})
		}
		attempt := qrLogoutPayload{body: payload, onConnect: onConnect}
		if destination.webhook {
			if pinned := pinnedWebhookPayload.Load(); pinned != nil {
				attempt.body = []byte(*pinned)
			}
		}
		err := sendDestination(attempt)
		var changed qrLogoutPayloadChanged
		if errors.As(err, &changed) {
			// Rebuild once for the current destination. Earlier timeouts must
			// not spend the time reserved for destinations still to be tried.
			if progressErr != nil {
				progressErr = saveProgress()
			}
			if changed.pinnedBody != "" {
				attempt.body = []byte(changed.pinnedBody)
			} else {
				onConnect = changed.onConnect
				payload, err = logoutPayload(instance, onConnect)
				if err != nil {
					return err
				}
				attempt = qrLogoutPayload{body: payload, onConnect: onConnect}
			}
			err = sendDestination(attempt)
		}
		if errors.Is(err, instance_repository.ErrQRLogoutAssignmentChanged) {
			return err
		}
		if err != nil {
			var failedWrite *qrLogoutWebSocketFailure
			if errors.As(err, &failedWrite) {
				websocketErr = failedWrite
			} else {
				deliveryErr = errors.Join(deliveryErr, err)
			}
			continue
		}

		// An accepted send stays accepted even if closing the read fence
		// failed. Persist it before trying a different destination.
		confirmed[destination.key] = true
		progressErr = saveProgress()
		if errors.Is(progressErr, gorm.ErrRecordNotFound) {
			return progressErr
		}
	}
	if progressErr != nil {
		progressErr = saveProgress()
	}
	if err := errors.Join(deliveryErr, progressErr); err != nil {
		if websocketErr != nil {
			return errors.Join(err, websocketErr)
		}
		return err
	}
	if websocketErr != nil {
		// The short retry applies only when the other routes and their
		// progress writes succeeded. Their own failures keep the usual lease.
		return websocketErr
	}
	check, cancel := context.WithTimeout(ctx, historyDatabaseTimeout)
	defer cancel()
	return w.instanceRepository.CompleteQRLogoutNotification(check, job, checkRoute)
}

func logoutPayload(instance *instance_model.Instance, onConnect *bool) ([]byte, error) {
	data := map[string]any{"Reason": historyRevocationReason, "reason": historyRevocationReason.String()}
	if onConnect != nil {
		data["OnConnect"] = *onConnect
	}
	return json.Marshal(map[string]any{
		"event": "LoggedOut", "instanceToken": instance.Token, "instanceId": instance.Id, "instanceName": instance.Name,
		"data": data,
	})
}

func (w *whatsmeowService) logoutDestinations(instance *instance_model.Instance) []logoutDestination {
	var destinations []logoutDestination
	add := func(kind, endpoint, address string, send logoutSend) {
		if kind == "webhook" {
			endpoint = webhook_producer.DestinationIdentity(endpoint)
		}
		key := fmt.Sprintf("%x", sha256.Sum256([]byte(kind+"\x00"+endpoint+"\x00"+address)))
		destinations = append(destinations, logoutDestination{key: key, webhook: kind == "webhook", send: send})
	}
	publish := func(producer producer_interfaces.Producer, kind, endpoint, address string) {
		add(kind, endpoint, address, func(ctx context.Context, payload []byte, eventID string, authorize func(bool, func() error) error) error {
			target, ok := producer.(logoutPublisher)
			if !ok {
				return errors.New("configured producer cannot confirm a logout")
			}
			accepted := false
			err := authorize(true, func() error {
				err := target.PublishLogout(ctx, address, payload, eventID)
				accepted = err == nil
				if err != nil && kind == "websocket" {
					return &qrLogoutWebSocketFailure{cause: err}
				}
				return err
			})
			if accepted {
				return nil
			}
			return err
		})
	}

	subscriptions := w.eventSubscriptions(instance)
	if contains(subscriptions, "ALL") || contains(subscriptions, "CONNECTION") {
		subject := instance.Id + ".loggedout"
		if historyDestinationEnabled(instance.RabbitmqEnable) {
			publish(w.rabbitmqProducer, "rabbitmq", w.config.AmqpUrl, subject)
		}
		if historyDestinationEnabled(instance.NatsEnable) {
			publish(w.natsProducer, "nats", w.config.NatsUrl, subject)
		}
		if historyDestinationEnabled(instance.WebSocketEnable) {
			publish(w.websocketProducer, "websocket", "", instance.Id)
		}
		if instance.Webhook != "" && instance.Webhook != "disabled" {
			webhook, ok := w.webhookProducer.(confirmedLogoutWebhook)
			if !ok {
				add("webhook", instance.Webhook, "", func(context.Context, []byte, string, func(bool, func() error) error) error {
					return errors.New("configured webhook cannot confirm a logout")
				})
			} else {
				for _, endpoint := range webhook.HistoryDestinations(instance.Webhook) {
					add("webhook", endpoint, "", func(ctx context.Context, payload []byte, eventID string, authorize func(bool, func() error) error) error {
						return webhook.DeliverLogoutWithRequestFence(ctx, payload, endpoint, eventID, authorize)
					})
				}
			}
		}
	}
	if w.config.AmqpGlobalEnabled && (utils.Find(w.config.AmqpSpecificEvents, "LoggedOut") ||
		len(w.config.AmqpSpecificEvents) == 0 && utils.Find(w.config.AmqpGlobalEvents, "CONNECTION")) {
		publish(w.rabbitmqProducer, "rabbitmq", w.config.AmqpUrl, "loggedout")
	}
	if w.config.NatsGlobalEnabled && utils.Find(w.config.NatsGlobalEvents, "CONNECTION") {
		publish(w.natsProducer, "nats", w.config.NatsUrl, "loggedout")
	}
	return destinations
}
