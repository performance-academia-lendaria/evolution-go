package whatsmeow_service

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	producer_interfaces "github.com/evolution-foundation/evolution-go/pkg/events/interfaces"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/evolution-foundation/evolution-go/pkg/utils"
	"golang.org/x/net/idna"
	"gorm.io/gorm"
)

type logoutPublisher interface {
	PublishLogout(context.Context, string, []byte, string) error
}

type confirmedLogoutWebhook interface {
	HistoryDestinations(string) []string
	DeliverLogoutWithRequestFence(context.Context, []byte, string, string, func(bool, func() error) error, ...func(string) error) error
}

type logoutSend func(context.Context, []byte, string, func(bool, func() error) error, func(string) error) error

type logoutDestination struct {
	key        string
	webhookKey string
	global     bool
	send       logoutSend
}

// There are three instance transports, two webhook endpoints and two
// global broker routes. Every route gets its own send and commit budget.
const maxLogoutDestinations = 7
const logoutWorkTimeout = maxLogoutDestinations*(historyDeliveryTimeout+time.Second+historyDatabaseTimeout) +
	historyDeliveryTimeout + time.Second + 4*historyDatabaseTimeout // One destination may require a metadata refresh.
const logoutClaimLease = logoutWorkTimeout + 15*time.Second
const logoutWorkerLimit = 4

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
	ticker := time.NewTicker(2 * time.Second)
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
	job, err := w.instanceRepository.ClaimQRLogoutNotification(claim, owner, logoutClaimLease)
	stop()
	if err != nil || job == nil {
		return false, err
	}

	work, cancel := context.WithTimeout(ctx, logoutWorkTimeout)
	defer cancel()
	err = w.deliverQRLogout(work, job)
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
	var savedPayloads map[string]string
	if job.WebhookPayloads != "" {
		if err := json.Unmarshal([]byte(job.WebhookPayloads), &savedPayloads); err != nil {
			return err
		}
	}
	var instance *instance_model.Instance
	onConnect := job.OnConnect
	read, stop := context.WithTimeout(ctx, historyDatabaseTimeout)
	var err error
	rememberRoute := func(current *instance_model.Instance) error {
		instance = current
		return nil
	}
	if len(savedPayloads) == 0 {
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
	var pinnedWebhookPayloads sync.Map
	var webhookWrites sync.Map
	for key, body := range savedPayloads {
		pinnedWebhookPayloads.Store(key, body)
	}
	for _, destination := range w.logoutDestinations(instance) {
		if confirmed[destination.key] {
			continue
		}
		deliveryID := eventID
		webhook := destination.webhookKey != ""
		redirectPrefix := "redirect:instance:"
		if destination.global {
			redirectPrefix = "redirect:global:"
		}
		mergedWebhooks := webhook && !destination.global && w.config.WebhookUrl == instance.Webhook
		if webhook && job.UseDestinationWebhookKeys {
			deliveryID = fmt.Sprintf("%x", sha256.Sum256([]byte(eventID+"\x00"+destination.webhookKey)))
			if _, pinned := pinnedWebhookPayloads.Load(deliveryID); !pinned {
				original, found := pinnedWebhookPayloads.Load(redirectPrefix + destination.webhookKey)
				if !found && mergedWebhooks {
					original, found = pinnedWebhookPayloads.Load("redirect:global:" + destination.webhookKey)
				}
				if found {
					deliveryID = original.(string)
				}
			}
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
			recordRedirect := func(target string) error {
				if !job.UseDestinationWebhookKeys {
					return nil
				}
				alias := redirectPrefix + logoutWebhookKey(target)
				if alias == redirectPrefix+destination.webhookKey {
					return nil
				}
				if _, exists := pinnedWebhookPayloads.Load(alias); exists {
					return nil
				}
				if err := w.instanceRepository.SaveQRLogoutWebhookAlias(send, job, alias, deliveryID); err != nil {
					return err
				}
				pinnedWebhookPayloads.LoadOrStore(alias, deliveryID)
				return nil
			}
			return destination.send(send, attempt.body, deliveryID, func(requestWrite bool, dispatch func() error) error {
				var newSnapshot bool
				if requestWrite && webhook && !dispatched.Load() {
					value, _ := webhookWrites.LoadOrStore(deliveryID, make(chan struct{}, 1))
					gate := value.(chan struct{})
					select {
					case gate <- struct{}{}:
						defer func() { <-gate }()
					case <-send.Done():
						return send.Err()
					}
					pinned, found := pinnedWebhookPayloads.Load(deliveryID)
					if !found {
						saved, created, err := w.instanceRepository.PinQRLogoutWebhookPayload(send, job, deliveryID, string(attempt.body), func(current *instance_model.Instance, metadata *bool) error {
							if err := checkRoute(current); err != nil {
								return err
							}
							return checkPayload(metadata)
						})
						if err != nil {
							return err
						}
						pinnedWebhookPayloads.Store(deliveryID, saved)
						pinned = saved
						newSnapshot = created
					}
					if pinned.(string) != string(attempt.body) {
						return qrLogoutPayloadChanged{pinnedBody: pinned.(string)}
					}
				}
				// Revalidate the route after the snapshot transaction has committed.
				if webhook {
					err := w.instanceRepository.WithQRLogoutRoute(hold, job, func(current *instance_model.Instance) error {
						if err := checkRoute(current); err != nil {
							return err
						}
						if requestWrite {
							dispatched.Store(true)
						}
						return dispatch()
					})
					if err != nil && newSnapshot && !dispatched.Load() {
						cleanup, stop := context.WithTimeout(ctx, historyDatabaseTimeout)
						discardErr := w.instanceRepository.DiscardUnsentQRLogoutWebhookPayload(cleanup, job, deliveryID, string(attempt.body))
						stop()
						if discardErr != nil {
							return errors.Join(err, discardErr)
						}
						pinnedWebhookPayloads.Delete(deliveryID)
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
			}, recordRedirect)
		}
		attempt := qrLogoutPayload{body: payload, onConnect: onConnect}
		if webhook {
			if pinned, found := pinnedWebhookPayloads.Load(deliveryID); found {
				attempt.body = []byte(pinned.(string))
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
			deliveryErr = errors.Join(deliveryErr, err)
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
		return err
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
		key := fmt.Sprintf("%x", sha256.Sum256([]byte(kind+"\x00"+endpoint+"\x00"+address)))
		destination := logoutDestination{key: key, send: send}
		if kind == "webhook" {
			destination.webhookKey = logoutWebhookKey(endpoint)
			destination.global = endpoint != instance.Webhook
		}
		destinations = append(destinations, destination)
	}
	publish := func(producer producer_interfaces.Producer, kind, endpoint, address string) {
		add(kind, endpoint, address, func(ctx context.Context, payload []byte, eventID string, authorize func(bool, func() error) error, _ func(string) error) error {
			target, ok := producer.(logoutPublisher)
			if !ok {
				return errors.New("configured producer cannot confirm a logout")
			}
			accepted := false
			err := authorize(true, func() error {
				err := target.PublishLogout(ctx, address, payload, eventID)
				accepted = err == nil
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
		if instance.RabbitmqEnable == "enabled" {
			publish(w.rabbitmqProducer, "rabbitmq", w.config.AmqpUrl, subject)
		}
		if instance.NatsEnable == "enabled" {
			publish(w.natsProducer, "nats", w.config.NatsUrl, subject)
		}
		if historyDestinationEnabled(instance.WebSocketEnable) {
			publish(w.websocketProducer, "websocket", "", instance.Id)
		}
		if instance.Webhook != "" && instance.Webhook != "disabled" {
			webhook, ok := w.webhookProducer.(confirmedLogoutWebhook)
			if !ok {
				add("webhook", instance.Webhook, "", func(context.Context, []byte, string, func(bool, func() error) error, func(string) error) error {
					return errors.New("configured webhook cannot confirm a logout")
				})
			} else {
				for _, endpoint := range webhook.HistoryDestinations(instance.Webhook) {
					add("webhook", endpoint, "", func(ctx context.Context, payload []byte, eventID string, authorize func(bool, func() error) error, redirect func(string) error) error {
						return webhook.DeliverLogoutWithRequestFence(ctx, payload, endpoint, eventID, authorize, redirect)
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

func logoutWebhookKey(endpoint string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte("webhook\x00"+logoutWebhookEndpoint(endpoint)+"\x00")))
}

func logoutWebhookEndpoint(endpoint string) string {
	target, err := url.Parse(endpoint)
	if err != nil || target.Host == "" || target.Opaque != "" {
		return endpoint
	}
	target.Host = strings.TrimSuffix(target.Host, ":")
	if !strings.Contains(target.Hostname(), ":") {
		host, err := idna.Lookup.ToASCII(target.Hostname())
		if err == nil {
			target.Host = strings.ToLower(host) + strings.TrimPrefix(target.Host, target.Hostname())
		}
	}
	port := target.Port()
	if (target.Scheme == "http" && port == "80") || (target.Scheme == "https" && port == "443") {
		target.Host = strings.TrimSuffix(target.Host, ":"+port)
	}
	if target.Path == "" {
		target.Path = "/"
	}
	target.Fragment, target.RawFragment = "", ""
	if target.User != nil {
		target.User = url.User(target.User.Username())
	}
	return target.String()
}
