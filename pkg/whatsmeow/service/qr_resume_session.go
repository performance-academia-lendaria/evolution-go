package whatsmeow_service

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	webhook_producer "github.com/evolution-foundation/evolution-go/pkg/events/webhook"
	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	instance_repository "github.com/evolution-foundation/evolution-go/pkg/instance/repository"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"github.com/evolution-foundation/evolution-go/pkg/utils"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"golang.org/x/net/proxy"
	"gorm.io/gorm"
)

const (
	savedQRProxyDialTimeout    = 30 * time.Second
	savedQRProxyStartupTimeout = 45 * time.Second
)

var ErrQRSessionRoutingUnsupported = errors.New("saved session uses a broker that can block webhook delivery")

func (w *whatsmeowService) CheckQRSession(ctx context.Context, instanceID, expectedTarget, expectedProxy string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	current, err := w.instanceRepository.GetInstanceByIDContext(ctx, instanceID)
	if err != nil {
		return false, err
	}
	if strings.TrimSpace(w.config.ClientName) == "" || current.ClientName != w.config.ClientName {
		return false, gorm.ErrRecordNotFound
	}
	if qrResumeTarget(current.Jid, current.Webhook) != expectedTarget {
		return false, instance_repository.ErrInstanceWebhookConflict
	}
	expectedProxy, err = w.savedQRProxyFingerprint(current, expectedProxy)
	if err != nil {
		return false, err
	}
	if enabledEventTransport(current.RabbitmqEnable) || enabledEventTransport(current.WebSocketEnable) {
		return false, ErrQRSessionRoutingUnsupported
	}
	current, savedFingerprint, err := w.qualifySavedQRSession(ctx, current, current.Jid, true)
	if err != nil {
		return false, err
	}
	// A worker still dialing or authenticating can block a route change
	// before it has an authenticated session to prove below.
	if expectedProxy != "" {
		if value, found := w.starts.Load(instanceID); found {
			run := value.(*clientRun)
			if !run.matchesSavedQRProxy(expectedProxy) {
				live, observed := run.resumeLiveness(ctx)
				if !observed || live {
					return false, ErrQRPairingPending
				}
			}
		}
	}
	fingerprint, stillCurrent, observed := w.snapshotAuthenticatedSession(ctx, instanceID, current.Jid)
	if !observed {
		return false, ErrQRPairingPending
	}
	if fingerprint == "" {
		return false, nil
	}
	if fingerprint != savedFingerprint {
		return false, ErrQRSessionUnavailable
	}
	// The socket probe ran outside the assignment lock. Qualify the same
	// transport against the latest locked route before giving a ready proof.
	withAssignment := w.instanceRepository.WithQRLegacyAssignment
	if current.HasQRAuthProof() {
		withAssignment = w.instanceRepository.WithQRPromotedDevice
	}
	var connected bool
	err = withAssignment(ctx, current, func(latest *instance_model.Instance) error {
		if latest.Webhook != current.Webhook {
			return instance_repository.ErrInstanceWebhookConflict
		}
		if err := checkSavedQRAssignment(latest, current); err != nil {
			return err
		}
		live := w.myClientPointer.Get(instanceID)
		if live == nil || (!latest.Connected && expectedProxy == "") || !stillCurrent() {
			return nil
		}
		run := live.run
		if run == nil || run.socket.Load() != live.WAClient {
			return ErrQRPairingPending
		}
		socketConnected, socketObserved := run.probeSocket(ctx, live.WAClient)
		if !socketObserved {
			return ErrQRPairingPending
		}
		if !socketConnected || w.myClientPointer.Get(instanceID) != live {
			return nil
		}
		if !run.matchesSavedQRProxy(expectedProxy) {
			return ErrQRPairingPending
		}
		if !latest.Connected {
			return nil
		}
		settings := live.deliverySettings.Load()
		connected = settings != nil && settings.Webhook == latest.Webhook &&
			hasQRMessageSubscription(settings) && w.hasQRWebhookDelivery(settings) &&
			receiptDeliveryReady(run, latest.HasQRAuthProof()) && stillCurrent()
		return ctx.Err()
	})
	return err == nil && connected, err
}

func qrResumeTarget(jid, callback string) string {
	digest := sha256.Sum256([]byte(jid + "\n" + callback))
	return hex.EncodeToString(digest[:])
}

func receiptDeliveryReady(run *clientRun, receiptBacked bool) bool {
	if run == nil || run.receiptSession == nil {
		return !receiptBacked
	}
	select {
	case <-run.receiptSession.ready:
		return !run.receiptSession.historyRevoked.Load()
	default:
		return false
	}
}

// qualifySavedQRSession runs after any previous worker has retired. At that
// point its late logout writes are visible and the caller still holds lifecycle.
func (w *whatsmeowService) qualifySavedQRSession(ctx context.Context, expected *instance_model.Instance, jid string, requireMessages bool) (*instance_model.Instance, string, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	current, err := w.instanceRepository.GetInstanceByIDContext(ctx, expected.Id)
	if err != nil {
		return nil, "", err
	}
	if strings.TrimSpace(w.config.ClientName) == "" || current.ClientName != w.config.ClientName ||
		!canResumeQRSession(current, jid) || requireMessages && !w.hasQRWebhookDelivery(current) {
		return nil, "", ErrQRSessionUnavailable
	}
	if current.Webhook != expected.Webhook {
		return nil, "", instance_repository.ErrInstanceWebhookConflict
	}
	if current.Events != expected.Events || current.Proxy != expected.Proxy {
		return nil, "", ErrQRPairingPending
	}
	if w.config.QRReceiptSchemasUnavailable && w.usesReceiptStore(current) {
		return nil, "", ErrQRPairingPending
	}
	var device *store.Device
	if current.HasQRAuthProof() {
		var container *qrauth.DeviceStore
		container, err = w.openCredentialStore(ctx, true)
		if err == nil {
			device, err = w.restoreReceiptDevice(ctx, container, current, func(locked *instance_model.Instance) error {
				return checkSavedQRAssignment(locked, current)
			})
		}
	} else {
		device, err = w.loadSavedLegacyDevice(ctx, nil, current)
	}
	if err != nil {
		if errors.Is(err, qrauth.ErrPairingProof) || errors.Is(err, qrauth.ErrHistoryRevoked) ||
			errors.Is(err, instance_repository.ErrQRPairingCredentialUncertain) ||
			errors.Is(err, instance_repository.ErrQRHistoryRevoked) ||
			errors.Is(err, instance_repository.ErrQRCommandConflict) ||
			errors.Is(err, instance_repository.ErrQRDeviceUnlinkPending) || errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, "", ErrQRSessionUnavailable
		}
		return nil, "", err
	}
	if device == nil || device.GetJID().String() != jid {
		return nil, "", ErrQRSessionUnavailable
	}
	return current, qrauth.Fingerprint(device), nil
}

func (w *whatsmeowService) loadSavedLegacyDevice(ctx context.Context, writer *qrauth.DeviceStore, instance *instance_model.Instance) (*store.Device, error) {
	if w.config.PostgresAuthDB != "" || w.exPath == "" {
		if writer == nil {
			var err error
			writer, err = w.openCredentialStore(ctx, false)
			if err != nil {
				return nil, err
			}
		}
		return w.readLegacyQRSessionDevice(ctx, writer, instance, false)
	}

	// Read via the bounded private-cache path. SQLite's shared cache can
	// wait for a table lock after the worker's context has expired.
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	reader, err := w.openUnlinkDeviceStore(ctx)
	if err != nil {
		if !strings.ContainsAny(w.exPath, "?#%") {
			if _, statErr := os.Stat(filepath.Join(w.exPath, "dbdata", "main.db")); errors.Is(statErr, os.ErrNotExist) {
				return nil, ErrQRSessionUnavailable
			}
		}
		return nil, err
	}
	defer reader.Close()
	device, err := w.readLegacyQRSessionDevice(ctx, reader, instance, true)
	if err == nil && device != nil && writer != nil {
		// The reader is disposable. Keep the live SDK's stores and writes
		// on the original runtime container.
		device.SetAllStores(sqlstore.NewSQLStore(writer.Container, device.GetJID()))
		device.LIDs = writer.Container.LIDMap
		device.Container = writer.Container
	}
	return device, err
}

func (w *whatsmeowService) readLegacyQRSessionDevice(ctx context.Context, container *qrauth.DeviceStore, instance *instance_model.Instance, retryContention bool) (*store.Device, error) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	address, err := types.ParseJID(instance.Jid)
	if err != nil || address.IsEmpty() || address.Device == 0 {
		return nil, ErrQRSessionUnavailable
	}
	var device *store.Device
	err = w.instanceRepository.WithQRLegacyDevice(ctx, instance, func(current *instance_model.Instance) error {
		if err := checkSavedQRAssignment(current, instance); err != nil {
			return err
		}
		var readErr error
		if retryContention {
			device, readErr = container.GetUnlinkDevice(ctx, address)
		} else {
			device, readErr = container.GetDevice(ctx, address)
		}
		return readErr
	})
	if err != nil && ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return device, err
}

func (run *clientRun) resumeLiveness(ctx context.Context) (live, observed bool) {
	if ctx.Err() != nil {
		return false, false
	}
	if run.ctx.Err() != nil || run.qrEnding.Load() || run.remoteLogout.Load() {
		return false, true
	}
	if run.awaitingLegacyTerminalEvent() {
		return false, false
	}
	if !run.connectFinished.Load() {
		return true, true
	}
	return run.probeSocket(ctx, run.socket.Load())
}

// A required stored route remains pinned when callers omit the optional fingerprint.
func (w *whatsmeowService) savedQRProxyFingerprint(instance *instance_model.Instance, requested string) (string, error) {
	var proxy ProxyConfig
	if instance.Proxy != "" && json.Unmarshal([]byte(instance.Proxy), &proxy) != nil {
		return "", ErrQRSessionUnavailable
	}
	if !proxy.Required {
		if requested != "" {
			return "", ErrQRSessionUnavailable
		}
		return "", nil
	}
	proxy = w.effectiveProxy(proxy)
	address, err := utils.BuildProxyAddress(proxy.Protocol, proxy.Host, proxy.Port, proxy.Username, proxy.Password)
	if err != nil {
		return "", ErrQRSessionUnavailable
	}
	parsed, err := url.Parse(address)
	if err != nil || parsed.Hostname() == "" {
		return "", ErrQRSessionUnavailable
	}
	port, err := strconv.ParseUint(parsed.Port(), 10, 16)
	if err != nil || port == 0 {
		return "", ErrQRSessionUnavailable
	}
	fingerprint := w.qrSocketProxyFingerprint(proxy, address)
	if requested != "" && requested != fingerprint {
		return "", ErrQRSessionUnavailable
	}
	return fingerprint, nil
}

func (w *whatsmeowService) qrSocketProxyFingerprint(proxy ProxyConfig, address string) string {
	if fingerprint := utils.QRProxyFingerprint(w.config.GlobalApiKey, proxy.Host, proxy.Port,
		proxy.Username, proxy.Password, proxy.Protocol); fingerprint != "" {
		return fingerprint
	}
	// The public QR provisioning fingerprint is unchanged. An unauthenticated
	// route still needs a stable identity within the saved-session worker.
	hash := hmac.New(sha256.New, []byte(w.config.GlobalApiKey))
	hash.Write([]byte("saved-qr-proxy-v1\x00" + address))
	return hex.EncodeToString(hash.Sum(nil))
}

func (w *whatsmeowService) matchesSavedProxy(instance *instance_model.Instance, expected string) bool {
	_, err := w.savedQRProxyFingerprint(instance, expected)
	return err == nil
}

func (w *whatsmeowService) hasQRWebhookDelivery(instance *instance_model.Instance) bool {
	// Queue failures can stop the legacy publisher before the webhook.
	if enabledEventTransport(instance.RabbitmqEnable) || enabledEventTransport(instance.WebSocketEnable) {
		return false
	}
	callback, err := url.Parse(instance.Webhook)
	if err != nil || (callback.Scheme != "http" && callback.Scheme != "https") ||
		callback.Hostname() == "" || callback.User != nil {
		return false
	}
	if port := callback.Port(); port != "" {
		value, err := strconv.ParseUint(port, 10, 16)
		if err != nil || value == 0 {
			return false
		}
	}
	return hasQRMessageSubscription(instance) &&
		webhook_producer.AcceptsSavedCallback(w.config.WebhookSigningOrigin, w.config.WebhookSigningSecret,
			w.config.WebhookSigningPreviousSecret, instance.Id, callback)
}

func enabledEventTransport(value string) bool {
	return value == "enabled" || value == "true"
}

func (w *whatsmeowService) publishSavedQRSession(ctx context.Context, expected *instance_model.Instance, devices *qrauth.DeviceStore, publish func(*instance_model.Instance) bool) bool {
	proofCtx, release := context.WithTimeout(ctx, qrStateWriteTimeout)
	defer release()
	if err := w.lockQRInstance(proofCtx, expected.Id); err != nil {
		return false
	}
	defer w.lifecycles.Unlock(expected.Id)
	accepted := false
	err := w.withSavedQRPublication(proofCtx, expected, devices, func(current *instance_model.Instance) error {
		accepted = publish(current)
		return nil
	})
	return err == nil && accepted
}

func (w *whatsmeowService) withSavedQRPublication(ctx context.Context, expected *instance_model.Instance, devices *qrauth.DeviceStore, use func(*instance_model.Instance) error) error {
	withDevice := w.instanceRepository.WithQRLegacyDevice
	if expected.HasQRAuthProof() {
		withDevice = w.instanceRepository.WithQRPromotedDevice
	}
	return withDevice(ctx, expected, func(current *instance_model.Instance) error {
		if current.ClientName != w.config.ClientName {
			return ErrQRSessionUnavailable
		}
		if expected.HasQRAuthProof() {
			if devices == nil {
				return ErrQRSessionUnavailable
			}
			if _, err := recoverPromotedQRDevice(ctx, devices, current); err != nil {
				return err
			}
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		return use(current)
	})
}

func (cd *ClientData) savedQRBinding() *savedSessionBinding {
	return &savedSessionBinding{
		jid: cd.resumeJID, fingerprint: cd.resumeCredentialFingerprint, proxyFingerprint: cd.resumeProxyFingerprint,
		routing: savedQRRouting(cd.Instance), requireMessages: cd.resumeWithMessages,
	}
}

type savedSessionRouting struct {
	webhook, events, proxy    string
	rabbitmq, nats, websocket string
}

func savedQRRouting(instance *instance_model.Instance) savedSessionRouting {
	return savedSessionRouting{
		webhook: instance.Webhook, events: instance.Events, proxy: instance.Proxy,
		rabbitmq: instance.RabbitmqEnable, nats: instance.NatsEnable, websocket: instance.WebSocketEnable,
	}
}

func sameSavedQRRouting(current, admitted *instance_model.Instance) bool {
	return savedQRRouting(current) == savedQRRouting(admitted)
}

func checkSavedQRAssignment(current, admitted *instance_model.Instance) error {
	if !canResumeQRSession(current, admitted.Jid) {
		return ErrQRSessionUnavailable
	}
	if !sameSavedQRRouting(current, admitted) {
		return ErrQRPairingPending
	}
	return nil
}

// Join only the exact pending request. Its worker still owns credential and
// routing revalidation; a duplicate must not hold lifecycle for another read.
func (w *whatsmeowService) joinsPendingSavedQRResume(id, webhook, jid, proxy string) bool {
	value, found := w.starts.Load(id)
	if !found || w.myClientPointer.Get(id) != nil {
		return false
	}
	run := value.(*clientRun)
	binding := run.resumeBinding.Load()
	return run.resumeJID == jid && run.ctx.Err() == nil && !run.qrEnding.Load() && !run.remoteLogout.Load() &&
		binding != nil && binding.requireMessages && binding.jid == jid &&
		binding.routing.webhook == webhook && (proxy == "" || binding.proxyFingerprint == proxy)
}

type boundedSOCKSProxy struct {
	dialer  proxy.ContextDialer
	timeout time.Duration
}

func (p boundedSOCKSProxy) Dial(network, address string) (net.Conn, error) {
	return p.DialContext(context.Background(), network, address)
}

func (p boundedSOCKSProxy) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	return p.dialer.DialContext(ctx, network, address)
}

func setSavedQRClientProxy(client *whatsmeow.Client, address string, timeout time.Duration) error {
	if !strings.HasPrefix(address, "socks5://") {
		return client.SetProxyAddress(address)
	}
	parsed, err := url.Parse(address)
	if err != nil {
		return err
	}
	dialer, err := proxy.FromURL(parsed, &net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second})
	if err != nil {
		return err
	}
	contextDialer, ok := dialer.(proxy.ContextDialer)
	if !ok {
		return errors.New("SOCKS proxy does not support bounded dialing")
	}
	// The HTTP transport can outlive a canceled WebSocket request while
	// dialing. Bound proxy negotiation inside the dialer as well.
	client.SetSOCKSProxy(boundedSOCKSProxy{dialer: contextDialer, timeout: timeout})
	return nil
}

// The SDK keeps the startup context for the lifetime of a successful socket.
// Disarm the startup timer once the connection finishes.
func connectSavedQRWithProxyDeadline(ctx context.Context, cancel context.CancelFunc, connect func(context.Context) error, timeout time.Duration) error {
	timer := time.AfterFunc(timeout, cancel)
	err := connect(ctx)
	if !timer.Stop() {
		cancel()
		return ctx.Err()
	}
	return err
}

func (run *clientRun) matchesSavedQRProxy(expected string) bool {
	applied := run.socketProxyFingerprint.Load()
	return expected == "" || applied != nil && *applied == expected
}

// reuseSavedQRWorker admits a resume on the current socket. Changing a live
// socket's proxy requires the SDK to hand off pending transport events safely.
func (w *whatsmeowService) reuseSavedQRWorker(ctx context.Context, old *clientRun, cd *ClientData) error {
	jid, socket := old.pairedJID.Load(), old.socket.Load()
	if old.resumeJID != cd.resumeJID &&
		(jid == nil || *jid != cd.resumeJID || socket == nil || !socket.IsLoggedIn()) {
		return ErrQRPairingPending
	}
	var fingerprint string
	if binding := old.resumeBinding.Load(); binding != nil {
		if binding.jid != cd.resumeJID {
			return ErrQRSessionUnavailable
		}
		fingerprint = binding.fingerprint
	} else if socket != nil {
		fingerprint = qrauth.Fingerprint(socket.Store)
	}
	if fingerprint == "" {
		return ErrQRPairingPending
	}
	if cd.resumeCredentialFingerprint != "" && cd.resumeCredentialFingerprint != fingerprint {
		return ErrQRSessionUnavailable
	}
	cd.resumeCredentialFingerprint = fingerprint
	if err := w.prepareSavedQRSession(ctx, cd); err != nil {
		return err
	}
	if !cd.resumeWithMessages {
		return nil
	}
	if !old.dataMu.TryLock() {
		return ErrQRPairingPending
	}
	defer old.dataMu.Unlock()
	live, observed := old.resumeLiveness(ctx)
	if !observed || !live {
		return ErrQRPairingPending
	}
	socket = old.socket.Load()
	if socket != nil && qrauth.Fingerprint(socket.Store) != cd.resumeCredentialFingerprint {
		return ErrQRSessionUnavailable
	}
	current := w.myClientPointer.Get(cd.Instance.Id)
	if binding := old.resumeBinding.Load(); current == nil && binding != nil {
		// The worker may already have read this binding. Join its original
		// admission without changing the settings it is about to publish.
		if !binding.requireMessages || binding.routing != savedQRRouting(cd.Instance) {
			return ErrQRPairingPending
		}
		return nil
	}
	if !old.matchesSavedQRProxy(cd.resumeProxyFingerprint) {
		return ErrQRPairingPending
	}
	binding := cd.savedQRBinding()
	if current == nil {
		old.resumeBinding.Store(binding)
		old.data = cd
		return nil
	}
	if current.run == old && current.WAClient == socket && socket.IsLoggedIn() &&
		old.receiptSession == nil && !cd.Instance.HasQRAuthProof() && !cd.Instance.Connected {
		if _, err := w.confirmSavedLegacySession(ctx, current, cd.Instance, binding, nil); err != nil {
			return err
		}
	}
	proofCtx, cancel := context.WithTimeout(ctx, qrStateWriteTimeout)
	defer cancel()
	return w.withSavedQRPublication(proofCtx, cd.Instance, old.pairingDevices, func(locked *instance_model.Instance) error {
		if err := checkSavedQRAssignment(locked, cd.Instance); err != nil {
			return err
		}
		worker, _ := w.starts.Load(cd.Instance.Id)
		if worker != old || old.ctx.Err() != nil || old.qrEnding.Load() || old.remoteLogout.Load() {
			return ErrQRPairingPending
		}
		old.resumeBinding.Store(binding)
		current.deliverySettings.Store(webhookDeliverySettings(locked))
		return nil
	})
}

type savedLegacyConnectedAttempt struct {
	epoch      uint64
	dispatched bool // accessed by the owner of this claim
}

func (run *clientRun) claimSavedLegacyConnected(epoch uint64) *savedLegacyConnectedAttempt {
	next := &savedLegacyConnectedAttempt{epoch: epoch}
	for run.socketEpoch.Load() == epoch {
		previous := run.savedConnected.Load()
		if previous != nil && previous.epoch >= epoch {
			return nil
		}
		if run.savedConnected.CompareAndSwap(previous, next) {
			return next
		}
	}
	return nil
}

func (run *clientRun) releaseUndispatchedSavedLegacyConnected(attempt *savedLegacyConnectedAttempt) {
	if !attempt.dispatched {
		run.savedConnected.CompareAndSwap(attempt, nil)
	}
}

type savedLegacyConnection struct {
	binding *savedSessionBinding
	current func() bool
	attempt *savedLegacyConnectedAttempt
}

func (binding *savedSessionBinding) sameSocket(other *savedSessionBinding) bool {
	return other != nil && binding.jid == other.jid && binding.fingerprint == other.fingerprint &&
		binding.proxyFingerprint == other.proxyFingerprint && binding.routing.proxy == other.routing.proxy
}

// The receipt-backed worker owns its own connected-state writer. The legacy
// writer verifies the runtime again while the exact assignment is locked.
func (w *whatsmeowService) confirmSavedLegacySession(ctx context.Context, client *MyClient, assignment *instance_model.Instance, binding *savedSessionBinding, eventEpoch *uint64) (*savedLegacyConnection, error) {
	ctx, cancel := context.WithTimeout(ctx, qrStateWriteTimeout)
	defer cancel()
	id := assignment.Id
	var verified *savedLegacyConnection
	sameEpoch := func() bool { return eventEpoch == nil || client.run.socketEpoch.Load() == *eventEpoch }
	err := w.instanceRepository.ConfirmQRLegacySession(ctx, assignment, func(current *instance_model.Instance) error {
		if !sameEpoch() || !canResumeQRSession(current, binding.jid) {
			return ErrQRSessionUnavailable
		}
		routing := savedQRRouting(current)
		if eventEpoch != nil {
			// A settings change can replace delivery for the same companion
			// while it authenticates. It cannot change the live socket's proxy.
			if routing.proxy != binding.routing.proxy {
				return ErrQRSessionUnavailable
			}
		} else if routing != binding.routing {
			return instance_repository.ErrInstanceWebhookConflict
		}
		run, _ := w.starts.Load(id)
		if run != client.run || client.run.socket.Load() != client.WAClient ||
			w.myClientPointer.Get(id) != client || w.clientPointer.Get(id) != client.WAClient {
			return ErrQRPairingPending
		}
		fingerprint, stillCurrent, observed := w.snapshotAuthenticatedSession(ctx, id, binding.jid)
		if !observed || fingerprint == "" || !stillCurrent() || !sameEpoch() {
			return ErrQRPairingPending
		}
		if fingerprint != binding.fingerprint {
			return ErrQRSessionUnavailable
		}
		verified = &savedLegacyConnection{binding: binding, current: func() bool { return sameEpoch() && stillCurrent() }}
		return nil
	})
	return verified, err
}

func (mycli *MyClient) confirmSavedLegacyConnected(binding *savedSessionBinding, epoch uint64) (*savedLegacyConnection, error) {
	w := mycli.service.(*whatsmeowService)
	assignment := &instance_model.Instance{
		Id: mycli.userID, ClientName: w.config.ClientName, Jid: binding.jid,
	}
	return w.confirmSavedLegacySession(mycli.run.ctx, mycli, assignment, binding, &epoch)
}

// Notification runs outside the SDK handler. An inconclusive probe leaves it
// pending while the exact verified generation still owns the socket.
func (mycli *MyClient) waitForSavedLegacyConnection(verified *savedLegacyConnection) bool {
	for verified.current() {
		connected, observed := mycli.run.probeSocket(mycli.run.ctx, mycli.WAClient)
		if observed {
			return connected && verified.current()
		}
		select {
		case <-mycli.run.ctx.Done():
			return false
		case <-time.After(25 * time.Millisecond):
		}
	}
	return false
}

// Requalify delivery after any notification wait, since configuration can
// change independently of the authenticated socket or the online-state write.
func (mycli *MyClient) savedLegacyConnectedDelivery(verified *savedLegacyConnection) *instance_model.Instance {
	run := mycli.run
	w := mycli.service.(*whatsmeowService)
	assignment := &instance_model.Instance{Id: mycli.userID, ClientName: w.config.ClientName, Jid: verified.binding.jid}
	currentSocket := func() bool { return verified.current() && verified.binding.sameSocket(run.resumeBinding.Load()) }
	for currentSocket() {
		var fence *qrRemovalFence
		if run.writes != nil {
			fence = run.writes.fence.Load()
		}
		if !mycli.waitForQRRemoval() {
			return nil
		}
		var delivery *instance_model.Instance
		ctx, cancel := context.WithTimeout(run.ctx, qrStateWriteTimeout)
		err := w.instanceRepository.WithQRLegacyAssignment(ctx, assignment, func(current *instance_model.Instance) error {
			if !currentSocket() || !canResumeQRSession(current, assignment.Jid) || current.Proxy != verified.binding.routing.proxy {
				return ErrQRSessionUnavailable
			}
			connected, observed := run.probeSocket(ctx, mycli.WAClient)
			if !observed {
				return ErrQRPairingPending
			}
			if !connected || !currentSocket() {
				return ErrQRSessionUnavailable
			}
			delivery = webhookDeliverySettings(current)
			return nil
		})
		cancel()
		if err == nil {
			if run.writes != nil && run.writes.fence.Load() != fence {
				continue
			}
			if currentSocket() {
				return delivery
			}
			return nil
		}
		if !retryableSavedLegacyConfirmation(err) {
			return nil
		}
		select {
		case <-run.ctx.Done():
			return nil
		case <-time.After(100 * time.Millisecond):
		}
	}
	return nil
}

func retryableSavedLegacyConfirmation(err error) bool {
	return !terminalQRPairingError(err) && !errors.Is(err, ErrQRSessionUnavailable) &&
		!errors.Is(err, instance_repository.ErrInstanceWebhookConflict) &&
		!errors.Is(err, instance_repository.ErrQRDeviceUnlinkPending) && !errors.Is(err, context.Canceled)
}

func (mycli *MyClient) retrySavedLegacyConnected(binding *savedSessionBinding, evt *events.Connected, attempt *savedLegacyConnectedAttempt) {
	run := mycli.run
	defer run.releaseUndispatchedSavedLegacyConnected(attempt)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-run.ctx.Done():
			return
		case <-ticker.C:
			current := run.resumeBinding.Load()
			if run.socketEpoch.Load() != attempt.epoch || !binding.sameSocket(current) || run.remoteLogout.Load() || !mycli.WAClient.IsLoggedIn() {
				return
			}
			connected, observed := run.probeSocket(run.ctx, mycli.WAClient)
			if !observed {
				continue
			}
			if !connected {
				return
			}
			verified, err := mycli.confirmSavedLegacyConnected(binding, attempt.epoch)
			if err == nil {
				verified.attempt = attempt
				mycli.handleEventWithLegacyConfirmation(evt, "", nil, verified, attempt.epoch)
				return
			}
			if !retryableSavedLegacyConfirmation(err) {
				return
			}
		}
	}
}

func (run *clientRun) assignedSavedJID() string {
	if paired := run.pairedJID.Load(); paired != nil {
		return *paired
	}
	if binding := run.resumeBinding.Load(); binding != nil {
		return binding.jid
	}
	return run.resumeJID
}

func (w *whatsmeowService) prepareSavedQRSession(ctx context.Context, cd *ClientData) error {
	current, fingerprint, err := w.qualifySavedQRSession(ctx, cd.Instance, cd.resumeJID, cd.resumeWithMessages)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if fingerprint == "" || (cd.resumeCredentialFingerprint != "" && fingerprint != cd.resumeCredentialFingerprint) {
		return ErrQRSessionUnavailable
	}

	cd.resumeCredentialFingerprint = fingerprint
	cd.Instance = current
	return ctx.Err()
}

// Keep Disconnected subscribed while resume retirement drains normal events
// and saves the old assignment offline. The SDK emits it asynchronously.
func (mycli *MyClient) registerSocketHandlers() {
	mycli.WAClient.AddEventHandlerWithSuccessStatus(func(event any) bool {
		if _, disconnected := event.(*events.Disconnected); disconnected {
			return mycli.dispatchSocketEvent(event)
		}
		return true
	})
	mycli.eventHandlerID = mycli.WAClient.AddEventHandlerWithSuccessStatus(func(event any) bool {
		if _, disconnected := event.(*events.Disconnected); disconnected {
			return true
		}
		return mycli.dispatchSocketEvent(event)
	})
}

func (mycli *MyClient) dispatchSocketEvent(event any) bool {
	run := mycli.run
	epoch := run.socketEpoch.Load()
	switch event.(type) {
	case *events.Disconnected:
		run.socketTerminalEvents.Add(1)
	case events.PermanentDisconnect, *events.PairError:
		run.socketTerminalEvents.Add(1)
		if run.receiptSession == nil && mycli.WAClient.DangerousInternals().IsExpectedDisconnect() {
			defer run.handledTerminalEpoch.Store(&epoch)
		}
	}
	if run.receiptSession != nil {
		return mycli.handleReceiptEvent(event)
	}
	mycli.handleEventWithLegacyConfirmation(event, "", nil, nil, epoch)
	return true
}

// An unauthenticated legacy socket that the SDK marked as expected may
// still be delivering a terminal event. Let its handler classify the close
// and persist any exact revocation without holding the resume lifecycle lock.
// A 515 reconnect clears the SDK flag before it starts the next handshake.
func (run *clientRun) awaitingLegacyTerminalEvent() bool {
	socket := run.socket.Load()
	if run.ctx.Err() != nil || run.receiptSession != nil || run.pairedJID.Load() == nil ||
		socket == nil || !socket.DangerousInternals().IsExpectedDisconnect() || socket.IsLoggedIn() {
		return false
	}
	handled := run.handledTerminalEpoch.Load()
	return handled == nil || *handled != run.socketEpoch.Load()
}

func (mycli *MyClient) disconnectSocket() {
	run, client := mycli.run, mycli.WAClient
	run.pairingGate.Lock()
	retirement := run.resumeRetirement
	run.pairingGate.Unlock()

	client.Disconnect()
	if retirement != nil {
		client.RemoveEventHandler(mycli.eventHandlerID)
	} else {
		client.RemoveEventHandlers()
	}
}

// Mark the cutover before canceling the SDK's context. A Disconnected event
// queued before this point is genuine; cancellation afterwards is expected.
func (w *whatsmeowService) prepareResumeDisconnect(ctx context.Context, run *clientRun, id string, live bool, retirement *savedSessionRetirement) bool {
	socket := run.socket.Load()
	if socket == nil {
		return true
	}
	internals := socket.DangerousInternals()
	if internals.IsExpectedDisconnect() {
		return !run.awaitingLegacyTerminalEvent()
	}
	paired := run.pairedJID.Load()
	current := w.myClientPointer.Get(id)
	if run.connectFinished.Load() && paired != nil && *paired == retirement.jid &&
		current != nil && current.run == run && current.WAClient == socket {
		retirement.disconnectClient = current
		// The transport can already be closed while its SDK callback is queued.
		// If the SDK never dispatches it, retirement hands off the observed close.
		retirement.observedRemote = !live
		if live {
			connected, observed := run.probeSocket(ctx, socket)
			retirement.observedRemote = observed && !connected
		}
	}
	// The liveness probe can overlap a terminal close. Check the SDK flag
	// again before claiming this as our own expected close.
	if internals.IsExpectedDisconnect() {
		retirement.disconnectClient = nil
		retirement.observedRemote = false
		return !run.awaitingLegacyTerminalEvent()
	}
	internals.ExpectDisconnect()
	return true
}

func (mycli *MyClient) claimSocketDisconnect() (notify, reconnect bool) {
	run := mycli.run
	if run == nil {
		active := mycli.ctx == nil || mycli.ctx.Err() == nil
		return active, active
	}
	run.pairingGate.Lock()
	defer run.pairingGate.Unlock()
	if run.ctx.Err() == nil {
		claimed := run.autoReconnectPending.CompareAndSwap(false, true)
		return claimed, claimed
	}
	retirement := run.resumeRetirement
	if retirement == nil || retirement.disconnectClient != mycli || retirement.disconnectNotified || run.socket.Load() != mycli.WAClient {
		return false, false
	}
	w, ok := mycli.service.(*whatsmeowService)
	if !ok {
		return false, false
	}
	owner, _ := w.starts.Load(mycli.userID)
	if owner != run {
		return false, false
	}
	retirement.disconnectNotified = true
	return true, false
}
