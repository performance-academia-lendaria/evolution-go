package whatsmeow_service

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	instance_model "github.com/evolution-foundation/evolution-go/pkg/instance/model"
	"github.com/evolution-foundation/evolution-go/pkg/qrauth"
	"github.com/google/uuid"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

type resumeLegacyLogoutRepository struct {
	*resumeTestRepository
	revoke func(string, string, string, string, instance_model.QRUnlinkCredential) (string, error)
}

func (r *resumeLegacyLogoutRepository) UpdateLoggedOut(id, jid, reason, owner string, credential instance_model.QRUnlinkCredential) (string, error) {
	return r.revoke(id, jid, reason, owner, credential)
}

func TestSavedResumeDefersToQueuedSDKLegacyLogout(t *testing.T) {
	w, run, instance, repo := savedSessionWorker(t, "MESSAGE,CONNECTION")
	sdk := run.socket.Load()
	frame := authenticateResumeFixture(t, sdk)
	jid, fingerprint := instance.Jid, qrauth.Fingerprint(sdk.Store)
	run.pairedJID.Store(&jid)
	run.connectFinished.Store(true)
	logouts := 0
	w.instanceRepository = &resumeLegacyLogoutRepository{resumeTestRepository: repo,
		revoke: func(id, eventJID, reason, owner string, credential instance_model.QRUnlinkCredential) (string, error) {
			if id != instance.Id || eventJID != jid || reason != events.ConnectFailureLoggedOut.String() ||
				owner != instance.ClientName || credential.Fingerprint != fingerprint {
				t.Error("revocation did not keep the exact saved assignment and credential")
			}
			logouts++
			instance.Jid, instance.Connected, instance.DisconnectReason = "", false, reason
			return owner, nil
		},
	}
	sdk.Store.Container = confirmedLogoutStore{
		DeviceContainer: sdk.Store.Container,
		beforeDelete: func(ctx context.Context, device *store.Device) (func(context.Context), error) {
			_, err := w.recordClientLogout(ctx, run, instance.Id, device.GetJID().String(), qrauth.Fingerprint(device))
			return nil, err
		},
	}
	queued, release, handled := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var unblock sync.Once
	defer unblock.Do(func() { close(release) })
	sdk.AddEventHandler(func(event any) {
		if _, ok := event.(*events.LoggedOut); ok {
			close(queued)
			<-release
		}
	})
	runtime := &MyClient{service: w, run: run, ctx: run.ctx, userID: instance.Id, WAClient: sdk,
		Instance: instance, instanceRepository: w.instanceRepository, loggerWrapper: w.loggerWrapper, config: w.config, userInfoCache: w.userInfoCache}
	w.myClientPointer.Set(instance.Id, runtime)
	w.clientPointer.Set(instance.Id, sdk)
	delivered := make(chan string, 2)
	w.webhookProducer = resumeDisconnectProducer{delivered: delivered}
	runtime.registerSocketHandlers()
	sdk.AddEventHandler(func(event any) {
		if _, ok := event.(*events.LoggedOut); ok {
			close(handled)
		}
	})
	sdk.DangerousInternals().HandleStreamError(run.ctx, &waBinary.Node{
		Tag: "stream:error", Attrs: waBinary.Attrs{"code": "401"},
		Content: []waBinary.Node{{Tag: "conflict", Attrs: waBinary.Attrs{"type": "device_removed"}}},
	})
	select {
	case <-queued:
	case <-time.After(time.Second):
		t.Fatal("SDK did not queue the device_removed event")
	}
	frame.Close(0)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	err := w.ResumeQRSession(ctx, instance.Id, instance.Webhook, jid, "")
	cancel()
	if !errors.Is(err, ErrQRPairingPending) {
		t.Errorf("resume did not return pending while the terminal event was held: %v", err)
	}
	if run.ctx.Err() != nil {
		t.Error("resume canceled the generation while its terminal event was queued")
	}
	unblock.Do(func() { close(release) })
	select {
	case <-handled:
	case <-time.After(time.Second):
		t.Fatal("the SDK did not finish dispatching the terminal event")
	}
	revokedJID, err := types.ParseJID(jid)
	if err != nil {
		t.Fatal(err)
	}
	device, err := w.deviceStore.store.GetDevice(t.Context(), revokedJID)
	if logouts != 1 || device != nil || err != nil || instance.DisconnectReason != events.ConnectFailureLoggedOut.String() {
		t.Errorf("the queued revocation did not clear the exact credential and save its reason: writes=%d present=%t reason=%q err=%v",
			logouts, device != nil, instance.DisconnectReason, err)
	}
	select {
	case queue := <-delivered:
		if queue != instance.Id+".loggedout" {
			t.Errorf("unexpected notification %q", queue)
		}
	case <-time.After(time.Second):
		t.Error("the queued revocation did not notify")
	}
	if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, jid, ""); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Errorf("resume could still qualify the revoked companion: %v", err)
	}
}

type resumeReceiptLogoutRepository struct {
	*resumeTestRepository
	revoke func(instance_model.QRHistoryRevocation, string) (bool, error)
}

func (r *resumeReceiptLogoutRepository) RecordQRHistoryRevocation(_ context.Context, proof instance_model.QRHistoryRevocation, reason string) (bool, error) {
	return r.revoke(proof, reason)
}

func TestSavedResumeDefersToQueuedSDKReceiptLogout(t *testing.T) {
	w, run, instance, repo := savedSessionWorker(t, "MESSAGE,CONNECTION")
	sdk := run.socket.Load()
	frame := authenticateResumeFixture(t, sdk)
	w.starts.Delete(instance.Id)
	id := uuid.New()
	instance.Id = id.String()
	w.starts.Store(instance.Id, run)
	jid := instance.Jid
	run.pairedJID.Store(&jid)
	run.connectFinished.Store(true)
	proof := qrauth.PairingAttempt{
		Identity: qrauth.Identity{StoreID: uuid.New(), Generation: uuid.New()},
		JID:      sdk.Store.GetJID(), Fingerprint: qrauth.Fingerprint(sdk.Store),
	}
	instance.QRAuthStoreID, instance.QRAuthGeneration, instance.QRCredentialFingerprint = &proof.StoreID, &proof.Generation, &proof.Fingerprint
	run.receiptSession = &receiptSession{ready: make(chan struct{}), restored: &proof}
	revocations := 0
	w.instanceRepository = &resumeReceiptLogoutRepository{resumeTestRepository: repo,
		revoke: func(job instance_model.QRHistoryRevocation, reason string) (bool, error) {
			if job.InstanceID != id || job.JID != jid || job.ClientName != instance.ClientName ||
				job.AuthStoreID != proof.StoreID || job.AuthGeneration != proof.Generation ||
				job.CredentialFingerprint != proof.Fingerprint || !job.NotifyLogout ||
				reason != events.ConnectFailureLoggedOut.String() {
				t.Error("logout changed the exact receipt-backed assignment")
			}
			revocations++
			instance.Jid, instance.Connected, instance.DisconnectReason = "", false, reason
			return true, nil
		},
	}
	queued, release, handled := make(chan struct{}), make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	sdk.AddEventHandler(func(event any) {
		if _, ok := event.(*events.LoggedOut); ok {
			close(queued)
			<-release
		}
	})
	runtime := &MyClient{service: w, run: run, ctx: run.ctx, userID: instance.Id, WAClient: sdk,
		Instance: instance, instanceRepository: w.instanceRepository, config: w.config, loggerWrapper: w.loggerWrapper}
	w.myClientPointer.Set(instance.Id, runtime)
	runtime.registerSocketHandlers()
	sdk.AddEventHandler(func(event any) {
		if _, ok := event.(*events.LoggedOut); ok {
			close(handled)
		}
	})
	sdk.DangerousInternals().HandleStreamError(run.ctx, &waBinary.Node{
		Tag: "stream:error", Attrs: waBinary.Attrs{"code": "401"},
		Content: []waBinary.Node{{Tag: "conflict", Attrs: waBinary.Attrs{"type": "device_removed"}}},
	})
	select {
	case <-queued:
	case <-time.After(time.Second):
		t.Fatal("SDK did not queue the receipt logout")
	}
	frame.Close(0)
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
	err := w.ResumeQRSession(ctx, instance.Id, instance.Webhook, jid, "")
	cancel()
	if !errors.Is(err, ErrQRPairingPending) || run.ctx.Err() != nil {
		t.Errorf("resume must defer without canceling the receipt worker: %v", err)
	}
	unblock()
	select {
	case <-handled:
	case <-time.After(time.Second):
		t.Fatal("SDK did not complete receipt logout delivery")
	}
	if revocations != 1 || !run.receiptSession.historyRevoked.Load() {
		t.Errorf("receipt revocation was not recorded exactly once: %d", revocations)
	}
	if err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, jid, ""); !errors.Is(err, ErrQRSessionUnavailable) {
		t.Errorf("resume could still qualify the revoked companion: %v", err)
	}
}

func TestSavedResumeWhileReceiptWorkerPublishesSocket(t *testing.T) {
	w, run, instance, _ := savedSessionWorker(t, "MESSAGE")
	run.socket.Store(nil)
	initialized := make(chan struct{})
	go func() {
		run.dataMu.Lock()
		run.receiptSession = &receiptSession{ready: make(chan struct{})}
		run.dataMu.Unlock()
		close(initialized)
	}()
	err := w.ResumeQRSession(t.Context(), instance.Id, instance.Webhook, instance.Jid, "")
	<-initialized
	if !errors.Is(err, ErrQRPairingPending) || run.ctx.Err() != nil {
		t.Fatalf("an unpublished worker should defer resume without cancellation: %v", err)
	}
}

func TestSavedResumeExpectedCloseClearsBeforeFailed515Reconnect(t *testing.T) {
	_, run, instance, _ := savedSessionWorker(t, "MESSAGE,CONNECTION")
	sdk := run.socket.Load()
	authenticateResumeFixture(t, sdk)
	run.pairedJID.Store(&instance.Jid)
	run.connectFinished.Store(true)
	dialed := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(dialed)
		http.Error(w, "fixture refuses the reconnect", http.StatusServiceUnavailable)
	}))
	t.Cleanup(server.Close)
	sdk.MessengerConfig = &whatsmeow.MessengerConfig{
		BaseURL: server.URL, WebsocketURL: "ws" + strings.TrimPrefix(server.URL, "http"),
	}

	internals := sdk.DangerousInternals()
	internals.HandleStreamError(run.ctx, &waBinary.Node{Tag: "stream:error", Attrs: waBinary.Attrs{"code": "515"}})
	select {
	case <-dialed:
	case <-time.After(time.Second):
		t.Fatal("SDK did not attempt the loopback reconnect")
	}
	if internals.IsExpectedDisconnect() || run.awaitingSocketTerminalEvent() {
		t.Error("the nonterminal 515 close could leave resume waiting for a terminal event")
	}
	// IsConnected waits for the failed attempt to release the SDK socket
	// lock. The SDK has no terminal event to clear the guard at that point.
	if sdk.IsConnected() || run.awaitingSocketTerminalEvent() {
		t.Error("the failed reconnect did not leave a retired, resumable transport")
	}

	run.cancel()
	sdk.Disconnect()
	if !internals.IsExpectedDisconnect() || run.awaitingSocketTerminalEvent() {
		t.Error("app shutdown was mistaken for an undelivered terminal event")
	}
}

type resumePostLoginKey struct{}

type resumePostLoginGate struct {
	entered chan struct{}
	release chan struct{}
}

type gatedResumePreKeys struct{ store.PreKeyStore }

func (gatedResumePreKeys) UploadedPreKeyCount(ctx context.Context) (int, error) {
	gate := ctx.Value(resumePostLoginKey{}).(resumePostLoginGate)
	close(gate.entered)
	<-gate.release
	return 0, ctx.Err()
}

func TestSavedLegacyLateConnectedDoesNotSupersedeAuthenticatedTransport(t *testing.T) {
	for _, oldFirst := range []bool{false, true} {
		name := "new callback first"
		if oldFirst {
			name = "old callback first"
		}
		t.Run(name, func(t *testing.T) {
			w, runtime, instance, repo, _, delivered := newSavedLegacyConnectedFixture(t)
			configured := *instance
			configured.Webhook = "https://receiver.example.test/renewed"
			repo.get = func(string) (*instance_model.Instance, error) { return &configured, nil }
			targets := make(chan string, 2)
			producer := w.webhookProducer.(resumeDisconnectProducer)
			producer.target = targets
			w.webhookProducer = producer
			var confirmations atomic.Int32
			w.instanceRepository = &onlineReuseRepository{resumeTestRepository: repo, confirm: func(_ *instance_model.Instance, verify func(*instance_model.Instance) error) error {
				confirmations.Add(1)
				return verify(&configured)
			}}
			sdk := runtime.WAClient
			internals := sdk.DangerousInternals()
			sdk.Store.PreKeys = gatedResumePreKeys{sdk.Store.PreKeys}
			startPostLogin := func() func() {
				gate := resumePostLoginGate{entered: make(chan struct{}), release: make(chan struct{})}
				ctx, cancel := context.WithCancel(context.WithValue(t.Context(), resumePostLoginKey{}, gate))
				cancel()
				unblock := sync.OnceFunc(func() { close(gate.release) })
				t.Cleanup(unblock)
				internals.HandleConnectSuccess(ctx, &waBinary.Node{Tag: "success"})
				select {
				case <-gate.entered:
				case <-time.After(time.Second):
					t.Fatal("SDK did not start the post-login worker")
				}
				return func() {
					wait := internals.GetSocketWaitChan()
					unblock()
					select {
					case <-wait:
					case <-time.After(time.Second):
						t.Fatal("SDK did not complete Connected dispatch")
					}
				}
			}
			finishOld := startPostLogin()
			// Exercise the SDK's real 515 authentication invalidation and
			// substitute a new loopback transport for its outbound Noise dial.
			sdk.DisableLoginAutoReconnect = true
			internals.HandleStreamError(runtime.ctx, &waBinary.Node{Tag: "stream:error", Attrs: waBinary.Attrs{"code": "515"}})
			if sdk.IsLoggedIn() {
				t.Fatal("515 kept the old authentication live")
			}
			sdk.Disconnect()
			internals.ResetExpectedDisconnect()
			runtime.run.socketEpoch.Add(1)
			attachResumeFixtureSocket(t, sdk)
			finishNew := startPostLogin()
			if !sdk.IsLoggedIn() || !sdk.IsConnected() {
				t.Fatal("the replacement transport did not authenticate")
			}

			_, proof := w.SnapshotAuthenticatedSession(t.Context(), instance.Id, instance.Jid)
			if proof == nil || !proof() {
				t.Fatal("the new authenticated transport did not have a current proof")
			}
			first, second := finishNew, finishOld
			if oldFirst {
				first, second = finishOld, finishNew
			}
			first()
			select {
			case queue := <-delivered:
				if target := <-targets; queue != instance.Id+".connected" || target != configured.Webhook {
					t.Errorf("unexpected notification %q to %q", queue, target)
				}
			case <-time.After(time.Second):
				t.Fatal("the authenticated transport did not notify")
			}
			second()
			select {
			case queue := <-delivered:
				t.Errorf("second callback republished %q on the same authenticated transport", queue)
			case <-time.After(50 * time.Millisecond):
			}
			if got := confirmations.Load(); got != 1 {
				t.Errorf("SDK callbacks confirmed the same transport %d times", got)
			}
			if !proof() {
				t.Error("Connected callback arrival invalidated the current transport proof")
			}
			internals.DispatchEvent(&events.StreamReplaced{})
			if proof() {
				t.Error("a terminal SDK event left the transport proof current")
			}
		})
	}
}

func TestSavedResumeReceiptTerminalBypassesFullReadinessBuffer(t *testing.T) {
	w, run, instance, _ := savedSessionWorker(t, "MESSAGE")
	sdk := run.socket.Load()
	run.pairedJID.Store(&instance.Jid)
	run.connectFinished.Store(true)
	run.receiptSession = &receiptSession{ready: make(chan struct{})}
	runtime := &MyClient{service: w, run: run, ctx: run.ctx, userID: instance.Id,
		WAClient: sdk, Instance: instance, loggerWrapper: w.loggerWrapper}
	runtime.registerSocketHandlers()
	for range pendingSessionEvents {
		sdk.DangerousInternals().DispatchEvent(&events.Archive{})
	}
	handled := make(chan struct{})
	sdk.AddEventHandler(func(event any) {
		if _, ok := event.(*events.ClientOutdated); ok {
			close(handled)
		}
	})
	sdk.DangerousInternals().HandleConnectFailure(run.ctx, &waBinary.Node{
		Tag: "failure", Attrs: waBinary.Attrs{"reason": "405"},
	})
	select {
	case <-handled:
	case <-time.After(time.Second):
		t.Fatal("the terminal login failure waited for receipt readiness")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	err := w.ResumeQRSession(ctx, instance.Id, instance.Webhook, instance.Jid, "")
	if !errors.Is(err, ErrQRPairingPending) || run.ctx.Err() == nil {
		t.Fatalf("resume should begin replacing the worker after terminal handling: %v", err)
	}
}
