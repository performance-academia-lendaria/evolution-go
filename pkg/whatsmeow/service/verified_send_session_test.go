package whatsmeow_service

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/coder/websocket"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/socket"
	"go.mau.fi/whatsmeow/util/keys"
	waLog "go.mau.fi/whatsmeow/util/log"
)

func TestSnapshotVerifiedSendSessionBoundsStalledHandshake(t *testing.T) {

	for _, tc := range []struct {
		name    string
		timeout time.Duration
	}{
		{"request deadline", 10 * time.Millisecond},
		{"probe deadline", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, run, instance, _ := savedSessionWorker(t, "MESSAGE")
			client := run.socket.Load()
			w.clientPointer.Set(instance.Id, client)
			run.beginSocketGeneration()
			client.EnableAutoReconnect = false
			dialing, stopped := make(chan struct{}), make(chan struct{})
			client.SetProxy(func(*http.Request) (*url.URL, error) {
				close(dialing)
				<-run.ctx.Done()
				return nil, run.ctx.Err()
			})
			go func() {
				defer close(stopped)
				_ = client.ConnectContext(run.ctx)
			}()
			t.Cleanup(func() {
				run.cancel()
				<-stopped
			})
			select {
			case <-dialing:
			case <-time.After(time.Second):
				t.Fatal("SDK did not enter the stalled handshake")
			}
			ctx := t.Context()
			if tc.timeout > 0 {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, tc.timeout)
				defer cancel()
			}
			refused := make(chan bool, 1)
			go func() {
				sender, generation, current := w.SnapshotVerifiedSendSession(ctx, instance.Id, client)
				refused <- sender.IsEmpty() && generation == nil && current == nil
			}()
			select {
			case ok := <-refused:
				if !ok {
					t.Fatal("the stalled socket obtained a valid proof")
				}
			case <-time.After(300 * time.Millisecond):
				t.Fatal("the service did not bound the socket observation")
			}
			if run.ctx.Err() != nil {
				t.Fatal("the probe canceled the socket worker")
			}
		})
	}
}

func TestVerifiedSendGenerationBlocksSDKWritesOnReplacement(t *testing.T) {
	w, run, instance, _ := savedSessionWorker(t, "MESSAGE")
	client := run.socket.Load()
	w.clientPointer.Set(instance.Id, client)
	run.beginSocketGeneration()
	authenticateResumeFixture(t, client)
	sender, generation, current := w.SnapshotVerifiedSendSession(t.Context(), instance.Id, client)
	if sender.IsEmpty() || generation == nil || current == nil || !current() {
		t.Fatal("old socket did not qualify")
	}
	sendCtx, cancel := context.WithCancel(generation)
	defer cancel()

	// The loopback fixture replaces certificate negotiation, which requires
	// the provider's signature. The generation advance is the production
	// GetClientPayload callback body, before publishing the replacement.
	client.Disconnect()
	run.beginSocketGeneration()
	if sendCtx.Err() != context.Canceled || current() {
		t.Fatal("the prior send remained eligible at the handshake boundary")
	}
	wire := attachVerifiedSendWire(t, client)
	if !client.IsConnected() || !client.IsLoggedIn() {
		t.Fatal("expected a usable replacement SDK socket")
	}
	_, newGeneration, newCurrent := w.SnapshotVerifiedSendSession(t.Context(), instance.Id, client)
	if newGeneration == nil || newGeneration.Err() != nil || newCurrent == nil || !newCurrent() {
		t.Fatal("replacement could not qualify independently")
	}

	sdk := client.DangerousInternals()
	ctx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	node := waBinary.Node{Tag: "message", Attrs: waBinary.Attrs{"id": "fixture-original", "to": sender.ToNonAD(), "type": "text"}}
	payload, err := waBinary.Marshal(node)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = sdk.SendNodeAndGetData(sendCtx, node); !errors.Is(err, context.Canceled) {
		t.Fatalf("original write on replacement: %v", err)
	}
	interrupted := &waBinary.Node{Tag: "stream:error", Attrs: waBinary.Attrs{"code": "515"}}
	if _, err = sdk.RetryFrame(sendCtx, "message send", "fixture-retry", payload, interrupted, time.Second); !errors.Is(err, context.Canceled) {
		t.Fatalf("retry write on replacement: %v", err)
	}
	select {
	case <-wire:
		t.Fatal("replacement socket received a frame from the retired generation")
	default:
	}

	// Positive controls use the same SDK paths with a live ordinary context.
	if _, err = sdk.SendNodeAndGetData(ctx, node); err != nil {
		t.Fatalf("ordinary write on replacement: %v", err)
	}
	select {
	case <-wire:
	case <-ctx.Done():
		t.Fatal("ordinary original did not write a frame")
	}
	retryDone := make(chan error, 1)
	go func() {
		_, err := sdk.RetryFrame(ctx, "message send", "fixture-retry", payload, interrupted, time.Second)
		retryDone <- err
	}()
	select {
	case <-wire:
	case <-ctx.Done():
		t.Fatal("ordinary retry did not write a frame")
	}
	if !sdk.ReceiveResponse(ctx, &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{"id": "fixture-retry"}}) {
		t.Fatal("ordinary retry did not register its response")
	}
	if err := <-retryDone; err != nil {
		t.Fatalf("ordinary retry on replacement: %v", err)
	}
}

func attachVerifiedSendWire(t *testing.T, client *whatsmeow.Client) <-chan struct{} {
	t.Helper()
	wire := make(chan struct{}, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		for {
			if _, _, err := conn.Read(r.Context()); err != nil {
				return
			}
			select {
			case wire <- struct{}{}:
			case <-r.Context().Done():
				return
			}
		}
	}))
	t.Cleanup(server.Close)
	frame := socket.NewFrameSocket(waLog.Noop, server.Client())
	frame.URL = "ws" + strings.TrimPrefix(server.URL, "http")
	frame.HTTPHeaders.Del("Origin")
	if err := frame.Connect(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { frame.Close(0) })
	noise := socket.NewNoiseHandshake()
	noise.Start(socket.NoiseStartPattern, frame.Header)
	sock, err := noise.Finish(frame, func(context.Context, []byte) {}, func(context.Context, *socket.NoiseSocket, bool) {})
	if err != nil {
		t.Fatal(err)
	}
	// Use the same test-only attachment as attachResumeFixtureSocket.
	slot := reflect.ValueOf(client).Elem().FieldByName("socket")
	*(**socket.NoiseSocket)(unsafe.Pointer(slot.UnsafeAddr())) = sock
	t.Cleanup(client.Disconnect)
	return wire
}

func TestSnapshotVerifiedSendSessionRechecksExactPublishedSession(t *testing.T) {
	for _, change := range []string{"probe busy", "published client", "worker socket", "worker", "handshake", "terminal event", "paired binding", "credential", "sender JID", "request canceled"} {
		t.Run(change, func(t *testing.T) {
			w, run, instance, _ := savedSessionWorker(t, "MESSAGE")
			client := run.socket.Load()
			w.clientPointer.Set(instance.Id, client)
			run.beginSocketGeneration()
			authenticateResumeFixture(t, client)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			sender, generation, current := w.SnapshotVerifiedSendSession(ctx, instance.Id, client)
			if sender != client.Store.GetJID() || generation == nil || current == nil || !current() {
				t.Fatal("the published authenticated socket did not obtain a valid proof")
			}

			switch change {
			case "probe busy":
				run.socketProbe.Lock()
				defer run.socketProbe.Unlock()
			case "published client":
				w.clientPointer.Set(instance.Id, whatsmeow.NewClient(client.Store, nil))
			case "worker socket":
				run.socket.Store(whatsmeow.NewClient(client.Store, nil))
			case "worker":
				w.starts.Store(instance.Id, &clientRun{ctx: run.ctx})
			case "handshake":
				run.beginSocketGeneration()
				if generation.Err() != context.Canceled {
					t.Fatal("new handshake did not synchronously cancel the previous generation")
				}
			case "terminal event":
				run.socketTerminalEvents.Add(1)
			case "paired binding":
				jid := sender.String()
				run.pairedJID.Store(&jid)
			case "credential":
				client.Store.NoiseKey = keys.NewKeyPair()
			case "sender JID":
				changed := sender
				changed.Device++
				client.Store.ID = &changed
			case "request canceled":
				cancel()
			}
			if current() {
				t.Fatalf("session proof survived change to %s", change)
			}
		})
	}
}
