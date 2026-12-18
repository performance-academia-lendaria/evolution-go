package whatsmeow_service

import (
	"context"
	"net/http"
	"net/url"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/util/keys"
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
				sender, current := w.SnapshotVerifiedSendSession(ctx, instance.Id, client)
				refused <- sender.IsEmpty() && current == nil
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

func TestSnapshotVerifiedSendSessionRechecksExactPublishedSession(t *testing.T) {
	for _, change := range []string{"probe busy", "published client", "worker socket", "worker", "handshake", "terminal event", "paired binding", "credential", "sender JID", "request canceled"} {
		t.Run(change, func(t *testing.T) {
			w, run, instance, _ := savedSessionWorker(t, "MESSAGE")
			client := run.socket.Load()
			w.clientPointer.Set(instance.Id, client)
			authenticateResumeFixture(t, client)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			sender, current := w.SnapshotVerifiedSendSession(ctx, instance.Id, client)
			if sender != client.Store.GetJID() || current == nil || !current() {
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
				run.socketEpoch.Add(1)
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
