package webhook_producer

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type blockedWebhookWrite struct {
	net.Conn
	started chan struct{}
	proceed <-chan struct{}
}

func (c blockedWebhookWrite) Write(data []byte) (int, error) {
	select {
	case c.started <- struct{}{}:
	default:
	}
	<-c.proceed
	return c.Conn.Write(data)
}

func TestLogoutFenceWaitsForSocketWrite(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	defer client.Close()
	started, proceed, authorized := make(chan struct{}, 1), make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	go func() {
		request, err := http.ReadRequest(bufio.NewReader(server))
		if err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, request.Body)
		_ = request.Body.Close()
		select {
		case <-authorized:
			_, _ = io.WriteString(server, "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
		case <-ctx.Done():
		}
	}()
	transport := &http.Transport{DisableKeepAlives: true, DialContext: func(context.Context, string, string) (net.Conn, error) {
		return &webhookDispatchConn{Conn: blockedWebhookWrite{Conn: client, started: started, proceed: proceed}}, nil
	}}
	fenced := fencedWebhookTransport{RoundTripper: transport, authorize: func(send func() error) error {
		defer close(authorized)
		return send()
	}}
	result := make(chan error, 1)
	go func() {
		result <- deliverConfirmedWebhook(ctx, []byte("fixture"), "http://fixture.test", "event-id", fenced)
	}()
	select {
	case <-started:
	case <-ctx.Done():
		close(proceed)
		t.Fatal("the fixture did not start a socket write")
	}
	select {
	case <-authorized:
		close(proceed)
		t.Fatal("fence released while the socket write was blocked")
	case <-time.After(30 * time.Millisecond):
	}
	close(proceed)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func TestLogoutFenceReleasesBeforeHTTP2Response(t *testing.T) {
	dispatched := make(chan struct{})
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Error("expected the HTTP/2 dispatch path")
		}
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-dispatched:
			w.WriteHeader(http.StatusNoContent)
		case <-r.Context().Done():
		}
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	transport := logoutHTTPTransport(server.Client().Transport.(*http.Transport))
	defer transport.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := deliverConfirmedWebhook(ctx, []byte("fixture"), server.URL, "event-id", fencedWebhookTransport{
		RoundTripper: transport,
		authorize: func(send func() error) error {
			defer close(dispatched)
			return send()
		},
	}); err != nil {
		t.Fatal(err)
	}
}

func TestLogoutReauthorizesRedirectAndRejectsHTTPFailure(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/redirect", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/removed", http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("/removed", func(w http.ResponseWriter, r *http.Request) {
		t.Error("the publisher followed a redirect after the route was disabled")
	})
	mux.HandleFunc("/unavailable", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	p := &webhookProducer{}
	removed := errors.New("route removed")
	checks := 0
	err := p.DeliverLogout(t.Context(), []byte("fixture"), server.URL+"/redirect", "event-id", func(send func() error) error {
		checks++
		if checks == 2 {
			return removed
		}
		return send()
	})
	if !errors.Is(err, removed) || checks != 2 {
		t.Fatalf("redirect did not require its own authorization: %v", err)
	}
	if err := p.DeliverLogout(t.Context(), []byte("fixture"), server.URL+"/unavailable", "event-id", func(send func() error) error {
		return send()
	}); err == nil {
		t.Fatal("the destination's HTTP rejection was acknowledged")
	}
}

func TestHistoryRedirectsPreserveMethodAndOrigin(t *testing.T) {
	external := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("a redirect forwarded private history across origins")
	}))
	defer external.Close()
	mux := http.NewServeMux()
	mux.HandleFunc("/temporary", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/permanent", http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("/permanent", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/receive", http.StatusPermanentRedirect)
	})
	mux.HandleFunc("/blocked", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, external.URL, http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("/loop", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/loop", http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("/receive", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != "fixture" || r.Method != http.MethodPost || r.Header.Get("Idempotency-Key") != "event-id" {
			t.Errorf("redirect changed the method, body or confirmation key: %v", err)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	p := &webhookProducer{}
	if err := p.DeliverHistory(t.Context(), []byte("fixture"), server.URL+"/temporary", "event-id"); err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"/blocked", "/loop"} {
		if err := p.DeliverHistory(t.Context(), []byte("fixture"), server.URL+suffix, "event-id"); err == nil {
			t.Fatal("the history redirect was incorrectly accepted")
		}
	}
}
