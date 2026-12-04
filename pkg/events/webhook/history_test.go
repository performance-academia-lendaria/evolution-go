package webhook_producer

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type blockedWebhookWrite struct {
	net.Conn
	started chan struct{}
	proceed <-chan struct{}
	writes  atomic.Int32
}

func (c *blockedWebhookWrite) Write(data []byte) (int, error) {
	if c.writes.Add(1) == 2 {
		c.started <- struct{}{}
		<-c.proceed
	}
	return c.Conn.Write(data)
}

func TestLogoutFenceCoversEverySocketWrite(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	defer client.Close()
	started, proceed := make(chan struct{}, 1), make(chan struct{})
	var fence sync.Mutex
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	go func() {
		request, err := http.ReadRequest(bufio.NewReader(server))
		if err != nil {
			return
		}
		_, _ = io.Copy(io.Discard, request.Body)
		_ = request.Body.Close()
		fence.Lock()
		fence.Unlock()
		_, _ = io.WriteString(server, "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
	}()
	base := &http.Transport{DialContext: func(context.Context, string, string) (net.Conn, error) {
		return &blockedWebhookWrite{Conn: client, started: started, proceed: proceed}, nil
	}}
	transport := logoutHTTPTransport(ctx, base, func(send func() error) error {
		fence.Lock()
		defer fence.Unlock()
		return send()
	})
	result := make(chan error, 1)
	go func() {
		endpoint := "http://fixture.test/" + strings.Repeat("p", 4500)
		result <- (&webhookProducer{}).deliverConfirmedWebhook(ctx, []byte("fixture"), endpoint, "event-id", transport)
	}()
	select {
	case <-started:
	case <-ctx.Done():
		close(proceed)
		t.Fatal("the fixture did not start a second socket write")
	}
	if fence.TryLock() {
		fence.Unlock()
		close(proceed)
		t.Fatal("fence released while the second socket write was blocked")
	}
	close(proceed)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func TestLogoutFenceReleasesBeforeHTTP2Response(t *testing.T) {
	var fence sync.Mutex
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Error("expected the HTTP/2 dispatch path")
		}
		_, _ = io.Copy(io.Discard, r.Body)
		fence.Lock()
		fence.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	transport := logoutHTTPTransport(ctx, server.Client().Transport.(*http.Transport), func(send func() error) error {
		fence.Lock()
		defer fence.Unlock()
		return send()
	})
	defer transport.CloseIdleConnections()
	if err := (&webhookProducer{}).deliverConfirmedWebhook(ctx, []byte("fixture"), server.URL, "event-id", transport); err != nil {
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

func TestConfirmedWebhooksFollowSameHostHTTPSUpgrade(t *testing.T) {
	const origin = "http://127.0.0.1"
	const secure = "https://127.0.0.1"
	https := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/downgrade":
			http.Redirect(w, r, origin+"/unexpected", http.StatusTemporaryRedirect)
		case "/default-port":
			http.Redirect(w, r, secure+"/receive", http.StatusTemporaryRedirect)
		default:
			body, err := io.ReadAll(r.Body)
			if err != nil || string(body) != "fixture" || r.Method != http.MethodPost || r.Header.Get("Idempotency-Key") != "event-id" {
				t.Errorf("upgrade changed the method, body or confirmation key: %v", err)
			}
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer https.Close()
	plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/unexpected":
			t.Error("a TLS redirect sent the payload back to HTTP")
		case "/other-port":
			http.Redirect(w, r, "https://127.0.0.1:444/receive", http.StatusPermanentRedirect)
		default:
			http.Redirect(w, r, secure+r.URL.Path, http.StatusPermanentRedirect)
		}
	}))
	defer plain.Close()
	base := https.Client().Transport.(*http.Transport).Clone()
	base.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		switch address {
		case "127.0.0.1:80":
			address = plain.Listener.Addr().String()
		case "127.0.0.1:443":
			address = https.Listener.Addr().String()
		default:
			t.Errorf("unexpected redirect destination %q", address)
			return nil, errors.New("unexpected redirect destination")
		}
		return (&net.Dialer{}).DialContext(ctx, network, address)
	}
	previous := http.DefaultTransport
	http.DefaultTransport = base
	defer func() { http.DefaultTransport = previous }()

	p := &webhookProducer{}
	deliveries := []struct {
		name string
		send func(context.Context, []byte, string, string) error
	}{
		{"history", p.DeliverHistory},
		{"logout", func(ctx context.Context, payload []byte, endpoint, key string) error {
			return p.DeliverLogout(ctx, payload, endpoint, key, func(send func() error) error { return send() })
		}},
	}
	for _, delivery := range deliveries {
		t.Run(delivery.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			if err := delivery.send(ctx, []byte("fixture"), origin+"/receive", "event-id"); err != nil {
				t.Fatalf("same-host HTTPS upgrade was rejected: %v", err)
			}
			if err := delivery.send(ctx, []byte("fixture"), secure+":443/default-port", "event-id"); err != nil {
				t.Fatalf("same HTTPS origin with an omitted default port was rejected: %v", err)
			}
			for _, path := range []string{"/downgrade", "/other-port"} {
				if err := delivery.send(ctx, []byte("fixture"), origin+path, "event-id"); err == nil {
					t.Fatalf("followed an unauthorized redirect from %s", path)
				}
			}
		})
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
