package webhook_producer

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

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
