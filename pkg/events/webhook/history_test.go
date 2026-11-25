package webhook_producer

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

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
