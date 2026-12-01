package webhook_producer

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

const signingKeyFixture = "synthetic-evolution-delivery-secret"

func TestWebhookSignerMatchesReceiverContract(t *testing.T) {
	signer, err := newWebhookSigner("https://api.example.test/ingress/", signingKeyFixture)
	if err != nil {
		t.Fatal(err)
	}
	body := []byte(`{"event": "Message", "instanceId": "fixture"}`)
	destination := "https://api.example.test/ingress/whatsapp/webhook?service_provider_id=provider-test"
	req, err := http.NewRequest(http.MethodPost, destination, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	signer.sign(req, body, time.Unix(1795000000, 0))
	const signature = "v1=c31b102796c8a6c0fde350e03f7e65d1a898aa62c84421c6ae8eb04f185b1d68"
	if req.Header.Get(webhookTimestamp) != "1795000000" || req.Header.Get(webhookSignature) != signature {
		t.Fatal("webhook signature does not match the documented receiver contract")
	}
}

func TestWebhookSignerLimitsTheDestination(t *testing.T) {
	signer, err := newWebhookSigner("https://api.example.test", signingKeyFixture)
	if err != nil {
		t.Fatal(err)
	}
	for _, destination := range []string{
		"http://api.example.test/whatsapp/webhook?service_provider_id=fixture",
		"https://other.example.test/whatsapp/webhook?service_provider_id=fixture",
		"https://api.example.test:8443/whatsapp/webhook?service_provider_id=fixture",
		"https://api.example.test/other?service_provider_id=fixture",
		"https://api.example.test/whatsapp/webhook",
		"https://api.example.test/whatsapp/webhook?service_provider_id=first&service_provider_id=second",
	} {
		req, err := http.NewRequest(http.MethodPost, destination, nil)
		if err != nil {
			t.Fatal(err)
		}
		signer.sign(req, []byte("fixture"), time.Unix(1795000000, 0))
		if req.Header.Get(webhookSignature) != "" || req.Header.Get(webhookTimestamp) != "" {
			t.Errorf("signed an unauthorized target %s", destination)
		}
	}
}

func TestSignedWebhookRetryPreservesTheBodyAndIdempotencyKey(t *testing.T) {
	const body = `{"event":"LoggedOut"}`
	const key = "fixture-event"
	var attempts atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestBody, err := io.ReadAll(r.Body)
		if err != nil || string(requestBody) != body || r.Header.Get("Idempotency-Key") != key {
			t.Error("retry changed the request body or idempotency key")
		}
		attempt := attempts.Add(1)
		if r.Header.Get(webhookSignature) == "" || r.Header.Get(webhookTimestamp) == "" {
			t.Error("webhook request did not include signature headers")
		}
		if attempt == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	signer, err := newWebhookSigner(server.URL, signingKeyFixture)
	if err != nil {
		t.Fatal(err)
	}
	producer := &webhookProducer{signer: signer}
	endpoint := server.URL + "/whatsapp/webhook?service_provider_id=fixture"
	transport := server.Client().Transport
	if err := producer.deliverConfirmedWebhook(context.Background(), []byte(body), endpoint, key, transport); err == nil {
		t.Fatal("a temporary failure was confirmed")
	}
	if err := producer.deliverConfirmedWebhook(context.Background(), []byte(body), endpoint, key, transport); err != nil {
		t.Fatal(err)
	}
	if got := attempts.Load(); got != 2 {
		t.Errorf("got %d requests, want 2", got)
	}
}

func TestSignedWebhookDoesNotFollowRedirects(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirected" {
			t.Error("a signed webhook followed a redirect")
			w.WriteHeader(http.StatusNoContent)
			return
		}
		http.Redirect(w, r, "/redirected", http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	signer, err := newWebhookSigner(server.URL, signingKeyFixture)
	if err != nil {
		t.Fatal(err)
	}
	producer := &webhookProducer{signer: signer}
	endpoint := server.URL + "/whatsapp/webhook?service_provider_id=fixture"
	if err := producer.deliverConfirmedWebhook(context.Background(), []byte("fixture"),
		endpoint, "event", server.Client().Transport); err == nil {
		t.Fatal("a redirect was acknowledged as a signed delivery")
	}
}
