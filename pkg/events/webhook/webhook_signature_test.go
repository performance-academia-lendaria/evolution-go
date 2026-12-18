package webhook_producer

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"
)

const (
	signingKeyFixture           = "synthetic-evolution-delivery-secret"
	signingInstanceFixture      = "10000000-0000-4000-8000-000000000001"
	signingAuthorizationFixture = "62128dce11dee90e7ffdf03b5768c00e59086d81798dcd6e70ac814b5b295974"
	signingQueryFixture         = "?service_provider_id=provider-test&" + webhookAuthorization + "=" + signingAuthorizationFixture
	signingMessageFixture       = `{"event": "Message", "instanceId": "` + signingInstanceFixture + `"}`
)

func TestWebhookSignerMatchesReceiverContract(t *testing.T) {
	const advertised = "bcf527cdc6aa8eab9171281f6fc7914c0c2ef8aff4b8f8560ea73b63bb8448d4"
	if got := CallbackSigningFingerprint("https://api.example.test:0443/", signingKeyFixture); got != advertised {
		t.Fatal("the advertised receiver and key do not match the consumer contract")
	}
	signer, err := newWebhookSigner("https://api.example.test/ingress/", signingKeyFixture)
	if err != nil {
		t.Fatal(err)
	}
	body := []byte(signingMessageFixture)
	destination := "https://api.example.test/ingress/whatsapp/webhook" + signingQueryFixture
	req, err := http.NewRequest(http.MethodPost, destination, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	signer.sign(req, body, signingInstanceFixture, time.Unix(1795000000, 0))
	const signature = "v1=a72a768e871dfa6d8096d9a3bfc1ecd7e643f51e07e22a5afe93e8e0437ef69d"
	if req.Header.Get(webhookTimestamp) != "1795000000" || req.Header.Get(webhookSignature) != signature {
		t.Fatal("webhook signature does not match the documented receiver contract")
	}
	if req.URL.RawQuery != "service_provider_id=provider-test" {
		t.Fatal("the receiver should not receive the callback authorization")
	}
}

func TestWebhookSignerLimitsTheDestination(t *testing.T) {
	signer, err := newWebhookSigner("https://api.example.test", signingKeyFixture)
	if err != nil {
		t.Fatal(err)
	}
	for _, destination := range []string{
		"http://api.example.test/whatsapp/webhook" + signingQueryFixture,
		"https://other.example.test/whatsapp/webhook" + signingQueryFixture,
		"https://api.example.test:8443/whatsapp/webhook" + signingQueryFixture,
		"https://api.example.test/other" + signingQueryFixture,
		"https://api.example.test/whatsapp/webhook",
		"https://api.example.test/whatsapp/webhook" + signingQueryFixture + "&service_provider_id=second",
	} {
		req, err := http.NewRequest(http.MethodPost, destination, nil)
		if err != nil {
			t.Fatal(err)
		}
		signer.sign(req, []byte(signingMessageFixture), signingInstanceFixture, time.Unix(1795000000, 0))
		if req.Header.Get(webhookSignature) != "" || req.Header.Get(webhookTimestamp) != "" {
			t.Errorf("signed an unauthorized target %s", destination)
		}
	}
}

func TestWebhookSignerRequiresProviderAndInstanceAuthorization(t *testing.T) {
	signer, err := newWebhookSigner("https://api.example.test", signingKeyFixture)
	if err != nil {
		t.Fatal(err)
	}
	const endpoint = "https://api.example.test/whatsapp/webhook"
	const other = "10000000-0000-4000-8000-000000000002"
	for _, item := range []struct{ name, query, body, source string }{
		{"missing authorization", "?service_provider_id=provider-test", signingMessageFixture, signingInstanceFixture},
		{"wrong provider", "?service_provider_id=other&" + webhookAuthorization + "=" + signingAuthorizationFixture, signingMessageFixture, signingInstanceFixture},
		{"wrong instance in body", signingQueryFixture, `{"instanceId":"` + other + `"}`, other},
		{"wrong producer instance", signingQueryFixture, signingMessageFixture, other},
	} {
		t.Run(item.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodPost, endpoint+item.query, nil)
			if err != nil {
				t.Fatal(err)
			}
			signer.sign(req, []byte(item.body), item.source, time.Unix(1795000000, 0))
			if req.Header.Get(webhookSignature) != "" || req.URL.Query().Has(webhookAuthorization) {
				t.Fatal("unauthorized callback was signed or leaked the authorization")
			}
		})
	}
}

func TestWebhookSignerNormalizesHostAndPort(t *testing.T) {
	signer, err := newWebhookSigner("https://bücher.example.test:0443", signingKeyFixture)
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost,
		"https://xn--bcher-kva.example.test/whatsapp/webhook"+signingQueryFixture, nil)
	if err != nil {
		t.Fatal(err)
	}
	signer.sign(req, []byte(signingMessageFixture), signingInstanceFixture, time.Unix(1795000000, 0))
	if req.Header.Get(webhookSignature) == "" {
		t.Fatal("the canonical TLS authority did not match")
	}
	if _, err := newWebhookSigner("https://api.example.test:65536", signingKeyFixture); err == nil {
		t.Fatal("accepted an out-of-range port")
	}
}

func TestWebhookSignerUsesTheCurrentKeyWithPreviousAuthorization(t *testing.T) {
	const currentKey = "synthetic-replacement-delivery-key"
	producer, err := NewWebhookProducerWithSigning("", nil, "https://api.example.test", currentKey, signingKeyFixture)
	if err != nil {
		t.Fatal(err)
	}
	signer := producer.(*webhookProducer).signer
	req, err := http.NewRequest(http.MethodPost, "https://api.example.test/whatsapp/webhook"+signingQueryFixture, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !AcceptsSavedCallback("https://api.example.test", currentKey, signingKeyFixture, signingInstanceFixture, req.URL) {
		t.Fatal("the saved callback should remain eligible while its authorization is supported")
	}
	if AcceptsSavedCallback("https://api.example.test", currentKey, "", signingInstanceFixture, req.URL) {
		t.Fatal("retiring the previous key should refuse its saved callback")
	}
	signer.sign(req, []byte(signingMessageFixture), signingInstanceFixture, time.Unix(1795000000, 0))
	if req.Header.Get(webhookSignature) == "" || req.Header.Get(webhookSignature) ==
		"v1=a72a768e871dfa6d8096d9a3bfc1ecd7e643f51e07e22a5afe93e8e0437ef69d" {
		t.Fatal("the previous authorization did not produce a current transport signature")
	}
}

func TestSavedUnsignedCallbackPreservesLegacyQuery(t *testing.T) {
	destination := "https://receiver.example.test/inbound?topic=a;b"
	target, err := url.Parse(destination)
	if err != nil {
		t.Fatal(err)
	}
	if !AcceptsSavedCallback("", "", "", signingInstanceFixture, target) {
		t.Fatal("an existing unsigned webhook with a legacy query should still be eligible")
	}
}

func TestMalformedCallbackQueryDoesNotExposeAuthorization(t *testing.T) {
	const destination = "https://api.example.test/whatsapp/webhook" + signingQueryFixture + "%zz"
	req, err := http.NewRequest(http.MethodPost, destination, nil)
	if err != nil {
		t.Fatal(err)
	}
	if AcceptsSavedCallback("https://api.example.test", signingKeyFixture, "", signingInstanceFixture, req.URL) {
		t.Fatal("a malformed signed callback should not be eligible")
	}
	var signer *webhookSigner
	signer.sign(req, []byte(signingMessageFixture), signingInstanceFixture, time.Unix(1795000000, 0))
	if req.URL.RawQuery != "service_provider_id=provider-test" ||
		webhookLogURL(destination) != "https://api.example.test/whatsapp/webhook?service_provider_id=provider-test" {
		t.Fatal("malformed callback exposed the authorization")
	}
}

func TestWebhookRenewalPreservesReceiverAndProvider(t *testing.T) {
	const origin = "https://api.example.test"
	const endpoint = origin + "/whatsapp/webhook"
	authorized := endpoint + signingQueryFixture
	for _, item := range []struct {
		name, instanceID, before, after string
		allowed                         bool
	}{
		{"add authorization", signingInstanceFixture, endpoint + "?service_provider_id=provider-test", authorized, true},
		{"repeat authorized update", signingInstanceFixture, authorized, authorized, true},
		{"change provider", signingInstanceFixture, endpoint + "?service_provider_id=other", authorized, false},
		{"change receiver", signingInstanceFixture, "https://other.example.test/whatsapp/webhook" + signingQueryFixture, authorized, false},
		{"wrong instance", "10000000-0000-4000-8000-000000000002", authorized, authorized, false},
	} {
		t.Run(item.name, func(t *testing.T) {
			if got := CanRenewWebhookAuthorization(origin, signingKeyFixture, item.instanceID, item.before, item.after); got != item.allowed {
				t.Errorf("allowed = %t, want %t", got, item.allowed)
			}
		})
	}
}

func TestWebhookDestinationIdentityIgnoresOnlyAuthorization(t *testing.T) {
	const endpoint = "https://api.example.test/whatsapp/webhook?service_provider_id=provider-test"
	if got := DestinationIdentity(endpoint + "&" + webhookAuthorization + "=" + signingAuthorizationFixture); got != endpoint {
		t.Fatal("the callback authorization changed the delivery identity")
	}
	producer := &webhookProducer{url: endpoint}
	authorized := endpoint + "&" + webhookAuthorization + "=" + signingAuthorizationFixture
	if endpoints := producer.HistoryDestinations(authorized); len(endpoints) != 1 || endpoints[0] != authorized {
		t.Fatal("a matching global address replaced or duplicated the authorized callback")
	}
}

func TestSignedWebhookRetryPreservesTheBodyAndIdempotencyKey(t *testing.T) {
	const body = `{"event":"LoggedOut","instanceId":"` + signingInstanceFixture + `"}`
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
		if r.URL.RawQuery != "service_provider_id=provider-test" {
			t.Error("webhook request included the authorization")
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
	endpoint := server.URL + "/whatsapp/webhook" + signingQueryFixture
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
	endpoint := server.URL + "/whatsapp/webhook" + signingQueryFixture
	if err := producer.deliverConfirmedWebhook(context.Background(), []byte(signingMessageFixture),
		endpoint, "event", server.Client().Transport); err == nil {
		t.Fatal("a redirect was acknowledged as a signed delivery")
	}
}
