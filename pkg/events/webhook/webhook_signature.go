package webhook_producer

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"golang.org/x/net/idna"
)

const (
	webhookSignature     = "X-Evolution-Go-Signature"
	webhookTimestamp     = "X-Evolution-Go-Timestamp"
	webhookAuthorization = "evolution_go_authorization"
)

var webhookProviderID = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

type webhookSigner struct {
	hostname    string
	port        uint16
	path        string
	key         []byte
	previousKey []byte
}

func newWebhookSigner(origin, secret string) (*webhookSigner, error) {
	if origin == "" && secret == "" {
		return nil, nil
	}
	base, err := url.Parse(origin)
	if err != nil || base.Scheme != "https" ||
		base.User != nil || base.ForceQuery || base.RawQuery != "" || base.Fragment != "" ||
		len(secret) < 32 {
		return nil, errors.New("webhook signing requires an HTTPS API base URL and a secret of at least 32 bytes")
	}
	hostname, port, valid := webhookAuthority(base)
	if !valid {
		return nil, errors.New("webhook signing requires a valid receiver host and port")
	}
	return &webhookSigner{
		hostname: hostname,
		port:     port,
		path:     strings.TrimRight(base.EscapedPath(), "/") + "/whatsapp/webhook",
		key:      []byte(secret),
	}, nil
}

func webhookAuthority(target *url.URL) (string, uint16, bool) {
	hostname := target.Hostname()
	if ip, err := netip.ParseAddr(hostname); err == nil {
		hostname = ip.String()
	} else {
		var err error
		hostname, err = idna.Lookup.ToASCII(hostname)
		if err != nil {
			return "", 0, false
		}
		hostname = strings.ToLower(hostname)
	}
	port, err := strconv.ParseUint(effectivePort(target), 10, 16)
	return hostname, uint16(port), hostname != "" && port > 0 && err == nil
}

// CallbackSigningFingerprint identifies the configured HTTPS receiver and key
// to host administrators without returning the shared signing key.
func CallbackSigningFingerprint(origin, key string) string {
	signer, err := newWebhookSigner(origin, key)
	if err != nil || signer == nil {
		return ""
	}
	host := signer.hostname
	if signer.port != 443 {
		host = net.JoinHostPort(host, strconv.Itoa(int(signer.port)))
	} else if strings.Contains(host, ":") {
		host = "[" + host + "]"
	}
	mac := hmac.New(sha256.New, signer.key)
	mac.Write([]byte("evolution-go-callback-readiness-v1\nhttps://" + host + signer.path))
	return hex.EncodeToString(mac.Sum(nil))
}

func stripWebhookAuthorization(target *url.URL) {
	parts := strings.Split(target.RawQuery, "&")
	remaining := parts[:0]
	for _, part := range parts {
		key, _, _ := strings.Cut(part, "=")
		decoded, err := url.QueryUnescape(key)
		if err != nil || decoded != webhookAuthorization {
			remaining = append(remaining, part)
		}
	}
	target.RawQuery = strings.Join(remaining, "&")
}

func webhookLogURL(raw string) string {
	target, err := url.Parse(raw)
	if err != nil {
		return "[invalid webhook URL]"
	}
	stripWebhookAuthorization(target)
	return target.Redacted()
}

// DestinationIdentity is the stored delivery address without its renewable
// callback authorization. Other URL components keep their original identity.
func DestinationIdentity(raw string) string {
	if split := strings.IndexByte(raw, '?'); split >= 0 {
		target, err := url.Parse(raw)
		if err == nil {
			before := target.RawQuery
			stripWebhookAuthorization(target)
			if target.RawQuery != before {
				return target.String()
			}
		}
	}
	return raw
}

func (s *webhookSigner) sign(req *http.Request, body []byte, sourceInstanceID string, now time.Time) {
	defer stripWebhookAuthorization(req.URL)
	if s == nil || req.Method != http.MethodPost || !req.URL.Query().Has(webhookAuthorization) {
		return
	}
	var event struct {
		InstanceID string `json:"instanceId"`
	}
	if json.Unmarshal(body, &event) != nil || (sourceInstanceID != "" && sourceInstanceID != event.InstanceID) {
		return
	}
	providerID := s.authorizedProvider(req.URL, event.InstanceID)
	if providerID == "" {
		return
	}

	timestamp := strconv.FormatInt(now.Unix(), 10)
	mac := hmac.New(sha256.New, s.key)
	mac.Write([]byte("evolution-go-webhook-v1\n" + timestamp + "\n" + providerID + "\n"))
	mac.Write(body)
	req.Header.Set(webhookTimestamp, timestamp)
	req.Header.Set(webhookSignature, "v1="+hex.EncodeToString(mac.Sum(nil)))
}

func (s *webhookSigner) authorizedProvider(target *url.URL, instanceID string) string {
	if target.Scheme != "https" || target.User != nil || target.EscapedPath() != s.path {
		return ""
	}
	hostname, port, valid := webhookAuthority(target)
	query, err := url.ParseQuery(target.RawQuery)
	providers, authorizations := query["service_provider_id"], query[webhookAuthorization]
	if !valid || hostname != s.hostname || port != s.port || err != nil || len(query) != 2 ||
		len(authorizations) != 1 || len(providers) != 1 || !webhookProviderID.MatchString(providers[0]) {
		return ""
	}
	instance, err := uuid.Parse(instanceID)
	if err != nil || instance.String() != instanceID {
		return ""
	}
	authorization, err := hex.DecodeString(authorizations[0])
	if err != nil || len(authorization) != sha256.Size {
		return ""
	}
	if matchesCallbackAuthorization(s.key, providers[0], instanceID, authorization) ||
		matchesCallbackAuthorization(s.previousKey, providers[0], instanceID, authorization) {
		return providers[0]
	}
	return ""
}

// AcceptsSavedCallback applies the producer's signing rules to a saved callback.
// Unsigned legacy callbacks keep their existing delivery behavior.
func AcceptsSavedCallback(origin, key, previousKey, instanceID string, target *url.URL) bool {
	query, err := url.ParseQuery(target.RawQuery)
	if err != nil {
		return false
	}
	if !query.Has(webhookAuthorization) {
		return true
	}
	signer, err := newWebhookSigner(origin, key)
	if err != nil || signer == nil {
		return false
	}
	if len(previousKey) >= 32 {
		signer.previousKey = []byte(previousKey)
	}
	return signer.authorizedProvider(target, instanceID) != ""
}

// CanRenewWebhookAuthorization permits changing only the authorization of an
// existing callback. Replacement credentials must use the current key.
func CanRenewWebhookAuthorization(origin, key, instanceID, previousURL, nextURL string) bool {
	signer, err := newWebhookSigner(origin, key)
	if err != nil || signer == nil {
		return false
	}
	previous, previousErr := url.Parse(previousURL)
	next, nextErr := url.Parse(nextURL)
	if previousErr != nil || nextErr != nil || signer.authorizedProvider(next, instanceID) == "" {
		return false
	}
	stripWebhookAuthorization(previous)
	stripWebhookAuthorization(next)
	return previous.String() == next.String()
}

func matchesCallbackAuthorization(key []byte, providerID, instanceID string, authorization []byte) bool {
	if len(key) == 0 {
		return false
	}
	binding := hmac.New(sha256.New, key)
	binding.Write([]byte("evolution-go-callback-v1\n" + providerID + "\n" + instanceID))
	return hmac.Equal(authorization, binding.Sum(nil))
}
