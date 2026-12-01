package webhook_producer

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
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
	hostname string
	port     uint16
	path     string
	key      []byte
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

func stripWebhookAuthorization(target *url.URL) {
	query := target.Query()
	if query.Has(webhookAuthorization) {
		query.Del(webhookAuthorization)
		target.RawQuery = query.Encode()
	}
}

func webhookLogURL(raw string) string {
	target, err := url.Parse(raw)
	if err != nil {
		return "[invalid webhook URL]"
	}
	stripWebhookAuthorization(target)
	return target.Redacted()
}

func (s *webhookSigner) sign(req *http.Request, body []byte, sourceInstanceID string, now time.Time) {
	query, err := url.ParseQuery(req.URL.RawQuery)
	authorizations := query[webhookAuthorization]
	if len(authorizations) != 0 {
		stripWebhookAuthorization(req.URL)
	}
	if s == nil || req.Method != http.MethodPost || req.URL.Scheme != "https" ||
		req.URL.User != nil || req.URL.EscapedPath() != s.path {
		return
	}
	hostname, port, valid := webhookAuthority(req.URL)
	providers := query["service_provider_id"]
	if !valid || hostname != s.hostname || port != s.port || err != nil || len(query) != 2 ||
		len(authorizations) != 1 || len(providers) != 1 || !webhookProviderID.MatchString(providers[0]) {
		return
	}

	var event struct {
		InstanceID string `json:"instanceId"`
	}
	if json.Unmarshal(body, &event) != nil || (sourceInstanceID != "" && sourceInstanceID != event.InstanceID) {
		return
	}
	instance, err := uuid.Parse(event.InstanceID)
	if err != nil || instance.String() != event.InstanceID {
		return
	}
	authorization, err := hex.DecodeString(authorizations[0])
	if err != nil || len(authorization) != sha256.Size {
		return
	}
	binding := hmac.New(sha256.New, s.key)
	binding.Write([]byte("evolution-go-callback-v1\n" + providers[0] + "\n" + event.InstanceID))
	if !hmac.Equal(authorization, binding.Sum(nil)) {
		return
	}

	timestamp := strconv.FormatInt(now.Unix(), 10)
	mac := hmac.New(sha256.New, s.key)
	mac.Write([]byte("evolution-go-webhook-v1\n" + timestamp + "\n" + providers[0] + "\n"))
	mac.Write(body)
	req.Header.Set(webhookTimestamp, timestamp)
	req.Header.Set(webhookSignature, "v1="+hex.EncodeToString(mac.Sum(nil)))
}
