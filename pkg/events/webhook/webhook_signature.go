package webhook_producer

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	webhookSignature = "X-Evolution-Go-Signature"
	webhookTimestamp = "X-Evolution-Go-Timestamp"
)

var webhookProviderID = regexp.MustCompile(`^[a-zA-Z0-9_-]+$`)

type webhookSigner struct {
	hostname string
	port     string
	path     string
	key      []byte
}

func newWebhookSigner(origin, secret string) (*webhookSigner, error) {
	if origin == "" && secret == "" {
		return nil, nil
	}
	base, err := url.Parse(origin)
	if err != nil || base.Scheme != "https" || base.Hostname() == "" ||
		base.User != nil || base.ForceQuery || base.RawQuery != "" || base.Fragment != "" ||
		len(secret) < 32 {
		return nil, errors.New("webhook signing requires an HTTPS API base URL and a secret of at least 32 bytes")
	}
	return &webhookSigner{
		hostname: base.Hostname(),
		port:     effectivePort(base),
		path:     strings.TrimRight(base.EscapedPath(), "/") + "/whatsapp/webhook",
		key:      []byte(secret),
	}, nil
}

func (s *webhookSigner) sign(req *http.Request, body []byte, now time.Time) {
	if s == nil || req.Method != http.MethodPost || req.URL.Scheme != "https" ||
		req.URL.User != nil || !strings.EqualFold(req.URL.Hostname(), s.hostname) ||
		effectivePort(req.URL) != s.port || req.URL.EscapedPath() != s.path {
		return
	}
	query, err := url.ParseQuery(req.URL.RawQuery)
	providers := query["service_provider_id"]
	if err != nil || len(query) != 1 || len(providers) != 1 || !webhookProviderID.MatchString(providers[0]) {
		return
	}

	timestamp := strconv.FormatInt(now.Unix(), 10)
	mac := hmac.New(sha256.New, s.key)
	mac.Write([]byte("evolution-go-webhook-v1\n" + timestamp + "\n" + providers[0] + "\n"))
	mac.Write(body)
	req.Header.Set(webhookTimestamp, timestamp)
	req.Header.Set(webhookSignature, "v1="+hex.EncodeToString(mac.Sum(nil)))
}
