package webhook_producer

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	producer_interfaces "github.com/evolution-foundation/evolution-go/pkg/events/interfaces"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
)

type webhookProducer struct {
	url           string
	loggerWrapper *logger_wrapper.LoggerManager
}

func NewWebhookProducer(
	url string,
	loggerWrapper *logger_wrapper.LoggerManager,
) producer_interfaces.Producer {
	return &webhookProducer{
		url:           url,
		loggerWrapper: loggerWrapper,
	}
}

func (p *webhookProducer) Produce(
	queueName string,
	payload []byte,
	webhookUrl string,
	userID string,
) error {
	splitQueue := strings.Split(queueName, ".")

	if len(splitQueue) < 2 {
		return nil
	}

	if p.url != "" {
		go p.sendWebhookWithRetry(p.url, payload, 5, 30*time.Second, userID)
	}
	if webhookUrl != "" {
		go p.sendWebhookWithRetry(webhookUrl, payload, 5, 30*time.Second, userID)
	}

	return nil
}

func (p *webhookProducer) HistoryDestinations(instanceURL string) []string {
	if p.url == "" || p.url == instanceURL {
		return []string{instanceURL}
	}
	return []string{p.url, instanceURL}
}

// DeliverHistory reports the HTTP result so the history queue can retain a
// failed destination and record confirmed ones independently.
func (p *webhookProducer) DeliverHistory(ctx context.Context, payload []byte, endpoint string, key string) error {
	return deliverConfirmedWebhook(ctx, payload, endpoint, key, nil, false)
}

func (p *webhookProducer) DeliverLogout(ctx context.Context, payload []byte, endpoint, key string, authorize func(func() error) error) error {
	return p.DeliverLogoutWithRequestFence(ctx, payload, endpoint, key, func(_ bool, send func() error) error {
		return authorize(send)
	})
}

func (p *webhookProducer) DeliverLogoutWithRequestFence(ctx context.Context, payload []byte, endpoint, key string, authorize func(bool, func() error) error, redirects ...func(string) error) error {
	var requestReady atomic.Bool
	ctx = httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			if conn, ok := info.Conn.(interface{ ConnectionState() tls.ConnectionState }); ok &&
				conn.ConnectionState().NegotiatedProtocol == "h2" {
				// HTTP/2 can write control frames before encoding request headers.
				return
			}
			requestReady.Store(true)
		},
		WroteHeaderField: func(string, []string) { requestReady.Store(true) },
	})
	transport := logoutHTTPTransport(ctx, http.DefaultTransport.(*http.Transport), func(send func() error) error {
		return authorize(requestReady.Load(), send)
	})
	defer transport.CloseIdleConnections()
	return deliverConfirmedWebhook(ctx, payload, endpoint, key, transport, true, redirects...)
}

func deliverConfirmedWebhook(ctx context.Context, payload []byte, endpoint, key string, transport http.RoundTripper, allowHTTPSUpgrade bool, redirects ...func(string) error) error {
	client := &http.Client{Transport: transport, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if len(via) >= 5 || req.Method != http.MethodPost || req.Response == nil ||
			(req.Response.StatusCode != http.StatusTemporaryRedirect && req.Response.StatusCode != http.StatusPermanentRedirect) {
			return http.ErrUseLastResponse
		}
		previous := via[len(via)-1].URL
		sameOrigin := req.URL.Scheme == previous.Scheme && strings.EqualFold(req.URL.Hostname(), previous.Hostname()) &&
			effectivePort(req.URL) == effectivePort(previous)
		if !sameOrigin && !(allowHTTPSUpgrade && sameHostHTTPSUpgrade(previous, req.URL)) {
			return http.ErrUseLastResponse
		}
		for _, follow := range redirects {
			if err := follow(req.URL.String()); err != nil {
				return &webhookFenceError{cause: err}
			}
		}
		return nil
	}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return errors.New("invalid history webhook destination")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	resp, err := client.Do(req)
	if err != nil {
		var fence *webhookFenceError
		if errors.As(err, &fence) {
			return fence.cause
		}
		return errors.New("history webhook request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("history webhook returned HTTP %d", resp.StatusCode)
	}
	return nil
}

func sameHostHTTPSUpgrade(from, to *url.URL) bool {
	return from.Scheme == "http" && to.Scheme == "https" && to.User == nil &&
		strings.EqualFold(from.Hostname(), to.Hostname()) &&
		effectivePort(from) == "80" && effectivePort(to) == "443"
}

func effectivePort(target *url.URL) string {
	port := target.Port()
	if port == "" {
		switch target.Scheme {
		case "http":
			return "80"
		case "https":
			return "443"
		}
	}
	return port
}

func (p *webhookProducer) sendWebhookWithRetry(url string, body []byte, maxRetries int, retryInterval time.Duration, userID string) {
	for i := 0; i < maxRetries; i++ {
		err, responseBody, statusCode := p.sendWebhook(url, body, userID)
		if err == nil {
			p.loggerWrapper.GetLogger(userID).LogInfo("[%s] webhook sent successfully - url: %s, status: %d, response: %s", userID, url, statusCode, string(responseBody))
			return
		}
		p.loggerWrapper.GetLogger(userID).LogWarn("[%s] webhook failed - url: %s, attempt: %d, error: %v", userID, url, i+1, err)

		time.Sleep(retryInterval)
	}
	p.loggerWrapper.GetLogger(userID).LogError("[%s] webhook failed after maximum retries - url: %s", userID, url)
}

func (p *webhookProducer) sendWebhook(url string, body []byte, userID string) (error, []byte, int) {
	req, err := http.NewRequest("POST", url, bytes.NewBuffer(body))
	if err != nil {
		return err, nil, 0
	}

	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		return err, nil, 0
	}
	defer resp.Body.Close()

	responseBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("erro ao ler resposta: %v", err), nil, 0
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return errors.New("received non-2xx response: " + resp.Status), responseBody, resp.StatusCode
	}

	return nil, responseBody, resp.StatusCode
}

// CreateGlobalQueues não faz nada para webhook producer
func (p *webhookProducer) CreateGlobalQueues() error {
	return nil
}
