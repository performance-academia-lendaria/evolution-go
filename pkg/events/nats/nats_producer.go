package nats_producer

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strings"
	"time"

	producer_interfaces "github.com/evolution-foundation/evolution-go/pkg/events/interfaces"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/gomessguii/logger"
	"github.com/nats-io/nats.go"
)

func (p *natsProducer) PublishHistory(ctx context.Context, subject string, payload []byte, eventID string) error {
	return p.withHistoryStream(ctx, subject, func(js nats.JetStreamContext, stream string) error {
		message := nats.NewMsg(subject)
		message.Data = payload
		ack, err := js.PublishMsg(message, nats.ExpectStream(stream), nats.MsgId(eventIDForSubject(subject, eventID)), nats.Context(ctx))
		if err != nil {
			return err
		}
		if ack == nil || ack.Stream != stream || ack.Sequence == 0 {
			return errors.New("NATS did not confirm history publication")
		}
		return nil
	})
}

func (p *natsProducer) ValidateHistory(ctx context.Context, subject string) error {
	return p.withHistoryStream(ctx, subject, func(js nats.JetStreamContext, stream string) error {
		info, err := js.StreamInfo(stream, nats.Context(ctx))
		if err != nil {
			return err
		}
		if info.Config.Sealed {
			return errors.New("NATS history stream is sealed")
		}
		if info.Config.NoAck {
			return errors.New("NATS history stream has publication acknowledgements disabled")
		}
		return nil
	})
}

func (p *natsProducer) withHistoryStream(ctx context.Context, subject string, use func(nats.JetStreamContext, string) error) error {
	if p.url == "" {
		return errors.New("NATS history publisher is unconfigured")
	}
	return p.withBoundedConnection(ctx, natsPeer{}, func(conn *nats.Conn) error {
		js, err := conn.JetStream()
		if err != nil {
			return err
		}
		stream, err := js.StreamNameBySubject(subject, nats.Context(ctx))
		if err != nil {
			return fmt.Errorf("NATS history subject has no verified stream: %w", err)
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		return use(js, stream)
	})
}

// PublishLogout preserves Core NATS routing. Flush confirms that the server
// processed the publish, with no reconnect buffer or subscriber ack.
func (p *natsProducer) PublishLogout(ctx context.Context, subject string, payload []byte, eventID string) error {
	return p.withBoundedConnection(ctx, connectedNATSPeer(p.conn), func(conn *nats.Conn) error {
		message := nats.NewMsg(subject)
		message.Data = payload
		message.Header.Set("Nats-Msg-Id", eventIDForSubject(subject, eventID))
		err := conn.PublishMsg(message)
		if errors.Is(err, nats.ErrHeadersNotSupported) {
			err = conn.Publish(subject, payload)
		}
		if err != nil {
			return err
		}
		if err := conn.FlushWithContext(ctx); err != nil {
			return err
		}
		return conn.LastError()
	})
}

func eventIDForSubject(subject, eventID string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(subject+"\x00"+eventID)))
}

type natsPeer struct {
	endpoint   string
	serverID   string
	discovered []string
	tls        *tls.Config
}

func connectedNATSPeer(conn *nats.Conn) natsPeer {
	if conn == nil {
		return natsPeer{}
	}
	// The URL includes the credentials inherited from the configured
	// connection, including when the client discovered this peer.
	peer := natsPeer{
		endpoint:   conn.ConnectedUrl(),
		serverID:   conn.ConnectedServerId(),
		discovered: conn.DiscoveredServers(),
	}
	if state, err := conn.TLSConnectionState(); err == nil {
		peer.tls = &tls.Config{ServerName: state.ServerName}
	}
	if peer.endpoint != conn.ConnectedUrl() || peer.serverID != conn.ConnectedServerId() {
		return natsPeer{}
	}
	return peer
}

func (peer natsPeer) sameRoute(conn *nats.Conn) bool {
	// A broker can acknowledge a publish from another account without
	// reaching the original subscribers. Check the broker and credentials.
	endpoint := conn.ConnectedUrl()
	sameServer := peer.serverID != "" && peer.serverID == conn.ConnectedServerId()
	if !sameServer && !slices.ContainsFunc(peer.discovered, func(advertised string) bool {
		return sameNATSDialTarget(advertised, endpoint)
	}) {
		return false
	}
	active, activeErr := url.Parse(peer.endpoint)
	other, otherErr := url.Parse(endpoint)
	if activeErr != nil || otherErr != nil || active.User.String() != other.User.String() {
		return false
	}
	if peer.tls == nil {
		return true
	}
	_, err := conn.TLSConnectionState()
	return err == nil || other.Scheme == "wss"
}

func (p *natsProducer) withBoundedConnection(ctx context.Context, peer natsPeer, use func(*nats.Conn) error) error {
	deadline, bounded := ctx.Deadline()
	if !bounded {
		return errors.New("NATS history publication requires a deadline")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if peer.endpoint == "" {
		return withNATSConnection(ctx, p.url, nil, use)
	}
	configured, configuredTLS := natsFallback(p.url, peer.endpoint)
	if configured == "" {
		return withNATSConnection(ctx, peer.endpoint, peer.tls, use)
	}

	// A discovered peer may be the only reachable broker. Give it a head
	// start, then try the configured servers without shortening its deadline.
	preferred, stopPreferred := startNATSConnection(ctx, peer.endpoint, peer.tls)
	defer stopPreferred()
	delay := time.NewTimer(min(250*time.Millisecond, time.Until(deadline)/4))
	defer delay.Stop()
	select {
	case conn := <-preferred:
		if conn != nil {
			return useNATSConnection(ctx, conn, use)
		}
		return withNATSConnection(ctx, configured, configuredTLS, use)
	case <-delay.C:
	case <-ctx.Done():
		return ctx.Err()
	}
	fallback, stopFallback := startNATSConnection(ctx, configured, configuredTLS)
	defer stopFallback()
	var parkedFallback *nats.Conn
	for preferred != nil || fallback != nil {
		select {
		case conn := <-preferred:
			if conn != nil {
				stopFallback()
				return useNATSConnection(ctx, conn, use)
			}
			if parkedFallback != nil {
				return useNATSConnection(ctx, parkedFallback, use)
			}
			preferred = nil
		case conn := <-fallback:
			if conn != nil && (preferred == nil || peer.sameRoute(conn)) {
				stopPreferred()
				return useNATSConnection(ctx, conn, use)
			}
			// Keep a different route ready for a definite failure of the
			// active peer. It cannot claim a delivery for the active route.
			parkedFallback = conn
			fallback = nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return natsConnectionError(ctx)
}

func startNATSConnection(ctx context.Context, endpoint string, tlsConfig *tls.Config) (<-chan *nats.Conn, context.CancelFunc) {
	attempt, cancel := context.WithCancel(ctx)
	ready := make(chan *nats.Conn)
	go func() {
		defer close(ready)
		_ = withNATSConnection(attempt, endpoint, tlsConfig, func(conn *nats.Conn) error {
			select {
			case ready <- conn:
				// Keep ownership of the socket until the caller finishes.
				<-attempt.Done()
			case <-attempt.Done():
			}
			return nil
		})
	}()
	return ready, cancel
}

func withNATSConnection(ctx context.Context, endpoint string, tlsConfig *tls.Config, use func(*nats.Conn) error) error {
	// A legacy Core connection can buffer payloads during reconnect, even
	// after a request times out. Open an unbuffered connection for this send.
	// nats.Connect supplies the ordinary Core default for an empty URL.
	deadline, _ := ctx.Deadline()
	dialer := &historyNATSDialer{ctx: ctx}
	defer dialer.close()
	options := []nats.Option{
		nats.NoReconnect(), nats.ReconnectBufSize(0), nats.SkipHostLookup(),
		nats.Timeout(time.Until(deadline)), nats.SetCustomDialer(dialer),
	}
	if tlsConfig != nil {
		options = append(options, nats.Secure(tlsConfig))
	}
	conn, err := nats.Connect(endpoint, options...)
	if err != nil {
		return natsConnectionError(ctx)
	}
	defer conn.Close()
	return useNATSConnection(ctx, conn, use)
}

func natsConnectionError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return errors.New("NATS history connection failed")
}

func useNATSConnection(ctx context.Context, conn *nats.Conn, use func(*nats.Conn) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return use(conn)
}

func natsFallback(configured, peer string) (string, *tls.Config) {
	// Match the SDK's treatment of trailing slashes and empty list entries.
	var entries []string
	for _, entry := range strings.Split(configured, ",") {
		if strings.TrimSuffix(strings.TrimSpace(entry), "/") != "" {
			entries = append(entries, entry)
		}
	}
	if len(entries) == 0 {
		entries = append(entries, nats.DefaultURL)
	}
	remaining := entries[:0]
	var tlsConfig *tls.Config
	for _, entry := range entries {
		endpoint := strings.TrimSuffix(strings.TrimSpace(entry), "/")
		if !sameNATSDialTarget(endpoint, peer) {
			remaining = append(remaining, entry)
			continue
		}
		// The SDK applies an explicit TLS scheme to the entire list. Keep
		// that policy if the explicit TLS endpoint is handled as the peer.
		scheme, _, _ := strings.Cut(strings.ToLower(endpoint), "://")
		if scheme == "tls" || scheme == "wss" {
			tlsConfig = &tls.Config{MinVersion: tls.VersionTLS12}
		}
	}
	return strings.Join(remaining, ","), tlsConfig
}

func sameNATSDialTarget(endpoint, peer string) bool {
	if !strings.Contains(endpoint, "://") {
		endpoint = "nats://" + endpoint
	}
	first, firstErr := url.Parse(endpoint)
	second, secondErr := url.Parse(peer)
	return firstErr == nil && secondErr == nil && first.Scheme == second.Scheme &&
		strings.EqualFold(first.Hostname(), second.Hostname()) && natsPort(first) == natsPort(second) &&
		first.EscapedPath() == second.EscapedPath() && first.RawQuery == second.RawQuery
}

func natsPort(target *url.URL) string {
	if port := target.Port(); port != "" {
		return port
	}
	switch target.Scheme {
	case "ws":
		return "80"
	case "wss":
		return "443"
	default:
		return "4222"
	}
}

type historyNATSDialer struct {
	ctx     context.Context
	cleanup []func()
}

func (d *historyNATSDialer) Dial(network, address string) (net.Conn, error) {
	dialer := net.Dialer{}
	conn, err := dialer.DialContext(d.ctx, network, address)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(d.ctx, func() { _ = conn.Close() })
	d.cleanup = append(d.cleanup, func() {
		stop()
		_ = conn.Close()
	})
	return conn, nil
}

func (d *historyNATSDialer) close() {
	for _, closeConn := range d.cleanup {
		closeConn()
	}
}

type natsProducer struct {
	conn              *nats.Conn
	url               string
	natsGlobalEnabled bool
	natsGlobalEvents  []string
	loggerWrapper     *logger_wrapper.LoggerManager
}

func NewNatsProducer(
	url string,
	natsGlobalEnabled bool,
	natsGlobalEvents []string,
	loggerWrapper *logger_wrapper.LoggerManager,
) producer_interfaces.Producer {
	conn, err := nats.Connect(url)
	if err != nil {
		logger.LogError("Failed to connect to NATS: %v", err)
		return &natsProducer{
			conn:              nil,
			url:               url,
			natsGlobalEnabled: false,
			natsGlobalEvents:  nil,
			loggerWrapper:     loggerWrapper,
		}
	}

	return &natsProducer{
		conn:              conn,
		url:               url,
		natsGlobalEnabled: natsGlobalEnabled,
		natsGlobalEvents:  natsGlobalEvents,
		loggerWrapper:     loggerWrapper,
	}
}

func (p *natsProducer) Produce(
	queueName string,
	payload []byte,
	natsEnable string,
	userID string,
) error {
	p.loggerWrapper.GetLogger(userID).LogInfo("[%s] NATS Producer - Starting produce for subject: %s", userID, queueName)
	p.loggerWrapper.GetLogger(userID).LogInfo("[%s] NATS Producer - Global enabled: %v", userID, p.natsGlobalEnabled)

	if p.conn == nil {
		p.loggerWrapper.GetLogger(userID).LogWarn("[%s] NATS connection is nil", userID)
		return nil
	}

	if natsEnable == "global" {
		p.loggerWrapper.GetLogger(userID).LogInfo("[%s] Publishing to global subject: %s", userID, queueName)
		err := p.conn.Publish(queueName, payload)
		if err != nil {
			p.loggerWrapper.GetLogger(userID).LogError("[%s] Failed to publish message to subject %s: %v", userID, queueName, err)
			return err
		}
		p.loggerWrapper.GetLogger(userID).LogInfo("[%s] Message published successfully to subject: %s", userID, queueName)
	}

	if natsEnable == "enabled" {
		err := p.conn.Publish(queueName, payload)
		if err != nil {
			p.loggerWrapper.GetLogger(userID).LogError("[%s] Failed to publish message to instance subject %s: %v", userID, queueName, err)
			return err
		}
		p.loggerWrapper.GetLogger(userID).LogInfo("[%s] Message published successfully to instance subject: %s", userID, queueName)
	}

	return nil
}

// CreateGlobalQueues não faz nada para NATS producer pois os subjects são criados dinamicamente
func (p *natsProducer) CreateGlobalQueues() error {
	return nil
}
