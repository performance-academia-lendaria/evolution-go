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
	"sync/atomic"
	"time"

	producer_interfaces "github.com/evolution-foundation/evolution-go/pkg/events/interfaces"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/gomessguii/logger"
	"github.com/nats-io/nats.go"
)

var errNATSRouteUnverified = errors.New("NATS delivery route could not be verified")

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
	return p.withBoundedConnection(ctx, p.logoutPeer(), func(conn *nats.Conn) error {
		js, err := conn.JetStream()
		if err != nil {
			return err
		}
		stream, err := js.StreamNameBySubject(subject, nats.Context(ctx))
		if err != nil {
			return fmt.Errorf("NATS history subject has no verified stream: %w", err)
		}
		return p.useVerifiedRoute(ctx, conn, func(*nats.Conn) error { return use(js, stream) })
	})
}

// PublishLogout preserves Core NATS routing. Flush confirms that the server
// processed the publish, with no reconnect buffer or subscriber ack.
func (p *natsProducer) PublishLogout(ctx context.Context, subject string, payload []byte, eventID string) error {
	return p.withBoundedConnection(ctx, p.logoutPeer(), func(conn *nats.Conn) error {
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
	cluster    string
	discovered []string
	tls        *tls.Config
}

func (p *natsProducer) connectedNATSPeer(conn *nats.Conn) natsPeer {
	if conn == nil {
		return natsPeer{}
	}
	// The URL includes the credentials inherited from the configured
	// connection, including when the client discovered this peer.
	peer := natsPeer{
		endpoint:   conn.ConnectedUrl(),
		serverID:   conn.ConnectedServerId(),
		cluster:    conn.ConnectedClusterName(),
		discovered: conn.DiscoveredServers(),
	}
	peer.tls = p.natsTLSConfig(conn)
	if peer.endpoint != conn.ConnectedUrl() || peer.serverID != conn.ConnectedServerId() {
		return natsPeer{}
	}
	return peer
}

func (p *natsProducer) natsTLSConfig(conn *nats.Conn) *tls.Config {
	endpoint := conn.ConnectedUrl()
	if endpoint == "" || !natsConnectionUsesTLS(conn) || conn.ConnectedUrl() != endpoint {
		return nil
	}
	config := conn.Opts.TLSConfig.Clone()
	if config == nil {
		config = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	if p.observesTLS {
		// Only the ordinary connection may update the observed TLS name.
		config.VerifyConnection = p.originalTLSVerifier
	}
	return config
}

func (p *natsProducer) observeTLS(options *nats.Options) error {
	seeds := natsFallback(p.url, natsPeer{}, nil)
	first, err := parseNATSEndpoint(seeds[0].url)
	// nats.go starts TLS for a WebSocket whenever TLSConfig is present.
	if err == nil && first.Scheme == "ws" && seeds[0].tls == nil {
		return nil
	}
	config := options.TLSConfig.Clone()
	if config == nil {
		config = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	p.observesTLS = true
	p.originalTLSVerifier = config.VerifyConnection
	config.VerifyConnection = func(state tls.ConnectionState) error {
		if p.originalTLSVerifier != nil {
			if err := p.originalTLSVerifier(state); err != nil {
				return err
			}
		}
		serverName := state.ServerName
		p.verifiedServerName.Store(&serverName)
		return nil
	}
	options.TLSConfig = config
	// Leave Secure unchanged so nats:// brokers can still negotiate plaintext or TLS.
	return nil
}

func (p *natsProducer) rememberTLS(conn *nats.Conn) {
	if config := p.natsTLSConfig(conn); config != nil {
		p.negotiatedTLS.Store(config)
	}
}

func (p *natsProducer) logoutPeer() natsPeer {
	if p.conn == nil {
		return natsPeer{}
	}
	serverName := p.verifiedServerName.Load()
	peer := p.connectedNATSPeer(p.conn)
	if peer.tls != nil {
		p.negotiatedTLS.Store(peer.tls)
		// A discovered IP may use the certificate of its configured DNS
		// endpoint. Use the name verified by this connection's TLS handshake.
		if peer.tls.ServerName == "" {
			active, _ := parseNATSEndpoint(peer.endpoint)
			if active != nil && net.ParseIP(active.Hostname()) != nil &&
				hasNATSEndpoint(peer.discovered, peer.endpoint) {
				if serverName != nil && serverName == p.verifiedServerName.Load() && *serverName != "" {
					peer.tls = peer.tls.Clone()
					peer.tls.ServerName = *serverName
				} else if seeds := natsFallback(p.url, natsPeer{}, nil); len(seeds) == 1 {
					seed, err := parseNATSEndpoint(seeds[0].url)
					if err == nil && net.ParseIP(seed.Hostname()) == nil {
						peer.tls = peer.tls.Clone()
						peer.tls.ServerName = seed.Hostname()
					}
				}
			}
		}
	}
	if p.conn.IsClosed() {
		peer.tls = p.closedTLS()
	}
	return peer
}

func (p *natsProducer) closedTLS() *tls.Config {
	if config := p.negotiatedTLS.Load(); config != nil {
		return config
	}
	if p.conn.Opts.Secure {
		return &tls.Config{MinVersion: tls.VersionTLS12}
	}
	return nil
}

func (peer natsPeer) sameRoute(conn *nats.Conn) bool {
	// A broker can acknowledge a publish from another account without
	// reaching the original subscribers. Check the broker and credentials.
	endpoint := conn.ConnectedUrl()
	sameServer := peer.serverID != "" && peer.serverID == conn.ConnectedServerId()
	if !sameServer {
		// The ordinary connection's discovery pool can include servers
		// from a previous route. This dedicated connection has seen only
		// its own broker's announcements.
		discovered := hasNATSEndpoint(peer.discovered, endpoint)
		sameCluster := peer.cluster != "" && peer.cluster == conn.ConnectedClusterName()
		// The SDK omits explicitly configured peers from discovery.
		// Their cluster name is useful only with a fresh advertisement
		// that includes the active endpoint.
		if (!discovered && !sameCluster) || !hasNATSEndpoint(conn.DiscoveredServers(), peer.endpoint) {
			return false
		}
	}
	if !sameNATSCredentials(peer.endpoint, endpoint) {
		return false
	}
	return peer.tls == nil || natsConnectionUsesTLS(conn)
}

func hasNATSEndpoint(endpoints []string, target string) bool {
	return slices.ContainsFunc(endpoints, func(endpoint string) bool {
		return sameNATSDialTarget(endpoint, target)
	})
}

func natsConnectionUsesTLS(conn *nats.Conn) bool {
	// In nats.go v1.39, TLSConnectionState reads connection status without
	// locking. TLSRequired reads the TLS policy announced by the broker under
	// lock. The configured Secure flag is fixed before Connect returns.
	return conn.Opts.Secure || conn.TLSRequired()
}

type natsEndpoint struct {
	url           string
	tls           *tls.Config
	tryPlainAfter <-chan struct{}
}

type natsDialResult struct {
	conn  *nats.Conn
	index int
}

func (p *natsProducer) verifiedRoute(conn *nats.Conn) bool {
	if p.conn != nil {
		active := p.connectedNATSPeer(p.conn)
		if active.endpoint != "" {
			return active.sameRoute(conn)
		}
		if !p.conn.IsClosed() {
			// The ordinary producer can still reconnect or switch routes.
			return false
		}
		if p.closedTLS() != nil && !natsConnectionUsesTLS(conn) {
			return false
		}
	}
	// With no active connection, a single configured target identifies the
	// route even after a broker restart. Multiple targets are ambiguous.
	seeds := natsFallback(p.url, natsPeer{}, nil)
	if len(seeds) != 1 {
		return false
	}
	normalized := strings.TrimSuffix(strings.TrimSpace(seeds[0].url), "/")
	return sameNATSDialTarget(normalized, conn.ConnectedUrl()) && sameNATSCredentials(normalized, conn.ConnectedUrl())
}

func (p *natsProducer) useVerifiedRoute(ctx context.Context, conn *nats.Conn, use func(*nats.Conn) error) error {
	if !p.verifiedRoute(conn) {
		return errNATSRouteUnverified
	}
	return useNATSConnection(ctx, conn, use)
}

func (p *natsProducer) withBoundedConnection(ctx context.Context, peer natsPeer, use func(*nats.Conn) error) error {
	deadline, bounded := ctx.Deadline()
	if !bounded {
		return errors.New("NATS history publication requires a deadline")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	allowConfiguredPlain := make(chan struct{})
	seeds := natsFallback(p.url, peer, allowConfiguredPlain)
	if p.conn == nil && peer.endpoint == "" && len(seeds) != 1 {
		return errNATSRouteUnverified
	}
	if peer.endpoint == "" && len(seeds) == 1 {
		return withNATSConnection(ctx, seeds[0].url, seeds[0].tls, func(conn *nats.Conn) error {
			return p.useVerifiedRoute(ctx, conn, use)
		})
	}
	if len(seeds) == 0 {
		return withNATSConnection(ctx, peer.endpoint, peer.tls, func(conn *nats.Conn) error {
			return p.useVerifiedRoute(ctx, conn, use)
		})
	}

	// The active peer has the full deadline. Give the configured endpoints
	// independent handshakes, so one silent broker cannot starve the others.
	results := make(chan natsDialResult)
	cancels := make([]context.CancelFunc, len(seeds)+1)
	defer func() {
		for _, stop := range cancels {
			if stop != nil {
				stop()
			}
		}
	}()
	publish := func(winner natsDialResult) error {
		for index, stop := range cancels {
			if stop != nil && index != winner.index {
				stop()
			}
		}
		return p.useVerifiedRoute(ctx, winner.conn, use)
	}

	pending := 0
	launchSeeds := func() {
		for index, seed := range seeds {
			cancels[index+1] = startNATSConnection(ctx, seed, results, index+1)
			pending++
		}
	}
	var launchAt <-chan time.Time
	if peer.endpoint != "" {
		cancels[0] = startNATSConnection(ctx, natsEndpoint{url: peer.endpoint, tls: peer.tls}, results, 0)
		pending++
		timer := time.NewTimer(min(250*time.Millisecond, time.Until(deadline)/4))
		defer timer.Stop()
		launchAt = timer.C
	} else {
		close(allowConfiguredPlain)
		launchSeeds()
	}
	for pending > 0 {
		select {
		case <-launchAt:
			launchAt = nil
			launchSeeds()
		case result := <-results:
			pending--
			if result.index == 0 {
				if result.conn != nil && p.verifiedRoute(result.conn) {
					return publish(result)
				}
				cancels[result.index]()
				close(allowConfiguredPlain)
				if launchAt != nil {
					launchAt = nil
					launchSeeds()
				}
			} else if result.conn != nil {
				if p.verifiedRoute(result.conn) {
					return publish(result)
				}
				// A successful connection to another account cannot claim
				// delivery while the ordinary producer uses a different route.
				cancels[result.index]()
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return natsConnectionError(ctx)
}

func startNATSConnection(ctx context.Context, target natsEndpoint, results chan<- natsDialResult, index int) context.CancelFunc {
	attempt, cancel := context.WithCancel(ctx)
	go func() {
		offer := func(conn *nats.Conn) error {
			select {
			case results <- natsDialResult{conn: conn, index: index}:
				<-attempt.Done()
			case <-attempt.Done():
			}
			return nil
		}
		err := withNATSConnection(attempt, target.url, target.tls, offer)
		if errors.Is(err, nats.ErrSecureConnWanted) && target.tryPlainAfter != nil {
			// The configured nats:// broker announced no TLS support. An
			// encrypted or still-pending active route takes precedence.
			select {
			case <-target.tryPlainAfter:
				err = withNATSConnection(attempt, target.url, nil, offer)
			case <-attempt.Done():
				return
			}
		}
		if err != nil {
			select {
			case results <- natsDialResult{index: index}:
			case <-attempt.Done():
			}
		}
	}()
	return cancel
}

func withNATSConnection(ctx context.Context, endpoint string, tlsConfig *tls.Config, use func(*nats.Conn) error) error {
	// A legacy Core connection can buffer payloads during reconnect, even
	// after a request times out. Open an unbuffered connection for this send.
	// nats.Connect supplies the ordinary Core default for an empty URL.
	deadline, bounded := ctx.Deadline()
	if !bounded {
		return errors.New("NATS history publication requires a deadline")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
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
	if errors.Is(err, nats.ErrSecureConnWanted) {
		return err
	}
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

func natsFallback(configured string, peer natsPeer, allowPlain <-chan struct{}) []natsEndpoint {
	// Connect strips whitespace and one trailing slash. Retain the original
	// URL for the SDK and use the normalized value when comparing routes.
	type seed struct {
		original   string
		normalized string
	}
	var entries []seed
	var requireTLS bool
	for _, entry := range strings.Split(configured, ",") {
		normalized := strings.TrimSuffix(strings.TrimSpace(entry), "/")
		if normalized == "" {
			continue
		}
		entries = append(entries, seed{original: entry, normalized: normalized})
		scheme, _, _ := strings.Cut(strings.ToLower(normalized), "://")
		requireTLS = requireTLS || scheme == "tls" || scheme == "wss"
	}
	if len(entries) == 0 {
		entries = append(entries, seed{original: nats.DefaultURL, normalized: nats.DefaultURL})
	}
	targets := make([]natsEndpoint, 0, len(entries))
	for _, entry := range entries {
		if sameNATSDialTarget(entry.normalized, peer.endpoint) && sameNATSCredentials(entry.normalized, peer.endpoint) {
			continue
		}
		target := natsEndpoint{url: entry.original}
		if requireTLS {
			target.tls = &tls.Config{MinVersion: tls.VersionTLS12}
		} else if peer.tls != nil {
			target.tls = peer.tls.Clone()
			if peer.endpoint != "" {
				target.tls.ServerName = ""
				target.tryPlainAfter = allowPlain
			}
		}
		targets = append(targets, target)
	}
	return targets
}

func sameNATSCredentials(first, second string) bool {
	active, activeErr := parseNATSEndpoint(first)
	other, otherErr := parseNATSEndpoint(second)
	return activeErr == nil && otherErr == nil && active.User.String() == other.User.String()
}

func parseNATSEndpoint(endpoint string) (*url.URL, error) {
	endpoint = strings.TrimSpace(endpoint)
	if !strings.Contains(endpoint, "://") {
		endpoint = "nats://" + endpoint
	}
	return url.Parse(endpoint)
}

func sameNATSDialTarget(endpoint, peer string) bool {
	first, firstErr := parseNATSEndpoint(endpoint)
	second, secondErr := parseNATSEndpoint(peer)
	if firstErr != nil || secondErr != nil {
		return false
	}
	// A native NATS endpoint can negotiate TLS or be dialed explicitly with
	// TLS. Callers check the connection's TLS policy separately.
	sameTransport := first.Scheme == second.Scheme ||
		first.Scheme == "nats" && second.Scheme == "tls" ||
		first.Scheme == "tls" && second.Scheme == "nats"
	return sameTransport &&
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
	conn                *nats.Conn
	negotiatedTLS       atomic.Pointer[tls.Config]
	verifiedServerName  atomic.Pointer[string]
	observesTLS         bool
	originalTLSVerifier func(tls.ConnectionState) error
	url                 string
	natsGlobalEnabled   bool
	natsGlobalEvents    []string
	loggerWrapper       *logger_wrapper.LoggerManager
}

// NewNatsLogoutPublisher uses a bounded connection per publish and does
// not wait for an ordinary broker connection during recovery startup.
func NewNatsLogoutPublisher(endpoint string) producer_interfaces.Producer {
	return &natsProducer{url: endpoint}
}

func NewNatsProducer(
	url string,
	natsGlobalEnabled bool,
	natsGlobalEvents []string,
	loggerWrapper *logger_wrapper.LoggerManager,
) producer_interfaces.Producer {
	producer := &natsProducer{
		url: url, natsGlobalEnabled: natsGlobalEnabled, natsGlobalEvents: natsGlobalEvents, loggerWrapper: loggerWrapper,
	}
	if err := producer.connect(); err != nil {
		logger.LogError("Failed to connect to NATS: %v", err)
		producer.natsGlobalEnabled = false
		producer.natsGlobalEvents = nil
	}
	return producer
}

func (p *natsProducer) connect(options ...nats.Option) error {
	options = append(options, nats.RetryOnFailedConnect(true), nats.MaxReconnects(-1),
		nats.ReconnectHandler(p.rememberTLS), p.observeTLS)
	conn, err := nats.Connect(p.url, options...)
	if err != nil {
		return err
	}
	p.conn = conn
	p.rememberTLS(conn)
	return nil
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
