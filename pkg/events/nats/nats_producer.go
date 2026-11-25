package nats_producer

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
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
	return p.withBoundedConnection(ctx, "", nil, func(conn *nats.Conn) error {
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
	var peer string
	var peerTLS *tls.Config
	if p.conn != nil {
		// The connected URL carries the same credentials used by the
		// ordinary producer, including for an implicitly discovered peer.
		peer = p.conn.ConnectedUrl()
		if state, err := p.conn.TLSConnectionState(); err == nil {
			peerTLS = &tls.Config{ServerName: state.ServerName}
		}
		if peer != p.conn.ConnectedUrl() {
			peer = ""
		}
	}
	return p.withBoundedConnection(ctx, peer, peerTLS, func(conn *nats.Conn) error {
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

func (p *natsProducer) withBoundedConnection(ctx context.Context, peer string, peerTLS *tls.Config, use func(*nats.Conn) error) error {
	deadline, bounded := ctx.Deadline()
	if !bounded {
		return errors.New("NATS history publication requires a deadline")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// A legacy Core connection can buffer payloads during reconnect, even
	// after a request times out. Open one unbuffered connection per attempt.
	// nats.Connect supplies the ordinary Core default for an empty URL.
	dialer := &historyNATSDialer{ctx: ctx}
	defer dialer.close()
	options := []nats.Option{nats.NoReconnect(), nats.ReconnectBufSize(0), nats.SkipHostLookup()}
	var conn *nats.Conn
	var err error
	if peerBudget := time.Until(deadline) / 2; peer != "" && peerBudget > 0 && !sameNATSDialTarget(p.url, peer) {
		connectCtx, cancelConnect := context.WithTimeout(ctx, peerBudget)
		peerDialer := &historyNATSDialer{ctx: ctx, connectCtx: connectCtx}
		defer peerDialer.close()
		peerOptions := append(options, nats.Timeout(peerBudget), nats.SetCustomDialer(peerDialer))
		if peerTLS != nil {
			peerOptions = append(peerOptions, nats.Secure(peerTLS))
		}
		conn, err = nats.Connect(peer, peerOptions...)
		peerDialer.endConnect()
		if conn != nil && connectCtx.Err() != nil {
			conn.Close()
			conn = nil
		}
		cancelConnect()
	}
	if conn == nil && ctx.Err() == nil {
		conn, err = nats.Connect(p.url, append(options, nats.Timeout(time.Until(deadline)), nats.SetCustomDialer(dialer))...)
	}
	if err := ctx.Err(); err != nil && conn == nil {
		return err
	}
	if err != nil {
		return errors.New("NATS history connection failed")
	}
	defer conn.Close()
	if err := ctx.Err(); err != nil {
		return err
	}
	return use(conn)
}

func sameNATSDialTarget(configured, peer string) bool {
	configured = strings.TrimSpace(configured)
	if strings.Contains(configured, ",") {
		return false
	}
	if configured == "" {
		configured = nats.DefaultURL
	}
	if !strings.Contains(configured, "://") {
		configured = "nats://" + configured
	}
	first, firstErr := url.Parse(configured)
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
	ctx         context.Context
	connectCtx  context.Context
	connectStop []func() bool
	cleanup     []func()
}

func (d *historyNATSDialer) Dial(network, address string) (net.Conn, error) {
	ctx := d.ctx
	if d.connectCtx != nil {
		ctx = d.connectCtx
	}
	dialer := net.Dialer{}
	conn, err := dialer.DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(d.ctx, func() { _ = conn.Close() })
	if d.connectCtx != nil {
		d.connectStop = append(d.connectStop, context.AfterFunc(d.connectCtx, func() { _ = conn.Close() }))
	}
	d.cleanup = append(d.cleanup, func() {
		stop()
		_ = conn.Close()
	})
	return conn, nil
}

func (d *historyNATSDialer) endConnect() {
	for _, stop := range d.connectStop {
		stop()
	}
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
