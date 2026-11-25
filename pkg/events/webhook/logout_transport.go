package webhook_producer

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/http/httptrace"
	"sync"
)

type webhookDispatchConn struct {
	net.Conn
	mu        sync.Mutex
	writeDone chan<- struct{}
}

func (c *webhookDispatchConn) Write(data []byte) (int, error) {
	n, err := c.Conn.Write(data)
	if n > 0 && err == nil {
		c.mu.Lock()
		select {
		case c.writeDone <- struct{}{}:
		default:
		}
		c.mu.Unlock()
	}
	return n, err
}

func trackWebhookWrites(conn net.Conn, done chan<- struct{}) {
	// GotConn runs after the TLS and proxy handshakes. Only a subsequent
	// write on the established connection counts for this request.
	switch conn := conn.(type) {
	case *webhookDispatchConn:
		conn.mu.Lock()
		conn.writeDone = done
		conn.mu.Unlock()
	case *tls.Conn:
		trackWebhookWrites(conn.NetConn(), done)
	}
}

func logoutHTTPTransport(base *http.Transport) *http.Transport {
	transport := base.Clone()
	dial := transport.DialContext
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &webhookDispatchConn{Conn: conn}, nil
	}
	transport.DisableKeepAlives = true
	return transport
}

type webhookFenceError struct{ cause error }

func (e *webhookFenceError) Error() string { return "webhook route was not authorized" }
func (e *webhookFenceError) Unwrap() error { return e.cause }

type fencedWebhookTransport struct {
	http.RoundTripper
	authorize func(func() error) error
}

type webhookResponse struct {
	response *http.Response
	err      error
}

// Fence each request, including same-origin redirects, through writing its
// bytes. The response may depend on the recipient updating this instance.
func (t fencedWebhookTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	written := make(chan struct{}, 1)
	wire := make(chan struct{}, 1)
	finished := make(chan webhookResponse, 1)
	trace := &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) { trackWebhookWrites(info.Conn, wire) },
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				select {
				case written <- struct{}{}:
				default:
				}
			}
		},
	}
	started := false
	var early *webhookResponse
	err := t.authorize(func() error {
		started = true
		outbound := request.Clone(httptrace.WithClientTrace(request.Context(), trace))
		// Redirects use the original request and go through this fence
		// again. The underlying transport cannot replay a sent body.
		outbound.GetBody = nil
		go func() {
			response, err := t.RoundTripper.RoundTrip(outbound)
			finished <- webhookResponse{response, err}
		}()
		writtenSignal, wireSignal := written, wire
		for writtenSignal != nil || wireSignal != nil {
			select {
			case <-writtenSignal:
				writtenSignal = nil
			case <-wireSignal:
				wireSignal = nil
			case result := <-finished:
				early = &result
				return result.err
			}
		}
		return nil
	})
	if !started {
		if request.Body != nil {
			_ = request.Body.Close()
		}
		if err == nil {
			err = errors.New("webhook authorizer did not dispatch the request")
		}
		return nil, &webhookFenceError{cause: err}
	}
	if early != nil {
		return early.response, early.err
	}
	result := <-finished
	return result.response, result.err
}
