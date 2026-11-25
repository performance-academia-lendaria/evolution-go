package webhook_producer

import (
	"context"
	"errors"
	"net"
	"net/http"
	"time"
)

type webhookFenceError struct{ cause error }

func (e *webhookFenceError) Error() string { return "webhook route was not authorized" }
func (e *webhookFenceError) Unwrap() error { return e.cause }

type webhookDispatchConn struct {
	net.Conn
	deadline  time.Time
	authorize func(func() error) error
}

// Fence each actual socket write. net/http can flush the headers and body
// separately, but waiting for the response must never hold the database lock.
func (c *webhookDispatchConn) Write(data []byte) (int, error) {
	if !c.deadline.IsZero() {
		if err := c.Conn.SetWriteDeadline(c.deadline); err != nil {
			return 0, err
		}
	}
	var written int
	var writeErr error
	attempted := false
	err := c.authorize(func() error {
		attempted = true
		written, writeErr = c.Conn.Write(data)
		return writeErr
	})
	if attempted {
		// An error closing the database transaction does not undo bytes
		// already written to the socket. The next write rechecks the route.
		return written, writeErr
	}
	if err == nil {
		err = errors.New("webhook authorizer did not dispatch the request")
	}
	return 0, &webhookFenceError{cause: err}
}

func logoutHTTPTransport(ctx context.Context, base *http.Transport, authorize func(func() error) error) *http.Transport {
	transport := base.Clone()
	dial := transport.DialContext
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	deadline, _ := ctx.Deadline()
	transport.DialContext = func(_ context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &webhookDispatchConn{Conn: conn, deadline: deadline, authorize: authorize}, nil
	}
	// The same guarded connection is used under TLS and a proxy. No
	// dedicated TLS dialer can bypass the guard on the underlying socket.
	transport.DialTLS = nil
	transport.DialTLSContext = nil
	transport.DisableKeepAlives = true
	return transport
}
