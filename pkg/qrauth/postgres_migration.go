package qrauth

import (
	"context"
	"database/sql"
	"errors"
	"net"
	"time"

	"github.com/lib/pq"
)

// OpenPostgresMigration uses the same configuration parser as the credential store.
// Closing the socket on cancellation also interrupts lib/pq during startup and BEGIN.
func OpenPostgresMigration(ctx context.Context, dsn string) (*sql.DB, error) {
	if normalized, inline := postgresInlineTLSDSN(dsn); inline {
		dsn = normalized
	}
	connector, err := pq.NewConnector(dsn)
	if err != nil {
		return nil, errors.New("invalid PostgreSQL device store configuration")
	}
	connector.Dialer(migrationDialer{ctx: ctx})
	return sql.OpenDB(connector), nil
}

type migrationDialer struct {
	ctx context.Context
}

func (d migrationDialer) Dial(network, address string) (net.Conn, error) {
	return d.DialContext(d.ctx, network, address)
}

func (d migrationDialer) DialTimeout(network, address string, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(d.ctx, timeout)
	defer cancel()
	return d.DialContext(ctx, network, address)
}

func (d migrationDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	if err := d.ctx.Err(); err != nil {
		return nil, err
	}
	deadline, _ := d.ctx.Deadline()
	dialer := net.Dialer{Deadline: deadline}
	conn, err := dialer.DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	stop := context.AfterFunc(d.ctx, func() { _ = conn.Close() })
	return &migrationConn{Conn: conn, stop: stop}, nil
}

type migrationConn struct {
	net.Conn
	stop func() bool
}

func (c *migrationConn) Close() error {
	c.stop()
	return c.Conn.Close()
}
