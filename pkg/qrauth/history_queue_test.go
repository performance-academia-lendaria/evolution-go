package qrauth

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"modernc.org/sqlite"
)

type cancelAfterDeleteDriver struct {
	sqlite.Driver
	cancel context.CancelFunc
}

type cancelAfterDeleteConn struct {
	driver.Conn
	cancel context.CancelFunc
}

func (d *cancelAfterDeleteDriver) Open(dsn string) (driver.Conn, error) {
	conn, err := d.Driver.Open(dsn)
	if err != nil {
		return nil, err
	}
	return &cancelAfterDeleteConn{Conn: conn, cancel: d.cancel}, nil
}

func (c *cancelAfterDeleteConn) BeginTx(ctx context.Context, options driver.TxOptions) (driver.Tx, error) {
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, options)
}

func (c *cancelAfterDeleteConn) QueryContext(ctx context.Context, query string, values []driver.NamedValue) (driver.Rows, error) {
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, values)
}

func (c *cancelAfterDeleteConn) ExecContext(ctx context.Context, query string, values []driver.NamedValue) (driver.Result, error) {
	result, err := c.Conn.(driver.ExecerContext).ExecContext(ctx, query, values)
	if err == nil && strings.HasPrefix(query, "DELETE FROM whatsmeow_device WHERE jid") {
		c.cancel()
	}
	return result, err
}

func TestLegacyLogoutKeepsDeletionWhenWorkerStops(t *testing.T) {
	ctx := t.Context()
	operation, cancel := context.WithCancel(ctx)
	defer cancel()
	name := "qr-test-cancel-" + uuid.NewString()
	sql.Register(name, &cancelAfterDeleteDriver{cancel: cancel})
	raw, err := sql.Open(name, "file:"+filepath.Join(t.TempDir(), "legacy.db")+"?_pragma=foreign_keys(1)")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	devices, err := NewDeviceStore(ctx, raw, "sqlite", nil)
	if err != nil {
		t.Fatal(err)
	}
	device := saveTestDevice(t, devices.Container)
	if err := devices.DeleteDevice(operation, device); err != nil {
		t.Fatalf("worker shutdown rolled back a completed credential delete: %v", err)
	}
	if operation.Err() == nil {
		t.Fatal("the fixture did not cancel the operation after DELETE")
	}
	if saved, err := devices.GetDevice(ctx, device.GetJID()); err != nil || saved != nil {
		t.Fatalf("the revoked credential was retained: %v", err)
	}
}
