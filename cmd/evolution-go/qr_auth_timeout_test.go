package main

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

func TestQRMigrationInvalidPostgresDoesNotDiscloseCredentials(t *testing.T) {
	const password = "synthetic-check-password"
	authErr := installQRAuthSchema(t.Context(), "postgresql://fixture@localhost:bad/test?password="+password, false)
	instanceErr := installQRInstanceSchema(t.Context(), "postgresql://fixture@localhost/test?sslmode=invalid&password="+password)
	for _, err := range []error{authErr, instanceErr} {
		if err == nil || strings.Contains(err.Error(), password) {
			t.Fatal("invalid PostgreSQL configuration must be rejected without its credentials")
		}
	}
}

func TestQRAuthMigrationBoundsPostgresStartup(t *testing.T) {
	t.Run("device store", func(t *testing.T) {
		assertQRMigrationBoundsPostgresStartup(t, func(ctx context.Context, dsn string) error {
			return installQRAuthSchema(ctx, dsn, false)
		}, false)
	})
	t.Run("instance database", func(t *testing.T) { assertQRMigrationBoundsPostgresStartup(t, installQRInstanceSchema, false) })
}

func TestQRAuthMigrationBoundsBeginAndPreservesEmptyPassword(t *testing.T) {
	t.Setenv("PGPASSFILE", filepath.Join(t.TempDir(), "no-pgpass"))
	assertQRMigrationBoundsPostgresStartup(t, func(ctx context.Context, dsn string) error {
		return installQRAuthSchema(ctx, dsn, false)
	}, true)
}

func assertQRMigrationBoundsPostgresStartup(t *testing.T, migrate func(context.Context, string) error, finishStartup bool) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if errors.Is(err, os.ErrPermission) {
		t.Skip("test requires permission to listen on loopback")
	}
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	reached := make(chan error, 1)
	peerCtx, stopPeer := context.WithCancel(t.Context())
	defer stopPeer()
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		if finishStartup {
			err = advanceToPostgresBegin(conn)
		}
		reached <- err
		<-peerCtx.Done()
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		dsn := "postgres://qr_test@" + listener.Addr().String() + "/evolution_qr_test?sslmode=disable"
		if finishStartup {
			dsn = "sslmode=disable host=127.0.0.1 port=" + strconv.Itoa(listener.Addr().(*net.TCPAddr).Port) + " user=qr_test dbname=evolution_qr_test password="
		}
		finished <- migrate(ctx, dsn)
	}()
	select {
	case err := <-reached:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("migration did not reach the synthetic PostgreSQL peer")
	}
	select {
	case err := <-finished:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected a connection deadline, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("migration exceeded its deadline while the PostgreSQL peer was silent")
	}
}

func advanceToPostgresBegin(conn net.Conn) error {
	backend := pgproto3.NewBackend(conn, conn)
	if _, err := backend.ReceiveStartupMessage(); err != nil {
		return err
	}
	backend.Send(&pgproto3.AuthenticationCleartextPassword{})
	if err := backend.Flush(); err != nil {
		return err
	}
	if err := backend.SetAuthType(pgproto3.AuthTypeCleartextPassword); err != nil {
		return err
	}
	message, err := backend.Receive()
	if err != nil {
		return err
	}
	password, ok := message.(*pgproto3.PasswordMessage)
	if !ok || password.Password != "" {
		return errors.New("migration changed the configured empty password")
	}
	backend.Send(&pgproto3.AuthenticationOk{})
	backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
	if err := backend.Flush(); err != nil {
		return err
	}
	message, err = backend.Receive()
	if err != nil {
		return err
	}
	query, ok := message.(*pgproto3.Query)
	if !ok || !strings.HasPrefix(query.String, "BEGIN") {
		return errors.New("migration did not reach the PostgreSQL BEGIN request")
	}
	return nil
}
