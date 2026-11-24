package main

import (
	"context"
	"errors"
	"net"
	"os"
	"strings"
	"testing"
	"time"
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
		})
	})
	t.Run("instance database", func(t *testing.T) { assertQRMigrationBoundsPostgresStartup(t, installQRInstanceSchema) })
}

func assertQRMigrationBoundsPostgresStartup(t *testing.T, migrate func(context.Context, string) error) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if errors.Is(err, os.ErrPermission) {
		t.Skip("test requires permission to listen on loopback")
	}
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	accepted := make(chan struct{})
	peerCtx, stopPeer := context.WithCancel(t.Context())
	defer stopPeer()
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		close(accepted)
		<-peerCtx.Done()
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		finished <- migrate(ctx, "postgres://qr_test@"+listener.Addr().String()+"/evolution_qr_test?sslmode=disable")
	}()
	select {
	case <-accepted:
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
