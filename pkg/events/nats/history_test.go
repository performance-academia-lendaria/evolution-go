package nats_producer

import (
	"context"
	"net"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
)

func TestHistoryConnectionCancellationInterruptsHandshake(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	peer := make(chan net.Conn, 1)
	go func() {
		connection, _ := listener.Accept()
		peer <- connection
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	publisher := natsProducer{url: "nats://" + listener.Addr().String()}
	done := make(chan error, 1)
	go func() { done <- publisher.PublishHistory(ctx, "historysync", []byte("fixture"), "message") }()
	select {
	case connection := <-peer:
		if connection == nil {
			t.Fatal("the fixture never accepted the TCP connection")
		}
		defer connection.Close()
	case <-time.After(time.Second):
		t.Fatal("history publisher never started a handshake")
	}
	// The peer intentionally sends no INFO frame.
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a cancelled handshake confirmed history publication")
		}
	case <-time.After(time.Second):
		t.Fatal("a cancelled NATS handshake still held the worker")
	}
}

func TestHistoryUsesDedicatedConnection(t *testing.T) {
	target := os.Getenv("EVOLUTION_QR_TEST_NATS_URL")
	if target == "" {
		t.Skip("set the disposable NATS URL on loopback")
	}
	parsed, err := url.Parse(target)
	if err != nil || parsed.Hostname() != "127.0.0.1" || parsed.Port() == "" {
		t.Fatal("NATS fixture requires a disposable loopback listener")
	}
	legacy, err := nats.Connect(target)
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Close()
	js, err := legacy.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	stream := "dedicated-" + uuid.NewString()
	subject := stream + ".historysync"
	if _, err := js.AddStream(&nats.StreamConfig{Name: stream, Subjects: []string{subject}}); err != nil {
		t.Fatal(err)
	}
	// The legacy connection is live, but the separate connection for this
	// attempt cannot open. History must never fall back to that legacy socket.
	publisher := natsProducer{url: "nats://127.0.0.1:0", conn: legacy}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := publisher.PublishHistory(ctx, subject, []byte("fixture"), "fixture"); err == nil {
		t.Fatal("history escaped through the shared reconnecting connection")
	}
	info, err := js.StreamInfo(stream, nats.Context(ctx))
	if err != nil || info.State.Msgs != 0 {
		t.Fatalf("shared connection published retained history: %v", err)
	}
}
