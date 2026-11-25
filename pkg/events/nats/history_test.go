package nats_producer

import (
	"context"
	"net"
	"testing"
	"time"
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
