package websocket_producer

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/evolution-foundation/evolution-go/pkg/config"
	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/gorilla/websocket"
)

func connectHistoryWebSocket(t *testing.T) (*websocket.Conn, *websocket.Conn) {
	t.Helper()
	serverConn := make(chan *websocket.Conn, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Error(err)
		}
		serverConn <- conn
	}))
	t.Cleanup(server.Close)
	client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	peer := <-serverConn
	if peer == nil {
		t.Fatal("no server WebSocket")
	}
	t.Cleanup(func() { _ = peer.Close() })
	return peer, client
}

func TestHistoryWebSocketAcceptsOneSuccessfulReceiver(t *testing.T) {
	out, receiver := connectHistoryWebSocket(t)
	broken, _ := connectHistoryWebSocket(t)
	_ = broken.Close()
	p := NewWebsocketProducer(logger_wrapper.NewLoggerManager(&config.Config{LogDirectory: t.TempDir()}))
	p.AddClient("instance", out)
	p.AddBroadcastClient(broken)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := p.PublishHistory(ctx, "instance", []byte("retained"), "message"); err != nil {
		t.Fatalf("failed broadcast invalidated a successful live delivery: %v", err)
	}
	if err := receiver.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var got map[string]string
	if err := receiver.ReadJSON(&got); err != nil || got["payload"] != "retained" || got["queue"] != "instance.historysync" {
		t.Fatalf("instance receiver did not get history: %v", err)
	}
}

func TestLogoutWebSocketAcknowledgesOnlyAnEmptyServingRoute(t *testing.T) {
	p := NewWebsocketProducer(logger_wrapper.NewLoggerManager(&config.Config{LogDirectory: t.TempDir()}))
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	payload := []byte("logout")
	publish := func(instanceID string) error {
		return p.PublishFencedLogout(ctx, instanceID, payload, false, func(_ bool, dispatch func() error) error { return dispatch() })
	}
	if err := publish("instance"); err == nil {
		t.Error("unavailable endpoint acknowledged logout")
	}
	p.MarkServing()
	if err := publish("instance"); err != nil {
		t.Errorf("empty live route kept logout pending: %v", err)
	}
	if err := p.PublishHistory(ctx, "instance", payload, "test"); err == nil {
		t.Error("empty live route acknowledged history")
	}

	finish := p.beginUpgrade("instance")
	if err := publish("instance"); err == nil {
		t.Error("logout skipped an instance whose WebSocket upgrade is in progress")
	}
	if err := publish("other"); err != nil {
		t.Errorf("unrelated instance upgrade kept logout pending: %v", err)
	}
	finish()
	finishBroadcast := p.beginUpgrade("")
	if err := publish("instance"); err == nil {
		t.Error("logout skipped a broadcast recipient whose upgrade is in progress")
	}
	finishBroadcast()
	peer, receiver := connectHistoryWebSocket(t)
	p.AddClient("instance", peer)
	if err := publish("instance"); err != nil {
		t.Fatalf("registered recipient did not receive logout: %v", err)
	}
	if err := receiver.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var got map[string]string
	if err := receiver.ReadJSON(&got); err != nil || got["queue"] != "instance.loggedout" {
		t.Fatalf("registered recipient did not read the logout frame: %v", err)
	}
	_ = peer.Close()
	if err := publish("instance"); err == nil {
		t.Error("failed WebSocket write acknowledged logout")
	}
}

func TestLogoutWebSocketRefreshesRecipientAfterFence(t *testing.T) {
	previous, _ := connectHistoryWebSocket(t)
	next, receiver := connectHistoryWebSocket(t)
	p := NewWebsocketProducer(logger_wrapper.NewLoggerManager(&config.Config{LogDirectory: t.TempDir()}))
	p.AddClient("instance", previous)
	ctx, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	if err := p.PublishFencedLogout(ctx, "instance", []byte("logout"), false, func(writes bool, dispatch func() error) error {
		if !writes {
			t.Fatal("the original socket did not require a checkpoint")
		}
		p.AddClient("instance", next)
		return dispatch()
	}); err != nil {
		t.Fatal(err)
	}
	if err := receiver.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var message map[string]string
	if err := receiver.ReadJSON(&message); err != nil || message["queue"] != "instance.loggedout" {
		t.Fatalf("the replacement WebSocket did not receive the logout: %v", err)
	}
}

func TestOrdinaryWebSocketDeliveryContinuesAfterInstanceFailure(t *testing.T) {
	broken, _ := connectHistoryWebSocket(t)
	out, receiver := connectHistoryWebSocket(t)
	_ = broken.Close()
	p := NewWebsocketProducer(logger_wrapper.NewLoggerManager(&config.Config{LogDirectory: t.TempDir()}))
	p.AddClient("instance", broken)
	p.AddBroadcastClient(out)
	if err := p.Produce("instance.event", []byte("payload"), "instance", "enabled"); err != nil {
		t.Fatalf("an instance receiver stopped ordinary delivery: %v", err)
	}
	if err := receiver.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var got map[string]string
	if err := receiver.ReadJSON(&got); err != nil || got["payload"] != "payload" {
		t.Fatalf("the healthy broadcast did not get the event: %v", err)
	}
}

func TestHistoryWebSocketSlowReceiverDoesNotBlockOtherReceivers(t *testing.T) {
	slow, _ := connectHistoryWebSocket(t)
	out, receiver := connectHistoryWebSocket(t)
	p := NewWebsocketProducer(logger_wrapper.NewLoggerManager(&config.Config{LogDirectory: t.TempDir()}))
	p.AddClient("instance", slow)
	p.AddBroadcastClient(out)
	// Hold the writer as if it were already blocked sending an ordinary event.
	p.clients["instance"].writing <- struct{}{}
	defer func() { <-p.clients["instance"].writing }()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- p.PublishHistory(ctx, "instance", []byte("retained"), "message") }()
	if err := receiver.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var got map[string]string
	if err := receiver.ReadJSON(&got); err != nil || got["payload"] != "retained" {
		t.Fatalf("a healthy broadcast missed history behind a blocked receiver: %v", err)
	}
	cancel()
	if err := <-result; err != nil {
		t.Fatalf("healthy delivery should confirm the route: %v", err)
	}
}
