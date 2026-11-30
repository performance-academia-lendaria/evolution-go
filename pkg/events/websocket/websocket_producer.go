package websocket_producer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"

	logger_wrapper "github.com/evolution-foundation/evolution-go/pkg/logger"
	"github.com/gomessguii/logger"
	"github.com/gorilla/websocket"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
	CheckOrigin: func(r *http.Request) bool {
		logger.LogInfo("Verificando origem da conexão WebSocket")
		return true
	},
}

type websocketProducer struct {
	clients       map[string]*websocketWriter
	broadcast     []*websocketWriter
	clientsMux    sync.RWMutex
	loggerWrapper *logger_wrapper.LoggerManager
}

type websocketWriter struct {
	conn    *websocket.Conn
	writing chan struct{}
}

func (w *websocketWriter) write(ctx context.Context, message []byte) error {
	select {
	case w.writing <- struct{}{}:
		defer func() { <-w.writing }()
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	deadline, _ := ctx.Deadline()
	if err := w.conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { _ = w.conn.Close() })
	defer stop()
	err := w.conn.WriteMessage(websocket.TextMessage, message)
	if err != nil {
		_ = w.conn.Close()
	}
	return err
}

func NewWebsocketProducer(loggerWrapper *logger_wrapper.LoggerManager) *websocketProducer {
	return &websocketProducer{
		clients:       make(map[string]*websocketWriter),
		clientsMux:    sync.RWMutex{},
		loggerWrapper: loggerWrapper,
	}
}

// ServeWs lida com as requisições de upgrade para websocket
func ServeWs(w http.ResponseWriter, r *http.Request, instanceId string, producer *websocketProducer) {
	logger.LogInfo("Iniciando upgrade da conexão WebSocket")
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		logger.LogError("Erro ao fazer upgrade da conexão websocket: %v", err)
		return
	}

	logger.LogInfo("Conexão WebSocket estabelecida com sucesso")

	if instanceId == "" {
		producer.AddBroadcastClient(conn)
	} else {
		producer.AddClient(instanceId, conn)
	}

	// Goroutine para limpar conexão quando fechada
	go func() {
		for {
			_, _, err := conn.ReadMessage()
			if err != nil {
				if instanceId == "" {
					producer.RemoveBroadcastClient(conn)
				} else {
					producer.removeClient(instanceId, conn)
				}
				conn.Close()
				break
			}
		}
	}()
}

func (p *websocketProducer) AddBroadcastClient(conn *websocket.Conn) {
	p.clientsMux.Lock()
	defer p.clientsMux.Unlock()
	p.broadcast = append(p.broadcast, &websocketWriter{conn: conn, writing: make(chan struct{}, 1)})
	logger.LogInfo("Cliente broadcast websocket adicionado")
}

func (p *websocketProducer) RemoveBroadcastClient(conn *websocket.Conn) {
	p.clientsMux.Lock()
	defer p.clientsMux.Unlock()
	for i, c := range p.broadcast {
		if c.conn == conn {
			p.broadcast = append(p.broadcast[:i], p.broadcast[i+1:]...)
			break
		}
	}
	logger.LogInfo("Cliente broadcast websocket removido")
}

func (p *websocketProducer) AddClient(instanceID string, conn *websocket.Conn) {
	p.clientsMux.Lock()
	defer p.clientsMux.Unlock()
	p.clients[instanceID] = &websocketWriter{conn: conn, writing: make(chan struct{}, 1)}
	p.loggerWrapper.GetLogger(instanceID).LogInfo("Cliente websocket adicionado para instância: %s", instanceID)
}

func (p *websocketProducer) removeClient(instanceID string, conn *websocket.Conn) {
	p.clientsMux.Lock()
	defer p.clientsMux.Unlock()
	if current := p.clients[instanceID]; current != nil && current.conn == conn {
		delete(p.clients, instanceID)
	}
	p.loggerWrapper.GetLogger(instanceID).LogInfo("Cliente websocket removido para instância: %s", instanceID)
}

func (p *websocketProducer) Produce(queueName string, payload []byte, instanceID string, _ string) error {
	return p.send(context.Background(), queueName, payload, instanceID, false)
}

func (p *websocketProducer) PublishHistory(ctx context.Context, instanceID string, payload []byte, _ string) error {
	return p.send(ctx, instanceID+".historysync", payload, instanceID, true)
}

func (p *websocketProducer) PublishLogout(ctx context.Context, instanceID string, payload []byte, _ string) error {
	return p.send(ctx, instanceID+".loggedout", payload, instanceID, true)
}

func (p *websocketProducer) LogoutWebSocketReceivers() ([]string, bool) {
	p.clientsMux.RLock()
	defer p.clientsMux.RUnlock()
	if len(p.broadcast) != 0 {
		return nil, true
	}
	ids := make([]string, 0, len(p.clients))
	for id := range p.clients {
		ids = append(ids, id)
	}
	return ids, false
}

func (p *websocketProducer) send(ctx context.Context, queueName string, payload []byte, instanceID string, history bool) error {
	message := map[string]string{
		"queue":   strings.ToLower(queueName),
		"payload": string(payload),
	}

	var encoded bytes.Buffer
	if err := json.NewEncoder(&encoded).Encode(message); err != nil {
		return err
	}

	p.clientsMux.RLock()
	client := p.clients[instanceID]
	broadcast := append([]*websocketWriter(nil), p.broadcast...)
	p.clientsMux.RUnlock()
	write := func(writer *websocketWriter) error {
		attempt, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return writer.write(attempt, encoded.Bytes())
	}
	if history {
		if client != nil {
			broadcast = append(broadcast, client)
		}
		if len(broadcast) == 0 {
			return errors.New("history has no connected WebSocket recipients")
		}
		results := make(chan error, len(broadcast))
		for _, receiver := range broadcast {
			go func() { results <- write(receiver) }()
		}
		var sendErr error
		accepted := false
		for range broadcast {
			err := <-results
			if err != nil {
				p.loggerWrapper.GetLogger(instanceID).LogError("Erro ao enviar histórico websocket: %v", err)
			}
			accepted = accepted || err == nil
			sendErr = errors.Join(sendErr, err)
		}
		// Live history is accepted once a frame was written to a receiver.
		if accepted {
			return nil
		}
		return sendErr
	}
	if client != nil {
		if err := write(client); err != nil {
			p.loggerWrapper.GetLogger(instanceID).LogError("Erro ao enviar mensagem websocket: %v", err)
		}
	}
	for _, conn := range broadcast {
		if err := write(conn); err != nil {
			p.loggerWrapper.GetLogger(instanceID).LogError("Erro ao enviar mensagem broadcast websocket: %v", err)
		}
	}
	return nil
}

// CreateGlobalQueues não faz nada para websocket producer
func (p *websocketProducer) CreateGlobalQueues() error {
	return nil
}
