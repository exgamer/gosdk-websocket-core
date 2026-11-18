package ws

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/gorilla/websocket"
)

// Hub manages active WebSocket clients and broadcasts messages.
// All mutations happen in a single goroutine (run), so no mutex is needed.
type Hub struct {
	clients    map[*Client]bool
	broadcast  chan []byte
	register   chan *Client
	unregister chan *Client
	done       chan struct{}
}

// NewHub creates a Hub and starts its run goroutine tied to ctx.
func NewHub(ctx context.Context) *Hub {
	h := &Hub{
		clients:    make(map[*Client]bool),
		broadcast:  make(chan []byte, 256),
		register:   make(chan *Client),
		unregister: make(chan *Client),
		done:       make(chan struct{}),
	}
	go h.run(ctx)
	return h
}

func (h *Hub) run(ctx context.Context) {
	defer close(h.done)

	for {
		select {
		case <-ctx.Done():
			for client := range h.clients {
				client.stop(serverClose(websocket.CloseGoingAway))
			}
			return

		case client := <-h.register:
			h.clients[client] = true

		case client := <-h.unregister:
			delete(h.clients, client)

		case message := <-h.broadcast:
			h.deliver(message)
		}
	}
}

// deliver puts message into every client's buffer; a client with a full buffer is removed and closed with 1013.
func (h *Hub) deliver(message []byte) {
	for client := range h.clients {
		err := client.TrySend(message)
		if err == nil {
			continue
		}

		delete(h.clients, client)
		if errors.Is(err, ErrBufferFull) {
			client.stop(serverClose(websocket.CloseTryAgainLater))
		}
	}
}

// serverClose is a server-initiated close with a close frame and no reason text.
func serverClose(code int) closeRequest {
	return closeRequest{
		reason:     DisconnectReason{Code: code, ByServer: true},
		writeFrame: true,
	}
}

// Broadcast sends a raw message to all connected clients.
// Safe to call on a nil *Hub (no-op).
func (h *Hub) Broadcast(message []byte) {
	if h == nil {
		return
	}
	select {
	case h.broadcast <- message:
	case <-h.done:
	}
}

// Publish marshals a typed event envelope and sends it to all connected clients.
// Returns an error if marshaling fails. Safe to call on a nil *Hub (no-op).
func (h *Hub) Publish(eventType string, data any) error {
	if h == nil {
		return nil
	}
	payload, err := json.Marshal(map[string]any{
		"type": eventType,
		"data": data,
	})
	if err != nil {
		return err
	}
	h.Broadcast(payload)
	return nil
}
