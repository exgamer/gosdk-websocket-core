package ws

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/gorilla/websocket"
)

const (
	defaultWriteWait = 10 * time.Second
	defaultPongWait  = 60 * time.Second
	// defaultPingPeriod is 54s, as in v1.0.4
	defaultPingPeriod = defaultPongWait * 9 / 10
	maxMessageSize    = 4096
	sendBufferSize    = 256

	// maxCloseTextSize is the control frame payload limit (125) minus the 2-byte close code.
	maxCloseTextSize = 123
)

// clientOptions are per-connection settings derived from Config.
type clientOptions struct {
	writeWait    time.Duration
	pongWait     time.Duration
	pingPeriod   time.Duration
	onDisconnect func(*Client, DisconnectReason)
}

// closeRequest is the first close cause recorded for a client.
type closeRequest struct {
	reason DisconnectReason
	// writeFrame: WritePump flushes the send buffer and writes a close frame before closing the connection.
	writeFrame bool
}

// Client is a single WebSocket connection managed by a Hub.
type Client struct {
	hub  *Hub
	conn *websocket.Conn
	send chan []byte
	opts clientOptions

	// sendMu orders enqueueing against closing done: a message accepted by TrySend
	// is in the buffer before done is closed, so WritePump flushes it.
	sendMu    sync.RWMutex
	done      chan struct{}
	closeOnce sync.Once
	closing   closeRequest
	writeDone chan struct{}

	valuesMu sync.RWMutex
	values   map[string]any

	// ctx — set by Server.ServeFunc before the client is registered; read-only afterwards.
	ctx context.Context
}

// NewClient creates a client with default timeouts (write 10s, pong 60s, ping 54s) and no OnDisconnect.
// Server.ServeFunc creates clients with the server's Config instead.
func NewClient(hub *Hub, conn *websocket.Conn) *Client {
	return newClient(hub, conn, newClientOptions(Config{}))
}

func newClient(hub *Hub, conn *websocket.Conn, opts clientOptions) *Client {
	return &Client{
		hub:       hub,
		conn:      conn,
		send:      make(chan []byte, sendBufferSize),
		opts:      opts,
		done:      make(chan struct{}),
		writeDone: make(chan struct{}),
	}
}

// Context returns the connection context: values of the upgrade request and the end-to-end correlation id
// (sdkctx.CorrelationID(client.Context()) from gosdk-core) — X-Correlation-Id, X-Request-Id or Request-Id of the upgrade
// request, otherwise a new id. It is not cancelled when the connection closes. A client made by NewClient —
// context.Background().
func (c *Client) Context() context.Context {
	if c.ctx == nil {
		return context.Background()
	}

	return c.ctx
}

// Hub returns the Hub this client belongs to.
// Use in onMessage callbacks to broadcast or inspect state.
func (c *Client) Hub() *Hub {
	return c.hub
}

// Send delivers a raw message to this specific client only.
// If the client's send buffer is full, the client is closed or the hub has exited, the message is dropped.
// Use TrySend to learn whether the message was accepted.
func (c *Client) Send(message []byte) {
	// dropping is the contract of Send; TrySend reports the reason
	_ = c.TrySend(message)
}

// TrySend puts a raw message into this client's send buffer without blocking.
// Returns nil when the message is accepted (it is written before any close frame),
// ErrClosed when the client is closed or the hub has exited, ErrBufferFull when the buffer is full.
// Safe to call concurrently with Close and after it.
func (c *Client) TrySend(message []byte) error {
	c.sendMu.RLock()
	defer c.sendMu.RUnlock()

	select {
	case <-c.done:
		return ErrClosed
	case <-c.hub.done:
		return ErrClosed
	default:
	}

	select {
	case c.send <- message:
		return nil
	default:
		return ErrBufferFull
	}
}

// Publish marshals a typed event envelope and sends it to this client only.
// Returns an error if marshaling fails.
func (c *Client) Publish(eventType string, data any) error {
	payload, err := json.Marshal(map[string]any{
		"type": eventType,
		"data": data,
	})
	if err != nil {
		return err
	}
	c.Send(payload)
	return nil
}

// Close closes this client with the close code and reason text (text is cut to 123 bytes).
// Messages already accepted into the send buffer are written first (within WriteWait),
// then the close frame, then the connection is closed. Returns immediately; WritePump does the writing.
// Idempotent: repeated calls and calls after the connection is lost have no effect.
func (c *Client) Close(code int, text string) {
	c.stop(closeRequest{
		reason:     DisconnectReason{Code: code, Text: truncateCloseText(text), ByServer: true},
		writeFrame: true,
	})
}

// Set stores a value on the client, e.g. an identifier to read in OnDisconnect.
func (c *Client) Set(key string, value any) {
	c.valuesMu.Lock()
	defer c.valuesMu.Unlock()

	if c.values == nil {
		c.values = make(map[string]any)
	}
	c.values[key] = value
}

// Get returns a value stored with Set.
func (c *Client) Get(key string) (any, bool) {
	c.valuesMu.RLock()
	defer c.valuesMu.RUnlock()

	value, ok := c.values[key]

	return value, ok
}

// Register sends the client to the hub's register channel.
// Returns false if the hub has already exited; the connection is closed in that case.
func (c *Client) Register() bool {
	select {
	case c.hub.register <- c:
		return true
	case <-c.hub.done:
		c.conn.Close()
		return false
	}
}

// ReadPump reads messages from the WebSocket connection and calls onMessage for each.
// onMessage is bound to this client at connection time via Server.ServeFunc.
// Must be called in a separate goroutine. On exit it closes the connection, removes the client
// from the hub and calls OnDisconnect (if set) exactly once.
func (c *Client) ReadPump(onMessage func([]byte)) {
	request := closeRequest{reason: DisconnectReason{Code: websocket.CloseGoingAway, ByServer: true}}
	defer func() {
		c.finish(request)
	}()

	c.conn.SetReadLimit(maxMessageSize)
	c.conn.SetReadDeadline(time.Now().Add(c.opts.pongWait))
	c.conn.SetPongHandler(func(string) error {
		c.conn.SetReadDeadline(time.Now().Add(c.opts.pongWait))
		return nil
	})

	for {
		_, message, err := c.conn.ReadMessage()
		if err != nil {
			request = closeRequest{reason: readErrorReason(err)}
			return
		}
		select {
		case <-c.hub.done:
			return
		default:
			onMessage(message)
		}
	}
}

// WritePump writes messages from the send channel to the WebSocket connection.
// Must be called in a separate goroutine. Sends periodic pings to keep the connection alive.
func (c *Client) WritePump() {
	ticker := time.NewTicker(c.opts.pingPeriod)
	defer func() {
		ticker.Stop()
		c.conn.Close()
		close(c.writeDone)
	}()

	for {
		select {
		case <-c.done:
			c.writeClose()
			return

		case message := <-c.send:
			c.conn.SetWriteDeadline(time.Now().Add(c.opts.writeWait))
			if err := c.writeBatch(message); err != nil {
				return
			}

		case <-ticker.C:
			c.conn.SetWriteDeadline(time.Now().Add(c.opts.writeWait))
			if err := c.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

// writeBatch writes message and everything pending in the send buffer into one text frame, separated by '\n'.
func (c *Client) writeBatch(message []byte) error {
	w, err := c.conn.NextWriter(websocket.TextMessage)
	if err != nil {
		return err
	}
	w.Write(message)

	n := len(c.send)
	for range n {
		w.Write([]byte{'\n'})
		w.Write(<-c.send)
	}

	return w.Close()
}

// writeClose flushes the send buffer and writes the close frame for a server-initiated close,
// both within one WriteWait.
func (c *Client) writeClose() {
	if !c.closing.writeFrame {
		return
	}

	deadline := time.Now().Add(c.opts.writeWait)
	c.conn.SetWriteDeadline(deadline)
	if len(c.send) > 0 {
		if err := c.writeBatch(<-c.send); err != nil {
			return
		}
	}

	payload := websocket.FormatCloseMessage(c.closing.reason.Code, c.closing.reason.Text)
	c.conn.WriteControl(websocket.CloseMessage, payload, deadline)
}

// stop records the first close cause and signals WritePump. Later calls have no effect.
func (c *Client) stop(request closeRequest) {
	c.closeOnce.Do(func() {
		c.sendMu.Lock()
		defer c.sendMu.Unlock()

		c.closing = request
		close(c.done)
	})
}

// finish runs when ReadPump exits: waits for the close frame, closes the connection,
// removes the client from the hub and reports the disconnect.
func (c *Client) finish(request closeRequest) {
	c.stop(request)

	if c.closing.writeFrame {
		c.waitWritePump()
	}
	c.conn.Close()

	select {
	case c.hub.unregister <- c:
	case <-c.hub.done:
	}

	if c.opts.onDisconnect != nil {
		c.opts.onDisconnect(c, c.closing.reason)
	}
}

// waitWritePump waits for WritePump to write the close frame, at most WriteWait
// (WritePump may not run when the client is driven manually).
func (c *Client) waitWritePump() {
	timer := time.NewTimer(c.opts.writeWait)
	defer timer.Stop()

	select {
	case <-c.writeDone:
	case <-timer.C:
	}
}

func readErrorReason(err error) DisconnectReason {
	var closeErr *websocket.CloseError
	// gorilla reports a dropped TCP connection as CloseError 1006 "unexpected EOF"
	if errors.As(err, &closeErr) && closeErr.Code != websocket.CloseAbnormalClosure {
		return DisconnectReason{Code: closeErr.Code, Text: closeErr.Text}
	}

	if errors.Is(err, websocket.ErrReadLimit) {
		return DisconnectReason{Code: websocket.CloseMessageTooBig, ByServer: true, Err: err}
	}

	return DisconnectReason{Code: websocket.CloseAbnormalClosure, Err: err}
}

func truncateCloseText(text string) string {
	if len(text) <= maxCloseTextSize {
		return text
	}

	cut := maxCloseTextSize
	for cut > 0 && !utf8.RuneStart(text[cut]) {
		cut--
	}

	return text[:cut]
}
