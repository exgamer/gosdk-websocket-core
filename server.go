package ws

import (
	"log"
	"net/http"
	"time"

	sdkctx "github.com/exgamer/gosdk-core/pkg/context"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

// Config holds WebSocket server configuration.
type Config struct {
	// AllowedOrigins — exact Origin values allowed to connect. nil or empty — only the same host (Origin host ==
	// request Host) and clients without Origin (not a browser), since v1.2.0. Any site — only explicitly
	// []string{ws.AnyOrigin} ("*"); NewServer logs a warning then.
	AllowedOrigins  []string
	ReadBufferSize  int // default 1024
	WriteBufferSize int // default 1024

	WriteWait  time.Duration // write timeout for one message or close frame; default 10s
	PongWait   time.Duration // connection is lost if nothing (pong included) is read for this long; default 60s
	PingPeriod time.Duration // ping interval; default 54s; PingPeriod >= PongWait is replaced by PongWait*9/10

	// OnDisconnect is called exactly once per client, from its ReadPump goroutine, after the
	// connection is closed and the client is removed from the hub. nil = not called.
	OnDisconnect func(c *Client, r DisconnectReason)

	// StrictOrigin — kept for compatibility, has no effect since v1.2.0: the same-host check is the default
	// for an empty AllowedOrigins (env WS_STRICT_ORIGIN is not read either).
	StrictOrigin bool
}

// Server manages the WebSocket upgrader and gin router.
// It is shared across all WS routes; each route has its own Hub.
// router accepts *gin.Engine or *gin.RouterGroup — pass a group to apply middleware.
type Server struct {
	router     gin.IRouter
	upgrader   *websocket.Upgrader
	clientOpts clientOptions
}

// NewServer creates a Server ready for route registration.
// router can be *gin.Engine or *gin.RouterGroup — use a group to attach middleware:
//
//	group := router.Group("/ws")
//	group.Use(middleware.AuthMiddleware())
//	srv := ws.NewServer(group, ws.Config{})
func NewServer(router gin.IRouter, cfg Config) *Server {
	if cfg.ReadBufferSize == 0 {
		cfg.ReadBufferSize = 1024
	}
	if cfg.WriteBufferSize == 0 {
		cfg.WriteBufferSize = 1024
	}
	if anyOrigin(cfg.AllowedOrigins) {
		log.Printf("ws: WARNING AllowedOrigins has \"*\" — WebSocket connections from any site are accepted " +
			"(cross-site WebSocket hijacking); list the allowed origins or leave AllowedOrigins empty (same host only)")
	}

	return &Server{
		router:     router,
		upgrader:   NewUpgrader(cfg),
		clientOpts: newClientOptions(cfg),
	}
}

func newClientOptions(cfg Config) clientOptions {
	opts := clientOptions{
		writeWait:    cfg.WriteWait,
		pongWait:     cfg.PongWait,
		pingPeriod:   cfg.PingPeriod,
		onDisconnect: cfg.OnDisconnect,
	}
	if opts.writeWait <= 0 {
		opts.writeWait = defaultWriteWait
	}
	if opts.pongWait <= 0 {
		opts.pongWait = defaultPongWait
	}
	if opts.pingPeriod <= 0 {
		opts.pingPeriod = defaultPingPeriod
	}
	if opts.pingPeriod >= opts.pongWait {
		opts.pingPeriod = opts.pongWait * 9 / 10
	}

	return opts
}

// Handle registers a GET route. Returns the Server for chaining.
func (s *Server) Handle(path string, handlers ...gin.HandlerFunc) *Server {
	s.router.GET(path, handlers...)
	return s
}

// Serve registers a push-only route: clients receive hub events, incoming messages are ignored.
func (s *Server) Serve(path string, hub *Hub) *Server {
	return s.Handle(path, s.ServeFunc(hub, func(_ *gin.Context, _ *Client) func([]byte) {
		return func([]byte) {}
	}))
}

// ServeFunc returns a gin.HandlerFunc that upgrades HTTP→WebSocket using hub.
// The correlation id of the connection (X-Correlation-Id → X-Request-Id → Request-Id of the upgrade request, otherwise
// a new one) is in c.Request.Context() for onConnect, in client.Context() and in the upgrade response header
// X-Correlation-Id.
// onConnect is called once per connection with the gin.Context (available middleware
// values like user_id are accessible via c.Get) and the new Client.
// It must return a function that handles each incoming message from that client.
// onConnect nil or returning nil — incoming messages are ignored, as in Serve (since v1.2.0; before — broadcast to
// all clients). A panic in onConnect is recovered: the client is closed with 1011, removed from the hub,
// OnDisconnect is called.
func (s *Server) ServeFunc(hub *Hub, onConnect func(*gin.Context, *Client) func([]byte)) gin.HandlerFunc {
	return func(c *gin.Context) {
		id := upgradeCorrelationID(c.Request)
		c.Request = c.Request.WithContext(sdkctx.WithCorrelationID(c.Request.Context(), id))

		conn, err := s.upgrader.Upgrade(c.Writer, c.Request, http.Header{CorrelationIdHeaderName: {id}})
		if err != nil {
			return
		}

		client := newClient(hub, conn, s.clientOpts)
		client.ctx = connectionContext(c.Request, id)
		if !client.Register() {
			return
		}

		onMessage := func([]byte) {}
		if onConnect != nil {
			fn, ok := callOnConnect(onConnect, c, client)
			if !ok {
				go client.WritePump()
				client.finish(serverClose(websocket.CloseInternalServerErr))

				return
			}

			if fn != nil {
				onMessage = fn
			}
		}

		go client.WritePump()
		go client.ReadPump(onMessage)
	}
}

// callOnConnect calls onConnect; ok is false when it panicked (the panic is logged, not re-raised)
func callOnConnect(onConnect func(*gin.Context, *Client) func([]byte), c *gin.Context, client *Client) (fn func([]byte), ok bool) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("ws: onConnect panicked, connection closed: %v", r)

			fn, ok = nil, false
		}
	}()

	return onConnect(c, client), true
}
