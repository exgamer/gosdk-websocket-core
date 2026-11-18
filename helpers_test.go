package ws

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

const waitTimeout = 3 * time.Second

func TestMain(m *testing.M) {
	gin.SetMode(gin.TestMode)
	os.Exit(m.Run())
}

// disconnects records OnDisconnect calls.
type disconnects struct {
	count   atomic.Int32
	reasons chan DisconnectReason
	mu      sync.Mutex
	values  map[string]any
}

func newDisconnects() *disconnects {
	return &disconnects{reasons: make(chan DisconnectReason, 16), values: make(map[string]any)}
}

func (d *disconnects) handle(c *Client, r DisconnectReason) {
	d.count.Add(1)
	if v, ok := c.Get("id"); ok {
		d.mu.Lock()
		d.values["id"] = v
		d.mu.Unlock()
	}
	d.reasons <- r
}

func (d *disconnects) wait(t *testing.T) DisconnectReason {
	t.Helper()

	select {
	case r := <-d.reasons:
		return r
	case <-time.After(waitTimeout):
		t.Fatal("OnDisconnect was not called")
		return DisconnectReason{}
	}
}

// assertOnce checks that OnDisconnect was not called again after the first call.
func (d *disconnects) assertOnce(t *testing.T) {
	t.Helper()

	time.Sleep(100 * time.Millisecond)
	if n := d.count.Load(); n != 1 {
		t.Fatalf("OnDisconnect calls = %d, want 1", n)
	}
}

type testServer struct {
	url     string
	hub     *Hub
	stop    context.CancelFunc
	clients chan *Client
}

// startServer serves hub through Server.ServeFunc with cfg; each new Client is sent to clients.
func startServer(t *testing.T, cfg Config) *testServer {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	ts := &testServer{hub: NewHub(ctx), stop: cancel, clients: make(chan *Client, 16)}

	router := gin.New()
	srv := NewServer(router, cfg)
	srv.Handle("/ws", srv.ServeFunc(ts.hub, func(_ *gin.Context, c *Client) func([]byte) {
		c.Set("id", 7)
		ts.clients <- c
		return func([]byte) {}
	}))

	httpSrv := httptest.NewServer(router)
	t.Cleanup(func() {
		cancel()
		httpSrv.Close()
	})
	ts.url = wsURL(httpSrv.URL) + "/ws"

	return ts
}

// startManualServer registers clients on the hub without starting their pumps.
func startManualServer(t *testing.T, opts clientOptions) *testServer {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	ts := &testServer{hub: NewHub(ctx), stop: cancel, clients: make(chan *Client, 16)}

	upgrader := NewUpgrader(Config{})
	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		c := newClient(ts.hub, conn, opts)
		if c.Register() {
			ts.clients <- c
		}
	}))
	t.Cleanup(func() {
		cancel()
		httpSrv.Close()
	})
	ts.url = wsURL(httpSrv.URL)

	return ts
}

func (ts *testServer) nextClient(t *testing.T) *Client {
	t.Helper()

	select {
	case c := <-ts.clients:
		return c
	case <-time.After(waitTimeout):
		t.Fatal("client was not connected")
		return nil
	}
}

func wsURL(httpURL string) string {
	return "ws" + strings.TrimPrefix(httpURL, "http")
}

func dial(t *testing.T, url string) *websocket.Conn {
	t.Helper()

	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })

	return conn
}

// readUntilClose reads text frames (split by '\n') until the close frame and returns them with the close error.
func readUntilClose(t *testing.T, conn *websocket.Conn) ([]string, *websocket.CloseError) {
	t.Helper()

	conn.SetReadDeadline(time.Now().Add(waitTimeout))
	var messages []string
	for {
		_, data, err := conn.ReadMessage()
		if err != nil {
			var closeErr *websocket.CloseError
			if !errors.As(err, &closeErr) {
				t.Fatalf("read: %v, want close frame", err)
			}
			return messages, closeErr
		}
		messages = append(messages, strings.Split(string(data), "\n")...)
	}
}

func waitClosed(t *testing.T, c *Client) {
	t.Helper()

	select {
	case <-c.done:
	case <-time.After(waitTimeout):
		t.Fatal("client was not closed")
	}
}
