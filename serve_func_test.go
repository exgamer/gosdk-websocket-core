package ws

import (
	"bytes"
	"context"
	"log"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

// syncBuffer is a log output safe for concurrent writes and reads.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// serveWith serves hub through ServeFunc(hub, onConnect) and returns the ws URL.
func serveWith(t *testing.T, hub *Hub, cfg Config, onConnect func(*gin.Context, *Client) func([]byte)) string {
	t.Helper()

	router := gin.New()
	srv := NewServer(router, cfg)
	srv.Handle("/ws", srv.ServeFunc(hub, onConnect))

	httpSrv := httptest.NewServer(router)
	t.Cleanup(httpSrv.Close)

	return wsURL(httpSrv.URL) + "/ws"
}

// A message of one client must not reach the others when onConnect is nil or returns nil.
func TestServeFunc_NilHandlerIgnoresIncoming(t *testing.T) {
	cases := map[string]func(*gin.Context, *Client) func([]byte){
		"nil onConnect":           nil,
		"onConnect returning nil": func(*gin.Context, *Client) func([]byte) { return nil },
	}

	for name, onConnect := range cases {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			hub := NewHub(ctx)
			url := serveWith(t, hub, Config{}, onConnect)

			sender := dial(t, url)
			receiver := dial(t, url)

			// the hub's own events still arrive: wait for one so both clients are registered
			go func() {
				for ctx.Err() == nil {
					hub.Broadcast([]byte("hub"))
					time.Sleep(20 * time.Millisecond)
				}
			}()

			receiver.SetReadDeadline(time.Now().Add(waitTimeout))
			if _, _, err := receiver.ReadMessage(); err != nil {
				t.Fatalf("hub event: %v", err)
			}

			if err := sender.WriteMessage(websocket.TextMessage, []byte("from-client")); err != nil {
				t.Fatalf("write: %v", err)
			}

			deadline := time.Now().Add(500 * time.Millisecond)
			for time.Now().Before(deadline) {
				receiver.SetReadDeadline(deadline)

				_, data, err := receiver.ReadMessage()
				if err != nil {
					break
				}

				if strings.Contains(string(data), "from-client") {
					t.Fatalf("a client's message was broadcast to others: %q", data)
				}
			}
		})
	}
}

func TestServeFunc_OnConnectPanicClosesClient(t *testing.T) {
	var logs syncBuffer

	prev := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(prev) })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	hub := NewHub(ctx)
	d := newDisconnects()

	url := serveWith(t, hub, Config{OnDisconnect: d.handle}, func(_ *gin.Context, c *Client) func([]byte) {
		c.Set("id", 9)
		panic("boom")
	})

	conn := dial(t, url)

	_, closeErr := readUntilClose(t, conn)
	if closeErr.Code != websocket.CloseInternalServerErr {
		t.Fatalf("close code = %d, want 1011", closeErr.Code)
	}

	r := d.wait(t)
	if r.Code != websocket.CloseInternalServerErr || !r.ByServer {
		t.Fatalf("reason = %+v, want 1011 by server", r)
	}
	d.assertOnce(t)

	if !strings.Contains(logs.String(), "onConnect panicked") {
		t.Fatalf("panic not logged: %q", logs.String())
	}

	// the server keeps serving after the panic
	conn2 := dial(t, url)
	if _, closeErr := readUntilClose(t, conn2); closeErr.Code != websocket.CloseInternalServerErr {
		t.Fatalf("second connection close code = %d", closeErr.Code)
	}
}
