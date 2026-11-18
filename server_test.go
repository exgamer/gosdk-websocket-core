package ws

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

func TestTimeouts_ZeroAndInvalidValuesFallBack(t *testing.T) {
	tests := []struct {
		name                            string
		cfg                             Config
		writeWait, pongWait, pingPeriod time.Duration
	}{
		{"zero is v1.0.4 defaults", Config{}, 10 * time.Second, 60 * time.Second, 54 * time.Second},
		{"custom values kept", Config{WriteWait: time.Second, PongWait: 130 * time.Second, PingPeriod: 30 * time.Second}, time.Second, 130 * time.Second, 30 * time.Second},
		{"ping equal to pong is 9/10 of pong", Config{PongWait: 60 * time.Second, PingPeriod: 60 * time.Second}, 10 * time.Second, 60 * time.Second, 54 * time.Second},
		{"default ping above short pong is 9/10 of pong", Config{PongWait: 30 * time.Second}, 10 * time.Second, 30 * time.Second, 27 * time.Second},
		{"zero ping with long pong stays 54s", Config{PongWait: 130 * time.Second}, 10 * time.Second, 130 * time.Second, 54 * time.Second},
		{"negative is default", Config{WriteWait: -1, PongWait: -1, PingPeriod: -1}, 10 * time.Second, 60 * time.Second, 54 * time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := newClientOptions(tt.cfg)

			if opts.writeWait != tt.writeWait || opts.pongWait != tt.pongWait || opts.pingPeriod != tt.pingPeriod {
				t.Fatalf("got %v/%v/%v, want %v/%v/%v", opts.writeWait, opts.pongWait, opts.pingPeriod, tt.writeWait, tt.pongWait, tt.pingPeriod)
			}
		})
	}
}

func TestNewClient_UsesDefaultTimeouts(t *testing.T) {
	hub := NewHub(t.Context())

	c := NewClient(hub, nil)

	if c.opts.writeWait != 10*time.Second || c.opts.pongWait != 60*time.Second || c.opts.pingPeriod != 54*time.Second || c.opts.onDisconnect != nil {
		t.Fatalf("NewClient options = %+v, want defaults", c.opts)
	}
}

func TestServeFunc_ClientGetsServerTimeouts(t *testing.T) {
	ts := startServer(t, Config{WriteWait: time.Second, PongWait: 2 * time.Second, PingPeriod: time.Second})
	dial(t, ts.url)

	c := ts.nextClient(t)

	if c.opts.writeWait != time.Second || c.opts.pongWait != 2*time.Second || c.opts.pingPeriod != time.Second {
		t.Fatalf("client options = %+v", c.opts)
	}
}

func TestServe_PushOnlyDeliversHubEvents(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	hub := NewHub(ctx)
	router := gin.New()
	NewServer(router, Config{}).Serve("/ws", hub)
	httpSrv := httptest.NewServer(router)
	defer httpSrv.Close()
	conn := dial(t, wsURL(httpSrv.URL)+"/ws")
	// the client registers asynchronously; publish until the first event arrives
	go func() {
		for ctx.Err() == nil {
			hub.Publish("city.created", map[string]int{"id": 1})
			time.Sleep(20 * time.Millisecond)
		}
	}()

	conn.SetReadDeadline(time.Now().Add(waitTimeout))
	_, data, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	var msg Message
	first, _, _ := strings.Cut(string(data), "\n")
	if err := json.Unmarshal([]byte(first), &msg); err != nil || msg.Type != "city.created" {
		t.Fatalf("message = %s, err %v", data, err)
	}
}

func TestPongWait_NoPongReportsLostConnection(t *testing.T) {
	d := newDisconnects()
	ts := startServer(t, Config{PongWait: 300 * time.Millisecond, PingPeriod: 100 * time.Millisecond, OnDisconnect: d.handle})
	dial(t, ts.url) // never reads, so never answers pings

	r := d.wait(t)

	if r.Code != websocket.CloseAbnormalClosure || r.ByServer || r.Err == nil {
		t.Fatalf("reason = %+v, want 1006 with read error", r)
	}
	d.assertOnce(t)
}

func TestPingPeriod_AnsweredPingsKeepConnection(t *testing.T) {
	d := newDisconnects()
	ts := startServer(t, Config{PongWait: 300 * time.Millisecond, PingPeriod: 100 * time.Millisecond, OnDisconnect: d.handle})
	conn := dial(t, ts.url)
	go func() {
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}()

	time.Sleep(time.Second)

	if n := d.count.Load(); n != 0 {
		t.Fatalf("connection dropped while pings were answered: %d disconnects", n)
	}
}

func TestReadLimit_OversizedMessageClosesWith1009(t *testing.T) {
	d := newDisconnects()
	ts := startServer(t, Config{OnDisconnect: d.handle})
	conn := dial(t, ts.url)

	if err := conn.WriteMessage(websocket.TextMessage, make([]byte, maxMessageSize+1)); err != nil {
		t.Fatalf("write: %v", err)
	}

	r := d.wait(t)
	if r.Code != websocket.CloseMessageTooBig || !r.ByServer {
		t.Fatalf("reason = %+v, want 1009 by server", r)
	}
	d.assertOnce(t)
}
