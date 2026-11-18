package ws

import (
	"context"
	"net/http"
	"testing"
	"time"

	sdkctx "github.com/exgamer/gosdk-core/pkg/context"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

type connectSeen struct {
	requestID, clientID string
}

// connectCorrelation dials the ws route with the upgrade headers and returns the ids onConnect saw
// and the X-Correlation-Id of the upgrade response.
func connectCorrelation(t *testing.T, headers map[string]string) (connectSeen, string) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	hub := NewHub(ctx)

	seen := make(chan connectSeen, 1)
	url := serveWith(t, hub, Config{}, func(c *gin.Context, client *Client) func([]byte) {
		seen <- connectSeen{
			requestID: sdkctx.CorrelationID(c.Request.Context()),
			clientID:  sdkctx.CorrelationID(client.Context()),
		}

		return nil
	})

	h := http.Header{}
	for k, v := range headers {
		h.Set(k, v)
	}

	conn, resp, err := websocket.DefaultDialer.Dial(url, h)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	select {
	case s := <-seen:
		return s, resp.Header.Get(CorrelationIdHeaderName)
	case <-time.After(3 * time.Second):
		t.Fatal("onConnect not called")
	}

	return connectSeen{}, ""
}

// Upgrade order: X-Correlation-Id → X-Request-Id → Request-Id; an invalid value is skipped.
func TestServeFunc_CorrelationIDOrder(t *testing.T) {
	cases := []struct {
		name    string
		headers map[string]string
		want    string
	}{
		{name: "all three", headers: map[string]string{"X-Correlation-Id": "corr", "X-Request-Id": "xreq", "Request-Id": "req"}, want: "corr"},
		{name: "x-request-id", headers: map[string]string{"X-Request-Id": "xreq", "Request-Id": "req"}, want: "xreq"},
		{name: "legacy request-id", headers: map[string]string{"Request-Id": "req"}, want: "req"},
		{name: "invalid skipped", headers: map[string]string{"X-Correlation-Id": "bad id", "Request-Id": "req"}, want: "req"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s, respID := connectCorrelation(t, c.headers)

			if s.requestID != c.want || s.clientID != c.want || respID != c.want {
				t.Fatalf("request ctx %q, client ctx %q, response header %q, want %q", s.requestID, s.clientID, respID, c.want)
			}
		})
	}
}

// Without an incoming id the connection gets a new one, the same everywhere.
func TestServeFunc_CorrelationIDGenerated(t *testing.T) {
	s, respID := connectCorrelation(t, nil)

	if !correlationIDPattern.MatchString(s.clientID) || s.requestID != s.clientID || respID != s.clientID {
		t.Fatalf("request ctx %q, client ctx %q, response header %q, want one new id", s.requestID, s.clientID, respID)
	}
}

// The client context outlives the upgrade request: it is not cancelled when the handler returns.
func TestClient_ContextNotCancelledAfterUpgrade(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	hub := NewHub(ctx)

	clients := make(chan *Client, 1)
	url := serveWith(t, hub, Config{}, func(_ *gin.Context, client *Client) func([]byte) {
		clients <- client

		return nil
	})

	conn := dial(t, url)
	t.Cleanup(func() { _ = conn.Close() })

	client := <-clients
	time.Sleep(50 * time.Millisecond)

	if err := client.Context().Err(); err != nil {
		t.Fatalf("client.Context().Err() = %v, want nil", err)
	}
}

func TestNewClient_BackgroundContext(t *testing.T) {
	if got := NewClient(NewHub(t.Context()), nil).Context(); got != context.Background() {
		t.Fatalf("NewClient(...).Context() = %v, want context.Background()", got)
	}
}
