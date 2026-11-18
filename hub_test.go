package ws

import (
	"fmt"
	"testing"

	"github.com/gorilla/websocket"
)

func TestHubStop_ClosesClientsWith1001(t *testing.T) {
	d := newDisconnects()
	ts := startServer(t, Config{OnDisconnect: d.handle})
	conn := dial(t, ts.url)
	ts.nextClient(t)

	ts.stop()

	_, closeErr := readUntilClose(t, conn)
	if closeErr.Code != websocket.CloseGoingAway {
		t.Fatalf("close frame = %d, want 1001", closeErr.Code)
	}
	if r := d.wait(t); r.Code != websocket.CloseGoingAway || !r.ByServer {
		t.Fatalf("reason = %+v, want 1001 by server", r)
	}
	d.assertOnce(t)
}

func TestBroadcast_FullBufferClosesClientWith1013(t *testing.T) {
	d := newDisconnects()
	ts := startManualServer(t, newClientOptions(Config{OnDisconnect: d.handle}))
	conn := dial(t, ts.url)
	c := ts.nextClient(t)
	for i := range sendBufferSize {
		if err := c.TrySend(fmt.Appendf(nil, "m%d", i)); err != nil {
			t.Fatalf("TrySend: %v", err)
		}
	}

	ts.hub.Broadcast([]byte("overflow"))
	waitClosed(t, c)
	go c.WritePump()
	go c.ReadPump(func([]byte) {})

	messages, closeErr := readUntilClose(t, conn)
	if len(messages) != sendBufferSize {
		t.Fatalf("delivered %d buffered messages, want %d", len(messages), sendBufferSize)
	}
	if closeErr.Code != websocket.CloseTryAgainLater {
		t.Fatalf("close frame = %d, want 1013", closeErr.Code)
	}
	if r := d.wait(t); r.Code != websocket.CloseTryAgainLater || !r.ByServer {
		t.Fatalf("reason = %+v, want 1013 by server", r)
	}
	d.assertOnce(t)
}
