package ws

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestOnDisconnect_ClientCloseFrame(t *testing.T) {
	d := newDisconnects()
	ts := startServer(t, Config{OnDisconnect: d.handle})
	conn := dial(t, ts.url)
	ts.nextClient(t)

	err := conn.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(4000, "bye"), time.Now().Add(time.Second))
	if err != nil {
		t.Fatalf("write close: %v", err)
	}

	r := d.wait(t)
	if r.Code != 4000 || r.Text != "bye" || r.ByServer || r.Err != nil {
		t.Fatalf("reason = %+v, want client close 4000 bye", r)
	}
	d.assertOnce(t)
}

func TestOnDisconnect_LostConnection(t *testing.T) {
	d := newDisconnects()
	ts := startServer(t, Config{OnDisconnect: d.handle})
	conn := dial(t, ts.url)
	ts.nextClient(t)

	conn.NetConn().Close()

	r := d.wait(t)
	if r.Code != websocket.CloseAbnormalClosure || r.ByServer || r.Err == nil {
		t.Fatalf("reason = %+v, want 1006 with read error", r)
	}
	d.assertOnce(t)
}

func TestClose_SendsCloseFrameAndReportsOnce(t *testing.T) {
	d := newDisconnects()
	ts := startServer(t, Config{OnDisconnect: d.handle})
	conn := dial(t, ts.url)
	c := ts.nextClient(t)

	c.Close(4001, "kick")
	c.Close(4002, "again")

	_, closeErr := readUntilClose(t, conn)
	if closeErr.Code != 4001 || closeErr.Text != "kick" {
		t.Fatalf("close frame = %d %q, want 4001 kick", closeErr.Code, closeErr.Text)
	}
	r := d.wait(t)
	if r.Code != 4001 || r.Text != "kick" || !r.ByServer || r.Err != nil {
		t.Fatalf("reason = %+v, want server close 4001 kick", r)
	}
	d.assertOnce(t)
	c.Close(4003, "after disconnect")
	d.assertOnce(t)
}

func TestOnDisconnect_ClientValuesAvailable(t *testing.T) {
	d := newDisconnects()
	ts := startServer(t, Config{OnDisconnect: d.handle})
	dial(t, ts.url)
	c := ts.nextClient(t)

	c.Close(websocket.CloseNormalClosure, "")
	d.wait(t)

	d.mu.Lock()
	defer d.mu.Unlock()
	if d.values["id"] != 7 {
		t.Fatalf("Get(id) in OnDisconnect = %v, want 7", d.values["id"])
	}
}

func TestClose_FlushesBufferedMessagesBeforeCloseFrame(t *testing.T) {
	d := newDisconnects()
	ts := startManualServer(t, newClientOptions(Config{OnDisconnect: d.handle}))
	conn := dial(t, ts.url)
	c := ts.nextClient(t)
	for i := range 3 {
		if err := c.TrySend(fmt.Appendf(nil, "m%d", i)); err != nil {
			t.Fatalf("TrySend: %v", err)
		}
	}

	c.Close(4001, "bye")
	go c.WritePump()
	go c.ReadPump(func([]byte) {})

	messages, closeErr := readUntilClose(t, conn)
	if strings.Join(messages, ",") != "m0,m1,m2" {
		t.Fatalf("messages = %v, want m0,m1,m2", messages)
	}
	if closeErr.Code != 4001 || closeErr.Text != "bye" {
		t.Fatalf("close frame = %d %q, want 4001 bye", closeErr.Code, closeErr.Text)
	}
	if r := d.wait(t); r.Code != 4001 || !r.ByServer {
		t.Fatalf("reason = %+v", r)
	}
	d.assertOnce(t)
}

func TestClose_LongTextIsCutToControlFrameLimit(t *testing.T) {
	ts := startServer(t, Config{})
	conn := dial(t, ts.url)
	c := ts.nextClient(t)

	c.Close(4001, strings.Repeat("я", 100))

	_, closeErr := readUntilClose(t, conn)
	if closeErr.Code != 4001 || len(closeErr.Text) != 122 || closeErr.Text != strings.Repeat("я", 61) {
		t.Fatalf("close frame = %d %q (%d bytes)", closeErr.Code, closeErr.Text, len(closeErr.Text))
	}
}

func TestTrySend_Results(t *testing.T) {
	ts := startManualServer(t, newClientOptions(Config{}))
	dial(t, ts.url)
	c := ts.nextClient(t)

	for range sendBufferSize {
		if err := c.TrySend([]byte("x")); err != nil {
			t.Fatalf("TrySend into free buffer: %v", err)
		}
	}
	if err := c.TrySend([]byte("x")); !errors.Is(err, ErrBufferFull) {
		t.Fatalf("TrySend into full buffer = %v, want ErrBufferFull", err)
	}

	c.Close(websocket.CloseNormalClosure, "")

	if err := c.TrySend([]byte("x")); !errors.Is(err, ErrClosed) {
		t.Fatalf("TrySend after Close = %v, want ErrClosed", err)
	}
}

func TestSend_AfterCloseAndHubStopDoesNotPanic(t *testing.T) {
	d := newDisconnects()
	ts := startServer(t, Config{OnDisconnect: d.handle})
	dial(t, ts.url)
	c := ts.nextClient(t)

	c.Close(websocket.CloseNormalClosure, "")
	d.wait(t)
	ts.stop()
	<-ts.hub.done

	c.Send([]byte("x"))
	if err := c.Publish("event", nil); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if err := c.TrySend([]byte("x")); !errors.Is(err, ErrClosed) {
		t.Fatalf("TrySend after hub stop = %v, want ErrClosed", err)
	}
}

func TestTrySend_RacesWithCloseWithoutPanic(t *testing.T) {
	d := newDisconnects()
	ts := startServer(t, Config{OnDisconnect: d.handle})
	dial(t, ts.url)
	c := ts.nextClient(t)

	var wg sync.WaitGroup
	errs := make(chan error, 1000)
	for i := range 1000 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if i == 500 {
				c.Close(websocket.CloseNormalClosure, "")
			}
			errs <- c.TrySend([]byte("x"))
		}()
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil && !errors.Is(err, ErrClosed) && !errors.Is(err, ErrBufferFull) {
			t.Fatalf("TrySend = %v", err)
		}
	}
	d.wait(t)
	d.assertOnce(t)
	if err := c.TrySend([]byte("x")); !errors.Is(err, ErrClosed) {
		t.Fatalf("TrySend after Close = %v, want ErrClosed", err)
	}
}

func TestSetGet_Concurrent(t *testing.T) {
	c := NewClient(NewHub(t.Context()), nil)

	if _, ok := c.Get("missing"); ok {
		t.Fatal("Get on empty client returned ok")
	}

	var wg sync.WaitGroup
	for i := range 100 {
		wg.Add(2)
		go func() {
			defer wg.Done()
			c.Set(fmt.Sprintf("k%d", i%10), i)
		}()
		go func() {
			defer wg.Done()
			c.Get(fmt.Sprintf("k%d", i%10))
		}()
	}
	wg.Wait()

	c.Set("id", "abc")
	if v, ok := c.Get("id"); !ok || v != "abc" {
		t.Fatalf("Get(id) = %v, %v", v, ok)
	}
}
