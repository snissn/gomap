package nativewire

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"
)

func startPingTestServer(t *testing.T) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	srv := NewServer(ServerOptions{})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ctx, ln)
	}()
	return ln.Addr().String(), func() {
		cancel()
		_ = ln.Close()
		_ = srv.Close()
		<-done
	}
}

func TestClientCachedCancelWatchReusesContextAndSwitchesCleanly(t *testing.T) {
	addr, stopServer := startPingTestServer(t)
	defer stopServer()

	ctx1, cancel1 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel1()

	client, err := DialContext(ctx1, "tcp", addr)
	if err != nil {
		t.Fatalf("DialContext: %v", err)
	}
	defer func() { _ = client.Close() }()

	// Repeated RPCs with the same context should reuse the cached watcher.
	for i := 0; i < 16; i++ {
		if err := client.Ping(ctx1); err != nil {
			t.Fatalf("Ping(ctx1) iter=%d: %v", i, err)
		}
	}

	// Cancel ctx1 while client is idle, wait briefly for AfterFunc to fire,
	// then issue a Ping with a fresh uncanceled ctx2.
	cancel1()
	deadline := time.Now().Add(time.Second)
	for !client.cancelWatchFired.Load() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	if err := client.Ping(ctx2); err != nil {
		t.Fatalf("Ping(ctx2) after idle cancel of ctx1: %v", err)
	}

	// Switch to context.Background() (no deadline, nil Done channel).
	if err := client.Ping(context.Background()); err != nil {
		t.Fatalf("Ping(Background) after ctx2: %v", err)
	}

	// Passing an already-canceled context must fail with context.Canceled
	// without closing the connection for subsequent valid contexts.
	if err := client.Ping(ctx1); !errors.Is(err, context.Canceled) {
		t.Fatalf("Ping(canceled ctx1) err=%v want context.Canceled", err)
	}
	if err := client.Ping(ctx2); err != nil {
		t.Fatalf("Ping(ctx2) after pre-canceled ctx1: %v", err)
	}
}

func TestClientCachedCancelWatchConcurrentCloseRace(t *testing.T) {
	addr, stopServer := startPingTestServer(t)
	defer stopServer()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	const workers = 16
	clients := make([]*Client, workers)
	for i := 0; i < workers; i++ {
		c, err := DialContext(ctx, "tcp", addr)
		if err != nil {
			t.Fatalf("DialContext[%d]: %v", i, err)
		}
		clients[i] = c
	}

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(c *Client) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				if err := c.Ping(ctx); err != nil {
					return
				}
			}
		}(clients[i])
	}
	wg.Wait()

	// Cancel parent context concurrently with closing all clients.
	var closeWG sync.WaitGroup
	closeWG.Add(1)
	go func() {
		defer closeWG.Done()
		cancel()
	}()
	for _, c := range clients {
		closeWG.Add(1)
		go func(c *Client) {
			defer closeWG.Done()
			_ = c.Close()
		}(c)
	}
	closeWG.Wait()
}

type recordingDeadlineConn struct {
	net.Conn
	mu        sync.Mutex
	deadlines []time.Time
}

func (c *recordingDeadlineConn) SetDeadline(t time.Time) error {
	c.mu.Lock()
	c.deadlines = append(c.deadlines, t)
	c.mu.Unlock()
	return c.Conn.SetDeadline(t)
}

func (c *recordingDeadlineConn) lastDeadline() (time.Time, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.deadlines) == 0 {
		return time.Time{}, false
	}
	return c.deadlines[len(c.deadlines)-1], true
}

func TestClientPrepareWireContextDoesNotOverwriteCancellationDeadline(t *testing.T) {
	left, right := net.Pipe()
	defer left.Close()
	defer right.Close()

	conn := &recordingDeadlineConn{Conn: left}
	client := NewClient(conn)
	defer func() { _ = client.Close() }()

	// Bind a cancelable context without a deadline (normal deadline is noDeadline).
	ctx, cancel := context.WithCancel(context.Background())
	if err := client.prepareWireContextLocked(ctx); err != nil {
		t.Fatalf("prepareWireContextLocked(initial): %v", err)
	}

	// Cancel ctx and wait for the AfterFunc callback to set an immediate deadline.
	cancel()
	waitUntil := time.Now().Add(time.Second)
	for !client.cancelWatchFired.Load() && time.Now().Before(waitUntil) {
		time.Sleep(time.Millisecond)
	}
	if !client.cancelWatchFired.Load() {
		t.Fatal("cancel callback did not fire")
	}
	last, ok := conn.lastDeadline()
	if !ok || last.IsZero() {
		t.Fatalf("expected non-zero cancellation deadline, got ok=%v deadline=%v", ok, last)
	}

	// A subsequent prepareWireContextLocked with the canceled ctx must return
	// context.Canceled and MUST NOT overwrite the immediate deadline with noDeadline.
	if err := client.prepareWireContextLocked(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("prepareWireContextLocked(canceled) err=%v want context.Canceled", err)
	}
	after, _ := conn.lastDeadline()
	if after.IsZero() {
		t.Fatalf("cancellation deadline was overwritten with zero deadline")
	}

	// Verify that an unresponsive peer still gets interrupted immediately when
	// a context without a deadline is canceled concurrently with an in-flight RPC.
	ctx2, cancel2 := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		errCh <- client.Ping(ctx2)
	}()
	// Wait briefly for the Ping write to block on net.Pipe() (right side never reads).
	time.Sleep(10 * time.Millisecond)
	cancel2()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Ping(canceled on unresponsive peer) err=%v want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Ping blocked indefinitely after context cancellation")
	}
}
