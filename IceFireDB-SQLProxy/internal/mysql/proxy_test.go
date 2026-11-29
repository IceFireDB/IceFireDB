package mysql

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"
)

// TestPopConnWithoutPoolFails is the regression guard for the old behaviour where a
// failed popConn returned (nil, nil) and the caller dereferenced the nil connection.
func TestPopConnWithoutPoolFails(t *testing.T) {
	m := &mysqlProxy{ctx: context.Background()}

	conn, err := m.popConn(nil)
	if err == nil {
		t.Fatal("popConn(nil pool) returned no error")
	}
	if conn != nil {
		t.Fatal("popConn(nil pool) returned a connection")
	}
	if !strings.Contains(err.Error(), "6") && !strings.Contains(err.Error(), "pool") {
		t.Fatalf("error should explain the cause: %v", err)
	}
}

// TestPushConnToleratesNil guards the deferred release path: a connection that was
// never acquired must not panic on the way out.
func TestPushConnToleratesNil(t *testing.T) {
	m := &mysqlProxy{ctx: context.Background()}
	m.pushConn(nil, nil, nil)
	m.pushConn(nil, errReadOnlyStatement, nil)
}

// TestDrainWaitsForTrackedConns is the regression guard for the negative WaitGroup
// counter panic: a connection registered before its goroutine starts must be waited
// for, and every unregister must happen exactly once.
func TestDrainWaitsForTrackedConns(t *testing.T) {
	m := &mysqlProxy{ctx: context.Background()}

	a, b := net.Pipe()
	defer b.Close()
	m.trackConn(a)
	done := make(chan struct{})
	go func() {
		time.Sleep(50 * time.Millisecond)
		m.untrackConn(a)
		close(done)
	}()

	start := time.Now()
	m.drain(2 * time.Second) // must block until the goroutine untracks
	if elapsed := time.Since(start); elapsed < 40*time.Millisecond {
		t.Fatalf("drain returned in %s without waiting for the tracked connection", elapsed)
	}
	<-done
}

// TestDrainForcesStalledConnsClosed checks that a client that never finishes is cut
// off once the grace period expires, so shutdown cannot hang forever.
func TestDrainForcesStalledConnsClosed(t *testing.T) {
	m := &mysqlProxy{ctx: context.Background()}
	a, b := net.Pipe()
	defer b.Close()

	m.trackConn(a)
	blocked := make(chan struct{})
	go func() {
		defer close(blocked)
		if _, err := a.Read(make([]byte, 1)); err == nil {
			t.Errorf("connection should have been closed")
		}
		m.untrackConn(a)
	}()

	m.drain(50 * time.Millisecond)
	<-blocked
}
