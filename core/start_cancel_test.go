package core

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestStopCancelsBoxAndRoutingContext(t *testing.T) {
	c := NewCore()
	t.Cleanup(func() { _ = c.Stop() })

	if err := c.Start([]byte(emptyCoreConfig)); err != nil {
		t.Fatalf("start: %v", err)
	}
	box := c.GetInstance()
	if box == nil {
		t.Fatal("expected live box")
	}
	boxCtx := box.scope.Context()
	routingCtx := box.routing.current().scopes[partRouter].Context()
	if boxCtx.Err() != nil {
		t.Fatalf("box context cancelled before Stop: %v", boxCtx.Err())
	}
	if routingCtx.Err() != nil {
		t.Fatalf("routing context cancelled before Stop: %v", routingCtx.Err())
	}

	if err := c.Stop(); err != nil {
		t.Fatalf("stop: %v", err)
	}
	if boxCtx.Err() == nil {
		t.Fatal("expected box root context to be cancelled after Stop")
	}
	if routingCtx.Err() == nil {
		t.Fatal("expected active routing context to be cancelled after Stop")
	}
}

func TestCancelStartDuringFinishStartWithdrawsBox(t *testing.T) {
	asked := make(chan struct{}, 1)
	release := make(chan struct{})
	releaseOnce := sync.OnceFunc(func() { close(release) })
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case asked <- struct{}{}:
		default:
		}
		<-release
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(func() {
		releaseOnce()
		host.Close()
	})

	inbound, controller := freePort(t), freePort(t)
	config := dashboardConfig(t, inbound, controller, host.URL)
	c := NewCore()
	t.Cleanup(func() { _ = c.Stop() })

	started := make(chan error, 1)
	go func() {
		started <- c.Start(config)
	}()

	select {
	case <-asked:
	case err := <-started:
		t.Fatalf("start returned before dashboard download: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for dashboard download")
	}

	// Cancel during finishStart(). Even though sing-box logs & swallows
	// dashboard download errors and finishStart() returns nil, Core.Start must
	// notice the cancellation, withdraw & close the box, and return an error.
	c.CancelStart()
	releaseOnce()

	select {
	case err := <-started:
		if err == nil {
			t.Fatal("expected Start to return an error after CancelStart during finishStart")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Start did not return after CancelStart during finishStart")
	}

	if c.IsRunning() || c.GetInstance() != nil {
		t.Fatal("expected cancelled Start to leave core stopped with no live instance")
	}
	if portBound(inbound) {
		t.Fatal("expected inbound port to be closed after cancelled Start")
	}
	if portBound(controller) {
		t.Fatal("expected controller port to be closed after cancelled Start")
	}
}
