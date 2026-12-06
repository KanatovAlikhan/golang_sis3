package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestRealHTTPServerGracefulShutdown(t *testing.T) {
	started := make(chan struct{}, 1)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	pool := testPool(t, contextProcessorFunc(func(ctx context.Context, n []float64) (Statistics, error) {
		started <- struct{}{}
		select {
		case <-release:
			return (StatisticsProcessor{}).CalculateContext(ctx, n)
		case <-ctx.Done():
			return Statistics{}, ctx.Err()
		}
	}), 3, concurrentTestTimeout*2)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- runHTTP(ctx, listener, pool, concurrentTestTimeout) }()
	t.Cleanup(func() { cancel(); unblock(); _ = listener.Close() })
	client := &http.Client{Timeout: concurrentTestTimeout}
	resp, err := client.Post("http://"+listener.Addr().String()+"/tasks", "application/json", strings.NewReader(`{"numbers":[4,6]}`))
	if err != nil {
		t.Fatal(err)
	}
	var created createResponse
	err = json.NewDecoder(resp.Body).Decode(&created)
	resp.Body.Close()
	if err != nil || resp.StatusCode != 202 {
		t.Fatalf("creation: %v, %d", err, resp.StatusCode)
	}
	waitSignal(t, started, "server accepted task")
	cancel()
	deadline := time.NewTimer(concurrentTestTimeout)
	defer deadline.Stop()
	for {
		pool.mu.Lock()
		stopped := pool.stopped
		pool.mu.Unlock()
		if stopped {
			break
		}
		select {
		case <-deadline.C:
			t.Fatal("shutdown never began")
		default:
		}
		runtime.Gosched()
	}
	select {
	case err := <-result:
		t.Fatalf("server exited before task finished: %v", err)
	default:
	}
	unblock()
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(concurrentTestTimeout):
		t.Fatal("server failed to stop")
	}
	waitSignal(t, pool.Done(), "worker termination")
	task, _ := pool.store.GetTask(created.ID)
	if task.Status != Completed || task.Result == nil || task.Result.Sum != 10 {
		t.Fatalf("accepted task lost: %+v", task)
	}
	if conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second); err == nil {
		conn.Close()
		t.Fatal("server still listening")
	}
}
