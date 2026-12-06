package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)


type contextProcessorFunc func(context.Context, []float64) (Statistics, error)

func (f contextProcessorFunc) Calculate(numbers []float64) (Statistics, error) {
	return f(context.Background(), numbers)
}
func (f contextProcessorFunc) CalculateContext(ctx context.Context, numbers []float64) (Statistics, error) {
	return f(ctx, numbers)
}

func testPool(t *testing.T, processor TaskProcessor, capacity int, timeout time.Duration) *WorkerPool {
	t.Helper()
	pool, err := NewWorkerPoolWithTimeout(NewTaskStore(processor), 2, capacity, timeout)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pool.BeginShutdown(); pool.cancel(); waitSignal(t, pool.Done(), "test pool cleanup") })
	return pool
}

func request(handler http.Handler, method, path, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(method, path, strings.NewReader(body)))
	return rec
}

func decodeResponse[T any](t *testing.T, rec *httptest.ResponseRecorder, code int) T {
	t.Helper()
	if rec.Code != code {
		t.Fatalf("status %d, want %d: %s", rec.Code, code, rec.Body)
	}
	if !strings.HasPrefix(rec.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("not JSON: %v", rec.Header())
	}
	var value T
	if err := json.Unmarshal(rec.Body.Bytes(), &value); err != nil {
		t.Fatal(err)
	}
	return value
}

func TestHTTPAsyncCreateRetrieveAndRequestCancellation(t *testing.T) {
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
	t.Cleanup(unblock)
	handler := newHTTPHandler(pool)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req := httptest.NewRequest(http.MethodPost, "/tasks", strings.NewReader(`{"numbers":[10,20,30]}`)).WithContext(ctx)
	rec := httptest.NewRecorder()
	responseDone := make(chan struct{})
	go func() { handler.ServeHTTP(rec, req); close(responseDone) }()
	waitSignal(t, responseDone, "asynchronous POST response before release")
	created := decodeResponse[createResponse](t, rec, http.StatusAccepted)
	if created.ID <= 0 || created.Status != Queued || rec.Header().Get("Location") != fmt.Sprintf("/tasks/%d", created.ID) {
		t.Fatalf("bad creation: %+v", created)
	}
	cancel() // The accepted task must not inherit this request context.
	waitSignal(t, started, "worker start")
	path := fmt.Sprintf("/tasks/%d", created.ID)
	running := decodeResponse[Task](t, request(handler, "GET", path, ""), http.StatusOK)
	if running.ID != created.ID || running.Status != Processing || running.Result != nil || len(running.Numbers) != 3 {
		t.Fatalf("bad running task: %+v", running)
	}
	unblock()
	shutdownPool(t, pool)
	final := decodeResponse[Task](t, request(handler, "GET", path, ""), http.StatusOK)
	if final.Status != Completed || final.Result == nil || final.Error != "" {
		t.Fatalf("bad completed task: %+v", final)
	}
	checkStatistics(t, *final.Result, Statistics{Count: 3, Min: 10, Max: 30, Sum: 60, Average: 20})
}

func TestHTTPInvalidRequests(t *testing.T) {
	pool := testPool(t, nil, 3, DefaultTaskTimeout)
	handler := newHTTPHandler(pool)
	for _, tc := range []struct {
		method, path, body string
		code               int
	}{
		{"POST", "/tasks", `{"numbers":[]}`, 400},
		{"POST", "/tasks", `{"numbers":[1,`, 400},
		{"POST", "/tasks", `{"numbers":["a"]}`, 400},
		{"POST", "/tasks", `{"numbers":[null]}`, 400},
		{"POST", "/tasks", `{"numbers":[1e999]}`, 400},
		{"POST", "/tasks", `{"numbers":[1],"extra":1}`, 400},
		{"POST", "/tasks", `{"numbers":[1]} {}`, 400},
		{"POST", "/tasks", `null`, 400},
		{"POST", "/tasks", `{}`, 400},
		{"POST", "/tasks", ``, 400},
		{"POST", "/tasks", `{"numbers":[` + strings.Repeat(" ", maxRequestBytes) + `1]}`, 413},
		{"GET", "/tasks/999", "", 404},
		{"GET", "/tasks/abc", "", 400},
		{"GET", "/tasks/0", "", 400},
		{"GET", "/unknown", "", 404},
		{"GET", "/tasks", "", 405},
		{"DELETE", "/tasks/1", "", 405},
	} {
		result := decodeResponse[errorResponse](t, request(handler, tc.method, tc.path, tc.body), tc.code)
		if result.Error == "" {
			t.Fatalf("missing error for %s %s", tc.method, tc.path)
		}
	}
	if len(pool.store.ListTasks()) != 0 {
		t.Fatal("invalid requests created tasks")
	}
}

func TestHTTPFullQueueAndShutdown(t *testing.T) {
	started := make(chan struct{}, 3)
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
	}), 1, concurrentTestTimeout*2)
	t.Cleanup(unblock)
	handler := newHTTPHandler(pool)
	ids := make([]int, 0, 3)
	for i := 0; i < 3; i++ {
		task := decodeResponse[createResponse](t, request(handler, "POST", "/tasks", `{"numbers":[2,4]}`), 202)
		ids = append(ids, task.ID)
		if i < 2 {
			waitSignal(t, started, "worker saturation")
		}
	}
	queued := decodeResponse[Task](t, request(handler, "GET", fmt.Sprintf("/tasks/%d", ids[2]), ""), 200)
	if queued.Status != Queued {
		t.Fatalf("expected queued: %+v", queued)
	}
	full := decodeResponse[errorResponse](t, request(handler, "POST", "/tasks", `{"numbers":[99]}`), 503)
	if full.Error != ErrQueueFull.Error() {
		t.Fatalf("wrong queue error: %+v", full)
	}
	pool.BeginShutdown()
	stopped := decodeResponse[errorResponse](t, request(handler, "POST", "/tasks", `{"numbers":[99]}`), 503)
	if stopped.Error != ErrPoolStopped.Error() {
		t.Fatalf("wrong shutdown error: %+v", stopped)
	}
	if len(pool.store.ListTasks()) != 3 {
		t.Fatal("rejected submissions left orphan tasks")
	}
	select {
	case <-pool.Done():
		t.Fatal("workers exited before accepted tasks finished")
	default:
	}
	unblock()
	shutdownPool(t, pool)
	for _, id := range ids {
		task, _ := pool.store.GetTask(id)
		if task.Status != Completed || task.Result == nil || task.Result.Sum != 6 {
			t.Fatalf("not drained: %+v", task)
		}
	}
}

func TestHTTPConcurrentRequests(t *testing.T) {
	const count = 60
	pool := testPool(t, nil, count, DefaultTaskTimeout)
	server := httptest.NewServer(newHTTPHandler(pool))
	defer server.Close()
	client := server.Client()
	client.Timeout = concurrentTestTimeout
	type outcome struct {
		id  int
		n   int
		err error
	}
	outcomes := make(chan outcome, count)
	start := make(chan struct{})
	for i := 1; i <= count; i++ {
		go func(n int) {
			<-start
			resp, err := client.Post(server.URL+"/tasks", "application/json", bytes.NewBufferString(fmt.Sprintf(`{"numbers":[%d,%d]}`, n, n+2)))
			if err != nil {
				outcomes <- outcome{err: err}
				return
			}
			var created createResponse
			err = json.NewDecoder(resp.Body).Decode(&created)
			resp.Body.Close()
			if err != nil || resp.StatusCode != 202 || created.Status != Queued || created.ID <= 0 {
				outcomes <- outcome{err: fmt.Errorf("POST %d: status %d, response %+v, error %v", n, resp.StatusCode, created, err)}
				return
			}
			resp, err = client.Get(server.URL + fmt.Sprintf("/tasks/%d", created.ID))
			if err != nil {
				outcomes <- outcome{err: err}
				return
			}
			var task Task
			err = json.NewDecoder(resp.Body).Decode(&task)
			resp.Body.Close()
			if err != nil || resp.StatusCode != 200 || task.ID != created.ID || len(task.Numbers) != 2 || task.Numbers[0] != float64(n) {
				outcomes <- outcome{err: fmt.Errorf("GET %d: status %d, response %+v, error %v", n, resp.StatusCode, task, err)}
				return
			}
			outcomes <- outcome{id: created.ID, n: n}
		}(i)
	}
	close(start)
	ids := map[int]int{}
	for i := 0; i < count; i++ {
		select {
		case o := <-outcomes:
			if o.err != nil {
				t.Fatal(o.err)
			}
			if _, ok := ids[o.id]; ok {
				t.Fatalf("duplicate ID %d", o.id)
			}
			ids[o.id] = o.n
		case <-time.After(concurrentTestTimeout):
			t.Fatal("concurrent requests timed out")
		}
	}
	shutdownPool(t, pool)
	for id, n := range ids {
		task, _ := pool.store.GetTask(id)
		if task.Status != Completed || task.Result == nil || task.Result.Sum != float64(2*n+2) {
			t.Fatalf("wrong result for %d: %+v", n, task)
		}
	}
}

func TestCanceledSubmission(t *testing.T) {
	pool := testPool(t, nil, 3, DefaultTaskTimeout)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	handler := newHTTPHandler(pool)
	req := httptest.NewRequest("POST", "/tasks", strings.NewReader(`{"numbers":[1]}`)).WithContext(ctx)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	result := decodeResponse[errorResponse](t, rec, 408)
	if result.Error != context.Canceled.Error() || len(pool.store.ListTasks()) != 0 {
		t.Fatalf("canceled submission persisted: %+v", result)
	}
	if _, err := (StatisticsProcessor{}).CalculateContext(ctx, []float64{1}); !errors.Is(err, context.Canceled) {
		t.Fatalf("processor ignored cancellation: %v", err)
	}
}

func TestProcessingTimeout(t *testing.T) {
	pool := testPool(t, contextProcessorFunc(func(ctx context.Context, _ []float64) (Statistics, error) {
		<-ctx.Done()
		return Statistics{Count: 1, Sum: 42}, nil
	}), 1, 20*time.Millisecond)
	handler := newHTTPHandler(pool)
	created := decodeResponse[createResponse](t, request(handler, "POST", "/tasks", `{"numbers":[42]}`), 202)
	shutdownPool(t, pool)
	task := decodeResponse[Task](t, request(handler, "GET", fmt.Sprintf("/tasks/%d", created.ID), ""), 200)
	if task.Status != Failed || task.Result != nil || task.Error != context.DeadlineExceeded.Error() {
		t.Fatalf("deadline not reflected in task: %+v", task)
	}
}

func TestShutdownDeadlineCancelsRunningAndQueued(t *testing.T) {
	started := make(chan struct{}, 2)
	pool := testPool(t, contextProcessorFunc(func(ctx context.Context, _ []float64) (Statistics, error) {
		started <- struct{}{}
		<-ctx.Done()
		return Statistics{}, ctx.Err()
	}), 1, concurrentTestTimeout*2)
	for i := 0; i < 3; i++ {
		if _, err := pool.CreateAndSubmit(context.Background(), []float64{1}); err != nil {
			t.Fatal(err)
		}
		if i < 2 {
			waitSignal(t, started, "running worker")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	err := shutdownHTTP(ctx, &http.Server{}, pool)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected shutdown deadline error, got %v", err)
	}
	waitSignal(t, pool.Done(), "workers terminated after cancellation")
	for _, task := range pool.store.ListTasks() {
		if task.Status != Failed || task.Result != nil || task.Error != context.Canceled.Error() {
			t.Fatalf("canceled task not failed: %+v", task)
		}
	}
}

func TestHTTPProcessingFailure(t *testing.T) {
	pool := testPool(t, nil, 1, DefaultTaskTimeout)
	handler := newHTTPHandler(pool)
	task := decodeResponse[createResponse](t, request(handler, "POST", "/tasks", `{"numbers":[1e308,1e308]}`), 202)
	shutdownPool(t, pool)
	final := decodeResponse[Task](t, request(handler, "GET", fmt.Sprintf("/tasks/%d", task.ID), ""), 200)
	if final.Status != Failed || final.Result != nil || !strings.Contains(final.Error, "sum is too large") {
		t.Fatalf("wrong failure response: %+v", final)
	}
}

func TestHTTPMethodAllowHeader(t *testing.T) {
	pool := testPool(t, nil, 1, DefaultTaskTimeout)
	handler := newHTTPHandler(pool)
	rec := request(handler, "GET", "/tasks", "")
	if rec.Code != 405 || rec.Header().Get("Allow") != "POST" {
		t.Fatalf("wrong method response: %v", rec.Result())
	}
	_, _ = io.Copy(io.Discard, rec.Result().Body)
}
