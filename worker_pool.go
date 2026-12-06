package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

const (
	DefaultWorkerCount   = 2
	DefaultQueueCapacity = 3
	DefaultTaskTimeout   = 5 * time.Second
)

var (
	ErrInvalidPoolConfig = errors.New("invalid worker pool configuration")
	ErrQueueFull         = errors.New("task queue is full")
	ErrPoolStopped       = errors.New("worker pool has stopped")
)

type WorkerPool struct {
	mu          sync.Mutex 
	store       *TaskStore
	queue       chan int
	stopped     bool
	wg          sync.WaitGroup
	ctx         context.Context 
	cancel      context.CancelFunc
	taskTimeout time.Duration
	done        chan struct{}
}

func NewWorkerPool(store *TaskStore, workerCount, queueCapacity int) (*WorkerPool, error) {
	return NewWorkerPoolWithTimeout(store, workerCount, queueCapacity, DefaultTaskTimeout)
}

func NewWorkerPoolWithTimeout(store *TaskStore, workerCount, queueCapacity int, taskTimeout time.Duration) (*WorkerPool, error) {
	if store == nil || workerCount < 2 || queueCapacity < 1 || taskTimeout <= 0 {
		return nil, fmt.Errorf("%w: need a store, at least 2 workers, positive capacity and timeout", ErrInvalidPoolConfig)
	}
	ctx, cancel := context.WithCancel(context.Background())
	pool := &WorkerPool{store: store, queue: make(chan int, queueCapacity), ctx: ctx, cancel: cancel, taskTimeout: taskTimeout, done: make(chan struct{})}
	pool.wg.Add(workerCount)
	for i := 0; i < workerCount; i++ {
		go pool.work()
	}
	go func() { pool.wg.Wait(); pool.cancel(); close(pool.done) }()
	return pool, nil
}

func (pool *WorkerPool) Submit(id int) error {
	pool.mu.Lock()
	defer pool.mu.Unlock()
	if pool.stopped {
		return ErrPoolStopped
	}
	pool.store.mu.Lock()
	defer pool.store.mu.Unlock()
	task, exists := pool.store.tasks[id]
	if !exists {
		return fmt.Errorf("%w: ID %d", ErrTaskNotFound, id)
	}
	if task.Status != Pending {
		return fmt.Errorf("%w: task %d is %s", ErrInvalidTransition, id, task.Status)
	}
	select {
	case pool.queue <- id:
		task.Status = Queued
		return nil
	default:
		return ErrQueueFull
	}
}

func (pool *WorkerPool) CreateAndSubmit(ctx context.Context, numbers []float64) (Task, error) {
	if err := validateNumbersContext(ctx, numbers); err != nil {
		return Task{}, err
	}
	pool.mu.Lock()
	defer pool.mu.Unlock()
	if pool.stopped {
		return Task{}, ErrPoolStopped
	}
	pool.store.mu.Lock()
	defer pool.store.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return Task{}, err
	}
	if len(pool.queue) == cap(pool.queue) {
		return Task{}, ErrQueueFull
	}
	task := pool.store.createTaskLocked(numbers)
	task.Status = Queued
	pool.queue <- task.ID
	return cloneTask(*task), nil
}

func (pool *WorkerPool) work() {
	defer pool.wg.Done()
	for id := range pool.queue {
		ctx, cancel := context.WithTimeout(pool.ctx, pool.taskTimeout)
		_, _ = pool.store.processTask(ctx, id, Queued)
		cancel()
	}
}

func (pool *WorkerPool) BeginShutdown() {
	pool.mu.Lock()
	defer pool.mu.Unlock()
	if !pool.stopped {
		pool.stopped = true
		close(pool.queue)
	}
}

func (pool *WorkerPool) ShutdownContext(ctx context.Context) error {
	pool.BeginShutdown()
	select {
	case <-pool.done:
		return nil
	default:
	}
	select {
	case <-pool.done:
		return nil
	case <-ctx.Done():
		pool.cancel()
		return ctx.Err()
	}
}

func (pool *WorkerPool) Done() <-chan struct{} { return pool.done }

func (pool *WorkerPool) Shutdown() { _ = pool.ShutdownContext(context.Background()) }
