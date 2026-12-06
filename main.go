package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

const shutdownTimeout = 10 * time.Second

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	cli := flag.Bool("cli", false, "run the original interactive CLI")
	flag.Parse()
	if *cli {
		runCLI()
		return
	}
	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	pool, err := NewWorkerPool(NewTaskStore(nil), DefaultWorkerCount, DefaultQueueCapacity)
	if err != nil {
		_ = listener.Close()
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Printf("Statistics API listening on %s", listener.Addr())
	if err := runHTTP(ctx, listener, pool, shutdownTimeout); err != nil {
		log.Printf("application stopped with error: %v", err)
		os.Exit(1)
	}
	log.Print("HTTP server and workers stopped gracefully")
}


func runHTTP(ctx context.Context, listener net.Listener, pool *WorkerPool, timeout time.Duration) error {
	server := &http.Server{Handler: newHTTPHandler(pool), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second}
	serveDone := make(chan error, 1)
	go func() { serveDone <- server.Serve(listener) }()
	var serveErr error
	served := false
	select {
	case <-ctx.Done():
	case serveErr = <-serveDone:
		served = true
	}
	drainCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	err := shutdownHTTP(drainCtx, server, pool)
	if !served {
		serveErr = <-serveDone
	}
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	return errors.Join(serveErr, err)
}

func shutdownHTTP(ctx context.Context, server *http.Server, pool *WorkerPool) error {
	pool.BeginShutdown() 
	serverErr := server.Shutdown(ctx)
	if serverErr != nil {
		_ = server.Close()
	}
	poolErr := pool.ShutdownContext(ctx)
	if poolErr != nil {
		timer := time.NewTimer(time.Second)
		defer timer.Stop()
		select {
		case <-pool.Done():
		case <-timer.C:
			poolErr = errors.Join(poolErr, errors.New("workers did not terminate during cleanup"))
		}
	}
	if serverErr != nil || poolErr != nil {
		return fmt.Errorf("shutdown: %w", errors.Join(serverErr, poolErr))
	}
	return nil
}
