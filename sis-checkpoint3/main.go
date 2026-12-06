package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

const shutdownTimeout = 5 * time.Second

func shutdown(ctx context.Context, server *http.Server, manager *TaskManager) error {
	manager.beginStop()
	serverErr := server.Shutdown(ctx)
	if serverErr != nil {
		serverErr = errors.Join(serverErr, server.Close())
	}
	return errors.Join(serverErr, manager.Shutdown(ctx))
}

func run(ctx context.Context) error {
	manager, err := NewTaskManager(2, 3)
	if err != nil {
		return err
	}
	server := &http.Server{
		Addr:              ":8080",
		Handler:           newHandler(manager),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
	}
	serverErr := make(chan error, 1)
	go func() {
		log.Printf("Text analyzer listening on %s", server.Addr)
		serverErr <- server.ListenAndServe()
	}()

	var serveErr error
	serving := true
	select {
	case <-ctx.Done():
	case serveErr = <-serverErr:
		serving = false
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	shutdownErr := shutdown(shutdownCtx, server, manager)
	if serving {
		serveErr = <-serverErr
	}
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	if shutdownErr != nil {
		return errors.Join(serveErr, fmt.Errorf("shutdown: %w", shutdownErr))
	}
	return serveErr
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}
