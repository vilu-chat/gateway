// Command gateway delivers events to users over WebSocket.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/vilu-chat/gateway/internal/config"
	"github.com/vilu-chat/gateway/internal/server"
)

func main() {
	if err := run(); err != nil {
		slog.Error("gateway stopped with an error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load(os.LookupEnv)
	if err != nil {
		return err
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))
	slog.SetDefault(log)

	// SIGTERM is what Kubernetes and `docker compose stop` send.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Readiness checks for RabbitMQ and Redis are registered here as those pieces arrive.
	srv := server.New(":"+cfg.Port, nil, log)
	if err := srv.Run(ctx, cfg.ShutdownTimeout); err != nil {
		return fmt.Errorf("run: %w", err)
	}
	log.Info("gateway stopped")
	return nil
}
