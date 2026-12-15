// Command gateway delivers events to users over WebSocket.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/vilu-chat/gateway/internal/amqp"
	"github.com/vilu-chat/gateway/internal/auth"
	"github.com/vilu-chat/gateway/internal/config"
	"github.com/vilu-chat/gateway/internal/events"
	"github.com/vilu-chat/gateway/internal/hub"
	"github.com/vilu-chat/gateway/internal/presence"
	"github.com/vilu-chat/gateway/internal/server"
	"github.com/vilu-chat/gateway/internal/ws"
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

	consumer, err := amqp.New(amqp.Options{
		URL:     cfg.RabbitMQURL,
		Handler: logEvent(log), // replaced by the hub in step 1.4
		Logger:  log,
	})
	if err != nil {
		return err
	}

	// Redis only holds presence, which is best effort, so an outage leaves sockets untouched. It is still a
	// readiness check, so that a gateway that cannot record presence is taken out of rotation for new sockets.
	// RabbitMQ is deliberately not one: when the broker is down the gateway keeps its sockets open and resumes
	// as soon as it returns, and a failing /readyz would also stop new connections.
	presenceStore, err := presence.New(cfg.RedisURL, log)
	if err != nil {
		return err
	}
	defer presenceStore.Close()
	srv := server.New(":"+cfg.Port, map[string]server.Check{"redis": presenceStore.Ping}, log)

	// The verifier does not block on the key server: if Keycloak is down at start, sockets are told to retry
	// (close code 1013) until the keys arrive.
	verifier, err := auth.NewVerifier(ctx, auth.Options{
		JWKSURL: cfg.KeycloakJWKSURL, Issuer: cfg.KeycloakIssuer, Audience: cfg.KeycloakAudience, Logger: log,
	})
	if err != nil {
		return err
	}
	connections := hub.New(cfg.MaxConnectionsPerUser)
	wsHandler := ws.New(ws.Options{
		Verifier: verifier, Hub: connections, Logger: log, AllowedOrigins: cfg.AllowedOrigins, Presence: presenceStore,
	})
	srv.Handle("GET /ws", wsHandler)
	// Close the sockets with 1001 before the HTTP server stops, since Shutdown does not wait for hijacked connections.
	srv.OnShutdown(func(ctx context.Context) { _ = wsHandler.Shutdown(ctx) })

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		consumer.Run(ctx)
	}()

	err = srv.Run(ctx, cfg.ShutdownTimeout)
	stop() // if the server failed on its own, stop the consumer too
	wg.Wait()
	if err != nil {
		return fmt.Errorf("run: %w", err)
	}
	log.Info("gateway stopped")
	return nil
}

// logEvent is a placeholder handler. It logs who an event is for, never the payload: message text and names
// do not belong in logs.
func logEvent(log *slog.Logger) amqp.Handler {
	return func(_ context.Context, e events.Event) {
		log.Info("event received", "event_id", e.ID, "type", e.Type, "recipients", len(e.Recipients), "bytes", len(e.Data))
	}
}
