package config

import (
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"
)

func env(values map[string]string) Lookup {
	return func(key string) (string, bool) {
		v, ok := values[key]
		return v, ok
	}
}

func required() map[string]string {
	return map[string]string{
		"RABBITMQ_URL":      "amqp://u:p@rabbitmq:5672/",
		"REDIS_URL":         "redis://redis:6379/0",
		"KEYCLOAK_ISSUER":   "http://localhost:8081/realms/chat",
		"KEYCLOAK_JWKS_URL": "http://auth-stub:8081/realms/chat/protocol/openid-connect/certs",
		"KEYCLOAK_AUDIENCE": "chat-api",
	}
}

func with(extra map[string]string) map[string]string {
	values := required()
	for k, v := range extra {
		values[k] = v
	}
	return values
}

func TestLoadDefaults(t *testing.T) {
	cfg, err := Load(env(required()))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Port != "8003" || cfg.MaxConnectionsPerUser != 10 || cfg.ShutdownTimeout != 15*time.Second ||
		cfg.LogLevel != slog.LevelInfo || len(cfg.AllowedOrigins) != 0 {
		t.Fatalf("unexpected defaults: %+v", cfg)
	}
}

func TestLoadOverrides(t *testing.T) {
	cfg, err := Load(env(with(map[string]string{
		"PORT":                     "9000",
		"ALLOWED_ORIGINS":          " http://localhost:8080 , https://app.example.com,, ",
		"MAX_CONNECTIONS_PER_USER": "3",
		"SHUTDOWN_TIMEOUT_SECONDS": "5",
		"LOG_LEVEL":                "debug",
	})))
	if err != nil {
		t.Fatal(err)
	}
	wantOrigins := []string{"http://localhost:8080", "https://app.example.com"}
	if cfg.Port != "9000" || cfg.MaxConnectionsPerUser != 3 || cfg.ShutdownTimeout != 5*time.Second ||
		cfg.LogLevel != slog.LevelDebug || !reflect.DeepEqual(cfg.AllowedOrigins, wantOrigins) {
		t.Fatalf("unexpected config: %+v", cfg)
	}
}

func TestLoadReportsEveryProblem(t *testing.T) {
	_, err := Load(env(map[string]string{"PORT": "99999", "MAX_CONNECTIONS_PER_USER": "0", "LOG_LEVEL": "loud"}))
	if err == nil {
		t.Fatal("expected an error")
	}
	for _, want := range []string{
		"RABBITMQ_URL is required", "REDIS_URL is required", "KEYCLOAK_ISSUER is required",
		"KEYCLOAK_JWKS_URL is required", "KEYCLOAK_AUDIENCE is required",
		"PORT must be", "MAX_CONNECTIONS_PER_USER must be", "LOG_LEVEL must be",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %q", err, want)
		}
	}
}

func TestLoadTreatsBlankAsUnset(t *testing.T) {
	values := required()
	values["RABBITMQ_URL"] = "   "
	if _, err := Load(env(values)); err == nil || !strings.Contains(err.Error(), "RABBITMQ_URL is required") {
		t.Fatalf("expected RABBITMQ_URL to be required, got %v", err)
	}
}
