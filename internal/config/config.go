// Package config reads the gateway's settings from environment variables.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"
)

// Config holds every setting. Secrets (the Redis and RabbitMQ passwords) are inside the URLs.
type Config struct {
	Port string // HTTP listen port, default 8003

	RabbitMQURL string
	RedisURL    string

	KeycloakIssuer   string
	KeycloakJWKSURL  string
	KeycloakAudience string

	// AllowedOrigins are the exact browser origins that may open a WebSocket. WebSockets are not covered
	// by CORS, so the gateway checks the Origin header itself. Empty means no origin is accepted.
	AllowedOrigins []string

	MaxConnectionsPerUser int
	ShutdownTimeout       time.Duration
	LogLevel              slog.Level
}

// Lookup reports the value of an environment variable; os.LookupEnv fits.
type Lookup func(key string) (string, bool)

// Load reads and validates the settings. It reports every problem at once.
func Load(lookup Lookup) (Config, error) {
	var problems []string
	get := func(key, fallback string) string {
		if v, ok := lookup(key); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
		return fallback
	}
	required := func(key string) string {
		v := get(key, "")
		if v == "" {
			problems = append(problems, key+" is required")
		}
		return v
	}
	integer := func(key string, fallback, min int) int {
		raw := get(key, "")
		if raw == "" {
			return fallback
		}
		n, err := strconv.Atoi(raw)
		if err != nil || n < min {
			problems = append(problems, fmt.Sprintf("%s must be an integer of at least %d", key, min))
			return fallback
		}
		return n
	}
	seconds := func(key string, fallback int) time.Duration {
		return time.Duration(integer(key, fallback, 1)) * time.Second
	}

	cfg := Config{
		Port:                  get("PORT", "8003"),
		RabbitMQURL:           required("RABBITMQ_URL"),
		RedisURL:              required("REDIS_URL"),
		KeycloakIssuer:        required("KEYCLOAK_ISSUER"),
		KeycloakJWKSURL:       required("KEYCLOAK_JWKS_URL"),
		KeycloakAudience:      required("KEYCLOAK_AUDIENCE"),
		AllowedOrigins:        splitList(get("ALLOWED_ORIGINS", "")),
		MaxConnectionsPerUser: integer("MAX_CONNECTIONS_PER_USER", 10, 1),
		ShutdownTimeout:       seconds("SHUTDOWN_TIMEOUT_SECONDS", 15),
	}

	if port, err := strconv.Atoi(cfg.Port); err != nil || port < 1 || port > 65535 {
		problems = append(problems, "PORT must be a number from 1 to 65535")
	}
	if err := cfg.LogLevel.UnmarshalText([]byte(get("LOG_LEVEL", "info"))); err != nil {
		problems = append(problems, "LOG_LEVEL must be debug, info, warn or error")
	}

	if len(problems) > 0 {
		return Config{}, errors.New("invalid configuration: " + strings.Join(problems, "; "))
	}
	return cfg, nil
}

func splitList(value string) []string {
	var out []string
	for _, part := range strings.Split(value, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}
