# gateway

Holds the WebSocket connections of logged-in users and forwards events from RabbitMQ to them in real time. It also
records who is online in Redis, which the notification service uses to decide who needs a push. No database.

The design is `notifications-spec.md` in the main repository (`vilu-chat`); the frontend side is
`frontend-realtime-guide.md` there.

## Status

Step 1.1 of the build order: skeleton only. It starts, serves `/healthz` and `/readyz`, and stops cleanly on
SIGTERM. The RabbitMQ consumer, authentication, the hub and `/ws` are still to come.

## Run

Needs Go 1.27.

```bash
go test ./...
RABBITMQ_URL=amqp://vilu_chat:<password>@localhost:5672/ REDIS_URL=redis://localhost:6379/0 \
KEYCLOAK_ISSUER=http://localhost:8081/realms/chat \
KEYCLOAK_JWKS_URL=http://localhost:8081/realms/chat/protocol/openid-connect/certs \
KEYCLOAK_AUDIENCE=chat-api go run ./cmd/gateway
```

In compose (from `vilu-chat/`): `docker compose up -d --build gateway`. It listens on port 8003.

## Configuration (environment variables)

| Variable | Default | Meaning |
| --- | --- | --- |
| `RABBITMQ_URL` | required | AMQP URL, with the password |
| `REDIS_URL` | required | For example `redis://redis:6379/0` |
| `KEYCLOAK_ISSUER` | required | Expected `iss` of the tokens |
| `KEYCLOAK_JWKS_URL` | required | Where the signing keys are fetched |
| `KEYCLOAK_AUDIENCE` | required | Expected `aud`, `chat-api` |
| `ALLOWED_ORIGINS` | empty | Comma-separated exact browser origins allowed to open a WebSocket. Empty accepts none |
| `PORT` | `8003` | |
| `MAX_CONNECTIONS_PER_USER` | `10` | |
| `SHUTDOWN_TIMEOUT_SECONDS` | `15` | |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error`. Logs are JSON on stdout |

## Endpoints

| Path | Meaning |
| --- | --- |
| `GET /healthz` | Liveness: the process is serving. Checks no dependency, so an outage of Redis or RabbitMQ never restarts the gateway and drops every socket |
| `GET /readyz` | Readiness: every registered dependency answers (none yet) |
