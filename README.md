# gateway

Holds the WebSocket connections of logged-in users and forwards events from RabbitMQ to them in real time. It also
records who is online in Redis, which the notification service uses to decide who needs a push. No database.

The design is `notifications-spec.md` in the main repository (`vilu-chat`); the frontend side is
`frontend-realtime-guide.md` there.

## Status

Steps 1.1 and 1.2 of the build order. It serves `/healthz` and `/readyz`, stops cleanly on SIGTERM and consumes
events from RabbitMQ, reconnecting by itself. The events are only logged for now (type, id, number of recipients,
never the payload). Authentication, the hub, Redis presence and `/ws` are still to come.

## Events

Every instance declares its own exclusive, auto-delete queue (`gateway.<host>.<random>`) on the `chat.events` topic
exchange, bound to `message.created`, `conversation.*`, `attachment.deleted` and `relation.*`, so each instance sees
every event. The queue dies with the connection and is declared again, under a new name, after every reconnect.

- **Not durable.** Events published while an instance is disconnected are lost to its sockets. Clients catch up over
  REST after they reconnect.
- **Always acknowledged.** A message that is malformed, has no `recipient_user_ids` or has a `version` other than 1 is
  logged, counted and dropped; nothing is requeued or dead-lettered, because these events are only worth something
  right now.
- **Reconnecting.** A lost connection is retried with exponential backoff (1 s doubling to 30 s, minus up to 50 percent
  random jitter). A subscription that stayed up for 10 seconds resets the backoff. Sockets stay open meanwhile.
- **Not in `/readyz`.** RabbitMQ being down does not make the gateway unready: that would also stop new connections
  and make clients wait longer after the broker returns.
- The payload is passed on untouched. Which users an event is for comes only from `data.recipient_user_ids`.

## Run

Needs Go 1.27.

```bash
go test ./...                 # unit tests; the RabbitMQ tests are skipped
RABBITMQ_URL=amqp://vilu_chat:<password>@localhost:5672/ REDIS_URL=redis://localhost:6379/0 \
KEYCLOAK_ISSUER=http://localhost:8081/realms/chat \
KEYCLOAK_JWKS_URL=http://localhost:8081/realms/chat/protocol/openid-connect/certs \
KEYCLOAK_AUDIENCE=chat-api go run ./cmd/gateway
```

The RabbitMQ tests need the compose broker and a virtual host whose name ends in `_test`. Create it once, from
`vilu-chat/`, then run them (they also use the management API on port 15672 to close a connection):

```bash
docker compose up -d --wait rabbitmq
docker compose exec rabbitmq rabbitmqctl add_vhost gateway_test
docker compose exec rabbitmq rabbitmqctl set_permissions -p gateway_test vilu_chat '.*' '.*' '.*'
TEST_RABBITMQ_URL=amqp://vilu_chat:<password>@localhost:5672/gateway_test go test -race ./...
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
