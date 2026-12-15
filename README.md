# gateway

Holds the WebSocket connections of logged-in users and forwards events from RabbitMQ to them in real time. It also
records who is online in Redis, which the notification service uses to decide who needs a push. No database.

The design is `notifications-spec.md` in the main repository (`vilu-chat`); the frontend side is
`frontend-realtime-guide.md` there.

## Status

Steps 1.1 to 1.4 of the build order: `/ws` with auth, hub, pings and re-auth, Redis presence and readiness check, delivery of broker events to sockets, and acks. It serves `/healthz` and `/readyz`, stops cleanly on SIGTERM and consumes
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
| `ALLOWED_ORIGINS` | empty | Comma-separated exact browser origins allowed to open a WebSocket. A request that has an `Origin` header must match one of these (empty means no browser is accepted); a request with no `Origin` header (not a browser) is allowed, because the token in the first frame is what authenticates it |
| `PORT` | `8003` | |
| `MAX_CONNECTIONS_PER_USER` | `10` | |
| `SHUTDOWN_TIMEOUT_SECONDS` | `15` | |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error`. Logs are JSON on stdout |

## Endpoints

| Path | Meaning |
| --- | --- |
| `GET /healthz` | Liveness: the process is serving. Checks no dependency, so an outage of Redis or RabbitMQ never restarts the gateway and drops every socket |
| `GET /readyz` | Readiness: every registered dependency answers (Redis). RabbitMQ is deliberately not included |
| `GET /ws` | WebSocket. The first frame must be `{"type":"auth","data":{"token":"<jwt>","device_id":"<uuid>"}}` within 5 seconds. Later `auth` frames refresh the token (same user and device only), and `ack` frames confirm an event. See `frontend-realtime-guide.md` in the main repo |

### Close codes

| Code | Meaning |
| --- | --- |
| 1001 | The gateway is shutting down |
| 1008 | The client was too slow to read its frames (send buffer of 64 full) |
| 1009 | A frame larger than 4 KB was sent |
| 1013 | The signing keys are unavailable, so the token could not be checked. Not the client's fault |
| 4401 | No valid `auth` frame in time, a bad refresh, or the token expired (30 s grace after `exp`) |
| 4429 | More than `MAX_CONNECTIONS_PER_USER` open sockets for this user |

A browser request with a disallowed `Origin` is refused with HTTP 403 before the upgrade. Pings go out every 30 s and a client that does not answer within 10 s is dropped.

## Presence

While a socket is open the gateway keeps `presence:{user_id}` in Redis: a sorted set whose members are `{device_id}:{conn_id}` and whose score is the unix time the entry stops counting (now + 90 s). The entry is written on connect, renewed after every answered ping (30 s), and removed on disconnect. The key itself expires after 120 s. A reader counts only members with a score in the future, so a crashed gateway's entries fade within 90 s.

Presence is best effort. If Redis is down the sockets are untouched, writes are skipped for 5 s at a time (so a connect never waits on Redis), one warning is logged per 30 s, and `/readyz` answers 503 so a new socket is not routed to this instance. `/healthz` stays 200, so the pod is not restarted.

## Delivery and acks

Every instance has its own queue bound to all client-facing events and receives every event. For each recipient in `data.recipient_user_ids` it queues a frame `{"type","event_id","data"}` on that user's connections *on this instance*, so a device gets an event once however many instances run. Redelivery by the broker can repeat a frame; clients drop repeats by `event_id`. `data` is forwarded untouched and only counts are logged, never content.

An `ack` frame adds the device to the Redis set `ack:{event_id}:{user_id}` (60 s TTL). The notification service reads it to skip pushes for users who saw the event.
