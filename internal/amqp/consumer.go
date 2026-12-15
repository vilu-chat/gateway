// Package amqp consumes the events published to RabbitMQ and survives the broker going away.
//
// Every gateway instance owns one exclusive, auto-delete queue bound to the events that clients care about, so
// every instance sees every event (any instance may hold the recipient's socket). The queue dies with its
// connection, so events published while an instance is disconnected are not replayed: clients catch up over
// REST after they reconnect (see frontend-realtime-guide.md).
package amqp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	amqp091 "github.com/rabbitmq/amqp091-go"

	"github.com/vilu-chat/gateway/internal/events"
)

// Exchange is the topic exchange every service publishes to; the event type is the routing key.
const Exchange = "chat.events"

// Bindings are the routing keys the gateway forwards. user.deleted is not here: it is not for clients.
var Bindings = []string{"message.created", "conversation.*", "attachment.deleted", "relation.*"}

const (
	defaultPrefetch = 256
	heartbeat       = 10 * time.Second
	dialTimeout     = 10 * time.Second
	// A session that stayed up this long counts as healthy: the next failure starts the backoff over.
	stableAfter = 10 * time.Second
)

// Handler receives each valid event. It must return quickly: events are handled one at a time.
type Handler func(ctx context.Context, event events.Event)

// Options configures a Consumer.
type Options struct {
	URL     string
	Handler Handler
	Logger  *slog.Logger

	Prefetch    int           // default 256
	BackoffBase time.Duration // default 1s
	BackoffMax  time.Duration // default 30s

	// ConnectionName is shown in the RabbitMQ management UI. Default "gateway".
	ConnectionName string
}

// Stats are counters since the consumer was created.
type Stats struct {
	Sessions uint64 // successful connects
	Received uint64 // messages taken from the queue
	Handled  uint64 // valid events handed to the Handler
	Dropped  uint64 // messages that were malformed, of an unsupported version, or whose handler panicked
}

// Consumer keeps one subscription to the events alive.
type Consumer struct {
	opts      Options
	log       *slog.Logger
	host      string
	connected atomic.Bool
	sessions  atomic.Uint64
	received  atomic.Uint64
	handled   atomic.Uint64
	dropped   atomic.Uint64
}

// New validates the options. It does not connect.
func New(opts Options) (*Consumer, error) {
	if opts.Handler == nil {
		return nil, errors.New("amqp: a Handler is required")
	}
	if _, err := amqp091.ParseURI(opts.URL); err != nil {
		return nil, fmt.Errorf("amqp: invalid RabbitMQ URL: %w", err)
	}
	if opts.Prefetch <= 0 {
		opts.Prefetch = defaultPrefetch
	}
	if opts.BackoffBase <= 0 {
		opts.BackoffBase = time.Second
	}
	if opts.BackoffMax <= 0 {
		opts.BackoffMax = 30 * time.Second
	}
	if opts.ConnectionName == "" {
		opts.ConnectionName = "gateway"
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "gateway"
	}
	return &Consumer{opts: opts, log: opts.Logger.With("component", "amqp"), host: host}, nil
}

// Connected reports whether a subscription is active right now. It is not part of /readyz on purpose: when
// RabbitMQ is down the gateway keeps its sockets open and resumes the moment the broker returns.
func (c *Consumer) Connected() bool { return c.connected.Load() }

// Stats returns the counters.
func (c *Consumer) Stats() Stats {
	return Stats{
		Sessions: c.sessions.Load(),
		Received: c.received.Load(),
		Handled:  c.handled.Load(),
		Dropped:  c.dropped.Load(),
	}
}

// Run consumes until ctx is cancelled, reconnecting with backoff whenever the broker is unavailable.
func (c *Consumer) Run(ctx context.Context) {
	attempt := 0
	for ctx.Err() == nil {
		uptime, err := c.session(ctx)
		if ctx.Err() != nil {
			break
		}
		if uptime >= stableAfter {
			attempt = 0
		}
		delay := Backoff(attempt, c.opts.BackoffBase, c.opts.BackoffMax, rand.Float64)
		attempt++
		c.log.Warn("RabbitMQ is unavailable, will retry", "error", err, "retry_in", delay.String())
		select {
		case <-ctx.Done():
		case <-time.After(delay):
		}
	}
	s := c.Stats()
	c.log.Info("consumer stopped", "sessions", s.Sessions, "received", s.Received, "handled", s.Handled, "dropped", s.Dropped)
}

// session connects, declares everything and consumes until the connection is lost or ctx is cancelled.
// It returns how long the subscription was active (zero if it never got that far) and why it ended.
func (c *Consumer) session(ctx context.Context) (time.Duration, error) {
	conn, err := amqp091.DialConfig(c.opts.URL, amqp091.Config{
		Heartbeat:  heartbeat,
		Dial:       amqp091.DefaultDial(dialTimeout),
		Properties: amqp091.Table{"connection_name": c.opts.ConnectionName},
	})
	if err != nil {
		return 0, fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()
	closed := conn.NotifyClose(make(chan *amqp091.Error, 1))

	ch, err := conn.Channel()
	if err != nil {
		return 0, fmt.Errorf("channel: %w", err)
	}
	if err := ch.Qos(c.opts.Prefetch, 0, false); err != nil {
		return 0, fmt.Errorf("qos: %w", err)
	}
	// The same arguments as the services that publish; different ones make the broker refuse the declaration.
	if err := ch.ExchangeDeclare(Exchange, "topic", true, false, false, false, nil); err != nil {
		return 0, fmt.Errorf("declare exchange: %w", err)
	}
	// A new name every session: after a connection that died silently, the broker may still hold the old
	// exclusive queue for a while, and declaring the same name again would be refused.
	queue := fmt.Sprintf("gateway.%s.%s", c.host, uuid.NewString()[:8])
	if _, err := ch.QueueDeclare(queue, false, true, true, false, nil); err != nil {
		return 0, fmt.Errorf("declare queue: %w", err)
	}
	for _, key := range Bindings {
		if err := ch.QueueBind(queue, key, Exchange, false, nil); err != nil {
			return 0, fmt.Errorf("bind %s: %w", key, err)
		}
	}
	deliveries, err := ch.Consume(queue, "", false, true, false, false, nil)
	if err != nil {
		return 0, fmt.Errorf("consume: %w", err)
	}

	startedAt := time.Now()
	c.sessions.Add(1)
	c.connected.Store(true)
	c.log.Info("subscribed to events", "queue", queue, "bindings", Bindings)
	defer c.connected.Store(false)

	for {
		select {
		case <-ctx.Done():
			return time.Since(startedAt), nil
		case closeErr := <-closed:
			if closeErr == nil {
				return time.Since(startedAt), errors.New("connection closed")
			}
			return time.Since(startedAt), closeErr
		case d, ok := <-deliveries:
			if !ok {
				return time.Since(startedAt), errors.New("the broker cancelled the subscription")
			}
			if err := c.handle(ctx, d); err != nil {
				return time.Since(startedAt), err
			}
		}
	}
}

// handle always acknowledges. These events are only worth something right now and there is no dead-letter
// queue, so a message that cannot be used is dropped and counted, never requeued: that would loop forever.
func (c *Consumer) handle(ctx context.Context, d amqp091.Delivery) error {
	c.received.Add(1)
	event, err := events.Parse(d.Body)
	if err != nil {
		c.dropped.Add(1)
		c.log.Warn("dropped an event", "reason", err, "routing_key", d.RoutingKey, "message_id", d.MessageId)
	} else if c.dispatch(ctx, event) {
		c.handled.Add(1)
	}
	if err := d.Ack(false); err != nil {
		return fmt.Errorf("ack: %w", err)
	}
	return nil
}

// dispatch calls the Handler and turns a panic into a dropped event, so one bad event cannot take the
// consumer (and with it every client's realtime updates) down.
func (c *Consumer) dispatch(ctx context.Context, event events.Event) (ok bool) {
	defer func() {
		if r := recover(); r != nil {
			c.dropped.Add(1)
			c.log.Error("event handler panicked", "panic", fmt.Sprint(r), "event_id", event.ID, "type", event.Type)
			ok = false
		}
	}()
	c.opts.Handler(ctx, event)
	return true
}
