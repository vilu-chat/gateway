package amqp

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp091 "github.com/rabbitmq/amqp091-go"

	"github.com/vilu-chat/gateway/internal/events"
)

// These tests need a RabbitMQ with the management plugin (the compose one). They are skipped unless
// TEST_RABBITMQ_URL is set, and it must point at a virtual host whose name ends in _test, for example
// amqp://vilu_chat:<password>@localhost:5672/gateway_test.

var anna = uuid.MustParse("0b1f6a4e-5c1d-4e8a-9a57-3f2d8c1a0001")

func testURL(t *testing.T) string {
	t.Helper()
	raw := os.Getenv("TEST_RABBITMQ_URL")
	if raw == "" {
		t.Skip("TEST_RABBITMQ_URL is not set")
	}
	if !strings.HasSuffix(raw, "_test") {
		t.Fatal("TEST_RABBITMQ_URL must point at a virtual host whose name ends in _test")
	}
	return raw
}

type running struct {
	consumer *Consumer
	name     string
	got      chan events.Event
}

// start runs a consumer with fast backoff until the test ends and waits for its first subscription.
func start(t *testing.T) *running {
	t.Helper()
	r := &running{name: "gateway-test-" + uuid.NewString(), got: make(chan events.Event, 32)}
	consumer, err := New(Options{
		URL:            testURL(t),
		Handler:        func(_ context.Context, e events.Event) { r.got <- e },
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
		BackoffBase:    20 * time.Millisecond,
		BackoffMax:     100 * time.Millisecond,
		ConnectionName: r.name,
	})
	if err != nil {
		t.Fatal(err)
	}
	r.consumer = consumer

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); consumer.Run(ctx) }()
	t.Cleanup(func() { cancel(); wg.Wait() })

	waitFor(t, "the first subscription", func() bool { return consumer.Stats().Sessions >= 1 && consumer.Connected() })
	return r
}

func waitFor(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func (r *running) expect(t *testing.T, id uuid.UUID) events.Event {
	t.Helper()
	select {
	case e := <-r.got:
		if e.ID != id {
			t.Fatalf("got event %s (%s), want %s", e.ID, e.Type, id)
		}
		return e
	case <-time.After(5 * time.Second):
		t.Fatalf("no event %s within 5s", id)
	}
	return events.Event{}
}

func (r *running) expectNothing(t *testing.T) {
	t.Helper()
	select {
	case e := <-r.got:
		t.Fatalf("unexpected event %s (%s)", e.ID, e.Type)
	case <-time.After(300 * time.Millisecond):
	}
}

func envelope(id uuid.UUID, typ string, recipients ...uuid.UUID) []byte {
	b, _ := json.Marshal(map[string]any{
		"id": id, "type": typ, "version": 1, "occurred_at": "2026-12-15T10:15:00+00:00",
		"data": map[string]any{"recipient_user_ids": recipients, "note": "kept as is"},
	})
	return b
}

// publish sends a body to the exchange with the given routing key, from a separate connection.
func publish(t *testing.T, key string, body []byte) {
	t.Helper()
	conn, err := amqp091.Dial(testURL(t))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if err := ch.ExchangeDeclare(Exchange, "topic", true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := ch.PublishWithContext(context.Background(), Exchange, key, false, false,
		amqp091.Publishing{ContentType: "application/json", Body: body}); err != nil {
		t.Fatal(err)
	}
}

// killConnection closes the named connection from the broker's side, like a network failure would.
func killConnection(t *testing.T, name string) {
	t.Helper()
	u, err := url.Parse(testURL(t))
	if err != nil {
		t.Fatal(err)
	}
	api := func(method, path string) (*http.Response, error) {
		req, _ := http.NewRequest(method, "http://"+u.Hostname()+":15672"+path, nil)
		password, _ := u.User.Password()
		req.SetBasicAuth(u.User.Username(), password)
		return http.DefaultClient.Do(req)
	}
	// The management API lists a connection only after its next statistics sample (a few seconds), so poll.
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := api(http.MethodGet, "/api/connections")
		if err != nil {
			t.Skipf("the RabbitMQ management API is not reachable: %v", err)
		}
		var connections []struct {
			Name             string `json:"name"`
			UserProvidedName string `json:"user_provided_name"`
		}
		err = json.NewDecoder(resp.Body).Decode(&connections)
		resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range connections {
			if c.UserProvidedName == name {
				del, err := api(http.MethodDelete, "/api/connections/"+url.PathEscape(c.Name))
				if err != nil {
					t.Fatal(err)
				}
				del.Body.Close()
				return
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	t.Fatalf("no connection named %q in the broker", name)
}

func TestDeliversOnlyTheEventsItIsBoundTo(t *testing.T) {
	r := start(t)

	// Not for clients, or not an event the gateway forwards.
	publish(t, "user.deleted", envelope(uuid.New(), "user.deleted", anna))
	publish(t, "message.updated", envelope(uuid.New(), "message.updated", anna))
	publish(t, "user.updated", envelope(uuid.New(), "user.updated", anna))
	r.expectNothing(t)

	for _, typ := range []string{"message.created", "conversation.created", "conversation.member_added",
		"attachment.deleted", "relation.requested", "relation.accepted"} {
		id := uuid.New()
		publish(t, typ, envelope(id, typ, anna))
		e := r.expect(t, id)
		if e.Type != typ || len(e.Recipients) != 1 || e.Recipients[0] != anna {
			t.Fatalf("%s: unexpected event %+v", typ, e)
		}
		if !strings.Contains(string(e.Data), "kept as is") {
			t.Fatalf("%s: the payload was not passed on: %s", typ, e.Data)
		}
	}
}

func TestEveryInstanceGetsEveryEventOnce(t *testing.T) {
	a, b := start(t), start(t)
	ids := []uuid.UUID{uuid.New(), uuid.New(), uuid.New()}
	for _, id := range ids {
		publish(t, "message.created", envelope(id, "message.created", anna))
	}
	for _, id := range ids {
		a.expect(t, id)
		b.expect(t, id)
	}
	a.expectNothing(t)
	b.expectNothing(t)
}

func TestBadMessagesAreDroppedAndDoNotBlockTheNextOne(t *testing.T) {
	r := start(t)
	good := uuid.New()

	publish(t, "message.created", []byte("not json"))
	publish(t, "message.created", []byte(`{"id":"`+uuid.NewString()+`","type":"message.created","version":2,"occurred_at":"2026-12-15T10:15:00Z","data":{"recipient_user_ids":["`+anna.String()+`"]}}`))
	publish(t, "message.created", envelope(uuid.New(), "message.created")) // nobody to deliver to
	publish(t, "message.created", envelope(good, "message.created", anna))

	r.expect(t, good)
	s := r.consumer.Stats()
	if s.Received != 4 || s.Handled != 1 || s.Dropped != 3 {
		t.Fatalf("stats = %+v, want 4 received, 1 handled, 3 dropped", s)
	}
}

func TestReconnectsAfterTheBrokerClosesTheConnection(t *testing.T) {
	r := start(t)
	first := uuid.New()
	publish(t, "message.created", envelope(first, "message.created", anna))
	r.expect(t, first)

	killConnection(t, r.name)
	waitFor(t, "a second subscription", func() bool { return r.consumer.Stats().Sessions >= 2 && r.consumer.Connected() })

	second := uuid.New()
	publish(t, "message.created", envelope(second, "message.created", anna))
	r.expect(t, second)
}

func TestKeepsRetryingWhileTheBrokerIsUnreachable(t *testing.T) {
	testURL(t) // only to skip when there is no broker
	consumer, err := New(Options{
		URL:         "amqp://guest:guest@127.0.0.1:1/", // nothing listens on port 1
		Handler:     func(context.Context, events.Event) {},
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		BackoffBase: 10 * time.Millisecond,
		BackoffMax:  20 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { consumer.Run(ctx); close(done) }()

	time.Sleep(200 * time.Millisecond)
	if consumer.Connected() {
		t.Fatal("connected to nothing")
	}
	select {
	case <-done:
		t.Fatal("Run gave up")
	default:
	}
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not stop after cancel")
	}
}

func TestNewRejectsBadOptions(t *testing.T) {
	handler := func(context.Context, events.Event) {}
	for name, opts := range map[string]Options{
		"no handler": {URL: "amqp://localhost/"},
		"bad url":    {URL: "http://localhost/", Handler: handler},
		"empty url":  {Handler: handler},
	} {
		if _, err := New(opts); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}
