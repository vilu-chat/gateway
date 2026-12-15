package deliver_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/vilu-chat/gateway/internal/deliver"
	"github.com/vilu-chat/gateway/internal/events"
	"github.com/vilu-chat/gateway/internal/hub"
)

func TestEventsReachOnlyTheirRecipients(t *testing.T) {
	anna, bob, carol := uuid.New(), uuid.New(), uuid.New()
	h := hub.New(5)
	connect := func(u uuid.UUID) *hub.Conn {
		c := hub.NewConn(u, uuid.New(), 8, func(int, string) {})
		if err := h.Add(c); err != nil {
			t.Fatal(err)
		}
		return c
	}
	a1, a2, b, c := connect(anna), connect(anna), connect(bob), connect(carol)

	var logs strings.Builder
	handle := deliver.Handler(h, slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	id := uuid.New()
	secret := "the message text"
	handle(context.Background(), events.Event{
		ID: id, Type: "message.created", Version: 1, Recipients: []uuid.UUID{anna, bob},
		Data: json.RawMessage(`{"message":{"body":"` + secret + `"},"recipient_user_ids":["x"]}`),
	})

	for name, conn := range map[string]*hub.Conn{"anna 1": a1, "anna 2": a2, "bob": b} {
		select {
		case raw := <-conn.Frames():
			var f struct {
				Type    string          `json:"type"`
				EventID string          `json:"event_id"`
				Data    json.RawMessage `json:"data"`
			}
			if err := json.Unmarshal(raw, &f); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if f.Type != "message.created" || f.EventID != id.String() || !strings.Contains(string(f.Data), secret) {
				t.Fatalf("%s: frame = %s", name, raw)
			}
		default:
			t.Fatalf("%s got nothing", name)
		}
	}
	select {
	case raw := <-c.Frames():
		t.Fatalf("carol is not a recipient but got %s", raw)
	default:
	}
	if strings.Contains(logs.String(), secret) {
		t.Fatal("the message text was logged")
	}
}

func TestAnEventForNobodyConnectedIsHarmless(t *testing.T) {
	handle := deliver.Handler(hub.New(5), slog.New(slog.NewTextHandler(io.Discard, nil)))
	handle(context.Background(), events.Event{ID: uuid.New(), Type: "x", Recipients: []uuid.UUID{uuid.New()}, Data: json.RawMessage(`{}`)})
}
