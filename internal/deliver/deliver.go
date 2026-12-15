// Package deliver turns broker events into WebSocket frames.
package deliver

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/google/uuid"

	"github.com/vilu-chat/gateway/internal/events"
)

// Sender queues a frame on every local connection of a user and says how many took it.
type Sender interface {
	SendToUser(userID uuid.UUID, frame []byte) int
}

// frame is what a client receives. Data is the event's data exactly as published: the gateway does not look
// inside it, so a new event type needs no change here.
type frame struct {
	Type    string          `json:"type"`
	EventID uuid.UUID       `json:"event_id"`
	Data    json.RawMessage `json:"data"`
}

// Handler sends each event to the local connections of its recipients.
//
// Every gateway instance receives every event, and each one only knows its own sockets, so an event reaches a
// device exactly once however many instances run. The broker is at-least-once, so a redelivered event can
// produce a second frame; clients drop repeats by event_id.
//
// Only counts are logged. Message text and names are in Data and must never reach the logs.
func Handler(s Sender, log *slog.Logger) func(ctx context.Context, e events.Event) {
	return func(_ context.Context, e events.Event) {
		payload, err := json.Marshal(frame{Type: e.Type, EventID: e.ID, Data: e.Data})
		if err != nil {
			log.Error("could not build a frame", "event_id", e.ID, "type", e.Type, "error", err)
			return
		}
		sockets := 0
		for _, user := range e.Recipients {
			sockets += s.SendToUser(user, payload)
		}
		log.Debug("event delivered", "event_id", e.ID, "type", e.Type, "recipients", len(e.Recipients), "sockets", sockets)
	}
}
