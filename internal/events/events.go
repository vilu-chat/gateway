// Package events reads the envelope that every service publishes to RabbitMQ (docs/events.md in the
// user-service and message-service repositories).
package events

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// SupportedVersion is the only payload version that is forwarded. Clients ignore event types they do not
// know but not payload versions, so a changed payload must not reach them without a new app version.
const SupportedVersion = 1

// Errors returned by Parse. They are all permanent: the same message will never parse.
var (
	ErrMalformed          = errors.New("malformed event")
	ErrUnsupportedVersion = errors.New("unsupported event version")
	ErrNoRecipients       = errors.New("event has no recipients")
)

// Event is one event for the users in Recipients. Data is the payload, kept exactly as received: the gateway
// never looks inside it, so a new event type needs no gateway change.
type Event struct {
	ID         uuid.UUID
	Type       string
	Version    int
	OccurredAt time.Time
	Recipients []uuid.UUID
	Data       json.RawMessage
}

type envelope struct {
	ID         uuid.UUID       `json:"id"`
	Type       string          `json:"type"`
	Version    *int            `json:"version"`
	OccurredAt time.Time       `json:"occurred_at"`
	Data       json.RawMessage `json:"data"`
}

// Parse reads one message body. Recipients come from data.recipient_user_ids, without duplicates and in order.
func Parse(body []byte) (Event, error) {
	var env envelope
	if err := json.Unmarshal(body, &env); err != nil {
		return Event{}, fmt.Errorf("%w: %v", ErrMalformed, err)
	}
	switch {
	case env.ID == uuid.Nil:
		return Event{}, fmt.Errorf("%w: missing id", ErrMalformed)
	case env.Type == "":
		return Event{}, fmt.Errorf("%w: missing type", ErrMalformed)
	case env.Version == nil:
		return Event{}, fmt.Errorf("%w: missing version", ErrMalformed)
	case env.OccurredAt.IsZero():
		return Event{}, fmt.Errorf("%w: missing occurred_at", ErrMalformed)
	case len(env.Data) == 0 || env.Data[0] != '{':
		return Event{}, fmt.Errorf("%w: data is not an object", ErrMalformed)
	}
	if *env.Version != SupportedVersion {
		return Event{}, fmt.Errorf("%w: %s version %d", ErrUnsupportedVersion, env.Type, *env.Version)
	}

	var data struct {
		Recipients []uuid.UUID `json:"recipient_user_ids"`
	}
	if err := json.Unmarshal(env.Data, &data); err != nil {
		return Event{}, fmt.Errorf("%w: recipient_user_ids: %v", ErrMalformed, err)
	}
	recipients := unique(data.Recipients)
	if len(recipients) == 0 {
		return Event{}, fmt.Errorf("%w: %s", ErrNoRecipients, env.Type)
	}
	return Event{
		ID:         env.ID,
		Type:       env.Type,
		Version:    *env.Version,
		OccurredAt: env.OccurredAt.UTC(),
		Recipients: recipients,
		Data:       env.Data,
	}, nil
}

func unique(ids []uuid.UUID) []uuid.UUID {
	seen := make(map[uuid.UUID]struct{}, len(ids))
	out := make([]uuid.UUID, 0, len(ids))
	for _, id := range ids {
		if id == uuid.Nil {
			continue
		}
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			out = append(out, id)
		}
	}
	return out
}
