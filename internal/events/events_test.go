package events

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

const (
	anna = "0b1f6a4e-5c1d-4e8a-9a57-3f2d8c1a0001"
	bob  = "0b1f6a4e-5c1d-4e8a-9a57-3f2d8c1a0002"
)

func body(overrides ...string) string {
	fields := map[string]string{
		"id":          `"6f1c2b0e-3a4d-4f5e-8b7a-9c0d1e2f3a4b"`,
		"type":        `"message.created"`,
		"version":     `1`,
		"occurred_at": `"2026-12-15T10:15:00+00:00"`,
		"data":        `{"recipient_user_ids":["` + anna + `","` + bob + `"],"message":{"body":"hello"}}`,
	}
	for _, o := range overrides {
		key, value, _ := strings.Cut(o, "=")
		if value == "<absent>" {
			delete(fields, key)
		} else {
			fields[key] = value
		}
	}
	var parts []string
	for k, v := range fields {
		parts = append(parts, `"`+k+`":`+v)
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func TestParseValidEvent(t *testing.T) {
	ev, err := Parse([]byte(body()))
	if err != nil {
		t.Fatal(err)
	}
	if ev.ID != uuid.MustParse("6f1c2b0e-3a4d-4f5e-8b7a-9c0d1e2f3a4b") || ev.Type != "message.created" || ev.Version != 1 {
		t.Fatalf("unexpected event: %+v", ev)
	}
	if want := time.Date(2026, 12, 15, 10, 15, 0, 0, time.UTC); !ev.OccurredAt.Equal(want) {
		t.Fatalf("occurred_at = %v, want %v", ev.OccurredAt, want)
	}
	if len(ev.Recipients) != 2 || ev.Recipients[0] != uuid.MustParse(anna) || ev.Recipients[1] != uuid.MustParse(bob) {
		t.Fatalf("recipients = %v", ev.Recipients)
	}
	// The payload is passed on untouched, including everything the gateway does not understand.
	if !strings.Contains(string(ev.Data), `"body":"hello"`) {
		t.Fatalf("data was not kept: %s", ev.Data)
	}
}

func TestParseAcceptsTimestampsWithFractionsAndZ(t *testing.T) {
	for _, ts := range []string{`"2026-12-15T10:15:00Z"`, `"2026-12-15T10:15:00.123456+00:00"`} {
		if _, err := Parse([]byte(body("occurred_at=" + ts))); err != nil {
			t.Errorf("%s: %v", ts, err)
		}
	}
}

func TestParseDropsDuplicateAndNilRecipients(t *testing.T) {
	data := `{"recipient_user_ids":["` + anna + `","` + anna + `","00000000-0000-0000-0000-000000000000","` + bob + `"]}`
	ev, err := Parse([]byte(body("data=" + data)))
	if err != nil {
		t.Fatal(err)
	}
	if len(ev.Recipients) != 2 {
		t.Fatalf("recipients = %v, want the two distinct real ones", ev.Recipients)
	}
}

func TestParseErrors(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want error
	}{
		{"not json", `not json`, ErrMalformed},
		{"empty", ``, ErrMalformed},
		{"not an object", `[1,2]`, ErrMalformed},
		{"missing id", body("id=<absent>"), ErrMalformed},
		{"id is not a uuid", body(`id="42"`), ErrMalformed},
		{"missing type", body("type=<absent>"), ErrMalformed},
		{"missing version", body("version=<absent>"), ErrMalformed},
		{"missing occurred_at", body("occurred_at=<absent>"), ErrMalformed},
		{"missing data", body("data=<absent>"), ErrMalformed},
		{"data is not an object", body(`data="x"`), ErrMalformed},
		{"recipients are not uuids", body(`data={"recipient_user_ids":["x"]}`), ErrMalformed},
		{"version 2", body("version=2"), ErrUnsupportedVersion},
		{"version 0", body("version=0"), ErrUnsupportedVersion},
		{"no recipients field", body(`data={"message":{}}`), ErrNoRecipients},
		{"empty recipients", body(`data={"recipient_user_ids":[]}`), ErrNoRecipients},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := Parse([]byte(tt.in)); !errors.Is(err, tt.want) {
				t.Fatalf("err = %v, want %v", err, tt.want)
			}
		})
	}
}
