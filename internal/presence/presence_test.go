package presence

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/google/uuid"
)

func newStore(t *testing.T) (*Store, *miniredis.Miniredis, *time.Time) {
	t.Helper()
	mr := miniredis.RunT(t)
	s, err := New("redis://"+mr.Addr()+"/0", slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	clock := time.Unix(1_800_000_000, 0)
	s.now = func() time.Time { return clock }
	return s, mr, &clock
}

func TestOnlineWritesAMemberWithAnExpiryScore(t *testing.T) {
	s, mr, clock := newStore(t)
	user, dev, conn := uuid.New(), uuid.New(), uuid.New()
	s.Online(user, dev, conn)

	score, err := mr.ZScore(Key(user), dev.String()+":"+conn.String())
	if err != nil {
		t.Fatal(err)
	}
	if want := float64(clock.Add(MemberTTL).Unix()); score != want {
		t.Fatalf("score = %v, want %v", score, want)
	}
	if ttl := mr.TTL(Key(user)); ttl != KeyTTL {
		t.Fatalf("key ttl = %v, want %v", ttl, KeyTTL)
	}
}

func TestRenewMovesTheScoreAndDropsExpiredMembers(t *testing.T) {
	s, mr, clock := newStore(t)
	user, dev, conn := uuid.New(), uuid.New(), uuid.New()
	stale := uuid.New()
	s.Online(user, uuid.New(), stale) // a connection of a gateway that crashed

	*clock = clock.Add(MemberTTL + time.Second)
	s.Online(user, dev, conn)
	*clock = clock.Add(30 * time.Second)
	s.Renew(user, dev, conn)

	members, _ := mr.ZMembers(Key(user))
	if len(members) != 1 {
		t.Fatalf("members = %v, want only the live one", members)
	}
	score, _ := mr.ZScore(Key(user), dev.String()+":"+conn.String())
	if want := float64(clock.Add(MemberTTL).Unix()); score != want {
		t.Fatalf("score = %v, want %v", score, want)
	}
}

func TestOfflineRemovesOnlyThatConnection(t *testing.T) {
	s, mr, _ := newStore(t)
	user, dev := uuid.New(), uuid.New()
	a, b := uuid.New(), uuid.New()
	s.Online(user, dev, a)
	s.Online(user, dev, b)
	s.Offline(user, dev, a)

	members, _ := mr.ZMembers(Key(user))
	if len(members) != 1 || members[0] != dev.String()+":"+b.String() {
		t.Fatalf("members = %v", members)
	}
}

func TestARedisOutageIsSilentFastAndRecovers(t *testing.T) {
	s, mr, clock := newStore(t)
	user, dev, conn := uuid.New(), uuid.New(), uuid.New()
	mr.Close()

	s.Online(user, dev, conn) // must neither panic nor return an error
	if err := s.Ping(context.Background()); err == nil {
		t.Fatal("Ping succeeded with Redis down")
	}
	start := time.Now()
	for i := 0; i < 100; i++ {
		s.Renew(user, dev, conn) // skipped: Redis is being left alone
	}
	if d := time.Since(start); d > 200*time.Millisecond {
		t.Fatalf("100 calls during an outage took %v", d)
	}

	if err := mr.Restart(); err != nil {
		t.Fatal(err)
	}
	*clock = clock.Add(retryAfter + time.Second)
	s.Renew(user, dev, conn)
	if _, err := mr.ZScore(Key(user), dev.String()+":"+conn.String()); err != nil {
		t.Fatalf("presence did not resume: %v", err)
	}
	if err := s.Ping(context.Background()); err != nil {
		t.Fatalf("Ping after recovery: %v", err)
	}
}

func TestInvalidURL(t *testing.T) {
	if _, err := New("not a url", slog.Default()); err == nil {
		t.Fatal("accepted an invalid URL")
	}
}

func TestAckRecordsTheDeviceWithAShortTTL(t *testing.T) {
	s, mr, _ := newStore(t)
	user, event := uuid.New(), uuid.New()
	d1, d2 := uuid.New(), uuid.New()
	s.Ack(user, d1, event)
	s.Ack(user, d2, event)
	s.Ack(user, d1, event) // repeats do not duplicate

	members, err := mr.SMembers(AckKey(event, user))
	if err != nil || len(members) != 2 {
		t.Fatalf("members = %v, err = %v", members, err)
	}
	if ttl := mr.TTL(AckKey(event, user)); ttl != AckTTL {
		t.Fatalf("ttl = %v, want %v", ttl, AckTTL)
	}
	// Another user's ack of the same event is a different key.
	if mr.Exists(AckKey(event, uuid.New())) {
		t.Fatal("ack leaked to another user")
	}
}
