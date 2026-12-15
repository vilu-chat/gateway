package hub

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
)

var (
	anna = uuid.MustParse("0b1f6a4e-5c1d-4e8a-9a57-3f2d8c1a0001")
	bob  = uuid.MustParse("0b1f6a4e-5c1d-4e8a-9a57-3f2d8c1a0002")
)

type closed struct {
	mu      sync.Mutex
	codes   []int
	reasons []string
}

func (c *closed) fn(code int, reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.codes = append(c.codes, code)
	c.reasons = append(c.reasons, reason)
}

func (c *closed) firstCode() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.codes[0]
}

func (c *closed) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.codes)
}

func conn(user uuid.UUID, buffer int) (*Conn, *closed) {
	rec := &closed{}
	return NewConn(user, uuid.New(), buffer, rec.fn), rec
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestSendToUserReachesEveryConnectionOfThatUserOnly(t *testing.T) {
	h := New(10)
	a1, _ := conn(anna, 4)
	a2, _ := conn(anna, 4)
	b1, _ := conn(bob, 4)
	for _, c := range []*Conn{a1, a2, b1} {
		if err := h.Add(c); err != nil {
			t.Fatal(err)
		}
	}

	if n := h.SendToUser(anna, []byte("hi")); n != 2 {
		t.Fatalf("delivered to %d, want 2", n)
	}
	for _, c := range []*Conn{a1, a2} {
		if got := string(<-c.Frames()); got != "hi" {
			t.Fatalf("frame = %q", got)
		}
	}
	if len(b1.Frames()) != 0 {
		t.Fatal("bob got anna's frame")
	}
	if n := h.SendToUser(uuid.New(), []byte("x")); n != 0 {
		t.Fatalf("delivered %d frames to a user who is not connected", n)
	}
}

func TestAddEnforcesTheLimitPerUser(t *testing.T) {
	h := New(2)
	first, _ := conn(anna, 1)
	second, _ := conn(anna, 1)
	third, _ := conn(anna, 1)
	other, _ := conn(bob, 1)

	for _, c := range []*Conn{first, second, other} {
		if err := h.Add(c); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.Add(third); !errors.Is(err, ErrTooManyConnections) {
		t.Fatalf("err = %v, want ErrTooManyConnections", err)
	}
	h.Remove(first)
	if err := h.Add(third); err != nil {
		t.Fatalf("after one went away: %v", err)
	}
}

func TestRemoveIsIdempotentAndForgetsTheUser(t *testing.T) {
	h := New(5)
	c, _ := conn(anna, 1)
	_ = h.Add(c)
	if !h.Connected(anna) {
		t.Fatal("not connected after Add")
	}
	h.Remove(c)
	h.Remove(c)
	h.Remove(&Conn{UserID: bob})
	if users, conns := h.Counts(); users != 0 || conns != 0 || h.Connected(anna) {
		t.Fatalf("counts = %d users, %d connections", users, conns)
	}
}

func TestASlowClientIsClosedAndNeverBlocksTheSender(t *testing.T) {
	h := New(5)
	slow, slowClosed := conn(anna, 2) // nobody reads its frames
	fast, fastClosed := conn(anna, 100)
	_ = h.Add(slow)
	_ = h.Add(fast)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 10; i++ {
			h.SendToUser(anna, []byte("x"))
		}
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("SendToUser blocked on a slow client")
	}

	waitFor(t, "the slow client to be closed", func() bool { return slowClosed.count() > 0 })
	if code := slowClosed.firstCode(); code != CloseSlowClient {
		t.Fatalf("close code = %d, want %d", code, CloseSlowClient)
	}
	if fastClosed.count() != 0 {
		t.Fatal("the client that kept up was closed")
	}
	if len(fast.Frames()) != 10 {
		t.Fatalf("the fast client got %d frames, want 10", len(fast.Frames()))
	}
}

func TestCloseAllClosesEveryConnection(t *testing.T) {
	h := New(5)
	var total atomic.Int32
	for _, user := range []uuid.UUID{anna, anna, bob} {
		c := NewConn(user, uuid.New(), 1, func(code int, reason string) {
			if code == 1001 && reason == "bye" {
				total.Add(1)
			}
		})
		_ = h.Add(c)
	}
	h.CloseAll(1001, "bye")
	waitFor(t, "all three to be closed", func() bool { return total.Load() == 3 })
}

func TestConcurrentUse(t *testing.T) {
	h := New(1000)
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c, _ := conn(anna, 8)
			_ = h.Add(c)
			for j := 0; j < 20; j++ {
				h.SendToUser(anna, []byte("x"))
				select {
				case <-c.Frames():
				default:
				}
			}
			h.Remove(c)
		}()
	}
	wg.Wait()
	if users, conns := h.Counts(); users != 0 || conns != 0 {
		t.Fatalf("left over: %d users, %d connections", users, conns)
	}
}
