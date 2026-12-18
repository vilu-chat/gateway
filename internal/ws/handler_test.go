package ws_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/vilu-chat/gateway/internal/auth"
	"github.com/vilu-chat/gateway/internal/auth/authtest"
	"github.com/vilu-chat/gateway/internal/hub"
	"github.com/vilu-chat/gateway/internal/ws"
)

var (
	anna   = uuid.MustParse("0b1f6a4e-5c1d-4e8a-9a57-3f2d8c1a0001")
	bob    = uuid.MustParse("0b1f6a4e-5c1d-4e8a-9a57-3f2d8c1a0002")
	device = uuid.MustParse("11111111-1111-4111-8111-111111111111")
)

const allowedOrigin = "http://localhost:8080"

type ack struct{ user, device, event uuid.UUID }

type presenceLog struct {
	mu     sync.Mutex
	events []string
}

func (p *presenceLog) add(kind string, u, d, c uuid.UUID) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, fmt.Sprintf("%s %s %s %s", kind, u, d, c))
}
func (p *presenceLog) Online(u, d, c uuid.UUID)  { p.add("online", u, d, c) }
func (p *presenceLog) Renew(u, d, c uuid.UUID)   { p.add("renew", u, d, c) }
func (p *presenceLog) Offline(u, d, c uuid.UUID) { p.add("offline", u, d, c) }
func (p *presenceLog) kinds() (out []string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, e := range p.events {
		out = append(out, strings.Fields(e)[0])
	}
	return out
}

func (p *presenceLog) count(kind string) (n int) {
	for _, k := range p.kinds() {
		if k == kind {
			n++
		}
	}
	return n
}

func (p *presenceLog) renewedAfterOffline() (connID string, found bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	wentOffline := map[string]bool{}
	for _, ev := range p.events {
		fields := strings.Fields(ev)
		kind, conn := fields[0], fields[3]
		switch {
		case kind == "offline":
			wentOffline[conn] = true
		case kind == "renew" && wentOffline[conn]:
			return conn, true
		}
	}
	return "", false
}

type env struct {
	provider *authtest.Provider
	hub      *hub.Hub
	handler  *ws.Handler
	srv      *httptest.Server
	acks     chan ack
}

// newEnv starts a handler with short timers, a verifier that already has its keys, and an httptest server.
func newEnv(t *testing.T, tweak func(*ws.Options)) *env {
	t.Helper()
	provider := authtest.New(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	verifier, err := auth.NewVerifier(ctx, auth.Options{
		JWKSURL: provider.JWKSURL, Issuer: authtest.Issuer, Audience: authtest.Audience,
		RefreshInterval: 50 * time.Millisecond, Logger: quiet,
	})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the signing keys", func() bool {
		_, err := verifier.Verify(provider.Token(t, anna))
		return err == nil
	})

	e := &env{provider: provider, acks: make(chan ack, 16)}
	opts := ws.Options{
		Verifier: verifier, Hub: hub.New(5), Logger: quiet, AllowedOrigins: []string{allowedOrigin},
		OnAck:       func(u, d, ev uuid.UUID) { e.acks <- ack{u, d, ev} },
		AuthTimeout: time.Second, PingInterval: time.Hour, ExpiryGrace: time.Second,
	}
	if tweak != nil {
		tweak(&opts)
	}
	e.hub = opts.Hub
	e.handler = ws.New(opts)
	e.srv = httptest.NewServer(e.handler)
	t.Cleanup(e.srv.Close)
	t.Cleanup(func() {
		sctx, scancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer scancel()
		_ = e.handler.Shutdown(sctx)
	})
	return e
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func (e *env) url() string { return "ws" + strings.TrimPrefix(e.srv.URL, "http") }

// dial opens a socket. origin "" sends no Origin header.
func (e *env) dial(t *testing.T, origin string) (*websocket.Conn, *http.Response, error) {
	t.Helper()
	opts := &websocket.DialOptions{HTTPHeader: http.Header{}}
	if origin != "" {
		opts.HTTPHeader.Set("Origin", origin)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, resp, err := websocket.Dial(ctx, e.url(), opts)
	if c != nil {
		t.Cleanup(func() { c.CloseNow() })
	}
	return c, resp, err
}

func authFrame(token string, dev uuid.UUID) string {
	b, _ := json.Marshal(map[string]any{"type": "auth", "data": map[string]string{"token": token, "device_id": dev.String()}})
	return string(b)
}

func send(t *testing.T, c *websocket.Conn, frame string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := c.Write(ctx, websocket.MessageText, []byte(frame)); err != nil {
		t.Fatalf("write: %v", err)
	}
}

// connect opens a socket and authenticates it as user, returning once the hub has it.
func (e *env) connect(t *testing.T, user uuid.UUID) *websocket.Conn {
	t.Helper()
	c, _, err := e.dial(t, allowedOrigin)
	if err != nil {
		t.Fatal(err)
	}
	send(t, c, authFrame(e.provider.Token(t, user), device))
	waitFor(t, "the connection to be registered", func() bool { return e.hub.Connected(user) })
	return c
}

// closeCode reads until the connection ends and returns the close code (-1 if it was not a close frame).
func closeCode(t *testing.T, c *websocket.Conn) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for {
		if _, _, err := c.Read(ctx); err != nil {
			if ctx.Err() != nil {
				t.Fatal("the connection was not closed in time")
			}
			return int(websocket.CloseStatus(err))
		}
	}
}

func readFrame(t *testing.T, c *websocket.Conn) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, data, err := c.Read(ctx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return string(data)
}

func TestAuthenticatedClientReceivesFramesFromTheHub(t *testing.T) {
	e := newEnv(t, nil)
	c := e.connect(t, anna)

	if n := e.hub.SendToUser(anna, []byte(`{"type":"message.created","event_id":"x","data":{}}`)); n != 1 {
		t.Fatalf("delivered to %d, want 1", n)
	}
	if got := readFrame(t, c); !strings.Contains(got, "message.created") {
		t.Fatalf("frame = %s", got)
	}
	if e.hub.SendToUser(bob, []byte("x")) != 0 {
		t.Fatal("a frame for bob reached someone")
	}
}

func TestBadFirstFramesAreClosedWith4401(t *testing.T) {
	e := newEnv(t, nil)
	token := e.provider.Token(t, anna)
	expired := e.provider.Token(t, anna, func(c jwt.MapClaims) { c["exp"] = time.Now().Add(-time.Hour).Unix() })

	tests := []struct{ name, frame string }{
		{"not json", `hello`},
		{"an ack first", `{"type":"ack","data":{"event_id":"` + uuid.NewString() + `"}}`},
		{"unknown type", `{"type":"ping"}`},
		{"no data", `{"type":"auth"}`},
		{"no token", `{"type":"auth","data":{"device_id":"` + device.String() + `"}}`},
		{"no device id", `{"type":"auth","data":{"token":"` + token + `"}}`},
		{"device id is not a uuid", `{"type":"auth","data":{"token":"` + token + `","device_id":"laptop"}}`},
		{"garbage token", authFrame("garbage", device)},
		{"expired token", authFrame(expired, device)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c, _, err := e.dial(t, allowedOrigin)
			if err != nil {
				t.Fatal(err)
			}
			send(t, c, tt.frame)
			if code := closeCode(t, c); code != ws.CloseUnauthorized {
				t.Fatalf("close code = %d, want 4401", code)
			}
		})
	}
	if users, _ := e.hub.Counts(); users != 0 {
		t.Fatal("a rejected socket was registered")
	}
}

func TestABinaryFirstFrameIsRejected(t *testing.T) {
	e := newEnv(t, nil)
	c, _, err := e.dial(t, allowedOrigin)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := c.Write(ctx, websocket.MessageBinary, []byte{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	if code := closeCode(t, c); code != ws.CloseUnauthorized {
		t.Fatalf("close code = %d, want 4401", code)
	}
}

func TestASilentSocketIsClosedWith4401(t *testing.T) {
	e := newEnv(t, func(o *ws.Options) { o.AuthTimeout = 150 * time.Millisecond })
	c, _, err := e.dial(t, allowedOrigin)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if code := closeCode(t, c); code != ws.CloseUnauthorized {
		t.Fatalf("close code = %d, want 4401", code)
	}
	if time.Since(start) < 100*time.Millisecond {
		t.Fatal("closed before the timeout")
	}
}

func TestAskToRetryWhenTheSigningKeysAreUnavailable(t *testing.T) {
	provider := authtest.New(t)
	provider.SetDown(true)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	verifier, err := auth.NewVerifier(ctx, auth.Options{
		JWKSURL: provider.JWKSURL, Issuer: authtest.Issuer, Audience: authtest.Audience,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	h := ws.New(ws.Options{Verifier: verifier, Hub: hub.New(5), Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)

	c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	send(t, c, authFrame(provider.Token(t, anna), device))
	if code := closeCode(t, c); code != int(websocket.StatusTryAgainLater) {
		t.Fatalf("close code = %d, want 1013: this is not the client's fault, so it must not log out", code)
	}
}

func TestOriginCheck(t *testing.T) {
	e := newEnv(t, nil)
	tests := []struct {
		name, origin string
		ok           bool
	}{
		{"the allowed origin", allowedOrigin, true},
		{"the same origin in another case", "HTTP://LocalHost:8080", true},
		{"no Origin header (not a browser)", "", true},
		{"another host", "http://evil.example", false},
		{"another port", "http://localhost:9999", false},
		{"another scheme", "https://localhost:8080", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, resp, err := e.dial(t, tt.origin)
			if tt.ok && err != nil {
				t.Fatalf("rejected: %v", err)
			}
			if !tt.ok {
				if err == nil {
					t.Fatal("accepted a disallowed origin")
				}
				if resp == nil || resp.StatusCode != http.StatusForbidden {
					t.Fatalf("response = %v, want 403", resp)
				}
			}
		})
	}
}

func TestNoAllowedOriginsMeansNoBrowserIsAccepted(t *testing.T) {
	e := newEnv(t, func(o *ws.Options) { o.AllowedOrigins = nil })
	if _, _, err := e.dial(t, allowedOrigin); err == nil {
		t.Fatal("accepted a browser origin although none is allowed")
	}
	if _, _, err := e.dial(t, ""); err != nil {
		t.Fatalf("a client without an Origin header was refused: %v", err)
	}
}

func TestTooManyConnectionsForOneUser(t *testing.T) {
	e := newEnv(t, func(o *ws.Options) { o.Hub = hub.New(2) })
	e.connect(t, anna)
	e.connect(t, anna)

	c, _, err := e.dial(t, allowedOrigin)
	if err != nil {
		t.Fatal(err)
	}
	send(t, c, authFrame(e.provider.Token(t, anna), device))
	if code := closeCode(t, c); code != ws.CloseTooManyConnections {
		t.Fatalf("close code = %d, want 4429", code)
	}
	// Another user is not affected.
	e.connect(t, bob)
}

func TestRefreshingTheTokenKeepsTheConnectionOpen(t *testing.T) {
	e := newEnv(t, func(o *ws.Options) { o.ExpiryGrace = 100 * time.Millisecond })
	c, _, err := e.dial(t, allowedOrigin)
	if err != nil {
		t.Fatal(err)
	}
	short := e.provider.Token(t, anna, func(cl jwt.MapClaims) { cl["exp"] = time.Now().Add(2 * time.Second).Unix() })
	send(t, c, authFrame(short, device))
	waitFor(t, "the connection", func() bool { return e.hub.Connected(anna) })

	time.Sleep(300 * time.Millisecond)                       // exp is in whole seconds, so the token has at least ~1s left
	send(t, c, authFrame(e.provider.Token(t, anna), device)) // a fresh one-hour token

	time.Sleep(3200 * time.Millisecond) // well past the first token's expiry and grace
	e.hub.SendToUser(anna, []byte(`{"type":"still","data":{}}`))
	if got := readFrame(t, c); !strings.Contains(got, "still") {
		t.Fatalf("frame = %s", got)
	}
}

func TestAConnectionIsClosedWhenItsTokenExpiresWithoutARefresh(t *testing.T) {
	e := newEnv(t, func(o *ws.Options) { o.ExpiryGrace = 100 * time.Millisecond })
	c, _, err := e.dial(t, allowedOrigin)
	if err != nil {
		t.Fatal(err)
	}
	short := e.provider.Token(t, anna, func(cl jwt.MapClaims) { cl["exp"] = time.Now().Add(time.Second).Unix() })
	send(t, c, authFrame(short, device))
	waitFor(t, "the connection", func() bool { return e.hub.Connected(anna) })

	if code := closeCode(t, c); code != ws.CloseUnauthorized {
		t.Fatalf("close code = %d, want 4401", code)
	}
	waitFor(t, "the hub to forget it", func() bool { return !e.hub.Connected(anna) })
}

func TestRefreshMustBeForTheSameUserAndDevice(t *testing.T) {
	e := newEnv(t, nil)

	c := e.connect(t, anna)
	send(t, c, authFrame(e.provider.Token(t, bob), device))
	if code := closeCode(t, c); code != ws.CloseUnauthorized {
		t.Fatalf("another user: close code = %d, want 4401", code)
	}

	c2 := e.connect(t, anna)
	send(t, c2, authFrame(e.provider.Token(t, anna), uuid.New()))
	if code := closeCode(t, c2); code != ws.CloseUnauthorized {
		t.Fatalf("another device: close code = %d, want 4401", code)
	}

	c3 := e.connect(t, anna)
	send(t, c3, authFrame("garbage", device))
	if code := closeCode(t, c3); code != ws.CloseUnauthorized {
		t.Fatalf("a bad token: close code = %d, want 4401", code)
	}
}

func TestAcksAreReportedAndUnknownFramesIgnored(t *testing.T) {
	e := newEnv(t, nil)
	c := e.connect(t, anna)
	event := uuid.New()

	send(t, c, `{"type":"typing","data":{"conversation_id":"x"}}`) // unknown type
	send(t, c, `not json`)
	send(t, c, `{"type":"ack","data":{"event_id":"not-a-uuid"}}`)
	send(t, c, `{"type":"ack","data":"oops"}`)
	send(t, c, `{"type":"ack"}`)
	send(t, c, `{"type":"ack","data":{"event_id":"`+event.String()+`"}}`)

	select {
	case got := <-e.acks:
		if got != (ack{anna, device, event}) {
			t.Fatalf("ack = %+v", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the ack was not reported")
	}
	select {
	case extra := <-e.acks:
		t.Fatalf("an invalid ack was reported: %+v", extra)
	case <-time.After(200 * time.Millisecond):
	}
	// And the connection still works.
	e.hub.SendToUser(anna, []byte(`{"type":"ok"}`))
	if got := readFrame(t, c); !strings.Contains(got, "ok") {
		t.Fatalf("frame = %s", got)
	}
}

func TestAnOversizedFrameClosesTheConnection(t *testing.T) {
	e := newEnv(t, nil) // the limit is 4 KB
	c := e.connect(t, anna)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = c.Write(ctx, websocket.MessageText, []byte(`{"type":"x","data":"`+strings.Repeat("a", 5000)+`"}`))
	if code := closeCode(t, c); code != int(websocket.StatusMessageTooBig) {
		t.Fatalf("close code = %d, want 1009", code)
	}
}

func TestPingsKeepAnAnsweringClientAndDropASilentOne(t *testing.T) {
	e := newEnv(t, func(o *ws.Options) {
		o.PingInterval = 50 * time.Millisecond
		o.PongTimeout = 150 * time.Millisecond
	})

	// This client keeps reading, which is how the library answers pings.
	alive := e.connect(t, anna)
	var wg sync.WaitGroup
	wg.Add(1)
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		defer wg.Done()
		for {
			if _, _, err := alive.Read(ctx); err != nil {
				return
			}
		}
	}()
	defer func() { cancel(); wg.Wait() }()

	// This one never reads, so it never answers.
	e.connect(t, bob)
	waitFor(t, "the silent client to be dropped", func() bool { return !e.hub.Connected(bob) })
	if !e.hub.Connected(anna) {
		t.Fatal("the client that answers pings was dropped")
	}
	time.Sleep(400 * time.Millisecond) // many ping intervals later
	if !e.hub.Connected(anna) {
		t.Fatal("the client that answers pings was dropped later")
	}
}

func TestACleanDisconnectRemovesTheConnection(t *testing.T) {
	e := newEnv(t, nil)
	c := e.connect(t, anna)
	if err := c.Close(websocket.StatusNormalClosure, "bye"); err != nil {
		t.Logf("close: %v", err)
	}
	waitFor(t, "the hub to forget it", func() bool { return !e.hub.Connected(anna) })
}

func TestShutdownClosesEverySocketWithGoingAway(t *testing.T) {
	e := newEnv(t, nil)
	a := e.connect(t, anna)
	b := e.connect(t, bob)

	done := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		done <- e.handler.Shutdown(ctx)
	}()

	for name, c := range map[string]*websocket.Conn{"anna": a, "bob": b} {
		if code := closeCode(t, c); code != int(websocket.StatusGoingAway) {
			t.Fatalf("%s: close code = %d, want 1001", name, code)
		}
	}
	if err := <-done; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if users, conns := e.hub.Counts(); users != 0 || conns != 0 {
		t.Fatalf("%d users, %d connections left", users, conns)
	}

	_, resp, err := e.dial(t, allowedOrigin)
	if err == nil || resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("a new socket during shutdown: err=%v resp=%v, want 503", err, resp)
	}
}

func TestManyClientsAtOnce(t *testing.T) {
	e := newEnv(t, func(o *ws.Options) { o.Hub = hub.New(100) })
	const n = 40
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			c, _, err := websocket.Dial(ctx, e.url(), nil)
			if err != nil {
				errs <- err
				return
			}
			defer c.CloseNow()
			if err := c.Write(ctx, websocket.MessageText, []byte(authFrame(e.provider.Token(t, anna), uuid.New()))); err != nil {
				errs <- err
				return
			}
			if _, data, err := c.Read(ctx); err != nil || !strings.Contains(string(data), "hello") {
				errs <- fmt.Errorf("read: %v %s", err, data)
			}
		}()
	}
	// Send once every client is registered. Clients leave after their first frame, so nobody may poll for the count.
	waitFor(t, "all clients to register", func() bool { _, conns := e.hub.Counts(); return conns == n })
	if got := e.hub.SendToUser(anna, []byte(`{"type":"hello"}`)); got != n {
		t.Errorf("delivered to %d, want %d", got, n)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

func TestPresenceFollowsTheConnection(t *testing.T) {
	log := &presenceLog{}
	e := newEnv(t, func(o *ws.Options) {
		o.Presence = log
		o.PingInterval = 50 * time.Millisecond
	})
	c := e.connect(t, anna)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { // reading is what answers pings
		defer close(done)
		for {
			if _, _, err := c.Read(ctx); err != nil {
				return
			}
		}
	}()
	waitFor(t, "two renewals", func() bool {
		n := 0
		for _, k := range log.kinds() {
			if k == "renew" {
				n++
			}
		}
		return n >= 2
	})
	cancel()
	c.CloseNow()
	<-done
	waitFor(t, "offline", func() bool { k := log.kinds(); return k[len(k)-1] == "offline" })

	if k := log.kinds(); k[0] != "online" {
		t.Fatalf("events = %v, want online first", k)
	}
	// Online, renew and offline all name the same connection.
	var ids = map[string]bool{}
	log.mu.Lock()
	for _, ev := range log.events {
		ids[strings.Fields(ev)[3]] = true
	}
	log.mu.Unlock()
	if len(ids) != 1 {
		t.Fatalf("%d distinct connection ids, want 1", len(ids))
	}
}

func TestNoPresenceRenewalFollowsOffline(t *testing.T) {
	const connections = 30
	log := &presenceLog{}
	e := newEnv(t, func(o *ws.Options) {
		o.Presence = log
		o.PingInterval = time.Millisecond
		o.Hub = hub.New(connections)
	})
	for range connections {
		c := e.connect(t, anna)
		go func() {
			for {
				if _, _, err := c.Read(context.Background()); err != nil {
					return
				}
			}
		}()
		time.Sleep(5 * time.Millisecond)
		c.CloseNow()
	}
	waitFor(t, "every connection offline", func() bool { return log.count("offline") == connections })
	time.Sleep(100 * time.Millisecond)

	if conn, ok := log.renewedAfterOffline(); ok {
		t.Fatalf("connection %s was renewed after it went offline", conn)
	}
}

func TestARejectedSocketLeavesNoPresence(t *testing.T) {
	log := &presenceLog{}
	e := newEnv(t, func(o *ws.Options) { o.Presence = log })
	c, _, err := e.dial(t, allowedOrigin)
	if err != nil {
		t.Fatal(err)
	}
	send(t, c, authFrame("garbage", device))
	closeCode(t, c)
	if k := log.kinds(); len(k) != 0 {
		t.Fatalf("events = %v, want none", k)
	}
}
