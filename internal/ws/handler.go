// Package ws is the /ws endpoint: it accepts a WebSocket, authenticates it with the first frame, registers it in
// the hub and keeps it alive until either side leaves.
//
// Client to server there are only two frames, {"type":"auth","data":{"token","device_id"}} and
// {"type":"ack","data":{"event_id"}}; anything else is ignored, so new types never break old gateways or clients.
package ws

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"github.com/vilu-chat/gateway/internal/auth"
	"github.com/vilu-chat/gateway/internal/hub"
)

// Close codes the clients rely on (frontend-realtime-guide.md).
const (
	CloseUnauthorized       = 4401 // no valid auth frame in time, or the token expired
	CloseTooManyConnections = 4429
)

// TokenVerifier is satisfied by *auth.Verifier.
type TokenVerifier interface {
	Verify(raw string) (auth.Claims, error)
}

// Options configures the handler. Everything but Verifier and Hub has a default.
// Presence is told when a connection comes and goes. Renew is called after every answered ping.
type Presence interface {
	Online(userID, deviceID, connID uuid.UUID)
	Renew(userID, deviceID, connID uuid.UUID)
	Offline(userID, deviceID, connID uuid.UUID)
}

type noPresence struct{}

func (noPresence) Online(_, _, _ uuid.UUID)  {}
func (noPresence) Renew(_, _, _ uuid.UUID)   {}
func (noPresence) Offline(_, _, _ uuid.UUID) {}

type Options struct {
	Verifier TokenVerifier
	Hub      *hub.Hub
	Logger   *slog.Logger

	// AllowedOrigins are exact origins such as "http://localhost:8080". A request that carries an Origin header
	// (browsers always do) must match one; a request without one (not a browser) is let through, since the
	// token in the first frame is what authenticates it.
	AllowedOrigins []string

	// Presence records who is online. Optional. Its methods must not fail the connection, and must be quick.
	Presence Presence

	// OnAck is called for every valid ack frame. Optional.
	OnAck func(userID, deviceID, eventID uuid.UUID)

	AuthTimeout  time.Duration // how long a new socket may stay silent, default 5s
	PingInterval time.Duration // default 30s
	PongTimeout  time.Duration // default 10s
	ExpiryGrace  time.Duration // how long past its expiry a token may stay in use without a new one, default 30s
	WriteTimeout time.Duration // default 10s
	SendBuffer   int           // frames queued per connection, default 64
	ReadLimit    int64         // bytes per frame from the client, default 4096
}

// Handler serves /ws.
type Handler struct {
	opts    Options
	log     *slog.Logger
	origins map[string]struct{}

	mu      sync.Mutex
	closing bool
	wg      sync.WaitGroup
}

// New returns the handler.
func New(opts Options) *Handler {
	setDefault := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	if opts.Presence == nil {
		opts.Presence = noPresence{}
	}
	setDefault(&opts.AuthTimeout, 5*time.Second)
	setDefault(&opts.PingInterval, 30*time.Second)
	setDefault(&opts.PongTimeout, 10*time.Second)
	setDefault(&opts.ExpiryGrace, 30*time.Second)
	setDefault(&opts.WriteTimeout, 10*time.Second)
	if opts.SendBuffer <= 0 {
		opts.SendBuffer = 64
	}
	if opts.ReadLimit <= 0 {
		opts.ReadLimit = 4096
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	origins := make(map[string]struct{}, len(opts.AllowedOrigins))
	for _, o := range opts.AllowedOrigins {
		origins[normalizeOrigin(o)] = struct{}{}
	}
	return &Handler{opts: opts, log: opts.Logger.With("component", "ws"), origins: origins}
}

func normalizeOrigin(o string) string {
	return strings.ToLower(strings.TrimRight(strings.TrimSpace(o), "/"))
}

// Shutdown stops accepting sockets, closes the open ones with 1001 (going away) and waits for them to finish
// or for ctx to end.
func (h *Handler) Shutdown(ctx context.Context) error {
	h.mu.Lock()
	h.closing = true
	h.mu.Unlock()
	h.opts.Hub.CloseAll(int(websocket.StatusGoingAway), "server restarting")

	done := make(chan struct{})
	go func() { h.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *Handler) begin() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closing {
		return false
	}
	h.wg.Add(1)
	return true
}

func (h *Handler) isClosing() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.closing
}

type inFrame struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

type authData struct {
	Token    string `json:"token"`
	DeviceID string `json:"device_id"`
}

type ackData struct {
	EventID string `json:"event_id"`
}

// closeWith closes with an application close code. The reason is cut to what a close frame can carry.
func closeWith(c *websocket.Conn, code int, reason string) {
	if len(reason) > 120 {
		reason = reason[:120]
	}
	_ = c.Close(websocket.StatusCode(code), reason)
}

func (h *Handler) originAllowed(origin string) bool {
	_, ok := h.origins[normalizeOrigin(origin)]
	return ok
}

// ServeHTTP upgrades the request and runs the connection until it ends.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !h.begin() {
		http.Error(w, "the gateway is shutting down", http.StatusServiceUnavailable)
		return
	}
	defer h.wg.Done()

	// WebSockets are not covered by CORS, so the Origin is checked here. The library's own check compares it with
	// the Host header, which is wrong behind a proxy, hence InsecureSkipVerify below.
	if origin := r.Header.Get("Origin"); origin != "" && !h.originAllowed(origin) {
		h.log.Warn("rejected a WebSocket from a disallowed origin", "origin", origin)
		http.Error(w, "origin not allowed", http.StatusForbidden)
		return
	}
	c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		return // Accept has already answered
	}
	defer c.CloseNow()
	c.SetReadLimit(h.opts.ReadLimit)

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	claims, deviceID, ok := h.authenticate(ctx, c)
	if !ok {
		return
	}

	conn := hub.NewConn(claims.UserID, deviceID, h.opts.SendBuffer, func(code int, reason string) { closeWith(c, code, reason) })
	if err := h.opts.Hub.Add(conn); err != nil {
		closeWith(c, CloseTooManyConnections, "too many connections")
		return
	}
	defer h.opts.Hub.Remove(conn)
	if h.isClosing() { // Shutdown ran between begin and Add, so CloseAll did not see this connection
		closeWith(c, int(websocket.StatusGoingAway), "server restarting")
		return
	}
	h.log.Debug("connected", "user_id", claims.UserID, "device_id", deviceID)
	defer h.log.Debug("disconnected", "user_id", claims.UserID, "device_id", deviceID)

	// A token is only checked when it is presented, so the connection must not outlive it: without a fresh
	// auth frame it is closed shortly after the token expires.
	expiry := time.AfterFunc(time.Until(claims.Expires)+h.opts.ExpiryGrace, func() {
		closeWith(c, CloseUnauthorized, "token expired")
	})
	defer expiry.Stop()

	connID := uuid.New()
	h.opts.Presence.Online(claims.UserID, deviceID, connID)
	defer h.opts.Presence.Offline(claims.UserID, deviceID, connID)

	go h.writeLoop(ctx, cancel, c, conn)
	go h.pingLoop(ctx, cancel, c, func() { h.opts.Presence.Renew(claims.UserID, deviceID, connID) })
	h.readLoop(ctx, c, conn, expiry)
}

// authenticate reads the first frame. On any failure the socket has been closed with the right code.
func (h *Handler) authenticate(ctx context.Context, c *websocket.Conn) (auth.Claims, uuid.UUID, bool) {
	// Not a read deadline: the library drops the connection without a close frame when one expires, and the
	// client should be told why.
	timer := time.AfterFunc(h.opts.AuthTimeout, func() { closeWith(c, CloseUnauthorized, "no auth frame in time") })
	typ, data, err := c.Read(ctx)
	if !timer.Stop() || err != nil {
		return auth.Claims{}, uuid.Nil, false // timed out, or the client left
	}
	if typ != websocket.MessageText {
		closeWith(c, CloseUnauthorized, "the first frame must be an auth frame")
		return auth.Claims{}, uuid.Nil, false
	}
	claims, deviceID, code, reason := h.checkAuthFrame(data)
	if code != 0 {
		h.log.Info("rejected a WebSocket", "reason", reason, "code", code)
		closeWith(c, code, reason)
		return auth.Claims{}, uuid.Nil, false
	}
	return claims, deviceID, true
}

// checkAuthFrame validates an auth frame. A non-zero code says how to close and why.
func (h *Handler) checkAuthFrame(data []byte) (claims auth.Claims, deviceID uuid.UUID, code int, reason string) {
	var f inFrame
	if err := json.Unmarshal(data, &f); err != nil || f.Type != "auth" {
		return claims, deviceID, CloseUnauthorized, "the first frame must be an auth frame"
	}
	var a authData
	if err := json.Unmarshal(f.Data, &a); err != nil || a.Token == "" {
		return claims, deviceID, CloseUnauthorized, "the auth frame needs a token"
	}
	deviceID, err := uuid.Parse(a.DeviceID)
	if err != nil {
		return claims, deviceID, CloseUnauthorized, "the auth frame needs a device_id that is a UUID"
	}
	claims, err = h.opts.Verifier.Verify(a.Token)
	switch {
	case errors.Is(err, auth.ErrKeysUnavailable):
		// Not the client's fault: ask it to try again instead of treating the session as lost.
		return claims, deviceID, int(websocket.StatusTryAgainLater), "cannot check tokens right now, try again"
	case err != nil:
		return claims, deviceID, CloseUnauthorized, "invalid token"
	}
	return claims, deviceID, 0, ""
}

func (h *Handler) readLoop(ctx context.Context, c *websocket.Conn, conn *hub.Conn, expiry *time.Timer) {
	for {
		typ, data, err := c.Read(ctx)
		if err != nil {
			h.log.Debug("read ended", "user_id", conn.UserID, "status", int(websocket.CloseStatus(err)), "error", err)
			return
		}
		if typ != websocket.MessageText {
			continue
		}
		var f inFrame
		if json.Unmarshal(data, &f) != nil {
			continue
		}
		switch f.Type {
		case "auth":
			// The client refreshed its token. It must be the same user on the same device.
			claims, deviceID, code, reason := h.checkAuthFrame(data)
			switch {
			case code == int(websocket.StatusTryAgainLater):
				h.log.Warn("could not check a refreshed token; keeping the connection until the old one expires", "user_id", conn.UserID)
			case code != 0:
				closeWith(c, code, reason)
				return
			case claims.UserID != conn.UserID || deviceID != conn.DeviceID:
				closeWith(c, CloseUnauthorized, "the token is for another user or device")
				return
			default:
				expiry.Reset(time.Until(claims.Expires) + h.opts.ExpiryGrace)
			}
		case "ack":
			var a ackData
			if json.Unmarshal(f.Data, &a) != nil {
				continue
			}
			if eventID, err := uuid.Parse(a.EventID); err == nil && h.opts.OnAck != nil {
				h.opts.OnAck(conn.UserID, conn.DeviceID, eventID)
			}
		}
	}
}

// writeLoop is the only writer: it takes frames from the connection's queue.
func (h *Handler) writeLoop(ctx context.Context, cancel context.CancelFunc, c *websocket.Conn, conn *hub.Conn) {
	for {
		select {
		case <-ctx.Done():
			return
		case frame := <-conn.Frames():
			wctx, wcancel := context.WithTimeout(ctx, h.opts.WriteTimeout)
			err := c.Write(wctx, websocket.MessageText, frame)
			wcancel()
			if err != nil {
				h.log.Debug("write failed", "user_id", conn.UserID, "error", err)
				cancel()
				return
			}
		}
	}
}

// pingLoop closes the connection when the client stops answering pings. Browsers answer by themselves.
func (h *Handler) pingLoop(ctx context.Context, cancel context.CancelFunc, c *websocket.Conn, onPong func()) {
	ticker := time.NewTicker(h.opts.PingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pctx, pcancel := context.WithTimeout(ctx, h.opts.PongTimeout)
			err := c.Ping(pctx)
			pcancel()
			if err != nil {
				h.log.Debug("no pong, closing", "error", err)
				cancel()
				return
			}
			onPong()
		}
	}
}
