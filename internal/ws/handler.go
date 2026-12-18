// Package ws is the /ws endpoint. Connection life: accept, authenticate, add to hub, run, clean up.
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

const (
	// The clients rely on these close codes (frontend-realtime-guide.md).
	CloseUnauthorized       = 4401
	CloseTooManyConnections = 4429

	closeGoingAway  = int(websocket.StatusGoingAway)
	closeRetryLater = int(websocket.StatusTryAgainLater)
)

type TokenVerifier interface {
	Verify(raw string) (auth.Claims, error)
}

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

// Options configures the handler. Everything but Verifier and Hub has a default.
type Options struct {
	Verifier TokenVerifier
	Hub      *hub.Hub
	Logger   *slog.Logger

	// AllowedOrigins are exact origins such as "http://localhost:8080". A request that carries an Origin header
	// (browsers always do) must match one; a request without one (not a browser) is let through, since the
	// token in the first frame is what authenticates it.
	AllowedOrigins []string

	// Presence is optional. Its methods must not fail the connection, and must be quick.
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

type Handler struct {
	opts    Options
	log     *slog.Logger
	origins map[string]struct{}

	mu      sync.Mutex
	closing bool
	wg      sync.WaitGroup
}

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
	h.opts.Hub.CloseAll(closeGoingAway, "server restarting")

	done := make(chan struct{})
	go func() { h.wg.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *Handler) trackConnection() bool {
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

type clientFrame struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

type authPayload struct {
	Token    string `json:"token"`
	DeviceID string `json:"device_id"`
}

type ackPayload struct {
	EventID string `json:"event_id"`
}

func closeWith(socket *websocket.Conn, code int, reason string) {
	// A close frame can only carry a short reason.
	if len(reason) > 120 {
		reason = reason[:120]
	}
	_ = socket.Close(websocket.StatusCode(code), reason)
}

func (h *Handler) originAllowed(origin string) bool {
	_, ok := h.origins[normalizeOrigin(origin)]
	return ok
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !h.trackConnection() {
		http.Error(w, "the gateway is shutting down", http.StatusServiceUnavailable)
		return
	}
	defer h.wg.Done()

	socket, ok := h.acceptSocket(w, r)
	if !ok {
		return
	}
	defer socket.CloseNow()

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	claims, deviceID, ok := h.readFirstAuthFrame(ctx, socket)
	if !ok {
		return
	}
	client, ok := h.addToHub(socket, claims.UserID, deviceID)
	if !ok {
		return
	}
	defer h.opts.Hub.Remove(client)

	h.runConnection(ctx, cancel, socket, client, claims.Expires)
}

func (h *Handler) acceptSocket(w http.ResponseWriter, r *http.Request) (*websocket.Conn, bool) {
	// The library compares Origin with Host, which is wrong behind a proxy, so we check it ourselves.
	if origin := r.Header.Get("Origin"); origin != "" && !h.originAllowed(origin) {
		h.log.Warn("rejected a WebSocket from a disallowed origin", "origin", origin)
		http.Error(w, "origin not allowed", http.StatusForbidden)
		return nil, false
	}
	socket, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		return nil, false
	}
	socket.SetReadLimit(h.opts.ReadLimit)
	return socket, true
}

// On success the caller must remove the returned client from the hub.
func (h *Handler) addToHub(socket *websocket.Conn, userID, deviceID uuid.UUID) (*hub.Conn, bool) {
	client := hub.NewConn(userID, deviceID, h.opts.SendBuffer, func(code int, reason string) { closeWith(socket, code, reason) })
	if err := h.opts.Hub.Add(client); err != nil {
		closeWith(socket, CloseTooManyConnections, "too many connections")
		return nil, false
	}
	// Shutdown may have run before Add, so CloseAll would have missed this client.
	if h.isClosing() {
		closeWith(socket, closeGoingAway, "server restarting")
		h.opts.Hub.Remove(client)
		return nil, false
	}
	return client, true
}

func (h *Handler) runConnection(ctx context.Context, cancel context.CancelFunc, socket *websocket.Conn, client *hub.Conn, expires time.Time) {
	h.log.Debug("connected", "user_id", client.UserID, "device_id", client.DeviceID)
	defer h.log.Debug("disconnected", "user_id", client.UserID, "device_id", client.DeviceID)

	// A token is only checked when it is presented, so the connection must not outlive it: without a fresh
	// auth frame it is closed shortly after the token expires.
	expiryTimer := time.AfterFunc(time.Until(expires)+h.opts.ExpiryGrace, func() {
		closeWith(socket, CloseUnauthorized, "token expired")
	})
	defer expiryTimer.Stop()

	connID := uuid.New()
	h.opts.Presence.Online(client.UserID, client.DeviceID, connID)
	defer h.opts.Presence.Offline(client.UserID, client.DeviceID, connID)

	var workers sync.WaitGroup
	defer workers.Wait()
	defer cancel()
	workers.Go(func() { h.writeQueuedFrames(ctx, cancel, socket, client) })
	workers.Go(func() {
		h.pingUntilUnresponsive(ctx, cancel, socket, func() { h.opts.Presence.Renew(client.UserID, client.DeviceID, connID) })
	})
	h.readClientFrames(ctx, socket, client, expiryTimer)
}

func (h *Handler) readFirstAuthFrame(ctx context.Context, socket *websocket.Conn) (auth.Claims, uuid.UUID, bool) {
	// A read deadline would drop the socket without telling the client why.
	timer := time.AfterFunc(h.opts.AuthTimeout, func() { closeWith(socket, CloseUnauthorized, "no auth frame in time") })
	typ, data, err := socket.Read(ctx)
	if !timer.Stop() || err != nil {
		return auth.Claims{}, uuid.Nil, false
	}
	if typ != websocket.MessageText {
		closeWith(socket, CloseUnauthorized, "the first frame must be an auth frame")
		return auth.Claims{}, uuid.Nil, false
	}
	claims, deviceID, code, reason := h.verifyAuthFrame(data)
	if code != 0 {
		h.log.Info("rejected a WebSocket", "reason", reason, "code", code)
		closeWith(socket, code, reason)
		return auth.Claims{}, uuid.Nil, false
	}
	return claims, deviceID, true
}

func (h *Handler) verifyAuthFrame(data []byte) (claims auth.Claims, deviceID uuid.UUID, code int, reason string) {
	var frame clientFrame
	if err := json.Unmarshal(data, &frame); err != nil || frame.Type != "auth" {
		return claims, deviceID, CloseUnauthorized, "the first frame must be an auth frame"
	}
	var payload authPayload
	if err := json.Unmarshal(frame.Data, &payload); err != nil || payload.Token == "" {
		return claims, deviceID, CloseUnauthorized, "the auth frame needs a token"
	}
	deviceID, err := uuid.Parse(payload.DeviceID)
	if err != nil {
		return claims, deviceID, CloseUnauthorized, "the auth frame needs a device_id that is a UUID"
	}
	claims, err = h.opts.Verifier.Verify(payload.Token)
	switch {
	case errors.Is(err, auth.ErrKeysUnavailable):
		// Not the client's fault: ask it to try again instead of treating the session as lost.
		return claims, deviceID, closeRetryLater, "cannot check tokens right now, try again"
	case err != nil:
		return claims, deviceID, CloseUnauthorized, "invalid token"
	}
	return claims, deviceID, 0, ""
}

func (h *Handler) readClientFrames(ctx context.Context, socket *websocket.Conn, client *hub.Conn, expiryTimer *time.Timer) {
	for {
		typ, data, err := socket.Read(ctx)
		if err != nil {
			h.log.Debug("read ended", "user_id", client.UserID, "status", int(websocket.CloseStatus(err)), "error", err)
			return
		}
		if typ != websocket.MessageText {
			continue
		}
		var frame clientFrame
		if json.Unmarshal(data, &frame) != nil {
			continue
		}
		switch frame.Type {
		case "auth":
			if !h.refreshToken(socket, client, data, expiryTimer) {
				return
			}
		case "ack":
			h.recordAck(client, frame.Data)
		}
	}
}

func (h *Handler) refreshToken(socket *websocket.Conn, client *hub.Conn, data []byte, expiryTimer *time.Timer) bool {
	claims, deviceID, code, reason := h.verifyAuthFrame(data)
	switch {
	case code == closeRetryLater:
		h.log.Warn("could not check a refreshed token; keeping the connection until the old one expires", "user_id", client.UserID)
	case code != 0:
		closeWith(socket, code, reason)
		return false
	case claims.UserID != client.UserID || deviceID != client.DeviceID:
		closeWith(socket, CloseUnauthorized, "the token is for another user or device")
		return false
	default:
		expiryTimer.Reset(time.Until(claims.Expires) + h.opts.ExpiryGrace)
	}
	return true
}

func (h *Handler) recordAck(client *hub.Conn, data json.RawMessage) {
	var payload ackPayload
	if json.Unmarshal(data, &payload) != nil {
		return
	}
	if eventID, err := uuid.Parse(payload.EventID); err == nil && h.opts.OnAck != nil {
		h.opts.OnAck(client.UserID, client.DeviceID, eventID)
	}
}

// This must stay the only writer of data frames.
func (h *Handler) writeQueuedFrames(ctx context.Context, cancel context.CancelFunc, socket *websocket.Conn, client *hub.Conn) {
	for {
		select {
		case <-ctx.Done():
			return
		case frame := <-client.Frames():
			wctx, wcancel := context.WithTimeout(ctx, h.opts.WriteTimeout)
			err := socket.Write(wctx, websocket.MessageText, frame)
			wcancel()
			if err != nil {
				h.log.Debug("write failed", "user_id", client.UserID, "error", err)
				cancel()
				return
			}
		}
	}
}

// Browsers answer pings by themselves.
func (h *Handler) pingUntilUnresponsive(ctx context.Context, cancel context.CancelFunc, socket *websocket.Conn, onPong func()) {
	ticker := time.NewTicker(h.opts.PingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pctx, pcancel := context.WithTimeout(ctx, h.opts.PongTimeout)
			err := socket.Ping(pctx)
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
