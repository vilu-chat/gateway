// Package hub keeps track of the open connections of each user and hands frames to them. It knows nothing about
// WebSockets or RabbitMQ: a connection is a bounded queue of frames plus a function that closes it, so other
// sources of frames can use it too.
package hub

import (
	"errors"
	"sync"

	"github.com/google/uuid"
)

// CloseSlowClient is the WebSocket close code for a client that did not keep up (policy violation).
const CloseSlowClient = 1008

// ErrTooManyConnections is returned by Add when the user already has the maximum number of connections.
var ErrTooManyConnections = errors.New("too many connections for this user")

// Conn is one connection of one user (one browser tab).
type Conn struct {
	UserID   uuid.UUID
	DeviceID uuid.UUID
	send     chan []byte
	closeFn  func(code int, reason string)
}

// NewConn makes a connection with room for buffer queued frames. closeFn must close the underlying connection
// and must be safe to call more than once and from any goroutine.
func NewConn(userID, deviceID uuid.UUID, buffer int, closeFn func(code int, reason string)) *Conn {
	return &Conn{UserID: userID, DeviceID: deviceID, send: make(chan []byte, buffer), closeFn: closeFn}
}

// Frames is what the connection's writer takes frames from.
func (c *Conn) Frames() <-chan []byte { return c.send }

// Close closes the underlying connection.
func (c *Conn) Close(code int, reason string) { c.closeFn(code, reason) }

// Hub is the set of connections, by user. It is safe for concurrent use.
type Hub struct {
	maxPerUser int
	mu         sync.RWMutex
	conns      map[uuid.UUID]map[*Conn]struct{}
}

// New makes a hub that allows maxPerUser connections per user.
func New(maxPerUser int) *Hub {
	return &Hub{maxPerUser: maxPerUser, conns: make(map[uuid.UUID]map[*Conn]struct{})}
}

// Add registers a connection, or returns ErrTooManyConnections.
func (h *Hub) Add(c *Conn) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	set := h.conns[c.UserID]
	if len(set) >= h.maxPerUser {
		return ErrTooManyConnections
	}
	if set == nil {
		set = make(map[*Conn]struct{})
		h.conns[c.UserID] = set
	}
	set[c] = struct{}{}
	return nil
}

// Remove forgets a connection. It is safe to call for one that was never added or is already gone.
func (h *Hub) Remove(c *Conn) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if set := h.conns[c.UserID]; set != nil {
		delete(set, c)
		if len(set) == 0 {
			delete(h.conns, c.UserID)
		}
	}
}

// SendToUser queues the frame on every connection of the user and returns how many took it. It never blocks:
// a connection whose queue is full is a slow client, and is closed so that it cannot hold anything up. It
// reconnects and catches up over REST.
func (h *Hub) SendToUser(userID uuid.UUID, frame []byte) int {
	h.mu.RLock()
	targets := make([]*Conn, 0, len(h.conns[userID]))
	for c := range h.conns[userID] {
		targets = append(targets, c)
	}
	h.mu.RUnlock()

	delivered := 0
	for _, c := range targets {
		select {
		case c.send <- frame:
			delivered++
		default:
			// Closing waits for the peer, so never do it here.
			go c.Close(CloseSlowClient, "too slow")
		}
	}
	return delivered
}

// CloseAll closes every connection, for example with 1001 when the gateway is shutting down.
func (h *Hub) CloseAll(code int, reason string) {
	h.mu.RLock()
	var all []*Conn
	for _, set := range h.conns {
		for c := range set {
			all = append(all, c)
		}
	}
	h.mu.RUnlock()
	for _, c := range all {
		go c.Close(code, reason)
	}
}

// Counts returns the number of users that are connected and the number of connections.
func (h *Hub) Counts() (users, connections int) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for _, set := range h.conns {
		connections += len(set)
	}
	return len(h.conns), connections
}

// Connected reports whether the user has at least one connection.
func (h *Hub) Connected(userID uuid.UUID) bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.conns[userID]) > 0
}
