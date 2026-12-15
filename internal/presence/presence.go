// Package presence records which users have an open socket, in Redis, so that other services (the notification
// service) can tell an online user from an offline one.
//
// Layout: presence:{user_id} is a sorted set. A member is "{device_id}:{conn_id}" and its score is the unix time
// at which it stops counting as online. A connection renews its score on every pong, so a gateway that crashes
// without cleaning up leaves entries that simply expire. Readers count only members whose score is in the future.
package presence

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	// MemberTTL is how long a connection counts as online after its last renewal. It is three ping intervals, so
	// two missed renewals are forgiven.
	MemberTTL = 90 * time.Second
	// KeyTTL removes the whole set for a user that vanished. It outlasts MemberTTL.
	KeyTTL = 120 * time.Second

	opTimeout = 500 * time.Millisecond
	// retryAfter is how long Redis is left alone after a failure. A Redis outage must not slow down every
	// connect and ping with a timeout.
	retryAfter = 5 * time.Second
	logEvery   = 30 * time.Second
)

// Key is the Redis key of a user's presence set.
func Key(userID uuid.UUID) string { return "presence:" + userID.String() }

func member(deviceID, connID uuid.UUID) string { return deviceID.String() + ":" + connID.String() }

// Store writes presence to Redis. Presence is best effort: a Redis outage never affects sockets, so no method
// returns an error. Failures are logged (rarely) and Redis is skipped for a few seconds.
type Store struct {
	rdb *redis.Client
	log *slog.Logger
	now func() time.Time

	mu        sync.Mutex
	downUntil time.Time
	lastLog   time.Time
}

// New connects lazily: an unreachable Redis does not fail startup.
func New(redisURL string, log *slog.Logger) (*Store, error) {
	opts, err := redis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("presence: invalid REDIS_URL: %w", err)
	}
	opts.DialTimeout = opTimeout
	opts.ReadTimeout = opTimeout
	opts.WriteTimeout = opTimeout
	opts.MaxRetries = -1 // the Store does its own backing off
	return &Store{rdb: redis.NewClient(opts), log: log, now: time.Now}, nil
}

// Online marks a connection as online. Renew does the same, and both are safe to repeat.
func (s *Store) Online(userID, deviceID, connID uuid.UUID) { s.Renew(userID, deviceID, connID) }

// Renew extends a connection's life by MemberTTL and drops expired members of the same user.
func (s *Store) Renew(userID, deviceID, connID uuid.UUID) {
	now := s.now()
	key := Key(userID)
	s.do("renew", func(ctx context.Context) error {
		_, err := s.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
			p.ZRemRangeByScore(ctx, key, "-inf", unix(now))
			p.ZAdd(ctx, key, redis.Z{Score: float64(now.Add(MemberTTL).Unix()), Member: member(deviceID, connID)})
			p.Expire(ctx, key, KeyTTL)
			return nil
		})
		return err
	})
}

// Offline removes a connection. Call it when the socket closes.
func (s *Store) Offline(userID, deviceID, connID uuid.UUID) {
	s.do("offline", func(ctx context.Context) error {
		return s.rdb.ZRem(ctx, Key(userID), member(deviceID, connID)).Err()
	})
}

// AckTTL is how long an ack is remembered. The notification service looks for it within a few seconds.
const AckTTL = 60 * time.Second

// AckKey is the Redis key of the devices of a user that confirmed an event.
func AckKey(eventID, userID uuid.UUID) string {
	return "ack:" + eventID.String() + ":" + userID.String()
}

// Ack records that a device showed an event while the page was visible, so the notification service skips the
// push for it.
func (s *Store) Ack(userID, deviceID, eventID uuid.UUID) {
	key := AckKey(eventID, userID)
	s.do("ack", func(ctx context.Context) error {
		_, err := s.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
			p.SAdd(ctx, key, deviceID.String())
			p.Expire(ctx, key, AckTTL)
			return nil
		})
		return err
	})
}

// Ping is the readiness check. It always asks Redis, even while writes are being skipped.
func (s *Store) Ping(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, opTimeout*2)
	defer cancel()
	if err := s.rdb.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("redis: %w", err)
	}
	return nil
}

// Close releases the connection pool.
func (s *Store) Close() error { return s.rdb.Close() }

func unix(t time.Time) string { return strconv.FormatInt(t.Unix(), 10) }

func (s *Store) do(what string, f func(ctx context.Context) error) {
	s.mu.Lock()
	skip := s.now().Before(s.downUntil)
	s.mu.Unlock()
	if skip {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	err := f(ctx)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err == nil || errors.Is(err, redis.Nil) {
		if !s.downUntil.IsZero() {
			s.downUntil = time.Time{}
			s.log.Info("redis is back, presence resumes", "component", "presence")
		}
		return
	}
	s.downUntil = s.now().Add(retryAfter)
	if s.now().Sub(s.lastLog) >= logEvery {
		s.lastLog = s.now()
		s.log.Warn("presence not recorded; redis unavailable", "component", "presence", "op", what, "error", err)
	}
}
