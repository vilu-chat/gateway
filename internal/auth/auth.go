// Package auth validates the access tokens that clients send in their first WebSocket frame. The rules match
// the Flask services: RS256 only, signature through the identity provider's JWKS, and iss, aud and exp checked.
package auth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/MicahParks/jwkset"
	"github.com/MicahParks/keyfunc/v3"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

var (
	// ErrInvalidToken means the token itself is bad: malformed, wrongly signed, expired, or for another issuer
	// or audience. Retrying with the same token cannot help.
	ErrInvalidToken = errors.New("invalid token")
	// ErrKeysUnavailable means the signing key could not be found: the identity provider's key set has not been
	// fetched yet, or the token is signed with a key that is not in it. This is not the user's fault (the key
	// set may be mid-rotation, or the provider may be down), so callers ask the client to retry rather than to
	// log out.
	ErrKeysUnavailable = errors.New("signing keys unavailable")
)

// Claims are the parts of a valid token the gateway uses.
type Claims struct {
	UserID  uuid.UUID // the Keycloak sub
	Expires time.Time
}

// Options configures NewVerifier.
type Options struct {
	JWKSURL  string
	Issuer   string
	Audience string
	// RefreshInterval is how often the key set is fetched again (default one minute). A key that was rotated in
	// is picked up after at most this long.
	RefreshInterval time.Duration
	Logger          *slog.Logger
}

// Verifier checks tokens. It is safe for concurrent use.
type Verifier struct {
	keys     keyfunc.Keyfunc
	issuer   string
	audience string
}

// NewVerifier starts fetching the key set in the background and returns at once, so the gateway starts even
// when the identity provider is slow or down. Until the first fetch succeeds, Verify returns ErrKeysUnavailable.
// The background refresh stops when ctx is cancelled.
func NewVerifier(ctx context.Context, opts Options) (*Verifier, error) {
	if opts.RefreshInterval <= 0 {
		opts.RefreshInterval = time.Minute
	}
	log := opts.Logger
	if log == nil {
		log = slog.Default()
	}
	storage, err := jwkset.NewStorageFromHTTP(opts.JWKSURL, jwkset.HTTPClientStorageOptions{
		Ctx:                       ctx,
		HTTPTimeout:               10 * time.Second,
		NoErrorReturnFirstHTTPReq: true,
		RefreshInterval:           opts.RefreshInterval,
		RefreshErrorHandler: func(_ context.Context, err error) {
			log.Warn("could not fetch the signing keys", "component", "auth", "error", err)
		},
	})
	if err != nil {
		return nil, fmt.Errorf("auth: key set: %w", err)
	}
	keys, err := keyfunc.New(keyfunc.Options{Ctx: ctx, Storage: storage})
	if err != nil {
		return nil, fmt.Errorf("auth: keyfunc: %w", err)
	}
	return &Verifier{keys: keys, issuer: opts.Issuer, audience: opts.Audience}, nil
}

// Verify checks the signature (RS256 only), the issuer, the audience and the expiry (a few seconds of clock
// leeway), and that sub is a UUID.
func (v *Verifier) Verify(raw string) (Claims, error) {
	token, err := jwt.Parse(raw, v.keys.Keyfunc,
		jwt.WithValidMethods([]string{"RS256"}),
		jwt.WithIssuer(v.issuer),
		jwt.WithAudience(v.audience),
		jwt.WithExpirationRequired(),
		jwt.WithLeeway(5*time.Second),
	)
	if err != nil {
		if errors.Is(err, jwt.ErrTokenUnverifiable) { // the key lookup failed
			return Claims{}, fmt.Errorf("%w: %v", ErrKeysUnavailable, err)
		}
		return Claims{}, fmt.Errorf("%w: %v", ErrInvalidToken, err)
	}
	subject, err := token.Claims.GetSubject()
	if err != nil {
		return Claims{}, fmt.Errorf("%w: %v", ErrInvalidToken, err)
	}
	userID, err := uuid.Parse(subject)
	if err != nil {
		return Claims{}, fmt.Errorf("%w: sub is not a UUID", ErrInvalidToken)
	}
	expires, err := token.Claims.GetExpirationTime()
	if err != nil || expires == nil {
		return Claims{}, fmt.Errorf("%w: no expiry", ErrInvalidToken)
	}
	return Claims{UserID: userID, Expires: expires.Time}, nil
}
