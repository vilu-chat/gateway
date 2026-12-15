package auth_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"

	"github.com/vilu-chat/gateway/internal/auth"
	"github.com/vilu-chat/gateway/internal/auth/authtest"
)

var anna = uuid.MustParse("0b1f6a4e-5c1d-4e8a-9a57-3f2d8c1a0001")

func newVerifier(t *testing.T, p *authtest.Provider) *auth.Verifier {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	v, err := auth.NewVerifier(ctx, auth.Options{
		JWKSURL: p.JWKSURL, Issuer: authtest.Issuer, Audience: authtest.Audience,
		RefreshInterval: 50 * time.Millisecond, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// waitForKeys returns once the background fetch has loaded the key set.
func waitForKeys(t *testing.T, p *authtest.Provider, v *auth.Verifier) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := v.Verify(p.Token(t, anna)); !errors.Is(err, auth.ErrKeysUnavailable) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("the key set was never loaded")
}

func TestVerifyAcceptsAValidToken(t *testing.T) {
	p := authtest.New(t)
	v := newVerifier(t, p)
	waitForKeys(t, p, v)

	exp := time.Now().Add(30 * time.Minute).Truncate(time.Second)
	claims, err := v.Verify(p.Token(t, anna, func(c jwt.MapClaims) { c["exp"] = exp.Unix() }))
	if err != nil {
		t.Fatal(err)
	}
	if claims.UserID != anna || !claims.Expires.Equal(exp) {
		t.Fatalf("claims = %+v", claims)
	}
}

func TestVerifyAcceptsAnAudienceList(t *testing.T) {
	p := authtest.New(t)
	v := newVerifier(t, p)
	waitForKeys(t, p, v)
	token := p.Token(t, anna, func(c jwt.MapClaims) { c["aud"] = []string{"account", authtest.Audience} })
	if _, err := v.Verify(token); err != nil {
		t.Fatal(err)
	}
}

func TestVerifyRejects(t *testing.T) {
	p := authtest.New(t)
	v := newVerifier(t, p)
	waitForKeys(t, p, v)

	other, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	hs256, err := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"iss": authtest.Issuer, "aud": authtest.Audience, "sub": anna.String(),
		"exp": time.Now().Add(time.Hour).Unix(),
	}).SignedString(p.Key.PublicKey.N.Bytes()) // an attacker's "HMAC with the public key" token
	if err != nil {
		t.Fatal(err)
	}
	none, err := jwt.NewWithClaims(jwt.SigningMethodNone, jwt.MapClaims{
		"iss": authtest.Issuer, "aud": authtest.Audience, "sub": anna.String(),
		"exp": time.Now().Add(time.Hour).Unix(),
	}).SignedString(jwt.UnsafeAllowNoneSignatureType)
	if err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name  string
		token string
		want  error
	}{
		{"empty", "", auth.ErrInvalidToken},
		{"garbage", "not.a.token", auth.ErrInvalidToken},
		{"expired", p.Token(t, anna, func(c jwt.MapClaims) { c["exp"] = time.Now().Add(-time.Minute).Unix() }), auth.ErrInvalidToken},
		{"no expiry", p.Token(t, anna, func(c jwt.MapClaims) { c["exp"] = nil }), auth.ErrInvalidToken},
		{"wrong issuer", p.Token(t, anna, func(c jwt.MapClaims) { c["iss"] = "http://evil.example/realms/chat" }), auth.ErrInvalidToken},
		{"wrong audience", p.Token(t, anna, func(c jwt.MapClaims) { c["aud"] = "something-else" }), auth.ErrInvalidToken},
		{"no audience", p.Token(t, anna, func(c jwt.MapClaims) { c["aud"] = nil }), auth.ErrInvalidToken},
		{"sub is not a uuid", p.Token(t, anna, func(c jwt.MapClaims) { c["sub"] = "42" }), auth.ErrInvalidToken},
		{"no sub", p.Token(t, anna, func(c jwt.MapClaims) { c["sub"] = nil }), auth.ErrInvalidToken},
		{"signed by another key", p.TokenWithKey(t, other, authtest.KID, anna), auth.ErrInvalidToken},
		{"HS256 with the public key as secret", hs256, auth.ErrInvalidToken},
		{"alg none", none, auth.ErrInvalidToken},
		// A key id that is not in the key set may be a rotation the gateway has not seen yet.
		{"unknown kid", p.TokenWithKey(t, other, "rotated-key", anna), auth.ErrKeysUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := v.Verify(tt.token); !errors.Is(err, tt.want) {
				t.Fatalf("err = %v, want %v", err, tt.want)
			}
		})
	}
}

func TestVerifyAllowsALittleClockSkew(t *testing.T) {
	p := authtest.New(t)
	v := newVerifier(t, p)
	waitForKeys(t, p, v)
	token := p.Token(t, anna, func(c jwt.MapClaims) { c["exp"] = time.Now().Add(-2 * time.Second).Unix() })
	if _, err := v.Verify(token); err != nil {
		t.Fatalf("a token that expired 2 s ago should pass with leeway: %v", err)
	}
}

func TestStartsWhileTheProviderIsDownAndRecovers(t *testing.T) {
	p := authtest.New(t)
	p.SetDown(true)
	v := newVerifier(t, p) // must not fail or block

	if _, err := v.Verify(p.Token(t, anna)); !errors.Is(err, auth.ErrKeysUnavailable) {
		t.Fatalf("err = %v, want ErrKeysUnavailable while the provider is down", err)
	}
	p.SetDown(false)
	waitForKeys(t, p, v)
	if _, err := v.Verify(p.Token(t, anna)); err != nil {
		t.Fatalf("after the provider came back: %v", err)
	}
}
