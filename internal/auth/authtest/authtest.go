// Package authtest is a stand-in identity provider for tests: a signing key and a JWKS endpoint.
package authtest

import (
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
)

const (
	Issuer   = "http://localhost:8081/realms/chat"
	Audience = "chat-api"
	KID      = "test-key"
)

// Provider serves its public key at JWKSURL and signs tokens with the private one.
type Provider struct {
	Key     *rsa.PrivateKey
	JWKSURL string
	down    atomic.Bool
}

// New starts the JWKS endpoint; it is closed when the test ends.
func New(t testing.TB) *Provider {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	p := &Provider{Key: key}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if p.down.Load() {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{PublicJWK(&key.PublicKey, KID)}})
	}))
	t.Cleanup(srv.Close)
	p.JWKSURL = srv.URL
	return p
}

// SetDown makes the JWKS endpoint answer 503 (or work again).
func (p *Provider) SetDown(down bool) { p.down.Store(down) }

// PublicJWK is the JWKS entry for a public key.
func PublicJWK(pub *rsa.PublicKey, kid string) map[string]string {
	e := big.NewInt(int64(pub.E)).Bytes()
	return map[string]string{
		"kty": "RSA", "use": "sig", "alg": "RS256", "kid": kid,
		"n": base64.RawURLEncoding.EncodeToString(pub.N.Bytes()),
		"e": base64.RawURLEncoding.EncodeToString(e),
	}
}

// Token signs a valid token for sub that expires in an hour. Each change is applied to the claims first;
// set a claim to nil to remove it.
func (p *Provider) Token(t testing.TB, sub uuid.UUID, changes ...func(jwt.MapClaims)) string {
	t.Helper()
	return p.TokenWithKey(t, p.Key, KID, sub, changes...)
}

// TokenWithKey is Token with another key and kid, for tokens that must be rejected.
func (p *Provider) TokenWithKey(t testing.TB, key *rsa.PrivateKey, kid string, sub uuid.UUID, changes ...func(jwt.MapClaims)) string {
	t.Helper()
	claims := jwt.MapClaims{
		"iss": Issuer, "aud": Audience, "sub": sub.String(),
		"iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(),
		"name": "Test User", "preferred_username": "test",
	}
	for _, change := range changes {
		change(claims)
	}
	for k, v := range claims {
		if v == nil {
			delete(claims, k)
		}
	}
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	token.Header["kid"] = kid
	signed, err := token.SignedString(key)
	if err != nil {
		t.Fatal(err)
	}
	return signed
}
