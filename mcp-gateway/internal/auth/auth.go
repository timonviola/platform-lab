// Package auth implements HMAC-signed (HS256) JWTs carrying a `scopes` claim.
// The signing secret is sourced via internal/config (k8s Secret
// file mount in production, dev-only env var / hardcoded fallback locally).
package auth

import (
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

// Claims is the JWT payload shape: standard registered claims plus a `scopes` array.
type Claims struct {
	Scopes []string `json:"scopes"`
	jwt.RegisteredClaims
}

// ErrMissingScope is returned by RequireScope when the subject's token lacks it.
var ErrMissingScope = errors.New("missing required scope")

// Issuer mints and verifies tokens against a single shared HMAC secret.
type Issuer struct {
	secret []byte
}

// NewIssuer builds an Issuer from a raw secret string.
func NewIssuer(secret string) *Issuer {
	return &Issuer{secret: []byte(secret)}
}

// Issue mints a signed JWT for subject with the given scopes and TTL.
func (i *Issuer) Issue(subject string, scopes []string, ttl time.Duration) (string, error) {
	now := time.Now().UTC()
	claims := Claims{
		Scopes: scopes,
		RegisteredClaims: jwt.RegisteredClaims{
			Subject:   subject,
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(ttl)),
		},
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	return tok.SignedString(i.secret)
}

// Verify parses and validates a bearer token string, returning its claims.
func (i *Issuer) Verify(tokenString string) (*Claims, error) {
	claims := &Claims{}
	tok, err := jwt.ParseWithClaims(tokenString, claims, func(t *jwt.Token) (interface{}, error) {
		if _, ok := t.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, fmt.Errorf("unexpected signing method: %v", t.Method)
		}
		return i.secret, nil
	})
	if err != nil {
		return nil, err
	}
	if !tok.Valid {
		return nil, errors.New("invalid token")
	}
	return claims, nil
}

// HasScope reports whether claims grants the given scope.
func (c *Claims) HasScope(scope string) bool {
	for _, s := range c.Scopes {
		if s == scope {
			return true
		}
	}
	return false
}

// RequireScope returns ErrMissingScope wrapped with context if claims lacks scope.
func RequireScope(c *Claims, scope string) error {
	if c == nil || !c.HasScope(scope) {
		subj := "unknown"
		if c != nil {
			subj = c.Subject
		}
		return fmt.Errorf("%w: subject %q lacks required scope %q", ErrMissingScope, subj, scope)
	}
	return nil
}
