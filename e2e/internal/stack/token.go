package stack

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"time"
)

// Scopes understood by mcp-gateway.
const (
	ScopeReadERP       = "read:erp"
	ScopeReadLakehouse = "read:lakehouse"
)

// MintToken signs an HS256 JWT with the claim set mcp-gateway verifies
// (sub, scopes, iat, exp; see mcp-gateway/internal/auth).
func (c *Client) MintToken(subject string, scopes []string, ttl time.Duration) (string, error) {
	return MintToken(c.JWTSecret, subject, scopes, ttl)
}

// MintToken signs an HS256 JWT with secret.
func MintToken(secret, subject string, scopes []string, ttl time.Duration) (string, error) {
	now := time.Now().Unix()
	header, err := json.Marshal(map[string]string{"alg": "HS256", "typ": "JWT"})
	if err != nil {
		return "", err
	}
	claims, err := json.Marshal(struct {
		Subject   string   `json:"sub"`
		Scopes    []string `json:"scopes"`
		IssuedAt  int64    `json:"iat"`
		ExpiresAt int64    `json:"exp"`
	}{subject, scopes, now, now + int64(ttl/time.Second)})
	if err != nil {
		return "", err
	}
	enc := base64.RawURLEncoding
	signingInput := enc.EncodeToString(header) + "." + enc.EncodeToString(claims)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(signingInput))
	return signingInput + "." + enc.EncodeToString(mac.Sum(nil)), nil
}
