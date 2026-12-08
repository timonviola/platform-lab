package auth

import (
	"testing"
	"time"
)

func TestIssueAndVerifyRoundTrip(t *testing.T) {
	issuer := NewIssuer("test-secret")
	tok, err := issuer.Issue("alice", []string{"read:erp", "read:lakehouse"}, time.Hour)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	claims, err := issuer.Verify(tok)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if claims.Subject != "alice" {
		t.Errorf("subject = %q, want alice", claims.Subject)
	}
	if !claims.HasScope("read:erp") || !claims.HasScope("read:lakehouse") {
		t.Errorf("expected both scopes present, got %v", claims.Scopes)
	}
	if claims.HasScope("admin:replay") {
		t.Errorf("unexpected scope admin:replay present")
	}
}

func TestVerifyRejectsWrongSecret(t *testing.T) {
	issuer := NewIssuer("secret-a")
	tok, err := issuer.Issue("bob", []string{"read:erp"}, time.Hour)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	other := NewIssuer("secret-b")
	if _, err := other.Verify(tok); err == nil {
		t.Fatal("expected verification to fail with a different secret, got nil error")
	}
}

func TestVerifyRejectsExpiredToken(t *testing.T) {
	issuer := NewIssuer("test-secret")
	tok, err := issuer.Issue("carol", []string{"read:erp"}, -time.Minute)
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if _, err := issuer.Verify(tok); err == nil {
		t.Fatal("expected verification to fail for expired token, got nil error")
	}
}

func TestRequireScopeAllowedAndDenied(t *testing.T) {
	claims := &Claims{Scopes: []string{"read:erp"}}
	claims.Subject = "alice"

	if err := RequireScope(claims, "read:erp"); err != nil {
		t.Errorf("expected scope to be allowed, got error: %v", err)
	}
	err := RequireScope(claims, "admin:replay")
	if err == nil {
		t.Fatal("expected error for missing scope, got nil")
	}
}
