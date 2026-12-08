package guardrails

import (
	"strings"
	"testing"
)

func TestValidateRejectsNonSelect(t *testing.T) {
	_, err := Validate("DROP TABLE gold.batch_failures", 500)
	if err == nil {
		t.Fatal("expected error for non-SELECT statement")
	}
	if !strings.Contains(err.Error(), "DROP") {
		t.Errorf("expected error to mention leading token DROP, got: %v", err)
	}
}

func TestValidateRejectsDisallowedKeywordMidQuery(t *testing.T) {
	_, err := Validate("SELECT * FROM gold.t WHERE 1=1; DELETE FROM gold.t", 500)
	if err == nil {
		t.Fatal("expected error for stacked statement")
	}
}

func TestValidateRejectsStackedStatements(t *testing.T) {
	_, err := Validate("SELECT 1; SELECT 2", 500)
	if err == nil {
		t.Fatal("expected error for stacked statements")
	}
}

func TestValidateAllowsTrailingSemicolon(t *testing.T) {
	out, err := Validate("SELECT * FROM gold.batch_failures;", 500)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(out, "LIMIT 500") {
		t.Errorf("expected LIMIT injected, got: %q", out)
	}
}

func TestValidateInjectsLimitWhenMissing(t *testing.T) {
	out, err := Validate("SELECT * FROM gold.order_invoice_reconciliation", 500)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.HasSuffix(out, "LIMIT 500") {
		t.Errorf("expected LIMIT 500 appended, got: %q", out)
	}
}

func TestValidateCapsExistingLimitAboveMax(t *testing.T) {
	out, err := Validate("SELECT * FROM gold.t LIMIT 100000", 500)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(out, "LIMIT 500") || strings.Contains(out, "100000") {
		t.Errorf("expected LIMIT capped to 500, got: %q", out)
	}
}

func TestValidateLeavesExistingLimitBelowMax(t *testing.T) {
	out, err := Validate("SELECT * FROM gold.t LIMIT 10", 500)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(out, "LIMIT 10") {
		t.Errorf("expected LIMIT 10 preserved, got: %q", out)
	}
}

func TestValidateAllowsWithCTE(t *testing.T) {
	_, err := Validate("WITH t AS (SELECT 1 AS x) SELECT * FROM t", 500)
	if err != nil {
		t.Fatalf("unexpected error for WITH query: %v", err)
	}
}

func TestValidateRejectsEmpty(t *testing.T) {
	if _, err := Validate("   ", 500); err == nil {
		t.Fatal("expected error for empty sql")
	}
}
