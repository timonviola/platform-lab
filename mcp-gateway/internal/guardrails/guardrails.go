// Package guardrails implements SQL safety checks for query_lakehouse,
// independent of whatever Trino itself enforces. Error messages are returned
// verbatim to the caller, so they name the rule that was violated.
package guardrails

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

// disallowedKeywords blocks mutating, DDL, DCL and procedure-call statements
// anywhere in the query, not just as the leading token.
var disallowedKeywords = []string{
	"INSERT", "UPDATE", "DELETE", "DROP", "ALTER", "CREATE",
	"TRUNCATE", "MERGE", "GRANT", "REVOKE", "EXEC", "EXECUTE", "CALL",
}

// Rejection reasons, used as the low-cardinality reason label on
// gateway.guardrail.rejected.
const (
	ReasonEmpty             = "empty"
	ReasonStackedStatements = "stacked_statements"
	ReasonNotSelect         = "not_select"
	ReasonDisallowedKeyword = "disallowed_keyword"
)

// RejectionError is returned by Validate. Error() is the caller-facing
// message; Reason is a fixed label for metrics.
type RejectionError struct {
	Reason string
	msg    string
}

func (e *RejectionError) Error() string { return e.msg }

func reject(reason, format string, args ...any) error {
	return &RejectionError{Reason: reason, msg: fmt.Sprintf(format, args...)}
}

var limitClauseRe = regexp.MustCompile(`(?i)\bLIMIT\s+(\d+)\b`)
var wordRe = regexp.MustCompile(`[A-Za-z_][A-Za-z0-9_]*`)

// Validate checks sql is a single, read-only SELECT/WITH statement with no
// disallowed keywords, then injects or caps a LIMIT clause at maxRows.
// Returns the (possibly rewritten) safe SQL, or an error describing the
// rejection reason (suitable to surface directly to the caller, no stack traces).
func Validate(sqlText string, maxRows int) (string, error) {
	trimmed := strings.TrimSpace(sqlText)
	if trimmed == "" {
		return "", reject(ReasonEmpty, "sql must not be empty")
	}

	// Reject stacked statements: a ';' anywhere except as a single trailing
	// terminator is treated as an attempt to smuggle a second statement.
	body := trimmed
	if strings.HasSuffix(body, ";") {
		body = strings.TrimSuffix(body, ";")
		body = strings.TrimRight(body, " \t\n\r")
	}
	if strings.Contains(body, ";") {
		return "", reject(ReasonStackedStatements, "stacked/multiple statements are not allowed")
	}

	leadingToken := firstWord(body)
	upperLeading := strings.ToUpper(leadingToken)
	if upperLeading != "SELECT" && upperLeading != "WITH" {
		return "", reject(ReasonNotSelect, "only read-only SELECT statements are allowed (got leading token %q)", leadingToken)
	}

	for _, word := range wordRe.FindAllString(body, -1) {
		upper := strings.ToUpper(word)
		for _, bad := range disallowedKeywords {
			if upper == bad {
				return "", reject(ReasonDisallowedKeyword, "disallowed keyword %q is not permitted in query_lakehouse", word)
			}
		}
	}

	return injectOrCapLimit(body, maxRows), nil
}

func firstWord(s string) string {
	m := wordRe.FindString(strings.TrimSpace(s))
	return m
}

func injectOrCapLimit(sqlText string, maxRows int) string {
	if loc := limitClauseRe.FindStringSubmatchIndex(sqlText); loc != nil {
		existing, err := strconv.Atoi(sqlText[loc[2]:loc[3]])
		if err == nil && existing > maxRows {
			return sqlText[:loc[2]] + strconv.Itoa(maxRows) + sqlText[loc[3]:]
		}
		return sqlText
	}
	return fmt.Sprintf("%s LIMIT %d", sqlText, maxRows)
}
