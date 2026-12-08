// Package audit implements an append-only SQLite audit log, one row per tool
// call regardless of outcome (schema in README.md). Uses modernc.org/sqlite
// (pure Go, no CGO) so the binary builds statically for a distroless image.
package audit

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	_ "modernc.org/sqlite"
)

// Status values recorded per call in audit_log.status.
const (
	StatusOK           = "ok"
	StatusDeniedScope  = "denied_scope"
	StatusRateLimited  = "rate_limited"
	StatusInvalidInput = "invalid_input"
	StatusError        = "error"
)

const maxArgsLen = 2000

// Log is an append-only audit log backed by a SQLite file.
type Log struct {
	db *sql.DB
}

// Open creates/opens the SQLite file at path and ensures the audit_log table exists.
func Open(path string) (*Log, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open audit db: %w", err)
	}
	// SQLite + modernc driver: single writer is simplest/safest for an append-only log.
	db.SetMaxOpenConns(1)

	const schema = `
CREATE TABLE IF NOT EXISTS audit_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT NOT NULL,
    subject TEXT NOT NULL,
    tool TEXT NOT NULL,
    args_json TEXT NOT NULL,
    status TEXT NOT NULL,
    result_size INTEGER NOT NULL,
    latency_ms REAL NOT NULL,
    error TEXT
);`
	if _, err := db.Exec(schema); err != nil {
		db.Close()
		return nil, fmt.Errorf("create audit_log table: %w", err)
	}
	return &Log{db: db}, nil
}

// Close closes the underlying database handle.
func (l *Log) Close() error {
	return l.db.Close()
}

// Entry is one audit-log row to be recorded.
type Entry struct {
	Subject    string
	Tool       string
	Args       any
	Status     string
	ResultSize int
	Latency    time.Duration
	Err        error
}

// Record writes one append-only row for the given call outcome. Never
// returns an error to the caller's hot path beyond logging it; a failure to
// audit-log should not be silently ignored, but it also must not change tool
// call results, so callers should log the returned error, not act on it.
func (l *Log) Record(e Entry) error {
	argsJSON, err := json.Marshal(e.Args)
	if err != nil {
		argsJSON = []byte(fmt.Sprintf(`{"marshal_error":%q}`, err.Error()))
	}
	truncated := string(argsJSON)
	if len(truncated) > maxArgsLen {
		truncated = truncated[:maxArgsLen]
	}

	var errMsg sql.NullString
	if e.Err != nil {
		errMsg = sql.NullString{String: e.Err.Error(), Valid: true}
	}

	_, err = l.db.Exec(
		`INSERT INTO audit_log (ts, subject, tool, args_json, status, result_size, latency_ms, error)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		time.Now().UTC().Format(time.RFC3339Nano),
		e.Subject,
		e.Tool,
		truncated,
		e.Status,
		e.ResultSize,
		float64(e.Latency.Microseconds())/1000.0,
		errMsg,
	)
	return err
}

// Row is one record read back from the audit log (for the tail/debug endpoint).
type Row struct {
	ID         int64   `json:"id"`
	TS         string  `json:"ts"`
	Subject    string  `json:"subject"`
	Tool       string  `json:"tool"`
	ArgsJSON   string  `json:"args_json"`
	Status     string  `json:"status"`
	ResultSize int     `json:"result_size"`
	LatencyMs  float64 `json:"latency_ms"`
	Error      *string `json:"error"`
}

// Tail returns the n most recent rows, newest first.
func (l *Log) Tail(n int) ([]Row, error) {
	rows, err := l.db.Query(
		`SELECT id, ts, subject, tool, args_json, status, result_size, latency_ms, error
		 FROM audit_log ORDER BY id DESC LIMIT ?`, n)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Row
	for rows.Next() {
		var r Row
		var errMsg sql.NullString
		if err := rows.Scan(&r.ID, &r.TS, &r.Subject, &r.Tool, &r.ArgsJSON, &r.Status, &r.ResultSize, &r.LatencyMs, &errMsg); err != nil {
			return nil, err
		}
		if errMsg.Valid {
			r.Error = &errMsg.String
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
