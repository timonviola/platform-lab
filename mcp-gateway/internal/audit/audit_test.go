package audit

import (
	"errors"
	"path/filepath"
	"testing"
)

func TestRecordAndTailWriteOnePerCall(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "audit.db")

	log, err := Open(logPath)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer log.Close()

	if err := log.Record(Entry{Subject: "alice", Tool: "get_erp_order", Args: map[string]string{"order_id": "1001"}, Status: StatusOK, ResultSize: 42}); err != nil {
		t.Fatalf("Record ok: %v", err)
	}
	if err := log.Record(Entry{Subject: "alice", Tool: "replay_event", Status: StatusDeniedScope, Err: errors.New("missing scope")}); err != nil {
		t.Fatalf("Record denied: %v", err)
	}

	rows, err := log.Tail(10)
	if err != nil {
		t.Fatalf("Tail: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("expected 2 rows, got %d", len(rows))
	}
	// newest first
	if rows[0].Tool != "replay_event" || rows[0].Status != StatusDeniedScope {
		t.Errorf("unexpected newest row: %+v", rows[0])
	}
	if rows[0].Error == nil || *rows[0].Error != "missing scope" {
		t.Errorf("expected error message recorded, got %+v", rows[0].Error)
	}
	if rows[1].Tool != "get_erp_order" || rows[1].Status != StatusOK {
		t.Errorf("unexpected second row: %+v", rows[1])
	}
}

func TestRecordTruncatesLongArgs(t *testing.T) {
	dir := t.TempDir()
	log, err := Open(filepath.Join(dir, "audit.db"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer log.Close()

	longVal := make([]byte, maxArgsLen*2)
	for i := range longVal {
		longVal[i] = 'x'
	}
	if err := log.Record(Entry{Subject: "alice", Tool: "query_lakehouse", Args: map[string]string{"sql": string(longVal)}, Status: StatusOK}); err != nil {
		t.Fatalf("Record: %v", err)
	}

	rows, err := log.Tail(1)
	if err != nil {
		t.Fatalf("Tail: %v", err)
	}
	if len(rows[0].ArgsJSON) > maxArgsLen {
		t.Errorf("expected args_json truncated to <= %d chars, got %d", maxArgsLen, len(rows[0].ArgsJSON))
	}
}
