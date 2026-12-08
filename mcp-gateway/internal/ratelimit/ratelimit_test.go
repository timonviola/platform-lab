package ratelimit

import "testing"

func TestAllowsUpToCapacityThenBlocks(t *testing.T) {
	l := New(map[string]int{"read:erp": 3})

	for i := 0; i < 3; i++ {
		if !l.Allow("alice", "read:erp") {
			t.Fatalf("call %d: expected allowed, got blocked", i+1)
		}
	}
	if l.Allow("alice", "read:erp") {
		t.Fatal("4th call: expected blocked, got allowed")
	}
}

func TestPerSubjectIsolation(t *testing.T) {
	l := New(map[string]int{"read:erp": 1})

	if !l.Allow("alice", "read:erp") {
		t.Fatal("alice's first call should be allowed")
	}
	if l.Allow("alice", "read:erp") {
		t.Fatal("alice's second call should be blocked")
	}
	if !l.Allow("bob", "read:erp") {
		t.Fatal("bob should have his own independent bucket")
	}
}

func TestPerScopeIsolation(t *testing.T) {
	l := New(map[string]int{"read:erp": 1, "read:lakehouse": 1})

	if !l.Allow("alice", "read:erp") {
		t.Fatal("alice's read:erp call should be allowed")
	}
	if !l.Allow("alice", "read:lakehouse") {
		t.Fatal("alice's read:lakehouse call should be allowed independently of read:erp")
	}
}

func TestUnconfiguredScopeAlwaysAllowed(t *testing.T) {
	l := New(map[string]int{})
	for i := 0; i < 5; i++ {
		if !l.Allow("alice", "write:erp") {
			t.Fatalf("call %d: unconfigured scope should always be allowed", i+1)
		}
	}
}
