package store

import (
	"path/filepath"
	"testing"
)

func TestSetGetDelete(t *testing.T) {
	dir := t.TempDir()
	s, err := Open(filepath.Join(dir, "test.wal"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer s.Close()

	if err := s.Set("foo", "bar"); err != nil {
		t.Fatalf("Set: %v", err)
	}
	v, ok := s.Get("foo")
	if !ok || v != "bar" {
		t.Fatalf("Get(foo) = %q, %v; want bar, true", v, ok)
	}

	if err := s.Delete("foo"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, ok := s.Get("foo"); ok {
		t.Fatalf("Get(foo) after delete should be missing")
	}
}

// TestRecoveryAfterRestart verifies the core durability guarantee: data
// written before a "crash" (simulated by closing and reopening) is fully
// recovered by replaying the WAL.
func TestRecoveryAfterRestart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.wal")

	s1, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	s1.Set("a", "1")
	s1.Set("b", "2")
	s1.Set("c", "3")
	s1.Delete("b")
	s1.Close()

	// Simulate a restart: open a brand new Store over the same WAL file.
	s2, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s2.Close()

	if v, ok := s2.Get("a"); !ok || v != "1" {
		t.Errorf("Get(a) = %q, %v; want 1, true", v, ok)
	}
	if _, ok := s2.Get("b"); ok {
		t.Errorf("Get(b) should be missing (was deleted before restart)")
	}
	if v, ok := s2.Get("c"); !ok || v != "3" {
		t.Errorf("Get(c) = %q, %v; want 3, true", v, ok)
	}
	if got := s2.Len(); got != 2 {
		t.Errorf("Len() = %d, want 2", got)
	}
}
