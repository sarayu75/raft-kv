package wal

import (
	"os"
	"path/filepath"
	"testing"
)

func TestAppendAndReadAll(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.wal")

	w, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	records := []Record{
		{Op: OpSet, Key: "a", Value: "1"},
		{Op: OpSet, Key: "b", Value: "2"},
		{Op: OpDelete, Key: "a"},
		{Op: OpSet, Key: "c", Value: "hello world"},
	}
	for _, rec := range records {
		if err := w.Append(rec); err != nil {
			t.Fatalf("Append: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen fresh, as if after a restart.
	w2, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer w2.Close()

	got, err := w2.ReadAll()
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if len(got) != len(records) {
		t.Fatalf("got %d records, want %d", len(got), len(records))
	}
	for i, rec := range records {
		if got[i] != rec {
			t.Errorf("record %d = %+v, want %+v", i, got[i], rec)
		}
	}
}

func TestReadAllOnEmptyLog(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "empty.wal")

	w, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer w.Close()

	got, err := w.ReadAll()
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("got %d records from empty log, want 0", len(got))
	}
}

// TestTornWriteRecovery simulates a crash mid-append: a well-formed record
// followed by a truncated one (as if the process died partway through
// writing the last record's payload). Recovery should return the good
// record and silently drop the torn one, rather than erroring out.
func TestTornWriteRecovery(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "torn.wal")

	w, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := w.Append(Record{Op: OpSet, Key: "good", Value: "record"}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Manually append a truncated frame: a valid-looking header claiming
	// more payload bytes than we actually write.
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatalf("open for corruption: %v", err)
	}
	// header says 100 bytes of payload follow, but we only write 3.
	corruptHeader := []byte{100, 0, 0, 0, 0xDE, 0xAD, 0xBE, 0xEF}
	f.Write(corruptHeader)
	f.Write([]byte{1, 2, 3})
	f.Close()

	w2, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer w2.Close()

	got, err := w2.ReadAll()
	if err != nil {
		t.Fatalf("ReadAll should not error on torn write: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("got %d records, want 1 (torn record should be dropped)", len(got))
	}
	if got[0].Key != "good" {
		t.Errorf("got key %q, want %q", got[0].Key, "good")
	}
}

// TestChecksumCorruption simulates on-disk bit rot: a fully-formed record
// whose payload no longer matches its stored checksum. Recovery must stop
// rather than trust corrupted data.
func TestChecksumCorruption(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "corrupt.wal")

	w, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := w.Append(Record{Op: OpSet, Key: "before", Value: "corruption"}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := w.Append(Record{Op: OpSet, Key: "after", Value: "corruption"}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Flip a byte in the middle of the file to corrupt the second record's payload.
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	data[len(data)-1] ^= 0xFF
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	w2, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer w2.Close()

	got, err := w2.ReadAll()
	if err != nil {
		t.Fatalf("ReadAll should not error on checksum mismatch: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("got %d records, want 1 (corrupted record should be dropped)", len(got))
	}
	if got[0].Key != "before" {
		t.Errorf("got key %q, want %q", got[0].Key, "before")
	}
}
