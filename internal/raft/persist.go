// Persistent state for a Raft node: currentTerm, votedFor, and the log
// itself must all survive a crash and restart. Without this, a restarted
// node could vote twice in the same term (having "forgotten" its previous
// vote), which breaks Raft's core safety guarantee — or silently lose log
// entries it had already promised to a majority of the cluster.
package raft

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// Storage persists a single node's Raft state to a directory on disk.
type Storage struct {
	mu        sync.Mutex
	logPath   string
	statePath string
}

type persistentState struct {
	CurrentTerm int    `json:"current_term"`
	VotedFor    string `json:"voted_for"`
}

// OpenStorage prepares a Storage backed by files under dir, creating dir
// if it doesn't exist. It does not itself load anything — call LoadState
// / LoadLog (or just pass this to NewNode via WithStorage, which does it
// for you) during node startup.
func OpenStorage(dir string) (*Storage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("raft: create storage dir: %w", err)
	}
	return &Storage{
		logPath:   filepath.Join(dir, "raft-log.dat"),
		statePath: filepath.Join(dir, "raft-state.json"),
	}, nil
}

// SaveState durably persists currentTerm and votedFor. It writes to a
// temp file, fsyncs, then renames over the real path — rename is atomic
// on POSIX filesystems, so a crash mid-write can never leave a half
// written, corrupted state file. Worst case after a crash: you see the
// OLD state (rename hadn't happened yet), never a mangled one.
func (s *Storage) SaveState(currentTerm int, votedFor string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	data, err := json.Marshal(persistentState{CurrentTerm: currentTerm, VotedFor: votedFor})
	if err != nil {
		return fmt.Errorf("raft: marshal state: %w", err)
	}
	return atomicWriteFile(s.statePath, data)
}

// LoadState reads previously persisted term/votedFor. A missing file
// (a brand new node that has never persisted anything) is not an error —
// it just returns zero values, matching a fresh node's starting state.
func (s *Storage) LoadState() (currentTerm int, votedFor string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	data, err := os.ReadFile(s.statePath)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, "", nil
		}
		return 0, "", fmt.Errorf("raft: read state file: %w", err)
	}
	var ps persistentState
	if err := json.Unmarshal(data, &ps); err != nil {
		return 0, "", fmt.Errorf("raft: unmarshal state file: %w", err)
	}
	return ps.CurrentTerm, ps.VotedFor, nil
}

// AppendEntry incrementally appends ONE entry to the log file — just a
// small write at the current end of the file, fsync'd, no rewrite of
// anything already on disk. This is the fast path for the common case
// (a new entry simply extends the log). Framing is identical to SaveLog's
// (length-prefix + CRC32), so LoadLog can replay a file built from any
// mix of AppendEntry and SaveLog calls without caring which wrote what.
func (s *Storage) AppendEntry(entry LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	payload, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("raft: marshal log entry: %w", err)
	}

	var header [8]byte
	binary.LittleEndian.PutUint32(header[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(header[4:8], crc32.ChecksumIEEE(payload))

	f, err := os.OpenFile(s.logPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("raft: open log file for append: %w", err)
	}
	defer f.Close()

	if _, err := f.Write(header[:]); err != nil {
		return fmt.Errorf("raft: write entry header: %w", err)
	}
	if _, err := f.Write(payload); err != nil {
		return fmt.Errorf("raft: write entry payload: %w", err)
	}
	if err := f.Sync(); err != nil {
		return fmt.Errorf("raft: fsync log file: %w", err)
	}
	return nil
}

// SaveLog atomically rewrites the ENTIRE log file with entries — the slow
// path, used only when a leader-change conflict forces truncating some
// already-persisted tail. Temp file + fsync + rename, same safety pattern
// as SaveState.
//
// This split (fast incremental append for the common case, full rewrite
// only on conflict) replaces an earlier version that ALWAYS did a full
// rewrite on every write. That earlier version was simple but O(n) per
// write — benchmarking this project surfaced exactly that degradation
// (latency climbing as the log grew), which is what motivated this split.
func (s *Storage) SaveLog(entries []LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var buf []byte
	for _, entry := range entries {
		payload, err := json.Marshal(entry)
		if err != nil {
			return fmt.Errorf("raft: marshal log entry: %w", err)
		}
		var header [8]byte
		binary.LittleEndian.PutUint32(header[0:4], uint32(len(payload)))
		binary.LittleEndian.PutUint32(header[4:8], crc32.ChecksumIEEE(payload))
		buf = append(buf, header[:]...)
		buf = append(buf, payload...)
	}
	return atomicWriteFile(s.logPath, buf)
}

// LoadLog replays the persisted log. Like the KV store's WAL, a truncated
// or corrupted final record — the expected signature of a crash mid-write
// — is silently dropped rather than treated as a fatal error.
func (s *Storage) LoadLog() ([]LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	f, err := os.Open(s.logPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil // fresh node, nothing persisted yet
		}
		return nil, fmt.Errorf("raft: open log file: %w", err)
	}
	defer f.Close()

	r := bufio.NewReader(f)
	var entries []LogEntry

	for {
		var header [8]byte
		if _, err := io.ReadFull(r, header[:]); err != nil {
			break // clean EOF or torn header — stop either way
		}
		length := binary.LittleEndian.Uint32(header[0:4])
		wantCRC := binary.LittleEndian.Uint32(header[4:8])

		payload := make([]byte, length)
		if _, err := io.ReadFull(r, payload); err != nil {
			break // torn payload from a crash mid-write
		}
		if crc32.ChecksumIEEE(payload) != wantCRC {
			break // corruption
		}

		var entry LogEntry
		if err := json.Unmarshal(payload, &entry); err != nil {
			break
		}
		entries = append(entries, entry)
	}

	return entries, nil
}

// atomicWriteFile writes data to path via a temp-file-then-rename swap,
// fsyncing before the rename so the new content is durable before it
// becomes visible at the real path.
func atomicWriteFile(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("raft: open temp file: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return fmt.Errorf("raft: write temp file: %w", err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("raft: fsync temp file: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("raft: close temp file: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("raft: rename temp file: %w", err)
	}
	return nil
}
