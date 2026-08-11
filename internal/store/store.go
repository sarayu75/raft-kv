// Package store implements a durable single-node key-value store.
//
// The in-memory map is authoritative for reads (fast), but every mutation
// is written to the WAL before being applied to memory, so the map can
// always be rebuilt by replaying the log after a crash or restart.
package store

import (
	"fmt"
	"sync"

	"raft-kv/internal/wal"
)

// Store is a durable, single-node key-value store.
type Store struct {
	mu   sync.RWMutex
	data map[string]string
	log  *wal.WAL
}

// Open opens (or creates) a store backed by a WAL at walPath, replaying
// any existing log to rebuild in-memory state before returning.
func Open(walPath string) (*Store, error) {
	log, err := wal.Open(walPath)
	if err != nil {
		return nil, fmt.Errorf("store: open wal: %w", err)
	}

	s := &Store{
		data: make(map[string]string),
		log:  log,
	}

	if err := s.recover(); err != nil {
		return nil, fmt.Errorf("store: recover: %w", err)
	}
	return s, nil
}

// recover replays the WAL into the in-memory map. Called once at startup.
func (s *Store) recover() error {
	records, err := s.log.ReadAll()
	if err != nil {
		return err
	}
	for _, rec := range records {
		switch rec.Op {
		case wal.OpSet:
			s.data[rec.Key] = rec.Value
		case wal.OpDelete:
			delete(s.data, rec.Key)
		}
	}
	return nil
}

// Set durably writes key=value. It only updates the in-memory map after
// the WAL append (and its fsync) succeeds, so a crash never leaves memory
// ahead of disk.
func (s *Store) Set(key, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.log.Append(wal.Record{Op: wal.OpSet, Key: key, Value: value}); err != nil {
		return fmt.Errorf("store: set %q: %w", key, err)
	}
	s.data[key] = value
	return nil
}

// Get returns the value for key and whether it was present.
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.data[key]
	return v, ok
}

// Delete removes key, durably. It is not an error to delete a missing key.
func (s *Store) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.log.Append(wal.Record{Op: wal.OpDelete, Key: key}); err != nil {
		return fmt.Errorf("store: delete %q: %w", key, err)
	}
	delete(s.data, key)
	return nil
}

// Close closes the underlying WAL file.
func (s *Store) Close() error {
	return s.log.Close()
}

// Len returns the number of keys currently in the store (for debugging/tests).
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.data)
}
