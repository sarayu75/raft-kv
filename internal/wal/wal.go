// Package wal implements a simple append-only write-ahead log.
//
// Design notes (worth knowing for an interview):
//   - Every record is length-prefixed and checksummed (CRC32) so a torn
//     write during a crash (e.g. power loss mid-fsync) can be detected on
//     replay instead of silently corrupting state.
//   - We fsync after every append. This is the "safe but slow" choice:
//     it guarantees durability of every acknowledged write at the cost of
//     throughput. A common optimization (group commit / batched fsync)
//     trades a small durability window for much higher throughput — worth
//     mentioning as a "future work" item.
//   - The log is the source of truth. The in-memory map (see internal/store)
//     is just a cache rebuilt by replaying the log on startup.
package wal

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

// OpType identifies the kind of mutation a Record represents.
type OpType byte

const (
	OpSet OpType = iota + 1
	OpDelete
)

// Record is a single mutation appended to the log.
type Record struct {
	Op    OpType
	Key   string
	Value string // unused for OpDelete
}

// WAL is an append-only, crash-safe log of Records.
type WAL struct {
	mu   sync.Mutex
	file *os.File
	path string
}

// Open opens (or creates) the WAL file at path for appending, and returns
// a handle ready to accept writes. It does not replay existing records —
// call ReadAll separately during startup recovery.
func Open(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("wal: open %s: %w", path, err)
	}
	return &WAL{file: f, path: path}, nil
}

// Append writes rec to the log and fsyncs before returning, so a
// successful return guarantees the record survives a crash.
//
// On-disk frame layout (all integers little-endian):
//
//	[4 bytes] payload length (N)
//	[4 bytes] CRC32 checksum of payload
//	[N bytes] payload: [1 byte op][2 bytes keyLen][keyLen bytes key][4 bytes valLen][valLen bytes value]
func (w *WAL) Append(rec Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	payload := encodeRecord(rec)

	var header [8]byte
	binary.LittleEndian.PutUint32(header[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(header[4:8], crc32.ChecksumIEEE(payload))

	if _, err := w.file.Write(header[:]); err != nil {
		return fmt.Errorf("wal: write header: %w", err)
	}
	if _, err := w.file.Write(payload); err != nil {
		return fmt.Errorf("wal: write payload: %w", err)
	}
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("wal: fsync: %w", err)
	}
	return nil
}

// ReadAll replays every valid record from the beginning of the log, in
// order. If it encounters a corrupted or truncated final record (e.g. from
// a crash mid-write), it stops and returns the records read so far rather
// than erroring — a torn last write is expected, not a fatal condition.
func (w *WAL) ReadAll() ([]Record, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	f, err := os.Open(w.path)
	if err != nil {
		return nil, fmt.Errorf("wal: reopen for read: %w", err)
	}
	defer f.Close()

	r := bufio.NewReader(f)
	var records []Record

	for {
		var header [8]byte
		if _, err := io.ReadFull(r, header[:]); err != nil {
			if err == io.EOF {
				break // clean end of log
			}
			// Partial header (torn write of the length/crc fields) — stop here.
			break
		}
		length := binary.LittleEndian.Uint32(header[0:4])
		wantCRC := binary.LittleEndian.Uint32(header[4:8])

		payload := make([]byte, length)
		if _, err := io.ReadFull(r, payload); err != nil {
			// Torn write of the payload itself — the record never fully
			// hit disk, so we discard it and stop replay.
			break
		}
		if crc32.ChecksumIEEE(payload) != wantCRC {
			// Checksum mismatch means corruption, not just truncation.
			// Stop replay rather than trusting a possibly-corrupt record.
			break
		}

		rec, err := decodeRecord(payload)
		if err != nil {
			break
		}
		records = append(records, rec)
	}

	return records, nil
}

// Close closes the underlying file.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.file.Close()
}

func encodeRecord(rec Record) []byte {
	keyBytes := []byte(rec.Key)
	valBytes := []byte(rec.Value)

	buf := make([]byte, 1+2+len(keyBytes)+4+len(valBytes))
	off := 0

	buf[off] = byte(rec.Op)
	off++

	binary.LittleEndian.PutUint16(buf[off:], uint16(len(keyBytes)))
	off += 2
	copy(buf[off:], keyBytes)
	off += len(keyBytes)

	binary.LittleEndian.PutUint32(buf[off:], uint32(len(valBytes)))
	off += 4
	copy(buf[off:], valBytes)

	return buf
}

func decodeRecord(buf []byte) (Record, error) {
	if len(buf) < 1+2 {
		return Record{}, fmt.Errorf("wal: payload too short")
	}
	op := OpType(buf[0])
	off := 1

	keyLen := int(binary.LittleEndian.Uint16(buf[off:]))
	off += 2
	if off+keyLen+4 > len(buf) {
		return Record{}, fmt.Errorf("wal: malformed record (key)")
	}
	key := string(buf[off : off+keyLen])
	off += keyLen

	valLen := int(binary.LittleEndian.Uint32(buf[off:]))
	off += 4
	if off+valLen > len(buf) {
		return Record{}, fmt.Errorf("wal: malformed record (value)")
	}
	val := string(buf[off : off+valLen])

	return Record{Op: op, Key: key, Value: val}, nil
}
