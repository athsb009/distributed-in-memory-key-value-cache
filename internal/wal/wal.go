// Package wal implements a write-ahead log for distcache.
//
// Every mutation (SET, DEL) is appended to a file before being applied to
// the in-memory store. On startup the WAL is replayed to rebuild state,
// making the cache durable across crashes and restarts.
//
// Wire format (one record per line):
//
//	SET <key> <ttl_ms> <value_len>\n<value>\n
//	DEL <key>\n
//
// Design choices:
//   - Append-only: no seek, no in-place updates — O(1) write per mutation.
//   - Sync on every write (O_SYNC): guarantees the OS has flushed to disk
//     before we acknowledge the write to the client. This is the correctness
//     guarantee; you can make it async for higher throughput at the cost of
//     losing the last N writes on a hard crash.
//   - Compaction: after Compact() is called, the WAL is rewritten with only
//     the latest value per key (deletes removed, overwritten keys collapsed).
//     Call this periodically to bound file growth.
package wal

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// EntryType identifies the operation in a WAL record.
type EntryType int

const (
	EntrySet EntryType = iota
	EntryDel
)

// Entry is a single decoded WAL record.
type Entry struct {
	Type  EntryType
	Key   string
	Value []byte
	TTL   time.Duration
}

// WAL is a write-ahead log backed by a single append-only file.
type WAL struct {
	mu   sync.Mutex
	f    *os.File
	path string
}

// Open opens (or creates) the WAL at path. The caller is responsible for
// calling Replay() after Open to restore in-memory state.
func Open(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY|os.O_SYNC, 0644)
	if err != nil {
		return nil, fmt.Errorf("wal open %s: %w", path, err)
	}
	return &WAL{f: f, path: path}, nil
}

// Append writes a SET record to the WAL.
func (w *WAL) Append(key string, value []byte, ttl time.Duration) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	ttlMs := int64(0)
	if ttl > 0 {
		ttlMs = ttl.Milliseconds()
	}
	// Header line: SET <key> <ttl_ms> <value_len>
	line := fmt.Sprintf("SET %s %d %d\n", key, ttlMs, len(value))
	if _, err := io.WriteString(w.f, line); err != nil {
		return err
	}
	// Value line
	if _, err := w.f.Write(value); err != nil {
		return err
	}
	_, err := io.WriteString(w.f, "\n")
	return err
}

// AppendDelete writes a DEL record to the WAL.
func (w *WAL) AppendDelete(key string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, err := fmt.Fprintf(w.f, "DEL %s\n", key)
	return err
}

// Replay reads the WAL from the beginning and calls fn for each valid entry.
// Corrupt trailing records (from a crash mid-write) are silently skipped.
// Returns the total number of entries replayed.
func (w *WAL) Replay(fn func(Entry)) (int, error) {
	f, err := os.Open(w.path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("wal replay open: %w", err)
	}
	defer f.Close()

	r := bufio.NewReader(f)
	replayed := 0

	for {
		line, err := r.ReadString('\n')
		if err == io.EOF {
			break
		}
		if err != nil {
			break // truncated record — stop here
		}
		line = strings.TrimRight(line, "\r\n")
		parts := strings.Fields(line)
		if len(parts) == 0 {
			continue
		}

		switch parts[0] {
		case "SET":
			if len(parts) != 4 {
				continue // malformed — skip
			}
			ttlMs, err := strconv.ParseInt(parts[2], 10, 64)
			if err != nil {
				continue
			}
			vlen, err := strconv.Atoi(parts[3])
			if err != nil {
				continue
			}
			valueBuf := make([]byte, vlen)
			if _, err := io.ReadFull(r, valueBuf); err != nil {
				break // truncated value — stop
			}
			// consume trailing \n after value
			r.ReadString('\n') //nolint:errcheck

			var ttl time.Duration
			if ttlMs > 0 {
				ttl = time.Duration(ttlMs) * time.Millisecond
			}
			fn(Entry{Type: EntrySet, Key: parts[1], Value: valueBuf, TTL: ttl})
			replayed++

		case "DEL":
			if len(parts) != 2 {
				continue
			}
			fn(Entry{Type: EntryDel, Key: parts[1]})
			replayed++
		}
	}
	return replayed, nil
}

// Compact rewrites the WAL keeping only the latest state per key.
// It creates a new temp file, writes the compacted log, then atomically
// renames it over the original. The caller's store snapshot is passed in
// as a map[key]Entry so we write exactly what's in memory.
func (w *WAL) Compact(snapshot map[string]Entry) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	tmpPath := w.path + ".compact"
	tmp, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY|os.O_SYNC, 0644)
	if err != nil {
		return fmt.Errorf("wal compact create tmp: %w", err)
	}

	for _, e := range snapshot {
		if e.Type == EntryDel {
			continue // deleted keys don't go into the compacted log
		}
		ttlMs := int64(0)
		if e.TTL > 0 {
			ttlMs = e.TTL.Milliseconds()
		}
		line := fmt.Sprintf("SET %s %d %d\n", e.Key, ttlMs, len(e.Value))
		if _, err := io.WriteString(tmp, line); err != nil {
			tmp.Close()
			os.Remove(tmpPath)
			return err
		}
		if _, err := tmp.Write(e.Value); err != nil {
			tmp.Close()
			os.Remove(tmpPath)
			return err
		}
		if _, err := io.WriteString(tmp, "\n"); err != nil {
			tmp.Close()
			os.Remove(tmpPath)
			return err
		}
	}
	tmp.Close()

	// Close the live file, rename the compacted file over it, reopen.
	w.f.Close()
	if err := os.Rename(tmpPath, w.path); err != nil {
		return fmt.Errorf("wal compact rename: %w", err)
	}
	w.f, err = os.OpenFile(w.path, os.O_APPEND|os.O_WRONLY|os.O_SYNC, 0644)
	return err
}

// Close closes the underlying file.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.f.Close()
}

// Size returns the current WAL file size in bytes.
func (w *WAL) Size() (int64, error) {
	info, err := os.Stat(w.path)
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}