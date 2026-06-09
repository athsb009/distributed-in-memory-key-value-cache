package wal

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func tempWAL(t *testing.T) (*WAL, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.wal")
	w, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { w.Close() })
	return w, path
}

func TestAppendAndReplay(t *testing.T) {
	w, _ := tempWAL(t)

	w.Append("key1", []byte("hello"), 0)
	w.Append("key2", []byte("world"), 5*time.Second)
	w.AppendDelete("key1")

	var entries []Entry
	n, err := w.Replay(func(e Entry) { entries = append(entries, e) })
	if err != nil {
		t.Fatalf("Replay: %v", err)
	}
	if n != 3 {
		t.Fatalf("expected 3 entries, got %d", n)
	}
	if entries[0].Type != EntrySet || entries[0].Key != "key1" || string(entries[0].Value) != "hello" {
		t.Errorf("entry 0 wrong: %+v", entries[0])
	}
	if entries[1].TTL != 5*time.Second {
		t.Errorf("expected TTL 5s, got %v", entries[1].TTL)
	}
	if entries[2].Type != EntryDel || entries[2].Key != "key1" {
		t.Errorf("entry 2 wrong: %+v", entries[2])
	}
}

func TestReplayRestoresState(t *testing.T) {
	// Simulate a crash and restart: write to WAL, close it, reopen and replay.
	dir := t.TempDir()
	path := filepath.Join(dir, "crash.wal")

	// First "process run"
	w1, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	w1.Append("persisted", []byte("yes"), 0)
	w1.Append("overwritten", []byte("v1"), 0)
	w1.Append("overwritten", []byte("v2"), 0)
	w1.AppendDelete("deleted")
	w1.Close()

	// Second "process run" — replay into a simple map
	w2, err := Open(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer w2.Close()

	state := make(map[string][]byte)
	w2.Replay(func(e Entry) {
		if e.Type == EntrySet {
			state[e.Key] = e.Value
		} else {
			delete(state, e.Key)
		}
	})

	if string(state["persisted"]) != "yes" {
		t.Errorf("expected 'yes', got %q", state["persisted"])
	}
	if string(state["overwritten"]) != "v2" {
		t.Errorf("expected 'v2', got %q", state["overwritten"])
	}
	if _, ok := state["deleted"]; ok {
		t.Error("deleted key should not be in state")
	}
}

func TestCompact(t *testing.T) {
	w, path := tempWAL(t)

	// Write 3 keys, overwrite one, delete one.
	w.Append("a", []byte("v1"), 0)
	w.Append("b", []byte("v1"), 0)
	w.Append("c", []byte("v1"), 0)
	w.Append("a", []byte("v2"), 0) // overwrite
	w.AppendDelete("c")             // delete

	sizeBefore, _ := w.Size()

	snapshot := map[string]Entry{
		"a": {Type: EntrySet, Key: "a", Value: []byte("v2")},
		"b": {Type: EntrySet, Key: "b", Value: []byte("v1")},
		// c is deleted so not in snapshot
	}
	if err := w.Compact(snapshot); err != nil {
		t.Fatalf("Compact: %v", err)
	}

	sizeAfter, _ := w.Size()
	if sizeAfter >= sizeBefore {
		t.Errorf("expected compacted WAL to be smaller: before=%d after=%d", sizeBefore, sizeAfter)
	}

	// Verify compacted WAL replays correctly.
	f, _ := os.Open(path)
	defer f.Close()
	w2, _ := Open(path)
	defer w2.Close()

	state := make(map[string][]byte)
	w2.Replay(func(e Entry) {
		if e.Type == EntrySet {
			state[e.Key] = e.Value
		}
	})

	if string(state["a"]) != "v2" {
		t.Errorf("expected a=v2, got %q", state["a"])
	}
	if string(state["b"]) != "v1" {
		t.Errorf("expected b=v1, got %q", state["b"])
	}
	if _, ok := state["c"]; ok {
		t.Error("deleted key c should not appear after compaction")
	}
}

func TestReplayEmpty(t *testing.T) {
	w, _ := tempWAL(t)
	n, err := w.Replay(func(Entry) {})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if n != 0 {
		t.Fatalf("expected 0 entries, got %d", n)
	}
}

func BenchmarkAppend(b *testing.B) {
	path := filepath.Join(b.TempDir(), "bench.wal")
	w, _ := Open(path)
	defer w.Close()
	val := []byte("benchmark-value-1234567890")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.Append("key", val, 0)
	}
}