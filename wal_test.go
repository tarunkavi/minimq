package main

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func openWAL(t *testing.T, dir, queueName string) *WAL {
	t.Helper()
	wal, err := NewWAL(dir, queueName)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { wal.file.Close() })
	return wal
}

func appendRecord(t *testing.T, wal *WAL, kind recordType, id uint64, body string) {
	t.Helper()
	if err := wal.Append(kind, Message{id: id, body: []byte(body)}); err != nil {
		t.Fatal(err)
	}
}

// checkLoad reopens the file, as a restart does, and compares what is in it.
func checkLoad(t *testing.T, dir, queueName string, wantLastID uint64, want ...string) {
	t.Helper()
	messages, lastID, err := openWAL(t, dir, queueName).Load()
	if err != nil {
		t.Fatal(err)
	}
	if got := bodies(messages); !slices.Equal(got, want) {
		t.Errorf("loaded %q, want %q", got, want)
	}
	if lastID != wantLastID {
		t.Errorf("lastID = %d, want %d", lastID, wantLastID)
	}
}

func bodies(messages []Message) []string {
	var out []string
	for _, m := range messages {
		out = append(out, string(m.body))
	}
	return out
}

func TestEncodeRecord(t *testing.T) {
	got := encodeRecord(recordEnqueue, Message{id: 258, body: []byte("a\x00b")})
	want := []byte{0, 0, 0, 3, 1, 0, 0, 0, 0, 0, 0, 1, 2, 'a', 0, 'b'}
	if !bytes.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}

func TestWALLoad(t *testing.T) {
	type record struct {
		kind recordType
		id   uint64
		body string
	}
	tests := []struct {
		name    string
		records []record
		lastID  uint64
		want    []string
	}{
		{"empty file", nil, 0, nil},
		{"in order", []record{{recordEnqueue, 1, "a"}, {recordEnqueue, 2, "b"}, {recordEnqueue, 3, "c"}}, 3, []string{"a", "b", "c"}},
		{"finished messages are gone", []record{{recordEnqueue, 1, "a"}, {recordEnqueue, 2, "b"}, {recordEnqueue, 3, "c"}, {recordDequeue, 2, ""}}, 3, []string{"a", "c"}},
		{"lastID counts finished messages", []record{{recordEnqueue, 1, "a"}, {recordEnqueue, 2, "b"}, {recordDequeue, 2, ""}, {recordDequeue, 1, ""}}, 2, nil},
		{"empty and binary bodies", []record{{recordEnqueue, 1, ""}, {recordEnqueue, 2, "\x00\n\xff\x00"}}, 2, []string{"", "\x00\n\xff\x00"}},
		{"ids sort as numbers", []record{{recordEnqueue, 9, "nine"}, {recordEnqueue, 10, "ten"}, {recordEnqueue, 100, "hundred"}}, 100, []string{"nine", "ten", "hundred"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			wal := openWAL(t, dir, "q")
			for _, r := range tt.records {
				appendRecord(t, wal, r.kind, r.id, r.body)
			}
			checkLoad(t, dir, "q", tt.lastID, tt.want...)
		})
	}
}

func TestWALAppendAfterReopen(t *testing.T) {
	dir := t.TempDir()
	appendRecord(t, openWAL(t, dir, "q"), recordEnqueue, 1, "before")
	appendRecord(t, openWAL(t, dir, "q"), recordEnqueue, 2, "after")
	checkLoad(t, dir, "q", 2, "before", "after")
}

// A crash can cut off the last record at any byte.
func TestWALIncompleteLastRecord(t *testing.T) {
	last := encodeRecord(recordEnqueue, Message{id: 2, body: []byte("lost")})
	for cut := 1; cut < len(last); cut++ {
		dir := t.TempDir()
		wal := openWAL(t, dir, "q")
		appendRecord(t, wal, recordEnqueue, 1, "kept")
		if _, err := wal.file.WriteAt(last[:cut], wal.offset); err != nil {
			t.Fatal(err)
		}

		wal = openWAL(t, dir, "q")
		messages, _, err := wal.Load()
		if err != nil {
			t.Fatalf("cut at %d: %v", cut, err)
		}
		if got := bodies(messages); !slices.Equal(got, []string{"kept"}) {
			t.Errorf("cut at %d: loaded %q", cut, got)
		}
		if info, err := wal.file.Stat(); err != nil || info.Size() != wal.offset {
			t.Errorf("cut at %d: the incomplete record is still in the file", cut)
		}

		appendRecord(t, wal, recordEnqueue, 2, "new")
		checkLoad(t, dir, "q", 2, "kept", "new")
	}
}

func TestWALUnknownRecordType(t *testing.T) {
	dir := t.TempDir()
	wal := openWAL(t, dir, "q")
	appendRecord(t, wal, recordEnqueue, 1, "a")
	appendRecord(t, wal, recordType(9), 2, "?")
	appendRecord(t, wal, recordEnqueue, 3, "c")
	if _, _, err := openWAL(t, dir, "q").Load(); err == nil {
		t.Error("Load accepted a record in the middle with an unknown type")
	}
}

func TestWALFailedAppendKeepsOffset(t *testing.T) {
	wal := openWAL(t, t.TempDir(), "q")
	appendRecord(t, wal, recordEnqueue, 1, "a")
	before := wal.offset
	wal.file.Close()
	if err := wal.Append(recordEnqueue, Message{id: 2, body: []byte("b")}); err == nil {
		t.Fatal("Append to a closed file worked")
	}
	if wal.offset != before {
		t.Errorf("offset moved from %d to %d", before, wal.offset)
	}
}

func TestWALFilesStayInDataDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "new", "data")
	if _, err := NewWALStore(dir); err != nil {
		t.Fatal(err)
	}
	names := []string{"orders", "Orders", "../escape", "a/b", ""}
	for _, name := range names {
		openWAL(t, dir, name)
	}
	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != len(names) {
		t.Errorf("%d files for %d queues", len(files), len(names))
	}
}

func TestWALStoreNeedsAFolder(t *testing.T) {
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewWALStore(file); err == nil {
		t.Error("NewWALStore accepted a file as its folder")
	}
}
