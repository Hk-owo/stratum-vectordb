package wal

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"strings"
	"testing"

	"stratum/internal/types"
)

// recordFrame locates one record in a log file. It is parsed without validating
// the checksum on purpose: the tests have to find records in a file they have
// just damaged.
type recordFrame struct {
	start int64
	total int64
}

func scanRecordFrames(t *testing.T, path string) []recordFrame {
	t.Helper()
	data := mustReadLog(t, path)
	var frames []recordFrame
	for off := 0; off < len(data); {
		if off+recordHeaderLen > len(data) {
			break
		}
		payloadLen := int(binary.BigEndian.Uint32(data[off+1 : off+5]))
		total := recordHeaderLen + payloadLen + recordCRCLen
		if total < recordHeaderLen+recordCRCLen || off+total > len(data) {
			break
		}
		frames = append(frames, recordFrame{
			start: int64(off),
			total: int64(total),
		})
		off += total
	}
	return frames
}

func mustReadLog(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return data
}

func seedLog(t *testing.T) (string, []recordFrame) {
	t.Helper()
	path := tempWALPath(t)
	w := mustOpenFileWAL(t, path)
	writeCommittedVersion(t, w, "kb1", 0, 1)
	writeCommittedVersion(t, w, "kb1", 1, 2)
	mustCloseFileWAL(t, w)
	frames := scanRecordFrames(t, path)
	if len(frames) != 6 {
		t.Fatalf("want two complete transactions, got %v", frames)
	}
	return path, frames
}

// An intact frame following damage rules out a torn tail. Neither opening
// nor rewriting may discard the surviving records.
func TestFileWAL_Corruption(t *testing.T) {
	for _, op := range []string{"open", "compact", "delete"} {
		for _, damage := range []string{"first", "payload", "length", "checksum"} {
			t.Run(op+"/"+damage, func(t *testing.T) {
				path, frames := seedLog(t)
				var w *FileWAL
				if op != "open" {
					w = mustOpenFileWAL(t, path)
					defer mustCloseFileWAL(t, w)
				}
				data := mustReadLog(t, path)
				f := frames[1]
				switch damage {
				case "first":
					data[frames[0].start+recordHeaderLen] ^= 0xff
				case "payload":
					data[f.start+recordHeaderLen] ^= 0xff
				case "length":
					binary.BigEndian.PutUint32(data[f.start+1:], 1<<20)
				case "checksum":
					data[f.start+f.total-1] ^= 0xff
				}
				if err := os.WriteFile(path, data, 0600); err != nil {
					t.Fatal(err)
				}
				var err error
				switch op {
				case "open":
					w, err = NewFileWAL(path)
					if err == nil {
						mustCloseFileWAL(t, w)
					} else if !strings.Contains(err.Error(), path) {
						t.Errorf("missing path: %v", err)
					}
				case "compact":
					err = w.Compact(t.Context(), map[string]int64{"kb1": 1})
				case "delete":
					err = w.DeleteByKB(t.Context(), "kb2")
				}
				if !errors.Is(err, ErrLogCorrupt) {
					t.Fatalf("got %v, want ErrLogCorrupt", err)
				}
				if !bytes.Equal(data, mustReadLog(t, path)) {
					t.Fatal("refusal changed the WAL")
				}
				for _, suffix := range []string{".compact", ".dropkb"} {
					if _, err := os.Stat(path + suffix); !os.IsNotExist(err) {
						t.Errorf("temporary file %s: %v", suffix, err)
					}
				}
			})
		}
	}
}

// Pebble v1.1.5 record.TestTruncatedLog cuts a multi-block record at a
// block boundary. Stratum must also repair the file and resume appending.
func TestFileWAL_TruncatedLog(t *testing.T) {
	const block = 32 << 10
	path := tempWALPath(t)
	w := mustOpenFileWAL(t, path)
	ctx := t.Context()
	if err := w.WriteBegin(ctx, "kb", 0, changesFixture("before")); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteVersionID(ctx, "kb", 5); err != nil {
		t.Fatal(err)
	}
	if err := w.WriteBegin(ctx, "large", 0, changesFixture(strings.Repeat("x", block+100))); err != nil {
		t.Fatal(err)
	}
	mustCloseFileWAL(t, w)
	data := mustReadLog(t, path)
	frames := scanRecordFrames(t, path)
	if len(frames) != 3 || frames[2].start >= block || len(data) <= block {
		t.Fatal("expected third frame to span blocks")
	}
	start := frames[2].start
	for _, tc := range []struct {
		name string
		cut  int64
	}{
		{"empty", 0}, {"header", start + 1}, {"payload", start + recordHeaderLen + 2}, {"block", block}, {"crc", int64(len(data)) - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			file := tempWALPath(t)
			if err := os.WriteFile(file, data[:tc.cut], 0600); err != nil {
				t.Fatal(err)
			}
			recovered := mustOpenFileWAL(t, file)
			if !bytes.Equal(mustReadLog(t, file), data[:min(start, tc.cut)]) {
				t.Fatal("recovery changed the valid prefix")
			}
			if tc.cut == 0 {
				requirePending(t, recovered)
			} else {
				requirePending(t, recovered, types.PendingRecord{Type: types.PendingRecordTypeVersionWrite, KBID: "kb", VersionID: 5, Changes: changesFixture("before")})
				if err := recovered.WriteCommit(ctx, 5); err != nil {
					t.Fatal(err)
				}
			}
			if err := recovered.WriteCursor(ctx, "after", 6); err != nil {
				t.Fatal(err)
			}
			mustCloseFileWAL(t, recovered)
			reopened := mustOpenFileWAL(t, file)
			defer mustCloseFileWAL(t, reopened)
			requirePending(t, reopened)
			if cursors, err := reopened.RecoverCursors(ctx); err != nil || cursors["after"] != 6 {
				t.Fatalf("append lost: %v, %v", cursors, err)
			}
		})
	}
}

func TestFileWAL_DamagedTail(t *testing.T) {
	for _, damage := range []string{"short", "length", "checksum"} {
		t.Run(damage, func(t *testing.T) {
			path, frames := seedLog(t)
			data := mustReadLog(t, path)
			end := int64(len(data))
			switch damage {
			case "short":
				data = append(data, 2, 0, 0, 0, 16, 0xab, 0xcd)
			case "length":
				data = append(data, 2, 255, 255, 255, 255)
			case "checksum":
				end = frames[5].start
				data[end+recordHeaderLen] ^= 0xff
			}
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			w := mustOpenFileWAL(t, path)
			defer mustCloseFileWAL(t, w)
			if !bytes.Equal(mustReadLog(t, path), data[:end]) {
				t.Fatal("incorrect tail repair")
			}
			if damage == "checksum" {
				requirePending(t, w, types.PendingRecord{Type: types.PendingRecordTypeVersionWrite, KBID: "kb1", VersionID: 2, ParentVersionID: 1, Changes: changesFixture("doc")})
			} else {
				requirePending(t, w)
			}
		})
	}
}

// appendRecordOfType appends a record with a valid checksum but an arbitrary
// type tag, which is what a newer build's log looks like to this one.
func appendRecordOfType(t *testing.T, path string, kind byte, payload []byte) {
	t.Helper()
	header := make([]byte, recordHeaderLen)
	header[0] = kind
	binary.BigEndian.PutUint32(header[1:5], uint32(len(payload)))
	crc := crc32.Update(0, walCRC, header)
	crc = crc32.Update(crc, walCRC, payload)
	crcBytes := make([]byte, recordCRCLen)
	binary.BigEndian.PutUint32(crcBytes, crc)

	frame := append(append(append([]byte{}, header...), payload...), crcBytes...)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatalf("open %s for append: %v", path, err)
	}
	defer f.Close()
	if _, err := f.Write(frame); err != nil {
		t.Fatalf("append record: %v", err)
	}
}

// TestFileWAL_UnknownRecordTypeRefusesToStart covers the case where the framing
// and the checksum are both fine and the log simply contains a record this build
// cannot interpret — a log written by a newer binary, say. Treating that as the
// end of the log and truncating it would destroy a log that is in perfect
// condition, so it is a refusal too, but a distinguishable one: the fix is to
// run the matching version, not to inspect the disk.
func TestFileWAL_UnknownRecordTypeRefusesToStart(t *testing.T) {
	path, _ := seedLog(t)
	appendRecordOfType(t, path, 0x7F, []byte("future"))

	before := mustReadLog(t, path)
	w, err := NewFileWAL(path)
	if !bytes.Equal(before, mustReadLog(t, path)) {
		t.Error("unknown record modified")
	}
	if err == nil {
		w.Close()
		t.Fatal("NewFileWAL accepted a record type it does not understand; it must refuse rather than truncate a healthy log")
	}
	if !errors.Is(err, ErrUnknownRecord) {
		t.Fatalf("error = %v, want errors.Is(err, ErrUnknownRecord)", err)
	}
}
