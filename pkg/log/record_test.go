package log

import (
	"bytes"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
)

func TestEncodeDecodeRecord_RoundTrip(t *testing.T) {
	cases := []struct {
		name   string
		offset int64
		key    []byte
		value  []byte
	}{
		{"keyed", 42, []byte("user-1"), []byte("hello")},
		{"nil key", 7, nil, []byte("plain message")},
		{"empty key", 0, []byte{}, []byte("v")},
		{"tombstone (empty value)", 123456789, []byte("k"), []byte{}},
		{"nil value", 3, []byte("k2"), nil},
		{"large offset", 1<<40 + 17, []byte("key"), []byte("value")},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := EncodeRecord(tc.offset, tc.key, tc.value)

			if env[0] != RecordMagic {
				t.Errorf("magic=0x%02x, want 0x%02x", env[0], RecordMagic)
			}
			wantLen := recordHeaderLen + len(tc.key) + len(tc.value)
			if len(env) != wantLen {
				t.Errorf("envelope len=%d, want %d", len(env), wantLen)
			}

			off, key, value, err := DecodeRecord(env)
			if err != nil {
				t.Fatalf("DecodeRecord: %v", err)
			}
			if off != tc.offset {
				t.Errorf("offset=%d, want %d", off, tc.offset)
			}
			if tc.key == nil {
				if key != nil {
					t.Errorf("key=%q, want nil", key)
				}
			} else if key == nil || !bytes.Equal(key, tc.key) {
				t.Errorf("key=%q, want %q", key, tc.key)
			}
			if !bytes.Equal(value, tc.value) {
				t.Errorf("value=%q, want %q", value, tc.value)
			}
		})
	}
}

func TestDecodeRecord_Errors(t *testing.T) {
	// Too short.
	if _, _, _, err := DecodeRecord([]byte{0x47, 0}); !errors.Is(err, ErrInvalidRecord) {
		t.Errorf("short envelope: err=%v, want ErrInvalidRecord", err)
	}

	// Bad magic.
	env := EncodeRecord(1, []byte("k"), []byte("v"))
	env[0] = 0x00
	if _, _, _, err := DecodeRecord(env); !errors.Is(err, ErrInvalidRecord) {
		t.Errorf("bad magic: err=%v, want ErrInvalidRecord", err)
	}

	// Key length pointing past the envelope.
	env = EncodeRecord(1, []byte("k"), []byte("v"))
	env[10], env[11], env[12], env[13] = 0, 0, 0, 200
	if _, _, _, err := DecodeRecord(env); !errors.Is(err, ErrInvalidRecord) {
		t.Errorf("oversized keyLen: err=%v, want ErrInvalidRecord", err)
	}
}

func TestLog_AppendKeyedReadRecord(t *testing.T) {
	dir := t.TempDir()
	l, err := NewLog(dir)
	if err != nil {
		t.Fatalf("NewLog: %v", err)
	}
	defer l.Close()

	off1, err := l.AppendKeyed([]byte("user-1"), []byte("v1"))
	if err != nil {
		t.Fatalf("AppendKeyed: %v", err)
	}
	off2, err := l.AppendKeyed(nil, []byte("no-key"))
	if err != nil {
		t.Fatalf("AppendKeyed nil key: %v", err)
	}

	key, value, err := l.ReadRecord(off1)
	if err != nil {
		t.Fatalf("ReadRecord: %v", err)
	}
	if string(key) != "user-1" || string(value) != "v1" {
		t.Errorf("ReadRecord=(%q,%q), want (user-1,v1)", key, value)
	}

	key, value, err = l.ReadRecord(off2)
	if err != nil {
		t.Fatalf("ReadRecord: %v", err)
	}
	if key != nil || string(value) != "no-key" {
		t.Errorf("ReadRecord=(%v,%q), want (nil,no-key)", key, value)
	}

	// Read keeps returning the value only.
	v, err := l.Read(off1)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if string(v) != "v1" {
		t.Errorf("Read=%q, want v1", v)
	}
}

func TestLog_AppendEnvelopeValidation(t *testing.T) {
	dir := t.TempDir()
	l, err := NewLog(dir)
	if err != nil {
		t.Fatalf("NewLog: %v", err)
	}
	defer l.Close()

	if _, err := l.Append([]byte("m0")); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append([]byte("m1")); err != nil {
		t.Fatal(err)
	}
	leo := l.GetLogEndOffset() // 2

	// Embedded offset == LEO: accepted, advances LEO.
	off, err := l.AppendEnvelope(EncodeRecord(leo, []byte("k"), []byte("v")))
	if err != nil {
		t.Fatalf("AppendEnvelope at LEO: %v", err)
	}
	if off != leo {
		t.Errorf("AppendEnvelope offset=%d, want %d", off, leo)
	}
	if got := l.GetLogEndOffset(); got != leo+1 {
		t.Errorf("LEO after AppendEnvelope=%d, want %d", got, leo+1)
	}

	// Embedded offset ahead of LEO: error.
	if _, err := l.AppendEnvelope(EncodeRecord(leo+5, nil, []byte("v"))); err == nil {
		t.Error("AppendEnvelope ahead of LEO should error")
	}

	// Embedded offset behind LEO: error.
	if _, err := l.AppendEnvelope(EncodeRecord(0, nil, []byte("v"))); err == nil {
		t.Error("AppendEnvelope behind LEO should error")
	}

	// Bad magic: error.
	bad := EncodeRecord(l.GetLogEndOffset(), nil, []byte("v"))
	bad[0] = 0x00
	if _, err := l.AppendEnvelope(bad); !errors.Is(err, ErrInvalidRecord) {
		t.Errorf("bad magic: err=%v, want ErrInvalidRecord", err)
	}

	// Verify the verbatim-appended record reads back.
	key, value, err := l.ReadRecord(leo)
	if err != nil {
		t.Fatalf("ReadRecord: %v", err)
	}
	if string(key) != "k" || string(value) != "v" {
		t.Errorf("ReadRecord=(%q,%q), want (k,v)", key, value)
	}
}

func TestLog_ReplicationMirrorViaEnvelopes(t *testing.T) {
	leaderDir := t.TempDir()
	followerDir := t.TempDir()

	leader, err := NewLog(leaderDir)
	if err != nil {
		t.Fatalf("NewLog leader: %v", err)
	}
	defer leader.Close()

	for i := 0; i < 10; i++ {
		if _, err := leader.AppendKeyed([]byte(fmt.Sprintf("k%d", i%3)), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatalf("AppendKeyed: %v", err)
		}
	}

	follower, err := NewLog(followerDir)
	if err != nil {
		t.Fatalf("NewLog follower: %v", err)
	}
	defer follower.Close()

	// Replicate: copy envelopes verbatim.
	envelopes, next, err := leader.ReadBatch(0, 1<<20)
	if err != nil {
		t.Fatalf("ReadBatch: %v", err)
	}
	for _, env := range envelopes {
		if _, err := follower.AppendEnvelope(env); err != nil {
			t.Fatalf("AppendEnvelope on follower: %v", err)
		}
	}

	if next != leader.GetLogEndOffset() {
		t.Errorf("ReadBatch nextOffset=%d, want %d", next, leader.GetLogEndOffset())
	}
	if follower.GetLogEndOffset() != leader.GetLogEndOffset() {
		t.Errorf("follower LEO=%d, want %d", follower.GetLogEndOffset(), leader.GetLogEndOffset())
	}

	lv, _, err := leader.ReadValues(0, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	fv, _, err := follower.ReadValues(0, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if len(lv) != len(fv) {
		t.Fatalf("value count: leader=%d follower=%d", len(lv), len(fv))
	}
	for i := range lv {
		if !bytes.Equal(lv[i], fv[i]) {
			t.Errorf("value %d: leader=%q follower=%q", i, lv[i], fv[i])
		}
	}
}

func TestSegment_RecoveryWithOffsetHoles(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "00000000000000000000.log")

	s, err := NewSegment(path, &SegmentConfig{BaseOffset: 0, MaxSize: 1 << 20})
	if err != nil {
		t.Fatalf("NewSegment: %v", err)
	}

	// Simulate a compacted segment: offsets 0, 5, 9 with holes between.
	for _, off := range []int64{0, 5, 9} {
		if _, err := s.AppendEnvelope(EncodeRecord(off, []byte("k"), []byte(fmt.Sprintf("v%d", off)))); err != nil {
			t.Fatalf("AppendEnvelope(%d): %v", off, err)
		}
	}
	if s.NextOffset() != 10 {
		t.Errorf("NextOffset=%d, want 10", s.NextOffset())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Recovery must derive nextOffset from the LAST embedded offset + 1, not
	// from the record count (which would be 3).
	s2, err := NewSegment(path, &SegmentConfig{BaseOffset: 0, MaxSize: 1 << 20})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s2.Close()

	if s2.NextOffset() != 10 {
		t.Errorf("NextOffset after recovery=%d, want 10", s2.NextOffset())
	}

	// Existing records readable.
	for _, off := range []int64{0, 5, 9} {
		v, err := s2.Read(off)
		if err != nil {
			t.Fatalf("Read(%d): %v", off, err)
		}
		if string(v) != fmt.Sprintf("v%d", off) {
			t.Errorf("Read(%d)=%q", off, v)
		}
	}

	// Holes report ErrOffsetCompacted.
	for _, off := range []int64{1, 4, 6, 8} {
		if _, err := s2.Read(off); !errors.Is(err, ErrOffsetCompacted) {
			t.Errorf("Read(%d): err=%v, want ErrOffsetCompacted", off, err)
		}
	}

	// Past the end is still a plain out-of-range error.
	if _, err := s2.Read(10); err == nil || errors.Is(err, ErrOffsetCompacted) {
		t.Errorf("Read(10): err=%v, want out-of-range error", err)
	}

	// New appends continue after the hole-derived next offset.
	off, err := s2.Append([]byte("new"))
	if err != nil {
		t.Fatal(err)
	}
	if off != 10 {
		t.Errorf("append offset=%d, want 10", off)
	}
}
