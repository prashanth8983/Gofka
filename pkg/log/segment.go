package log

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// Segment represents a single log segment file plus its sparse offset index.
//
// On-disk record format: [4-byte big-endian length][record envelope]. The
// envelope (see record.go) embeds the record's logical offset, so a compacted
// segment may contain offset holes. Recovery scans the file on open,
// truncating any torn record at the tail, and derives nextOffset from the
// LAST record's embedded offset + 1 — not from the record count — so logs
// with compaction holes recover correctly.
type Segment struct {
	mu         sync.RWMutex
	file       *os.File
	index      *Index
	path       string
	baseOffset int64
	nextOffset int64
	size       int64
	maxSize    int64
	createdAt  time.Time
	// preallocate keeps the file extended to maxSize while this segment is
	// active; logical content ends at size.
	preallocate bool
}

// SegmentConfig holds configuration for a segment.
type SegmentConfig struct {
	BaseOffset         int64
	MaxSize            int64
	IndexIntervalBytes int64
	// Preallocate extends the file to MaxSize at open so appends never
	// grow the file. File-size-extending writes serialize at the
	// filesystem level (measured ~1x parallel scaling on APFS), while
	// writes into preallocated space scale with cores. Only the active
	// segment should be preallocated; Trim reclaims the padding on roll.
	Preallocate bool
}

// indexPathFor derives the .index path for a .log path.
func indexPathFor(logPath string) string {
	return strings.TrimSuffix(logPath, ".log") + ".index"
}

// NewSegment opens (or creates) a segment at path, recovering its state from
// disk: nextOffset and size are derived from a scan of the log file, a torn
// record at the tail is truncated away, and a missing or stale index is
// rebuilt from the log.
func NewSegment(path string, config *SegmentConfig) (*Segment, error) {
	if config == nil {
		config = &SegmentConfig{
			BaseOffset: 0,
			MaxSize:    1024 * 1024 * 10,
		}
	}

	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create segment directory: %w", err)
	}

	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open segment %s: %w", path, err)
	}

	index, err := NewIndex(indexPathFor(path), config.BaseOffset, config.IndexIntervalBytes)
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("failed to open index for segment %s: %w", path, err)
	}

	createdAt := time.Now()
	if info, err := file.Stat(); err == nil && info.Size() > 0 {
		createdAt = info.ModTime()
	}

	s := &Segment{
		file:        file,
		index:       index,
		path:        path,
		baseOffset:  config.BaseOffset,
		nextOffset:  config.BaseOffset,
		maxSize:     config.MaxSize,
		createdAt:   createdAt,
		preallocate: config.Preallocate,
	}

	if err := s.recover(); err != nil {
		index.Close()
		file.Close()
		return nil, fmt.Errorf("failed to recover segment %s: %w", path, err)
	}

	return s, nil
}

// recover scans the log file, validating record framing and envelopes. It
// sets size from what is actually on disk, sets nextOffset from the last
// record's embedded offset + 1, truncates a torn tail record, and rebuilds
// the index if it is missing or inconsistent with the log.
func (s *Segment) recover() error {
	info, err := s.file.Stat()
	if err != nil {
		return fmt.Errorf("failed to stat segment: %w", err)
	}
	fileSize := info.Size()

	count, lastOffset, validSize, err := s.scanRecords(fileSize, nil)
	if err != nil {
		return err
	}

	// Refuse to open pre-envelope (v0) log files instead of silently
	// truncating them as a "corrupt tail": if not a single record parsed but
	// the file contains at least one COMPLETE length-framed payload, the data
	// is from an incompatible format version, not a torn write.
	if count == 0 && fileSize >= 4 {
		var lenBuf [4]byte
		if _, rerr := s.file.ReadAt(lenBuf[:], 0); rerr == nil {
			frameLen := int64(binary.BigEndian.Uint32(lenBuf[:]))
			if frameLen > 0 && 4+frameLen <= fileSize {
				return fmt.Errorf("%w: %s contains complete records without the v1 envelope magic; "+
					"this data predates the keyed-record format and must be migrated or removed",
					ErrIncompatibleFormat, s.path)
			}
		}
	}

	if validSize < fileSize {
		// Torn write at the tail (partial length prefix, truncated payload,
		// an unrecognizable envelope, or preallocated padding) — discard it
		// so appends continue from a clean boundary.
		if err := s.file.Truncate(validSize); err != nil {
			return fmt.Errorf("failed to truncate corrupt tail: %w", err)
		}
		if err := s.file.Sync(); err != nil {
			return fmt.Errorf("failed to sync after tail truncation: %w", err)
		}
	}
	if s.preallocate {
		if err := s.EnsurePreallocated(); err != nil {
			return err
		}
	}

	s.size = validSize
	if count > 0 {
		s.nextOffset = lastOffset + 1
	} else {
		s.nextOffset = s.baseOffset
	}

	if !s.indexConsistent(validSize) {
		if err := s.index.Reset(); err != nil {
			return err
		}
		if validSize > 0 {
			rebuild := func(embOffset, span, filePos, recordBytes int64) error {
				return s.index.MaybeAppend(uint32(embOffset-s.baseOffset), uint32(filePos), recordBytes)
			}
			if _, _, _, err := s.scanRecords(validSize, rebuild); err != nil {
				return fmt.Errorf("failed to rebuild index: %w", err)
			}
		}
	}

	return nil
}

// scanRecords walks the log file from the beginning up to limit, returning
// the number of whole records, the LAST logical offset covered by the last
// whole record (-1 if none; for a batch record this is base+count-1), and the
// byte size they span. A record whose length prefix or payload extends past
// limit — or whose payload is not a valid envelope — terminates the scan (it
// is treated as the torn tail). visit, if non-nil, is called for every whole
// record with its embedded (base) offset and its logical offset span (1 for
// plain records, count for batch records).
func (s *Segment) scanRecords(limit int64, visit func(embOffset, span, filePos, recordBytes int64) error) (records int64, lastOffset int64, validSize int64, err error) {
	var lenBuf [4]byte
	var hdr [recordHeaderLen]byte
	pos := int64(0)
	count := int64(0)
	lastOffset = -1

	for pos+4 <= limit {
		if _, err := s.file.ReadAt(lenBuf[:], pos); err != nil {
			return 0, 0, 0, fmt.Errorf("failed to read record length at %d: %w", pos, err)
		}
		msgLen := int64(binary.BigEndian.Uint32(lenBuf[:]))
		if msgLen == 0 {
			break // preallocated (zeroed) region — logical end of the log
		}
		if pos+4+msgLen > limit {
			break // torn payload
		}
		if msgLen < recordHeaderLen {
			break // too small to be an envelope — corrupt tail
		}
		if _, err := s.file.ReadAt(hdr[:], pos+4); err != nil {
			return 0, 0, 0, fmt.Errorf("failed to read record header at %d: %w", pos, err)
		}
		if hdr[0] != RecordMagic {
			break // not an envelope — corrupt tail
		}
		span, ok := spanFromHeader(hdr[:])
		if !ok {
			break // batch record with an invalid count — corrupt tail
		}
		embOffset := int64(binary.BigEndian.Uint64(hdr[2:10]))
		if visit != nil {
			if err := visit(embOffset, span, pos, 4+msgLen); err != nil {
				return 0, 0, 0, err
			}
		}
		lastOffset = embOffset + span - 1
		pos += 4 + msgLen
		count++
	}

	return count, lastOffset, pos, nil
}

// indexConsistent reports whether the on-disk index can be trusted for this
// log: a non-empty log needs at least one entry, and no entry may point past
// the valid portion of the log file.
func (s *Segment) indexConsistent(validSize int64) bool {
	if validSize == 0 {
		return s.index.Len() == 0
	}
	if s.index.Len() == 0 {
		return false
	}
	lastPos, ok := s.index.LastFilePos()
	return ok && lastPos < validSize
}

// Close flushes and closes the segment and its index. Preallocation
// padding is trimmed so closed segments occupy only their logical size.
func (s *Segment) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	var firstErr error
	if err := s.trimLocked(); err != nil {
		firstErr = err
	}
	if err := s.file.Sync(); err != nil && firstErr == nil {
		firstErr = err
	}
	if err := s.index.Sync(); err != nil && firstErr == nil {
		firstErr = err
	}
	if err := s.index.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	if err := s.file.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

// Delete closes the segment and removes its log and index files.
func (s *Segment) Delete() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.index.Close()
	s.file.Close()

	if err := os.Remove(s.path); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("failed to remove segment file: %w", err)
	}
	if err := os.Remove(s.index.Path()); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("failed to remove index file: %w", err)
	}
	return nil
}

// Append appends a message (with a nil key) and returns its offset.
func (s *Segment) Append(message []byte) (int64, error) {
	return s.AppendKeyed(nil, message)
}

// AppendKeyed appends a keyed record and returns its assigned offset.
func (s *Segment) AppendKeyed(key, value []byte) (int64, error) {
	return s.AppendKeyedWithAttrs(key, value, 0)
}

// AppendKeyedWithAttrs appends a keyed record with an explicit attrs byte
// (bits 0-2 carry the value's compression codec) and returns its offset.
// Batch attrs (bit 4) are rejected: batch records must go through
// AppendBatch, which encodes the count in the keyLen field.
func (s *Segment) AppendKeyedWithAttrs(key, value []byte, attrs byte) (int64, error) {
	if IsBatch(attrs) {
		return 0, fmt.Errorf("batch attrs (0x%02x) are not valid for single-record appends; use AppendBatch", attrs)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.size >= s.maxSize {
		return 0, fmt.Errorf("segment is full (size: %d, maxSize: %d)", s.size, s.maxSize)
	}

	offset := s.nextOffset
	return s.appendEnvelopeLocked(EncodeRecordWithAttrs(offset, key, value, attrs), offset, 1)
}

// AppendBatch appends one BATCH envelope spanning count logical offsets
// [base, base+count), where base is the segment's next offset. The payload is
// opaque to the log layer. Returns the assigned base offset.
func (s *Segment) AppendBatch(count int32, attrs byte, payload []byte) (int64, error) {
	if count < 1 {
		return 0, fmt.Errorf("batch record count must be >= 1, got %d", count)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.size >= s.maxSize {
		return 0, fmt.Errorf("segment is full (size: %d, maxSize: %d)", s.size, s.maxSize)
	}

	base := s.nextOffset
	return s.appendEnvelopeLocked(EncodeBatchRecord(base, count, attrs, payload), base, int64(count))
}

// AppendEnvelope appends a pre-encoded record envelope (plain or batch)
// verbatim. The embedded (base) offset must be at least the segment's next
// offset; nextOffset advances to embedded offset + span, where span is 1 for
// plain records and the record count for batch envelopes (callers enforce
// stricter LEO matching at the Log level).
func (s *Segment) AppendEnvelope(envelope []byte) (int64, error) {
	embOffset, span, _, err := envelopeHeader(envelope)
	if err != nil {
		return 0, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.size >= s.maxSize {
		return 0, fmt.Errorf("segment is full (size: %d, maxSize: %d)", s.size, s.maxSize)
	}
	if embOffset < s.nextOffset {
		return 0, fmt.Errorf("envelope offset %d is behind segment next offset %d", embOffset, s.nextOffset)
	}

	return s.appendEnvelopeLocked(envelope, embOffset, span)
}

// appendEnvelopeLocked frames and writes an envelope whose embedded (base)
// offset is embOffset and which covers span logical offsets, then advances
// nextOffset to embOffset+span. One index MaybeAppend covers the record's
// full byte span. Caller must hold s.mu.
func (s *Segment) appendEnvelopeLocked(envelope []byte, embOffset int64, span int64) (int64, error) {
	frame := make([]byte, 4+len(envelope))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(envelope)))
	copy(frame[4:], envelope)

	filePos := s.size
	if _, err := s.file.WriteAt(frame, filePos); err != nil {
		return 0, fmt.Errorf("failed to write to segment: %w", err)
	}

	s.size += int64(len(frame))
	s.nextOffset = embOffset + span

	relOffset := uint32(embOffset - s.baseOffset)
	if err := s.index.MaybeAppend(relOffset, uint32(filePos), int64(len(frame))); err != nil {
		// The record itself is durable; a failed index append only degrades
		// lookup speed and is repaired on next open.
		return embOffset, nil
	}

	return embOffset, nil
}

// Sync flushes the segment's log and index files to stable storage.
func (s *Segment) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err := s.file.Sync(); err != nil {
		return fmt.Errorf("failed to sync segment: %w", err)
	}
	return s.index.Sync()
}

// Read returns the VALUE of the record stored at the given offset. Returns
// ErrOffsetCompacted if the offset fell inside this segment's range but the
// record was removed by compaction, and ErrInsideBatch if the offset is
// covered by a batch envelope (single-record reads never explode batches).
func (s *Segment) Read(offset int64) ([]byte, error) {
	_, value, err := s.ReadRecord(offset)
	return value, err
}

// ReadRecord returns the key and value of the record at the given offset.
// Returns ErrInsideBatch if the offset is covered by a batch envelope
// (including the batch's base offset).
func (s *Segment) ReadRecord(offset int64) (key, value []byte, err error) {
	envelope, err := s.ReadEnvelope(offset)
	if err != nil {
		return nil, nil, err
	}
	attrs, err := PeekAttrs(envelope)
	if err != nil {
		return nil, nil, err
	}
	if IsBatch(attrs) {
		return nil, nil, fmt.Errorf("%w: offset %d", ErrInsideBatch, offset)
	}
	_, key, value, err = DecodeRecord(envelope)
	return key, value, err
}

// ReadEnvelope returns the whole record envelope COVERING the given offset:
// for an offset that falls anywhere inside a batch's [base, base+count) span
// it returns the whole batch envelope (callers slice logically after checking
// PeekAttrs/IsBatch).
func (s *Segment) ReadEnvelope(offset int64) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if offset < s.baseOffset || offset >= s.nextOffset {
		return nil, fmt.Errorf("offset %d out of range [%d, %d)", offset, s.baseOffset, s.nextOffset)
	}

	fileOffset, err := s.findFileOffsetLocked(offset)
	if err != nil {
		return nil, err
	}

	var lenBuf [4]byte
	if _, err := s.file.ReadAt(lenBuf[:], fileOffset); err != nil {
		return nil, fmt.Errorf("failed to read message length: %w", err)
	}
	msgLen := binary.BigEndian.Uint32(lenBuf[:])

	msgBuf := make([]byte, msgLen)
	if _, err := s.file.ReadAt(msgBuf, fileOffset+4); err != nil {
		return nil, fmt.Errorf("failed to read message: %w", err)
	}

	return msgBuf, nil
}

// ReadEnvelopes reads consecutive record envelopes starting from the record
// COVERING startOffset (when startOffset falls inside a batch's logical span,
// the whole batch envelope is the first result), up to maxBytes of envelope
// payload (always returning at least one record when any exists at or after
// startOffset). Offset holes left by compaction are skipped naturally. It
// returns the envelopes and the next offset to read (last returned embedded
// offset + its span).
func (s *Segment) ReadEnvelopes(startOffset int64, maxBytes int64) ([][]byte, int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if startOffset >= s.nextOffset {
		return nil, startOffset, nil
	}

	target := startOffset
	if target < s.baseOffset {
		target = s.baseOffset
	}

	pos, _, _, found, err := s.seekLocked(target)
	if err != nil {
		return nil, startOffset, err
	}
	if !found {
		return nil, s.nextOffset, nil
	}

	var envelopes [][]byte
	var total int64
	nextOffset := startOffset
	var lenBuf [4]byte

	for pos+4 <= s.size {
		if _, err := s.file.ReadAt(lenBuf[:], pos); err != nil {
			return envelopes, nextOffset, fmt.Errorf("failed to read record length at %d: %w", pos, err)
		}
		msgLen := int64(binary.BigEndian.Uint32(lenBuf[:]))
		if msgLen < recordHeaderLen || pos+4+msgLen > s.size {
			break
		}
		if len(envelopes) > 0 && total+msgLen > maxBytes {
			break
		}
		buf := make([]byte, msgLen)
		if _, err := s.file.ReadAt(buf, pos+4); err != nil {
			return envelopes, nextOffset, fmt.Errorf("failed to read record at %d: %w", pos, err)
		}
		if buf[0] != RecordMagic {
			break
		}
		span, ok := spanFromHeader(buf)
		if !ok {
			break // corrupt batch count — stop before it
		}
		embOffset := int64(binary.BigEndian.Uint64(buf[2:10]))

		envelopes = append(envelopes, buf)
		total += msgLen
		nextOffset = embOffset + span
		pos += 4 + msgLen
	}

	return envelopes, nextOffset, nil
}

// findFileOffsetLocked translates a logical offset into the byte position of
// the record COVERING it: the record whose logical span [emb, emb+span)
// contains the target (span is 1 for plain records, count for batches). It
// seeks via the sparse index, then scans forward comparing embedded offsets.
// If the scan lands on a record beginning after the target, the target was
// removed by compaction and ErrOffsetCompacted is returned. Caller must hold
// s.mu (read or write).
func (s *Segment) findFileOffsetLocked(offset int64) (int64, error) {
	pos, embOffset, _, found, err := s.seekLocked(offset)
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, fmt.Errorf("offset %d not found in segment", offset)
	}
	if embOffset > offset {
		return 0, ErrOffsetCompacted
	}
	return pos, nil
}

// seekLocked returns the file position, embedded (base) offset and logical
// span of the first record whose span END is beyond target, i.e. the record
// covering target ([emb, emb+span) contains it) or, failing that, the first
// record starting after target. For plain records (span 1) this degenerates
// to "first record with embedded offset >= target". found is false if no such
// record exists. Caller must hold s.mu (read or write).
func (s *Segment) seekLocked(target int64) (filePos int64, embOffset int64, span int64, found bool, err error) {
	rel := int64(0)
	if target > s.baseOffset {
		rel = target - s.baseOffset
	}
	_, pos, ok := s.index.LookupEntry(uint32(rel))
	if !ok {
		pos = 0
	}

	var lenBuf [4]byte
	var hdr [recordHeaderLen]byte
	for pos+4 <= s.size {
		if _, err := s.file.ReadAt(lenBuf[:], pos); err != nil {
			return 0, 0, 0, false, fmt.Errorf("failed to read record length at %d: %w", pos, err)
		}
		msgLen := int64(binary.BigEndian.Uint32(lenBuf[:]))
		if msgLen < recordHeaderLen || pos+4+msgLen > s.size {
			return 0, 0, 0, false, fmt.Errorf("corrupt record framing at %d", pos)
		}
		if _, err := s.file.ReadAt(hdr[:], pos+4); err != nil {
			return 0, 0, 0, false, fmt.Errorf("failed to read record header at %d: %w", pos, err)
		}
		recSpan, ok := spanFromHeader(hdr[:])
		if !ok {
			return 0, 0, 0, false, fmt.Errorf("corrupt batch record count at %d", pos)
		}
		emb := int64(binary.BigEndian.Uint64(hdr[2:10]))
		if emb+recSpan > target {
			return pos, emb, recSpan, true, nil
		}
		pos += 4 + msgLen
	}

	return 0, 0, 0, false, nil
}

// TruncateTo discards all records whose logical span reaches the given
// offset or beyond. An offset that falls INSIDE a batch's [base, base+count)
// span truncates the WHOLE batch — the effective truncation point moves down
// to the batch base, since the log layer never splits a batch envelope. (In
// practice replication always truncates at batch boundaries because
// followers replicate whole envelopes.) Used by followers to reconcile
// divergent logs after a leader change. nextOffset is re-derived from the
// surviving records, so truncating into a compaction hole lands on the last
// surviving record's span end.
func (s *Segment) TruncateTo(offset int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if offset >= s.nextOffset {
		return nil
	}

	var filePos int64
	if offset <= s.baseOffset {
		filePos = 0
	} else {
		pos, _, _, found, err := s.seekLocked(offset)
		if err != nil {
			return err
		}
		if !found {
			return nil // nothing at or above offset
		}
		filePos = pos
	}

	if err := s.file.Truncate(filePos); err != nil {
		return fmt.Errorf("failed to truncate segment: %w", err)
	}
	if err := s.file.Sync(); err != nil {
		return fmt.Errorf("failed to sync after truncation: %w", err)
	}

	s.size = filePos

	// Rebuild the index and nextOffset for the surviving prefix.
	if err := s.index.Reset(); err != nil {
		return err
	}
	rebuild := func(embOffset, span, pos, recordBytes int64) error {
		return s.index.MaybeAppend(uint32(embOffset-s.baseOffset), uint32(pos), recordBytes)
	}
	count, lastOffset, _, err := s.scanRecords(s.size, rebuild)
	if err != nil {
		return fmt.Errorf("failed to rebuild index after truncation: %w", err)
	}
	if count > 0 {
		s.nextOffset = lastOffset + 1
	} else {
		s.nextOffset = s.baseOffset
	}
	return nil
}

// IsFull returns true if the segment has reached its size limit.
func (s *Segment) IsFull() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.size >= s.maxSize
}

// Size returns the byte size of the segment's log file.
func (s *Segment) Size() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.size
}

// BaseOffset returns the base offset of the segment.
func (s *Segment) BaseOffset() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.baseOffset
}

// NextOffset returns the next offset that will be assigned.
func (s *Segment) NextOffset() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.nextOffset
}

// CreatedAt returns when the segment was created (or the mod time of an
// existing file at open). Used for time-based rolling and retention.
func (s *Segment) CreatedAt() time.Time {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.createdAt
}

// EnsurePreallocated extends the file to maxSize (sparse) so subsequent
// appends write into already-sized space instead of extending the file.
func (s *Segment) EnsurePreallocated() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.preallocate = true
	info, err := s.file.Stat()
	if err != nil {
		return fmt.Errorf("failed to stat segment for preallocation: %w", err)
	}
	if info.Size() >= s.maxSize {
		return nil
	}
	if err := s.file.Truncate(s.maxSize); err != nil {
		return fmt.Errorf("failed to preallocate segment: %w", err)
	}
	return nil
}

// Trim shrinks the file back to its logical size, reclaiming preallocation
// padding. Called when a segment stops being the active one.
func (s *Segment) Trim() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.trimLocked()
}

func (s *Segment) trimLocked() error {
	s.preallocate = false
	info, err := s.file.Stat()
	if err != nil {
		return nil // best-effort; closed/deleted files are fine
	}
	if info.Size() <= s.size {
		return nil
	}
	if err := s.file.Truncate(s.size); err != nil {
		return fmt.Errorf("failed to trim segment padding: %w", err)
	}
	return nil
}

// AppendBatchWith is AppendBatch with an onBase hook invoked after the base
// offset is assigned (under the segment lock) and before the payload is
// encoded and written. The Kafka bridge uses it to stamp the assigned base
// offset into raw wire-format batch bytes atomically with the append.
func (s *Segment) AppendBatchWith(count int32, attrs byte, payload []byte, onBase func(base int64)) (int64, error) {
	if count < 1 {
		return 0, fmt.Errorf("batch record count must be >= 1, got %d", count)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.size >= s.maxSize {
		return 0, fmt.Errorf("segment is full (size: %d, maxSize: %d)", s.size, s.maxSize)
	}

	base := s.nextOffset
	if onBase != nil {
		onBase(base)
	}
	return s.appendEnvelopeLocked(EncodeBatchRecord(base, count, attrs, payload), base, int64(count))
}
