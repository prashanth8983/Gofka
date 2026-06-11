package log

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Cleanup policies for LogConfig.CleanupPolicy. Mirrors Kafka: a log is
// either compacted OR size/age-deleted, never both.
const (
	CleanupPolicyDelete  = "delete"
	CleanupPolicyCompact = "compact"
)

// LogConfig controls segment rolling, retention, and the durability (flush)
// policy of a partition log.
type LogConfig struct {
	// SegmentMaxBytes rolls the active segment once it reaches this size.
	SegmentMaxBytes int64
	// SegmentMaxAge rolls the active segment once it is older than this,
	// so retention can eventually delete it even on low-traffic partitions.
	// Zero disables time-based rolling.
	SegmentMaxAge time.Duration
	// RetentionBytes caps the total size of the log; oldest segments are
	// deleted first. Zero means unlimited.
	RetentionBytes int64
	// RetentionAge deletes segments whose newest data is older than this.
	// Zero means unlimited.
	RetentionAge time.Duration
	// FlushEveryMessages fsyncs the active segment after this many appends.
	// Zero relies on FlushInterval alone (Kafka-style page-cache durability,
	// where replication is the primary guarantee).
	FlushEveryMessages int64
	// FlushInterval is the background fsync cadence for the active segment.
	FlushInterval time.Duration
	// IndexIntervalBytes is the sparse-index granularity passed to segments.
	IndexIntervalBytes int64
	// PreallocateSegments extends the active segment file to
	// SegmentMaxBytes at creation (sparse), avoiding file-extension
	// serialization in the filesystem on parallel appends. Padding is
	// trimmed when the segment rolls or the log closes.
	PreallocateSegments bool
	// CleanupPolicy selects how old data is reclaimed: "delete" (default)
	// removes whole segments via RetentionBytes/RetentionAge; "compact"
	// keeps only the latest record per key (size/age deletion is disabled).
	CleanupPolicy string
	// RemoteStorage, when non-nil, enables tiered storage: closed segments
	// are uploaded to the remote tier, local copies are reclaimed by the
	// LOCAL retention policy, and RetentionBytes/RetentionAge become the
	// TOTAL (remote-inclusive) retention policy. Tiering is disabled for
	// compacted topics (CleanupPolicy "compact"). See tiered.go.
	RemoteStorage RemoteStorage
	// LocalRetentionBytes caps the bytes kept on local disk once segments
	// are safely uploaded. Zero falls back to RetentionBytes.
	LocalRetentionBytes int64
	// LocalRetentionAge bounds how long uploaded segments stay on local
	// disk. Zero falls back to RetentionAge.
	LocalRetentionAge time.Duration
	// RemoteFetchCacheDir is where remote segments are downloaded for
	// reads. Empty defaults to <logdir>/.remote-cache.
	RemoteFetchCacheDir string
}

// DefaultLogConfig returns the production defaults.
func DefaultLogConfig() *LogConfig {
	return &LogConfig{
		SegmentMaxBytes:    64 * 1024 * 1024,
		SegmentMaxAge:      7 * 24 * time.Hour,
		RetentionBytes:     0,
		RetentionAge:       7 * 24 * time.Hour,
		FlushEveryMessages: 0,
		FlushInterval:      100 * time.Millisecond,
		IndexIntervalBytes:  DefaultIndexIntervalBytes,
		CleanupPolicy:       CleanupPolicyDelete,
		PreallocateSegments: true,
	}
}

// Log manages the segments of a topic partition.
type Log struct {
	mu            sync.RWMutex
	dir           string
	config        *LogConfig
	segments      []*Segment
	activeSegment *Segment

	appendsSinceFlush int64

	// epochs is the leader-epoch -> start-offset checkpoint (KIP-101 style).
	epochs *epochCheckpoint

	// remote holds the tiered-storage state (see tiered.go); inert when
	// config.RemoteStorage is nil.
	remote remoteTierState

	done   chan struct{}
	closed bool
	wg     sync.WaitGroup
}

// NewLog creates a Log with default configuration.
func NewLog(dir string) (*Log, error) {
	return NewLogWithConfig(dir, DefaultLogConfig())
}

// NewLogWithConfig creates a new Log instance, recovering existing segments
// from dir and starting the background flush/retention loop.
func NewLogWithConfig(dir string, config *LogConfig) (*Log, error) {
	if config == nil {
		config = DefaultLogConfig()
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create log directory: %w", err)
	}

	l := &Log{
		dir:    dir,
		config: config,
		done:   make(chan struct{}),
	}

	// Finish or discard the leftovers of an interrupted compaction before
	// loading segments: a *.log.cleaned whose original .log still exists is
	// an orphan and is deleted; one whose original is gone is a completed
	// rewrite whose swap was interrupted, and is renamed into place.
	if err := cleanupCleanedFiles(dir); err != nil {
		return nil, err
	}

	if err := l.loadSegments(); err != nil {
		return nil, err
	}

	epochs, err := openEpochCheckpoint(filepath.Join(dir, epochCheckpointFilename))
	if err != nil {
		return nil, fmt.Errorf("failed to load leader epoch checkpoint: %w", err)
	}
	l.epochs = epochs

	if err := l.initRemoteTier(); err != nil {
		return nil, err
	}

	l.wg.Add(1)
	go l.maintenanceLoop()

	return l, nil
}

// activeSegmentConfig is segmentConfig plus preallocation (only the active
// segment is ever preallocated).
func (l *Log) activeSegmentConfig(baseOffset int64) *SegmentConfig {
	cfg := l.segmentConfig(baseOffset)
	cfg.Preallocate = l.config.PreallocateSegments
	return cfg
}

func (l *Log) segmentConfig(baseOffset int64) *SegmentConfig {
	return &SegmentConfig{
		BaseOffset:         baseOffset,
		MaxSize:            l.config.SegmentMaxBytes,
		IndexIntervalBytes: l.config.IndexIntervalBytes,
	}
}

func (l *Log) loadSegments() error {
	files, err := os.ReadDir(l.dir)
	if err != nil {
		return fmt.Errorf("failed to read log directory: %w", err)
	}

	var segmentPaths []string
	for _, file := range files {
		if strings.HasSuffix(file.Name(), ".log") {
			segmentPaths = append(segmentPaths, filepath.Join(l.dir, file.Name()))
		}
	}

	sort.Strings(segmentPaths)

	for _, path := range segmentPaths {
		baseOffset, err := strconv.ParseInt(strings.TrimSuffix(filepath.Base(path), ".log"), 10, 64)
		if err != nil {
			return fmt.Errorf("failed to parse base offset from segment file name: %w", err)
		}

		segment, err := NewSegment(path, l.segmentConfig(baseOffset))
		if err != nil {
			return fmt.Errorf("failed to open segment: %w", err)
		}

		l.segments = append(l.segments, segment)
	}

	// Drop segments fully covered by their predecessor. A crash mid-swap
	// during compaction can leave a merged (cleaned) segment in place while
	// some of the originals it absorbed still exist; the cleaned segment is
	// authoritative.
	pruned := l.segments[:0]
	var covered []*Segment
	for _, seg := range l.segments {
		if len(pruned) > 0 {
			prev := pruned[len(pruned)-1]
			if seg.BaseOffset() < prev.NextOffset() && seg.NextOffset() <= prev.NextOffset() {
				covered = append(covered, seg)
				continue
			}
		}
		pruned = append(pruned, seg)
	}
	l.segments = pruned
	for _, seg := range covered {
		_ = seg.Delete()
	}

	if len(l.segments) > 0 {
		l.activeSegment = l.segments[len(l.segments)-1]
		if l.config.PreallocateSegments {
			if err := l.activeSegment.EnsurePreallocated(); err != nil {
				return err
			}
		}
	} else {
		segment, err := NewSegment(filepath.Join(l.dir, "00000000000000000000.log"), l.activeSegmentConfig(0))
		if err != nil {
			return fmt.Errorf("failed to create initial segment: %w", err)
		}
		l.segments = append(l.segments, segment)
		l.activeSegment = segment
	}

	return nil
}

// maintenanceLoop periodically flushes the active segment and applies the
// retention policy until Close is called.
func (l *Log) maintenanceLoop() {
	defer l.wg.Done()

	flushInterval := l.config.FlushInterval
	if flushInterval <= 0 {
		flushInterval = 100 * time.Millisecond
	}
	flushTicker := time.NewTicker(flushInterval)
	retentionTicker := time.NewTicker(time.Minute)
	defer flushTicker.Stop()
	defer retentionTicker.Stop()

	for {
		select {
		case <-l.done:
			return
		case <-flushTicker.C:
			l.flushIfDirty()
		case <-retentionTicker.C:
			if l.config.CleanupPolicy == CleanupPolicyCompact {
				_ = l.Compact()
			} else {
				l.TierAndApplyRetention()
			}
		}
	}
}

func (l *Log) flushIfDirty() {
	l.mu.Lock()
	dirty := l.appendsSinceFlush > 0
	seg := l.activeSegment
	l.appendsSinceFlush = 0
	l.mu.Unlock()

	if dirty && seg != nil {
		_ = seg.Sync()
	}
}

// Close stops background maintenance and flushes and closes all segments.
func (l *Log) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	close(l.done)
	l.mu.Unlock()

	l.wg.Wait()

	l.mu.Lock()
	defer l.mu.Unlock()

	var firstErr error
	for _, s := range l.segments {
		if err := s.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if err := l.closeRemoteSegmentsLocked(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

// Sync flushes the active segment to stable storage.
func (l *Log) Sync() error {
	l.mu.RLock()
	seg := l.activeSegment
	l.mu.RUnlock()

	if seg == nil {
		return nil
	}
	return seg.Sync()
}

// Append appends a message with a nil key to the log, rolling the active
// segment if it is full or too old, and applying the configured flush policy.
func (l *Log) Append(message []byte) (int64, error) {
	return l.AppendKeyed(nil, message)
}

// AppendKeyed appends a keyed record to the log and returns its assigned
// offset. A nil key produces a record that is never compacted; an empty
// value on a keyed record is a tombstone that deletes the key on compaction.
func (l *Log) AppendKeyed(key, value []byte) (int64, error) {
	return l.AppendKeyedWithAttrs(key, value, 0)
}

// AppendKeyedWithAttrs appends a keyed record with an explicit attrs byte
// (bits 0-2 carry the value's compression codec) and returns its assigned
// offset.
func (l *Log) AppendKeyedWithAttrs(key, value []byte, attrs byte) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return 0, fmt.Errorf("log is closed")
	}

	if l.shouldRollLocked() {
		if err := l.rollLocked(); err != nil {
			return 0, err
		}
	}

	offset, err := l.activeSegment.AppendKeyedWithAttrs(key, value, attrs)
	if err != nil {
		return 0, err
	}

	if err := l.applyFlushPolicyLocked(1); err != nil {
		return 0, err
	}

	return offset, nil
}

// AppendBatch appends one BATCH envelope covering count logical offsets: the
// batch is assigned base = the current log end offset, occupies
// [base, base+count), and advances the LEO by count. The payload is opaque to
// the log layer (callers store Gofka-framed records or raw Kafka wire
// batches). One lock acquisition, one write and one index operation cover the
// whole batch; the flush policy counts count records. Batch appends are
// rejected on compacted logs (CleanupPolicy "compact") because compaction
// cannot inspect keys inside an opaque batch payload.
func (l *Log) AppendBatch(count int32, attrs byte, payload []byte) (baseOffset int64, err error) {
	if count < 1 {
		return 0, fmt.Errorf("batch record count must be >= 1, got %d", count)
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return 0, fmt.Errorf("log is closed")
	}
	if l.config.CleanupPolicy == CleanupPolicyCompact {
		return 0, fmt.Errorf("batch records are not supported on compacted logs (cleanup policy %q)", CleanupPolicyCompact)
	}

	if l.shouldRollLocked() {
		if err := l.rollLocked(); err != nil {
			return 0, err
		}
	}

	base, err := l.activeSegment.AppendBatch(count, attrs, payload)
	if err != nil {
		return 0, err
	}

	if err := l.applyFlushPolicyLocked(int64(count)); err != nil {
		return 0, err
	}

	return base, nil
}

// AppendEnvelope appends a pre-encoded record envelope (plain or batch)
// verbatim. Used by replication followers copying records from the leader:
// the envelope's magic byte is validated and its embedded (base) offset must
// equal the current log end offset (an offset ahead of or behind the LEO is
// an error — a batch base inside previously appended records is "behind").
// nextOffset advances to the embedded offset + span (1 for plain records,
// count for batch envelopes).
func (l *Log) AppendEnvelope(envelope []byte) (int64, error) {
	embOffset, span, attrs, err := envelopeHeader(envelope)
	if err != nil {
		return 0, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return 0, fmt.Errorf("log is closed")
	}
	if IsBatch(attrs) && l.config.CleanupPolicy == CleanupPolicyCompact {
		return 0, fmt.Errorf("batch records are not supported on compacted logs (cleanup policy %q)", CleanupPolicyCompact)
	}

	leo := l.activeSegment.NextOffset()
	if embOffset > leo {
		return 0, fmt.Errorf("envelope offset %d is ahead of log end offset %d", embOffset, leo)
	}
	if embOffset < leo {
		return 0, fmt.Errorf("envelope offset %d is behind log end offset %d", embOffset, leo)
	}

	if l.shouldRollLocked() {
		if err := l.rollLocked(); err != nil {
			return 0, err
		}
	}

	offset, err := l.activeSegment.AppendEnvelope(envelope)
	if err != nil {
		return 0, err
	}

	if err := l.applyFlushPolicyLocked(span); err != nil {
		return 0, err
	}

	return offset, nil
}

// applyFlushPolicyLocked counts n appended records against
// FlushEveryMessages (a batch envelope counts its record count) and fsyncs
// the active segment when the threshold is crossed. Caller must hold l.mu.
func (l *Log) applyFlushPolicyLocked(n int64) error {
	l.appendsSinceFlush += n
	if l.config.FlushEveryMessages > 0 && l.appendsSinceFlush >= l.config.FlushEveryMessages {
		l.appendsSinceFlush = 0
		if err := l.activeSegment.Sync(); err != nil {
			return fmt.Errorf("failed to flush segment: %w", err)
		}
	}
	return nil
}

func (l *Log) shouldRollLocked() bool {
	if l.activeSegment.IsFull() {
		return true
	}
	if l.config.SegmentMaxAge > 0 && l.activeSegment.Size() > 0 &&
		time.Since(l.activeSegment.CreatedAt()) > l.config.SegmentMaxAge {
		return true
	}
	return false
}

func (l *Log) rollLocked() error {
	// Make the outgoing segment durable before opening its successor, and
	// trim its preallocation padding (it will never be appended to again;
	// tiering and backups must see only real bytes).
	if err := l.activeSegment.Sync(); err != nil {
		return fmt.Errorf("failed to sync segment before roll: %w", err)
	}
	if err := l.activeSegment.Trim(); err != nil {
		return fmt.Errorf("failed to trim segment before roll: %w", err)
	}

	newBaseOffset := l.activeSegment.NextOffset()
	path := filepath.Join(l.dir, fmt.Sprintf("%020d.log", newBaseOffset))
	segment, err := NewSegment(path, l.activeSegmentConfig(newBaseOffset))
	if err != nil {
		return fmt.Errorf("failed to create new segment: %w", err)
	}
	l.segments = append(l.segments, segment)
	l.activeSegment = segment
	return nil
}

// Read reads the VALUE of the record at a given offset. Returns
// ErrOffsetCompacted if the record at that offset was removed by compaction;
// callers can skip forward (e.g. via ReadValues) in that case. Returns
// ErrInsideBatch if the offset is covered by a batch envelope — single-record
// reads never explode batches; use ReadEnvelopesFrom.
func (l *Log) Read(offset int64) ([]byte, error) {
	_, value, err := l.ReadRecord(offset)
	return value, err
}

// ReadRecord reads the key and value of the record at a given offset.
// Returns ErrOffsetCompacted if the record was removed by compaction, and
// ErrInsideBatch if the offset is covered by a batch envelope (including the
// batch's base offset). Offsets below the local base offset are served from
// the remote tier when tiered storage is enabled.
func (l *Log) ReadRecord(offset int64) (key, value []byte, err error) {
	if k, v, handled, rerr := l.readRecordRemote(offset); handled {
		return k, v, rerr
	}

	l.mu.RLock()
	defer l.mu.RUnlock()

	for i := len(l.segments) - 1; i >= 0; i-- {
		segment := l.segments[i]
		if offset >= segment.BaseOffset() {
			if offset >= segment.NextOffset() && i+1 < len(l.segments) {
				// The offset falls in the gap between this segment's last
				// surviving record and the next segment's base: a tail hole
				// left by compaction.
				return nil, nil, ErrOffsetCompacted
			}
			return segment.ReadRecord(offset)
		}
	}

	return nil, nil, fmt.Errorf("offset %d not found in any segment", offset)
}

// ReadBatch reads a batch of records starting from the given offset, up to
// maxBytes of payload (at least one record is always returned when data is
// available). It returns whole record ENVELOPES — suitable for verbatim
// replication between brokers via AppendEnvelope — plus the next offset to
// read. Offsets compacted away are skipped. When startOffset falls anywhere
// inside a batch envelope's [base, base+count) span, the WHOLE batch envelope
// is returned first (callers slice logically).
func (l *Log) ReadBatch(startOffset int64, maxBytes int64) ([][]byte, int64, error) {
	if envelopes, next, handled, err := l.readBatchTiered(startOffset, maxBytes); handled {
		return envelopes, next, err
	}

	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.readEnvelopesLocked(startOffset, maxBytes)
}

// ReadValues reads a batch of record VALUES starting from the given offset,
// for consumers. Offset holes left by compaction are skipped. Returns the
// values and the next offset to read. ReadValues only supports plain records:
// encountering a batch envelope returns an error — logs containing batch
// records must be consumed via ReadEnvelopesFrom.
func (l *Log) ReadValues(startOffset int64, maxBytes int64) ([][]byte, int64, error) {
	envelopes, nextOffset, err := l.ReadBatch(startOffset, maxBytes)
	if err != nil {
		return nil, nextOffset, err
	}

	values := make([][]byte, 0, len(envelopes))
	for _, env := range envelopes {
		if attrs, aerr := PeekAttrs(env); aerr == nil && IsBatch(attrs) {
			return values, nextOffset, fmt.Errorf("log contains batch records: ReadValues cannot decode them, use ReadEnvelopesFrom")
		}
		_, _, value, err := DecodeRecord(env)
		if err != nil {
			return values, nextOffset, err
		}
		values = append(values, value)
	}
	return values, nextOffset, nil
}

// Envelope is the logical view of one stored record envelope, unifying plain
// records (Count == 1, Key/Value as written) and batch records (Count > 1 or
// IsBatch(Attrs): BaseOffset is the batch base, Value is the opaque batch
// payload, Key is nil). Raw is the verbatim on-disk envelope (suitable for
// AppendEnvelope replication); Key/Value alias Raw.
type Envelope struct {
	BaseOffset int64
	Count      int32
	Attrs      byte
	Key        []byte
	Value      []byte
	Raw        []byte
}

// ReadEnvelopesFrom reads consecutive envelopes starting from the envelope
// covering startOffset, up to maxBytes of envelope payload (at least one
// envelope is returned when data is available), parsed into the unified
// Envelope form. When startOffset falls inside a batch's [base, base+count)
// span, the containing batch envelope is returned first — callers slice
// logically. Returns the envelopes and the next offset to read. Like
// ReadBatch, it serves offsets below the local base from the remote tier
// when tiered storage is enabled.
func (l *Log) ReadEnvelopesFrom(startOffset int64, maxBytes int64) ([]Envelope, int64, error) {
	raws, nextOffset, err := l.ReadBatch(startOffset, maxBytes)
	if err != nil {
		return nil, nextOffset, err
	}

	envelopes := make([]Envelope, 0, len(raws))
	for _, raw := range raws {
		env, perr := parseEnvelope(raw)
		if perr != nil {
			return envelopes, nextOffset, perr
		}
		envelopes = append(envelopes, env)
	}
	return envelopes, nextOffset, nil
}

// parseEnvelope converts a raw on-disk envelope into the unified Envelope
// form. Key and Value alias raw.
func parseEnvelope(raw []byte) (Envelope, error) {
	attrs, err := PeekAttrs(raw)
	if err != nil {
		return Envelope{}, err
	}
	if IsBatch(attrs) {
		base, count, attrs, payload, err := DecodeBatchHeader(raw)
		if err != nil {
			return Envelope{}, err
		}
		return Envelope{BaseOffset: base, Count: count, Attrs: attrs, Value: payload, Raw: raw}, nil
	}
	offset, attrs, key, value, err := DecodeRecordWithAttrs(raw)
	if err != nil {
		return Envelope{}, err
	}
	return Envelope{BaseOffset: offset, Count: 1, Attrs: attrs, Key: key, Value: value, Raw: raw}, nil
}

// readEnvelopesLocked walks segments from the one containing startOffset,
// collecting record envelopes until maxBytes of envelope payload is reached.
// Caller must hold l.mu (read or write).
func (l *Log) readEnvelopesLocked(startOffset int64, maxBytes int64) ([][]byte, int64, error) {
	startIdx := -1
	for i := len(l.segments) - 1; i >= 0; i-- {
		if startOffset >= l.segments[i].BaseOffset() {
			startIdx = i
			break
		}
	}

	if startIdx == -1 {
		return nil, startOffset, fmt.Errorf("offset %d not found in any segment", startOffset)
	}

	var envelopes [][]byte
	var totalBytes int64
	currentOffset := startOffset

	for i := startIdx; i < len(l.segments); i++ {
		if len(envelopes) > 0 && totalBytes >= maxBytes {
			break
		}
		segment := l.segments[i]

		segEnvelopes, next, err := segment.ReadEnvelopes(currentOffset, maxBytes-totalBytes)
		if err != nil {
			// Return what we have; the next fetch retries from currentOffset.
			return envelopes, currentOffset, nil
		}
		for _, env := range segEnvelopes {
			envelopes = append(envelopes, env)
			totalBytes += int64(len(env))
		}
		if next > currentOffset {
			currentOffset = next
		}
		if currentOffset < segment.NextOffset() {
			// Stopped mid-segment because maxBytes was reached.
			break
		}
		if segment.NextOffset() > currentOffset {
			currentOffset = segment.NextOffset()
		}
	}

	return envelopes, currentOffset, nil
}

// TruncateTo discards all records at and above the given offset. Segments
// entirely above the offset are deleted; the segment containing it is
// truncated in place. An offset that falls INSIDE a batch envelope's
// [base, base+count) span truncates the WHOLE batch: the effective truncation
// point moves down to the batch base (the log layer never splits a batch; in
// practice replication truncates at batch boundaries because followers
// replicate whole envelopes). Epoch-checkpoint entries are pruned from the
// effective truncation point. Used by followers reconciling with a new
// leader.
func (l *Log) TruncateTo(offset int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	// Drop whole segments whose base offset is at or above the target.
	keep := l.segments[:0]
	var toDelete []*Segment
	for _, s := range l.segments {
		if s.BaseOffset() >= offset && s.BaseOffset() > l.segments[0].BaseOffset() {
			toDelete = append(toDelete, s)
		} else {
			keep = append(keep, s)
		}
	}
	l.segments = keep

	for _, s := range toDelete {
		if err := s.Delete(); err != nil {
			return err
		}
	}

	if len(l.segments) == 0 {
		segment, err := NewSegment(filepath.Join(l.dir, "00000000000000000000.log"), l.activeSegmentConfig(0))
		if err != nil {
			return err
		}
		l.segments = append(l.segments, segment)
		l.activeSegment = segment
		if l.epochs != nil {
			_ = l.epochs.TruncateFrom(offset)
		}
		return nil
	}

	last := l.segments[len(l.segments)-1]
	l.activeSegment = last
	prunePoint := offset
	if last.NextOffset() > offset {
		if err := last.TruncateTo(offset); err != nil {
			return err
		}
		// A mid-batch target truncates the whole batch, moving the effective
		// truncation point down to the batch base; epoch history must be
		// pruned from there, not from the requested offset.
		if leo := last.NextOffset(); leo < prunePoint {
			prunePoint = leo
		}
	}

	// Drop leader-epoch history that starts at or beyond the truncation point.
	if l.epochs != nil {
		_ = l.epochs.TruncateFrom(prunePoint)
	}
	return nil
}

// ApplyRetention deletes old segments according to RetentionAge and
// RetentionBytes. The active segment is never deleted.
func (l *Log) ApplyRetention() {
	// Compacted logs are never size/age-deleted (compact OR delete, like Kafka).
	if l.config.CleanupPolicy == CleanupPolicyCompact {
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if len(l.segments) <= 1 {
		return
	}

	var toDelete []*Segment
	candidates := l.segments[:len(l.segments)-1] // never the active segment

	// Age-based: a closed segment's CreatedAt bounds the age of its newest
	// record only loosely, but deleting whole expired segments is the same
	// granularity Kafka uses.
	if l.config.RetentionAge > 0 {
		for _, s := range candidates {
			if time.Since(s.CreatedAt()) > l.config.RetentionAge {
				toDelete = append(toDelete, s)
			} else {
				break // segments are ordered oldest-first
			}
		}
	}

	// Size-based: drop oldest segments until under the cap.
	if l.config.RetentionBytes > 0 {
		var total int64
		for _, s := range l.segments {
			total += s.Size()
		}
		deleted := map[*Segment]bool{}
		for _, s := range toDelete {
			deleted[s] = true
			total -= s.Size()
		}
		for _, s := range candidates {
			if total <= l.config.RetentionBytes {
				break
			}
			if deleted[s] {
				continue
			}
			toDelete = append(toDelete, s)
			deleted[s] = true
			total -= s.Size()
		}
	}

	if len(toDelete) == 0 {
		return
	}

	drop := map[*Segment]bool{}
	for _, s := range toDelete {
		drop[s] = true
	}
	keep := l.segments[:0]
	for _, s := range l.segments {
		if !drop[s] {
			keep = append(keep, s)
		}
	}
	l.segments = keep

	for _, s := range toDelete {
		_ = s.Delete()
	}
}

// GetLogEndOffset returns the log end offset (LEO): the offset that will be
// assigned to the next record.
func (l *Log) GetLogEndOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if l.activeSegment == nil {
		return 0
	}

	return l.activeSegment.NextOffset()
}

// GetBaseOffset returns the earliest offset still available, across the
// remote tier (when tiered storage is enabled) and the local segments.
func (l *Log) GetBaseOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()

	if remoteBase, ok := l.remoteBaseOffsetLocked(); ok {
		if len(l.segments) == 0 || remoteBase < l.segments[0].BaseOffset() {
			return remoteBase
		}
	}

	if len(l.segments) == 0 {
		return 0
	}

	return l.segments[0].BaseOffset()
}

// Size returns the total byte size of all segments.
func (l *Log) Size() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()

	var total int64
	for _, s := range l.segments {
		total += s.Size()
	}
	return total
}

// AppendBatchWith is AppendBatch with an onBase hook invoked after the base
// offset is assigned and before the bytes are written (see
// Segment.AppendBatchWith).
func (l *Log) AppendBatchWith(count int32, attrs byte, payload []byte, onBase func(base int64)) (int64, error) {
	if count < 1 {
		return 0, fmt.Errorf("batch record count must be >= 1, got %d", count)
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return 0, fmt.Errorf("log is closed")
	}
	if l.config.CleanupPolicy == CleanupPolicyCompact {
		return 0, fmt.Errorf("batch records are not supported on compacted logs (cleanup policy %q)", CleanupPolicyCompact)
	}

	if l.shouldRollLocked() {
		if err := l.rollLocked(); err != nil {
			return 0, err
		}
	}

	base, err := l.activeSegment.AppendBatchWith(count, attrs, payload, onBase)
	if err != nil {
		return 0, err
	}

	if err := l.applyFlushPolicyLocked(int64(count)); err != nil {
		return 0, err
	}

	return base, nil
}
