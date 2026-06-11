package log

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// Tiered (remote) storage for the log layer.
//
// When LogConfig.RemoteStorage is set and CleanupPolicy is "delete", closed
// (non-active) segments are uploaded to the remote tier on every retention
// tick, local copies of already-uploaded segments are reclaimed by the LOCAL
// retention policy (LocalRetentionBytes/LocalRetentionAge), and remote
// segments past the TOTAL retention policy (RetentionBytes/RetentionAge) are
// deleted from the remote tier. Reads below the local base offset are served
// by fetching the covering remote segment into a local cache directory.
//
// Tiering is DISABLED for compacted topics (CleanupPolicy == "compact"):
// compaction rewrites segments in place, which would invalidate immutable
// remote copies.

// maxOpenRemoteSegments caps how many fetched remote segments a Log keeps
// open at once (LRU; eviction closes the segment and deletes the cached
// files).
const maxOpenRemoteSegments = 4

// RemoteSegmentInfo describes one segment stored in the remote tier.
type RemoteSegmentInfo struct {
	BaseOffset int64     `json:"base_offset"`
	NextOffset int64     `json:"next_offset"`
	Size       int64     `json:"size"`
	UploadedAt time.Time `json:"uploaded_at"`
}

// RemoteStorage is the remote tier abstraction. partitionDir is a logical
// key identifying the partition (the last two components of the log
// directory, e.g. "topic/partition-0"). Implementations must make uploads
// atomic (a crash mid-upload must not surface a partial segment via
// ListSegments) and ListSegments cheap (no segment scanning).
type RemoteStorage interface {
	// UploadSegment copies the segment's log and index files to the remote
	// tier under partitionDir/baseOffset. It must be idempotent.
	UploadSegment(partitionDir string, baseOffset int64, logPath, indexPath string) error
	// FetchSegment downloads the segment's .log and .index files into
	// destDir and returns the local path of the .log file.
	FetchSegment(partitionDir string, baseOffset int64, destDir string) (logPath string, err error)
	// ListSegments returns metadata for every complete segment stored under
	// partitionDir, sorted by base offset.
	ListSegments(partitionDir string) ([]RemoteSegmentInfo, error)
	// DeleteSegment removes the segment (log, index, and metadata) from the
	// remote tier. Deleting a missing segment is not an error.
	DeleteSegment(partitionDir string, baseOffset int64) error
}

// remoteTierState is the in-memory tiering state of a Log. Except for
// fetchMu, all fields are guarded by Log.mu.
type remoteTierState struct {
	partitionDir string
	cacheDir     string
	// segments is the seeded remote segment list, sorted by base offset.
	segments []RemoteSegmentInfo
	// uploaded tracks base offsets known to be safely in the remote tier;
	// local deletion is only ever allowed for these.
	uploaded map[int64]bool
	// open caches fetched remote segments by base offset; lru orders them
	// least-recently-used first.
	open map[int64]*Segment
	lru  []int64

	// fetchMu serializes FetchSegment calls so the same segment is never
	// downloaded twice concurrently. It is never held together with Log.mu
	// across a fetch.
	fetchMu sync.Mutex
}

// remoteEnabled reports whether tiering is active for this log.
func (l *Log) remoteEnabled() bool {
	return l.config.RemoteStorage != nil && l.config.CleanupPolicy != CleanupPolicyCompact
}

// partitionDirFor derives the logical remote key from the log directory:
// the last two path components ("topic/partition-N").
func partitionDirFor(dir string) string {
	abs, err := filepath.Abs(dir)
	if err != nil {
		abs = filepath.Clean(dir)
	}
	return filepath.Join(filepath.Base(filepath.Dir(abs)), filepath.Base(abs))
}

// initRemoteTier seeds the remote segment list from RemoteStorage and
// prepares the fetch cache directory. Called once from NewLogWithConfig.
func (l *Log) initRemoteTier() error {
	if !l.remoteEnabled() {
		return nil
	}

	l.remote.partitionDir = partitionDirFor(l.dir)
	l.remote.cacheDir = l.config.RemoteFetchCacheDir
	if l.remote.cacheDir == "" {
		l.remote.cacheDir = filepath.Join(l.dir, ".remote-cache")
	}
	if err := os.MkdirAll(l.remote.cacheDir, 0755); err != nil {
		return fmt.Errorf("failed to create remote fetch cache dir: %w", err)
	}

	infos, err := l.config.RemoteStorage.ListSegments(l.remote.partitionDir)
	if err != nil {
		return fmt.Errorf("failed to list remote segments: %w", err)
	}
	sort.Slice(infos, func(i, j int) bool { return infos[i].BaseOffset < infos[j].BaseOffset })

	l.remote.segments = infos
	l.remote.uploaded = make(map[int64]bool, len(infos))
	for _, info := range infos {
		l.remote.uploaded[info.BaseOffset] = true
	}
	l.remote.open = make(map[int64]*Segment)
	return nil
}

// TierAndApplyRetention is the per-tick maintenance pass. With tiering
// disabled it is exactly ApplyRetention. With tiering enabled it (a) uploads
// closed segments not yet in the remote tier, (b) applies LOCAL retention by
// deleting local segments that are already uploaded, and (c) applies TOTAL
// retention by deleting expired remote segments. Exported so tests (and
// operators) can run a deterministic pass without waiting on the ticker.
func (l *Log) TierAndApplyRetention() {
	if !l.remoteEnabled() {
		l.ApplyRetention()
		return
	}
	l.uploadClosedSegments()
	l.applyLocalRetention()
	l.applyRemoteRetention()
}

// uploadClosedSegments uploads every closed (non-active) segment whose base
// offset is not yet in the uploaded set. Uploads run outside l.mu (closed
// segments are immutable); the uploaded set and remote list are updated
// under l.mu after each success. Re-uploading is idempotent, so a crash
// after upload but before the in-memory bookkeeping is harmless.
func (l *Log) uploadClosedSegments() {
	type pending struct {
		seg     *Segment
		base    int64
		logPath string
	}

	l.mu.RLock()
	var todo []pending
	for _, s := range l.segments {
		if s == l.activeSegment {
			continue
		}
		base := s.BaseOffset()
		if l.remote.uploaded[base] {
			continue
		}
		todo = append(todo, pending{seg: s, base: base, logPath: s.path})
	}
	l.mu.RUnlock()

	for _, p := range todo {
		// Closed segments were synced at roll; sync again defensively so the
		// remote copy can never miss bytes the local page cache still holds.
		if err := p.seg.Sync(); err != nil {
			continue
		}
		if err := l.config.RemoteStorage.UploadSegment(
			l.remote.partitionDir, p.base, p.logPath, indexPathFor(p.logPath),
		); err != nil {
			continue // retried next tick
		}

		info := RemoteSegmentInfo{
			BaseOffset: p.base,
			NextOffset: p.seg.NextOffset(),
			Size:       p.seg.Size(),
			UploadedAt: time.Now(),
		}

		l.mu.Lock()
		l.remote.uploaded[p.base] = true
		l.insertRemoteInfoLocked(info)
		l.mu.Unlock()
	}
}

// insertRemoteInfoLocked inserts or replaces info in the sorted remote
// segment list. Caller must hold l.mu.
func (l *Log) insertRemoteInfoLocked(info RemoteSegmentInfo) {
	i := sort.Search(len(l.remote.segments), func(i int) bool {
		return l.remote.segments[i].BaseOffset >= info.BaseOffset
	})
	if i < len(l.remote.segments) && l.remote.segments[i].BaseOffset == info.BaseOffset {
		l.remote.segments[i] = info
		return
	}
	l.remote.segments = append(l.remote.segments, RemoteSegmentInfo{})
	copy(l.remote.segments[i+1:], l.remote.segments[i:])
	l.remote.segments[i] = info
}

// applyLocalRetention deletes local copies of segments that are already
// uploaded, oldest first, according to LocalRetentionBytes/LocalRetentionAge
// (zero falls back to RetentionBytes/RetentionAge). The active segment and
// any segment not yet uploaded are never deleted, so deletion always removes
// a contiguous uploaded prefix.
func (l *Log) applyLocalRetention() {
	age := l.config.LocalRetentionAge
	if age == 0 {
		age = l.config.RetentionAge
	}
	maxBytes := l.config.LocalRetentionBytes
	if maxBytes == 0 {
		maxBytes = l.config.RetentionBytes
	}
	if age <= 0 && maxBytes <= 0 {
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	var localTotal int64
	for _, s := range l.segments {
		localTotal += s.Size()
	}

	n := 0
	for n < len(l.segments)-1 { // never the active segment
		s := l.segments[n]
		if !l.remote.uploaded[s.BaseOffset()] {
			break // local deletion only AFTER a successful upload
		}
		drop := false
		if age > 0 && time.Since(s.CreatedAt()) > age {
			drop = true
		}
		if maxBytes > 0 && localTotal > maxBytes {
			drop = true
		}
		if !drop {
			break
		}
		localTotal -= s.Size()
		n++
	}
	if n == 0 {
		return
	}

	toDelete := append([]*Segment(nil), l.segments[:n]...)
	l.segments = append(l.segments[:0:0], l.segments[n:]...)
	for _, s := range toDelete {
		_ = s.Delete()
	}
}

// applyRemoteRetention deletes remote segments past the TOTAL retention
// policy (RetentionBytes/RetentionAge), oldest first. Age is judged by
// UploadedAt (a close upper bound on the data's age once segments tier out
// promptly). For the size policy the log's total footprint is the local
// bytes plus the remote-only bytes (remote segments that still have a local
// copy are not double-counted).
func (l *Log) applyRemoteRetention() {
	age := l.config.RetentionAge
	maxBytes := l.config.RetentionBytes
	if age <= 0 && maxBytes <= 0 {
		return
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	localBase := int64(0)
	var total int64
	if len(l.segments) > 0 {
		localBase = l.segments[0].BaseOffset()
	}
	for _, s := range l.segments {
		total += s.Size()
	}
	for _, info := range l.remote.segments {
		if info.NextOffset <= localBase {
			total += info.Size // remote-only data
		}
	}

	n := 0
	for n < len(l.remote.segments) {
		info := l.remote.segments[n]
		drop := false
		if age > 0 && time.Since(info.UploadedAt) > age {
			drop = true
		}
		if maxBytes > 0 && total > maxBytes {
			drop = true
		}
		if !drop {
			break
		}
		if err := l.config.RemoteStorage.DeleteSegment(l.remote.partitionDir, info.BaseOffset); err != nil {
			break // retried next tick
		}
		if info.NextOffset <= localBase {
			total -= info.Size
		}
		// Keep the uploaded flag: if a local copy still exists it must not be
		// re-uploaded (the data is past total retention).
		l.evictOpenRemoteLocked(info.BaseOffset)
		n++
	}
	if n > 0 {
		l.remote.segments = append(l.remote.segments[:0:0], l.remote.segments[n:]...)
	}
}

// remoteBaseOffsetLocked returns the earliest remote base offset and whether
// any remote segment exists. Caller must hold l.mu.
func (l *Log) remoteBaseOffsetLocked() (int64, bool) {
	if !l.remoteEnabled() || len(l.remote.segments) == 0 {
		return 0, false
	}
	return l.remote.segments[0].BaseOffset, true
}

// remoteCoveringLocked finds the remote segment whose range contains offset.
// pastEnd reports that offset is beyond every remote segment (the caller
// should fall through to the local tier). Caller must hold l.mu.
func (l *Log) remoteCoveringLocked(offset int64) (info RemoteSegmentInfo, ok bool, pastEnd bool) {
	segs := l.remote.segments
	if len(segs) == 0 {
		return RemoteSegmentInfo{}, false, true
	}
	if offset >= segs[len(segs)-1].NextOffset {
		return RemoteSegmentInfo{}, false, true
	}
	i := sort.Search(len(segs), func(i int) bool { return segs[i].NextOffset > offset })
	if i == len(segs) || offset < segs[i].BaseOffset {
		// Below the earliest remote segment (or in a gap, which the
		// upload-prefix invariant rules out).
		return RemoteSegmentInfo{}, false, false
	}
	return segs[i], true, false
}

// openRemoteSegment returns an open *Segment for the given remote segment,
// fetching it into the cache directory if needed. The fetch happens outside
// l.mu (fetchMu serializes concurrent fetches); the cache insert double-checks
// under l.mu. The returned segment may be evicted by a concurrent fetch burst,
// in which case reads on it fail and the caller retries.
func (l *Log) openRemoteSegment(info RemoteSegmentInfo) (*Segment, error) {
	l.remote.fetchMu.Lock()
	defer l.remote.fetchMu.Unlock()

	l.mu.Lock()
	if seg, ok := l.remote.open[info.BaseOffset]; ok {
		l.touchRemoteLRULocked(info.BaseOffset)
		l.mu.Unlock()
		return seg, nil
	}
	cacheDir := l.remote.cacheDir
	l.mu.Unlock()

	logPath, err := l.config.RemoteStorage.FetchSegment(l.remote.partitionDir, info.BaseOffset, cacheDir)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch remote segment %d: %w", info.BaseOffset, err)
	}

	// NewSegment's recovery scan validates the downloaded copy.
	seg, err := NewSegment(logPath, &SegmentConfig{
		BaseOffset:         info.BaseOffset,
		MaxSize:            l.config.SegmentMaxBytes,
		IndexIntervalBytes: l.config.IndexIntervalBytes,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to open fetched remote segment %d: %w", info.BaseOffset, err)
	}

	l.mu.Lock()
	l.remote.open[info.BaseOffset] = seg
	l.remote.lru = append(l.remote.lru, info.BaseOffset)
	for len(l.remote.open) > maxOpenRemoteSegments {
		l.evictOpenRemoteLocked(l.remote.lru[0])
	}
	l.mu.Unlock()

	return seg, nil
}

// touchRemoteLRULocked moves base to the most-recently-used end. Caller must
// hold l.mu.
func (l *Log) touchRemoteLRULocked(base int64) {
	for i, b := range l.remote.lru {
		if b == base {
			l.remote.lru = append(append(l.remote.lru[:i:i], l.remote.lru[i+1:]...), base)
			return
		}
	}
}

// evictOpenRemoteLocked closes the cached remote segment and deletes its
// downloaded files. Caller must hold l.mu.
func (l *Log) evictOpenRemoteLocked(base int64) {
	seg, ok := l.remote.open[base]
	if !ok {
		return
	}
	delete(l.remote.open, base)
	for i, b := range l.remote.lru {
		if b == base {
			l.remote.lru = append(l.remote.lru[:i], l.remote.lru[i+1:]...)
			break
		}
	}
	_ = seg.Delete() // close + remove the cached .log/.index
}

// closeRemoteSegmentsLocked closes all cached remote segments (keeping the
// downloaded files for the next open). Caller must hold l.mu.
func (l *Log) closeRemoteSegmentsLocked() error {
	var firstErr error
	for _, seg := range l.remote.open {
		if err := seg.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	l.remote.open = nil
	l.remote.lru = nil
	return firstErr
}

// readRecordRemote serves a single-offset read from the remote tier when the
// offset is below the local base offset. handled is false when the offset is
// local (or tiering is off) and the caller should use the local path.
func (l *Log) readRecordRemote(offset int64) (key, value []byte, handled bool, err error) {
	if !l.remoteEnabled() {
		return nil, nil, false, nil
	}

	l.mu.RLock()
	localBase := int64(0)
	haveLocal := len(l.segments) > 0
	if haveLocal {
		localBase = l.segments[0].BaseOffset()
	}
	info, ok, _ := l.remoteCoveringLocked(offset)
	l.mu.RUnlock()

	if haveLocal && offset >= localBase {
		return nil, nil, false, nil
	}
	if !ok {
		return nil, nil, false, nil // local path produces the not-found error
	}

	seg, err := l.openRemoteSegment(info)
	if err != nil {
		return nil, nil, true, err
	}
	key, value, err = seg.ReadRecord(offset)
	return key, value, true, err
}

// readBatchTiered serves batch reads that start below the local base offset,
// walking remote segments (fetched on demand) and crossing into the local
// tier when the cursor reaches it. handled is false when the read is purely
// local. No lock is held across a fetch.
func (l *Log) readBatchTiered(startOffset, maxBytes int64) (envelopes [][]byte, nextOffset int64, handled bool, err error) {
	if !l.remoteEnabled() {
		return nil, 0, false, nil
	}

	l.mu.RLock()
	haveRemote := len(l.remote.segments) > 0
	localBase := int64(0)
	if len(l.segments) > 0 {
		localBase = l.segments[0].BaseOffset()
	}
	l.mu.RUnlock()

	if !haveRemote || startOffset >= localBase {
		return nil, 0, false, nil
	}

	var total int64
	cur := startOffset

	for {
		l.mu.RLock()
		localBase = int64(1<<63 - 1)
		if len(l.segments) > 0 {
			localBase = l.segments[0].BaseOffset()
		}
		if cur >= localBase {
			// Crossed the boundary: finish from the local tier under the lock.
			local, next, lerr := l.readEnvelopesLocked(cur, maxBytes-total)
			l.mu.RUnlock()
			envelopes = append(envelopes, local...)
			if next > cur {
				cur = next
			}
			if len(envelopes) > 0 {
				lerr = nil
			}
			return envelopes, cur, true, lerr
		}
		info, ok, pastEnd := l.remoteCoveringLocked(cur)
		l.mu.RUnlock()

		if !ok {
			if pastEnd {
				// Between the remote tier's end and the local base (total
				// retention removed the remote copy): skip forward.
				cur = localBase
				continue
			}
			if len(envelopes) > 0 {
				return envelopes, cur, true, nil
			}
			return nil, startOffset, true, fmt.Errorf("offset %d not found in any segment", cur)
		}

		seg, oerr := l.openRemoteSegment(info)
		if oerr != nil {
			if len(envelopes) > 0 {
				return envelopes, cur, true, nil // partial; next fetch retries
			}
			return nil, cur, true, oerr
		}

		segEnvs, next, rerr := seg.ReadEnvelopes(cur, maxBytes-total)
		if rerr != nil {
			if len(envelopes) > 0 || len(segEnvs) > 0 {
				envelopes = append(envelopes, segEnvs...)
				return envelopes, cur, true, nil
			}
			return nil, cur, true, rerr
		}
		for _, env := range segEnvs {
			envelopes = append(envelopes, env)
			total += int64(len(env))
		}
		if next > cur {
			cur = next
		}
		if cur < info.NextOffset {
			// Stopped mid-segment because maxBytes was reached.
			return envelopes, cur, true, nil
		}
		if len(envelopes) > 0 && total >= maxBytes {
			return envelopes, cur, true, nil
		}
		if info.NextOffset > cur {
			cur = info.NextOffset
		}
	}
}

// ---------------------------------------------------------------------------
// FilesystemRemoteStorage: the reference RemoteStorage implementation, rooted
// at a local directory. Object stores (S3, GCS, ...) implement the same
// interface.
// ---------------------------------------------------------------------------

// FilesystemRemoteStorage stores segments under root/partitionDir/. Each
// uploaded segment is three files — <base>.log, <base>.index, and a
// <base>.json metadata sidecar — written via temp+rename with fsync. The
// sidecar is written LAST, so ListSegments (which reads only sidecars) never
// surfaces a partially uploaded segment, and a crash mid-upload leaves only
// ignorable temp/orphan files.
type FilesystemRemoteStorage struct {
	root string
}

// NewFilesystemRemoteStorage creates (if needed) and roots a filesystem
// remote tier at dir.
func NewFilesystemRemoteStorage(root string) (*FilesystemRemoteStorage, error) {
	if err := os.MkdirAll(root, 0755); err != nil {
		return nil, fmt.Errorf("failed to create remote storage root: %w", err)
	}
	return &FilesystemRemoteStorage{root: root}, nil
}

func (f *FilesystemRemoteStorage) segmentPaths(partitionDir string, baseOffset int64) (logPath, indexPath, metaPath string) {
	dir := filepath.Join(f.root, partitionDir)
	prefix := filepath.Join(dir, fmt.Sprintf("%020d", baseOffset))
	return prefix + ".log", prefix + ".index", prefix + ".json"
}

// UploadSegment copies the segment's log and index to the remote root and
// then writes the metadata sidecar (base/next offset, size, upload time).
// All three files are written temp+rename with fsync; the sidecar goes last.
func (f *FilesystemRemoteStorage) UploadSegment(partitionDir string, baseOffset int64, logPath, indexPath string) error {
	dstLog, dstIndex, dstMeta := f.segmentPaths(partitionDir, baseOffset)
	if err := os.MkdirAll(filepath.Dir(dstLog), 0755); err != nil {
		return fmt.Errorf("failed to create remote partition dir: %w", err)
	}

	nextOffset, size, err := scanLogFileForMeta(logPath, baseOffset)
	if err != nil {
		return fmt.Errorf("failed to scan segment for upload metadata: %w", err)
	}

	if err := copyFileAtomic(logPath, dstLog); err != nil {
		return fmt.Errorf("failed to upload log file: %w", err)
	}
	if err := copyFileAtomic(indexPath, dstIndex); err != nil {
		return fmt.Errorf("failed to upload index file: %w", err)
	}

	meta := RemoteSegmentInfo{
		BaseOffset: baseOffset,
		NextOffset: nextOffset,
		Size:       size,
		UploadedAt: time.Now().UTC(),
	}
	data, err := json.Marshal(&meta)
	if err != nil {
		return err
	}
	if err := writeFileAtomic(dstMeta, data); err != nil {
		return fmt.Errorf("failed to write segment metadata: %w", err)
	}
	syncDir(filepath.Dir(dstLog))
	return nil
}

// FetchSegment downloads the segment's .log and .index into destDir
// (temp+rename, so a half-written download is never visible at the final
// path) and returns the local .log path.
func (f *FilesystemRemoteStorage) FetchSegment(partitionDir string, baseOffset int64, destDir string) (string, error) {
	srcLog, srcIndex, _ := f.segmentPaths(partitionDir, baseOffset)
	if err := os.MkdirAll(destDir, 0755); err != nil {
		return "", fmt.Errorf("failed to create fetch destination dir: %w", err)
	}

	dstLog := filepath.Join(destDir, fmt.Sprintf("%020d.log", baseOffset))
	dstIndex := filepath.Join(destDir, fmt.Sprintf("%020d.index", baseOffset))

	if err := copyFileAtomic(srcLog, dstLog); err != nil {
		return "", fmt.Errorf("failed to fetch log file: %w", err)
	}
	if err := copyFileAtomic(srcIndex, dstIndex); err != nil {
		return "", fmt.Errorf("failed to fetch index file: %w", err)
	}
	return dstLog, nil
}

// ListSegments reads the metadata sidecars under partitionDir. Temp files
// and segments without a sidecar (interrupted uploads) are ignored. A
// missing partition directory yields an empty list.
func (f *FilesystemRemoteStorage) ListSegments(partitionDir string) ([]RemoteSegmentInfo, error) {
	dir := filepath.Join(f.root, partitionDir)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to list remote partition dir: %w", err)
	}

	var infos []RemoteSegmentInfo
	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".json" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			continue
		}
		var info RemoteSegmentInfo
		if err := json.Unmarshal(data, &info); err != nil {
			continue // ignore unparseable sidecars
		}
		infos = append(infos, info)
	}
	sort.Slice(infos, func(i, j int) bool { return infos[i].BaseOffset < infos[j].BaseOffset })
	return infos, nil
}

// DeleteSegment removes a remote segment. The sidecar is removed FIRST so a
// crash mid-delete leaves orphan data files that ListSegments ignores rather
// than a listed segment with missing data.
func (f *FilesystemRemoteStorage) DeleteSegment(partitionDir string, baseOffset int64) error {
	dstLog, dstIndex, dstMeta := f.segmentPaths(partitionDir, baseOffset)
	for _, p := range []string{dstMeta, dstLog, dstIndex} {
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("failed to delete remote file %s: %w", p, err)
		}
	}
	return nil
}

// scanLogFileForMeta scans a segment log file (same framing as
// Segment.scanRecords) and returns the next offset (the last record's
// embedded offset + its logical span — 1 for plain records, count for batch
// records — or baseOffset for an empty file) and the valid byte size.
func scanLogFileForMeta(path string, baseOffset int64) (nextOffset int64, size int64, err error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, 0, err
	}
	defer file.Close()

	info, err := file.Stat()
	if err != nil {
		return 0, 0, err
	}
	limit := info.Size()

	var lenBuf [4]byte
	var hdr [recordHeaderLen]byte
	pos := int64(0)
	lastOffset := int64(-1)

	for pos+4 <= limit {
		if _, err := file.ReadAt(lenBuf[:], pos); err != nil {
			return 0, 0, err
		}
		msgLen := int64(binary.BigEndian.Uint32(lenBuf[:]))
		if msgLen < recordHeaderLen || pos+4+msgLen > limit {
			break // torn tail
		}
		if _, err := file.ReadAt(hdr[:], pos+4); err != nil {
			return 0, 0, err
		}
		if hdr[0] != RecordMagic {
			break
		}
		span, ok := spanFromHeader(hdr[:])
		if !ok {
			break // corrupt batch count — treat as torn tail
		}
		lastOffset = int64(binary.BigEndian.Uint64(hdr[2:10])) + span - 1
		pos += 4 + msgLen
	}

	if lastOffset >= 0 {
		return lastOffset + 1, pos, nil
	}
	return baseOffset, pos, nil
}

// copyFileAtomic copies src to dst via a temp file in dst's directory,
// fsyncs it, and renames it into place.
func copyFileAtomic(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	tmp, err := os.CreateTemp(filepath.Dir(dst), filepath.Base(dst)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName) // no-op after a successful rename

	if _, err := io.Copy(tmp, in); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, dst)
}

// writeFileAtomic writes data to path via temp+fsync+rename.
func writeFileAtomic(path string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)

	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmpName, path)
}
