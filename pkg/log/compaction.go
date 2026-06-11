package log

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
)

// cleanedSuffix marks segment files produced by an in-progress compaction.
// They become visible (renamed into place) only after a complete, fsynced
// rewrite, which makes compaction crash-safe: a crash leaves either the
// originals or a complete .cleaned set.
const cleanedSuffix = ".cleaned"

// segPlan is the per-segment outcome of the compaction planning pass.
type segPlan struct {
	seg            *Segment
	totalRecords   int
	survivors      int
	survivingBytes int64 // framed bytes (4-byte prefix + envelope) of survivors
}

// compactGroup is a run of adjacent segments rewritten into one cleaned
// segment named after the first member's base offset.
type compactGroup struct {
	base  int64
	plans []segPlan
	skip  bool // single segment with nothing to remove — leave it alone
}

func (g *compactGroup) cleanedLogPath(dir string) string {
	return filepath.Join(dir, fmt.Sprintf("%020d.log%s", g.base, cleanedSuffix))
}

func (g *compactGroup) cleanedIndexPath(dir string) string {
	return filepath.Join(dir, fmt.Sprintf("%020d.index%s", g.base, cleanedSuffix))
}

// Compact rewrites all non-active segments keeping, for every key, only the
// record with the highest offset (records with nil keys are never removed).
// A keyed record with an empty value is a tombstone: it deletes the key, and
// the tombstone itself is also dropped unless it lives in the most recent
// non-active segment. Embedded offsets are preserved, so compaction leaves
// offset holes that readers skip.
//
// The rewrite is crash-safe: survivors are written to <base>.log.cleaned (+
// index) and fsynced, then — under l.mu — the originals are deleted and the
// cleaned files renamed into place and reopened. Interrupted compactions are
// resolved by NewLogWithConfig on the next open.
func (l *Log) Compact() error {
	l.mu.RLock()
	if l.closed {
		l.mu.RUnlock()
		return fmt.Errorf("log is closed")
	}
	if len(l.segments) < 2 {
		l.mu.RUnlock()
		return nil // nothing but the active segment, which is never compacted
	}
	candidates := make([]*Segment, len(l.segments)-1)
	copy(candidates, l.segments[:len(l.segments)-1])
	l.mu.RUnlock()

	// Pass 1: highest offset per key across all candidate segments. Batch
	// envelopes are opaque to the log layer (their keys are inside the
	// payload), so compaction refuses to run rather than silently dropping
	// or mis-keying data. Batch appends are likewise rejected on compacted
	// logs by AppendBatch/AppendEnvelope.
	latest := make(map[string]int64)
	for _, seg := range candidates {
		envelopes, _, err := seg.ReadEnvelopes(seg.BaseOffset(), math.MaxInt64)
		if err != nil {
			return fmt.Errorf("compaction key scan of %s: %w", seg.path, err)
		}
		for _, env := range envelopes {
			if attrs, aerr := PeekAttrs(env); aerr == nil && IsBatch(attrs) {
				return fmt.Errorf("log %s contains batch records: compaction does not support batch envelopes (use cleanup policy %q)", seg.path, CleanupPolicyDelete)
			}
			offset, key, _, err := DecodeRecord(env)
			if err != nil {
				return fmt.Errorf("compaction decode in %s: %w", seg.path, err)
			}
			if key == nil {
				continue
			}
			if prev, ok := latest[string(key)]; !ok || offset > prev {
				latest[string(key)] = offset
			}
		}
	}

	lastCandidate := candidates[len(candidates)-1]
	survives := func(seg *Segment, offset int64, key, value []byte) bool {
		if key == nil {
			return true // nil-key records cannot be compacted
		}
		if latest[string(key)] != offset {
			return false // a newer record for this key exists
		}
		if len(value) == 0 {
			// Tombstone and it is the latest for the key: keep it only while
			// it lives in the most recent non-active segment, so followers
			// and restarting consumers can still observe the deletion.
			return seg == lastCandidate
		}
		return true
	}

	// Pass 2: per-segment survivor stats, used for grouping.
	plans := make([]segPlan, 0, len(candidates))
	for _, seg := range candidates {
		envelopes, _, err := seg.ReadEnvelopes(seg.BaseOffset(), math.MaxInt64)
		if err != nil {
			return fmt.Errorf("compaction plan scan of %s: %w", seg.path, err)
		}
		p := segPlan{seg: seg}
		for _, env := range envelopes {
			offset, key, value, err := DecodeRecord(env)
			if err != nil {
				return fmt.Errorf("compaction decode in %s: %w", seg.path, err)
			}
			p.totalRecords++
			if survives(seg, offset, key, value) {
				p.survivors++
				p.survivingBytes += int64(4 + len(env))
			}
		}
		plans = append(plans, p)
	}

	// Group adjacent segments so that each group's surviving bytes fit in one
	// segment of SegmentMaxBytes (a group always holds at least one segment).
	maxBytes := l.config.SegmentMaxBytes
	if maxBytes <= 0 {
		maxBytes = math.MaxInt64
	}
	var groups []*compactGroup
	var cur *compactGroup
	var curBytes int64
	for _, p := range plans {
		if cur != nil && curBytes+p.survivingBytes > maxBytes {
			groups = append(groups, cur)
			cur = nil
		}
		if cur == nil {
			cur = &compactGroup{base: p.seg.BaseOffset()}
			curBytes = 0
		}
		cur.plans = append(cur.plans, p)
		curBytes += p.survivingBytes
	}
	if cur != nil {
		groups = append(groups, cur)
	}

	// A lone segment with nothing to drop need not be rewritten.
	anyWork := false
	for _, g := range groups {
		if len(g.plans) == 1 && g.plans[0].survivors == g.plans[0].totalRecords {
			g.skip = true
			continue
		}
		anyWork = true
	}
	if !anyWork {
		return nil
	}

	// Pass 3: write the .cleaned files (data + index), fully fsynced before
	// any original is touched.
	written := make([]*compactGroup, 0, len(groups))
	removeWritten := func() {
		for _, g := range written {
			os.Remove(g.cleanedLogPath(l.dir))
			os.Remove(g.cleanedIndexPath(l.dir))
		}
	}
	for _, g := range groups {
		if g.skip {
			continue
		}
		if err := l.writeCleanedGroup(g, survives); err != nil {
			removeWritten()
			return err
		}
		written = append(written, g)
	}
	syncDir(l.dir)

	// Swap phase, under the log lock.
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		removeWritten()
		return nil
	}

	// The segment set must not have changed (e.g. a concurrent TruncateTo);
	// if it has, abandon this round — the next run starts fresh.
	current := make(map[*Segment]bool, len(l.segments))
	for _, s := range l.segments {
		current[s] = true
	}
	for _, seg := range candidates {
		if !current[seg] || seg == l.activeSegment {
			removeWritten()
			return nil
		}
	}

	memberOf := make(map[*Segment]*compactGroup)
	for _, g := range groups {
		for _, p := range g.plans {
			memberOf[p.seg] = g
		}
	}

	var newSegments []*Segment
	var firstErr error
	for _, s := range l.segments {
		g := memberOf[s]
		if g == nil || g.skip {
			newSegments = append(newSegments, s)
			continue
		}
		if firstErr != nil {
			// A previous group failed; leave the remaining originals alone.
			newSegments = append(newSegments, s)
			continue
		}
		if s != g.plans[0].seg {
			continue // absorbed into the group's first segment
		}
		cleaned, err := l.swapGroupLocked(g)
		if err != nil {
			firstErr = err
			continue
		}
		newSegments = append(newSegments, cleaned)
	}
	l.segments = newSegments
	l.activeSegment = l.segments[len(l.segments)-1]

	return firstErr
}

// writeCleanedGroup writes the surviving records of a group, in ascending
// offset order with embedded offsets preserved, to <base>.log.cleaned and a
// matching <base>.index.cleaned, fsyncing both.
func (l *Log) writeCleanedGroup(g *compactGroup, survives func(*Segment, int64, []byte, []byte) bool) error {
	logPath := g.cleanedLogPath(l.dir)
	idxPath := g.cleanedIndexPath(l.dir)
	os.Remove(logPath)
	os.Remove(idxPath)

	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("failed to create cleaned segment %s: %w", logPath, err)
	}
	idx, err := NewIndex(idxPath, g.base, l.config.IndexIntervalBytes)
	if err != nil {
		f.Close()
		os.Remove(logPath)
		return fmt.Errorf("failed to create cleaned index %s: %w", idxPath, err)
	}

	cleanup := func(err error) error {
		idx.Close()
		f.Close()
		os.Remove(logPath)
		os.Remove(idxPath)
		return err
	}

	var pos int64
	var lenBuf [4]byte
	for _, p := range g.plans {
		envelopes, _, err := p.seg.ReadEnvelopes(p.seg.BaseOffset(), math.MaxInt64)
		if err != nil {
			return cleanup(fmt.Errorf("compaction rewrite scan of %s: %w", p.seg.path, err))
		}
		for _, env := range envelopes {
			offset, key, value, err := DecodeRecord(env)
			if err != nil {
				return cleanup(fmt.Errorf("compaction decode in %s: %w", p.seg.path, err))
			}
			if !survives(p.seg, offset, key, value) {
				continue
			}
			lenBuf[0] = byte(len(env) >> 24)
			lenBuf[1] = byte(len(env) >> 16)
			lenBuf[2] = byte(len(env) >> 8)
			lenBuf[3] = byte(len(env))
			if _, err := f.Write(lenBuf[:]); err != nil {
				return cleanup(fmt.Errorf("failed to write cleaned segment: %w", err))
			}
			if _, err := f.Write(env); err != nil {
				return cleanup(fmt.Errorf("failed to write cleaned segment: %w", err))
			}
			frameBytes := int64(4 + len(env))
			_ = idx.MaybeAppend(uint32(offset-g.base), uint32(pos), frameBytes)
			pos += frameBytes
		}
	}

	if err := f.Sync(); err != nil {
		return cleanup(fmt.Errorf("failed to sync cleaned segment: %w", err))
	}
	if err := f.Close(); err != nil {
		return cleanup(fmt.Errorf("failed to close cleaned segment: %w", err))
	}
	if err := idx.Sync(); err != nil {
		return cleanup(fmt.Errorf("failed to sync cleaned index: %w", err))
	}
	if err := idx.Close(); err != nil {
		return cleanup(fmt.Errorf("failed to close cleaned index: %w", err))
	}
	return nil
}

// swapGroupLocked replaces a group's original segment files with the cleaned
// ones and reopens the result. Caller must hold l.mu.
//
// Ordering (for crash safety, resolved by cleanupCleanedFiles + the overlap
// pruning in loadSegments on the next open):
//  1. close all originals
//  2. remove the group-base original files
//  3. rename the cleaned files into the group-base names
//  4. remove the absorbed originals
func (l *Log) swapGroupLocked(g *compactGroup) (*Segment, error) {
	for _, p := range g.plans {
		_ = p.seg.Close()
	}

	baseSeg := g.plans[0].seg
	baseLog := baseSeg.path
	baseIdx := indexPathFor(baseLog)

	os.Remove(baseLog)
	os.Remove(baseIdx)

	if err := os.Rename(g.cleanedLogPath(l.dir), baseLog); err != nil {
		return nil, fmt.Errorf("failed to swap cleaned segment into place: %w", err)
	}
	if err := os.Rename(g.cleanedIndexPath(l.dir), baseIdx); err != nil {
		// The index is derivative — NewSegment rebuilds it from the log.
		os.Remove(g.cleanedIndexPath(l.dir))
		os.Remove(baseIdx)
	}

	for _, p := range g.plans[1:] {
		os.Remove(p.seg.path)
		os.Remove(indexPathFor(p.seg.path))
	}
	syncDir(l.dir)

	seg, err := NewSegment(baseLog, l.segmentConfig(g.base))
	if err != nil {
		return nil, fmt.Errorf("failed to reopen compacted segment %s: %w", baseLog, err)
	}
	return seg, nil
}

// cleanupCleanedFiles resolves leftovers of an interrupted compaction inside
// dir. For every <base>.log.cleaned: if <base>.log still exists the rewrite
// never finished swapping and the .cleaned files are orphans to delete; if
// <base>.log is gone the swap was interrupted after the original was removed,
// so the cleaned files are renamed into place to complete it. Stray
// *.index.cleaned files are always deleted (indexes are rebuilt from logs).
func cleanupCleanedFiles(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return fmt.Errorf("failed to read log directory: %w", err)
	}

	changed := false
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".log"+cleanedSuffix) {
			continue
		}
		cleanedLog := filepath.Join(dir, name)
		finalLog := strings.TrimSuffix(cleanedLog, cleanedSuffix)
		cleanedIdx := strings.TrimSuffix(finalLog, ".log") + ".index" + cleanedSuffix
		finalIdx := indexPathFor(finalLog)

		if _, statErr := os.Stat(finalLog); statErr == nil {
			// Original still present: the swap never started — orphans.
			os.Remove(cleanedLog)
			os.Remove(cleanedIdx)
		} else {
			// Original gone: complete the interrupted swap.
			if err := os.Rename(cleanedLog, finalLog); err != nil {
				return fmt.Errorf("failed to complete interrupted compaction swap: %w", err)
			}
			os.Remove(finalIdx)
			if _, statErr := os.Stat(cleanedIdx); statErr == nil {
				_ = os.Rename(cleanedIdx, finalIdx)
			}
		}
		changed = true
	}

	// Second pass: stray index.cleaned files whose log.cleaned counterpart
	// was already consumed or never written.
	entries, err = os.ReadDir(dir)
	if err != nil {
		return nil
	}
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".index"+cleanedSuffix) {
			os.Remove(filepath.Join(dir, e.Name()))
			changed = true
		}
	}

	if changed {
		syncDir(dir)
	}
	return nil
}
