package log

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
)

// DefaultIndexIntervalBytes is the number of bytes of log data that may be
// written before a new index entry is appended. Smaller values mean a larger
// index file and faster lookups; larger values mean a smaller index and more
// linear scanning per lookup. 4 KiB matches Kafka's default.
const DefaultIndexIntervalBytes int64 = 4096

// indexEntrySize is the on-disk size of one index entry: relative offset (u32)
// followed by file position (u32). Keeping entries fixed-width allows the
// lookup path to binary-search directly over the memory-mirrored slice.
const indexEntrySize = 8

// indexEntry maps a message's relative offset (offset - baseOffset) to its
// byte position inside the segment's .log file. Only a sparse subset of
// messages have entries; lookups return the largest entry ≤ the target and
// the caller scans forward from there.
type indexEntry struct {
	relOffset uint32
	filePos   uint32
}

// Index is a sparse offset→file-position index for a single log segment.
// It is persisted to <baseOffset>.index alongside the segment's .log file.
// Missing or corrupt indexes are rebuilt from the .log on open; the index
// therefore has no format version — it is always derivative.
type Index struct {
	mu            sync.RWMutex
	path          string
	baseOffset    int64
	intervalBytes int64

	file    *os.File
	entries []indexEntry

	// flushed is how many entries have been written to disk. Appends are
	// memory-only (the index is derivative — recovery rebuilds it from the
	// log), and Sync writes the pending tail in one batch, so per-record
	// appends never extend the index file (file-extending writes serialize
	// at the filesystem level).
	flushed int

	// bytesSinceLastEntry accumulates log bytes written since the last index
	// append; a new entry is written once it crosses intervalBytes.
	bytesSinceLastEntry int64
}

// NewIndex opens (or creates) the index file for a segment.
// If the file is missing, empty, or has a partial last entry it is left in a
// valid state — the caller is responsible for (re)populating entries if the
// index needed to be rebuilt from the log.
func NewIndex(path string, baseOffset int64, intervalBytes int64) (*Index, error) {
	if intervalBytes <= 0 {
		intervalBytes = DefaultIndexIntervalBytes
	}

	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return nil, fmt.Errorf("failed to create index directory: %w", err)
	}

	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open index %s: %w", path, err)
	}

	idx := &Index{
		path:          path,
		baseOffset:    baseOffset,
		intervalBytes: intervalBytes,
		file:          file,
	}

	if err := idx.load(); err != nil {
		file.Close()
		return nil, err
	}

	return idx, nil
}

// load reads all whole entries from disk into memory. A trailing partial
// entry (from a crash mid-write) is truncated away so the file is left in a
// well-formed state.
func (i *Index) load() error {
	info, err := i.file.Stat()
	if err != nil {
		return fmt.Errorf("failed to stat index: %w", err)
	}

	wholeEntries := info.Size() / indexEntrySize
	trailing := info.Size() - wholeEntries*indexEntrySize
	if trailing != 0 {
		// Partial trailing entry from a crash — drop it.
		if err := i.file.Truncate(wholeEntries * indexEntrySize); err != nil {
			return fmt.Errorf("failed to truncate partial index entry: %w", err)
		}
	}

	if wholeEntries == 0 {
		return nil
	}

	buf := make([]byte, wholeEntries*indexEntrySize)
	if _, err := i.file.ReadAt(buf, 0); err != nil && err != io.EOF {
		return fmt.Errorf("failed to read index: %w", err)
	}

	i.entries = make([]indexEntry, 0, wholeEntries)
	for off := int64(0); off < wholeEntries*indexEntrySize; off += indexEntrySize {
		i.entries = append(i.entries, indexEntry{
			relOffset: binary.BigEndian.Uint32(buf[off : off+4]),
			filePos:   binary.BigEndian.Uint32(buf[off+4 : off+8]),
		})
	}
	i.flushed = len(i.entries)

	return nil
}

// Reset clears the in-memory and on-disk index. Used when rebuilding from
// the log after corruption or if the index is stale relative to the log.
func (i *Index) Reset() error {
	i.mu.Lock()
	defer i.mu.Unlock()

	i.entries = i.entries[:0]
	i.flushed = 0
	i.bytesSinceLastEntry = 0
	if err := i.file.Truncate(0); err != nil {
		return fmt.Errorf("failed to reset index: %w", err)
	}
	return nil
}

// MaybeAppend appends a new entry if enough log bytes have been written since
// the last entry to cross intervalBytes. The first entry for a segment is
// always written (when bytesWritten is the segment's first append).
//
// relOffset is the message's offset minus the segment's baseOffset.
// filePos is the starting byte position of that message in the .log file.
// bytesJustWritten is the number of bytes appended by the write that is being
// indexed (i.e. 4 bytes of length prefix + payload length).
func (i *Index) MaybeAppend(relOffset uint32, filePos uint32, bytesJustWritten int64) error {
	i.mu.Lock()
	defer i.mu.Unlock()

	// First-ever entry: record at position 0 so recovery has a known anchor.
	if len(i.entries) == 0 {
		return i.appendLocked(relOffset, filePos)
	}

	i.bytesSinceLastEntry += bytesJustWritten
	if i.bytesSinceLastEntry < i.intervalBytes {
		return nil
	}

	// Crossed the interval boundary — record this message's position and
	// reset the counter.
	i.bytesSinceLastEntry = 0
	return i.appendLocked(relOffset, filePos)
}

// appendLocked appends a single entry to memory only; Sync persists pending
// entries in one batched write. Caller must hold the write lock.
func (i *Index) appendLocked(relOffset uint32, filePos uint32) error {
	i.entries = append(i.entries, indexEntry{relOffset: relOffset, filePos: filePos})
	return nil
}

// flushLocked writes entries[flushed:] to disk in one write. Caller must
// hold the write lock.
func (i *Index) flushLocked() error {
	pending := len(i.entries) - i.flushed
	if pending <= 0 {
		return nil
	}
	buf := make([]byte, pending*indexEntrySize)
	for k := 0; k < pending; k++ {
		e := i.entries[i.flushed+k]
		binary.BigEndian.PutUint32(buf[k*indexEntrySize:], e.relOffset)
		binary.BigEndian.PutUint32(buf[k*indexEntrySize+4:], e.filePos)
	}
	if _, err := i.file.WriteAt(buf, int64(i.flushed)*indexEntrySize); err != nil {
		return fmt.Errorf("failed to flush index entries: %w", err)
	}
	i.flushed = len(i.entries)
	return nil
}

// Lookup returns the file position of the largest entry whose relative offset
// is ≤ target. Returned `found` is false only if the index is empty. The
// caller must linearly scan the .log forward from filePos to reach the exact
// target offset.
func (i *Index) Lookup(targetRelOffset uint32) (filePos int64, found bool) {
	i.mu.RLock()
	defer i.mu.RUnlock()

	if len(i.entries) == 0 {
		return 0, false
	}

	// Largest entry with relOffset ≤ target. sort.Search returns the first
	// index where the predicate holds, so we search for the first entry
	// greater than target and step back.
	idx := sort.Search(len(i.entries), func(k int) bool {
		return i.entries[k].relOffset > targetRelOffset
	})
	if idx == 0 {
		// Every entry is greater than target — should not happen if caller
		// validated offset >= baseOffset, but return the first entry defensively.
		return int64(i.entries[0].filePos), true
	}
	return int64(i.entries[idx-1].filePos), true
}

// LookupEntry returns the largest entry whose relative offset is ≤ target:
// both its relative offset and file position. found is false only if the
// index is empty. The caller scans the .log forward from filePos, starting
// at relOffset, to reach the exact target.
func (i *Index) LookupEntry(targetRelOffset uint32) (relOffset uint32, filePos int64, found bool) {
	i.mu.RLock()
	defer i.mu.RUnlock()

	if len(i.entries) == 0 {
		return 0, 0, false
	}

	idx := sort.Search(len(i.entries), func(k int) bool {
		return i.entries[k].relOffset > targetRelOffset
	})
	if idx == 0 {
		return i.entries[0].relOffset, int64(i.entries[0].filePos), true
	}
	e := i.entries[idx-1]
	return e.relOffset, int64(e.filePos), true
}

// LastFilePos returns the file position of the most recent entry, or false
// if the index is empty. Used to sanity-check the index against the log on
// recovery.
func (i *Index) LastFilePos() (int64, bool) {
	i.mu.RLock()
	defer i.mu.RUnlock()

	if len(i.entries) == 0 {
		return 0, false
	}
	return int64(i.entries[len(i.entries)-1].filePos), true
}

// Len returns the number of entries currently in the index.
func (i *Index) Len() int {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return len(i.entries)
}

// Sync writes pending entries and flushes the index file to disk.
func (i *Index) Sync() error {
	i.mu.Lock()
	defer i.mu.Unlock()
	if err := i.flushLocked(); err != nil {
		return err
	}
	return i.file.Sync()
}

// Close writes pending entries and closes the index file.
func (i *Index) Close() error {
	i.mu.Lock()
	defer i.mu.Unlock()
	if err := i.flushLocked(); err != nil {
		return err
	}
	return i.file.Close()
}

// Path returns the on-disk path of the index file.
func (i *Index) Path() string {
	return i.path
}
