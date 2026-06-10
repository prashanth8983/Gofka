package connect

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"strconv"
	"sync"
)

// FileSourceConnector tails a file by byte position, emitting one record
// per complete line (a trailing partial line without '\n' is left for the
// next poll). Its position is the byte offset of the first unconsumed byte,
// encoded as a decimal string for debuggability.
type FileSourceConnector struct {
	name  string
	path  string
	topic string

	mu  sync.Mutex
	pos int64
}

// NewFileSourceConnector creates a file source publishing lines of the file
// at path to topic.
func NewFileSourceConnector(name, path, topic string) *FileSourceConnector {
	return &FileSourceConnector{name: name, path: path, topic: topic}
}

// Name implements SourceConnector.
func (f *FileSourceConnector) Name() string { return f.name }

// Poll reads complete lines appended since the current position. A missing
// file is not an error (nothing to tail yet). Empty lines are skipped.
func (f *FileSourceConnector) Poll(ctx context.Context) ([]SourceRecord, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	file, err := os.Open(f.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer file.Close()

	if _, err := file.Seek(f.pos, io.SeekStart); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(file)
	if err != nil {
		return nil, err
	}

	var records []SourceRecord
	consumed := 0
	for {
		i := bytes.IndexByte(data[consumed:], '\n')
		if i < 0 {
			break // trailing partial line: wait for more bytes
		}
		line := data[consumed : consumed+i]
		consumed += i + 1
		if len(line) > 0 {
			records = append(records, SourceRecord{
				Topic: f.topic,
				Value: append([]byte(nil), line...),
			})
		}
	}
	f.pos += int64(consumed)
	return records, nil
}

// Position returns the current byte offset into the file.
func (f *FileSourceConnector) Position() []byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return []byte(strconv.FormatInt(f.pos, 10))
}

// Restore rewinds/advances the connector to a stored byte offset.
func (f *FileSourceConnector) Restore(position []byte) error {
	if len(position) == 0 {
		return nil
	}
	n, err := strconv.ParseInt(string(position), 10, 64)
	if err != nil {
		return fmt.Errorf("connect: bad file source position %q: %w", position, err)
	}
	if n < 0 {
		return fmt.Errorf("connect: negative file source position %d", n)
	}
	f.mu.Lock()
	f.pos = n
	f.mu.Unlock()
	return nil
}

// Close implements SourceConnector (no resources are held between polls).
func (f *FileSourceConnector) Close() error { return nil }

// FileSinkConnector appends record values to a file, one line per record.
// Flush fsyncs the file, making everything written so far durable before
// the worker commits consumer offsets.
type FileSinkConnector struct {
	name string
	path string

	mu sync.Mutex
	f  *os.File
}

// NewFileSinkConnector creates a file sink appending to the file at path
// (created if absent).
func NewFileSinkConnector(name, path string) *FileSinkConnector {
	return &FileSinkConnector{name: name, path: path}
}

// Name implements SinkConnector.
func (f *FileSinkConnector) Name() string { return f.name }

// Put appends each record's value followed by '\n'. Cancellation of ctx is
// deliberately ignored: writes are local and fast, and completing an
// in-flight batch lets the worker commit it during graceful shutdown
// instead of redelivering it (and duplicating lines) on restart.
func (f *FileSinkConnector) Put(_ context.Context, records []SinkRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.f == nil {
		file, err := os.OpenFile(f.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			return err
		}
		f.f = file
	}
	for _, r := range records {
		if _, err := f.f.Write(append(r.Value, '\n')); err != nil {
			return err
		}
	}
	return nil
}

// Flush fsyncs the file (see Put for why ctx cancellation is ignored).
func (f *FileSinkConnector) Flush(_ context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.f == nil {
		return nil
	}
	return f.f.Sync()
}

// Close syncs and closes the file.
func (f *FileSinkConnector) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.f == nil {
		return nil
	}
	err := f.f.Sync()
	if cerr := f.f.Close(); err == nil {
		err = cerr
	}
	f.f = nil
	return err
}
