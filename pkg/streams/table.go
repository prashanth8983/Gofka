package streams

import "sync"

// Table is the materialized state of an Aggregate: an in-memory key->state
// map backed by a changelog topic. On App.Start the map is restored by
// replaying the changelog from offset 0 (last write per key wins); at
// runtime every state update is written to the changelog BEFORE the
// in-memory map is updated and before the source offset is committed.
type Table struct {
	mu    sync.RWMutex
	state map[string][]byte

	topic string // changelog topic
	init  []byte
	agg   func(state []byte, r Record) []byte
}

func newTable(topic string, init []byte, agg func(state []byte, r Record) []byte) *Table {
	return &Table{
		state: make(map[string][]byte),
		topic: topic,
		init:  append([]byte(nil), init...),
		agg:   agg,
	}
}

// Get returns the current state for key and whether the key exists.
// The returned slice must not be modified by the caller.
func (t *Table) Get(key []byte) ([]byte, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	v, ok := t.state[string(key)]
	return v, ok
}

// ChangelogTopic returns the changelog topic backing this table.
func (t *Table) ChangelogTopic() string { return t.topic }

// restorePut installs a state value during changelog replay.
func (t *Table) restorePut(key, value []byte) {
	t.mu.Lock()
	t.state[string(key)] = append([]byte(nil), value...)
	t.mu.Unlock()
}

// current returns the state for key, or a copy of the initial state when
// the key is unseen.
func (t *Table) current(key []byte) []byte {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if v, ok := t.state[string(key)]; ok {
		return v
	}
	return append([]byte(nil), t.init...)
}

// put installs a new state value after its changelog write succeeded.
func (t *Table) put(key, value []byte) {
	t.mu.Lock()
	t.state[string(key)] = value
	t.mu.Unlock()
}
