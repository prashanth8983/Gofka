package streams

import "fmt"

// nodeKind identifies what a topology node does to a record.
type nodeKind int

const (
	kindSource nodeKind = iota
	kindFilter
	kindMap
	kindSelectKey
	kindBranch
	kindBranchChild
	kindTo
	kindForEach
	kindAggregate
)

// Builder accumulates a processing topology. Create one with NewBuilder,
// declare sources with Stream, chain operations, then call Build to obtain
// a runnable App.
type Builder struct {
	brokerAddr string
	cfg        config
	sources    []*Stream
	tables     []*Table
	errs       []error
}

// NewBuilder creates a topology builder targeting the given broker address.
func NewBuilder(brokerAddr string, opts ...Option) *Builder {
	cfg := defaultConfig()
	for _, o := range opts {
		o(&cfg)
	}
	return &Builder{brokerAddr: brokerAddr, cfg: cfg}
}

// Stream declares a source topic and returns its stream for chaining.
func (b *Builder) Stream(topic string) *Stream {
	s := &Stream{b: b, kind: kindSource, sourceTopic: topic}
	b.sources = append(b.sources, s)
	return s
}

// Build assembles the App. Topology validation errors (e.g. Aggregate
// without a prior SelectKey) are reported by App.Start.
func (b *Builder) Build() *App {
	return newApp(b)
}

// Stream is a node in the topology. Every operation appends a child node
// and returns it, so calls chain naturally.
type Stream struct {
	b        *Builder
	kind     nodeKind
	children []*Stream

	// keyed is true when a SelectKey appears on the path from the source.
	keyed bool

	sourceTopic string
	pred        Filter // kindFilter predicate, kindBranchChild routing predicate
	mapper      Mapper
	keyFn       func(Record) []byte
	sinkTopic   string
	foreachFn   ForEach
	table       *Table
}

// child links c under s, propagating the builder and keyed-ness.
func (s *Stream) child(c *Stream) *Stream {
	c.b = s.b
	c.keyed = c.keyed || s.keyed
	s.children = append(s.children, c)
	return c
}

// Filter keeps only records for which f returns true.
func (s *Stream) Filter(f Filter) *Stream {
	return s.child(&Stream{kind: kindFilter, pred: f})
}

// Map transforms each record with m. An error from m is routed to the
// app's ErrorHandler.
func (s *Stream) Map(m Mapper) *Stream {
	return s.child(&Stream{kind: kindMap, mapper: m})
}

// SelectKey re-keys the stream: fn extracts the key from each record
// (typically from its value, since source records carry no key). The key
// drives partition routing of downstream To produces and is mandatory
// before Aggregate.
func (s *Stream) SelectKey(fn func(Record) []byte) *Stream {
	return s.child(&Stream{kind: kindSelectKey, keyFn: fn, keyed: true})
}

// Branch splits the stream: each record is routed to the FIRST branch whose
// predicate matches, and dropped if none match. The returned streams
// correspond positionally to preds.
func (s *Stream) Branch(preds ...Filter) []*Stream {
	br := s.child(&Stream{kind: kindBranch})
	out := make([]*Stream, len(preds))
	for i, p := range preds {
		out[i] = br.child(&Stream{kind: kindBranchChild, pred: p})
	}
	return out
}

// To terminates the stream by producing record values to topic. Records
// whose key has been set (via SelectKey) are produced keyed, so they route
// consistently to the same partition.
func (s *Stream) To(topic string) {
	s.child(&Stream{kind: kindTo, sinkTopic: topic})
}

// ForEach terminates the stream with a per-record action.
func (s *Stream) ForEach(fn ForEach) {
	s.child(&Stream{kind: kindForEach, foreachFn: fn})
}

// Aggregate folds the (re-keyed) stream into a Table backed by the
// changelog topic stateTopic. init is the initial state for an unseen key;
// agg merges the current state with an incoming record and returns the new
// state. Aggregate REQUIRES a prior SelectKey on the path — App.Start fails
// otherwise.
//
// Changelog entries are written with Producer.ProduceWithKey so all updates
// for a key land on one partition. Note that Gofka's wire protocol does not
// persist message keys and CreateTopic accepts no per-topic config, so the
// changelog is a plain topic: log compaction (cleanup.policy=compact) cannot
// be wired up client-side yet. Restore therefore replays the full changelog
// (last write per key wins), which is correct but not space-bounded until
// broker-side compaction config lands.
func (s *Stream) Aggregate(stateTopic string, init []byte, agg func(state []byte, r Record) []byte) *Table {
	t := newTable(stateTopic, init, agg)
	if !s.keyed {
		s.b.errs = append(s.b.errs,
			fmt.Errorf("streams: Aggregate(%q) requires a prior SelectKey", stateTopic))
	}
	s.b.tables = append(s.b.tables, t)
	s.child(&Stream{kind: kindAggregate, table: t})
	return t
}
