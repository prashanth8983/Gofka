package kafkabridge

import (
	"errors"
	"fmt"
	"time"
)

// Kafka API keys implemented by the bridge.
const (
	apiProduce        int16 = 0
	apiFetch          int16 = 1
	apiListOffsets    int16 = 2
	apiMetadata       int16 = 3
	apiApiVersions    int16 = 18
	apiInitProducerID int16 = 22
)

// Kafka error codes used by the bridge.
const (
	errNone                       int16 = 0
	errOffsetOutOfRange           int16 = 1
	errCorruptMessage             int16 = 2
	errUnknownTopicOrPartition    int16 = 3
	errUnknownServerError         int16 = -1
	errUnsupportedVersion         int16 = 35
	errUnsupportedForMessageFmt   int16 = 43
	errUnsupportedCompressionType int16 = 76
)

// apiRange is the [min,max] version span advertised for one API. All maxima
// are deliberately below each API's flexible-version cutoff, so the bridge
// never has to speak tagged fields.
type apiRange struct{ min, max int16 }

var supportedAPIs = map[int16]apiRange{
	apiProduce:        {3, 7},
	apiFetch:          {4, 6},
	apiListOffsets:    {1, 2},
	apiMetadata:       {1, 4},
	apiApiVersions:    {0, 2},
	apiInitProducerID: {0, 1},
}

// apiKeysOrdered keeps ApiVersions responses deterministic.
var apiKeysOrdered = []int16{apiProduce, apiFetch, apiListOffsets, apiMetadata, apiApiVersions, apiInitProducerID}

// handleRequest parses one request frame (without the 4-byte size) and
// returns the full response (correlation id + body). A non-nil error means
// the connection should be dropped. cancel is the per-connection teardown
// signal (closed when the client disconnects) so blocking handlers — fetch
// long-polls — can abort early.
func (s *Server) handleRequest(payload []byte, cancel <-chan struct{}) ([]byte, error) {
	r := &reader{buf: payload}
	apiKey := r.int16()
	apiVersion := r.int16()
	correlationID := r.int32()
	r.nullableString() // client_id: parsed, unused
	if r.err != nil {
		return nil, r.err
	}

	rng, ok := supportedAPIs[apiKey]
	if !ok {
		return nil, fmt.Errorf("kafkabridge: unsupported api key %d", apiKey)
	}
	if apiVersion < rng.min || apiVersion > rng.max {
		if apiKey == apiApiVersions {
			// KIP-511 fallback: answer any unsupported ApiVersions
			// version with a v0-encoded body carrying error 35 and
			// the supported ranges; clients then downgrade. (The
			// ApiVersions response header is v0 by design even for
			// flexible request versions, which makes this safe.)
			return frameResponse(correlationID, apiVersionsBody(0, errUnsupportedVersion)), nil
		}
		return nil, fmt.Errorf("kafkabridge: api %d version %d outside supported [%d,%d]",
			apiKey, apiVersion, rng.min, rng.max)
	}

	var body []byte
	switch apiKey {
	case apiApiVersions:
		body = apiVersionsBody(apiVersion, errNone)
	case apiMetadata:
		body = s.handleMetadata(apiVersion, r)
	case apiProduce:
		body = s.handleProduce(apiVersion, r)
	case apiFetch:
		body = s.handleFetch(apiVersion, r, cancel)
	case apiListOffsets:
		body = s.handleListOffsets(apiVersion, r)
	case apiInitProducerID:
		body = s.handleInitProducerID(apiVersion, r)
	}
	if r.err != nil {
		return nil, r.err
	}
	return frameResponse(correlationID, body), nil
}

func frameResponse(correlationID int32, body []byte) []byte {
	w := writer{b: make([]byte, 0, 4+len(body))}
	w.int32(correlationID)
	w.raw(body)
	return w.b
}

// ---------------------------------------------------------------- ApiVersions

func apiVersionsBody(version int16, errCode int16) []byte {
	var w writer
	w.int16(errCode)
	w.arrayLen(len(apiKeysOrdered))
	for _, k := range apiKeysOrdered {
		rng := supportedAPIs[k]
		w.int16(k)
		w.int16(rng.min)
		w.int16(rng.max)
	}
	if version >= 1 {
		w.int32(0) // throttle_time_ms
	}
	return w.b
}

// ------------------------------------------------------------------- Metadata

func (s *Server) handleMetadata(version int16, r *reader) []byte {
	// Request: topics nullable ARRAY of STRING (null = all topics),
	// v4+: allow_auto_topic_creation BOOLEAN.
	numTopics := r.arrayLen()
	var requested []string
	if numTopics >= 0 {
		for i := int32(0); i < numTopics; i++ {
			requested = append(requested, r.string())
		}
	}
	allowAutoCreate := true
	if version >= 4 {
		allowAutoCreate = r.bool()
	}
	if r.err != nil {
		return nil
	}

	nodeID, host, port := s.backend.BrokerInfo()
	known := make(map[string]TopicInfo)
	for _, t := range s.backend.Topics() {
		known[t.Name] = t
	}

	type topicResult struct {
		errCode int16
		info    TopicInfo
	}
	var results []topicResult
	if numTopics < 0 {
		// All topics.
		for _, t := range s.backend.Topics() {
			results = append(results, topicResult{errNone, t})
		}
	} else {
		for _, name := range requested {
			t, ok := known[name]
			if !ok && allowAutoCreate {
				if err := s.backend.EnsureTopic(name); err == nil {
					for _, nt := range s.backend.Topics() {
						if nt.Name == name {
							t, ok = nt, true
							break
						}
					}
				}
			}
			if !ok {
				results = append(results, topicResult{errUnknownTopicOrPartition, TopicInfo{Name: name}})
				continue
			}
			results = append(results, topicResult{errNone, t})
		}
	}

	var w writer
	if version >= 3 {
		w.int32(0) // throttle_time_ms
	}
	w.arrayLen(1) // brokers
	w.int32(nodeID)
	w.string(host)
	w.int32(port)
	if version >= 1 {
		w.nullString() // rack
	}
	if version >= 2 {
		w.nullString() // cluster_id
	}
	if version >= 1 {
		w.int32(nodeID) // controller_id
	}
	w.arrayLen(len(results))
	for _, res := range results {
		w.int16(res.errCode)
		w.string(res.info.Name)
		if version >= 1 {
			w.bool(false) // is_internal
		}
		nParts := int(res.info.Partitions)
		if res.errCode != errNone {
			nParts = 0
		}
		w.arrayLen(nParts)
		for p := 0; p < nParts; p++ {
			w.int16(errNone)
			w.int32(int32(p))
			w.int32(res.info.LeaderID)       // leader
			w.int32Array([]int32{res.info.LeaderID}) // replicas
			w.int32Array([]int32{res.info.LeaderID}) // isr
		}
	}
	return w.b
}

// -------------------------------------------------------------------- Produce

func (s *Server) handleProduce(version int16, r *reader) []byte {
	// Request (v3-v7): transactional_id NULLABLE_STRING, acks INT16,
	// timeout_ms INT32, topics ARRAY[name STRING,
	// partitions ARRAY[index INT32, records NULLABLE_BYTES]].
	r.nullableString() // transactional_id
	acks := r.int16()
	r.int32() // timeout_ms

	type partResult struct {
		index      int32
		errCode    int16
		baseOffset int64
	}
	type topicResult struct {
		name  string
		parts []partResult
	}

	numTopics := r.arrayLen()
	var results []topicResult
	for t := int32(0); t < numTopics && r.err == nil; t++ {
		tr := topicResult{name: r.string()}
		numParts := r.arrayLen()
		for p := int32(0); p < numParts && r.err == nil; p++ {
			index := r.int32()
			records := r.nullableBytes()
			if r.err != nil {
				break
			}
			pr := partResult{index: index, baseOffset: -1}
			pr.errCode, pr.baseOffset = s.producePartition(tr.name, index, records)
			tr.parts = append(tr.parts, pr)
		}
		results = append(results, tr)
	}
	if r.err != nil {
		return nil
	}
	_ = acks // every ack mode behaves as acks=1: the record is durably in the leader log

	var w writer
	w.arrayLen(len(results))
	for _, tr := range results {
		w.string(tr.name)
		w.arrayLen(len(tr.parts))
		for _, pr := range tr.parts {
			w.int32(pr.index)
			w.int16(pr.errCode)
			w.int64(pr.baseOffset)
			if version >= 2 {
				w.int64(-1) // log_append_time
			}
			if version >= 5 {
				w.int64(0) // log_start_offset
			}
		}
	}
	w.int32(0) // throttle_time_ms (trails the responses array in Produce)
	return w.b
}

// producePartition decodes the record batches for one partition and appends
// each record via the backend. Producer ids / sequences inside the batches
// are accepted but NOT deduplicated (documented limitation).
func (s *Server) producePartition(topic string, partition int32, records []byte) (int16, int64) {
	if len(records) == 0 {
		return errNone, -1
	}
	// Zero-re-encode fast path: hand the producer's batch bytes to the
	// backend verbatim (no record decode, no decompress, no re-encode).
	if bb, ok := s.backend.(BatchBackend); ok {
		if code, base, handled := s.produceRawBatch(bb, topic, partition, records); handled {
			return code, base
		}
	}
	batches, err := decodeRecordBatches(records)
	if err != nil {
		switch {
		case errors.Is(err, errUnsupportedCompression):
			return errUnsupportedCompressionType, -1
		case errors.Is(err, errUnsupportedMagic):
			return errUnsupportedForMessageFmt, -1
		default:
			return errCorruptMessage, -1
		}
	}
	baseOffset := int64(-1)
	for _, batch := range batches {
		for _, rec := range batch.records {
			off, err := s.backend.Produce(topic, partition, copyBytes(rec.key), copyBytes(rec.value))
			if err != nil {
				if errors.Is(err, ErrUnknownTopicOrPartition) {
					return errUnknownTopicOrPartition, -1
				}
				return errUnknownServerError, -1
			}
			if baseOffset < 0 {
				baseOffset = off
			}
		}
	}
	return errNone, baseOffset
}

// produceRawBatch attempts the BatchBackend fast path for one partition's
// records section. It applies only to a single well-formed v2 batch (the
// overwhelmingly common shape: modern producers send exactly one batch per
// partition per request). handled=false means the caller must fall back to
// the per-record path, which also produces the precise error code for
// structurally bad input. A CRC mismatch is rejected here directly — the
// slow path would reject it too, but without re-hashing twice.
func (s *Server) produceRawBatch(bb BatchBackend, topic string, partition int32, records []byte) (code int16, baseOffset int64, handled bool) {
	batches, err := ValidateAndSliceBatches(records)
	if err != nil || len(batches) != 1 {
		return 0, 0, false
	}
	b := batches[0]
	if !b.CRCOk {
		return errCorruptMessage, -1, true
	}
	base, err := bb.ProduceRawBatch(topic, partition, b)
	if err != nil {
		if errors.Is(err, ErrUnknownTopicOrPartition) {
			return errUnknownTopicOrPartition, -1, true
		}
		return errUnknownServerError, -1, true
	}
	return errNone, base, true
}

// copyBytes detaches a slice that aliases the request buffer, preserving
// nil-ness (nil key != empty key).
func copyBytes(p []byte) []byte {
	if p == nil {
		return nil
	}
	out := make([]byte, len(p))
	copy(out, p)
	return out
}

// ---------------------------------------------------------------------- Fetch

const (
	fetchPollInterval = 25 * time.Millisecond
	fetchMaxWaitCap   = 30 * time.Second
)

type fetchPartReq struct {
	index       int32
	fetchOffset int64
	maxBytes    int32
}

type fetchTopicReq struct {
	name  string
	parts []fetchPartReq
}

type fetchPartResult struct {
	index         int32
	errCode       int16
	highWatermark int64
	logStart      int64
	batch         []byte
}

func (s *Server) handleFetch(version int16, r *reader, cancel <-chan struct{}) []byte {
	// Request (v4-v6): replica_id INT32, max_wait_ms INT32, min_bytes
	// INT32, max_bytes INT32, isolation_level INT8, topics ARRAY[name,
	// partitions ARRAY[partition INT32, fetch_offset INT64,
	// (v5+: log_start_offset INT64,) partition_max_bytes INT32]].
	r.int32() // replica_id
	maxWaitMs := r.int32()
	minBytes := r.int32()
	r.int32() // max_bytes (per-partition caps are honored instead)
	r.int8()  // isolation_level

	numTopics := r.arrayLen()
	var topics []fetchTopicReq
	for t := int32(0); t < numTopics && r.err == nil; t++ {
		tr := fetchTopicReq{name: r.string()}
		numParts := r.arrayLen()
		for p := int32(0); p < numParts && r.err == nil; p++ {
			pr := fetchPartReq{}
			pr.index = r.int32()
			pr.fetchOffset = r.int64()
			if version >= 5 {
				r.int64() // log_start_offset (replica fetches only)
			}
			pr.maxBytes = r.int32()
			tr.parts = append(tr.parts, pr)
		}
		topics = append(topics, tr)
	}
	if r.err != nil {
		return nil
	}

	maxWait := time.Duration(maxWaitMs) * time.Millisecond
	if maxWait < 0 {
		maxWait = 0
	}
	if maxWait > fetchMaxWaitCap {
		maxWait = fetchMaxWaitCap
	}
	deadline := time.Now().Add(maxWait)

	// Simple long-poll: re-collect until minBytes is satisfied, the wait
	// expires, the server shuts down, or the client disconnects (cancel).
	// On shutdown/disconnect the latest collected results are returned —
	// they are always valid, and the response usually has nowhere to go
	// anyway.
	var results [][]fetchPartResult
poll:
	for {
		results = results[:0]
		total := 0
		for _, tr := range topics {
			var prs []fetchPartResult
			for _, pq := range tr.parts {
				pr := s.fetchPartition(tr.name, pq)
				total += len(pr.batch)
				prs = append(prs, pr)
			}
			results = append(results, prs)
		}
		if int32(total) >= minBytes || !time.Now().Before(deadline) {
			break
		}
		select {
		case <-s.done:
			break poll
		case <-cancel:
			break poll
		case <-time.After(fetchPollInterval):
		}
	}

	var w writer
	w.int32(0) // throttle_time_ms
	w.arrayLen(len(topics))
	for i, tr := range topics {
		w.string(tr.name)
		w.arrayLen(len(results[i]))
		for _, pr := range results[i] {
			w.int32(pr.index)
			w.int16(pr.errCode)
			w.int64(pr.highWatermark)
			w.int64(pr.highWatermark) // last_stable_offset (no transactions)
			if version >= 5 {
				w.int64(pr.logStart) // log_start_offset
			}
			w.arrayLen(0) // aborted_transactions
			w.bytes(pr.batch)
		}
	}
	return w.b
}

func (s *Server) fetchPartition(topic string, pq fetchPartReq) fetchPartResult {
	res := fetchPartResult{index: pq.index, highWatermark: -1, logStart: 0}

	// Zero-re-encode fast path: stored raw batches go onto the wire
	// verbatim (original CRCs, original compression), concatenated up to
	// the partition's max bytes. The first batch may start below the
	// requested offset — standard Kafka semantics; clients (incl. kgo)
	// skip records below the offset they asked for.
	if bb, ok := s.backend.(BatchBackend); ok {
		batches, hw, err := bb.FetchRawBatches(topic, pq.index, pq.fetchOffset, pq.maxBytes)
		if err != nil {
			res.errCode = fetchErrCode(err)
			return res
		}
		res.highWatermark = hw
		if ls, lerr := s.backend.EarliestOffset(topic, pq.index); lerr == nil {
			res.logStart = ls
		}
		res.batch = AssembleFetchRecords(batches)
		return res
	}

	recs, hw, err := s.backend.Fetch(topic, pq.index, pq.fetchOffset, pq.maxBytes)
	if err != nil {
		res.errCode = fetchErrCode(err)
		return res
	}
	res.highWatermark = hw
	if ls, err := s.backend.EarliestOffset(topic, pq.index); err == nil {
		res.logStart = ls
	}
	if len(recs) > 0 {
		res.batch = encodeRecordBatch(recs)
	}
	return res
}

// fetchErrCode maps backend fetch errors onto Kafka error codes.
func fetchErrCode(err error) int16 {
	switch {
	case errors.Is(err, ErrUnknownTopicOrPartition):
		return errUnknownTopicOrPartition
	case errors.Is(err, ErrOffsetOutOfRange):
		return errOffsetOutOfRange
	default:
		return errUnknownServerError
	}
}

// ---------------------------------------------------------------- ListOffsets

func (s *Server) handleListOffsets(version int16, r *reader) []byte {
	// Request (v1-v2): replica_id INT32, (v2+: isolation_level INT8,)
	// topics ARRAY[name, partitions ARRAY[partition INT32, timestamp INT64]].
	r.int32() // replica_id
	if version >= 2 {
		r.int8() // isolation_level
	}

	type partResult struct {
		index   int32
		errCode int16
		offset  int64
	}
	type topicResult struct {
		name  string
		parts []partResult
	}

	numTopics := r.arrayLen()
	var results []topicResult
	for t := int32(0); t < numTopics && r.err == nil; t++ {
		tr := topicResult{name: r.string()}
		numParts := r.arrayLen()
		for p := int32(0); p < numParts && r.err == nil; p++ {
			index := r.int32()
			ts := r.int64()
			if r.err != nil {
				break
			}
			pr := partResult{index: index, offset: -1}
			var off int64
			var err error
			if ts == -2 {
				off, err = s.backend.EarliestOffset(tr.name, index)
			} else {
				// -1 (latest) and concrete timestamps both resolve
				// to the latest offset: the bridge does not index
				// by time (documented limitation).
				off, err = s.backend.LatestOffset(tr.name, index)
			}
			switch {
			case errors.Is(err, ErrUnknownTopicOrPartition):
				pr.errCode = errUnknownTopicOrPartition
			case err != nil:
				pr.errCode = errUnknownServerError
			default:
				pr.offset = off
			}
			tr.parts = append(tr.parts, pr)
		}
		results = append(results, tr)
	}
	if r.err != nil {
		return nil
	}

	var w writer
	if version >= 2 {
		w.int32(0) // throttle_time_ms
	}
	w.arrayLen(len(results))
	for _, tr := range results {
		w.string(tr.name)
		w.arrayLen(len(tr.parts))
		for _, pr := range tr.parts {
			w.int32(pr.index)
			w.int16(pr.errCode)
			w.int64(-1) // timestamp
			w.int64(pr.offset)
		}
	}
	return w.b
}

// ------------------------------------------------------------- InitProducerId

func (s *Server) handleInitProducerID(version int16, r *reader) []byte {
	// Request (v0-v1): transactional_id NULLABLE_STRING,
	// transaction_timeout_ms INT32.
	r.nullableString()
	r.int32()
	if r.err != nil {
		return nil
	}
	_ = version

	var w writer
	w.int32(0)                  // throttle_time_ms
	w.int16(errNone)            // error_code
	w.int64(s.nextProducerID()) // producer_id (synthetic; no dedup)
	w.int16(0)                  // producer_epoch
	return w.b
}
