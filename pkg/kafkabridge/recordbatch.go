package kafkabridge

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/prashanth8983/gofka/pkg/compression"
)

// Record batch v2 ("magic 2") layout, as written by all modern Kafka
// clients (KIP-98):
//
//	baseOffset           int64
//	batchLength          int32   bytes from partitionLeaderEpoch to end
//	partitionLeaderEpoch int32
//	magic                int8    = 2
//	crc                  uint32  crc32c (Castagnoli) over attributes..end
//	attributes           int16   bits 0-2 compression, bit 3 timestampType,
//	                             bit 4 transactional, bit 5 control
//	lastOffsetDelta      int32
//	baseTimestamp        int64
//	maxTimestamp         int64
//	producerId           int64
//	producerEpoch        int16
//	baseSequence         int32
//	recordCount          int32
//	records              (possibly compressed as a unit)
//
// Each record (inside the records section) is:
//
//	length         varint (zigzag)
//	attributes     int8
//	timestampDelta varint
//	offsetDelta    varint
//	keyLength      varint (-1 = null)  key
//	valueLength    varint (-1 = null)  value
//	headerCount    varint
//	  headerKeyLength varint, headerKey, headerValueLength varint, headerValue
const (
	// recordBatchHeaderLen is the byte length of the fixed batch header
	// (baseOffset through recordCount).
	recordBatchHeaderLen = 61
	// recordBatchLengthBase is the value of batchLength for an empty
	// records section (partitionLeaderEpoch..recordCount = 61-12).
	recordBatchLengthBase = recordBatchHeaderLen - 12
	// crcOffset / attrOffset locate the crc field and the start of the
	// crc'd region within a batch.
	crcOffset  = 17
	attrOffset = 21
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Batch-decoding errors, mapped to Kafka error codes in the Produce handler.
var (
	errCorruptBatch           = errors.New("kafkabridge: corrupt record batch")
	errUnsupportedMagic       = errors.New("kafkabridge: unsupported record batch magic")
	errUnsupportedCompression = errors.New("kafkabridge: unsupported compression codec")
)

// decodedBatch is one producer batch parsed from a Produce request.
type decodedBatch struct {
	baseOffset    int64
	producerID    int64
	producerEpoch int16
	baseSequence  int32
	records       []decodedRecord
}

// decodedRecord is one record from a decoded batch. Header fields are
// parsed (to keep the cursor honest) but intentionally dropped.
type decodedRecord struct {
	offsetDelta    int64
	timestampDelta int64
	key            []byte
	value          []byte
}

// encodeRecordBatch encodes records (which must be sorted by ascending
// offset and non-empty) as a single uncompressed record batch v2 whose
// baseOffset is the first record's offset. Timestamps are unknown to the
// bridge and encoded as -1.
func encodeRecordBatch(recs []Record) []byte {
	base := recs[0].Offset

	var body []byte
	for _, rec := range recs {
		var rb []byte
		rb = append(rb, 0)                                      // record attributes
		rb = binary.AppendVarint(rb, 0)                         // timestampDelta
		rb = binary.AppendVarint(rb, rec.Offset-base)           // offsetDelta
		rb = appendVarintBytes(rb, rec.Key)                     // key
		rb = appendVarintBytes(rb, rec.Value)                   // value
		rb = binary.AppendVarint(rb, 0)                         // header count
		body = binary.AppendVarint(body, int64(len(rb)))        // record length
		body = append(body, rb...)
	}

	buf := make([]byte, 0, recordBatchHeaderLen+len(body))
	w := writer{b: buf}
	w.int64(base)
	w.int32(int32(recordBatchLengthBase + len(body))) // batchLength
	w.int32(-1)                                       // partitionLeaderEpoch
	w.int8(2)                                         // magic
	w.int32(0)                                        // crc placeholder
	w.int16(0)                                        // attributes: no compression
	w.int32(int32(recs[len(recs)-1].Offset - base))   // lastOffsetDelta
	w.int64(-1)                                       // baseTimestamp
	w.int64(-1)                                       // maxTimestamp
	w.int64(-1)                                       // producerId
	w.int16(-1)                                       // producerEpoch
	w.int32(-1)                                       // baseSequence
	w.int32(int32(len(recs)))                         // recordCount
	w.raw(body)

	crc := crc32.Checksum(w.b[attrOffset:], castagnoli)
	binary.BigEndian.PutUint32(w.b[crcOffset:crcOffset+4], crc)
	return w.b
}

// appendVarintBytes appends a varint length (-1 for nil) followed by the
// bytes themselves.
func appendVarintBytes(b, p []byte) []byte {
	if p == nil {
		return binary.AppendVarint(b, -1)
	}
	b = binary.AppendVarint(b, int64(len(p)))
	return append(b, p...)
}

// decodeRecordBatches parses one or more concatenated record batches (a
// Produce request's records field may carry several). Compressed batches
// (gzip, snappy raw-block, lz4 frame) are decompressed with pkg/compression;
// zstd and unknown codecs return errUnsupportedCompression.
func decodeRecordBatches(data []byte) ([]decodedBatch, error) {
	var out []decodedBatch
	for len(data) > 0 {
		if len(data) < recordBatchHeaderLen {
			return nil, fmt.Errorf("%w: %d trailing bytes", errCorruptBatch, len(data))
		}
		batchLen := int32(binary.BigEndian.Uint32(data[8:12]))
		total := 12 + int(batchLen)
		if batchLen < recordBatchLengthBase || total > len(data) {
			return nil, fmt.Errorf("%w: bad batch length %d", errCorruptBatch, batchLen)
		}
		batch := data[:total]
		data = data[total:]

		if magic := batch[16]; magic != 2 {
			return nil, fmt.Errorf("%w: magic %d", errUnsupportedMagic, magic)
		}
		wantCRC := binary.BigEndian.Uint32(batch[crcOffset : crcOffset+4])
		if got := crc32.Checksum(batch[attrOffset:], castagnoli); got != wantCRC {
			return nil, fmt.Errorf("%w: crc mismatch (got %#x want %#x)", errCorruptBatch, got, wantCRC)
		}

		attrs := int16(binary.BigEndian.Uint16(batch[21:23]))
		count := int32(binary.BigEndian.Uint32(batch[57:61]))
		if count < 0 {
			return nil, fmt.Errorf("%w: negative record count", errCorruptBatch)
		}
		db := decodedBatch{
			baseOffset:    int64(binary.BigEndian.Uint64(batch[0:8])),
			producerID:    int64(binary.BigEndian.Uint64(batch[41:49])),
			producerEpoch: int16(binary.BigEndian.Uint16(batch[49:51])),
			baseSequence:  int32(binary.BigEndian.Uint32(batch[53:57])),
		}

		recData := batch[recordBatchHeaderLen:]
		codec := attrs & 0x07
		if codec != 0 {
			if codec > int16(compression.LZ4) {
				return nil, fmt.Errorf("%w: codec %d", errUnsupportedCompression, codec)
			}
			c, err := compression.NewCompressor(compression.CompressionType(codec))
			if err != nil {
				return nil, fmt.Errorf("%w: codec %d", errUnsupportedCompression, codec)
			}
			recData, err = c.Decompress(recData)
			if err != nil {
				return nil, fmt.Errorf("%w: decompress (codec %d): %v", errCorruptBatch, codec, err)
			}
		}

		recs, err := decodeRecords(recData, int(count))
		if err != nil {
			return nil, err
		}
		db.records = recs
		out = append(out, db)
	}
	return out, nil
}

// decodeRecords parses exactly count records from the (decompressed)
// records section of a batch.
func decodeRecords(data []byte, count int) ([]decodedRecord, error) {
	recs := make([]decodedRecord, 0, count)
	for i := 0; i < count; i++ {
		rlen, n := binary.Varint(data)
		if n <= 0 || rlen < 0 || int64(len(data)-n) < rlen {
			return nil, fmt.Errorf("%w: record %d length", errCorruptBatch, i)
		}
		body := data[n : n+int(rlen)]
		data = data[n+int(rlen):]

		rec, err := decodeRecord(body)
		if err != nil {
			return nil, fmt.Errorf("record %d: %w", i, err)
		}
		recs = append(recs, rec)
	}
	if len(data) != 0 {
		return nil, fmt.Errorf("%w: %d bytes after last record", errCorruptBatch, len(data))
	}
	return recs, nil
}

func decodeRecord(body []byte) (decodedRecord, error) {
	var rec decodedRecord
	if len(body) < 1 {
		return rec, fmt.Errorf("%w: empty record", errCorruptBatch)
	}
	body = body[1:] // record-level attributes: unused

	var n int
	if rec.timestampDelta, n = binary.Varint(body); n <= 0 {
		return rec, fmt.Errorf("%w: timestampDelta", errCorruptBatch)
	}
	body = body[n:]
	if rec.offsetDelta, n = binary.Varint(body); n <= 0 {
		return rec, fmt.Errorf("%w: offsetDelta", errCorruptBatch)
	}
	body = body[n:]

	var err error
	if rec.key, body, err = takeVarintBytes(body); err != nil {
		return rec, fmt.Errorf("key: %w", err)
	}
	if rec.value, body, err = takeVarintBytes(body); err != nil {
		return rec, fmt.Errorf("value: %w", err)
	}

	headerCount, n := binary.Varint(body)
	if n <= 0 || headerCount < 0 {
		return rec, fmt.Errorf("%w: headerCount", errCorruptBatch)
	}
	body = body[n:]
	for h := int64(0); h < headerCount; h++ {
		// Headers are parsed for wire correctness but dropped: the
		// Backend interface has no header support.
		if _, body, err = takeVarintBytes(body); err != nil {
			return rec, fmt.Errorf("header key: %w", err)
		}
		if _, body, err = takeVarintBytes(body); err != nil {
			return rec, fmt.Errorf("header value: %w", err)
		}
	}
	if len(body) != 0 {
		return rec, fmt.Errorf("%w: %d bytes after headers", errCorruptBatch, len(body))
	}
	return rec, nil
}

// takeVarintBytes reads a varint-length-prefixed byte slice (-1 = nil) and
// returns it along with the remaining buffer. The returned slice aliases
// the input; callers that retain it must copy.
func takeVarintBytes(data []byte) ([]byte, []byte, error) {
	l, n := binary.Varint(data)
	if n <= 0 {
		return nil, nil, errCorruptBatch
	}
	data = data[n:]
	if l < 0 {
		return nil, data, nil
	}
	if int64(len(data)) < l {
		return nil, nil, errCorruptBatch
	}
	return data[:l], data[l:], nil
}

// EncodeBatch encodes records into a single uncompressed v2 record batch.
// Exported for backends that synthesize wire batches from non-Kafka-native
// storage (e.g. serving a topic written by Gofka's own clients).
func EncodeBatch(recs []Record) []byte { return encodeRecordBatch(recs) }

// DecodeBatchRecords flattens one or more concatenated v2 record batches
// into records with absolute offsets, decompressing as needed. Exported for
// the broker's native consume path to explode stored Kafka-wire batches.
func DecodeBatchRecords(data []byte) ([]Record, error) {
	batches, err := decodeRecordBatches(data)
	if err != nil {
		return nil, err
	}
	var out []Record
	for _, b := range batches {
		for _, r := range b.records {
			out = append(out, Record{Offset: b.baseOffset + int64(r.offsetDelta), Key: r.key, Value: r.value})
		}
	}
	return out, nil
}
