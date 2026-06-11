package kafkabridge

// Zero-re-encode batch passthrough.
//
// A Kafka record batch v2 arrives from the producer fully formed: framed,
// CRC'd and (possibly) compressed. The only fields a broker must change
// before persisting it are the assigned base offset (and optionally the
// partition leader epoch) — both of which live OUTSIDE the CRC'd region.
// KIP-98 defined the v2 CRC as crc32c over attributes..end, deliberately
// excluding baseOffset, batchLength, partitionLeaderEpoch, magic and the
// crc field itself, precisely so brokers can stamp offsets in place
// without re-hashing (and so log compaction/up-conversion can rewrite the
// envelope cheaply). This file exploits that: the bridge slices batches
// out of Produce requests without decoding records and serves stored
// batches back to consumers verbatim.
//
// Batch header layout (offsets in bytes, all big-endian):
//
//	 0..8   baseOffset            } outside CRC — patchable in place
//	 8..12  batchLength           } outside CRC
//	12..16  partitionLeaderEpoch  } outside CRC — patchable in place
//	16      magic (=2)            } outside CRC
//	17..21  crc (crc32c)          } the checksum itself
//	21..    attributes..records   } the CRC'd region
import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

// RawBatch is one producer record batch (v2) sliced out of a Produce
// request's records section without decoding individual records.
type RawBatch struct {
	// Bytes is the complete batch, baseOffset through the last record
	// byte, exactly as the producer sent it (still compressed if the
	// producer compressed it, baseOffset still producer-assigned —
	// typically 0).
	Bytes []byte
	// RecordCount is the batch header's recordCount field.
	RecordCount int32
	// Compressed reports whether attributes bits 0-2 name a codec.
	Compressed bool
	// CRCOk reports whether the stored crc matches crc32c(attributes..end).
	CRCOk bool
}

// BatchBackend is an OPTIONAL capability interface a Backend may also
// implement to enable the zero-re-encode passthrough paths. Backends that
// do not implement it keep the per-record decode/re-encode path.
//
// ProduceRawBatch contract (the integrator implements this on
// *broker.Broker):
//
//   - The bridge hands over batch.Bytes UNPATCHED: its baseOffset field
//     still holds whatever the producer wrote (usually 0). batch.CRCOk is
//     guaranteed true and magic is guaranteed 2.
//   - The backend must, under its log lock (single atomic step — a
//     two-phase "reserve offset, then patch" protocol would race with
//     concurrent appends): pick the next base offset for the partition,
//     call PatchBaseOffset(batch.Bytes, base) (and, if it tracks epochs,
//     PatchPartitionLeaderEpoch), persist the patched bytes, advance the
//     next offset by batch.RecordCount, and return base.
//   - Ownership of batch.Bytes transfers to the backend: the bridge
//     allocates a fresh buffer per request frame and never reads or
//     writes it after this call, so the backend may patch in place and
//     retain the slice without copying.
//   - Errors: return ErrUnknownTopicOrPartition for unknown
//     topic/partition; any other error maps to UNKNOWN_SERVER_ERROR.
//
// FetchRawBatches contract:
//
//   - Return stored batches, verbatim, covering offsets >= offset: every
//     batch whose [baseOffset, baseOffset+recordCount) range intersects
//     [offset, highWatermark). The FIRST batch may begin below the
//     requested offset — standard Kafka semantics; clients (kgo
//     included) silently skip records below the offset they asked for.
//   - Accumulate whole batches until adding the next one would exceed
//     maxBytes, but always include at least one available batch even if
//     it alone exceeds maxBytes (otherwise a large batch could never be
//     consumed).
//   - The returned slices are written to the wire before the call's
//     response is sent and must not be mutated by the backend afterwards
//     (stored batches are immutable after the produce-time patch, so
//     returning references to the stored bytes is the expected
//     zero-copy implementation).
//   - offset == highWatermark returns (nil, hw, nil); offset beyond the
//     log returns ErrOffsetOutOfRange.
type BatchBackend interface {
	ProduceRawBatch(topic string, partition int32, batch RawBatch) (baseOffset int64, err error)
	FetchRawBatches(topic string, partition int32, offset int64, maxBytes int32) (batches [][]byte, highWatermark int64, err error)
}

// ValidateAndSliceBatches splits the records section of a Produce request
// into its constituent v2 batches, validating ONLY the fixed 61-byte batch
// headers: framing (batchLength), magic=2, and the crc32c over
// attributes..end. Individual records are NOT walked and compressed
// payloads are NOT decompressed — the whole point is that neither is
// needed to append the batch.
//
// A CRC mismatch is reported per batch via RawBatch.CRCOk (the caller
// decides how to fail); structural problems — truncation, bad lengths,
// non-v2 magic — return an error, because slicing cannot proceed past
// them. The returned RawBatch.Bytes alias the input.
func ValidateAndSliceBatches(records []byte) ([]RawBatch, error) {
	var out []RawBatch
	for len(records) > 0 {
		if len(records) < recordBatchHeaderLen {
			return nil, fmt.Errorf("%w: %d trailing bytes", errCorruptBatch, len(records))
		}
		batchLen := int32(binary.BigEndian.Uint32(records[8:12]))
		total := 12 + int(batchLen)
		if batchLen < recordBatchLengthBase || total > len(records) {
			return nil, fmt.Errorf("%w: bad batch length %d", errCorruptBatch, batchLen)
		}
		batch := records[:total:total]
		records = records[total:]

		if magic := batch[16]; magic != 2 {
			return nil, fmt.Errorf("%w: magic %d", errUnsupportedMagic, magic)
		}
		count := int32(binary.BigEndian.Uint32(batch[57:61]))
		lastOffsetDelta := int32(binary.BigEndian.Uint32(batch[23:27]))
		if count < 0 || lastOffsetDelta < 0 {
			return nil, fmt.Errorf("%w: recordCount %d / lastOffsetDelta %d", errCorruptBatch, count, lastOffsetDelta)
		}
		wantCRC := binary.BigEndian.Uint32(batch[crcOffset : crcOffset+4])
		attrs := binary.BigEndian.Uint16(batch[attrOffset : attrOffset+2])
		out = append(out, RawBatch{
			Bytes:       batch,
			RecordCount: count,
			Compressed:  attrs&0x07 != 0,
			CRCOk:       crc32.Checksum(batch[attrOffset:], castagnoli) == wantCRC,
		})
	}
	return out, nil
}

// PatchBaseOffset overwrites the batch's baseOffset field (bytes 0..8) in
// place. The stored CRC remains valid: the v2 CRC covers attributes..end
// (byte 21 onward) and deliberately excludes baseOffset, batchLength,
// partitionLeaderEpoch, magic and the crc itself, exactly so that brokers
// can assign offsets at append time without re-hashing the payload.
// Panics if batch is shorter than a v2 batch header.
func PatchBaseOffset(batch []byte, baseOffset int64) {
	if len(batch) < recordBatchHeaderLen {
		panic(fmt.Sprintf("kafkabridge: PatchBaseOffset on %d-byte slice (need >= %d)",
			len(batch), recordBatchHeaderLen))
	}
	binary.BigEndian.PutUint64(batch[0:8], uint64(baseOffset))
}

// PatchPartitionLeaderEpoch overwrites the batch's partitionLeaderEpoch
// field (bytes 12..16) in place. Like baseOffset, the field lies outside
// the CRC'd region (which starts at byte 21), so the stored CRC remains
// valid. Panics if batch is shorter than a v2 batch header.
func PatchPartitionLeaderEpoch(batch []byte, epoch int32) {
	if len(batch) < recordBatchHeaderLen {
		panic(fmt.Sprintf("kafkabridge: PatchPartitionLeaderEpoch on %d-byte slice (need >= %d)",
			len(batch), recordBatchHeaderLen))
	}
	binary.BigEndian.PutUint32(batch[12:16], uint32(epoch))
}

// AssembleFetchRecords concatenates stored raw batches into the records
// section of a Fetch response partition. Batches go out exactly as stored
// — original CRCs, original compression — which is what makes the fetch
// path zero-re-encode. A nil/empty input yields nil (encoded as an empty
// record set).
func AssembleFetchRecords(batches [][]byte) []byte {
	if len(batches) == 0 {
		return nil
	}
	if len(batches) == 1 {
		return batches[0]
	}
	total := 0
	for _, b := range batches {
		total += len(b)
	}
	out := make([]byte, 0, total)
	for _, b := range batches {
		out = append(out, b...)
	}
	return out
}
