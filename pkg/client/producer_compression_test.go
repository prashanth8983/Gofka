package client

import (
	"bytes"
	"crypto/rand"
	"strings"
	"testing"

	"github.com/prashanth8983/gofka/pkg/compression"
)

func TestNormalizeCompression(t *testing.T) {
	cases := map[string]string{
		"":        "none",
		"none":    "none",
		"NONE":    "none",
		"gzip":    "gzip",
		" Gzip ":  "gzip",
		"snappy":  "snappy",
		"lz4":     "lz4",
		"LZ4":     "lz4",
		"zstd":    "none", // unsupported -> disabled
		"bogus":   "none",
		"deflate": "none",
	}
	for in, want := range cases {
		if got := normalizeCompression(in); got != want {
			t.Errorf("normalizeCompression(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestCompressionCodecID(t *testing.T) {
	cases := map[string]int32{
		"none":   0,
		"gzip":   1,
		"snappy": 2,
		"lz4":    3,
	}
	for name, want := range cases {
		if got := compressionCodecID(name); got != want {
			t.Errorf("compressionCodecID(%q) = %d, want %d", name, got, want)
		}
	}
}

func TestCompressBatchCompressibleData(t *testing.T) {
	original := [][]byte{
		[]byte(strings.Repeat("aaaabbbbcccc", 200)),
		[]byte(strings.Repeat("gofka gofka gofka ", 100)),
	}

	for _, name := range []string{"gzip", "snappy", "lz4"} {
		codec, out := compressBatch(name, original)
		if codec == 0 {
			t.Errorf("%s: highly repetitive data should compress; got codec 0", name)
			continue
		}
		if len(out) != len(original) {
			t.Fatalf("%s: got %d values, want %d", name, len(out), len(original))
		}
		var origTotal, outTotal int
		for i := range original {
			origTotal += len(original[i])
			outTotal += len(out[i])
		}
		if outTotal >= origTotal {
			t.Errorf("%s: compressed total %d >= original total %d", name, outTotal, origTotal)
		}

		// Values must decompress back to the originals.
		c, err := compression.NewCompressor(compression.CompressionType(codec))
		if err != nil {
			t.Fatalf("%s: NewCompressor: %v", name, err)
		}
		for i := range out {
			restored, err := c.Decompress(out[i])
			if err != nil {
				t.Fatalf("%s: Decompress: %v", name, err)
			}
			if !bytes.Equal(restored, original[i]) {
				t.Errorf("%s: value %d did not round-trip", name, i)
			}
		}
	}
}

func TestCompressBatchIncompressibleDataFallsBack(t *testing.T) {
	// Random bytes do not compress; the whole request must fall back to
	// codec 0 with the ORIGINAL values untouched.
	values := make([][]byte, 3)
	for i := range values {
		values[i] = make([]byte, 512)
		if _, err := rand.Read(values[i]); err != nil {
			t.Fatalf("rand.Read: %v", err)
		}
	}

	for _, name := range []string{"gzip", "snappy", "lz4"} {
		codec, out := compressBatch(name, values)
		if codec != 0 {
			t.Errorf("%s: incompressible data should send codec 0, got %d", name, codec)
		}
		if len(out) != len(values) {
			t.Fatalf("%s: got %d values, want %d", name, len(out), len(values))
		}
		for i := range values {
			if !bytes.Equal(out[i], values[i]) {
				t.Errorf("%s: value %d was modified on fallback", name, i)
			}
		}
	}
}

func TestCompressBatchNoneAndUnknown(t *testing.T) {
	values := [][]byte{[]byte(strings.Repeat("x", 1000))}

	for _, name := range []string{"", "none", "zstd", "bogus"} {
		codec, out := compressBatch(name, values)
		if codec != 0 {
			t.Errorf("compressBatch(%q): codec = %d, want 0", name, codec)
		}
		if len(out) != 1 || !bytes.Equal(out[0], values[0]) {
			t.Errorf("compressBatch(%q): values modified", name)
		}
	}
}

func TestCompressBatchEmpty(t *testing.T) {
	codec, out := compressBatch("gzip", nil)
	if codec != 0 {
		t.Errorf("empty batch: codec = %d, want 0", codec)
	}
	if len(out) != 0 {
		t.Errorf("empty batch: got %d values", len(out))
	}
}
