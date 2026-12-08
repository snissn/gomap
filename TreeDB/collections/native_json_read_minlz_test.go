package collections

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/page"
)

func TestNativeCOWDecoder_AdmitsAndDecodesMinLZ(t *testing.T) {
	dir := t.TempDir()
	segPath := filepath.Join(dir, "value-l0-000001.log")
	fileID := page.ValueLogFileID(1)

	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		t.Fatalf("valuelog.NewWriter: %v", err)
	}
	w.SetBlockCompression(valuelog.BlockCodecMinLZ, true)

	cases := []struct {
		name string
		rid  uint64
		val  []byte
	}{
		{
			name: "leaf_4kb_json",
			rid:  1,
			val:  bytes.Repeat([]byte(`{"id":42,"codec":"minlz","outer_leaf":true}`), 96),
		},
		{
			name: "simd_80kb_json",
			rid:  2,
			val:  bytes.Repeat([]byte(`{"ts":1730000000,"host":"node-01","status":"ok","msg":"minlz-simd-block"}`), 1200),
		},
	}

	ptrs := make([]page.ValuePtr, len(cases))
	for i, tc := range cases {
		framePtrs, err := w.AppendFrame(0, nil, []valuelog.Record{{RID: tc.rid, Value: tc.val}})
		if err != nil {
			_ = w.Close()
			t.Fatalf("AppendFrame(%s): %v", tc.name, err)
		}
		ptrs[i] = framePtrs[0]
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close writer: %v", err)
	}

	f, err := os.Open(segPath)
	if err != nil {
		t.Fatalf("os.Open: %v", err)
	}
	defer func() { _ = f.Close() }()

	limits := valuelog.COWReadLimits{
		MaxRecordBytes: 1 << 20,
		MaxRawBytes:    1 << 20,
		MaxValueBytes:  1 << 20,
	}

	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			shape, err := valuelog.InspectCOWRecord(f, ptrs[i], limits)
			if err != nil {
				t.Fatalf("InspectCOWRecord: %v", err)
			}
			if !shape.Compressed || shape.DictID != 0 || shape.Codec != valuelog.BlockCodecMinLZ {
				t.Fatalf("unexpected shape: compressed=%t dictID=%d codec=%d (want BlockCodecMinLZ=%d)",
					shape.Compressed, shape.DictID, shape.Codec, valuelog.BlockCodecMinLZ)
			}

			sizes, err := nativeCOWDecoderRetentionSizes(shape)
			if err != nil {
				t.Fatalf("nativeCOWDecoderRetentionSizes(BlockCodecMinLZ): %v", err)
			}
			charge, err := nativeCOWDecoderCharge(sizes, shape.PayloadBytes(), shape.RawBytes, shape.ValueBytes)
			if err != nil {
				t.Fatalf("nativeCOWDecoderCharge: %v", err)
			}
			receipt := &nativeAdmitCOWDecoderReceipt{
				admit: func(uint64) (func(), error) { return func() {}, nil },
			}
			decoder, err := newNativeCOWDecoder(shape, sizes, receipt, charge)
			if err != nil {
				t.Fatalf("newNativeCOWDecoder(BlockCodecMinLZ): %v", err)
			}
			defer decoder.Close()

			input := make([]byte, shape.PayloadBytes())
			raw := make([]byte, shape.RawBytes)
			output := make([]byte, shape.ValueBytes)
			got, err := valuelog.ReadCOWRecord(f, ptrs[i], shape, true, input, raw, output, decoder.Decode)
			if err != nil {
				t.Fatalf("ReadCOWRecord: %v", err)
			}
			if !bytes.Equal(got, tc.val) {
				t.Fatalf("decoded value mismatch: got %d bytes, want %d bytes", len(got), len(tc.val))
			}
		})
	}
}
