package collections

import (
	"bytes"
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/page"
)

func TestNativeCOWDecoder_AdmitsAndDecodesByteSplit4(t *testing.T) {
	dir := t.TempDir()
	segPath := filepath.Join(dir, "value-l0-000001.log")
	fileID := page.ValueLogFileID(1)

	w, err := valuelog.NewWriter(segPath, fileID)
	if err != nil {
		t.Fatalf("valuelog.NewWriter: %v", err)
	}
	w.SetBlockCompression(valuelog.BlockCodecZSTD, true)

	// Build both rot1 float32 and MSB-first uint32 payloads that auto-select BlockCodecZSTDByteSplit4.
	floatVal := make([]byte, 256*4)
	for i := 0; i < 256; i++ {
		binary.LittleEndian.PutUint32(floatVal[i*4:], math.Float32bits(float32(i)*0.00390625+0.25))
	}
	intVal := make([]byte, 256*4)
	for i := 0; i < 256; i++ {
		binary.LittleEndian.PutUint32(intVal[i*4:], uint32(i*13+7))
	}

	cases := []struct {
		name string
		rid  uint64
		val  []byte
	}{
		{name: "rot1_float32", rid: 1, val: floatVal},
		{name: "msb_uint32", rid: 2, val: intVal},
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
			if !shape.Compressed || shape.DictID != 0 || shape.Codec != valuelog.BlockCodecZSTDByteSplit4 {
				t.Fatalf("unexpected shape: compressed=%t dictID=%d codec=%d (want BlockCodecZSTDByteSplit4=%d)",
					shape.Compressed, shape.DictID, shape.Codec, valuelog.BlockCodecZSTDByteSplit4)
			}

			sizes, err := nativeCOWDecoderRetentionSizes(shape)
			if err != nil {
				t.Fatalf("nativeCOWDecoderRetentionSizes(BlockCodecZSTDByteSplit4): %v", err)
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
				t.Fatalf("newNativeCOWDecoder(BlockCodecZSTDByteSplit4): %v", err)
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
