package nativewire

import (
	"bytes"
	"math"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
)

func TestTier1CodecCoveringIndexValueUint64WireCompat(t *testing.T) {
	// Values <= math.MaxInt64 MUST preserve exact protocol v7 int64 wire tag and bytes.
	asInt := collections.CoveringIndexValue{
		Kind:  collections.ProjectedScalarInt64,
		Int64: 42,
	}
	asUintSmall := collections.CoveringIndexValue{
		Kind:   collections.ProjectedScalarUint64,
		Uint64: 42,
	}
	rawInt := appendCoveringIndexValue(nil, asInt)
	rawUintSmall := appendCoveringIndexValue(nil, asUintSmall)
	if !bytes.Equal(rawInt, rawUintSmall) {
		t.Fatalf("<= MaxInt64 wire bytes diverged from v7 int64: got %x want %x", rawUintSmall, rawInt)
	}

	// Values > math.MaxInt64 MUST round-trip losslessly using additive tag.
	for _, u := range []uint64{
		uint64(math.MaxInt64) + 1,
		uint64(math.MaxInt64) + 2,
		math.MaxUint64,
	} {
		in := collections.CoveringIndexValue{
			Kind:      collections.ProjectedScalarUint64,
			Uint64:    u,
			Float64:   float64(u),
			IsDecimal: true,
			Decimal:   "decimal",
		}
		raw := appendCoveringIndexValue(nil, in)
		r := tier1Reader{b: raw}
		got, err := r.readCoveringIndexValue()
		if err != nil {
			t.Fatalf("readCoveringIndexValue(%d): %v", u, err)
		}
		if r.off != len(raw) {
			t.Fatalf("readCoveringIndexValue(%d): trailing bytes %d", u, len(raw)-r.off)
		}
		if got.Kind != collections.ProjectedScalarUint64 || got.Uint64 != u {
			t.Fatalf("round-trip(%d): got kind=%v u64=%d", u, got.Kind, got.Uint64)
		}
	}
}
