package storagefuzz

import (
	"bytes"
	"errors"
	"testing"
)

func TestProgramEncodeDecodeAndDeterminism(t *testing.T) {
	cfg := DefaultGenConfig()
	raw1 := GenerateProgram(42, cfg)
	raw2 := GenerateProgram(42, cfg)
	if !bytes.Equal(raw1, raw2) {
		t.Fatalf("GenerateProgram not deterministic for seed 42")
	}

	prog, err := DecodeProgram(raw1)
	if err != nil {
		t.Fatalf("DecodeProgram: %v", err)
	}
	if prog.Version != ProgramVersion {
		t.Fatalf("Version=%d want %d", prog.Version, ProgramVersion)
	}
	if len(prog.Ops) == 0 {
		t.Fatalf("expected non-empty program ops")
	}

	reencoded := EncodeProgram(prog)
	if !bytes.Equal(raw1, reencoded) {
		t.Fatalf("EncodeProgram(DecodeProgram(raw)) mismatch: got %d bytes want %d bytes", len(reencoded), len(raw1))
	}

	// Unsupported version must fail cleanly.
	if _, err := DecodeProgram([]byte{99, 0, 1}); !errors.Is(err, ErrUnsupportedProgramVersion) {
		t.Fatalf("expected ErrUnsupportedProgramVersion, got %v", err)
	}

	// Truncated trailing bytes must decode valid prefix cleanly without panic/error.
	if len(raw1) > 4 {
		trunc, err := DecodeProgram(raw1[:len(raw1)-1])
		if err != nil {
			t.Fatalf("DecodeProgram(truncated): %v", err)
		}
		if len(trunc.Ops) > len(prog.Ops) {
			t.Fatalf("truncated program had more ops (%d > %d)", len(trunc.Ops), len(prog.Ops))
		}
	}

	// Verify all value classes materialize deterministically with expected lengths.
	emptyVal := (ValueDesc{Class: ValEmpty}).Materialize()
	if emptyVal == nil || len(emptyVal) != 0 {
		t.Fatalf("ValEmpty materialized as %#v, want non-nil empty []byte{}", emptyVal)
	}
	inlineVal := (ValueDesc{Class: ValInline, Pattern: ValPatternCompressible, Seed: 7, Length: 16}).Materialize()
	if len(inlineVal) != 16 {
		t.Fatalf("ValInline len=%d want 16", len(inlineVal))
	}
	vlogSmall := (ValueDesc{Class: ValVLogSmall, Pattern: ValPatternStructured, Seed: 9, Length: 128}).Materialize()
	if len(vlogSmall) != 128 {
		t.Fatalf("ValVLogSmall len=%d want 128", len(vlogSmall))
	}
	vlogMed := (ValueDesc{Class: ValVLogMedium, Pattern: ValPatternIncompressible, Seed: 11, Length: 2048}).Materialize()
	if len(vlogMed) != 2048 {
		t.Fatalf("ValVLogMedium len=%d want 2048", len(vlogMed))
	}
	largeVal := (ValueDesc{Class: ValLargeLaneFanout, Pattern: ValPatternStructured, Seed: 13, Length: LargeLaneFanoutValueBytes}).Materialize()
	if len(largeVal) != LargeLaneFanoutValueBytes || len(largeVal) <= 32<<10 {
		t.Fatalf("ValLargeLaneFanout len=%d want %d (> 32 KiB)", len(largeVal), LargeLaneFanoutValueBytes)
	}
}

func TestModelDeleteRangeAndOrderedBatch(t *testing.T) {
	m := NewModel()
	m.Set([]byte{}, []byte{})
	m.Set([]byte("a"), []byte("va"))
	m.Set([]byte("b"), []byte("vb"))
	m.Set([]byte("c"), []byte("vc"))

	// [nil, []byte{}) is a noop and must not delete "".
	m.DeleteRange(nil, []byte{})
	if v, ok := m.Get([]byte{}); !ok || v == nil || len(v) != 0 {
		t.Fatalf("empty key deleted by [nil, []byte{}): ok=%v v=%#v", ok, v)
	}

	// Reversed range ["c", "a") is a noop.
	m.DeleteRange([]byte("c"), []byte("a"))
	if m.Len() != 4 {
		t.Fatalf("reversed DeleteRange mutated model: len=%d", m.Len())
	}

	// Concrete empty lower bound ["", "b") deletes "" and "a", keeps "b" and "c".
	m.DeleteRange([]byte{}, []byte("b"))
	if _, ok := m.Get([]byte{}); ok {
		t.Fatalf("expected empty key deleted by [\"\", \"b\")")
	}
	if _, ok := m.Get([]byte("a")); ok {
		t.Fatalf("expected key \"a\" deleted by [\"\", \"b\")")
	}
	if _, ok := m.Get([]byte("b")); !ok {
		t.Fatalf("expected key \"b\" preserved by [\"\", \"b\")")
	}

	// Ordered batch: Set "a" -> DeleteRange ["a", "c") -> Set "b" -> Delete "c".
	m.ApplyBatch([]BatchOp{
		{Kind: BatchSet, Key: []byte("a"), Value: ValueDesc{Class: ValInline, Seed: 1, Length: 4}},
		{Kind: BatchDeleteRange, Start: []byte("a"), End: []byte("c"), HasStart: true, HasEnd: true},
		{Kind: BatchSet, Key: []byte("b"), Value: ValueDesc{Class: ValEmpty}},
		{Kind: BatchDelete, Key: []byte("c")},
	})

	if m.Len() != 1 {
		t.Fatalf("expected 1 key after ordered batch, got %d", m.Len())
	}
	v, ok := m.Get([]byte("b"))
	if !ok || v == nil || len(v) != 0 {
		t.Fatalf("expected \"b\" to be present empty value, got ok=%v v=%#v", ok, v)
	}
}

func TestHistoryOracleNegativeControls(t *testing.T) {
	t.Run("RejectsHalfAppliedRelaxedBatch", func(t *testing.T) {
		o := NewHistoryOracle()
		o.RecordSet([]byte("base"), []byte("v0"), true)

		v1 := ValueDesc{Class: ValInline, Seed: 1, Length: 8}
		v2 := ValueDesc{Class: ValInline, Seed: 2, Length: 8}
		o.RecordBatch([]BatchOp{
			{Kind: BatchSet, Key: []byte("k1"), Value: v1},
			{Kind: BatchSet, Key: []byte("k2"), Value: v2},
		}, false)

		// Whole-history legal crash prefixes are {base} and {base, k1, k2}.
		if err := o.ValidateRecovered(map[string][]byte{"base": []byte("v0")}, RecoveryCrash); err != nil {
			t.Fatalf("expected pre-batch durable prefix to be accepted: %v", err)
		}
		if err := o.ValidateRecovered(map[string][]byte{
			"base": []byte("v0"),
			"k1":   v1.Materialize(),
			"k2":   v2.Materialize(),
		}, RecoveryCrash); err != nil {
			t.Fatalf("expected post-batch prefix to be accepted: %v", err)
		}

		// Half-applied relaxed batch ({base, k1} without k2) MUST be rejected.
		halfApplied := map[string][]byte{
			"base": []byte("v0"),
			"k1":   v1.Materialize(),
		}
		if err := o.ValidateRecovered(halfApplied, RecoveryCrash); err == nil {
			t.Fatalf("oracle accepted half-applied relaxed batch under RecoveryCrash")
		}
		if err := o.ValidateRecovered(halfApplied, RecoveryClean); err == nil {
			t.Fatalf("oracle accepted half-applied relaxed batch under RecoveryClean")
		}
	})

	t.Run("RejectsLostSyncBarrier", func(t *testing.T) {
		o := NewHistoryOracle()
		o.RecordSet([]byte("sync1"), []byte("durable1"), true)
		o.RecordSet([]byte("relax1"), []byte("r1"), false)

		// Losing sync1 violates SetSync barrier.
		if err := o.ValidateRecovered(map[string][]byte{}, RecoveryCrash); err == nil {
			t.Fatalf("oracle accepted recovery that lost SetSync barrier")
		}

		// Batch.WriteSync advances durability barrier past relax1 as well.
		v := ValueDesc{Class: ValInline, Seed: 3, Length: 6}
		o.RecordBatch([]BatchOp{{Kind: BatchSet, Key: []byte("sync2"), Value: v}}, true)
		o.RecordSet([]byte("relax2"), []byte("r2"), false)

		// Reverting to before WriteSync (missing sync2) MUST be rejected.
		beforeBatchSync := map[string][]byte{
			"sync1":  []byte("durable1"),
			"relax1": []byte("r1"),
		}
		if err := o.ValidateRecovered(beforeBatchSync, RecoveryCrash); err == nil {
			t.Fatalf("oracle accepted recovery that lost Batch.WriteSync barrier")
		}

		// Matching exact WriteSync barrier state is accepted.
		atBatchSync := map[string][]byte{
			"sync1":  []byte("durable1"),
			"relax1": []byte("r1"),
			"sync2":  v.Materialize(),
		}
		if err := o.ValidateRecovered(atBatchSync, RecoveryCrash); err != nil {
			t.Fatalf("expected exact WriteSync barrier state to be accepted: %v", err)
		}
	})

	t.Run("RejectsOutOfOrderRelaxedPrefix", func(t *testing.T) {
		o := NewHistoryOracle()
		o.RecordSet([]byte("k1"), []byte("v1"), false)
		o.RecordSet([]byte("k2"), []byte("v2"), false)

		// {k2} without k1 is NOT a legal whole-history prefix.
		outOfOrder := map[string][]byte{"k2": []byte("v2")}
		if err := o.ValidateRecovered(outOfOrder, RecoveryCrash); err == nil {
			t.Fatalf("oracle accepted out-of-order prefix {k2} without k1")
		}
	})

	t.Run("RejectsStaleSnapshotAfterMutation", func(t *testing.T) {
		o := NewHistoryOracle()
		o.RecordSet([]byte("k1"), []byte("v1"), true)
		snapModel := o.Current().Clone()

		// Mutate state after snapshot was taken.
		o.RecordSet([]byte("k1"), []byte("v1-updated"), true)
		o.RecordSet([]byte("k2"), []byte("v2"), true)

		// Live DB returning stale snapshot state MUST be rejected.
		if err := o.ValidateRecovered(snapModel.SnapshotMap(), RecoveryClean); err == nil {
			t.Fatalf("oracle accepted stale snapshot as current clean state")
		}
		// Snapshot returning post-mutation state MUST be rejected.
		if err := snapModel.EqualMap(o.Current().SnapshotMap()); err == nil {
			t.Fatalf("snapshot model accepted mutated state")
		}
	})

	t.Run("RejectsMissingEmptyValueKey", func(t *testing.T) {
		o := NewHistoryOracle()
		o.RecordSet([]byte("empty-key"), []byte{}, true)

		// Omitting the empty-value key MUST be rejected.
		if err := o.ValidateRecovered(map[string][]byte{}, RecoveryClean); err == nil {
			t.Fatalf("oracle accepted recovered map missing present empty-value key")
		}
		if err := o.ValidateRecovered(map[string][]byte{}, RecoveryCrash); err == nil {
			t.Fatalf("oracle accepted crash-recovered map missing durable empty-value key")
		}

		// Nil slice value (representing miss) MUST be rejected.
		if err := o.ValidateRecovered(map[string][]byte{"empty-key": nil}, RecoveryClean); err == nil {
			t.Fatalf("oracle accepted nil value slice for present empty-value key")
		}

		// Non-nil empty slice []byte{} MUST be accepted.
		if err := o.ValidateRecovered(map[string][]byte{"empty-key": {}}, RecoveryClean); err != nil {
			t.Fatalf("expected present empty-value key to be accepted: %v", err)
		}
	})

	t.Run("RejectsUnknownRecoveryMode", func(t *testing.T) {
		o := NewHistoryOracle()
		o.RecordSet([]byte("k1"), []byte("v1"), true)
		state := map[string][]byte{"k1": []byte("v1")}
		if err := o.ValidateRecovered(state, RecoveryMode(99)); err == nil {
			t.Fatalf("oracle accepted unknown RecoveryMode(99)")
		}
	})

	t.Run("PrunesPreBarrierHistory", func(t *testing.T) {
		o := NewHistoryOracle()
		o.RecordSet([]byte("k1"), []byte("v1"), false)
		o.RecordSet([]byte("k2"), []byte("v2"), false)
		if got := o.LegalPrefixCount(); got != 3 {
			t.Fatalf("LegalPrefixCount=%d want 3 before barrier", got)
		}
		o.RecordBarrier("Checkpoint")
		if got := o.LegalPrefixCount(); got != 1 {
			t.Fatalf("LegalPrefixCount=%d want 1 after barrier", got)
		}
		if got := len(o.entries); got != 1 {
			t.Fatalf("retained entries=%d want 1 after barrier prune", got)
		}
		if o.DurableIndex() != 2 || o.AckedIndex() != 2 {
			t.Fatalf("indices durable=%d acked=%d want 2/2", o.DurableIndex(), o.AckedIndex())
		}
		// Pre-barrier state must now be rejected under RecoveryCrash.
		if err := o.ValidateRecovered(map[string][]byte{"k1": []byte("v1")}, RecoveryCrash); err == nil {
			t.Fatalf("expected pre-barrier state to be rejected after RecordBarrier")
		}
		if err := o.ValidateRecovered(map[string][]byte{"k1": []byte("v1"), "k2": []byte("v2")}, RecoveryCrash); err != nil {
			t.Fatalf("expected barrier state to be accepted: %v", err)
		}
	})
}

func TestModelCloneSharesImmutableValuesAndIsolatesMutations(t *testing.T) {
	m := NewModel()
	orig := []byte("immutable-payload")
	m.Set([]byte("k1"), orig)
	// Mutating caller input slice must not mutate Model.
	orig[0] = 'X'

	c := m.Clone()
	// Verify underlying byte slice backing is shared without copying.
	if &m.data["k1"][0] != &c.data["k1"][0] {
		t.Fatalf("expected Clone to share immutable value slice backing")
	}

	// Mutating clone key must not affect original Model.
	c.Set([]byte("k1"), []byte("updated"))
	c.Set([]byte("k2"), []byte("added"))
	gotOrig, ok := m.Get([]byte("k1"))
	if !ok || string(gotOrig) != "immutable-payload" {
		t.Fatalf("original model mutated: ok=%v got=%q", ok, gotOrig)
	}
	if _, ok := m.Get([]byte("k2")); ok {
		t.Fatalf("original model unexpectedly gained k2 from clone")
	}
	// Mutating Get output must not mutate Model.
	gotOrig[0] = 'Z'
	gotAgain, _ := m.Get([]byte("k1"))
	if string(gotAgain) != "immutable-payload" {
		t.Fatalf("Get returned aliased slice: got=%q", gotAgain)
	}
}

func TestDecodeProgramEnforcesMaterializedByteBudget(t *testing.T) {
	// Construct a program attempting to encode 256 batches of 16 x 64 KiB values (~256 MiB).
	largeVal := ValueDesc{
		Class:   ValLargeLaneFanout,
		Pattern: ValPatternCompressible,
		Seed:    1,
		Length:  MaxValueBytes - 1, // 65535 fits in wire uint16
	}
	var subs []BatchOp
	for i := 0; i < MaxBatchSubOps; i++ {
		subs = append(subs, BatchOp{
			Kind:  BatchSet,
			Key:   []byte{byte('a' + i)},
			Value: largeVal,
		})
	}
	prog := Program{Version: ProgramVersion}
	for i := 0; i < MaxProgramOps; i++ {
		prog.Ops = append(prog.Ops, Op{
			Kind:     OpBatch,
			BatchOps: subs,
		})
	}
	raw := EncodeProgram(prog)
	decoded, err := DecodeProgram(raw)
	if err != nil {
		t.Fatalf("DecodeProgram: %v", err)
	}

	totalBytes := 0
	for _, op := range decoded.Ops {
		switch op.Kind {
		case OpSet, OpSetSync:
			totalBytes += op.Value.EffectiveLength()
		case OpBatch:
			for _, sub := range op.BatchOps {
				if sub.Kind == BatchSet {
					totalBytes += sub.Value.EffectiveLength()
				}
			}
		}
	}
	if totalBytes == 0 {
		t.Fatalf("expected non-zero decoded value bytes within budget")
	}
	if totalBytes > MaxProgramMaterializedBytes {
		t.Fatalf("decoded materialized bytes=%d exceeds MaxProgramMaterializedBytes=%d", totalBytes, MaxProgramMaterializedBytes)
	}
	if len(decoded.Ops) >= MaxProgramOps {
		t.Fatalf("expected budget cap to stop decoding before MaxProgramOps=%d, got %d ops", MaxProgramOps, len(decoded.Ops))
	}
}
