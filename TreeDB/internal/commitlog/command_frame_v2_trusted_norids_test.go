package commitlog

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
)

func TestRawKVBatchPayloadBuilder_HasExternalRIDs_7156(t *testing.T) {
	var b RawKVBatchPayloadBuilder
	if err := b.ResetWithHint(8, 256); err != nil {
		t.Fatalf("ResetWithHint: %v", err)
	}
	if b.HasExternalRIDs() {
		t.Fatalf("fresh builder HasExternalRIDs=true, want false")
	}
	if _, _, err := b.AppendSet([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("AppendSet: %v", err)
	}
	if _, err := b.AppendDelete([]byte("k2")); err != nil {
		t.Fatalf("AppendDelete: %v", err)
	}
	if _, err := b.AppendDeleteRange([]byte("a"), []byte("b")); err != nil {
		t.Fatalf("AppendDeleteRange: %v", err)
	}
	if b.HasExternalRIDs() {
		t.Fatalf("non-RID ops set HasExternalRIDs=true, want false")
	}
	if _, _, err := b.Append(RawKVOperation{Op: RawKVOpSetRID, Key: []byte("k3"), RID: 42}); err != nil {
		t.Fatalf("Append(SetRID): %v", err)
	}
	if !b.HasExternalRIDs() {
		t.Fatalf("Append(SetRID) left HasExternalRIDs=false, want true")
	}
	if err := b.ResetWithHint(4, 128); err != nil {
		t.Fatalf("ResetWithHint after RID: %v", err)
	}
	if b.HasExternalRIDs() {
		t.Fatalf("ResetWithHint left HasExternalRIDs=true, want false")
	}
}

func TestPrepareCommandFrameV2Encoding_TrustedNoExternalRIDsParity_7156(t *testing.T) {
	var b RawKVBatchPayloadBuilder
	if err := b.ResetWithHint(16, 4096); err != nil {
		t.Fatalf("ResetWithHint: %v", err)
	}
	if err := b.EnableEntryRevisions(); err != nil {
		t.Fatalf("EnableEntryRevisions: %v", err)
	}
	val := bytes.Repeat([]byte("j"), 256)
	for i := 0; i < 16; i++ {
		k := []byte(fmt.Sprintf("k%020d", i))
		if _, _, err := b.AppendSet(k, val); err != nil {
			t.Fatalf("AppendSet(%d): %v", i, err)
		}
	}
	if b.HasExternalRIDs() {
		t.Fatalf("HasExternalRIDs=true, want false")
	}

	env := CommandEnvelope{
		Version:         CommandFrameVersionV2,
		Kind:            CommandKindRawKVBatch,
		Scope:           CommandScopeRawKV,
		LSN:             7,
		DurabilityClass: CommandDurabilityRelaxed,
		PayloadFormat:   PayloadFormatRawKVBatchV1,
		Payload:         b.Payload(),
	}

	planBase, err := prepareCommandFrameV2Encoding(env)
	if err != nil {
		t.Fatalf("prepareCommandFrameV2Encoding: %v", err)
	}
	planFast, err := prepareCommandFrameV2EncodingWithTrustOptions(env, true, true)
	if err != nil {
		t.Fatalf("prepareCommandFrameV2EncodingWithTrustOptions: %v", err)
	}
	if planBase.total != planFast.total {
		t.Fatalf("encoded total mismatch: fast=%d want %d", planFast.total, planBase.total)
	}
	gotBase := planBase.encodeTo(nil)
	gotFast := planFast.encodeTo(nil)
	if !bytes.Equal(gotBase, gotFast) {
		t.Fatalf("encoded V2 frame mismatch between baseline and TrustedNoExternalRIDs")
	}

	// Conflicting ExternalRefFenceV1 precondition must still be rejected.
	badEnv := env
	badEnv.Preconditions = []CommandExtension{{
		Type:    CommandExtensionExternalRefFenceV1,
		Payload: make([]byte, externalRefFenceV1PayloadSize),
	}}
	if _, err := prepareCommandFrameV2EncodingWithTrustOptions(badEnv, true, true); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("conflicting fence precondition err=%v, want ErrCorrupt", err)
	}
}

func BenchmarkPrepareCommandFrameV2Encoding_TrustedNoRIDs_256B_7156(b *testing.B) {
	var builder RawKVBatchPayloadBuilder
	if err := builder.ResetWithHint(1000, 1000*280); err != nil {
		b.Fatalf("ResetWithHint: %v", err)
	}
	if err := builder.EnableEntryRevisions(); err != nil {
		b.Fatalf("EnableEntryRevisions: %v", err)
	}
	val := bytes.Repeat([]byte(`{"k":"v"}`), 28)
	for i := 0; i < 1000; i++ {
		k := []byte(fmt.Sprintf("k%020d", i))
		if _, _, err := builder.AppendSet(k, val); err != nil {
			b.Fatalf("AppendSet: %v", err)
		}
	}
	env := CommandEnvelope{
		Version:         CommandFrameVersionV2,
		Kind:            CommandKindRawKVBatch,
		Scope:           CommandScopeRawKV,
		LSN:             1,
		DurabilityClass: CommandDurabilityRelaxed,
		PayloadFormat:   PayloadFormatRawKVBatchV1,
		Payload:         builder.Payload(),
	}

	b.Run("baseline_trusted_payload_only", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(env.Payload)))
		for i := 0; i < b.N; i++ {
			if _, err := prepareCommandFrameV2EncodingWithTrust(env, true); err != nil {
				b.Fatalf("prepare: %v", err)
			}
		}
	})

	b.Run("trusted_no_external_rids", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(env.Payload)))
		for i := 0; i < b.N; i++ {
			if _, err := prepareCommandFrameV2EncodingWithTrustOptions(env, true, true); err != nil {
				b.Fatalf("prepare: %v", err)
			}
		}
	})
}
