package collections

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"
)

func TestTemplateV1EncoderFastPathByteForByteParity(t *testing.T) {
	// Verify both TD1D (<td1sSlottedMinFields) and TD1S (>=td1sSlottedMinFields)
	// fast learned scalar paths match the unlearned/general path byte-for-byte.
	for _, fieldCount := range []int{4, td1sSlottedMinFields, td1sSlottedMinFields + 3} {
		fields := make([]string, fieldCount)
		values := make([]any, fieldCount)
		for i := 0; i < fieldCount; i++ {
			// Deliberately unsorted input order to exercise cached permutation.
			fields[i] = fmt.Sprintf("f%02d", fieldCount-1-i)
			switch i % 8 {
			case 0:
				values[i] = fmt.Sprintf("val-%04d", i)
			case 1:
				values[i] = int(i - 5)
			case 2:
				values[i] = int64(1000000000 + i)
			case 3:
				values[i] = uint64(2000000000 + i)
			case 4:
				values[i] = float64(i) * 1.25
			case 5:
				values[i] = i%2 == 0
			case 6:
				values[i] = nil
			case 7:
				values[i] = []byte{byte(i), 0xAB, 0xCD}
			}
		}
		if fieldCount > 4 {
			values[0] = json.Number("12345.675")
		}

		// First encode with a fresh encoder to obtain the template hash.
		var state templateV1BuildState
		root, err := state.encodeFields(fields, values)
		if err != nil {
			t.Fatalf("fieldCount=%d encodeFields: %v", fieldCount, err)
		}
		hash := state.firstRecord.hash

		var refEnc TemplateV1Encoder
		refEnc.ids = map[[32]byte]uint64{hash: 42}
		want, ok, err := refEnc.encodeStoredDocumentWithLearnedTemplates(root, &state)
		if err != nil || !ok {
			t.Fatalf("fieldCount=%d ref encodeStoredDocumentWithLearnedTemplates: ok=%v err=%v", fieldCount, ok, err)
		}

		var fastEnc TemplateV1Encoder
		fastEnc.ids = map[[32]byte]uint64{hash: 42}
		// Call 1 populates cached field order/hash; Call 2 hits tryEncodeFlatLearnedDocument.
		got1, err := fastEnc.EncodeDocument(fields, values)
		if err != nil {
			t.Fatalf("fieldCount=%d EncodeDocument(1): %v", fieldCount, err)
		}
		got2, err := fastEnc.EncodeDocument(fields, values)
		if err != nil {
			t.Fatalf("fieldCount=%d EncodeDocument(2): %v", fieldCount, err)
		}
		if !bytes.Equal(got1, want) || !bytes.Equal(got2, want) {
			t.Fatalf("fieldCount=%d byte mismatch: got1=%x got2=%x want=%x", fieldCount, got1, got2, want)
		}

		// Non-scalar value must fall back cleanly without error.
		nestedVals := append([]any(nil), values...)
		nestedVals[0] = []any{"a", 1}
		if _, err := fastEnc.EncodeDocument(fields, nestedVals); err != nil {
			t.Fatalf("fieldCount=%d nested fallback: %v", fieldCount, err)
		}
	}
}

func BenchmarkTemplateV1EncoderEncodeDocumentLearned4Fields(b *testing.B) {
	fields := []string{"name", "email", "city", "pad"}
	values := []any{"user-00001234", "user-00001234@example.com", "city-12", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
	var state templateV1BuildState
	_, err := state.encodeFields(fields, values)
	if err != nil {
		b.Fatal(err)
	}
	var enc TemplateV1Encoder
	enc.ids = map[[32]byte]uint64{state.firstRecord.hash: 1}
	if _, err := enc.EncodeDocument(fields, values); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := enc.EncodeDocument(fields, values); err != nil {
			b.Fatal(err)
		}
	}
}

func TestPrepareTemplateV1AllStoredFastPathAndMixedFallback(t *testing.T) {
	fields := []string{"name", "email", "city", "pad"}
	values := []any{"alice", "alice@example.com", "hnl", "0123456789"}

	var enc TemplateV1Encoder
	rawHash, err := enc.EncodeDocument(fields, values)
	if err != nil {
		t.Fatalf("EncodeDocument(unlearned): %v", err)
	}
	mem := &templateV1MemoryResolver{}
	prep1, recs1, learned1, res1, err := prepareTemplateV1InsertDocumentsWithOptions([][]byte{rawHash}, mem, true, true, false, nil)
	if err != nil || len(prep1) != 1 || len(recs1) != 1 || len(learned1) != 1 {
		t.Fatalf("initial prepare: len=%d recs=%d learned=%d err=%v", len(prep1), len(recs1), len(learned1), err)
	}
	enc.ids = map[[32]byte]uint64{learned1[0].hash: learned1[0].id}
	storedDoc, err := enc.EncodeDocument(fields, values)
	if err != nil {
		t.Fatalf("EncodeDocument(learned): %v", err)
	}

	// All-stored large batch (> parallelTemplateV1PrepareMin) uses fused parallel fast path.
	const n = 2500
	allStored := make([][]byte, n)
	for i := range allStored {
		allStored[i] = storedDoc
	}
	prepAll, recsAll, learnedAll, _, err := prepareTemplateV1InsertDocumentsWithOptions(allStored, res1, true, true, false, nil)
	if err != nil || len(prepAll) != n || len(recsAll) != 0 || len(learnedAll) != 0 {
		t.Fatalf("allStored prepare: len=%d recs=%d learned=%d err=%v", len(prepAll), len(recsAll), len(learnedAll), err)
	}

	// Mixed TD1D + TD1H batch falls back cleanly to general conversion path.
	mixed := append([][]byte(nil), allStored...)
	mixed[n-1] = rawHash
	prepMixed, _, _, _, err := prepareTemplateV1InsertDocumentsWithOptions(mixed, res1, true, true, false, nil)
	if err != nil || len(prepMixed) != n {
		t.Fatalf("mixed prepare: len=%d err=%v", len(prepMixed), err)
	}
	if !bytes.Equal(prepMixed[n-1], storedDoc) {
		t.Fatalf("mixed last doc mismatch: got=%x want=%x", prepMixed[n-1], storedDoc)
	}

	// Corrupt TD1D in allStored batch must fail closed.
	bad := append([][]byte(nil), allStored...)
	bad[n/2] = []byte("TD1Dÿ")
	if _, _, _, _, err := prepareTemplateV1InsertDocumentsWithOptions(bad, res1, true, true, false, nil); err == nil {
		t.Fatalf("expected error on corrupt TD1D document")
	}
}
