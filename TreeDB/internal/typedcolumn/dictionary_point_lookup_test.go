package typedcolumn

import (
	"testing"
)

func TestDictionaryValuesAtCodesDenseAndRaw(t *testing.T) {
	part := mustTransplantPart(t, 9901, transplantTestOptions([]SortKeyColumn{{Column: "id"}}), transplantTestBatch())

	t.Run("dense", func(t *testing.T) {
		image, err := BuildColumnPartImage(part, ColumnPartImageOptions{
			Dictionaries: map[string]map[string]int64{
				"kind_code": {"user": 0, "reply": 1, "system": 2},
			},
		})
		if err != nil {
			t.Fatalf("BuildColumnPartImage: %v", err)
		}
		sec := mustValidationSection(t, image, ColumnPartImageSectionDictionaries)
		if sec.Encoding != EncodingDictionaryDense {
			t.Fatalf("encoding=%s want %s", sec.Encoding, EncodingDictionaryDense)
		}
		got, err := image.DictionaryValuesAtCodes(map[string]int64{"kind_code": 1})
		if err != nil {
			t.Fatalf("DictionaryValuesAtCodes: %v", err)
		}
		if got["kind_code"] != "reply" {
			t.Fatalf("got=%q want %q", got["kind_code"], "reply")
		}
		if _, err := image.DictionaryValuesAtCodes(map[string]int64{"kind_code": 99}); err == nil {
			t.Fatal("expected out-of-range error")
		}
		if _, err := image.DictionaryValuesAtCodes(map[string]int64{"missing_col": 0}); err == nil {
			t.Fatal("expected missing-column error")
		}
		empty, err := image.DictionaryValuesAtCodes(nil)
		if err != nil || empty != nil {
			t.Fatalf("empty lookup got=%v err=%v", empty, err)
		}
	})

	t.Run("raw", func(t *testing.T) {
		image, err := BuildColumnPartImage(part, ColumnPartImageOptions{
			Dictionaries: map[string]map[string]int64{
				"kind_code": {"user": 0, "reply": 1, "system": 3},
			},
		})
		if err != nil {
			t.Fatalf("BuildColumnPartImage: %v", err)
		}
		sec := mustValidationSection(t, image, ColumnPartImageSectionDictionaries)
		if sec.Encoding != 0 {
			t.Fatalf("encoding=%s want 0 (raw)", sec.Encoding)
		}
		got, err := image.DictionaryValuesAtCodes(map[string]int64{"kind_code": 3})
		if err != nil {
			t.Fatalf("DictionaryValuesAtCodes: %v", err)
		}
		if got["kind_code"] != "system" {
			t.Fatalf("got=%q want %q", got["kind_code"], "system")
		}
		if _, err := image.DictionaryValuesAtCodes(map[string]int64{"kind_code": 2}); err == nil {
			t.Fatal("expected missing-code error")
		}
		if _, err := image.DictionaryValuesAtCodes(map[string]int64{"missing_col": 0}); err == nil {
			t.Fatal("expected missing-column error")
		}
	})
}
