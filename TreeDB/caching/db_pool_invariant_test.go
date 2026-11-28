package caching

import (
	"reflect"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/page"
)

func typeHasPointers(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Array:
		return typeHasPointers(t.Elem())
	case reflect.Struct:
		for i := 0; i < t.NumField(); i++ {
			if typeHasPointers(t.Field(i).Type) {
				return true
			}
		}
		return false
	case reflect.Ptr, reflect.Slice, reflect.Map, reflect.Interface, reflect.Chan, reflect.Func, reflect.String, reflect.UnsafePointer:
		return true
	default:
		return false
	}
}

func TestValuePtrHasNoPointerFieldsForNoClearPool(t *testing.T) {
	if typeHasPointers(reflect.TypeOf(page.ValuePtr{})) {
		t.Fatalf("page.ValuePtr now contains pointer-bearing fields; update pool reuse logic before using putValueLogPtrsNoClear")
	}
}

func TestPutValueLogRecordsNoClearClearsActivePrefix(t *testing.T) {
	records := make([]valuelog.Record, 2, 4)
	records[0].Value = []byte{1}
	records[1].Value = []byte{2}

	putValueLogRecordsNoClear(records)

	for i := range records {
		if records[i].Value != nil {
			t.Fatalf("expected active pooled record value cleared at index %d", i)
		}
	}
}
