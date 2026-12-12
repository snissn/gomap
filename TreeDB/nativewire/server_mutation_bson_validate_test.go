package nativewire

import (
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestValidateBSONDocumentsFastPathAndErrors(t *testing.T) {
	valid1, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "doc-1"},
		{Key: "age", Value: int64(42)},
		{Key: "active", Value: true},
		{Key: "tags", Value: bson.A{"a", "b"}},
		{Key: "profile", Value: bson.D{{Key: "rank", Value: int32(7)}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	validLegacy, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "doc-2"},
		{Key: "re", Value: bson.Regex{Pattern: "^abc", Options: "i"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := validateBSONDocuments([][]byte{valid1, validLegacy}); err != nil {
		t.Fatalf("validateBSONDocuments(valid): %v", err)
	}

	malformed := append([]byte(nil), valid1...)
	malformed[len(malformed)-1] = 0x7f // corrupt trailing NUL terminator
	err = validateBSONDocuments([][]byte{valid1, malformed})
	if err == nil || !strings.Contains(err.Error(), "index 1") {
		t.Fatalf("validateBSONDocuments(malformed) err=%v want index 1 invalid BSON error", err)
	}
}
