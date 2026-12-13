package mongogateway

import (
	"bytes"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestRawBSONMutatorMinMaxSemanticsAndParity(t *testing.T) {
	t1 := bson.NewDateTimeFromTime(time.Unix(1700000000, 0).UTC())
	t2 := bson.NewDateTimeFromTime(time.Unix(1700001000, 0).UTC())
	ts1 := bson.Timestamp{T: 1700000000, I: 1}
	ts2 := bson.Timestamp{T: 1700000000, I: 2}
	ts3 := bson.Timestamp{T: 1700000001, I: 1}
	oid1 := bson.ObjectID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
	oid2 := bson.ObjectID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 13}
	dec1, _ := bson.ParseDecimal128("10.5")
	dec2, _ := bson.ParseDecimal128("20.5")

	cases := []struct {
		name         string
		doc          bson.D
		update       bson.D
		wantChanged  bool
		wantFastPath bool
	}{
		{
			name:         "min_missing_inserts",
			doc:          bson.D{{Key: "_id", Value: int32(1)}},
			update:       bson.D{{Key: "$min", Value: bson.D{{Key: "low", Value: int64(50)}}}},
			wantChanged:  true,
			wantFastPath: true,
		},
		{
			name:         "min_smaller_replaces_same_shape",
			doc:          bson.D{{Key: "_id", Value: int32(1)}, {Key: "low", Value: int64(50)}},
			update:       bson.D{{Key: "$min", Value: bson.D{{Key: "low", Value: int64(10)}}}},
			wantChanged:  true,
			wantFastPath: true,
		},
		{
			name:         "min_larger_noop",
			doc:          bson.D{{Key: "_id", Value: int32(1)}, {Key: "low", Value: int64(10)}},
			update:       bson.D{{Key: "$min", Value: bson.D{{Key: "low", Value: int64(50)}}}},
			wantChanged:  false,
			wantFastPath: true,
		},
		{
			name:         "min_cross_type_int32_int64_equal_noop",
			doc:          bson.D{{Key: "_id", Value: int32(1)}, {Key: "v", Value: int32(42)}},
			update:       bson.D{{Key: "$min", Value: bson.D{{Key: "v", Value: int64(42)}}}},
			wantChanged:  false,
			wantFastPath: true,
		},
		{
			name:         "min_cross_type_double_smaller_than_int64",
			doc:          bson.D{{Key: "_id", Value: int32(1)}, {Key: "v", Value: int64(42)}},
			update:       bson.D{{Key: "$min", Value: bson.D{{Key: "v", Value: float64(41.5)}}}},
			wantChanged:  true,
			wantFastPath: true,
		},
		{
			name:         "max_cross_type_int64_larger_than_double",
			doc:          bson.D{{Key: "_id", Value: int32(1)}, {Key: "v", Value: float64(41.5)}},
			update:       bson.D{{Key: "$max", Value: bson.D{{Key: "v", Value: int64(42)}}}},
			wantChanged:  true,
			wantFastPath: true,
		},
		{
			name:         "max_huge_int64_vs_double",
			doc:          bson.D{{Key: "_id", Value: int32(1)}, {Key: "v", Value: float64(1 << 53)}},
			update:       bson.D{{Key: "$max", Value: bson.D{{Key: "v", Value: int64((1 << 53) + 1)}}}},
			wantChanged:  true,
			wantFastPath: true,
		},
		{
			name:         "max_string_replaces",
			doc:          bson.D{{Key: "_id", Value: int32(1)}, {Key: "s", Value: "alpha"}},
			update:       bson.D{{Key: "$max", Value: bson.D{{Key: "s", Value: "beta"}}}},
			wantChanged:  true,
			wantFastPath: true,
		},
		{
			name:         "min_string_noop",
			doc:          bson.D{{Key: "_id", Value: int32(1)}, {Key: "s", Value: "alpha"}},
			update:       bson.D{{Key: "$min", Value: bson.D{{Key: "s", Value: "beta"}}}},
			wantChanged:  false,
			wantFastPath: true,
		},
		{
			name:         "min_datetime_replaces",
			doc:          bson.D{{Key: "_id", Value: int32(1)}, {Key: "dt", Value: t2}},
			update:       bson.D{{Key: "$min", Value: bson.D{{Key: "dt", Value: t1}}}},
			wantChanged:  true,
			wantFastPath: true,
		},
		{
			name:         "max_timestamp_ordinal_replaces",
			doc:          bson.D{{Key: "_id", Value: int32(1)}, {Key: "ts", Value: ts1}},
			update:       bson.D{{Key: "$max", Value: bson.D{{Key: "ts", Value: ts2}}}},
			wantChanged:  true,
			wantFastPath: true,
		},
		{
			name:         "max_timestamp_seconds_replaces",
			doc:          bson.D{{Key: "_id", Value: int32(1)}, {Key: "ts", Value: ts2}},
			update:       bson.D{{Key: "$max", Value: bson.D{{Key: "ts", Value: ts3}}}},
			wantChanged:  true,
			wantFastPath: true,
		},
		{
			name:         "max_objectid_replaces",
			doc:          bson.D{{Key: "_id", Value: int32(1)}, {Key: "oid", Value: oid1}},
			update:       bson.D{{Key: "$max", Value: bson.D{{Key: "oid", Value: oid2}}}},
			wantChanged:  true,
			wantFastPath: true,
		},
		{
			name:         "min_cross_type_int_lt_string",
			doc:          bson.D{{Key: "_id", Value: int32(1)}, {Key: "v", Value: "hello"}},
			update:       bson.D{{Key: "$min", Value: bson.D{{Key: "v", Value: int64(5)}}}},
			wantChanged:  true,
			wantFastPath: true,
		},
		{
			name:         "exotic_decimal128_operand_falls_back",
			doc:          bson.D{{Key: "_id", Value: int32(1)}, {Key: "v", Value: dec2}},
			update:       bson.D{{Key: "$min", Value: bson.D{{Key: "v", Value: dec1}}}},
			wantChanged:  true,
			wantFastPath: false,
		},
		{
			name:         "exotic_existing_embedded_doc_falls_back",
			doc:          bson.D{{Key: "_id", Value: int32(1)}, {Key: "v", Value: bson.D{{Key: "a", Value: int32(1)}}}},
			update:       bson.D{{Key: "$min", Value: bson.D{{Key: "v", Value: int64(5)}}}},
			wantChanged:  true,
			wantFastPath: false,
		},
		{
			name:         "exotic_existing_nan_falls_back",
			doc:          bson.D{{Key: "_id", Value: int32(1)}, {Key: "v", Value: math.NaN()}},
			update:       bson.D{{Key: "$max", Value: bson.D{{Key: "v", Value: float64(5)}}}},
			wantChanged:  true,
			wantFastPath: false,
		},
		{
			name: "combined_min_max_unset_inc_set",
			doc: bson.D{
				{Key: "_id", Value: int32(1)},
				{Key: "low", Value: int64(20)},
				{Key: "high", Value: int64(80)},
				{Key: "drop", Value: "gone"},
				{Key: "cnt", Value: int64(3)},
			},
			update: bson.D{
				{Key: "$min", Value: bson.D{{Key: "low", Value: int64(30)}}},  // noop
				{Key: "$max", Value: bson.D{{Key: "high", Value: int64(90)}}}, // replace
				{Key: "$unset", Value: bson.D{{Key: "drop", Value: ""}, {Key: "missing", Value: ""}}},
				{Key: "$inc", Value: bson.D{{Key: "cnt", Value: int64(2)}}},
				{Key: "$set", Value: bson.D{{Key: "added", Value: "yes"}}},
			},
			wantChanged:  true,
			wantFastPath: true,
		},
		{
			name:         "unset_missing_only_noop",
			doc:          bson.D{{Key: "_id", Value: int32(1)}, {Key: "keep", Value: int32(7)}},
			update:       bson.D{{Key: "$unset", Value: bson.D{{Key: "nope", Value: ""}}}},
			wantChanged:  false,
			wantFastPath: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stored := mustDocument(t, tc.doc)
			uDoc := mustDocument(t, tc.update)
			item, err := parseMongoUpdateFieldsInto(0, mustDocument(t, bson.D{{Key: "_id", Value: int32(1)}}), uDoc, false, false, nil, nil)
			if err != nil {
				t.Fatalf("parseMongoUpdateFieldsInto: %v", err)
			}
			wantDoc, wantChanged, wantErr := applyMongoMutationWithOptions(stored, item.mutation, false)
			if wantErr != nil {
				t.Fatalf("generic applyMongoMutationWithOptions: %v", wantErr)
			}
			if wantChanged != tc.wantChanged {
				t.Fatalf("generic changed=%v want %v", wantChanged, tc.wantChanged)
			}

			plan, ok := buildRawBSONSetIncPlan(item)
			if !tc.wantFastPath {
				if ok {
					_, _, fallback, err := applyRawBSONSetInc(stored, &plan)
					if err != nil {
						t.Fatalf("applyRawBSONSetInc err: %v", err)
					}
					if !fallback {
						t.Fatalf("expected fallback=true for %s", tc.name)
					}
				}
				return
			}
			if !ok {
				t.Fatalf("buildRawBSONSetIncPlan returned ok=false for %s", tc.name)
			}
			gotDoc, gotChanged, fallback, err := applyRawBSONSetInc(stored, &plan)
			if err != nil {
				t.Fatalf("applyRawBSONSetInc: %v", err)
			}
			if fallback {
				t.Fatalf("unexpected fallback=true for %s", tc.name)
			}
			if gotChanged != wantChanged {
				t.Fatalf("changed=%v want %v", gotChanged, wantChanged)
			}
			if gotChanged {
				if err := bson.Raw(gotDoc).Validate(); err != nil {
					t.Fatalf("invalid output BSON: %v", err)
				}
				if !bytes.Equal(gotDoc, wantDoc) {
					t.Fatalf("output BSON mismatch:\n got=%s\nwant=%s", bson.Raw(gotDoc).String(), bson.Raw(wantDoc).String())
				}
			}
		})
	}
}

func TestRawBSONMutatorCurrentDateAndUnsetViaServer(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "ext_ops"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: int32(1)}, {Key: "low", Value: int64(100)}, {Key: "high", Value: int64(10)}, {Key: "dropMe", Value: "bye"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	// 1. $currentDate (bool true -> DateTime, $type: "date" -> DateTime, $type: "timestamp" -> Timestamp) + $min + $max + $unset
	beforeSec := uint32(time.Now().Unix())
	resp := serveCommand(t, server, 2, bson.D{
		{Key: "update", Value: "ext_ops"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: int32(1)}}},
			{Key: "u", Value: bson.D{
				{Key: "$min", Value: bson.D{{Key: "low", Value: int64(50)}}},
				{Key: "$max", Value: bson.D{{Key: "high", Value: int64(200)}}},
				{Key: "$currentDate", Value: bson.D{
					{Key: "dBool", Value: true},
					{Key: "dDate", Value: bson.D{{Key: "$type", Value: "date"}}},
					{Key: "dTs", Value: bson.D{{Key: "$type", Value: "timestamp"}}},
				}},
				{Key: "$unset", Value: bson.D{{Key: "dropMe", Value: ""}}},
			}},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	if nMod := bson.Raw(resp).Lookup("nModified").Int32(); nMod != 1 {
		t.Fatalf("nModified=%d want 1", nMod)
	}
	afterSec := uint32(time.Now().Unix()) + 1

	doc := findOneByID(t, server, "ext_ops", int32(1))
	if got := doc.Lookup("low").Int64(); got != 50 {
		t.Fatalf("low=%d want 50", got)
	}
	if got := doc.Lookup("high").Int64(); got != 200 {
		t.Fatalf("high=%d want 200", got)
	}
	if !doc.Lookup("dropMe").IsZero() {
		t.Fatalf("dropMe should be unset, got %v", doc.Lookup("dropMe"))
	}
	dBool := doc.Lookup("dBool")
	dDate := doc.Lookup("dDate")
	dTs := doc.Lookup("dTs")
	if dBool.Type != bson.TypeDateTime || dDate.Type != bson.TypeDateTime {
		t.Fatalf("expected DateTime types, got dBool=%s dDate=%s", dBool.Type, dDate.Type)
	}
	if dBool.DateTime() != dDate.DateTime() {
		t.Fatalf("expected same timestamp across $currentDate fields: %d vs %d", dBool.DateTime(), dDate.DateTime())
	}
	if dTs.Type != bson.TypeTimestamp {
		t.Fatalf("expected Timestamp type, got %s", dTs.Type)
	}
	tsT, tsI, ok := dTs.TimestampOK()
	if !ok || tsI != 1 || tsT < beforeSec || tsT > afterSec {
		t.Fatalf("unexpected Timestamp T=%d I=%d (window [%d,%d])", tsT, tsI, beforeSec, afterSec)
	}

	// 2. Second update: same-shape $min/$max no-op + $unset missing -> nModified=0
	resp2 := serveCommand(t, server, 3, bson.D{
		{Key: "update", Value: "ext_ops"},
		{Key: "updates", Value: bson.A{bson.D{
			{Key: "q", Value: bson.D{{Key: "_id", Value: int32(1)}}},
			{Key: "u", Value: bson.D{
				{Key: "$min", Value: bson.D{{Key: "low", Value: int64(99)}}},
				{Key: "$max", Value: bson.D{{Key: "high", Value: int64(150)}}},
				{Key: "$unset", Value: bson.D{{Key: "dropMe", Value: ""}}},
			}},
		}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp2)
	if nMod := bson.Raw(resp2).Lookup("nModified").Int32(); nMod != 0 {
		t.Fatalf("noop nModified=%d want 0", nMod)
	}
}

func TestFindAndModifyFastPathAndMarshalParity(t *testing.T) {
	// Verify fast-marshal byte length and semantic parity against generic marshal.
	sampleDoc := mustDocument(t, bson.D{{Key: "_id", Value: int32(42)}, {Key: "counter", Value: int64(7)}})
	idVal := bson.Raw(sampleDoc).Lookup("_id")
	for _, tc := range []struct {
		name            string
		val             wire.Document
		updatedExisting bool
		upserted        bool
		id              bson.RawValue
	}{
		{"nil_miss", nil, false, false, bson.RawValue{}},
		{"existing_after", sampleDoc, true, false, bson.RawValue{}},
		{"upsert_before_nil", nil, false, true, idVal},
		{"upsert_after_doc", sampleDoc, false, true, idVal},
	} {
		t.Run("marshal_"+tc.name, func(t *testing.T) {
			fast, err := marshalFindAndModifyResponseFast(tc.val, tc.updatedExisting, tc.upserted, tc.id)
			if err != nil {
				t.Fatalf("marshalFindAndModifyResponseFast: %v", err)
			}
			if gotLen, wantLen := len(fast), findAndModifyResponseFastLen(tc.val, tc.upserted, tc.id); gotLen != wantLen {
				t.Fatalf("fastLen=%d actual=%d", wantLen, gotLen)
			}
			// Compare with generic marshalDocument output.
			var output any
			if tc.val != nil {
				output = tc.val
			}
			last := bson.D{{Key: "n", Value: int32(0)}, {Key: "updatedExisting", Value: tc.updatedExisting}}
			if tc.updatedExisting || tc.upserted {
				last[0].Value = int32(1)
			}
			if tc.upserted {
				last = append(last, bson.E{Key: "upserted", Value: tc.id})
			}
			generic, err := marshalDocument(bson.D{{Key: "lastErrorObject", Value: last}, {Key: "value", Value: output}, {Key: "ok", Value: 1.0}})
			if err != nil {
				t.Fatalf("generic marshalDocument: %v", err)
			}
			if !bytes.Equal(fast, generic) {
				t.Fatalf("fast vs generic mismatch:\n fast=%s\ngeneric=%s", bson.Raw(fast).String(), bson.Raw(generic).String())
			}
		})
	}

	server := newMongoCompatibilityMatrixServer(t)
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "fam"},
		{Key: "documents", Value: bson.A{
			bson.D{{Key: "_id", Value: int32(1)}, {Key: "counter", Value: int64(10)}, {Key: "note", Value: "hi"}},
		}},
		{Key: "$db", Value: "app"},
	}))

	// new: true ($inc)
	r1 := serveCommand(t, server, 2, bson.D{
		{Key: "findAndModify", Value: "fam"},
		{Key: "query", Value: bson.D{{Key: "_id", Value: int32(1)}}},
		{Key: "update", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(5)}}}}},
		{Key: "new", Value: true},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, r1)
	if got := bson.Raw(r1).Lookup("value", "counter").Int64(); got != 15 {
		t.Fatalf("new=true counter=%d want 15", got)
	}

	// new: false ($inc) returns before image (15) while storing 20
	r2 := serveCommand(t, server, 3, bson.D{
		{Key: "findAndModify", Value: "fam"},
		{Key: "query", Value: bson.D{{Key: "_id", Value: int32(1)}}},
		{Key: "update", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(5)}}}}},
		{Key: "new", Value: false},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, r2)
	if got := bson.Raw(r2).Lookup("value", "counter").Int64(); got != 15 {
		t.Fatalf("new=false before counter=%d want 15", got)
	}

	// new: true with no-op $min still returns current document (20)
	r3 := serveCommand(t, server, 4, bson.D{
		{Key: "findAndModify", Value: "fam"},
		{Key: "query", Value: bson.D{{Key: "_id", Value: int32(1)}}},
		{Key: "update", Value: bson.D{{Key: "$min", Value: bson.D{{Key: "counter", Value: int64(100)}}}}},
		{Key: "new", Value: true},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, r3)
	if got := bson.Raw(r3).Lookup("value", "counter").Int64(); got != 20 {
		t.Fatalf("noop new=true counter=%d want 20", got)
	}

	// Projection (fields)
	r4 := serveCommand(t, server, 5, bson.D{
		{Key: "findAndModify", Value: "fam"},
		{Key: "query", Value: bson.D{{Key: "_id", Value: int32(1)}}},
		{Key: "update", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(1)}}}}},
		{Key: "fields", Value: bson.D{{Key: "counter", Value: int32(1)}}},
		{Key: "new", Value: true},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, r4)
	val4 := bson.Raw(r4).Lookup("value").Document()
	if got := val4.Lookup("counter").Int64(); got != 21 {
		t.Fatalf("projected counter=%d want 21", got)
	}
	if !val4.Lookup("note").IsZero() {
		t.Fatalf("projected note should be omitted")
	}

	// Upsert with new: true
	r5 := serveCommand(t, server, 6, bson.D{
		{Key: "findAndModify", Value: "fam"},
		{Key: "query", Value: bson.D{{Key: "_id", Value: int32(99)}}},
		{Key: "update", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(3)}}}}},
		{Key: "upsert", Value: true},
		{Key: "new", Value: true},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, r5)
	if got := bson.Raw(r5).Lookup("value", "counter").Int64(); got != 3 {
		t.Fatalf("upsert new=true counter=%d want 3", got)
	}
	if got := bson.Raw(r5).Lookup("lastErrorObject", "upserted").Int32(); got != 99 {
		t.Fatalf("upserted=%d want 99", got)
	}

	// Error case: $inc on non-numeric field
	rErr := serveCommand(t, server, 7, bson.D{
		{Key: "findAndModify", Value: "fam"},
		{Key: "query", Value: bson.D{{Key: "_id", Value: int32(1)}}},
		{Key: "update", Value: bson.D{{Key: "$inc", Value: bson.D{{Key: "note", Value: int64(1)}}}}},
		{Key: "new", Value: true},
		{Key: "$db", Value: "app"},
	})
	if okVal, ok := bson.Raw(rErr).Lookup("ok").DoubleOK(); ok && okVal == 1.0 {
		t.Fatalf("expected error for $inc on string field, got ok=1")
	}
}

func TestCoalescedRawBSONMutatorConcurrentInc(t *testing.T) {
	server := newMongoCompatibilityMatrixServer(t)
	const nDocs = 16
	docs := make(bson.A, nDocs)
	for i := 0; i < nDocs; i++ {
		docs[i] = bson.D{{Key: "_id", Value: int32(i)}, {Key: "counter", Value: int64(0)}}
	}
	assertOK(t, serveCommand(t, server, 1, bson.D{
		{Key: "insert", Value: "conc_inc"},
		{Key: "documents", Value: docs},
		{Key: "$db", Value: "app"},
	}))

	const workers = 8
	const iters = 25
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		w := w
		go func() {
			defer wg.Done()
			for i := 0; i < iters; i++ {
				docID := int32((w + i) % nDocs)
				resp := serveCommand(t, server, int32(100+w*1000+i), bson.D{
					{Key: "update", Value: "conc_inc"},
					{Key: "updates", Value: bson.A{bson.D{
						{Key: "q", Value: bson.D{{Key: "_id", Value: docID}}},
						{Key: "u", Value: bson.D{
							{Key: "$inc", Value: bson.D{{Key: "counter", Value: int64(1)}}},
							{Key: "$currentDate", Value: bson.D{{Key: "ts", Value: true}}},
						}},
					}}},
					{Key: "$db", Value: "app"},
				})
				assertOK(t, resp)
			}
		}()
	}
	wg.Wait()

	var total int64
	for i := 0; i < nDocs; i++ {
		doc := findOneByID(t, server, "conc_inc", int32(i))
		total += doc.Lookup("counter").Int64()
	}
	if total != workers*iters {
		t.Fatalf("total counter=%d want %d", total, workers*iters)
	}
}

func findOneByID(t *testing.T, server *Server, coll string, id int32) bson.Raw {
	t.Helper()
	resp := serveCommand(t, server, 99999, bson.D{
		{Key: "find", Value: coll},
		{Key: "filter", Value: bson.D{{Key: "_id", Value: id}}},
		{Key: "$db", Value: "app"},
	})
	assertOK(t, resp)
	batch := bson.Raw(resp).Lookup("cursor", "firstBatch").Array()
	vals, err := batch.Values()
	if err != nil || len(vals) != 1 {
		t.Fatalf("findOneByID(%d): len=%d err=%v", id, len(vals), err)
	}
	return vals[0].Document()
}
