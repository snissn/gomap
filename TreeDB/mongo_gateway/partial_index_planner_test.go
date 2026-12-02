package mongogateway

import (
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoFindSkipsPartialAndSparseIndexesInAutoPlanner(t *testing.T) {
	db, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()

	mgr := collections.NewCollectionManager(db)
	defer func() { _ = mgr.Close() }()

	_, err = mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "app.users",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		Indexes: []collections.IndexDefinition{
			{
				Name:      "city_active_partial",
				Field:     "city",
				ValueType: collections.IndexValueBSONOrderedV2,
				PartialFilter: &collections.IndexPartialFilter{
					Conditions: []collections.IndexPartialCondition{
						{Field: "active", Op: collections.IndexPartialOpEq, Value: true},
					},
				},
			},
			{
				Name:      "tag_sparse",
				Field:     "tag",
				ValueType: collections.IndexValueBSONOrderedV2,
				Sparse:    true,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("app.users")
	if err != nil {
		t.Fatal(err)
	}

	d1, _ := bson.Marshal(bson.D{{Key: "_id", Value: "u1"}, {Key: "city", Value: "hnl"}, {Key: "active", Value: true}})
	d2, _ := bson.Marshal(bson.D{{Key: "_id", Value: "u2"}, {Key: "city", Value: "hnl"}, {Key: "active", Value: false}})
	if _, err := col.InsertBatch([][]byte{[]byte("u1"), []byte("u2")}, [][]byte{d1, d2}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}

	server := NewServer()
	server.Collections = mgr
	server.DefaultCollectionOptions = collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON}

	resp := serveCommand(t, server, 9101, bson.D{
		{Key: "find", Value: "users"},
		{Key: "filter", Value: bson.D{{Key: "city", Value: "hnl"}}},
		{Key: "sort", Value: bson.D{{Key: "_id", Value: int32(1)}}},
		{Key: "$db", Value: "app"},
	})
	assertBatchIDs(t, cursorFirstBatch(t, resp), []string{"u1", "u2"})
}
