package collections

import (
	"fmt"
	"sync"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestCollectionMetaConcurrentReadAndUpdateRace(t *testing.T) {
	for _, format := range []DocumentFormat{
		DocumentFormatJSON,
		DocumentFormatBSON,
		DocumentFormatTemplateV1,
	} {
		t.Run(string(format), func(t *testing.T) {
			dir := t.TempDir()
			d, err := backenddb.Open(backenddb.Options{Dir: dir})
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			mgr := NewCollectionManager(d)
			if _, err := mgr.CreateCollection(&CollectionMeta{
				Name: "users",
				Options: CollectionOptions{
					DocumentFormat: format,
				},
				Indexes: []IndexDefinition{
					{Name: "city", Field: "city", ValueType: IndexValueString},
				},
			}); err != nil {
				_ = d.Close()
				t.Fatalf("create collection: %v", err)
			}
			col, err := mgr.OpenCollection("users")
			if err != nil {
				_ = mgr.Close()
				_ = d.Close()
				t.Fatalf("open collection: %v", err)
			}

			encodeDoc := func(id string, city string, version int) []byte {
				switch format {
				case DocumentFormatBSON:
					raw, err := bson.Marshal(bson.D{
						{Key: "_id", Value: id},
						{Key: "city", Value: city},
						{Key: "version", Value: version},
					})
					if err != nil {
						t.Fatalf("marshal bson doc: %v", err)
					}
					return raw
				case DocumentFormatTemplateV1:
					var encoder TemplateV1Encoder
					raw, err := encoder.EncodeDocument([]string{"_id", "city", "version"}, []any{id, city, version})
					if err != nil {
						t.Fatalf("encode template-v1 doc: %v", err)
					}
					return raw
				default:
					return []byte(fmt.Sprintf(`{"_id":%q,"city":%q,"version":%d}`, id, city, version))
				}
			}

			const docCount = 8
			for i := 0; i < docCount; i++ {
				id := fmt.Sprintf("u%02d", i)
				if _, err := col.Insert([]byte(id), encodeDoc(id, "alpha", 0)); err != nil {
					_ = mgr.Close()
					_ = d.Close()
					t.Fatalf("insert %s: %v", id, err)
				}
			}

			const iterations = 64
			start := make(chan struct{})
			errCh := make(chan error, 8)
			var wg sync.WaitGroup

			// Concurrent writers trigger updateBatchOnce -> collection metadata update.
			for w := 0; w < 2; w++ {
				writerID := w
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					for i := 0; i < iterations; i++ {
						id := fmt.Sprintf("u%02d", (writerID*4+i)%docCount)
						city := fmt.Sprintf("city-%d-%d", writerID, i%4)
						updated := encodeDoc(id, city, i+1)
						_, _, err := col.Update([]byte(id), func(_ []byte) ([]byte, bool, error) {
							return updated, true, nil
						})
						if err != nil {
							errCh <- fmt.Errorf("update %s: %w", id, err)
							return
						}
					}
				}()
			}

			// Concurrent readers exercise NewStoredDocumentJSONMaterializer and other
			// metadata accessors while writers update the same Collection handle.
			for r := 0; r < 2; r++ {
				readerID := r
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					var buf []byte
					for i := 0; i < iterations; i++ {
						mat, err := col.NewStoredDocumentJSONMaterializer()
						if err != nil {
							errCh <- fmt.Errorf("new materializer: %w", err)
							return
						}
						id := fmt.Sprintf("u%02d", (readerID*4+i)%docCount)
						raw, gotFormat, found, err := col.GetIntoWithFormat([]byte(id), buf[:0])
						if err != nil {
							_ = mat.Close()
							errCh <- fmt.Errorf("get %s: %w", id, err)
							return
						}
						buf = raw
						if !found {
							_ = mat.Close()
							errCh <- fmt.Errorf("document %s missing", id)
							return
						}
						if normalizedDocumentFormat(gotFormat) != format {
							_ = mat.Close()
							errCh <- fmt.Errorf("format=%q want %q", gotFormat, format)
							return
						}
						if _, err := mat.StoredDocumentJSON(raw); err != nil {
							_ = mat.Close()
							errCh <- fmt.Errorf("materialize %s: %w", id, err)
							return
						}
						if err := mat.Close(); err != nil {
							errCh <- fmt.Errorf("close materializer: %w", err)
							return
						}
						if gotName := col.Name(); gotName != "users" {
							errCh <- fmt.Errorf("name=%q want users", gotName)
							return
						}
						if gotMeta := col.Meta(); normalizedDocumentFormat(gotMeta.Options.DocumentFormat) != format {
							errCh <- fmt.Errorf("meta format=%q want %q", gotMeta.Options.DocumentFormat, format)
							return
						}
						if gotView := col.MetaView(); normalizedDocumentFormat(gotView.Options.DocumentFormat) != format {
							errCh <- fmt.Errorf("metaView format=%q want %q", gotView.Options.DocumentFormat, format)
							return
						}
						var withFormat DocumentFormat
						col.WithMetaView(func(meta *CollectionMeta) {
							if meta != nil {
								withFormat = normalizedDocumentFormat(meta.Options.DocumentFormat)
							}
						})
						if withFormat != format {
							errCh <- fmt.Errorf("withMetaView format=%q want %q", withFormat, format)
							return
						}
					}
				}()
			}

			close(start)
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Errorf("concurrent op failed: %v", err)
			}

			if err := mgr.FlushAll(); err != nil {
				t.Fatalf("flush all: %v", err)
			}
			if err := mgr.Close(); err != nil {
				t.Fatalf("close manager: %v", err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("close db: %v", err)
			}

			reopened, err := backenddb.Open(backenddb.Options{Dir: dir})
			if err != nil {
				t.Fatalf("reopen db: %v", err)
			}
			defer func() {
				if err := reopened.Close(); err != nil {
					t.Errorf("close reopened db: %v", err)
				}
			}()
			reopenedMgr := NewCollectionManager(reopened)
			defer func() {
				if err := reopenedMgr.Close(); err != nil {
					t.Errorf("close reopened manager: %v", err)
				}
			}()
			reopenedCol, err := reopenedMgr.OpenCollection("users")
			if err != nil {
				t.Fatalf("reopen collection: %v", err)
			}
			mat, err := reopenedCol.NewStoredDocumentJSONMaterializer()
			if err != nil {
				t.Fatalf("reopened materializer: %v", err)
			}
			defer func() {
				if err := mat.Close(); err != nil {
					t.Errorf("close reopened materializer: %v", err)
				}
			}()
			for i := 0; i < docCount; i++ {
				id := fmt.Sprintf("u%02d", i)
				raw, gotFormat, found, err := reopenedCol.GetIntoWithFormat([]byte(id), nil)
				if err != nil || !found || normalizedDocumentFormat(gotFormat) != format {
					t.Fatalf("reopen get %s: found=%v format=%q err=%v", id, found, gotFormat, err)
				}
				if _, err := mat.StoredDocumentJSON(raw); err != nil {
					t.Fatalf("reopen materialize %s: %v", id, err)
				}
			}
		})
	}
}

func TestCollectionMetaZeroAllocSteadyState(t *testing.T) {
	var nilCol *Collection
	zeroCol := new(Collection)
	for _, c := range []*Collection{nilCol, zeroCol} {
		if c.Name() != "" || c.MetaView().Name != "" || c.currentMeta().Name != "" {
			t.Fatal("empty collection returned non-empty metadata")
		}
		var seen *CollectionMeta
		c.WithMetaView(func(meta *CollectionMeta) {
			seen = meta
		})
		if c != nil && (seen == nil || seen.Name != "") {
			t.Fatalf("WithMetaView on empty collection saw %+v", seen)
		}
		if n := testing.AllocsPerRun(100, func() {
			_ = c.Name()
			_ = c.MetaView()
			_ = c.currentMeta()
			_ = c.loadMetaPtr()
			c.WithMetaView(func(meta *CollectionMeta) {
				_ = meta.Options.DocumentFormat
			})
		}); n != 0 {
			t.Fatalf("empty collection metadata reads allocated: %g", n)
		}
	}

	col := new(Collection)
	initial := CollectionMeta{
		Name: "users",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		},
		Indexes: []IndexDefinition{
			{Name: "city", Field: "city", ValueType: IndexValueString},
		},
	}
	col.setMeta(initial)
	if got := col.Name(); got != "users" {
		t.Fatalf("Name=%q want users", got)
	}
	if got := col.Meta(); got.Name != "users" || got.Options.DocumentFormat != DocumentFormatBSON || len(got.Indexes) != 1 {
		t.Fatalf("Meta=%+v", got)
	}

	if n := testing.AllocsPerRun(100, func() {
		col.setMeta(initial)
		col.setMetaPtr(&initial)
		_ = col.Name()
		_ = col.MetaView()
		_ = col.currentMeta()
		_ = col.loadMetaPtr()
		col.WithMetaView(func(meta *CollectionMeta) {
			_ = meta.Options.DocumentFormat
		})
	}); n != 0 {
		t.Fatalf("steady-state metadata read/set allocated: %g", n)
	}

	updated := initial
	updated.Indexes = []IndexDefinition{
		{Name: "city", Field: "city", ValueType: IndexValueString},
		{Name: "email", Field: "email", ValueType: IndexValueString},
	}
	col.setMeta(updated)
	if got := col.MetaView(); len(got.Indexes) != 2 || got.Indexes[1].Name != "email" {
		t.Fatalf("updated MetaView=%+v", got)
	}
	var observedIndexes int
	col.WithMetaView(func(meta *CollectionMeta) {
		observedIndexes = len(meta.Indexes)
	})
	if observedIndexes != 2 {
		t.Fatalf("updated WithMetaView indexes=%d want 2", observedIndexes)
	}
}

func TestCollectionMetaConcurrentSchemaStoreAndReadRace(t *testing.T) {
	d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir()})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Errorf("close db: %v", err)
		}
	}()
	mgr := NewCollectionManager(d)
	defer func() {
		if err := mgr.Close(); err != nil {
			t.Errorf("close manager: %v", err)
		}
	}()
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "users",
		Options: CollectionOptions{
			DocumentFormat: DocumentFormatBSON,
		},
	}); err != nil {
		t.Fatalf("create collection: %v", err)
	}
	col, err := mgr.OpenCollection("users")
	if err != nil {
		t.Fatalf("open collection: %v", err)
	}
	doc, err := bson.Marshal(bson.D{
		{Key: "_id", Value: "u1"},
		{Key: "city", Value: "hnl"},
	})
	if err != nil {
		t.Fatalf("marshal bson doc: %v", err)
	}
	if _, err := col.Insert([]byte("u1"), doc); err != nil {
		t.Fatalf("insert u1: %v", err)
	}

	const iterations = 16
	start := make(chan struct{})
	errCh := make(chan error, 8)
	var wg sync.WaitGroup

	// Writer alternates CreateIndex and DropIndex so c.meta.Store publishes
	// distinct CollectionMeta pointers concurrently with readers.
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < iterations; i++ {
			idxName := fmt.Sprintf("city_%d", i)
			if _, err := col.CreateIndex(IndexDefinition{
				Name:      idxName,
				Field:     "city",
				ValueType: IndexValueString,
			}); err != nil {
				errCh <- fmt.Errorf("create index %s: %w", idxName, err)
				return
			}
			if _, err := col.DropIndex(idxName); err != nil {
				errCh <- fmt.Errorf("drop index %s: %w", idxName, err)
				return
			}
		}
	}()

	for r := 0; r < 2; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			var buf []byte
			for i := 0; i < iterations*8; i++ {
				mat, err := col.NewStoredDocumentJSONMaterializer()
				if err != nil {
					errCh <- fmt.Errorf("new materializer: %w", err)
					return
				}
				raw, gotFormat, found, err := col.GetIntoWithFormat([]byte("u1"), buf[:0])
				if err != nil || !found || gotFormat != DocumentFormatBSON {
					_ = mat.Close()
					errCh <- fmt.Errorf("get u1: found=%v format=%q err=%v", found, gotFormat, err)
					return
				}
				buf = raw
				if _, err := mat.StoredDocumentJSON(raw); err != nil {
					_ = mat.Close()
					errCh <- fmt.Errorf("materialize u1: %w", err)
					return
				}
				if err := mat.Close(); err != nil {
					errCh <- fmt.Errorf("close materializer: %w", err)
					return
				}
				if gotName := col.Name(); gotName != "users" {
					errCh <- fmt.Errorf("name=%q want users", gotName)
					return
				}
				if gotMeta := col.Meta(); gotMeta.Options.DocumentFormat != DocumentFormatBSON {
					errCh <- fmt.Errorf("meta format=%q want bson", gotMeta.Options.DocumentFormat)
					return
				}
				if gotView := col.MetaView(); gotView.Options.DocumentFormat != DocumentFormatBSON {
					errCh <- fmt.Errorf("metaView format=%q want bson", gotView.Options.DocumentFormat)
					return
				}
				var withFormat DocumentFormat
				col.WithMetaView(func(meta *CollectionMeta) {
					if meta != nil {
						withFormat = meta.Options.DocumentFormat
					}
				})
				if withFormat != DocumentFormatBSON {
					errCh <- fmt.Errorf("withMetaView format=%q want bson", withFormat)
					return
				}
			}
		}()
	}

	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Errorf("concurrent schema op failed: %v", err)
	}
}
