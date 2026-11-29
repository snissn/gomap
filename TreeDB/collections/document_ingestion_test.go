package collections

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/snissn/gomap/TreeDB/collections/chunking"
	"github.com/snissn/gomap/TreeDB/collections/embedding"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
)

// openIngestTestCollection opens a collection wired for full RAG ingestion
// coverage: scalar indexes over chunk kind and inherited tenant metadata, a
// lexical index over the chunked body field, and a declared cosine vector index
// over the "embedding" field.
func openIngestTestCollection(t testing.TB, dims int) (string, *backenddb.DB, *Collection) {
	t.Helper()
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = d.Close() })
	mgr := NewCollectionManager(d)
	// Close before TempDir cleanup: Windows cannot unlink files that are
	// still held by the database.
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "docs",
		Indexes: []IndexDefinition{
			{
				Name:      "by_kind",
				Field:     chunking.MetaFieldKind,
				ValueType: IndexValueString,
			},
			{
				Name:      "by_tenant",
				Field:     "meta.tenant",
				ValueType: IndexValueString,
			},
		},
		VectorIndexes: []VectorIndexDefinition{{
			Name:       "embedding",
			Field:      "embedding",
			Metric:     VectorMetricCosine,
			Dimensions: dims,
		}},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, _, err := col.CreateTextIndex(TextIndexDefinition{
		Name:           "lexical",
		Version:        TextIndexVersionV1,
		Fields:         []TextIndexField{{Field: "body"}},
		StorePositions: true,
	}); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}
	return dir, d, col
}

func openCommandWALIngestTestCollection(t testing.TB, dims int) (string, *backenddb.DB, *Collection) {
	t.Helper()
	dir := t.TempDir()
	setup, err := backenddb.Open(backenddb.Options{
		Dir: dir, Durability: backenddb.DurabilityWALOffRelaxed, DisableBackgroundPrune: true,
	})
	if err != nil {
		t.Fatalf("open setup db: %v", err)
	}
	mgr := NewCollectionManager(setup)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: "docs",
		Indexes: []IndexDefinition{{
			Name: "by_kind", Field: chunking.MetaFieldKind, ValueType: IndexValueString,
		}},
		VectorIndexes: []VectorIndexDefinition{{
			Name: "embedding", Field: "embedding", Metric: VectorMetricCosine, Dimensions: dims,
		}},
	}); err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection setup: %v", err)
	}
	if _, _, err := col.CreateTextIndex(TextIndexDefinition{
		Name: "lexical", Version: TextIndexVersionV1, Fields: []TextIndexField{{Field: "body"}}, StorePositions: true,
	}); err != nil {
		t.Fatalf("CreateTextIndex: %v", err)
	}
	if err := setup.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint setup: %v", err)
	}
	if err := setup.Close(); err != nil {
		t.Fatalf("Close setup: %v", err)
	}
	if err := saveCollectionCommandWALFormat(dir); err != nil {
		t.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("open command WAL db: %v", err)
	}
	if !d.CommandWALEnabled() {
		t.Fatal("command WAL fixture reopened without command WAL")
	}
	t.Cleanup(func() { _ = d.Close() })
	col, err = NewCollectionManager(d).OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection command WAL: %v", err)
	}
	return dir, d, col
}

func ingestTestCfg(dims int) IngestSourcesConfig {
	return IngestSourcesConfig{
		Chunking:        fixedWindowCfg(64, 8),
		Embedding:       embedding.Config{Provider: embedding.ProviderHashing, Dimensions: dims},
		VectorIndexName: "embedding",
	}
}

// ingestTestSource builds a source whose body repeats a per-source token often
// enough that every derived chunk contains it, letting lexical searches target
// exactly one source's children.
func ingestTestSource(id string, ordinal int) SourceDocument {
	token := fmt.Sprintf("tok%d", ordinal)
	body := strings.Repeat(token+" alpha beta gamma delta ", 40)
	fields := map[string]any{"body": body, "title": fmt.Sprintf("source-%d", ordinal)}
	return SourceDocument{ID: []byte(id), Fields: fields, Meta: map[string]any{"origin": "ingest-test"}}
}

func ingestTestSources(n int) []SourceDocument {
	sources := make([]SourceDocument, n)
	for i := range sources {
		sources[i] = ingestTestSource(fmt.Sprintf("src-%d", i), i)
	}
	return sources
}

func mustIngest(t *testing.T, col *Collection, sources []SourceDocument, cfg IngestSourcesConfig) IngestResult {
	t.Helper()
	res, err := col.IngestSources(context.Background(), sources, cfg)
	if err != nil {
		t.Fatalf("IngestSources: %v", err)
	}
	return res
}

// liveChildIDSet returns the union of live chunk children across parents.
func liveChildIDSet(t *testing.T, col *Collection, parents []string) map[string]struct{} {
	t.Helper()
	set := make(map[string]struct{})
	for _, p := range parents {
		children, err := col.ChunkChildren([]byte(p))
		if err != nil {
			t.Fatalf("ChunkChildren(%q): %v", p, err)
		}
		for _, id := range children {
			set[string(id)] = struct{}{}
		}
	}
	return set
}

// assertIndexParity proves text, vector, and scalar indexes resolve exactly the
// live child set: no stale rows, no gaps, no ghosts.
func assertIndexParity(t *testing.T, col *Collection, parents []string) {
	t.Helper()
	live := liveChildIDSet(t, col, parents)

	// Scalar parity: the by_kind range enumerates exactly the live children.
	got, truncated, err := col.FindByIndexRange("by_kind", IndexRangeOptions{
		Lower: IndexRangeBound{Value: chunking.KindChunk, Inclusive: true},
		Upper: IndexRangeBound{Value: chunking.KindChunk, Inclusive: true},
		Limit: 1 << 20,
	})
	if err != nil {
		t.Fatalf("FindByIndexRange: %v", err)
	}
	if truncated {
		t.Fatal("FindByIndexRange truncated; test scale exceeded limit")
	}
	gotSet := make(map[string]struct{}, len(got))
	for _, id := range got {
		gotSet[string(id)] = struct{}{}
	}
	if len(gotSet) != len(got) {
		t.Fatalf("scalar range returned duplicates: %d ids, %d unique", len(got), len(gotSet))
	}
	if !stringSetsEqual(gotSet, live) {
		t.Fatalf("scalar index mismatch: got %d children, want %d live children\ngot=%v\nwant=%v",
			len(gotSet), len(live), sortedKeys(gotSet), sortedKeys(live))
	}

	// Lexical parity: every source's token resolves exactly that source's
	// live children, and no query ever surfaces a dead row.
	for _, p := range parents {
		var token string
		if _, err := fmt.Sscanf(p, "src-%s", &token); err != nil {
			token = p
		}
		resp, err := col.SearchText(TextSearchOptions{IndexName: "lexical", Query: token, TopK: len(live) + 16})
		if err != nil {
			t.Fatalf("SearchText(%q): %v", token, err)
		}
		wantParentPrefix := strings.Replace(token, "tok", "", 1)
		for _, r := range resp.Results {
			id := string(r.DocumentID)
			if _, ok := live[id]; !ok {
				t.Fatalf("text search surfaced non-live row %q", id)
			}
			if !strings.HasPrefix(strings.TrimSuffix(strings.TrimPrefix(id, "src"), ""), wantParentPrefix) {
				// Cross-check membership instead of parsing: the child must
				// belong to the queried parent.
				childBelongs := false
				children, _ := col.ChunkChildren([]byte(p))
				for _, cid := range children {
					if string(cid) == id {
						childBelongs = true
						break
					}
				}
				if !childBelongs {
					t.Fatalf("text query for parent %q returned foreign child %q", p, id)
				}
			}
		}
	}

	// Vector parity: querying with any live child's stored embedding must
	// return that child as the exact zero-distance top hit, and every result
	// must be a live child.
	for id := range firstN(live, 3) {
		raw, err := col.Get([]byte(id))
		if err != nil || len(raw) == 0 {
			t.Fatalf("Get(%q)=%d,%v", id, len(raw), err)
		}
		var doc struct {
			Embedding []float32 `json:"embedding"`
		}
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatalf("unmarshal %q: %v", id, err)
		}
		if len(doc.Embedding) == 0 {
			t.Fatalf("live child %q has no embedding field", id)
		}
		results, err := col.SearchVectorsExact(doc.Embedding, VectorSearchOptions{
			Field:  "embedding",
			Metric: VectorMetricCosine,
			TopK:   len(live),
		})
		if err != nil {
			t.Fatalf("SearchVectorsExact: %v", err)
		}
		if len(results) == 0 {
			t.Fatalf("vector self-query for %q returned no results", id)
		}
		foundSelf := false
		for _, r := range results {
			if string(r.DocumentID) == id && math.Abs(float64(r.Distance)) <= 1e-6 {
				foundSelf = true
			}
			if _, ok := live[string(r.DocumentID)]; !ok {
				t.Fatalf("vector search surfaced non-live row %q", r.DocumentID)
			}
		}
		if !foundSelf {
			t.Fatalf("vector self-query for %q did not return a zero-distance self hit", id)
		}
	}
}

func stringSetsEqual(a, b map[string]struct{}) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if _, ok := b[k]; !ok {
			return false
		}
	}
	return true
}

func sortedKeys(set map[string]struct{}) []string {
	keys := make([]string, 0, len(set))
	for k := range set {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func firstN(set map[string]struct{}, n int) map[string]struct{} {
	out := make(map[string]struct{}, n)
	for k := range set {
		if len(out) == n {
			break
		}
		out[k] = struct{}{}
	}
	return out
}

// TestIngestSourcesHappyPathAndIndexParity ingests multiple sources through
// the composed pipeline and proves text/scalar/vector indexes resolve exactly
// the live child set.
func TestIngestSourcesHappyPathAndIndexParity(t *testing.T) {
	_, _, col := openIngestTestCollection(t, 256)
	sources := ingestTestSources(4)
	res := mustIngest(t, col, sources, ingestTestCfg(256))
	if len(res.Ingested) != len(sources) {
		t.Fatalf("res.Ingested=%d want %d", len(res.Ingested), len(sources))
	}
	parents := make([]string, len(sources))
	for i, s := range sources {
		parents[i] = string(s.ID)
		if res.Ingested[i].ID == nil || string(res.Ingested[i].ID) != parents[i] {
			t.Fatalf("outcome %d ID=%q want %q", i, res.Ingested[i].ID, parents[i])
		}
		if len(res.Ingested[i].ChildIDs) == 0 {
			t.Fatalf("source %q produced no children", parents[i])
		}
	}
	assertIndexParity(t, col, parents)
}

func TestIngestedMetadataMultiFieldANDComposesWithParentCollapse4292(t *testing.T) {
	_, _, col := openIngestTestCollection(t, 256)
	sources := []SourceDocument{
		ingestTestSource("tenant-alpha", 0),
		ingestTestSource("tenant-beta", 1),
	}
	sources[0].Meta["tenant"] = "alpha"
	sources[1].Meta["tenant"] = "beta"
	mustIngest(t, col, sources, ingestTestCfg(256))

	response, err := col.SearchHybrid(HybridSearchOptions{
		TopK:               3,
		MaxChunksPerParent: 1,
		Text:               &HybridTextQuery{IndexName: "lexical", Query: "tok0", CandidateLimit: 64},
		ScalarFilter: &HybridScalarFilter{And: []HybridScalarFilter{
			{IndexName: "by_tenant", Value: "alpha"},
			{IndexName: "by_kind", Value: chunking.KindChunk},
		}},
		IncludeDocuments: true,
	})
	if err != nil {
		t.Fatalf("SearchHybrid: %v", err)
	}
	if len(response.Results) != 1 || !strings.HasPrefix(string(response.Results[0].ID), "tenant-alpha#") {
		t.Fatalf("results=%+v want one collapsed tenant-alpha child", response.Results)
	}
	if response.Stats.ScalarFilterLookups != 2 || response.Stats.ScalarFilterIntersectionSteps != 1 || response.Stats.CollapseRejections == 0 || response.Stats.FullDocumentScanFallbacks != 0 {
		t.Fatalf("stats=%+v", response.Stats)
	}
	var child map[string]any
	if err := json.Unmarshal(response.Results[0].Document, &child); err != nil {
		t.Fatalf("unmarshal child: %v", err)
	}
	meta, ok := child["meta"].(map[string]any)
	if !ok || meta["tenant"] != "alpha" {
		t.Fatalf("inherited child metadata=%#v", child["meta"])
	}
}

// failingEmbedder fails every batch until disarmed; safe for concurrent workers.
type failingEmbedder struct {
	dims int

	mu     sync.Mutex
	failed bool
	err    error
}

func (f *failingEmbedder) Dimensions() int { return f.dims }

func (f *failingEmbedder) EmbedBatch(ctx context.Context, texts [][]byte) ([][]float32, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failed {
		return nil, f.err
	}
	return makeVectors(len(texts), f.dims), nil
}

func makeVectors(n, dims int) [][]float32 {
	out := make([][]float32, n)
	for i := range out {
		vec := make([]float32, dims)
		for j := range vec {
			vec[j] = float32(i+1) / float32(j+2)
		}
		out[i] = vec
	}
	return out
}

const ingestFailingProvider = "ingest-test-failing"

func registerFailingEmbedder(t *testing.T, dims int) *failingEmbedder {
	t.Helper()
	emb := &failingEmbedder{dims: dims, err: errors.New("boom: embed service unavailable")}
	if err := embedding.DefaultRegistry().Register(ingestFailingProvider, func(cfg embedding.Config) (embedding.Embedder, error) {
		return emb, nil
	}); err != nil {
		t.Fatalf("register failing embedder: %v", err)
	}
	return emb
}

// TestIngestSourcesEmbedFailureTaxonomy proves an embed failure on source N of
// M leaves sources 0..N-1 fully intact, source N fully absent, later sources
// untouched, and the typed error naming the failed source ID and stage.
func TestIngestSourcesEmbedFailureTaxonomy(t *testing.T) {
	_, _, col := openIngestTestCollection(t, 256)
	const m = 4
	const n = 2
	emb := registerFailingEmbedder(t, 256)
	cfg := ingestTestCfg(256)
	cfg.Concurrency = 1
	cfg.Embedding.Provider = ingestFailingProvider
	sources := ingestTestSources(m)
	cfg.hooks = &ingestFaultHooks{
		beforeSource: func(i int) error {
			emb.mu.Lock()
			emb.failed = i == n
			emb.mu.Unlock()
			return nil
		},
	}

	res, err := col.IngestSources(context.Background(), sources, cfg)
	if err == nil {
		t.Fatal("IngestSources succeeded with failing embedder")
	}
	var ingestErr *IngestError
	if !errors.As(err, &ingestErr) {
		t.Fatalf("err=%T (%v) want *IngestError", err, err)
	}
	if ingestErr.Stage != IngestStageEmbed {
		t.Fatalf("stage=%v want IngestStageEmbed", ingestErr.Stage)
	}
	if string(ingestErr.SourceID) != string(sources[n].ID) || ingestErr.SourceIndex != n {
		t.Fatalf("error names source %q (%d), want %q (%d)", ingestErr.SourceID, ingestErr.SourceIndex, sources[n].ID, n)
	}
	if !strings.Contains(err.Error(), string(sources[n].ID)) {
		t.Fatalf("error text %q does not name the failed source ID", err.Error())
	}

	if !errors.Is(err, emb.err) {
		t.Fatalf("error %v does not preserve provider cause %v", err, emb.err)
	}
	if !strings.Contains(err.Error(), ingestFailingProvider) || !strings.Contains(err.Error(), `"embedding"`) {
		t.Fatalf("error %q does not name provider %q and vector index %q", err, ingestFailingProvider, "embedding")
	}
	// Sources before N are fully intact.
	for i := 0; i < n; i++ {
		children, err := col.ChunkChildren(sources[i].ID)
		if err != nil || len(children) == 0 {
			t.Fatalf("source %d children=%d err=%v; expected fully intact prior source", i, len(children), err)
		}
		raw, err := col.Get(sources[i].ID)
		if err != nil || len(raw) == 0 {
			t.Fatalf("prior source %d parent missing: len=%d err=%v", i, len(raw), err)
		}
	}
	// Source N is fully absent: no children, no parent row.
	children, err := col.ChunkChildren(sources[n].ID)
	if err != nil || len(children) != 0 {
		t.Fatalf("failed source N has children=%d err=%v; want fully absent", len(children), err)
	}
	raw, err := col.Get(sources[n].ID)
	if err != nil || len(raw) != 0 {
		t.Fatalf("failed source N parent present: len=%d err=%v", len(raw), err)
	}
	// Later sources are untouched.
	for i := n + 1; i < m; i++ {
		c, err := col.ChunkChildren(sources[i].ID)
		if err != nil || len(c) != 0 {
			t.Fatalf("later source %d touched: children=%d", i, len(c))
		}
	}
	// Result reports only fully committed sources.
	if len(res.Ingested) != n {
		t.Fatalf("res.Ingested=%d want %d (only pre-failure sources)", len(res.Ingested), n)
	}
}

type outputFuncEmbedder struct {
	dims int
	fn   func([][]byte) [][]float32
}

func (e outputFuncEmbedder) Dimensions() int { return e.dims }
func (e outputFuncEmbedder) EmbedBatch(ctx context.Context, texts [][]byte) ([][]float32, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return e.fn(texts), nil
}

func TestIngestSourcesRejectsMalformedProviderOutputBeforeMutation(t *testing.T) {
	const dims = 8
	tests := []struct {
		name             string
		output           func([][]byte) [][]float32
		wantDimensionErr bool
	}{
		{
			name: "wrong count",
			output: func(texts [][]byte) [][]float32 {
				return makeVectors(len(texts)-1, dims)
			},
		},
		{
			name: "wrong width",
			output: func(texts [][]byte) [][]float32 {
				return makeVectors(len(texts), dims-1)
			},
			wantDimensionErr: true,
		},
		{
			name: "non-finite",
			output: func(texts [][]byte) [][]float32 {
				out := makeVectors(len(texts), dims)
				out[0][0] = float32(math.NaN())
				return out
			},
		},
		{
			name: "zero cosine vector",
			output: func(texts [][]byte) [][]float32 {
				out := make([][]float32, len(texts))
				for i := range out {
					out[i] = make([]float32, dims)
				}
				return out
			},
		},
	}
	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			provider := fmt.Sprintf("ingest-malformed-output-%d", i)
			if err := embedding.DefaultRegistry().Register(provider, func(embedding.Config) (embedding.Embedder, error) {
				return outputFuncEmbedder{dims: dims, fn: tc.output}, nil
			}); err != nil {
				t.Fatalf("Register: %v", err)
			}
			_, _, col := openIngestTestCollection(t, dims)
			cfg := ingestTestCfg(dims)
			cfg.Embedding.Provider = provider
			source := ingestTestSource("malformed-output", 1)
			res, err := col.IngestSources(context.Background(), []SourceDocument{source}, cfg)
			if !errors.Is(err, embedding.ErrInvalidOutput) {
				t.Fatalf("IngestSources error=%v want ErrInvalidOutput", err)
			}
			if !strings.Contains(err.Error(), provider) || !strings.Contains(err.Error(), `"embedding"`) {
				t.Fatalf("IngestSources error %q does not name provider %q and vector index %q", err, provider, "embedding")
			}
			if tc.wantDimensionErr && !errors.Is(err, embedding.ErrDimensionMismatch) {
				t.Fatalf("IngestSources error=%v want ErrDimensionMismatch", err)
			}
			var ingestErr *IngestError
			if !errors.As(err, &ingestErr) || ingestErr.Stage != IngestStageEmbed {
				t.Fatalf("IngestSources error=%v want embed-stage IngestError", err)
			}
			if len(res.Ingested) != 0 {
				t.Fatalf("malformed output returned ingested outcomes: %+v", res.Ingested)
			}
			if raw, getErr := col.Get(source.ID); getErr != nil || len(raw) != 0 {
				t.Fatalf("malformed output mutated parent: len=%d err=%v", len(raw), getErr)
			}
			if children, childrenErr := col.ChunkChildren(source.ID); childrenErr != nil || len(children) != 0 {
				t.Fatalf("malformed output mutated children: %q err=%v", children, childrenErr)
			}
		})
	}
}

type serialGuardEmbedder struct {
	dims       int
	active     atomic.Int32
	concurrent atomic.Bool
}

func (e *serialGuardEmbedder) Dimensions() int { return e.dims }

func (e *serialGuardEmbedder) EmbedBatch(_ context.Context, texts [][]byte) ([][]float32, error) {
	if e.active.Add(1) != 1 {
		e.concurrent.Store(true)
	}
	defer e.active.Add(-1)
	time.Sleep(time.Millisecond)
	return makeVectors(len(texts), e.dims), nil
}

const ingestSerialGuardProvider = "ingest-test-serial-guard"

func TestIngestSourcesSerializesSharedEmbedder(t *testing.T) {
	_, _, col := openIngestTestCollection(t, 16)
	emb := &serialGuardEmbedder{dims: 16}
	if err := embedding.DefaultRegistry().Register(ingestSerialGuardProvider, func(embedding.Config) (embedding.Embedder, error) {
		return emb, nil
	}); err != nil {
		t.Fatalf("register serial guard embedder: %v", err)
	}
	cfg := ingestTestCfg(16)
	cfg.Embedding.Provider = ingestSerialGuardProvider
	cfg.Concurrency = 8
	if _, err := col.IngestSources(context.Background(), ingestTestSources(16), cfg); err != nil {
		t.Fatalf("IngestSources: %v", err)
	}
	if emb.concurrent.Load() {
		t.Fatal("shared embedder observed concurrent EmbedBatch calls")
	}
}

func TestIngestSourcesSerializesProviderAcrossInvocations(t *testing.T) {
	const provider = "ingest-test-serial-guard-cross-call"
	_, d, col := openIngestTestCollection(t, 16)
	sibling, err := NewCollectionManager(d).OpenCollection("docs")
	if err != nil {
		t.Fatalf("open sibling collection handle: %v", err)
	}
	emb := &serialGuardEmbedder{dims: 16}
	if err := embedding.DefaultRegistry().Register(provider, func(embedding.Config) (embedding.Embedder, error) {
		return emb, nil
	}); err != nil {
		t.Fatalf("register serial guard embedder: %v", err)
	}
	cfg := ingestTestCfg(16)
	cfg.Embedding.Provider = provider
	cfg.Concurrency = 1
	start := make(chan struct{})
	errs := make(chan error, 2)
	handles := []*Collection{col, sibling}
	for i := range 2 {
		go func(i int) {
			<-start
			_, err := handles[i].IngestSources(context.Background(), []SourceDocument{ingestTestSource(fmt.Sprintf("src-cross-%d", i), i)}, cfg)
			errs <- err
		}(i)
	}
	close(start)
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatalf("cross-call ingest: %v", err)
		}
	}
	if emb.concurrent.Load() {
		t.Fatal("provider observed concurrent EmbedBatch calls across IngestSources invocations")
	}
}

type immediateErrorEmbedder struct {
	dims  int
	calls atomic.Int32
	err   error
}

func (e *immediateErrorEmbedder) Dimensions() int { return e.dims }
func (e *immediateErrorEmbedder) EmbedBatch(context.Context, [][]byte) ([][]float32, error) {
	e.calls.Add(1)
	return nil, e.err
}

func TestIngestSourcesProviderErrorCancelsBeforeUnlock(t *testing.T) {
	const provider = "ingest-test-provider-error-cancel"
	sentinel := errors.New("provider failed")
	emb := &immediateErrorEmbedder{dims: 16, err: sentinel}
	if err := embedding.DefaultRegistry().Register(provider, func(embedding.Config) (embedding.Embedder, error) {
		return emb, nil
	}); err != nil {
		t.Fatalf("register error embedder: %v", err)
	}
	_, _, col := openIngestTestCollection(t, 16)
	cfg := ingestTestCfg(16)
	cfg.Embedding.Provider = provider
	cfg.Concurrency = 4
	_, err := col.IngestSources(context.Background(), ingestTestSources(8), cfg)
	if !errors.Is(err, sentinel) {
		t.Fatalf("IngestSources err=%v want provider sentinel", err)
	}
	if calls := emb.calls.Load(); calls != 1 {
		t.Fatalf("EmbedBatch calls=%d want 1; queued calls must observe cancellation before provider unlock", calls)
	}
}

type malformedCountingEmbedder struct {
	dims  int
	calls atomic.Int32
}

func (e *malformedCountingEmbedder) Dimensions() int { return e.dims }
func (e *malformedCountingEmbedder) EmbedBatch(context.Context, [][]byte) ([][]float32, error) {
	e.calls.Add(1)
	return nil, nil
}

func TestIngestSourcesMalformedOutputCancelsBeforeUnlock(t *testing.T) {
	const provider = "ingest-test-malformed-output-cancel"
	emb := &malformedCountingEmbedder{dims: 16}
	if err := embedding.DefaultRegistry().Register(provider, func(embedding.Config) (embedding.Embedder, error) {
		return emb, nil
	}); err != nil {
		t.Fatalf("register malformed embedder: %v", err)
	}
	_, _, col := openIngestTestCollection(t, 16)
	cfg := ingestTestCfg(16)
	cfg.Embedding.Provider = provider
	cfg.Concurrency = 4
	_, err := col.IngestSources(context.Background(), ingestTestSources(8), cfg)
	if !errors.Is(err, embedding.ErrInvalidOutput) {
		t.Fatalf("IngestSources err=%v want ErrInvalidOutput", err)
	}
	if calls := emb.calls.Load(); calls != 1 {
		t.Fatalf("EmbedBatch calls=%d want 1; queued calls must observe malformed-output cancellation before provider unlock", calls)
	}
}

// TestIngestSourcesChunkFailureFailClosedBeforeMutation proves plan validation
// runs up front across the whole batch: one invalid source leaves the entire
// collection untouched, with the typed chunk-stage error naming that source.
func TestIngestSourcesChunkFailureFailClosedBeforeMutation(t *testing.T) {
	_, _, col := openIngestTestCollection(t, 256)
	cfg := ingestTestCfg(256)
	sources := ingestTestSources(3)
	sources[1].Fields["body"] = "this source carries the invalid global config"
	cfg.Chunking = fixedWindowCfg(64, 64) // overlap == size fails validation

	res, err := col.IngestSources(context.Background(), sources, cfg)
	if err == nil {
		t.Fatal("invalid chunk config accepted")
	}
	var ingestErr *IngestError
	if !errors.As(err, &ingestErr) || ingestErr.Stage != IngestStageChunk {
		t.Fatalf("err=%v want chunk-stage IngestError", err)
	}
	if ingestErr.SourceIndex != 0 {
		t.Fatalf("error source index=%d want 0 for batch config failure", ingestErr.SourceIndex)
	}
	if len(res.Ingested) != 0 {
		t.Fatalf("batch-level validation returned ingested outcomes: %+v", res.Ingested)
	}
	for _, s := range sources {
		if raw, _ := col.Get(s.ID); len(raw) != 0 {
			t.Fatalf("source %q has parent despite batch-level failure", s.ID)
		}
		children, err := col.ChunkChildren(s.ID)
		if err != nil {
			t.Fatalf("ChunkChildren(%q): %v", s.ID, err)
		}
		if len(children) != 0 {
			t.Fatalf("source %q has children despite batch-level failure", s.ID)
		}
	}
}

// TestIngestSourcesMissingTextFieldTypedChunkError proves a source without the
// configured text field fails closed with a chunk-stage typed error and lands
// no mutation.
func TestIngestSourcesMissingTextFieldTypedChunkError(t *testing.T) {
	_, _, col := openIngestTestCollection(t, 256)
	cfg := ingestTestCfg(256)
	cfg.TextField = "body"
	sources := []SourceDocument{
		{ID: []byte("ok-src"), Fields: map[string]any{"body": "hello world content"}},
		{ID: []byte("bad-src"), Fields: map[string]any{"title": "no body here"}},
	}
	_, err := col.IngestSources(context.Background(), sources, cfg)
	var ingestErr *IngestError
	if !errors.As(err, &ingestErr) || ingestErr.Stage != IngestStageChunk {
		t.Fatalf("err=%v want chunk-stage IngestError", err)
	}
	if string(ingestErr.SourceID) != "bad-src" {
		t.Fatalf("error names %q want bad-src", ingestErr.SourceID)
	}
	if raw, _ := col.Get([]byte("ok-src")); len(raw) != 0 {
		t.Fatal("valid sibling source mutated by batch-level fail-closed validation")
	}
}

// TestIngestSourcesIdempotentDoubleIngest proves re-ingesting unchanged
// sources is a clean replace: identical live child set and identical index
// contents, never duplicate children.
func TestIngestSourcesIdempotentDoubleIngest(t *testing.T) {
	_, _, col := openIngestTestCollection(t, 256)
	cfg := ingestTestCfg(256)
	sources := ingestTestSources(3)
	parents := []string{"src-0", "src-1", "src-2"}

	first := mustIngest(t, col, sources, cfg)
	assertIndexParity(t, col, parents)
	firstChildren := liveChildIDSet(t, col, parents)

	second := mustIngest(t, col, sources, cfg)
	if len(second.Ingested) != len(parents) {
		t.Fatalf("second ingest res.Ingested=%d", len(second.Ingested))
	}
	for i, o := range second.Ingested {
		if o.Replaced != len(first.Ingested[i].ChildIDs) {
			t.Fatalf("source %q Replaced=%d want %d (prior child count)", o.ID, o.Replaced, len(first.Ingested[i].ChildIDs))
		}
	}
	secondChildren := liveChildIDSet(t, col, parents)
	if !stringSetsEqual(firstChildren, secondChildren) {
		t.Fatalf("double ingest changed the live child set: %d -> %d\n%v\n%v",
			len(firstChildren), len(secondChildren), sortedKeys(firstChildren), sortedKeys(secondChildren))
	}
	// Derived IDs converge: <parent>#<ordinal>, count stable.
	for _, p := range parents {
		children, err := col.ChunkChildren([]byte(p))
		if err != nil {
			t.Fatalf("ChunkChildren(%q): %v", p, err)
		}
		if len(children) != len(firstChildren)/len(parents) {
			t.Fatalf("parent %q has %d children, want stable count", p, len(children))
		}
	}
	assertIndexParity(t, col, parents)
}

// TestIngestSourcesChangedSourceCleanReplace proves re-ingesting a source with
// new content replaces its children cleanly: old rows vanish from every index,
// new rows resolve, other sources keep their original children.
func TestIngestSourcesChangedSourceCleanReplace(t *testing.T) {
	_, _, col := openIngestTestCollection(t, 256)
	cfg := ingestTestCfg(256)
	sources := ingestTestSources(2)
	parents := []string{"src-0", "src-1"}
	mustIngest(t, col, sources, cfg)

	changed := ingestTestSource("src-0", 7) // new token + content, same ID
	reIngest := mustIngest(t, col, []SourceDocument{changed, sources[1]}, cfg)
	if len(reIngest.Ingested) != 2 {
		t.Fatalf("re-ingest incomplete: %+v", reIngest.Ingested)
	}
	assertIndexParity(t, col, parents)
	// The replaced source's children carry the new token exclusively.
	resp, err := col.SearchText(TextSearchOptions{IndexName: "lexical", Query: "tok7", TopK: 100})
	if err != nil {
		t.Fatalf("SearchText(tok7): %v", err)
	}
	if len(resp.Results) == 0 {
		t.Fatal("re-chunked source not searchable under its new token")
	}
	childHits := 0
	for _, r := range resp.Results {
		id := string(r.DocumentID)
		if id == "src-0" {
			continue // the parent is also indexed in the lexical index
		}
		if !strings.HasPrefix(id, "src-0#") {
			t.Fatalf("new token hit foreign document %q", id)
		}
		childHits++
	}
	if childHits == 0 {
		t.Fatal("new token did not resolve any replaced child")
	}
	respOld, err := col.SearchText(TextSearchOptions{IndexName: "lexical", Query: "tok0", TopK: 100})
	if err != nil {
		t.Fatalf("SearchText(tok0): %v", err)
	}
	if len(respOld.Results) != 0 {
		t.Fatalf("stale lexical rows survived replace: %d hits for tok0", len(respOld.Results))
	}
}

func TestIngestSourcesMetadataReplaceIndexParityAndReopen(t *testing.T) {
	dir, d, col := openIngestTestCollection(t, 64)
	cfg := ingestTestCfg(64)
	const parent = "src-0"
	oldMeta := map[string]any{
		"tenant":                  "old",
		"workspace":               "red",
		"revision":                1,
		chunking.MetaFieldParent:  "spoof-parent",
		chunking.MetaFieldOrdinal: 99,
		chunking.MetaFieldKind:    "spoof-kind",
	}
	oldSource := ingestTestSource(parent, 0)
	oldSource.Meta = oldMeta
	first := mustIngest(t, col, []SourceDocument{oldSource}, cfg)
	oldWant := map[string]any{
		"tenant":                  "old",
		"workspace":               "red",
		"revision":                1,
		chunking.MetaFieldParent:  "spoof-parent",
		chunking.MetaFieldOrdinal: 99,
		chunking.MetaFieldKind:    "spoof-kind",
	}
	oldMeta["tenant"] = "caller-mutated"
	assertChildMetadata(t, col, first.Ingested[0].ChildIDs, oldWant)
	oldRows, err := col.FindByIndexValue("by_tenant", "old")
	if err != nil || len(oldRows) != len(first.Ingested[0].ChildIDs)+1 {
		t.Fatalf("old tenant rows=%d want parent+%d children err=%v", len(oldRows), len(first.Ingested[0].ChildIDs), err)
	}

	newMeta := map[string]any{"tenant": "new", "workspace": "blue", "revision": 2}
	newSource := ingestTestSource(parent, 7)
	newSource.Meta = newMeta
	second := mustIngest(t, col, []SourceDocument{newSource}, cfg)
	assertChildMetadata(t, col, second.Ingested[0].ChildIDs, newMeta)
	oldRows, err = col.FindByIndexValue("by_tenant", "old")
	if err != nil || len(oldRows) != 0 {
		t.Fatalf("stale tenant rows=%q err=%v", oldRows, err)
	}
	newRows, err := col.FindByIndexValue("by_tenant", "new")
	if err != nil || len(newRows) != len(second.Ingested[0].ChildIDs)+1 {
		t.Fatalf("new tenant rows=%d want parent+%d children err=%v", len(newRows), len(second.Ingested[0].ChildIDs), err)
	}
	staleText, err := col.SearchText(TextSearchOptions{IndexName: "lexical", Query: "tok0", TopK: 100})
	if err != nil || len(staleText.Results) != 0 {
		t.Fatalf("stale text results=%d err=%v", len(staleText.Results), err)
	}
	liveText, err := col.SearchText(TextSearchOptions{IndexName: "lexical", Query: "tok7", TopK: 100})
	if err != nil || len(liveText.Results) == 0 {
		t.Fatalf("live text results=%d err=%v", len(liveText.Results), err)
	}
	assertIndexParity(t, col, []string{parent})

	if err := d.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	d2, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = d2.Close() }()
	col2, err := NewCollectionManager(d2).OpenCollection("docs")
	if err != nil {
		t.Fatalf("OpenCollection after reopen: %v", err)
	}
	assertChildMetadata(t, col2, second.Ingested[0].ChildIDs, newMeta)
	oldRows, err = col2.FindByIndexValue("by_tenant", "old")
	if err != nil || len(oldRows) != 0 {
		t.Fatalf("reopened stale tenant rows=%q err=%v", oldRows, err)
	}
	newRows, err = col2.FindByIndexValue("by_tenant", "new")
	if err != nil || len(newRows) != len(second.Ingested[0].ChildIDs)+1 {
		t.Fatalf("reopened new tenant rows=%d want parent+%d children err=%v", len(newRows), len(second.Ingested[0].ChildIDs), err)
	}
	assertIndexParity(t, col2, []string{parent})
}

func TestIngestSourcesNonEncodableMetadataFailsWholeBatchBeforeMutation(t *testing.T) {
	_, _, col := openIngestTestCollection(t, 64)
	cfg := ingestTestCfg(64)
	sources := []SourceDocument{
		ingestTestSource("src-0", 0),
		{ID: []byte("src-1"), Fields: map[string]any{"body": "invalid metadata source"}, Meta: map[string]any{"bad": make(chan int)}},
	}
	result, err := col.IngestSources(context.Background(), sources, cfg)
	var ingestErr *IngestError
	if !errors.As(err, &ingestErr) || ingestErr.Stage != IngestStageChunk || ingestErr.SourceIndex != 1 {
		t.Fatalf("err=%v want source 1 chunk-stage IngestError", err)
	}
	if len(result.Ingested) != 0 {
		t.Fatalf("non-encodable metadata returned committed sources: %+v", result.Ingested)
	}
	for _, source := range sources {
		if raw, err := col.Get(source.ID); err != nil || len(raw) != 0 {
			t.Fatalf("source %q mutated: len=%d err=%v", source.ID, len(raw), err)
		}
		if children, err := col.ChunkChildren(source.ID); err != nil || len(children) != 0 {
			t.Fatalf("source %q children=%q err=%v", source.ID, children, err)
		}
	}
}

var errIngestInjected = errors.New("injected fault at batch boundary")

// TestIngestSourcesFaultBoundaryDurabilityReopen injects a fault before source
// N touches the collection, then proves that after close and reopen only
// fully ingested sources exist: zero orphaned children, zero stale vector rows,
// and index parity across text/scalar/vector.
func TestIngestSourcesFaultBoundaryDurabilityReopen(t *testing.T) {
	dir, d, col := openIngestTestCollection(t, 256)
	cfg := ingestTestCfg(256)
	const n = 2
	cfg.Concurrency = 1
	sources := ingestTestSources(4)
	cfg.hooks = &ingestFaultHooks{
		beforeSource: func(i int) error {
			if i == n {
				return errIngestInjected
			}
			return nil
		},
	}

	_, err := col.IngestSources(context.Background(), sources, cfg)
	if !errors.Is(err, errIngestInjected) {
		t.Fatalf("err=%v want injected sentinel", err)
	}
	var ingestErr *IngestError
	if !errors.As(err, &ingestErr) || ingestErr.Stage != IngestStageStorage {
		t.Fatalf("err=%v want storage-stage IngestError", err)
	}
	if string(ingestErr.SourceID) != string(sources[n].ID) {
		t.Fatalf("error names %q want %q", ingestErr.SourceID, sources[n].ID)
	}

	if err := d.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Reopen and prove durability semantics.
	d2, err := backenddb.Open(backenddb.Options{Dir: dir})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	t.Cleanup(func() { _ = d2.Close() })
	col2, err := NewCollectionManager(d2).OpenCollection("docs")
	if err != nil {
		t.Fatalf("reopen collection: %v", err)
	}

	completeParents := make([]string, 0, n)
	for i := 0; i < n; i++ {
		completeParents = append(completeParents, string(sources[i].ID))
	}
	// Fully ingested sources survive with their children.
	for _, p := range completeParents {
		children, err := col2.ChunkChildren([]byte(p))
		if err != nil || len(children) == 0 {
			t.Fatalf("committed source %q lost on reopen: children=%d err=%v", p, len(children), err)
		}
	}
	// The interrupted source and everything after it are fully absent.
	for i := n; i < len(sources); i++ {
		p := string(sources[i].ID)
		if raw, err := col2.Get(sources[i].ID); err != nil || len(raw) != 0 {
			t.Fatalf("interrupted source %q parent present on reopen", p)
		}
		if children, _ := col2.ChunkChildren(sources[i].ID); len(children) != 0 {
			t.Fatalf("interrupted source %q has orphaned children on reopen", p)
		}
	}
	assertIndexParity(t, col2, completeParents)
}

// TestIngestSourcesRetryConvergesAfterMidBatchFault injects a fault while the
// replacement candidate is being planned. The old source remains published,
// and a fault-free retry converges to exactly the new child set.
func TestIngestSourcesRetryConvergesAfterMidBatchFault(t *testing.T) {
	_, d, col := openIngestTestCollection(t, 256)
	cfg := ingestTestCfg(256)
	sources := []SourceDocument{ingestTestSource("src-0", 0), ingestTestSource("src-1", 1)}
	parents := []string{"src-0", "src-1"}
	mustIngest(t, col, sources, cfg)

	changed := ingestTestSource("src-0", 7)
	cfg.hooks = &ingestFaultHooks{
		beforeInsert: func(i int) error {
			if i == 0 {
				return errIngestInjected
			}
			return nil
		},
	}
	_, err := col.IngestSources(context.Background(), []SourceDocument{changed, sources[1]}, cfg)
	if !errors.Is(err, errIngestInjected) {
		t.Fatalf("mid-batch fault err=%v want injected sentinel", err)
	}
	cfg.hooks = nil

	// Fault-free retry converges.
	mustIngest(t, col, []SourceDocument{changed, sources[1]}, cfg)
	assertIndexParity(t, col, parents)
	resp, err := col.SearchText(TextSearchOptions{IndexName: "lexical", Query: "tok7", TopK: 100})
	if err != nil {
		t.Fatalf("SearchText(tok7): %v", err)
	}
	if len(resp.Results) == 0 {
		t.Fatal("retry did not land the new children")
	}
	_ = d
}

func TestIngestSourcesAtomicPublicationBoundariesReopenAndRetry(t *testing.T) {
	tests := []struct {
		name          string
		setHook       func(*ingestFaultHooks)
		wantParentNew bool
	}{
		{
			name: "after delete plan",
			setHook: func(h *ingestFaultHooks) {
				h.afterDelete = func(int) error { return errIngestInjected }
			},
		},
		{
			name: "after insert plan",
			setHook: func(h *ingestFaultHooks) {
				h.afterInsert = func(int) error { return errIngestInjected }
			},
		},
		{
			name: "after parent plan",
			setHook: func(h *ingestFaultHooks) {
				h.afterParent = func(int) error { return errIngestInjected }
			},
		},
		{
			name: "before publication",
			setHook: func(h *ingestFaultHooks) {
				h.beforePublish = func(int) error { return errIngestInjected }
			},
		},
		{
			name: "after publication",
			setHook: func(h *ingestFaultHooks) {
				h.afterPublish = func(int) error { return errIngestInjected }
			},
			wantParentNew: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir, d, col := openIngestTestCollection(t, 256)
			oldSource := ingestTestSource("src-0", 0)
			newSource := ingestTestSource("src-0", 7)
			cfg := ingestTestCfg(256)
			mustIngest(t, col, []SourceDocument{oldSource}, cfg)

			hooks := &ingestFaultHooks{}
			tc.setHook(hooks)
			cfg.hooks = hooks
			_, err := col.IngestSources(context.Background(), []SourceDocument{newSource}, cfg)
			var ingestErr *IngestError
			if !errors.Is(err, errIngestInjected) || !errors.As(err, &ingestErr) || ingestErr.Stage != IngestStageStorage {
				t.Fatalf("boundary error=%v typed=%+v", err, ingestErr)
			}
			if err := d.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint boundary state: %v", err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("Close boundary state: %v", err)
			}
			d2, err := backenddb.Open(backenddb.Options{Dir: dir})
			if err != nil {
				t.Fatalf("reopen boundary state: %v", err)
			}
			defer func() { _ = d2.Close() }()
			col2, err := NewCollectionManager(d2).OpenCollection("docs")
			if err != nil {
				t.Fatalf("OpenCollection after boundary state: %v", err)
			}

			parentRaw, err := col2.Get([]byte("src-0"))
			if err != nil {
				t.Fatalf("Get parent: %v", err)
			}
			var parent map[string]any
			if err := json.Unmarshal(parentRaw, &parent); err != nil {
				t.Fatalf("decode parent: %v", err)
			}
			parentBody := parent["body"].(string)
			if gotNew := strings.Contains(parentBody, "tok7"); gotNew != tc.wantParentNew {
				t.Fatalf("parent new=%t want %t body=%q", gotNew, tc.wantParentNew, parentBody[:min(80, len(parentBody))])
			}
			children, err := col2.ChunkChildren([]byte("src-0"))
			if err != nil || len(children) == 0 {
				t.Fatalf("atomic boundary lost children: count=%d err=%v", len(children), err)
			}
			query := "tok0"
			if tc.wantParentNew {
				query = "tok7"
			}
			resp, err := col2.SearchText(TextSearchOptions{IndexName: "lexical", Query: query, TopK: 100})
			if err != nil || len(resp.Results) == 0 {
				t.Fatalf("atomic boundary text query %q results=%d err=%v", query, len(resp.Results), err)
			}
			assertIndexParity(t, col2, []string{"src-0"})

			cfg.hooks = nil
			mustIngest(t, col2, []SourceDocument{newSource}, cfg)
			assertIndexParity(t, col2, []string{"src-0"})
		})
	}
}

func TestIngestSourcesCommandWALPublicationCutsRecoverWholeSource(t *testing.T) {
	tests := []struct {
		name    string
		matches func(durabilitycut.Event) bool
		wantNew bool
	}{
		{
			name: "before command WAL append preserves old",
			matches: func(event durabilitycut.Event) bool {
				return event.Resource == durabilitycut.ResourceCommandWAL && event.Point == durabilitycut.BeforeDependencyAppend
			},
		},
		{
			name: "before applied target selection replays new",
			matches: func(event durabilitycut.Event) bool {
				return event.Resource == durabilitycut.ResourceMeta && event.Point == durabilitycut.BeforeAppliedLSNAdvance
			},
			wantNew: true,
		},
		{
			name: "after applied target selection retains new",
			matches: func(event durabilitycut.Event) bool {
				return event.Resource == durabilitycut.ResourceMeta && event.Point == durabilitycut.AfterAppliedLSNAdvance
			},
			wantNew: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir, d, col := openCommandWALIngestTestCollection(t, 64)
			cfg := ingestTestCfg(64)
			mustIngest(t, col, []SourceDocument{ingestTestSource("src-0", 0)}, cfg)
			var fired atomic.Bool
			restore := durabilitycut.Install(func(event durabilitycut.Event) error {
				if tc.matches(event) && fired.CompareAndSwap(false, true) {
					return errIngestInjected
				}
				return nil
			})
			_, err := col.IngestSources(context.Background(), []SourceDocument{ingestTestSource("src-0", 7)}, cfg)
			restore()
			if !fired.Load() || !errors.Is(err, errIngestInjected) {
				t.Fatalf("cut fired=%t err=%v", fired.Load(), err)
			}
			_ = d.Close()

			reopened, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
			if err != nil {
				t.Fatalf("reopen after cut: %v", err)
			}
			defer func() { _ = reopened.Close() }()
			reopenedCol, err := NewCollectionManager(reopened).OpenCollection("docs")
			if err != nil {
				t.Fatalf("OpenCollection after cut: %v", err)
			}
			parentRaw, err := reopenedCol.Get([]byte("src-0"))
			if err != nil {
				t.Fatalf("Get parent after cut: %v", err)
			}
			var parent map[string]any
			if err := json.Unmarshal(parentRaw, &parent); err != nil {
				t.Fatalf("decode parent after cut: %v", err)
			}
			if gotNew := strings.Contains(parent["body"].(string), "tok7"); gotNew != tc.wantNew {
				t.Fatalf("recovered new=%t want %t", gotNew, tc.wantNew)
			}
			assertIndexParity(t, reopenedCol, []string{"src-0"})
		})
	}
}

func TestIngestSourcesIndependentParentsDoNotShareLifecycleLock(t *testing.T) {
	_, _, col := openIngestTestCollection(t, 256)
	baseCfg := ingestTestCfg(256)
	mustIngest(t, col, []SourceDocument{ingestTestSource("src-a", 0), ingestTestSource("src-b", 1)}, baseCfg)

	firstAfterDelete := make(chan struct{})
	releaseFirst := make(chan struct{})
	secondBeforeMutation := make(chan struct{})
	cfgA := baseCfg
	cfgA.hooks = &ingestFaultHooks{afterDelete: func(int) error {
		close(firstAfterDelete)
		<-releaseFirst
		return nil
	}}
	cfgB := baseCfg
	cfgB.hooks = &ingestFaultHooks{beforeInsert: func(int) error {
		close(secondBeforeMutation)
		return nil
	}}

	errs := make(chan error, 2)
	go func() {
		_, err := col.IngestSources(context.Background(), []SourceDocument{ingestTestSource("src-a", 7)}, cfgA)
		errs <- err
	}()
	<-firstAfterDelete
	go func() {
		_, err := col.IngestSources(context.Background(), []SourceDocument{ingestTestSource("src-b", 8)}, cfgB)
		errs <- err
	}()
	select {
	case <-secondBeforeMutation:
	case <-time.After(time.Second):
		t.Fatal("independent parent blocked before its mutation boundary")
	}
	close(releaseFirst)
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatalf("independent ingest: %v", err)
		}
	}
	assertIndexParity(t, col, []string{"src-a", "src-b"})
}

func TestIngestSourcesLifecycleLockHonorsCancellation(t *testing.T) {
	_, _, col := openIngestTestCollection(t, 256)
	baseCfg := ingestTestCfg(256)
	mustIngest(t, col, []SourceDocument{ingestTestSource("src-cancel-lock", 0)}, baseCfg)

	entered := make(chan struct{})
	release := make(chan struct{})
	blockingCfg := baseCfg
	blockingCfg.hooks = &ingestFaultHooks{afterDelete: func(int) error {
		close(entered)
		<-release
		return nil
	}}
	firstDone := make(chan error, 1)
	go func() {
		_, err := col.IngestSources(context.Background(), []SourceDocument{ingestTestSource("src-cancel-lock", 1)}, blockingCfg)
		firstDone <- err
	}()
	<-entered

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := col.IngestSources(ctx, []SourceDocument{ingestTestSource("src-cancel-lock", 2)}, baseCfg)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting lifecycle lock err=%v want context deadline", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("canceled lifecycle acquisition took %s", elapsed)
	}
	close(release)
	if err := <-firstDone; err != nil {
		t.Fatalf("blocking ingest: %v", err)
	}
}

func TestIngestSourcesProgressCallbackCanReadCommittedParent(t *testing.T) {
	_, _, col := openIngestTestCollection(t, 256)
	cfg := ingestTestCfg(256)
	callbackErr := make(chan error, 1)
	cfg.Progress = func(progress IngestSourcesProgress) {
		children, err := col.ChunkChildren(progress.SourceID)
		if err == nil && len(children) == 0 {
			err = errors.New("progress callback observed no committed children")
		}
		callbackErr <- err
	}
	ingestDone := make(chan error, 1)
	go func() {
		_, err := col.IngestSources(context.Background(), []SourceDocument{ingestTestSource("src-progress-read", 0)}, cfg)
		ingestDone <- err
	}()
	select {
	case err := <-ingestDone:
		if err != nil {
			t.Fatalf("ingest: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("progress callback deadlocked on the committed parent's lifecycle lock")
	}
	if err := <-callbackErr; err != nil {
		t.Fatalf("progress callback: %v", err)
	}
}

func TestIngestSourcesProgressCallbackCanReadSiblingParent(t *testing.T) {
	_, _, col := openIngestTestCollection(t, 256)
	cfg := ingestTestCfg(256)
	cfg.Concurrency = 1
	sources := []SourceDocument{ingestTestSource("src-progress-a", 0), ingestTestSource("src-progress-b", 1)}
	callbacks := 0
	cfg.Progress = func(progress IngestSourcesProgress) {
		callbacks++
		if callbacks == 1 {
			if _, err := col.ChunkChildren(sources[1].ID); err != nil {
				t.Errorf("read sibling from progress callback: %v", err)
			}
		}
	}
	done := make(chan error, 1)
	go func() {
		_, err := col.IngestSources(context.Background(), sources, cfg)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ingest: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("progress callback deadlocked on a sibling lifecycle lock")
	}
	if callbacks != len(sources) {
		t.Fatalf("callbacks=%d want %d", callbacks, len(sources))
	}
}

func TestIngestSourcesMutationLockHonorsCancellation(t *testing.T) {
	_, _, col := openIngestTestCollection(t, 256)
	unlock, err := col.lockChunkMutation(context.Background())
	if err != nil {
		t.Fatalf("lock mutation: %v", err)
	}
	defer unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = col.IngestSources(ctx, []SourceDocument{ingestTestSource("src-mutation-cancel", 0)}, ingestTestCfg(256))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("mutation lock wait err=%v want context deadline", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("canceled mutation lock acquisition took %s", elapsed)
	}
	if raw, getErr := col.Get([]byte("src-mutation-cancel")); getErr != nil || len(raw) != 0 {
		t.Fatalf("canceled source mutated: len=%d err=%v", len(raw), getErr)
	}
}

// TestIngestSourcesCancelBetweenSources proves ctx cancellation stops the
// pipeline between sources: completed sources stay intact, unstarted sources
// remain untouched, and the cancellation is surfaced.
func TestIngestSourcesCancelBetweenSources(t *testing.T) {
	_, _, col := openIngestTestCollection(t, 256)
	cfg := ingestTestCfg(256)
	cfg.Concurrency = 1
	sources := ingestTestSources(6)
	parents := make([]string, len(sources))
	for i, s := range sources {
		parents[i] = string(s.ID)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var mu sync.Mutex
	stopped := false
	cfg.Progress = func(p IngestSourcesProgress) {
		mu.Lock()
		defer mu.Unlock()
		if p.SourcesCompleted >= 2 && !stopped {
			stopped = true
			cancel()
		}
	}

	res, err := col.IngestSources(ctx, sources, cfg)
	if err == nil {
		t.Fatal("cancellation not surfaced")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v want context.Canceled", err)
	}
	if len(res.Ingested) > 2 {
		t.Fatalf("res.Ingested=%d exceeds sources completed before cancellation", len(res.Ingested))
	}
	completed := make([]string, 0, len(res.Ingested))
	for _, o := range res.Ingested {
		completed = append(completed, string(o.ID))
	}
	for _, p := range completed {
		children, err := col.ChunkChildren([]byte(p))
		if err != nil || len(children) == 0 {
			t.Fatalf("completed source %q lost after cancellation", p)
		}
	}
	for _, p := range parents[len(res.Ingested):] {
		if raw, _ := col.Get([]byte(p)); len(raw) != 0 {
			t.Fatalf("unstarted source %q was written", p)
		}
	}
}

type cancelCountingEmbedder struct {
	dims    int
	calls   atomic.Int32
	entered chan struct{}
}

func (e *cancelCountingEmbedder) Dimensions() int { return e.dims }
func (e *cancelCountingEmbedder) EmbedBatch(ctx context.Context, _ [][]byte) ([][]float32, error) {
	if e.calls.Add(1) == 1 {
		close(e.entered)
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestIngestSourcesCancellationSkipsQueuedProviderCalls(t *testing.T) {
	const provider = "ingest-cancel-counting"
	emb := &cancelCountingEmbedder{dims: 16, entered: make(chan struct{})}
	if err := embedding.DefaultRegistry().Register(provider, func(embedding.Config) (embedding.Embedder, error) {
		return emb, nil
	}); err != nil {
		t.Fatalf("Register: %v", err)
	}
	_, _, col := openIngestTestCollection(t, 16)
	cfg := ingestTestCfg(16)
	cfg.Embedding.Provider = provider
	cfg.Concurrency = 4
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		<-emb.entered
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	res, err := col.IngestSources(ctx, ingestTestSources(8), cfg)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("IngestSources error=%v want context.Canceled", err)
	}
	if !strings.Contains(err.Error(), provider) || !strings.Contains(err.Error(), `"embedding"`) {
		t.Fatalf("IngestSources error %q does not name provider %q and vector index %q", err, provider, "embedding")
	}
	if calls := emb.calls.Load(); calls != 1 {
		t.Fatalf("EmbedBatch calls=%d want 1; queued calls must stop after cancellation", calls)
	}
	if len(res.Ingested) != 0 {
		t.Fatalf("canceled provider returned ingested outcomes: %+v", res.Ingested)
	}
}

// TestIngestSourcesFlushCheckpointReopenMatrix walks the flush/checkpoint/
// reopen matrix over an ingested corpus and asserts index parity at every step.
func TestIngestSourcesFlushCheckpointReopenMatrix(t *testing.T) {
	dir, d, col := openIngestTestCollection(t, 256)
	cfg := ingestTestCfg(256)
	sources := ingestTestSources(3)
	parents := []string{"src-0", "src-1", "src-2"}
	mustIngest(t, col, sources, cfg)

	t.Run("flush", func(t *testing.T) {
		if err := col.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		assertIndexParity(t, col, parents)
	})
	t.Run("checkpoint", func(t *testing.T) {
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		assertIndexParity(t, col, parents)
	})

	if err := d.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	t.Run("reopen", func(t *testing.T) {
		d2, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer func() { _ = d2.Close() }()
		col2, err := NewCollectionManager(d2).OpenCollection("docs")
		if err != nil {
			t.Fatalf("reopen collection: %v", err)
		}
		assertIndexParity(t, col2, parents)
	})
}

// TestIngestSourcesBatchValidationEdges covers empty batches, duplicate
// source IDs, and empty-ID sources: all fail closed without mutation.
func TestIngestSourcesBatchValidationEdges(t *testing.T) {
	_, _, col := openIngestTestCollection(t, 256)
	cfg := ingestTestCfg(256)

	res, err := col.IngestSources(context.Background(), nil, cfg)
	if err != nil || len(res.Ingested) != 0 {
		t.Fatalf("empty batch: res=%+v err=%v", res, err)
	}

	dupes := []SourceDocument{
		{ID: []byte("same"), Fields: map[string]any{"body": "one"}},
		{ID: []byte("same"), Fields: map[string]any{"body": "two"}},
	}
	if _, err := col.IngestSources(context.Background(), dupes, cfg); err == nil {
		t.Fatal("duplicate source IDs accepted")
	} else if raw, _ := col.Get([]byte("same")); len(raw) != 0 {
		t.Fatal("duplicate-ID batch mutated the collection")
	}

	if _, err := col.IngestSources(context.Background(), []SourceDocument{{Fields: map[string]any{"body": "x"}}}, cfg); err == nil {
		t.Fatal("empty source ID accepted")
	}
}

// TestIngestSourcesConcurrentBoundedPool proves bounded concurrency ingests
// all sources correctly with multiple workers.
func TestIngestSourcesConcurrentBoundedPool(t *testing.T) {
	_, _, col := openIngestTestCollection(t, 256)
	cfg := ingestTestCfg(256)
	cfg.Concurrency = 3
	sources := ingestTestSources(9)
	parents := make([]string, len(sources))
	for i, s := range sources {
		parents[i] = string(s.ID)
	}
	res := mustIngest(t, col, sources, cfg)
	if len(res.Ingested) != len(sources) {
		t.Fatalf("res.Ingested=%d want %d", len(res.Ingested), len(sources))
	}
	assertIndexParity(t, col, parents)
}

func TestAttachVectorsToChildrenNestedJSONPath(t *testing.T) {
	children := []chunkChild{{
		id:       []byte("parent#0"),
		document: []byte(`{"body":"chunk","payload":{"source":"raw"}}`),
	}}
	docs, err := attachVectorsToChildren(children, [][]float32{{1, 2, 3}}, "payload.embedding")
	if err != nil {
		t.Fatalf("attach vectors: %v", err)
	}
	var doc map[string]any
	if err := json.Unmarshal(docs[0], &doc); err != nil {
		t.Fatalf("unmarshal attached child: %v", err)
	}
	if _, ok := doc["payload.embedding"]; ok {
		t.Fatal("nested vector was written as a literal dotted key")
	}
	payload, ok := doc["payload"].(map[string]any)
	if !ok {
		t.Fatalf("payload=%T %v want object", doc["payload"], doc["payload"])
	}
	got, ok := payload["embedding"].([]any)
	if !ok || len(got) != 3 || got[0] != float64(1) || got[1] != float64(2) || got[2] != float64(3) {
		t.Fatalf("payload.embedding=%v want [1 2 3]", payload["embedding"])
	}
}

func TestIngestSourcesRejectsTextFieldVectorFieldCollision(t *testing.T) {
	_, _, col := openIngestTestCollection(t, 8)
	cfg := ingestTestCfg(8)
	cfg.TextField = "embedding"
	res, err := col.IngestSources(context.Background(), []SourceDocument{{
		ID:     []byte("collision"),
		Fields: map[string]any{"embedding": "text that must not be overwritten"},
	}}, cfg)
	if err == nil {
		t.Fatal("TextField/vector field collision accepted")
	}
	var ingestErr *IngestError
	if !errors.As(err, &ingestErr) || ingestErr.Stage != IngestStageChunk {
		t.Fatalf("err=%v want chunk-stage IngestError", err)
	}
	if len(res.Ingested) != 0 {
		t.Fatalf("collision rejection returned ingested outcomes: %+v", res.Ingested)
	}
	if raw, _ := col.Get([]byte("collision")); len(raw) != 0 {
		t.Fatal("collision rejection mutated the collection")
	}
}

func TestIngestSourcesRejectsAncestorTextVectorPaths(t *testing.T) {
	tests := []struct {
		name       string
		textField  string
		vectorPath string
	}{
		{name: "text parent", textField: "payload", vectorPath: "payload.embedding"},
		{name: "vector parent", textField: "payload.embedding", vectorPath: "payload"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, col := openIngestPathTestCollection5275(t, tc.vectorPath)
			cfg := ingestTestCfg(8)
			cfg.TextField = tc.textField
			res, err := col.IngestSources(context.Background(), []SourceDocument{{
				ID:     []byte("ancestor-collision"),
				Fields: map[string]any{"body": "must not be indexed"},
			}}, cfg)
			if err == nil {
				t.Fatal("ancestor TextField/vector field overlap accepted")
			}
			var ingestErr *IngestError
			if !errors.As(err, &ingestErr) || ingestErr.Stage != IngestStageChunk {
				t.Fatalf("err=%v want chunk-stage IngestError", err)
			}
			if len(res.Ingested) != 0 {
				t.Fatalf("overlap rejection returned ingested outcomes: %+v", res.Ingested)
			}
			if raw, _ := col.Get([]byte("ancestor-collision")); len(raw) != 0 {
				t.Fatal("overlap rejection mutated the collection")
			}
		})
	}
}

func TestIngestSourcesRejectsVectorChunkMetadataOverlap(t *testing.T) {
	for _, field := range []string{
		chunking.MetaFieldParent,
		chunking.MetaFieldParent + ".embedding",
		chunking.MetaFieldOrdinal,
		chunking.MetaFieldOrdinal + ".embedding",
		chunking.MetaFieldKind,
		chunking.MetaFieldKind + ".embedding",
	} {
		t.Run(field, func(t *testing.T) {
			_, col := openIngestPathTestCollection5275(t, field)
			res, err := col.IngestSources(context.Background(), []SourceDocument{{
				ID:     []byte("reserved-vector-field"),
				Fields: map[string]any{"body": "must not be indexed"},
			}}, ingestTestCfg(8))
			if err == nil {
				t.Fatal("vector field overlaps chunk metadata but was accepted")
			}
			var ingestErr *IngestError
			if !errors.As(err, &ingestErr) || ingestErr.Stage != IngestStageChunk {
				t.Fatalf("err=%v want chunk-stage IngestError", err)
			}
			if len(res.Ingested) != 0 {
				t.Fatalf("reserved vector field rejection returned ingested outcomes: %+v", res.Ingested)
			}
			if raw, _ := col.Get([]byte("reserved-vector-field")); len(raw) != 0 {
				t.Fatal("reserved vector field rejection mutated the collection")
			}
		})
	}
}

func TestIngestSourcesRejectsVectorSourceMetadataOverlap(t *testing.T) {
	for _, field := range []string{"meta", "meta.embedding"} {
		t.Run(field, func(t *testing.T) {
			_, col := openIngestPathTestCollection5275(t, field)
			res, err := col.IngestSources(context.Background(), []SourceDocument{{
				ID: []byte("metadata-vector-field"),
				Fields: map[string]any{
					"body": "must not be indexed",
				},
				Meta: map[string]any{"tenant_id": "alpha"},
			}}, ingestTestCfg(8))
			if err == nil {
				t.Fatal("vector field overlapping inherited metadata was accepted")
			}
			var ingestErr *IngestError
			if !errors.As(err, &ingestErr) || ingestErr.Stage != IngestStageChunk {
				t.Fatalf("err=%v want chunk-stage IngestError", err)
			}
			if len(res.Ingested) != 0 {
				t.Fatalf("metadata vector overlap returned ingested outcomes: %+v", res.Ingested)
			}
			if raw, _ := col.Get([]byte("metadata-vector-field")); len(raw) != 0 {
				t.Fatal("metadata vector overlap mutated the collection")
			}
		})
	}
}

func TestIngestSourcesRejectsParentChildNamespaceCollision(t *testing.T) {
	tests := []struct {
		name        string
		parentIDs   []string
		collidingID string
	}{
		{name: "planned ordinal", parentIDs: []string{"doc", "doc#0"}, collidingID: "doc#0"},
		{name: "unplanned ordinal", parentIDs: []string{"doc", "doc#999"}, collidingID: "doc#999"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, _, col := openIngestTestCollection(t, 8)
			cfg := ingestTestCfg(8)
			sources := []SourceDocument{
				ingestTestSource(tc.parentIDs[0], 0),
				ingestTestSource(tc.parentIDs[1], 1),
			}
			res, err := col.IngestSources(context.Background(), sources, cfg)
			if err == nil {
				t.Fatal("parent/child namespace collision accepted")
			}
			var ingestErr *IngestError
			if !errors.As(err, &ingestErr) || ingestErr.Stage != IngestStageChunk {
				t.Fatalf("err=%v want chunk-stage IngestError", err)
			}
			if !strings.Contains(err.Error(), tc.collidingID) {
				t.Fatalf("err=%v missing colliding ID", err)
			}
			if len(res.Ingested) != 0 {
				t.Fatalf("collision rejection returned ingested outcomes: %+v", res.Ingested)
			}
			for _, id := range tc.parentIDs {
				if raw, _ := col.Get([]byte(id)); len(raw) != 0 {
					t.Fatalf("collision rejection mutated %q", id)
				}
			}
		})
	}
}

func TestAttachVectorsToChildrenPropagatesNestedPathError(t *testing.T) {
	children := []chunkChild{{
		id:       []byte("parent#0"),
		document: []byte(`{"body":"chunk","payload":"raw"}`),
	}}
	docs, err := attachVectorsToChildren(children, [][]float32{{1, 2, 3}}, "payload.embedding")
	if err == nil || !strings.Contains(err.Error(), "non-object ancestor") {
		t.Fatalf("err=%v want nested path attachment error", err)
	}
	if docs != nil {
		t.Fatalf("docs=%v want nil on attachment error", docs)
	}
}

func TestIngestSourcesRejectsInvalidReplacementVectorsBeforeDelete(t *testing.T) {
	_, _, col := openIngestTestCollection(t, 8)
	cfg := ingestTestCfg(8)
	original := ingestTestSource("replace-zero", 1)
	mustIngest(t, col, []SourceDocument{original}, cfg)
	oldChildren, err := col.ChunkChildren(original.ID)
	if err != nil || len(oldChildren) == 0 {
		t.Fatalf("old children=%d err=%v", len(oldChildren), err)
	}
	oldChild, err := col.Get(oldChildren[0])
	if err != nil {
		t.Fatalf("get old child: %v", err)
	}
	oldParent, err := col.Get(original.ID)
	if err != nil {
		t.Fatalf("get old parent: %v", err)
	}

	replacement := SourceDocument{ID: append([]byte(nil), original.ID...), Fields: map[string]any{
		"body": strings.Repeat(" ", 16),
	}}
	res, err := col.IngestSources(context.Background(), []SourceDocument{replacement}, cfg)
	if err == nil || !strings.Contains(err.Error(), "zero magnitude") {
		t.Fatalf("replacement err=%v want cosine zero-magnitude embed failure", err)
	}
	var ingestErr *IngestError
	if !errors.As(err, &ingestErr) || ingestErr.Stage != IngestStageEmbed {
		t.Fatalf("err=%v want embed-stage IngestError", err)
	}
	children, err := col.ChunkChildren(original.ID)
	if err != nil {
		t.Fatalf("children after rejected replacement: %v", err)
	}
	if len(children) != len(oldChildren) || string(children[0]) != string(oldChildren[0]) {
		t.Fatalf("stale children changed after invalid embedding: got=%q want=%q", children, oldChildren)
	}
	newChild, err := col.Get(oldChildren[0])
	if err != nil {
		t.Fatalf("get child after rejected replacement: %v", err)
	}
	if string(newChild) != string(oldChild) {
		t.Fatal("stale child document changed after invalid embedding")
	}
	newParent, err := col.Get(original.ID)
	if err != nil {
		t.Fatalf("get parent after rejected replacement: %v", err)
	}
	if string(newParent) != string(oldParent) {
		t.Fatal("parent changed after invalid embedding")
	}
	if len(res.Ingested) != 0 {
		t.Fatalf("invalid replacement returned ingested outcomes: %+v", res.Ingested)
	}
}

func TestIngestSourcesProgressCompletionNumbersMonotonic(t *testing.T) {
	_, _, col := openIngestTestCollection(t, 16)
	cfg := ingestTestCfg(16)
	cfg.Concurrency = 8
	sources := ingestTestSources(16)
	var mu sync.Mutex
	progress := make([]IngestSourcesProgress, 0, len(sources))
	cfg.Progress = func(p IngestSourcesProgress) {
		mu.Lock()
		progress = append(progress, p)
		mu.Unlock()
	}
	if _, err := col.IngestSources(context.Background(), sources, cfg); err != nil {
		t.Fatalf("IngestSources: %v", err)
	}
	if len(progress) != len(sources) {
		t.Fatalf("progress callbacks=%d want %d", len(progress), len(sources))
	}
	for i, p := range progress {
		if p.SourcesCompleted != i+1 || p.SourcesTotal != len(sources) {
			t.Fatalf("progress[%d]=%+v want completion=%d total=%d", i, p, i+1, len(sources))
		}
	}
}

func TestIngestSourcesHashingOutputBitIdenticalAcrossWorkerCounts(t *testing.T) {
	sources := ingestTestSources(8)
	fingerprints := make(map[int]string, 2)
	for _, workers := range []int{1, 4} {
		t.Run(fmt.Sprintf("workers_%d", workers), func(t *testing.T) {
			_, _, col := openIngestTestCollection(t, 16)
			cfg := ingestTestCfg(16)
			cfg.Concurrency = workers
			res, err := col.IngestSources(context.Background(), sources, cfg)
			if err != nil {
				t.Fatalf("IngestSources: %v", err)
			}
			if len(res.Ingested) != len(sources) {
				t.Fatalf("Ingested=%d want %d", len(res.Ingested), len(sources))
			}
			for i := range sources {
				if string(res.Ingested[i].ID) != string(sources[i].ID) {
					t.Fatalf("Ingested[%d]=%q want %q", i, res.Ingested[i].ID, sources[i].ID)
				}
			}
			fingerprints[workers] = ingestionFingerprint(t, col, sources)
			t.Logf("workers=%d output_sha256=%s", workers, fingerprints[workers])
		})
	}
	if fingerprints[1] != fingerprints[4] {
		t.Fatalf("hashing ingestion fingerprints differ: workers=1 %s workers=4 %s", fingerprints[1], fingerprints[4])
	}
}

func ingestionFingerprint(t *testing.T, col *Collection, sources []SourceDocument) string {
	t.Helper()
	h := sha256.New()
	for _, source := range sources {
		parent, err := col.Get(source.ID)
		if err != nil {
			t.Fatalf("Get(%q): %v", source.ID, err)
		}
		_, _ = h.Write(source.ID)
		_, _ = h.Write([]byte{0})
		_, _ = h.Write(parent)
		_, _ = h.Write([]byte{0})
		children, err := col.ChunkChildren(source.ID)
		if err != nil {
			t.Fatalf("ChunkChildren(%q): %v", source.ID, err)
		}
		sort.Slice(children, func(i, j int) bool { return string(children[i]) < string(children[j]) })
		for _, childID := range children {
			child, err := col.Get(childID)
			if err != nil {
				t.Fatalf("Get(%q): %v", childID, err)
			}
			_, _ = h.Write(childID)
			_, _ = h.Write([]byte{0})
			_, _ = h.Write(child)
			_, _ = h.Write([]byte{0})
		}
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

// BenchmarkIngestSourcesProviderBoundary measures one full 32-document hashing
// ingest at 256 dimensions with one and four collection workers. Stage shares
// are reported from the pipeline's wall counters.
func BenchmarkIngestSourcesProviderBoundary(b *testing.B) {
	sources := make([]SourceDocument, 32)
	for i := range sources {
		sources[i] = SourceDocument{
			ID:     []byte(fmt.Sprintf("bench-%d", i)),
			Fields: map[string]any{"body": "benchmark ingestion document with enough text for one chunk"},
		}
	}
	for _, workers := range []int{1, 4} {
		b.Run(fmt.Sprintf("workers_%d", workers), func(b *testing.B) {
			_, _, col := openIngestTestCollection(b, 256)
			cfg := ingestTestCfg(256)
			cfg.Concurrency = workers
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				start := time.Now()
				res, err := col.IngestSources(context.Background(), sources, cfg)
				elapsed := time.Since(start)
				if err != nil {
					b.Fatal(err)
				}
				b.ReportMetric(float64(len(sources))/elapsed.Seconds(), "docs/sec")
				b.ReportMetric(float64(res.EmbedNanos)/1e6, "embed-ms")
				stageTotal := res.ChunkNanos + res.EmbedNanos + res.IndexNanos
				if stageTotal > 0 {
					b.ReportMetric(float64(res.ChunkNanos)/float64(stageTotal)*100, "chunk-%")
					b.ReportMetric(float64(res.EmbedNanos)/float64(stageTotal)*100, "embed-%")
					b.ReportMetric(float64(res.IndexNanos)/float64(stageTotal)*100, "index-%")
				}
			}
		})
	}
}

// BenchmarkIngestSources10K measures the one-call chunk/embed/index path at
// the C8 before-state scale: 10,000 documents and the hashing embedder at
// 256 dimensions. Stage shares are reported from the pipeline's wall counters.
func BenchmarkIngestSources10K(b *testing.B) {
	_, _, col := openIngestTestCollection(b, 256)
	sources := make([]SourceDocument, 10_000)
	for i := range sources {
		sources[i] = SourceDocument{
			ID:     []byte(fmt.Sprintf("bench-%d", i)),
			Fields: map[string]any{"body": "benchmark ingestion document with enough text for one chunk"},
		}
	}
	cfg := ingestTestCfg(256)
	cfg.Concurrency = 4
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		start := time.Now()
		res, err := col.IngestSources(context.Background(), sources, cfg)
		elapsed := time.Since(start)
		if err != nil {
			b.Fatal(err)
		}
		b.ReportMetric(float64(len(sources))/elapsed.Seconds(), "docs/sec")
		stageTotal := res.ChunkNanos + res.EmbedNanos + res.IndexNanos
		if stageTotal > 0 {
			b.ReportMetric(float64(res.ChunkNanos)/float64(stageTotal)*100, "chunk-%")
			b.ReportMetric(float64(res.EmbedNanos)/float64(stageTotal)*100, "embed-%")
			b.ReportMetric(float64(res.IndexNanos)/float64(stageTotal)*100, "index-%")
		}
	}
}

// The later invalid parent must reject the whole batch before provider work or
// replacement of the earlier, otherwise compatible source.
func TestIngestSourcesColumnGraphParentShapeFailsClosedEntireBatch(t *testing.T) {
	const provider = "ingest-parent-shape-preflight-5275"
	var factories, calls atomic.Int32
	if err := embedding.DefaultRegistry().Register(provider, func(embedding.Config) (embedding.Embedder, error) {
		factories.Add(1)
		return outputFuncEmbedder{dims: 2, fn: func(texts [][]byte) [][]float32 {
			calls.Add(1)
			out := make([][]float32, len(texts))
			for i := range out {
				out[i] = []float32{1, 0}
			}
			return out
		}}, nil
	}); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	d, err := backenddb.Open(backenddb.Options{Dir: dir, CommandWAL: true, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	meta := &CollectionMeta{Name: "parent_shape", Options: CollectionOptions{ColumnStore: &ColumnStoreConfig{
		Enabled: true, RetainedPayload: ColumnRetainedPayloadFull, RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
		Columns: []ColumnStoreColumn{{Name: "embedding", Path: "embedding", ValueType: ColumnStoreValueFloat32Vector, VectorDims: 2, Owner: TypedStorageOwnerColumnPart}},
	}}, VectorIndexes: []VectorIndexDefinition{{Name: "embedding", Field: "embedding", Dimensions: 2, Metric: VectorMetricCosine, Strategy: VectorIndexStrategyColumnGraph}}}
	mgr := NewCollectionManager(d)
	if _, err = mgr.CreateCollection(meta); err != nil {
		t.Fatal(err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatal(err)
	}
	ids := [][]byte{[]byte("first"), []byte("later")}
	originals := [][]byte{[]byte(`{"body":"old first","embedding":[1,0]}`), []byte(`{"body":"old later","embedding":[0,1]}`)}
	if _, err = col.InsertBatch(ids, originals); err != nil {
		t.Fatal(err)
	}
	if err = col.Flush(); err != nil {
		t.Fatal(err)
	}
	// Deliberately stale handle state must not define the preflight schema.
	stale := col.currentMeta()
	stale.Options.ColumnStore = &ColumnStoreConfig{Enabled: true, Columns: []ColumnStoreColumn{{Name: "embedding", Path: "embedding", ValueType: ColumnStoreValueFloat32Vector, VectorDims: 2, Nullable: true}}}
	stale.VectorIndexes = []VectorIndexDefinition{{Name: "embedding", Field: "stale_field", Dimensions: 2}}
	col.setMeta(stale)
	before, ok := d.StateToken()
	if !ok {
		t.Fatal("missing initial state")
	}
	walBefore := ingestWALContents5275(t, dir)
	sources := []SourceDocument{
		{ID: ids[0], Fields: map[string]any{"body": "new first", "embedding": []float32{1, 0}}},
		{ID: ids[1], Fields: map[string]any{"body": "new later"}},
	}
	cfg := ingestTestCfg(2)
	cfg.Embedding.Provider = provider
	res, err := col.IngestSources(context.Background(), sources, cfg)
	var failure *IngestError
	if !errors.As(err, &failure) || failure.Stage != IngestStageStorage || failure.SourceIndex != 1 || string(failure.SourceID) != "later" || !errors.Is(err, ErrColumnDeclaredValueUnsupported) || !strings.Contains(err.Error(), `"embedding"`) || !strings.Contains(err.Error(), "incompatible source parent shape") {
		t.Fatalf("unexpected parent preflight result: %+v %v", failure, err)
	}
	if len(res.Ingested) != 0 || res.EmbedNanos != 0 || res.IndexNanos != 0 || factories.Load() != 0 || calls.Load() != 0 {
		t.Fatalf("preflight performed work: result=%+v factories=%d embeds=%d", res, factories.Load(), calls.Load())
	}
	after, ok := d.StateToken()
	if !ok || before != after {
		t.Fatalf("publication changed: before=%+v after=%+v", before, after)
	}
	if got := ingestWALContents5275(t, dir); !reflect.DeepEqual(got, walBefore) {
		t.Fatalf("WAL changed: before=%v after=%v", walBefore, got)
	}
	for i, id := range ids {
		got, getErr := col.Get(id)
		if getErr != nil || !bytes.Equal(got, originals[i]) {
			t.Fatalf("original %q changed: %s %v", id, got, getErr)
		}
		children, childErr := col.ChunkChildren(id)
		if childErr != nil || len(children) != 0 {
			t.Fatalf("children %q: %q %v", id, children, childErr)
		}
	}
	// A supplied, compatible parent vector is legitimate input; preflight must
	// preserve this existing supported ingestion behavior.
	res, err = col.IngestSources(context.Background(), sources[:1], cfg)
	if err != nil || len(res.Ingested) != 1 || calls.Load() != 1 {
		t.Fatalf("compatible parent rejected: %+v %v embeds=%d", res, err, calls.Load())
	}
}

func ingestWALContents5275(t *testing.T, dir string) map[string][32]byte {
	t.Helper()
	files, err := readIngestWALContents5275(dir, os.ReadFile)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("no WAL files observed")
	}
	return files
}

func readIngestWALContents5275(dir string, readFile func(string) ([]byte, error)) (map[string][32]byte, error) {
	files := map[string][32]byte{}
	err := filepath.WalkDir(dir, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		relative, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		if !strings.Contains(strings.ToLower(relative), "wal") {
			return nil
		}
		// This file coordinates journal ownership; it is not WAL data. Windows
		// holds an exclusive byte-range lock, so reading it would fail before
		// we could compare the actual journal bytes across a rejected ingest.
		if entry.Name() == "command-wal-journal-owner.lock" {
			return nil
		}
		raw, err := readFile(path)
		if err != nil {
			return err
		}
		files[relative] = sha256.Sum256(raw)
		return nil
	})
	return files, err
}

func TestIngestWALContents5275LockedOwnershipAndReadFailures(t *testing.T) {
	dir := t.TempDir()
	walDir := filepath.Join(dir, "wal")
	if err := os.Mkdir(walDir, 0o755); err != nil {
		t.Fatal(err)
	}
	segment := filepath.Join(walDir, "commit-l0-000001.log")
	lock := filepath.Join(walDir, "command-wal-journal-owner.lock")
	// Keep every non-lock file under observation, including unrecognized files.
	other := filepath.Join(walDir, "other.data")
	for path, raw := range map[string]string{segment: "journal bytes", lock: "lease", other: "other WAL bytes"} {
		if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	lockReads := 0
	readWithLockedOwner := func(path string) ([]byte, error) {
		if path == lock {
			lockReads++
			// Model Windows' mandatory byte-range lock without requiring Windows.
			return nil, &os.PathError{Op: "read", Path: path, Err: os.ErrPermission}
		}
		return os.ReadFile(path)
	}
	before, err := readIngestWALContents5275(dir, readWithLockedOwner)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][32]byte{
		filepath.Join("wal", filepath.Base(segment)): sha256.Sum256([]byte("journal bytes")),
		filepath.Join("wal", filepath.Base(other)):   sha256.Sum256([]byte("other WAL bytes")),
	}
	if lockReads != 0 || !reflect.DeepEqual(before, want) {
		t.Fatalf("WAL inventory=%v want=%v lock reads=%d", before, want, lockReads)
	}
	if err := os.WriteFile(segment, []byte("changed journal bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	after, err := readIngestWALContents5275(dir, readWithLockedOwner)
	if err != nil || reflect.DeepEqual(before, after) {
		t.Fatalf("WAL byte change was not observed: before=%v after=%v err=%v", before, after, err)
	}
	for _, denied := range []string{segment, other} {
		_, err := readIngestWALContents5275(dir, func(path string) ([]byte, error) {
			if path == denied {
				return nil, &os.PathError{Op: "read", Path: path, Err: os.ErrPermission}
			}
			return readWithLockedOwner(path)
		})
		if !errors.Is(err, os.ErrPermission) {
			t.Fatalf("WAL read failure for %q was hidden: %v", denied, err)
		}
	}
}

// Persist the path in the real catalog: mutating handle metadata cannot model
// an incompatible schema now that ingestion captures authoritative metadata.
func openIngestPathTestCollection5275(t *testing.T, field string) (*backenddb.DB, *Collection) {
	t.Helper()
	d, err := backenddb.Open(backenddb.Options{Dir: t.TempDir(), CommandWAL: true, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	mgr := NewCollectionManager(d)
	meta := &CollectionMeta{Name: "ingest_path", Options: CollectionOptions{ColumnStore: &ColumnStoreConfig{
		Enabled: true, RetainedPayload: ColumnRetainedPayloadFull, RetainedPayloadEncoding: ColumnRetainedPayloadEncodingJSON,
		Columns: []ColumnStoreColumn{{Name: "embedding", Path: field, ValueType: ColumnStoreValueFloat32Vector, VectorDims: 8, Owner: TypedStorageOwnerColumnPart}},
	}}, VectorIndexes: []VectorIndexDefinition{{Name: "embedding", Field: field, Dimensions: 8, Metric: VectorMetricCosine, Strategy: VectorIndexStrategyColumnGraph}}}
	if _, err = mgr.CreateCollection(meta); err != nil {
		t.Fatal(err)
	}
	col, err := mgr.OpenCollection(meta.Name)
	if err != nil {
		t.Fatal(err)
	}
	snap := d.AcquireSnapshot()
	if snap == nil {
		t.Fatal("missing catalog snapshot")
	}
	catalog, err := col.catalogForSnapshot(snap)
	_ = snap.Close()
	if err != nil || catalog == nil {
		t.Fatalf("capture actual path schema: %v", err)
	}
	def, ok := findVectorIndex(catalog.meta.VectorIndexes, "embedding")
	if !ok || def.Field != field {
		t.Fatalf("catalog path=%q want %q", def.Field, field)
	}
	before, ok := d.StateToken()
	if !ok {
		t.Fatal("missing preflight state")
	}
	t.Cleanup(func() {
		after, ok := d.StateToken()
		if !ok || before != after {
			t.Errorf("rejected path %q changed publication state: before=%+v after=%+v", field, before, after)
		}
	})
	return d, col
}

// Native handles have no legacy source-replacement owner. Preserve their early
// refusal even when native COW DDL is ahead of the facade/physical catalog.
func TestNativeIngestSourcesRefusesBeforeProviderWithoutEffects(t *testing.T) {
	for _, bufferedDDL := range []bool{false, true} {
		t.Run(fmt.Sprintf("buffered_scalar_ddl_%t", bufferedDDL), func(t *testing.T) {
			provider := fmt.Sprintf("native-ingest-refusal-5275-%t", bufferedDDL)
			var factories, calls atomic.Int32
			if err := embedding.DefaultRegistry().Register(provider, func(embedding.Config) (embedding.Embedder, error) {
				factories.Add(1)
				return outputFuncEmbedder{dims: 2, fn: func(texts [][]byte) [][]float32 {
					calls.Add(1)
					out := make([][]float32, len(texts))
					for i := range out {
						out[i] = []float32{1, 0}
					}
					return out
				}}, nil
			}); err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			owner, err := treedb.Open(nativeTypedGroupOptions(dir))
			if err != nil {
				t.Fatal(err)
			}
			backend, err := owner.NativeSemanticBackend()
			if err != nil {
				owner.Close()
				t.Fatal(err)
			}
			manager := NewCollectionManager(backend)
			t.Cleanup(func() {
				if manager != nil {
					manager.Close()
				}
				if owner != nil {
					owner.Close()
				}
			})
			meta := nativeOrdinaryPendingGraphMeta()
			if bufferedDDL {
				meta = CollectionMeta{Name: "docs"}
			}
			if _, err = manager.CreateCollection(&meta); err != nil {
				t.Fatal(err)
			}
			col, err := manager.OpenCollection(meta.Name)
			if err != nil {
				t.Fatal(err)
			}
			ids := [][]byte{[]byte("first"), []byte("later")}
			originals := [][]byte{[]byte(`{"body":"old first","embedding":[1,0]}`), []byte(`{"body":"old later","embedding":[0,1]}`)}
			if _, err = col.InsertBatch(ids, originals); err != nil {
				t.Fatal(err)
			}
			if err = owner.Checkpoint(); err != nil {
				t.Fatal(err)
			}
			if bufferedDDL {
				sibling, openErr := manager.OpenCollection(meta.Name)
				if openErr != nil {
					t.Fatal(openErr)
				}
				if _, err = sibling.CreateIndex(IndexDefinition{Name: "body", Field: "body", ValueType: IndexValueString}); err != nil {
					t.Fatal(err)
				}
			}
			held, err := col.nativeJSON.Capture(meta.Name)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { held.Close() })
			if bufferedDDL {
				if len(col.currentMeta().Indexes) != 0 || len(held.meta.Indexes) != 1 || held.meta.Indexes[0].Name != "body" {
					t.Fatal("test did not establish stale native handle metadata after DDL")
				}
				snap := backend.AcquireSnapshot()
				if snap == nil {
					t.Fatal("missing physical snapshot")
				}
				physical, captureErr := loadCollectionCatalog(snap, meta.Name)
				snap.Close()
				if captureErr != nil || physical == nil || len(physical.meta.Indexes) != 0 {
					t.Fatalf("DDL did not retain buffered schema cut: catalog=%+v err=%v", physical, captureErr)
				}
			}
			before, ok := backend.StateToken()
			if !ok {
				t.Fatal("missing initial publication state")
			}
			walBefore, nextLSN := ingestWALContents5275(t, dir), backend.CommandWALNextLSN()
			cfg := ingestTestCfg(2)
			cfg.VectorIndexName = "vec"
			cfg.Embedding.Provider = provider
			res, err := col.IngestSources(context.Background(), []SourceDocument{
				{ID: ids[0], Fields: map[string]any{"body": "replacement", "embedding": []float32{1, 0}}},
				{ID: ids[1], Fields: map[string]any{"body": "unembedded replacement"}},
			}, cfg)
			if !errors.Is(err, errCollectionDBNil) || err.Error() != "collections: db is nil" {
				t.Fatalf("native ingestion refusal changed: %v", err)
			}
			if len(res.Ingested) != 0 || res.ChunkNanos != 0 || res.EmbedNanos != 0 || res.IndexNanos != 0 || factories.Load() != 0 || calls.Load() != 0 {
				t.Fatalf("native refusal did work: result=%+v factories=%d embeds=%d", res, factories.Load(), calls.Load())
			}
			after, ok := backend.StateToken()
			if !ok || after != before || backend.CommandWALNextLSN() != nextLSN || !reflect.DeepEqual(walBefore, ingestWALContents5275(t, dir)) {
				t.Fatal("native refusal changed physical publication or WAL")
			}
			current, err := col.nativeJSON.Capture(meta.Name)
			if err != nil {
				t.Fatal(err)
			}
			if current.capture.LogicalSequence() != held.capture.LogicalSequence() || current.collection.incarnation != held.collection.incarnation || current.collection.documentGeneration != held.collection.documentGeneration || !nativeIndexLogicalMetaEqual(current.meta, held.meta) {
				current.Close()
				t.Fatal("native refusal changed logical publication or schema")
			}
			if err = current.Close(); err != nil {
				t.Fatal(err)
			}
			verify := func(c *Collection) {
				t.Helper()
				for i, id := range ids {
					got, getErr := c.Get(id)
					if getErr != nil || !bytes.Equal(got, originals[i]) {
						t.Fatalf("original %q changed: %s %v", id, got, getErr)
					}
					child, childErr := c.Get(append(append([]byte(nil), id...), []byte("#0")...))
					if childErr != nil || child != nil {
						t.Fatalf("native refusal created child for %q: %s %v", id, child, childErr)
					}
				}
			}
			verify(col)
			if err = held.Close(); err != nil {
				t.Fatal(err)
			}
			if err = manager.Close(); err != nil {
				t.Fatal(err)
			}
			manager = nil
			if err = owner.Close(); err != nil {
				t.Fatal(err)
			}
			owner = nil
			owner, err = treedb.Open(nativeTypedGroupOptions(dir))
			if err != nil {
				t.Fatal(err)
			}
			backend, err = owner.NativeSemanticBackend()
			if err != nil {
				t.Fatal(err)
			}
			manager = NewCollectionManager(backend)
			reopened, err := manager.OpenCollection(meta.Name)
			if err != nil {
				t.Fatal(err)
			}
			verify(reopened)
			reopenedMeta := reopened.Meta()
			if bufferedDDL && (len(reopenedMeta.Indexes) != 1 || reopenedMeta.Indexes[0].Name != "body") {
				t.Fatalf("reopen lost accepted native DDL: %+v", reopenedMeta)
			}
		})
	}
}
