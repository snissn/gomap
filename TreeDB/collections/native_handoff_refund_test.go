package collections

import (
	"fmt"
	"strconv"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
)

// TestNativeHandoffRefundsUnusedPromiseWhileReadersRetainOldCuts verifies that
// after an accepted COW handoff completes, unused nativeEngineBuild handoff
// promise (~1.2 MiB for 4 domains under default MaxSources=32) is immediately
// returned to the maintenance budget even while active readers retain earlier
// cuts and prevent asynchronous last-reference cleanup from draining them.
func TestNativeHandoffRefundsUnusedPromiseWhileReadersRetainOldCuts(t *testing.T) {
	t.Setenv("TREEDB_DISABLE_VLOG_GENERATION_LOOP", "1")
	dir := t.TempDir()
	limits := treedb.DefaultCOWMemtableLimits()
	limits.MaxInFlightBytes = 8 << 20 // 4 MiB maintenance tranche
	limits.MaxTotalBytes = 16 << 20
	limits.MaxRetiredBytes = 16 << 20
	limits.MaxGenerationBytes = 512 << 10

	opts := treedb.OptionsFor(treedb.ProfileNoWALFast, dir)
	opts.MemtableMode = "cow_btree"
	opts.COWMemtableLimits = limits
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1

	database, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() {
		if database != nil {
			if err := database.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		}
	}()

	handle, err := database.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("NativeSemanticBackend: %v", err)
	}
	manager := NewCollectionManager(handle)
	defer func() {
		if manager != nil {
			if err := manager.Close(); err != nil {
				t.Errorf("manager.Close: %v", err)
			}
		}
	}()

	_, err = manager.CreateCollection(&CollectionMeta{
		Name: "users",
		Indexes: []IndexDefinition{
			{Name: "age_1", Field: "age", ValueType: IndexValueInt64},
			{Name: "email_1", Field: "email", ValueType: IndexValueString, Unique: true},
			{Name: "city_1", Field: "city", ValueType: IndexValueString},
		},
	})
	if err != nil {
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := manager.OpenCollection("users")
	if err != nil {
		t.Fatalf("OpenCollection: %v", err)
	}

	const checkpoints = 4
	var heldReads []*NativeJSONRead
	defer func() {
		for _, r := range heldReads {
			if err := r.Close(); err != nil {
				t.Errorf("read.Close: %v", err)
			}
		}
	}()

	maintUsed := func() uint64 {
		t.Helper()
		raw := database.Stats()["treedb.cache.cow.maintenance_used_bytes"]
		v, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			t.Fatalf("parse maintenance_used_bytes=%q: %v", raw, err)
		}
		return v
	}

	var prevUsed uint64
	for round := 0; round < checkpoints; round++ {
		ids := make([][]byte, 20)
		docs := make([][]byte, 20)
		for i := range ids {
			n := round*20 + i
			ids[i] = []byte(fmt.Sprintf("doc-%05d", n))
			docs[i] = []byte(fmt.Sprintf(`{"age":%d,"email":"u%05d@example.com","city":"city-%d"}`, 20+(n%50), n, n%8))
		}
		if _, err := col.InsertBatch(ids, docs); err != nil {
			t.Fatalf("round %d InsertBatch: %v", round, err)
		}
		// Hold a reader on the pre-checkpoint cut so old.frozenSemanticRootSet
		// cannot drain via asynchronous semantic cleanup until test teardown.
		read, err := col.nativeJSON.Capture("users")
		if err != nil {
			t.Fatalf("round %d Capture: %v", round, err)
		}
		heldReads = append(heldReads, read)

		if err := database.Checkpoint(); err != nil {
			t.Fatalf("round %d Checkpoint with %d retained cuts (maintUsed=%d) failed: %v", round, len(heldReads), maintUsed(), err)
		}
		if err := handle.JoinNativeSemanticCleanupForTest(); err != nil {
			t.Fatalf("round %d join semantic cleanup: %v", round, err)
		}
		used := maintUsed()
		// Without immediate handoff promise refund, each retained cut holds an
		// extra ~1.2 MiB unused handoff promise (~1.8 MiB/cut total), exhausting
		// the 4 MiB maintenance tranche by round 2. With CompleteHandoff()
		// shrinking to floor, each retained cut adds < 900 KiB.
		if round > 0 && used > prevUsed && used-prevUsed > 900<<10 {
			t.Fatalf("round %d maintenance_used_bytes jumped by %d bytes (from %d to %d): unused handoff promise not refunded",
				round, used-prevUsed, prevUsed, used)
		}
		prevUsed = used
	}

	// Release all held reads, verify read-back, close, and reopen cleanly.
	for _, r := range heldReads {
		if err := r.Close(); err != nil {
			t.Fatalf("read.Close: %v", err)
		}
	}
	heldReads = nil

	for _, id := range []string{"doc-00000", "doc-00040", "doc-00079"} {
		got, err := col.Get([]byte(id))
		if err != nil || len(got) == 0 {
			t.Fatalf("Get(%q) before reopen: len=%d err=%v", id, len(got), err)
		}
	}
	if err := manager.Close(); err != nil {
		t.Fatalf("manager.Close: %v", err)
	}
	manager = nil
	if err := database.Close(); err != nil {
		t.Fatalf("database.Close: %v", err)
	}
	database = nil

	reopened, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Errorf("reopened.Close: %v", err)
		}
	}()
	reopenedHandle, err := reopened.NativeSemanticBackend()
	if err != nil {
		t.Fatalf("reopened NativeSemanticBackend: %v", err)
	}
	reopenedMgr := NewCollectionManager(reopenedHandle)
	defer func() {
		if err := reopenedMgr.Close(); err != nil {
			t.Errorf("reopenedMgr.Close: %v", err)
		}
	}()
	reopenedCol, err := reopenedMgr.OpenCollection("users")
	if err != nil {
		t.Fatalf("reopened OpenCollection: %v", err)
	}
	for _, id := range []string{"doc-00000", "doc-00040", "doc-00079"} {
		got, err := reopenedCol.Get([]byte(id))
		if err != nil || len(got) == 0 {
			t.Fatalf("Get(%q) after reopen: len=%d err=%v", id, len(got), err)
		}
	}
}
