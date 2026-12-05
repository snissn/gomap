//go:build linux || darwin

package collections

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/storagefuzz"
)

const (
	storagefuzzCrashChildEnv  = "TREEDB_STORAGEFUZZ_CRASH_CHILD"
	storagefuzzCrashDirEnv    = "TREEDB_STORAGEFUZZ_CRASH_DIR"
	storagefuzzCrashModeEnv   = "TREEDB_STORAGEFUZZ_CRASH_MODE"
	storagefuzzCrashColName   = "sf_crash_buffered_relaxed"
	storagefuzzCrashReadyLine = "STORAGEFUZZ_CRASH_READY"
	storagefuzzCrashLoopSteps = 500
)

var (
	storagefuzzCrashGroups = []string{"g0", "g1", "g2", "g3"}
	storagefuzzCrashScores = []int64{10, 20, 30, 40}
)

func storagefuzzCrashBaselineDocs() []storagefuzzDoc {
	docs := make([]storagefuzzDoc, 12)
	for i := 0; i < 12; i++ {
		docs[i] = storagefuzzDoc{
			ID:       fmt.Sprintf("c-%03d", i),
			Group:    storagefuzzCrashGroups[i%len(storagefuzzCrashGroups)],
			Score:    storagefuzzCrashScores[i%len(storagefuzzCrashScores)],
			Priority: int64(100 - i),
			Tag:      int64(i + 1),
		}
	}
	return docs
}

func storagefuzzCrashTD1IAddBatchDocs() []storagefuzzDoc {
	docs := make([]storagefuzzDoc, 6)
	for i := 0; i < 6; i++ {
		docs[i] = storagefuzzDoc{
			ID:       fmt.Sprintf("c-%03d", 12+i),
			Group:    storagefuzzCrashGroups[(12+i)%len(storagefuzzCrashGroups)],
			Score:    storagefuzzCrashScores[(12+i)%len(storagefuzzCrashScores)],
			Priority: int64(200 + i),
			Tag:      int64(100 + i),
			Extra:    fmt.Sprintf("live-%d", i),
		}
	}
	return docs
}

func storagefuzzCrashTD1ILoopDoc(step int) storagefuzzDoc {
	return storagefuzzDoc{
		ID:       fmt.Sprintf("c-%03d", 18+(step%10)),
		Group:    storagefuzzCrashGroups[step%len(storagefuzzCrashGroups)],
		Score:    storagefuzzCrashScores[step%len(storagefuzzCrashScores)],
		Priority: int64(300 + step),
		Tag:      int64(500 + step),
		Extra:    fmt.Sprintf("loop-%d", step),
	}
}

// buildStoragefuzzCrashOracle constructs the exact whole-history oracle for the
// deterministic child workload so SIGKILL recovery validates all-or-nothing
// atomic InsertBatch / DeleteBatch outcomes and strict prefix ordering.
func buildStoragefuzzCrashOracle(mode string) *storagefuzz.HistoryOracle {
	oracle := storagefuzz.NewHistoryOracle()
	baseDocs := storagefuzzCrashBaselineDocs()
	oracle.RecordWrite("baseline_insert_batch_12", true, func(m *storagefuzz.Model) {
		for _, d := range baseDocs {
			m.Set([]byte(d.ID), d.canonicalJSON())
		}
	})
	oracle.RecordBarrier("baseline_checkpoint")

	switch mode {
	case "buffered_td1i":
		addDocs := storagefuzzCrashTD1IAddBatchDocs()
		// Atomic 6-doc InsertBatch: crash recovery must observe all 6 or none.
		oracle.RecordWrite("td1i_insert_batch_6", false, func(m *storagefuzz.Model) {
			for _, d := range addDocs {
				m.Set([]byte(d.ID), d.canonicalJSON())
			}
		})
		for step := 0; step < storagefuzzCrashLoopSteps; step++ {
			d := storagefuzzCrashTD1ILoopDoc(step)
			oracle.RecordDelete([]byte(d.ID), false)
			oracle.RecordSet([]byte(d.ID), d.canonicalJSON(), false)
		}

	case "buffered_deletes":
		// 1. FindAndModify(Remove: true, Sort: priority ASC) removes c-011 (priority 89).
		oracle.RecordDelete([]byte("c-011"), false)
		// 2. DeleteDocument("c-000").
		oracle.RecordDelete([]byte("c-000"), false)
		// 3. Atomic 2-ID DeleteBatch(["c-001", "c-002"]): crash recovery must observe both deleted or neither.
		oracle.RecordWrite("delete_batch_2", false, func(m *storagefuzz.Model) {
			m.Delete([]byte("c-001"))
			m.Delete([]byte("c-002"))
		})
		// 4. Subsequent single-doc buffered deletes c-003..c-007.
		for i := 3; i < 8; i++ {
			oracle.RecordDelete([]byte(fmt.Sprintf("c-%03d", i)), false)
		}
	}

	return oracle
}

func runStoragefuzzCrashChild(t *testing.T, dir, mode string) {
	ctx := context.Background()
	db, err := backenddb.Open(backenddb.Options{
		Dir:        dir,
		CommandWAL: true,
		Durability: backenddb.DurabilityWALOnRelaxed,
	})
	if err != nil {
		t.Fatalf("child backenddb.Open: %v", err)
	}
	mgr := NewCollectionManager(db)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name: storagefuzzCrashColName,
		Options: CollectionOptions{
			DocumentFormat:                   DocumentFormatTemplateV1,
			BufferedIndexedWrites:            true,
			DisableBufferedIndexedAsyncFlush: true,
		},
		Indexes: []IndexDefinition{
			{Name: "group_1", Field: "group", ValueType: IndexValueBSONOrderedV2},
			{Name: "score_1", Field: "score", ValueType: IndexValueBSONOrderedV2},
		},
	}); err != nil {
		t.Fatalf("child CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection(storagefuzzCrashColName)
	if err != nil {
		t.Fatalf("child OpenCollection: %v", err)
	}

	// Durable baseline checkpointed before buffered relaxed phase.
	baseStructs := storagefuzzCrashBaselineDocs()
	baseIDs := make([][]byte, len(baseStructs))
	baseDocs := make([][]byte, len(baseStructs))
	for i, d := range baseStructs {
		baseIDs[i] = []byte(d.ID)
		baseDocs[i] = mustEncodeTemplateV1JSON(t, string(d.canonicalJSON()))
	}
	if _, err := col.InsertBatch(baseIDs, baseDocs); err != nil {
		t.Fatalf("child baseline InsertBatch: %v", err)
	}
	assertStoragefuzzBufferedTD1IActive(t, col, "child baseline TD1I")
	if err := col.Flush(); err != nil {
		t.Fatalf("child baseline Flush: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("child baseline Checkpoint: %v", err)
	}

	switch mode {
	case "buffered_td1i":
		// Stage uncheckpointed atomic 6-doc buffered TD1I InsertBatch across new template shapes.
		addStructs := storagefuzzCrashTD1IAddBatchDocs()
		addIDs := make([][]byte, len(addStructs))
		addDocs := make([][]byte, len(addStructs))
		for i, d := range addStructs {
			addIDs[i] = []byte(d.ID)
			addDocs[i] = mustEncodeTemplateV1JSON(t, string(d.canonicalJSON()))
		}
		if _, err := col.InsertBatch(addIDs, addDocs); err != nil {
			t.Fatalf("child buffered TD1I InsertBatch: %v", err)
		}
		assertStoragefuzzBufferedTD1IActive(t, col, "child uncheckpointed TD1I")
		fmt.Println(storagefuzzCrashReadyLine)
		// Keep doing small buffered TD1I mutations until SIGKILL arrives.
		for step := 0; step < storagefuzzCrashLoopSteps; step++ {
			d := storagefuzzCrashTD1ILoopDoc(step)
			_, _ = col.DeleteDocument([]byte(d.ID))
			_, _ = col.InsertBatch([][]byte{[]byte(d.ID)}, [][]byte{mustEncodeTemplateV1JSON(t, string(d.canonicalJSON()))})
			time.Sleep(2 * time.Millisecond)
		}
		time.Sleep(30 * time.Second)

	case "buffered_deletes":
		// Stage uncheckpointed buffered deletes (FindAndModify Remove + DeleteDocument + DeleteBatch).
		if res, err := col.FindAndModify(ctx, FindAndModifyRequest{
			Sort:   &FindAndModifySort{Field: "priority", Descending: false},
			Remove: true,
		}); err != nil || !res.Found {
			t.Fatalf("child FindAndModify(Remove): (%+v, %v)", res, err)
		}
		if deleted, err := col.DeleteDocument([]byte("c-000")); err != nil || !deleted {
			t.Fatalf("child DeleteDocument(c-000): (%v, %v)", deleted, err)
		}
		if n, err := col.DeleteBatch([][]byte{[]byte("c-001"), []byte("c-002")}); err != nil || n != 2 {
			t.Fatalf("child DeleteBatch: (%d, %v)", n, err)
		}
		assertStoragefuzzBufferedDeletesActive(t, col, "child uncheckpointed buffered deletes")
		fmt.Println(storagefuzzCrashReadyLine)
		// Continue issuing buffered deletes until SIGKILL arrives.
		for i := 3; i < 8; i++ {
			_, _ = col.DeleteDocument([]byte(fmt.Sprintf("c-%03d", i)))
			time.Sleep(5 * time.Millisecond)
		}
		time.Sleep(30 * time.Second)

	default:
		t.Fatalf("unknown crash mode %q", mode)
	}
}

func TestStorageCollectionsBufferedCrashReopen(t *testing.T) {
	if os.Getenv(storagefuzzCrashChildEnv) == "1" {
		runStoragefuzzCrashChild(t, os.Getenv(storagefuzzCrashDirEnv), os.Getenv(storagefuzzCrashModeEnv))
		return
	}

	modes := []string{"buffered_td1i", "buffered_deletes"}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestStorageCollectionsBufferedCrashReopen$")
			cmd.Env = append(os.Environ(),
				storagefuzzCrashChildEnv+"=1",
				storagefuzzCrashDirEnv+"="+dir,
				storagefuzzCrashModeEnv+"="+mode,
			)
			stdout, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatalf("StdoutPipe: %v", err)
			}
			cmd.Stderr = os.Stderr
			if err := cmd.Start(); err != nil {
				t.Fatalf("start crash child: %v", err)
			}

			readyCh := make(chan bool, 1)
			go func() {
				scanner := bufio.NewScanner(stdout)
				for scanner.Scan() {
					if scanner.Text() == storagefuzzCrashReadyLine {
						readyCh <- true
						return
					}
				}
				readyCh <- false
			}()

			select {
			case ok := <-readyCh:
				if !ok {
					_ = cmd.Process.Kill()
					_ = cmd.Wait()
					t.Fatalf("child exited before signaling %s", storagefuzzCrashReadyLine)
				}
			case <-time.After(15 * time.Second):
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
				t.Fatalf("timed out waiting for child %s", storagefuzzCrashReadyLine)
			}

			// Send SIGKILL to simulate sudden process crash with uncheckpointed buffered relaxed writes.
			if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
				_ = cmd.Wait()
				t.Fatalf("SIGKILL child: %v", err)
			}
			waitErr := cmd.Wait()
			var exitErr *exec.ExitError
			if !errors.As(waitErr, &exitErr) {
				t.Fatalf("expected ExitError from SIGKILL, got %v", waitErr)
			}
			ws, ok := exitErr.Sys().(syscall.WaitStatus)
			if !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
				t.Fatalf("expected child terminated by SIGKILL, got wait status %v (ok=%v)", ws, ok)
			}

			// Reopen after SIGKILL and validate zero corruption + strict primary/secondary parity.
			reopenedDB, err := backenddb.Open(backenddb.Options{
				Dir:        dir,
				CommandWAL: true,
				Durability: backenddb.DurabilityWALOnRelaxed,
			})
			if err != nil {
				t.Fatalf("reopen after SIGKILL: %v", err)
			}
			reopenedMgr := NewCollectionManager(reopenedDB)
			defer func() {
				if err := reopenedMgr.Close(); err != nil {
					t.Errorf("reopenedMgr.Close: %v", err)
				}
				if err := reopenedDB.Close(); err != nil {
					t.Errorf("reopenedDB.Close: %v", err)
				}
			}()

			col, err := reopenedMgr.OpenCollection(storagefuzzCrashColName)
			if err != nil {
				t.Fatalf("OpenCollection after SIGKILL: %v", err)
			}
			mat, err := col.NewStoredDocumentJSONMaterializer()
			if err != nil {
				t.Fatalf("NewStoredDocumentJSONMaterializer after SIGKILL: %v", err)
			}
			defer func() { _ = mat.Close() }()

			groups := storagefuzzCrashGroups
			scores := storagefuzzCrashScores
			wantByGroup := make(map[string]map[string]struct{}, len(groups))
			wantByScore := make(map[int64]map[string]struct{}, len(scores))
			for _, g := range groups {
				wantByGroup[g] = make(map[string]struct{})
			}
			for _, s := range scores {
				wantByScore[s] = make(map[string]struct{})
			}

			surviving := make(map[string]storagefuzzDoc)
			gotMap := make(map[string][]byte)
			for i := 0; i < 32; i++ {
				id := fmt.Sprintf("c-%03d", i)
				raw, found, err := col.GetInto([]byte(id), nil)
				if err != nil {
					t.Fatalf("reopen GetInto(%s): %v", id, err)
				}
				if !found {
					continue
				}
				jsonBytes, err := mat.MaterializeJSONInto(nil, raw)
				if err != nil {
					t.Fatalf("reopen MaterializeJSONInto(%s): %v", id, err)
				}
				doc := mustParseStoragefuzzDoc(t, jsonBytes)
				if doc.ID != id {
					t.Fatalf("reopen doc _id=%q, want %q", doc.ID, id)
				}
				surviving[id] = doc
				gotMap[id] = doc.canonicalJSON()
				wantByGroup[doc.Group][id] = struct{}{}
				wantByScore[doc.Score][id] = struct{}{}
			}

			// Validate recovered documents against the exact legal atomic batch outcomes
			// (all-or-nothing InsertBatch / DeleteBatch and strict whole-history prefix order).
			crashOracle := buildStoragefuzzCrashOracle(mode)
			if err := crashOracle.ValidateRecovered(gotMap, storagefuzz.RecoveryCrash); err != nil {
				t.Fatalf("SIGKILL recovery violated atomic batch / whole-history prefix invariants: %v", err)
			}

			// Explicit atomic batch boundary assertions for clear diagnostics.
			if mode == "buffered_td1i" {
				addPresent := 0
				for _, d := range storagefuzzCrashTD1IAddBatchDocs() {
					if _, ok := surviving[d.ID]; ok {
						addPresent++
					}
				}
				if addPresent != 0 && addPresent != 6 {
					t.Fatalf("partial atomic InsertBatch recovered after SIGKILL: %d of 6 docs present", addPresent)
				}
			} else {
				_, has001 := surviving["c-001"]
				_, has002 := surviving["c-002"]
				if has001 != has002 {
					t.Fatalf("partial atomic DeleteBatch recovered after SIGKILL: c-001 present=%v c-002 present=%v", has001, has002)
				}
			}

			if est, err := col.EstimatedDocumentCount(); err != nil {
				t.Fatalf("reopen EstimatedDocumentCount: %v", err)
			} else if est != int64(len(surviving)) {
				t.Fatalf("reopen EstimatedDocumentCount=%d, want %d", est, len(surviving))
			}

			// Verify strict primary vs secondary index parity against the validated legal atomic state.
			for _, g := range groups {
				idxIDs, err := col.FindByIndexValue("group_1", g)
				if err != nil {
					t.Fatalf("reopen FindByIndexValue(group_1=%q): %v", g, err)
				}
				assertIndexSetEquals(t, "sigkill_reopen:group_1="+g, idxIDs, wantByGroup[g])
			}
			for _, s := range scores {
				idxIDs, err := col.FindByIndexValue("score_1", s)
				if err != nil {
					t.Fatalf("reopen FindByIndexValue(score_1=%d): %v", s, err)
				}
				assertIndexSetEquals(t, fmt.Sprintf("sigkill_reopen:score_1=%d", s), idxIDs, wantByScore[s])
			}

			if err := col.Flush(); err != nil {
				t.Fatalf("reopen Flush: %v", err)
			}
		})
	}
}
