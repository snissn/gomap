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
)

const (
	storagefuzzCrashChildEnv  = "TREEDB_STORAGEFUZZ_CRASH_CHILD"
	storagefuzzCrashDirEnv    = "TREEDB_STORAGEFUZZ_CRASH_DIR"
	storagefuzzCrashModeEnv   = "TREEDB_STORAGEFUZZ_CRASH_MODE"
	storagefuzzCrashColName   = "sf_crash_buffered_relaxed"
	storagefuzzCrashReadyLine = "STORAGEFUZZ_CRASH_READY"
)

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

	groups := []string{"g0", "g1", "g2", "g3"}
	scores := []int64{10, 20, 30, 40}

	// Durable baseline checkpointed before buffered relaxed phase.
	baseIDs := make([][]byte, 12)
	baseDocs := make([][]byte, 12)
	for i := 0; i < 12; i++ {
		d := storagefuzzDoc{
			ID:       fmt.Sprintf("c-%03d", i),
			Group:    groups[i%len(groups)],
			Score:    scores[i%len(scores)],
			Priority: int64(100 - i),
			Tag:      int64(i + 1),
		}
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
		// Stage uncheckpointed buffered TD1I inserts + updates across new template shapes.
		addIDs := make([][]byte, 6)
		addDocs := make([][]byte, 6)
		for i := 0; i < 6; i++ {
			id := fmt.Sprintf("c-%03d", 12+i)
			d := storagefuzzDoc{
				ID:       id,
				Group:    groups[(12+i)%len(groups)],
				Score:    scores[(12+i)%len(scores)],
				Priority: int64(200 + i),
				Tag:      int64(100 + i),
				Extra:    fmt.Sprintf("live-%d", i),
			}
			addIDs[i] = []byte(id)
			addDocs[i] = mustEncodeTemplateV1JSON(t, string(d.canonicalJSON()))
		}
		if _, err := col.InsertBatch(addIDs, addDocs); err != nil {
			t.Fatalf("child buffered TD1I InsertBatch: %v", err)
		}
		assertStoragefuzzBufferedTD1IActive(t, col, "child uncheckpointed TD1I")
		fmt.Println(storagefuzzCrashReadyLine)
		// Keep doing small buffered TD1I mutations until SIGKILL arrives.
		for step := 0; step < 500; step++ {
			id := fmt.Sprintf("c-%03d", 18+(step%10))
			d := storagefuzzDoc{
				ID:       id,
				Group:    groups[step%len(groups)],
				Score:    scores[step%len(scores)],
				Priority: int64(300 + step),
				Tag:      int64(500 + step),
				Extra:    fmt.Sprintf("loop-%d", step),
			}
			_, _ = col.DeleteDocument([]byte(id))
			_, _ = col.InsertBatch([][]byte{[]byte(id)}, [][]byte{mustEncodeTemplateV1JSON(t, string(d.canonicalJSON()))})
			time.Sleep(2 * time.Millisecond)
		}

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

			groups := []string{"g0", "g1", "g2", "g3"}
			scores := []int64{10, 20, 30, 40}
			wantByGroup := make(map[string]map[string]struct{}, len(groups))
			wantByScore := make(map[int64]map[string]struct{}, len(scores))
			for _, g := range groups {
				wantByGroup[g] = make(map[string]struct{})
			}
			for _, s := range scores {
				wantByScore[s] = make(map[string]struct{})
			}

			surviving := make(map[string]storagefuzzDoc)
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
				wantByGroup[doc.Group][id] = struct{}{}
				wantByScore[doc.Score][id] = struct{}{}
			}

			// Verify durable baseline survival invariants.
			if mode == "buffered_td1i" {
				for i := 0; i < 12; i++ {
					id := fmt.Sprintf("c-%03d", i)
					if _, ok := surviving[id]; !ok {
						t.Fatalf("durable baseline doc %s lost after SIGKILL", id)
					}
				}
			} else {
				// In buffered_deletes, c-008..c-010 were never targeted for delete (c-011 had lowest priority 89).
				for i := 8; i <= 10; i++ {
					id := fmt.Sprintf("c-%03d", i)
					if _, ok := surviving[id]; !ok {
						t.Fatalf("untouched baseline doc %s lost after SIGKILL", id)
					}
				}
			}

			if est, err := col.EstimatedDocumentCount(); err != nil {
				t.Fatalf("reopen EstimatedDocumentCount: %v", err)
			} else if est != int64(len(surviving)) {
				t.Fatalf("reopen EstimatedDocumentCount=%d, want %d", est, len(surviving))
			}

			// Verify strict primary vs secondary index parity after SIGKILL recovery.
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
