package collections

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/typedcolumn"
	"github.com/snissn/gomap/TreeDB/page"
)

func TestWriteColumnAssetStreamToManagerChecksumParityAndRollback(t *testing.T) {
	rootDir := t.TempDir()
	cfg := ColumnStoreConfig{
		AssetManager: &ColumnAssetManagerConfig{
			Kind:              ColumnAssetManagerValueLogShaped,
			IsolatedNamespace: true,
			Namespace:         "stream-test",
		},
	}

	// 1. Mid-stream error on a newly created segment removes the orphan file.
	boom := errors.New("injected stream failure")
	_, err := writeColumnAssetStreamToManager(rootDir, cfg, ColumnAssetKindQueryReadyBase, 1, 1, func(rw ColumnAssetStreamReadWriter) (int64, error) {
		if _, werr := rw.WriteAt([]byte("partial-orphan-bytes"), 0); werr != nil {
			return 0, werr
		}
		return 0, boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("expected boom error, got %v", err)
	}
	segPath, err := columnAssetSegmentPath(rootDir, ColumnAssetRef{
		Kind:       ColumnAssetKindQueryReadyBase,
		Namespace:  cfg.AssetManager.Namespace,
		Generation: 1,
		PartID:     1,
		FileID:     columnAssetM12ASegmentFileID,
	})
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}
	if _, statErr := os.Stat(segPath); !os.IsNotExist(statErr) {
		t.Fatalf("newly created segment should be removed on stream error, statErr=%v", statErr)
	}

	// 2. Successful multi-chunk stream matches page.Checksum(payload) exactly.
	payload := bytes.Repeat([]byte("TreeDB-Streaming-QRBG-Payload-0123456789!"), 20000) // ~820 KiB (> 256 KiB chunk)
	ref, err := writeColumnAssetStreamToManager(rootDir, cfg, ColumnAssetKindQueryReadyBase, 2, 1, func(rw ColumnAssetStreamReadWriter) (int64, error) {
		const step = 65536
		for off := 0; off < len(payload); off += step {
			end := min(off+step, len(payload))
			if _, werr := rw.WriteAt(payload[off:end], int64(off)); werr != nil {
				return 0, werr
			}
		}
		return int64(len(payload)), nil
	})
	if err != nil {
		t.Fatalf("writeColumnAssetStreamToManager success: %v", err)
	}
	if got, want := ref.Checksum, page.Checksum(payload); got != want {
		t.Fatalf("stream checksum=0x%x want page.Checksum=0x%x", got, want)
	}
	if got, want := ref.Length, int64(len(payload)); got != want {
		t.Fatalf("stream length=%d want %d", got, want)
	}
	infoBefore, err := os.Stat(segPath)
	if err != nil {
		t.Fatalf("stat segment after success: %v", err)
	}

	// 3. Mid-stream error appending to an existing segment truncates cleanly back to rollbackOffset.
	_, err = writeColumnAssetStreamToManager(rootDir, cfg, ColumnAssetKindQueryReadyBase, 3, 1, func(rw ColumnAssetStreamReadWriter) (int64, error) {
		if _, werr := rw.WriteAt(bytes.Repeat([]byte("x"), 16384), 0); werr != nil {
			return 0, werr
		}
		return 0, boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("expected boom error on existing segment, got %v", err)
	}
	infoAfter, err := os.Stat(segPath)
	if err != nil {
		t.Fatalf("stat segment after rollback: %v", err)
	}
	if infoAfter.Size() != infoBefore.Size() {
		t.Fatalf("existing segment size after rollback=%d want %d", infoAfter.Size(), infoBefore.Size())
	}
}

func TestPrepareQueryReadyColumnGenerationAdmitsStreamingBudgetBelowInMemoryPeak(t *testing.T) {
	if !typedcolumn.QueryReadyGenerationFileOpenSupported() {
		t.Skip("query-ready generation file open requires read-only mmap support")
	}
	batches := make([][]columnPhysicalJSONBenchParityEventP0, 6)
	for b := range batches {
		batch := make([]columnPhysicalJSONBenchParityEventP0, 200)
		for i := range batch {
			batch[i] = columnPhysicalJSONBenchParityEventP0{
				ID:         fmt.Sprintf("doc-%02d-%04d", b, i),
				Kind:       "commit",
				Operation:  "create",
				Collection: "app.bsky.feed.post",
				Did:        fmt.Sprintf("did:plc:batch-%02d-user-%06d-padding-for-dict", b, i),
				TimeUS:     int64(1_700_000_000_000_000 + b*1000 + i),
			}
		}
		batches[b] = batch
	}
	_, collection, closeFn, refs := openColumnPhysicalJSONBenchTypedColumnPartBatches1947(t, batches)
	defer closeFn()

	// Compute independent streamed and buffered estimates directly from the source refs.
	rootDir := collection.db.ColumnAssetRootDir()
	var maxGen uint64
	for _, ref := range refs {
		if ref.Generation > maxGen {
			maxGen = ref.Generation
		}
	}
	id := typedcolumn.QueryReadyBaseIdentity{Generation: maxGen, SchemaHash: sha256.Sum256([]byte("independent-streaming-budget"))}
	planner, err := typedcolumn.NewQueryReadyBaseStreamingPlanner(id, len(refs))
	if err != nil {
		t.Fatalf("NewQueryReadyBaseStreamingPlanner: %v", err)
	}
	planner.SetMaxEmitWorkers(1)
	var maxRefLen int64
	var rowBase int64
	for _, ref := range refs {
		if ref.Length > maxRefLen {
			maxRefLen = ref.Length
		}
		payload, rerr := readColumnPhysicalAssetFromManager(rootDir, ref)
		if rerr != nil {
			t.Fatalf("readColumnPhysicalAssetFromManager: %v", rerr)
		}
		img, derr := typedcolumn.ParseColumnPartImage(payload)
		if derr != nil {
			t.Fatalf("ParseColumnPartImage: %v", derr)
		}
		if aerr := planner.Add(typedcolumn.QueryReadyBasePartInput{
			SourceGeneration: ref.Generation,
			Image:            img,
			PrimaryIDMode:    typedcolumn.QueryReadyPrimaryIDDensePartLocal,
			PrimaryIDBase:    rowBase,
		}); aerr != nil {
			t.Fatalf("planner.Add: %v", aerr)
		}
		rowBase += int64(img.Rows)
	}
	plan, err := planner.Finish()
	if err != nil {
		t.Fatalf("planner.Finish: %v", err)
	}
	streamedEst, err := plan.EstimatedStreamingFilePeakBytes()
	if err != nil {
		t.Fatalf("EstimatedStreamingFilePeakBytes: %v", err)
	}
	bufferedEst, err := plan.EstimatedPeakBytes()
	if err != nil {
		t.Fatalf("EstimatedPeakBytes: %v", err)
	}
	budget := max(maxRefLen, streamedEst+1024)
	if budget < streamedEst || budget >= bufferedEst {
		t.Fatalf("expected streamedEst (%d) <= budget (%d) < bufferedEst (%d)", streamedEst, budget, bufferedEst)
	}
	prepared, err := collection.PrepareQueryReadyColumnGeneration(context.Background(), QueryReadyColumnPreparationOptions{
		MaxWorkers: 1, MaxInFlightBytes: budget,
	})
	if err != nil {
		t.Fatalf("PrepareQueryReadyColumnGeneration at budget=%d (streamedEst=%d, bufferedEst=%d): %v", budget, streamedEst, bufferedEst, err)
	}
	defer func() { _ = prepared.Close() }()
	if got := prepared.Stats().EstimatedPeakInFlightBytes; got > budget {
		t.Fatalf("EstimatedPeakInFlightBytes=%d > budget=%d", got, budget)
	}
}

func TestQueryReadyBuildStreamingCancelDuringFinalLoadCleansUpAsset(t *testing.T) {
	d, col, identity, parts := queryReadyBuildFixture(t, 12)
	defer func() { _ = d.Close() }()
	planner, err := typedcolumn.NewQueryReadyBaseStreamingPlanner(identity, len(parts))
	if err != nil {
		t.Fatalf("NewQueryReadyBaseStreamingPlanner: %v", err)
	}
	for _, part := range parts {
		if err := planner.Add(part); err != nil {
			t.Fatalf("planner.Add: %v", err)
		}
	}
	plan, err := planner.Finish()
	if err != nil {
		t.Fatalf("planner.Finish: %v", err)
	}
	coordinator, err := newQueryReadyBuildCoordinator(col, queryReadyBuildLimits{MaxWorkers: 1, MaxInFlightBytes: 64 << 20})
	if err != nil {
		t.Fatalf("newQueryReadyBuildCoordinator: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ns, err := columnAssetManagerNamespaceForRoot(d.ColumnAssetRootDir(), col.Meta().Options.ColumnStore.AssetManager.Namespace)
	if err != nil {
		t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
	}
	snapshotSegmentSizes := func() map[string]int64 {
		sizes := make(map[string]int64)
		entries, readErr := os.ReadDir(ns.SegmentDir)
		if readErr != nil {
			if os.IsNotExist(readErr) {
				return sizes
			}
			t.Fatalf("ReadDir(%s): %v", ns.SegmentDir, readErr)
		}
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			info, infoErr := entry.Info()
			if infoErr != nil {
				t.Fatalf("Info(%s): %v", entry.Name(), infoErr)
			}
			sizes[entry.Name()] = info.Size()
		}
		return sizes
	}
	beforeSizes := snapshotSegmentSizes()
	_, err = coordinator.prepare(ctx, queryReadyBuildRequest{
		Kind:              queryReadyBuildBase,
		Identity:          identity,
		StreamingBasePlan: plan,
		StreamingBaseLoad: func(index int) (typedcolumn.QueryReadyBasePartInput, error) {
			if index == len(parts)-1 {
				// Cancel context during final load so stream finishes and hits post-stream ctx.Err() check.
				cancel()
			}
			return parts[index], nil
		},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	afterSizes := snapshotSegmentSizes()
	if len(afterSizes) != len(beforeSizes) {
		t.Fatalf("streamed asset segment left behind on post-stream cancel: before=%v after=%v", beforeSizes, afterSizes)
	}
	for name, size := range afterSizes {
		if beforeSizes[name] != size {
			t.Fatalf("streamed asset segment %s changed on post-stream cancel: size=%d want %d", name, size, beforeSizes[name])
		}
	}
}
