package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/mappedresource"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/page"
)

func requireColumnAssetExactDestructiveGCTest(tb testing.TB) {
	tb.Helper()
	requireStandaloneColumnProductionAuthorityTest(tb)
}

func requireStandaloneColumnProductionAuthorityTest(tb testing.TB) {
	tb.Helper()
	if !rootpublication.StableRelativeNamespaceSupported() {
		tb.Skip("standalone column production authority requires exact relative namespace support")
	}
}

func TestRecoverableColumnAssetReplayRefsPreservePairedVisibleBasis(t *testing.T) {
	candidate := ColumnAssetRef{Generation: 8, FileID: 7}
	bases := []recoverableColumnAssetReplayBasis{
		{
			appliedCommandLSN:  30,
			manifestGeneration: 5,
			collection:         "newer-lsn",
			config:             ColumnStoreConfig{AssetManager: &ColumnAssetManagerConfig{Namespace: "newer-lsn"}},
		},
		{
			appliedCommandLSN:  20,
			manifestGeneration: 9,
			collection:         "older-lsn-higher-generation",
			config:             ColumnStoreConfig{AssetManager: &ColumnAssetManagerConfig{Namespace: "paired-basis"}},
		},
	}
	refs, err := recoverableColumnAssetReplayRefs(
		[]ColumnAssetRef{candidate},
		bases,
		func(uint64) bool { return true },
		func(ref ColumnAssetRef, basis recoverableColumnAssetReplayBasis) (bool, error) {
			if ref != candidate {
				t.Fatalf("classifier ref=%+v want %+v", ref, candidate)
			}
			if basis.appliedCommandLSN != 20 || basis.manifestGeneration != 9 ||
				basis.collection != "older-lsn-higher-generation" || basis.config.AssetManager == nil ||
				basis.config.AssetManager.Namespace != "paired-basis" {
				t.Fatalf("classifier received mixed replay basis: %+v", basis)
			}
			return true, nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(refs) != 1 || refs[0] != candidate {
		t.Fatalf("replay refs=%+v want paired-basis candidate %+v", refs, candidate)
	}
}

func TestRecoverableColumnAssetReplayCandidateFailsClosedOnUnreadableAsset(t *testing.T) {
	ref := ColumnAssetRef{
		Kind:       ColumnAssetKindTCS1PartImage,
		Namespace:  "missing-replay-candidate",
		Generation: 1,
		PartID:     1,
		FileID:     1,
		Length:     1,
	}
	replayable, err := recoverableColumnAssetReplayCandidate(t.TempDir(), ref, "events", ColumnStoreConfig{}, 1)
	if err == nil {
		t.Fatalf("unreadable replay candidate returned replayable=%t without error", replayable)
	}
}

func TestColumnAssetGCDryRunReportsReclaimableButDoesNotDeleteM15B(t *testing.T) {
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	col := openColumnStoreCollectionM10B(t, d)

	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	candidate := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, 77, []byte("reclaimable-column-asset-segment"))
	candidatePath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), candidate)
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}

	summary, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		DryRun:        true,
		CandidateRefs: []ColumnAssetRef{candidate},
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC summary dry-run: %v", err)
	}
	if !summary.DryRun || summary.SegmentsEligible != 1 || summary.BytesEligible != candidate.Length {
		t.Fatalf("summary stats=%+v want one dry-run eligible segment of %d bytes", summary, candidate.Length)
	}
	if len(summary.Plan.SegmentEntries) != 0 {
		t.Fatalf("summary segment entries=%d want non-detailed summary plan", len(summary.Plan.SegmentEntries))
	}
	if summary.Plan.Segments.BytesWholeReclaimable != candidate.Length {
		t.Fatalf("summary segment stats=%+v want whole reclaimable bytes %d", summary.Plan.Segments, candidate.Length)
	}

	stats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		DryRun:        true,
		Detailed:      true,
		CandidateRefs: []ColumnAssetRef{candidate},
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC dry-run: %v", err)
	}
	if !stats.DryRun || stats.SegmentsEligible != 1 || stats.BytesEligible != candidate.Length {
		t.Fatalf("stats=%+v want one dry-run eligible segment of %d bytes", stats, candidate.Length)
	}
	if stats.SegmentsDeleted != 0 || stats.BytesDeleted != 0 {
		t.Fatalf("dry-run deleted stats=%+v", stats)
	}
	if stats.Plan.Segments.Reclaimable != 1 || stats.Plan.Segments.Unknown != 0 || !stats.Plan.Complete {
		t.Fatalf("plan segments=%+v complete=%t want one complete reclaimable segment", stats.Plan.Segments, stats.Plan.Complete)
	}
	foundCandidateEntry := false
	for _, entry := range stats.Plan.SegmentEntries {
		if entry.FileID == candidate.FileID && entry.Status == ColumnAssetReachabilitySegmentReclaimable {
			foundCandidateEntry = true
			break
		}
	}
	if !foundCandidateEntry {
		t.Fatalf("dry-run detailed segment entries=%+v want reclaimable candidate file %d", stats.Plan.SegmentEntries, candidate.FileID)
	}
	if _, err := os.Stat(candidatePath); err != nil {
		t.Fatalf("dry-run removed candidate segment %q: %v", candidatePath, err)
	}
}

func TestColumnAssetGCDryRunCanReturnSegmentDetailsWithoutRefEntriesM15B(t *testing.T) {
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	col := openColumnStoreCollectionM10B(t, d)

	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	candidate := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, 78, []byte("segment-detail-without-ref-detail"))

	stats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		DryRun:         true,
		SegmentDetails: true,
		CandidateRefs:  []ColumnAssetRef{candidate},
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC dry-run: %v", err)
	}
	if len(stats.Plan.Entries) != 0 {
		t.Fatalf("plan kept %d ref entries without Detailed=true", len(stats.Plan.Entries))
	}
	if len(stats.Plan.SegmentEntries) == 0 {
		t.Fatalf("plan omitted segment entries despite SegmentDetails=true: %+v", stats.Plan.Segments)
	}
	if stats.SegmentsEligible != 1 || stats.BytesEligible != candidate.Length {
		t.Fatalf("stats=%+v want one eligible segment of %d bytes", stats, candidate.Length)
	}
}

func TestColumnAssetGCDryRunSummaryOmitsSegmentEntriesAndMissingRetainedM15B(t *testing.T) {
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	col := openColumnStoreCollectionM10B(t, d)
	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	cfg := col.Meta().Options.ColumnStore

	stats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		DryRun: true,
		PinnedRefs: []ColumnAssetRef{{
			Kind:       ColumnAssetKindTCS1PartImage,
			Namespace:  cfg.AssetManager.Namespace,
			Generation: 1,
			PartID:     1,
			FileID:     99,
			Length:     64,
			Checksum:   page.Checksum([]byte("missing")),
		}},
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC dry-run: %v", err)
	}
	if len(stats.Plan.Entries) != 0 || len(stats.Plan.SegmentEntries) != 0 {
		t.Fatalf("summary dry-run retained detail entries: refs=%d segments=%d", len(stats.Plan.Entries), len(stats.Plan.SegmentEntries))
	}
	if stats.Plan.Segments.Missing != 1 {
		t.Fatalf("segments=%+v want one missing segment in summary plan", stats.Plan.Segments)
	}
	if stats.SegmentsRetained != stats.Plan.Segments.Total-stats.Plan.Segments.Missing || stats.BytesRetained != stats.Plan.Segments.BytesTotal {
		t.Fatalf("stats=%+v segments=%+v want missing segment excluded from retained physical segment count", stats, stats.Plan.Segments)
	}
}

func TestColumnAssetGCDryRunSummaryReportsEligibleWithoutSegmentEntriesM15B(t *testing.T) {
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	col := openColumnStoreCollectionM10B(t, d)
	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	candidate := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, 79, []byte("summary-eligible-without-segment-entries"))

	stats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		DryRun:        true,
		CandidateRefs: []ColumnAssetRef{candidate},
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC dry-run: %v", err)
	}
	if len(stats.Plan.Entries) != 0 || len(stats.Plan.SegmentEntries) != 0 {
		t.Fatalf("summary dry-run retained detail entries: refs=%d segments=%d", len(stats.Plan.Entries), len(stats.Plan.SegmentEntries))
	}
	if stats.SegmentsEligible != 1 || stats.BytesEligible != candidate.Length {
		t.Fatalf("stats=%+v want one summary eligible segment of %d bytes", stats, candidate.Length)
	}
	if stats.SegmentsDeleted != 0 || stats.BytesDeleted != 0 {
		t.Fatalf("dry-run deleted stats=%+v", stats)
	}
}

func TestColumnAssetGCDeletesCompleteReclaimableSegmentM15B(t *testing.T) {
	requireColumnAssetExactDestructiveGCTest(t)
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	col := openColumnStoreCollectionM10B(t, d)

	if _, err := col.InsertBatch([][]byte{[]byte("e1"), []byte("e2")}, [][]byte{
		[]byte(`{"time_us":1,"kind":"like","did":"d1"}`),
		[]byte(`{"time_us":2,"kind":"post","did":"d2"}`),
	}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	liveRefs := columnManifestAssetRefsForCollectionM12A(t, d, col)
	if len(liveRefs) == 0 {
		t.Fatal("manifest refs empty, test requires live physical assets")
	}
	candidate := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, 88, []byte("fully-reclaimable-segment"))
	candidatePath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), candidate)
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}

	stats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		CandidateRefs: []ColumnAssetRef{candidate},
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC: %v", err)
	}
	if stats.DryRun || stats.SegmentsEligible != 1 || stats.SegmentsDeleted != 1 || stats.BytesDeleted != candidate.Length {
		t.Fatalf("stats=%+v want one deleted segment of %d bytes", stats, candidate.Length)
	}
	if _, err := os.Stat(candidatePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("candidate segment still exists or unexpected stat error: %v", err)
	}
	for _, ref := range liveRefs {
		if _, err := readColumnPhysicalAssetFromManager(d.ColumnAssetRootDir(), ref); err != nil {
			t.Fatalf("live ref %+v unreadable after GC: %v", ref, err)
		}
	}
}

func TestColumnAssetGCRetainsPreparedUnpublishedSegmentAfterReopenM15C(t *testing.T) {
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	closed := false
	defer func() {
		if !closed {
			_ = d.Close()
		}
	}()
	col := openColumnStoreCollectionM10B(t, d)

	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	prepared := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, 87, []byte("prepared-before-manifest-publish"))
	preparedPath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), prepared)
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}
	stats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		Detailed:      true,
		CandidateRefs: []ColumnAssetRef{prepared},
		PreparedRefs:  []ColumnAssetRef{prepared},
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC with prepared ref: %v", err)
	}
	if stats.SegmentsEligible != 0 || stats.SegmentsDeleted != 0 || stats.Plan.Sources.PreparedRefs != 1 {
		t.Fatalf("stats=%+v plan=%+v want prepared ref retained and not deleted", stats, stats.Plan)
	}
	if _, err := os.Stat(preparedPath); err != nil {
		t.Fatalf("prepared segment removed before reopen: %v", err)
	}
	if raw, err := readColumnPhysicalAssetFromManager(d.ColumnAssetRootDir(), prepared); err != nil || string(raw) != "prepared-before-manifest-publish" {
		t.Fatalf("prepared asset read before reopen raw=%q err=%v", raw, err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("close before reopen: %v", err)
	}
	closed = true

	reopen := openCollectionCommandWALDB(t, dir)
	defer func() { _ = reopen.Close() }()
	reopened := openColumnStoreCollectionM10B(t, reopen)
	reopenedStats, err := reopened.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		Detailed:      true,
		CandidateRefs: []ColumnAssetRef{prepared},
		PreparedRefs:  []ColumnAssetRef{prepared},
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC after reopen with prepared ref: %v", err)
	}
	if reopenedStats.SegmentsEligible != 0 || reopenedStats.SegmentsDeleted != 0 || reopenedStats.Plan.Sources.PreparedRefs != 1 {
		t.Fatalf("reopened stats=%+v plan=%+v want prepared ref retained and not deleted", reopenedStats, reopenedStats.Plan)
	}
	if raw, err := readColumnPhysicalAssetFromManager(reopen.ColumnAssetRootDir(), prepared); err != nil || string(raw) != "prepared-before-manifest-publish" {
		t.Fatalf("prepared asset read after reopen raw=%q err=%v", raw, err)
	}
}

func TestColumnAssetGCTreatsMissingEligibleSegmentAsDeletedM15B(t *testing.T) {
	requireColumnAssetExactDestructiveGCTest(t)
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	col := openColumnStoreCollectionM10B(t, d)

	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	candidate := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, 89, []byte("missing-after-plan"))
	candidatePath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), candidate)
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}
	namespace, err := columnAssetManagerNamespaceForRoot(d.ColumnAssetRootDir(), candidate.Namespace)
	if err != nil {
		t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
	}
	var syncedDirs []string
	restoreHooks := setColumnAssetGCTestHooks(func(path string) error {
		if path != candidatePath {
			t.Fatalf("remove path=%q want %q", path, candidatePath)
		}
		if err := os.Remove(path); err != nil {
			t.Fatalf("pre-remove candidate: %v", err)
		}
		return os.ErrNotExist
	}, func(dir string) error {
		syncedDirs = append(syncedDirs, dir)
		return nil
	})
	defer restoreHooks()

	stats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		CandidateRefs: []ColumnAssetRef{candidate},
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC: %v", err)
	}
	if stats.SegmentsEligible != 1 || stats.BytesEligible != candidate.Length ||
		stats.SegmentsDeleted != 1 || stats.BytesDeleted != candidate.Length {
		t.Fatalf("stats=%+v want missing eligible segment counted deleted with %d bytes", stats, candidate.Length)
	}
	if stats.SegmentsRetained != columnAssetGCExistingSegmentCount(stats.Plan)-stats.SegmentsDeleted ||
		stats.BytesRetained != stats.Plan.Segments.BytesTotal-stats.BytesDeleted {
		t.Fatalf("retained stats=%+v planSegments=%+v want retained decremented after missing delete", stats, stats.Plan.Segments)
	}
	if len(syncedDirs) != 1 || syncedDirs[0] != namespace.SegmentDir {
		t.Fatalf("sync dirs=%v want one sync of %q after missing delete", syncedDirs, namespace.SegmentDir)
	}
	if _, err := os.Stat(candidatePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("candidate segment still exists or unexpected stat error: %v", err)
	}
}

func TestColumnAssetGCRetainedStatsUpdateOnPartialContextCancelM15B(t *testing.T) {
	requireColumnAssetExactDestructiveGCTest(t)
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	col := openColumnStoreCollectionM10B(t, d)

	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	first := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, 101, []byte("first-reclaimable-segment"))
	second := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, 102, []byte("second-reclaimable-segment"))
	firstPath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), first)
	if err != nil {
		t.Fatalf("first columnAssetSegmentPath: %v", err)
	}
	secondPath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), second)
	if err != nil {
		t.Fatalf("second columnAssetSegmentPath: %v", err)
	}
	namespace, err := columnAssetManagerNamespaceForRoot(d.ColumnAssetRootDir(), first.Namespace)
	if err != nil {
		t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
	}
	var syncedDirs []string
	gcCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	restoreHooks := setColumnAssetGCTestHooks(func(path string) error {
		err := os.Remove(path)
		if err == nil && path == firstPath {
			cancel()
		}
		return err
	}, func(dir string) error {
		syncedDirs = append(syncedDirs, dir)
		return nil
	})
	defer restoreHooks()

	stats, err := col.ColumnAssetGC(gcCtx, ColumnAssetGCOptions{
		Detailed:      true,
		CandidateRefs: []ColumnAssetRef{first, second},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("ColumnAssetGC error=%v want context.Canceled", err)
	}
	if stats.SegmentsDeleted != 1 || stats.BytesDeleted != first.Length {
		t.Fatalf("deleted stats=%+v want first segment deleted", stats)
	}
	if stats.SegmentsRetained != columnAssetGCExistingSegmentCount(stats.Plan)-stats.SegmentsDeleted ||
		stats.BytesRetained != stats.Plan.Segments.BytesTotal-stats.BytesDeleted {
		t.Fatalf("retained stats=%+v planSegments=%+v want retained decremented after partial delete", stats, stats.Plan.Segments)
	}
	if _, err := os.Stat(firstPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("first candidate still exists or unexpected stat error: %v", err)
	}
	if _, err := os.Stat(secondPath); err != nil {
		t.Fatalf("second candidate removed despite context cancellation: %v", err)
	}
	if len(syncedDirs) != 1 || syncedDirs[0] != namespace.SegmentDir {
		t.Fatalf("sync dirs=%v want one sync of %q after partial delete", syncedDirs, namespace.SegmentDir)
	}
}

func TestColumnAssetGCRetainsMixedSegmentM15B(t *testing.T) {
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	col := openColumnStoreCollectionM10B(t, d)

	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	candidate := writeColumnAssetReachabilityCandidateM15A(t, d, col, 2, 99)
	candidatePath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), candidate)
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}

	dry, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		DryRun:        true,
		CandidateRefs: []ColumnAssetRef{candidate},
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC dry-run: %v", err)
	}
	if dry.SegmentsEligible != 0 || dry.BytesEligible != 0 {
		t.Fatalf("dry-run stats=%+v want no whole-segment eligibility for mixed protected/reclaimable segment", dry)
	}
	if len(dry.Plan.SegmentEntries) != 0 {
		t.Fatalf("dry-run segment entries=%d want non-detailed summary plan", len(dry.Plan.SegmentEntries))
	}
	if dry.Plan.Segments.Mixed != 1 || dry.Plan.RewriteDebtBytes != candidate.Length {
		t.Fatalf("dry-run plan segments=%+v debt=%d want mixed rewrite debt=%d", dry.Plan.Segments, dry.Plan.RewriteDebtBytes, candidate.Length)
	}
	if dry.Plan.Segments.BytesReclaimable != candidate.Length || dry.Plan.Segments.BytesWholeReclaimable != 0 {
		t.Fatalf("dry-run segment bytes=%+v want reclaimable range bytes %d but zero whole reclaimable bytes", dry.Plan.Segments, candidate.Length)
	}

	stats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		Detailed:      true,
		CandidateRefs: []ColumnAssetRef{candidate},
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC: %v", err)
	}
	if stats.SegmentsEligible != 0 || stats.SegmentsDeleted != 0 {
		t.Fatalf("stats=%+v want no deletion for mixed protected/reclaimable segment", stats)
	}
	if stats.Plan.Segments.Mixed != 1 || stats.Plan.RewriteDebtBytes != candidate.Length {
		t.Fatalf("plan segments=%+v debt=%d want mixed rewrite debt=%d", stats.Plan.Segments, stats.Plan.RewriteDebtBytes, candidate.Length)
	}
	if _, err := os.Stat(candidatePath); err != nil {
		t.Fatalf("mixed candidate segment was removed: %v", err)
	}
}

func TestColumnAssetGCProtectsPinnedCandidateM15B(t *testing.T) {
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	col := openColumnStoreCollectionM10B(t, d)

	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	candidate := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, 89, []byte("pinned-candidate-segment"))
	candidatePath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), candidate)
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}

	stats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		Detailed:      true,
		CandidateRefs: []ColumnAssetRef{candidate},
		PinnedRefs:    []ColumnAssetRef{candidate},
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC: %v", err)
	}
	if stats.SegmentsEligible != 0 || stats.SegmentsDeleted != 0 || stats.Plan.Refs.Reclaimable != 0 {
		t.Fatalf("stats=%+v refs=%+v want pinned candidate protected", stats, stats.Plan.Refs)
	}
	if _, err := os.Stat(candidatePath); err != nil {
		t.Fatalf("pinned candidate segment was removed: %v", err)
	}
}

func TestColumnAssetGCRetainsStablePublicationPinThenDeletesM15B(t *testing.T) {
	requireColumnAssetExactDestructiveGCTest(t)
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	col := openColumnStoreCollectionM10B(t, d)

	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	candidate := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, 97, []byte("stable-publication-pinned-candidate"))
	candidatePath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), candidate)
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(candidatePath)
	if err != nil {
		t.Fatal(err)
	}
	registry := d.StableResourceIdentityPinRegistry()
	if err := d.Checkpoint(); err != nil {
		_ = file.Close()
		t.Fatalf("settle initial publication before pin baseline: %v", err)
	}
	baselinePins := registry.ActivePins()
	baselineIdentities := registry.ActiveIdentities()
	token, err := stableColumnAssetResourceTokenWithRegistry(file, candidate, nil, registry)
	if err != nil {
		_ = file.Close()
		t.Fatal(err)
	}

	stats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		Detailed:      true,
		CandidateRefs: []ColumnAssetRef{candidate},
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC with stable publication pin: %v", err)
	}
	if stats.SegmentsEligible != 1 || stats.SegmentsDeleted != 0 {
		t.Fatalf("pinned GC stats=%+v want eligible retained segment", stats)
	}
	if _, err := os.Stat(candidatePath); err != nil {
		t.Fatalf("stable publication pin did not retain segment: %v", err)
	}
	token.Release()
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if got := registry.ActivePins(); got != baselinePins {
		t.Fatalf("active stable publication pins after release=%d want baseline %d", got, baselinePins)
	}

	stats, err = col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		Detailed:      true,
		CandidateRefs: []ColumnAssetRef{candidate},
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC after stable publication release: %v", err)
	}
	if stats.SegmentsDeleted != 1 {
		t.Fatalf("released GC stats=%+v want one deleted segment", stats)
	}
	if _, err := os.Stat(candidatePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("released stable publication segment stat=%v want not-exist", err)
	}
	if got := registry.ActiveIdentities(); got != baselineIdentities {
		t.Fatalf("active stable identities after GC=%d want baseline %d", got, baselineIdentities)
	}
}

func TestColumnAssetGCConsumesLifecyclePinSet1954(t *testing.T) {
	requireColumnAssetExactDestructiveGCTest(t)
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	col := openColumnStoreCollectionM10B(t, d)

	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	candidate := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, 94, []byte("lifecycle-pinned-candidate-segment"))
	candidatePath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), candidate)
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}
	pin, err := col.AcquireColumnAssetLifecyclePinSet(ColumnAssetLifecyclePinSetOptions{
		Source: ColumnAssetLifecyclePinSourcePreparedQuery,
		Owner:  "gc-lifecycle-pin-test",
		Reason: "protect candidate from destructive GC",
		Refs:   []ColumnAssetRef{candidate},
	})
	if err != nil {
		t.Fatalf("AcquireColumnAssetLifecyclePinSet: %v", err)
	}

	pinnedStats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		Detailed:      true,
		CandidateRefs: []ColumnAssetRef{candidate},
	})
	if err != nil {
		_ = pin.Close()
		t.Fatalf("ColumnAssetGC while lifecycle pin active: %v", err)
	}
	if pinnedStats.SegmentsEligible != 0 || pinnedStats.SegmentsDeleted != 0 || pinnedStats.Plan.Sources.PreparedQueryRefs != 1 || pinnedStats.Plan.Refs.Reclaimable != 0 {
		_ = pin.Close()
		t.Fatalf("pinned GC stats=%+v plan=%+v want lifecycle pin protection", pinnedStats, pinnedStats.Plan)
	}
	if _, err := os.Stat(candidatePath); err != nil {
		_ = pin.Close()
		t.Fatalf("candidate segment removed while lifecycle-pinned: %v", err)
	}
	if err := pin.Close(); err != nil {
		t.Fatalf("pin close: %v", err)
	}

	drainedStats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{CandidateRefs: []ColumnAssetRef{candidate}})
	if err != nil {
		t.Fatalf("ColumnAssetGC after lifecycle pin release: %v", err)
	}
	if drainedStats.SegmentsDeleted != 1 || drainedStats.BytesDeleted != candidate.Length {
		t.Fatalf("drained GC stats=%+v want candidate deleted", drainedStats)
	}
	if _, err := os.Stat(candidatePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("candidate still exists after pin release or unexpected stat error: %v", err)
	}
}

func TestColumnAssetGCQuarantineRegistrySegmentsFailClosed1954(t *testing.T) {
	requireColumnAssetExactDestructiveGCTest(t)
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	col := openColumnStoreCollectionM10B(t, d)

	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	candidate := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, 95, []byte("quarantined-candidate-segment"))
	candidatePath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), candidate)
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}
	lease, err := col.RegisterColumnAssetQuarantine(ColumnAssetQuarantineRegistrationOptions{
		Owner:  "gc-quarantine-test",
		Source: "integrity",
		Reason: "segment quarantine blocks destructive GC",
		Segments: []ColumnAssetQuarantineSegment{{
			FileID: candidate.FileID,
			Bytes:  candidate.Length + 1,
		}},
	})
	if err != nil {
		t.Fatalf("RegisterColumnAssetQuarantine: %v", err)
	}

	stats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		Detailed:      true,
		CandidateRefs: []ColumnAssetRef{candidate},
	})
	if !errors.Is(err, ErrColumnAssetReachabilityIncomplete) || !strings.Contains(err.Error(), "quarantine_segment_mismatches=1") {
		_ = lease.Close()
		t.Fatalf("ColumnAssetGC error=%v want incomplete quarantine mismatch", err)
	}
	if stats.SegmentsDeleted != 0 || stats.Plan.Segments.QuarantineSegments != 1 || stats.Plan.Segments.QuarantineSegmentMismatches != 1 || stats.Plan.Complete {
		_ = lease.Close()
		t.Fatalf("quarantine GC stats=%+v plan=%+v", stats, stats.Plan)
	}
	if _, err := os.Stat(candidatePath); err != nil {
		_ = lease.Close()
		t.Fatalf("candidate segment removed while quarantined: %v", err)
	}
	if err := lease.Close(); err != nil {
		t.Fatalf("quarantine release: %v", err)
	}

	drainedStats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{CandidateRefs: []ColumnAssetRef{candidate}})
	if err != nil {
		t.Fatalf("ColumnAssetGC after quarantine release: %v", err)
	}
	if drainedStats.SegmentsDeleted != 1 || drainedStats.BytesDeleted != candidate.Length {
		t.Fatalf("drained GC stats=%+v want candidate deleted", drainedStats)
	}
}

func TestColumnAssetGCAutomaticMappedResourcePinBlocksDelete1788(t *testing.T) {
	requireColumnAssetExactDestructiveGCTest(t)
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	col := openColumnStoreCollectionM10B(t, d)

	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	candidate := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, 93, []byte("auto-pinned-candidate-segment"))
	candidatePath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), candidate)
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}
	mgr := mappedresource.NewManager()
	readCache, err := newColumnPhysicalAssetReadCacheWithIntegrity(d.ColumnAssetRootDir(), candidate.Namespace, ColumnAssetReadIntegrityVerify)
	if err != nil {
		t.Fatalf("new read cache: %v", err)
	}
	scope := mappedresource.Scope{Kind: mappedresource.ScopeSnapshot, ID: "auto-gc-pin-1788", Namespace: candidate.Namespace, Collection: "events", Generation: candidate.Generation, Reason: "gc auto pin test"}
	if err := readCache.useMappedResourceManager(mgr, scope, "gc-auto-pin"); err != nil {
		_ = readCache.close()
		t.Fatalf("useMappedResourceManager: %v", err)
	}
	if raw, err := readCache.read(candidate, nil); err != nil || string(raw) != "auto-pinned-candidate-segment" {
		_ = readCache.close()
		t.Fatalf("read pinned candidate raw=%q err=%v", raw, err)
	}

	pinnedStats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		Detailed:      true,
		CandidateRefs: []ColumnAssetRef{candidate},
	})
	if err != nil {
		_ = readCache.close()
		t.Fatalf("ColumnAssetGC while mappedresource pin active: %v", err)
	}
	if pinnedStats.SegmentsEligible != 0 || pinnedStats.SegmentsDeleted != 0 || pinnedStats.Plan.Refs.Reclaimable != 0 {
		_ = readCache.close()
		t.Fatalf("pinned GC stats=%+v refs=%+v want automatic active pin retained", pinnedStats, pinnedStats.Plan.Refs)
	}
	if pinnedStats.Plan.MappedResources.ActiveHandles == 0 || pinnedStats.Plan.MappedResources.PinnedRefs == 0 || pinnedStats.Plan.MappedResources.PinnedBytes < candidate.Length || pinnedStats.Plan.MappedResources.ActiveHeapCopyBytes < candidate.Length || pinnedStats.Plan.Sources.MappedResourcePins == 0 {
		_ = readCache.close()
		t.Fatalf("mappedresource stats=%+v sources=%+v want active pinned candidate bytes", pinnedStats.Plan.MappedResources, pinnedStats.Plan.Sources)
	}
	if _, err := os.Stat(candidatePath); err != nil {
		_ = readCache.close()
		t.Fatalf("candidate segment removed while pinned: %v", err)
	}
	if err := readCache.close(); err != nil {
		t.Fatalf("close read cache: %v", err)
	}

	drainedStats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		CandidateRefs: []ColumnAssetRef{candidate},
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC after pin release: %v", err)
	}
	if drainedStats.SegmentsDeleted != 1 || drainedStats.BytesDeleted != candidate.Length {
		t.Fatalf("drained GC stats=%+v want candidate deleted", drainedStats)
	}
	if _, err := os.Stat(candidatePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("candidate still exists after pin release or unexpected stat error: %v", err)
	}
}

func TestColumnAssetGCRetainsSupersededSegmentWhileOlderSnapshotPinnedM15C(t *testing.T) {
	requireColumnAssetExactDestructiveGCTest(t)
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	col := openColumnStoreCollectionM10B(t, d)

	if _, err := col.InsertBatch([][]byte{[]byte("e1"), []byte("e2")}, [][]byte{
		[]byte(`{"time_us":1,"kind":"like","did":"d1"}`),
		[]byte(`{"time_us":2,"kind":"post","did":"d2"}`),
	}); err != nil {
		t.Fatalf("InsertBatch: %v", err)
	}
	beforeRefs := columnManifestAssetRefsForCollectionM12A(t, d, col)
	if len(beforeRefs) == 0 {
		t.Fatal("manifest refs empty, test requires live physical assets")
	}
	candidate := writeColumnAssetReachabilityCandidateM15A(t, d, col, 3, 99)
	if candidate.FileID != beforeRefs[0].FileID {
		t.Fatalf("candidate file_id=%d live file_id=%d, test requires mixed segment", candidate.FileID, beforeRefs[0].FileID)
	}
	oldSegmentPath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), candidate)
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}

	pinned := d.AcquireSnapshot()
	if pinned == nil {
		t.Fatal("AcquireSnapshot returned nil")
	}
	pinnedClosed := false
	defer func() {
		if !pinnedClosed {
			_ = pinned.Close()
		}
	}()
	pinnedCatalog, err := col.catalogForSnapshot(pinned)
	if err != nil {
		t.Fatalf("catalogForSnapshot pinned: %v", err)
	}
	if pinnedCatalog == nil || pinnedCatalog.meta.Options.ColumnStore == nil {
		t.Fatalf("pinned catalog missing column store metadata: %+v", pinnedCatalog)
	}
	pinnedCollection := pinnedCatalog.meta.Name
	pinnedRootID := pinnedCatalog.rootID(collectionColumnManifestRootName(pinnedCollection))
	pinnedCfg := pinnedCatalog.meta.Options.ColumnStore.copy()

	rewrite, err := col.ColumnAssetRewrite(context.Background(), ColumnAssetRewriteOptions{
		Detailed:      true,
		CandidateRefs: []ColumnAssetRef{candidate},
	})
	if err != nil {
		t.Fatalf("ColumnAssetRewrite: %v", err)
	}
	if rewrite.SegmentsRewritten != 1 || rewrite.RefsRemapped != len(beforeRefs) {
		t.Fatalf("rewrite stats=%+v want one rewritten segment and %d remapped refs", rewrite, len(beforeRefs))
	}
	candidates := append(append([]ColumnAssetRef(nil), rewrite.SupersededRefs...), candidate)

	pinnedStats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		Detailed:      true,
		CandidateRefs: candidates,
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC while older snapshot pinned: %v", err)
	}
	if pinnedStats.SegmentsEligible != 0 || pinnedStats.SegmentsDeleted != 0 || pinnedStats.Plan.Refs.Reclaimable != 0 {
		t.Fatalf("pinned GC stats=%+v refs=%+v want no eligible/reclaimable refs", pinnedStats, pinnedStats.Plan.Refs)
	}
	if pinnedStats.Plan.Sources.PinnedRefs != len(candidates) {
		t.Fatalf("pinned refs=%d want %d in plan sources", pinnedStats.Plan.Sources.PinnedRefs, len(candidates))
	}
	if _, err := os.Stat(oldSegmentPath); err != nil {
		t.Fatalf("old segment removed while older snapshot pinned: %v", err)
	}
	diag, err := col.scanColumnPhysicalRowsAtSnapshot(
		pinned,
		pinnedCatalog,
		pinnedCollection,
		pinnedRootID,
		pinnedCfg,
		true,
		columnPhysicalScanRequest{},
	)
	if err != nil {
		t.Fatalf("scanColumnPhysicalRowsAtSnapshot pinned: %v", err)
	}
	beforePhysicalRefs := columnManifestPhysicalAssetRefsForTestM1634(beforeRefs)
	if diag.RowsScanned != 2 || diag.AssetRefs != len(beforePhysicalRefs) {
		t.Fatalf("pinned diag=%+v want 2 rows and %d old physical refs", diag, len(beforePhysicalRefs))
	}
	if err := pinned.Close(); err != nil {
		t.Fatalf("Close pinned snapshot: %v", err)
	}
	pinnedClosed = true
	// Closing the explicit snapshot releases its history pin, but the rewrite's
	// visible root may still be crossing the asynchronous publication boundary.
	// Settle that root before capturing destructive-maintenance authority so the
	// test isolates fallback-slot retention instead of racing coordinator epoch
	// advancement during RecoverableRootSet revalidation.
	if err := d.Checkpoint(); err != nil {
		t.Fatalf("settle rewrite publication after snapshot drain: %v", err)
	}

	drainedStats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		CandidateRefs: candidates,
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC after snapshot drain: %v", err)
	}
	if drainedStats.SegmentsEligible != 1 || drainedStats.SegmentsDeleted != 0 {
		t.Fatalf("drained GC stats=%+v want old mixed segment retained by fallback durable generation", drainedStats)
	}
	if _, err := os.Stat(oldSegmentPath); err != nil {
		t.Fatalf("old segment removed before fallback generation advance: %v", err)
	}
	advanceColumnAssetDurableFallbackM15C(t, d)
	drainedStats, err = col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		CandidateRefs: candidates,
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC after fallback advance: %v", err)
	}
	if drainedStats.SegmentsDeleted != 1 || drainedStats.BytesDeleted == 0 {
		t.Fatalf("drained GC stats=%+v want old mixed segment deleted after fallback advance", drainedStats)
	}
	if _, err := os.Stat(oldSegmentPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("old segment still exists after snapshot drain or unexpected stat error: %v", err)
	}
}

func TestColumnAssetGCFailClosedOnIncompletePlanM15B(t *testing.T) {
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	col := openColumnStoreCollectionM10B(t, d)

	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	cfg := col.Meta().Options.ColumnStore
	namespace, err := columnAssetManagerNamespaceForRoot(d.ColumnAssetRootDir(), cfg.AssetManager.Namespace)
	if err != nil {
		t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
	}
	if err := os.Mkdir(filepath.Join(namespace.SegmentDir, columnAssetSegmentFileName(99)), 0o700); err != nil {
		t.Fatalf("Mkdir unknown segment: %v", err)
	}
	candidate := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, 90, []byte("complete-but-plan-is-incomplete"))
	candidatePath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), candidate)
	if err != nil {
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}

	stats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		CandidateRefs: []ColumnAssetRef{candidate},
	})
	if !errors.Is(err, ErrColumnAssetReachabilityIncomplete) {
		t.Fatalf("ColumnAssetGC error=%v want ErrColumnAssetReachabilityIncomplete", err)
	}
	if stats.SegmentsDeleted != 0 || stats.BytesDeleted != 0 {
		t.Fatalf("incomplete plan deleted stats=%+v", stats)
	}
	if stats.Plan.Complete || stats.Plan.Segments.Unknown == 0 {
		t.Fatalf("plan=%+v want incomplete unknown retained", stats.Plan)
	}
	if _, err := os.Stat(candidatePath); err != nil {
		t.Fatalf("candidate segment was removed after incomplete plan: %v", err)
	}
}

func TestColumnAssetGCIncompletePlanReportsUncertainRefsM15B(t *testing.T) {
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()
	col := openColumnStoreCollectionM10B(t, d)
	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	cfg := col.Meta().Options.ColumnStore
	stats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		CandidateRefs: []ColumnAssetRef{{
			Kind:       ColumnAssetKindTCS1PartImage,
			Namespace:  cfg.AssetManager.Namespace,
			Generation: 1,
			PartID:     1,
			FileID:     1,
			Offset:     -1,
			Length:     64,
		}},
	})
	if !errors.Is(err, ErrColumnAssetReachabilityIncomplete) || !strings.Contains(err.Error(), "uncertain_refs=1") {
		t.Fatalf("ColumnAssetGC error=%v want incomplete error with uncertain_refs=1", err)
	}
	if stats.Plan.Complete || stats.Plan.Refs.Uncertain != 1 {
		t.Fatalf("plan complete=%t refs=%+v want one uncertain ref", stats.Plan.Complete, stats.Plan.Refs)
	}
	if stats.Plan.Segments.Unknown != 0 || stats.Plan.Segments.Missing != 0 || stats.Plan.Segments.OutOfBoundsRefs != 0 {
		t.Fatalf("invalid ref produced segment counters: %+v", stats.Plan.Segments)
	}
}

func TestColumnAssetGCRejectsReadOnlyNoEligibleDestructiveMaintenanceM15B(t *testing.T) {
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	col := openColumnStoreCollectionM10B(t, d)

	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		_ = d.Close()
		t.Fatalf("Insert: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close setup DB: %v", err)
	}

	readonly, err := backenddb.Open(backenddb.Options{Dir: dir, ReadOnly: true, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("Open readonly: %v", err)
	}
	defer func() { _ = readonly.Close() }()
	readonlyCol := openColumnStoreCollectionM10B(t, readonly)

	stats, err := readonlyCol.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{})
	if !errors.Is(err, backenddb.ErrReadOnly) {
		t.Fatalf("ColumnAssetGC readonly no-eligible error=%v want ErrReadOnly", err)
	}
	if stats.SegmentsEligible != 0 || stats.SegmentsDeleted != 0 {
		t.Fatalf("stats=%+v want no eligible deletion on readonly handle", stats)
	}
}

func TestColumnAssetGCRejectsReadOnlyDestructiveMaintenanceM15B(t *testing.T) {
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	col := openColumnStoreCollectionM10B(t, d)

	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		_ = d.Close()
		t.Fatalf("Insert: %v", err)
	}
	candidate := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, 91, []byte("readonly-candidate-segment"))
	candidatePath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), candidate)
	if err != nil {
		_ = d.Close()
		t.Fatalf("columnAssetSegmentPath: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close setup DB: %v", err)
	}

	readonly, err := backenddb.Open(backenddb.Options{Dir: dir, ReadOnly: true, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatalf("Open readonly: %v", err)
	}
	defer func() { _ = readonly.Close() }()
	readonlyCol := openColumnStoreCollectionM10B(t, readonly)

	stats, err := readonlyCol.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		CandidateRefs: []ColumnAssetRef{candidate},
	})
	if !errors.Is(err, backenddb.ErrReadOnly) {
		t.Fatalf("ColumnAssetGC readonly error=%v want ErrReadOnly", err)
	}
	if stats.SegmentsEligible != 0 || stats.SegmentsDeleted != 0 || stats.Plan.ProtectOnly {
		t.Fatalf("stats=%+v want readiness rejection before reachability planning", stats)
	}
	if _, err := os.Stat(candidatePath); err != nil {
		t.Fatalf("readonly destructive GC removed candidate segment: %v", err)
	}
}

func TestColumnAssetGCRejectsClosedDestructiveMaintenanceBeforePlanningM15B(t *testing.T) {
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	col := openColumnStoreCollectionM10B(t, d)

	if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
		_ = d.Close()
		t.Fatalf("Insert: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("Close setup DB: %v", err)
	}

	stats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{})
	if !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("ColumnAssetGC closed error=%v want ErrClosed", err)
	}
	if stats.Plan.ProtectOnly || stats.Plan.Collection != "" || stats.SegmentsEligible != 0 || stats.SegmentsDeleted != 0 {
		t.Fatalf("stats=%+v want readiness rejection before reachability planning", stats)
	}
}

func TestColumnAssetGCSegmentEligibleRequiresExactCanonicalPathM15B(t *testing.T) {
	baseDir := t.TempDir()
	segmentDir := filepath.Join(baseDir, "segments")
	entry := ColumnAssetReachabilitySegmentEntry{
		FileID:           7,
		Path:             filepath.Join(segmentDir, columnAssetSegmentFileName(7)),
		Bytes:            64,
		Status:           ColumnAssetReachabilitySegmentReclaimable,
		ReclaimableBytes: 64,
		RefCount:         1,
	}
	if !columnAssetGCSegmentEligibleForDelete(segmentDir, entry) {
		t.Fatalf("canonical entry was rejected: %+v", entry)
	}
	entry.Path = filepath.Join(segmentDir, "nested", columnAssetSegmentFileName(7))
	if columnAssetGCSegmentEligibleForDelete(segmentDir, entry) {
		t.Fatalf("nested canonical basename was accepted: %+v", entry)
	}
	entry.Path = segmentDir + string(os.PathSeparator) + ".." + string(os.PathSeparator) + filepath.Base(segmentDir) + string(os.PathSeparator) + columnAssetSegmentFileName(7)
	if columnAssetGCSegmentEligibleForDelete(segmentDir, entry) {
		t.Fatalf("non-canonical equivalent path was accepted: %+v", entry)
	}
	entry.Path = filepath.Join(segmentDir, columnAssetSegmentFileName(8))
	if columnAssetGCSegmentEligibleForDelete(segmentDir, entry) {
		t.Fatalf("wrong canonical file id was accepted: %+v", entry)
	}
}

func TestColumnAssetGCSegmentEligibleAcceptsUnreferencedCanonicalSegmentM15B(t *testing.T) {
	segmentDir := filepath.Join(t.TempDir(), "segments")
	entry := ColumnAssetReachabilitySegmentEntry{
		FileID:           9,
		Path:             filepath.Join(segmentDir, columnAssetSegmentFileName(9)),
		Bytes:            96,
		Status:           ColumnAssetReachabilitySegmentReclaimable,
		ReclaimableBytes: 96,
	}
	if !columnAssetGCSegmentEligibleForDelete(segmentDir, entry) {
		t.Fatalf("unreferenced canonical reclaimable segment was rejected: %+v", entry)
	}
}

func TestColumnAssetGCByteAccountingSaturatesM15B(t *testing.T) {
	stats := ColumnAssetGCStats{BytesRetained: 3}
	stats.BytesEligible = addColumnAssetReachabilityBytes(math.MaxInt64-1, 2)
	stats.BytesDeleted = addColumnAssetReachabilityBytes(math.MaxInt64-2, 3)
	stats.BytesRetained = subColumnAssetReachabilityBytesFloor(stats.BytesRetained, 4)
	if stats.BytesEligible != math.MaxInt64 || stats.BytesDeleted != math.MaxInt64 {
		t.Fatalf("saturating add failed: %+v", stats)
	}
	if stats.BytesRetained != 0 {
		t.Fatalf("retained underflowed to %d, want 0", stats.BytesRetained)
	}
}

func TestColumnAssetGCClosedDuringPlanningReturnsErrClosedM15B(t *testing.T) {
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	col := openColumnStoreCollectionM10B(t, d)
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	_, err := col.columnAssetGC(context.Background(), ColumnAssetGCOptions{})
	if !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("columnAssetGC err=%v want ErrClosed", err)
	}
}

func TestColumnAssetGCNormalizeMaintenanceRaceErrorPreservesPlanningErrorM15B(t *testing.T) {
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	col := openColumnStoreCollectionM10B(t, d)
	planningErr := errors.New("planning failed")
	if err := d.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	err := col.columnAssetGCNormalizeMaintenanceRaceError(planningErr)
	if !errors.Is(err, planningErr) {
		t.Fatalf("normalized err=%v want planning error", err)
	}
	if !errors.Is(err, backenddb.ErrClosed) {
		t.Fatalf("normalized err=%v want maintenance ErrClosed", err)
	}
}

func writeColumnAssetGCCandidateSegmentM15B(t testing.TB, rootDir string, col *Collection, fileID uint32, payload []byte) ColumnAssetRef {
	t.Helper()
	cfg := col.Meta().Options.ColumnStore
	if cfg == nil || cfg.AssetManager == nil {
		t.Fatalf("missing column store config: %+v", cfg)
	}
	namespace, err := columnAssetManagerNamespaceForRoot(rootDir, cfg.AssetManager.Namespace)
	if err != nil {
		t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
	}
	if err := ensureColumnAssetManagerNamespace(namespace); err != nil {
		t.Fatalf("ensureColumnAssetManagerNamespace: %v", err)
	}
	segmentPath := filepath.Join(namespace.SegmentDir, columnAssetSegmentFileName(fileID))
	if err := os.WriteFile(segmentPath, payload, 0o600); err != nil {
		t.Fatalf("WriteFile segment: %v", err)
	}
	return ColumnAssetRef{
		Kind:       ColumnAssetKindTCS1PartImage,
		Namespace:  cfg.AssetManager.Namespace,
		Generation: 2,
		PartID:     uint64(fileID),
		FileID:     fileID,
		Length:     int64(len(payload)),
		Checksum:   page.Checksum(payload),
	}
}

func BenchmarkColumnAssetGCDryRunTenKCandidatesM15B(b *testing.B) {
	const refs = 10_000
	const refBytes = 64
	dir := b.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		b.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	defer func() { _ = d.Close() }()
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "events",
		Options: CollectionOptions{ColumnStore: testColumnStoreConfig(nil)},
	}); err != nil {
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("events")
	if err != nil {
		b.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("live"), []byte(`{"time_us":1,"kind":"like","did":"did_live"}`)); err != nil {
		b.Fatalf("Insert: %v", err)
	}
	payload := make([]byte, refBytes)
	candidates := make([]ColumnAssetRef, 0, refs)
	for i := 0; i < refs; i++ {
		payload[0] = byte(i)
		candidates = append(candidates, writeColumnAssetGCCandidateSegmentM15B(b, d.ColumnAssetRootDir(), col, uint32(i+2), payload))
	}

	b.ReportAllocs()
	b.SetBytes(refs * refBytes)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		stats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
			DryRun:        true,
			CandidateRefs: candidates,
		})
		if err != nil {
			b.Fatal(err)
		}
		if !stats.Plan.Complete || stats.SegmentsEligible != refs || stats.SegmentsDeleted != 0 {
			b.Fatalf("unexpected stats: complete=%t eligible=%d deleted=%d plan=%+v", stats.Plan.Complete, stats.SegmentsEligible, stats.SegmentsDeleted, stats.Plan.Segments)
		}
	}
}

func BenchmarkColumnAssetGCDryRunTenKRefsOneSegmentM15B(b *testing.B) {
	const refs = 10_000
	const refBytes = int64(64)
	d, col := prepareColumnAssetGCBenchmarkCollectionM15B(b)
	defer func() { _ = d.Close() }()
	cfg := col.Meta().Options.ColumnStore
	namespace, err := columnAssetManagerNamespaceForRoot(d.ColumnAssetRootDir(), cfg.AssetManager.Namespace)
	if err != nil {
		b.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
	}
	const fileID = uint32(7)
	segmentPath := filepath.Join(namespace.SegmentDir, columnAssetSegmentFileName(fileID))
	segment, err := os.OpenFile(segmentPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		b.Fatalf("OpenFile segment: %v", err)
	}
	if err := segment.Truncate(refs * refBytes); err != nil {
		_ = segment.Close()
		b.Fatalf("Truncate segment: %v", err)
	}
	if err := segment.Close(); err != nil {
		b.Fatalf("Close segment: %v", err)
	}
	candidates := make([]ColumnAssetRef, 0, refs)
	for i := 0; i < refs; i++ {
		candidates = append(candidates, ColumnAssetRef{
			Kind:       ColumnAssetKindTCS1PartImage,
			Namespace:  cfg.AssetManager.Namespace,
			Generation: 2,
			PartID:     uint64(i + 1),
			FileID:     fileID,
			Offset:     int64(i) * refBytes,
			Length:     refBytes,
			Checksum:   uint32(i + 1),
		})
	}

	b.ReportAllocs()
	b.SetBytes(refs * refBytes)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		stats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
			DryRun:        true,
			CandidateRefs: candidates,
		})
		if err != nil {
			b.Fatal(err)
		}
		if !stats.Plan.Complete || stats.SegmentsEligible != 1 || stats.BytesEligible != refs*refBytes {
			b.Fatalf("unexpected stats: complete=%t eligible=%d bytes=%d plan=%+v", stats.Plan.Complete, stats.SegmentsEligible, stats.BytesEligible, stats.Plan.Segments)
		}
	}
}

func BenchmarkColumnAssetGCDryRunTenKCandidatesOlderSnapshotM15C(b *testing.B) {
	const refs = 10_000
	const refBytes = 64
	d, col := prepareColumnAssetGCBenchmarkCollectionM15B(b)
	defer func() { _ = d.Close() }()
	payload := make([]byte, refBytes)
	candidates := make([]ColumnAssetRef, 0, refs)
	for i := 0; i < refs; i++ {
		payload[0] = byte(i)
		candidates = append(candidates, writeColumnAssetGCCandidateSegmentM15B(b, d.ColumnAssetRootDir(), col, uint32(i+2), payload))
	}
	pinned := d.AcquireSnapshot()
	if pinned == nil {
		b.Fatal("AcquireSnapshot returned nil")
	}
	defer func() { _ = pinned.Close() }()
	if _, err := col.Insert([]byte("live-after-pinned-snapshot"), []byte(`{"time_us":2,"kind":"post","did":"did_after"}`)); err != nil {
		b.Fatalf("Insert after pinned snapshot: %v", err)
	}

	b.ReportAllocs()
	b.SetBytes(refs * refBytes)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		stats, err := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
			DryRun:        true,
			CandidateRefs: candidates,
		})
		if err != nil {
			b.Fatal(err)
		}
		if !stats.Plan.Complete || stats.SegmentsEligible != 0 || stats.Plan.Refs.Reclaimable != 0 || stats.Plan.Sources.PinnedRefs != refs {
			b.Fatalf("unexpected pinned stats: complete=%t eligible=%d reclaimable_refs=%d pinned_refs=%d plan=%+v",
				stats.Plan.Complete,
				stats.SegmentsEligible,
				stats.Plan.Refs.Reclaimable,
				stats.Plan.Sources.PinnedRefs,
				stats.Plan.Segments,
			)
		}
	}
}

func prepareColumnAssetGCBenchmarkCollectionM15B(b *testing.B) (*backenddb.DB, *Collection) {
	b.Helper()
	dir := b.TempDir()
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		b.Fatalf("SaveFormatConfig: %v", err)
	}
	d, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		b.Fatalf("Open: %v", err)
	}
	mgr := NewCollectionManager(d)
	if _, err := mgr.CreateCollection(&CollectionMeta{
		Name:    "events",
		Options: CollectionOptions{ColumnStore: testColumnStoreConfig(nil)},
	}); err != nil {
		_ = d.Close()
		b.Fatalf("CreateCollection: %v", err)
	}
	col, err := mgr.OpenCollection("events")
	if err != nil {
		_ = d.Close()
		b.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.Insert([]byte("live"), []byte(`{"time_us":1,"kind":"like","did":"did_live"}`)); err != nil {
		_ = d.Close()
		b.Fatalf("Insert: %v", err)
	}
	return d, col
}

func openEventsCollection5922(t testing.TB, d *backenddb.DB) *Collection {
	t.Helper()
	col, err := NewCollectionManager(d).OpenCollection("events")
	if err != nil {
		t.Fatalf("OpenCollection(events): %v", err)
	}
	return col
}

func snapshotColumnAssetSegments5922(t testing.TB, d *backenddb.DB, col *Collection) map[string]int64 {
	t.Helper()
	nsName := col.columnAssetLifecycleScope().namespace
	if nsName == "" {
		t.Fatal("typed storage asset namespace missing")
	}
	namespace, err := columnAssetManagerNamespaceForRoot(d.ColumnAssetRootDir(), nsName)
	if err != nil {
		t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
	}
	entries, err := os.ReadDir(namespace.SegmentDir)
	if errors.Is(err, os.ErrNotExist) {
		return map[string]int64{}
	}
	if err != nil {
		t.Fatalf("ReadDir(%q): %v", namespace.SegmentDir, err)
	}
	got := make(map[string]int64, len(entries))
	for _, entry := range entries {
		info, err := entry.Info()
		if err != nil {
			t.Fatalf("entry.Info(%q): %v", entry.Name(), err)
		}
		got[entry.Name()] = info.Size()
	}
	return got
}

func TestColumnAssetGCPrePublishRebuildFailureCleansUpAssets5922(t *testing.T) {
	requireColumnAssetExactDestructiveGCTest(t)

	t.Run("non_normalized_prepared_pre_publish_failure", func(t *testing.T) {
		rows := []columnGraphRebuildInputRowV2A{
			{id: "doc-a", vector: []float32{1, 0, 0}},
			{id: "doc-b", vector: []float32{0, 1, 0}},
		}
		dir, d, col, def := openColumnGraphTypedColumnVectorTestCollection1782(t, 3, 2, rows)
		closed := false
		defer func() {
			if !closed {
				_ = d.Close()
			}
		}()
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		beforeSegments := snapshotColumnAssetSegments5922(t, d, col)
		injected := errors.New("injected pre-publish prepared rebuild failure")
		restore := setColumnVectorGraphConstructionMatrixLastUseTestHook(func([]columnVectorGraphAssetRow, *columnVectorGraphConstructionMatrix) error {
			return injected
		})
		defer restore()

		if _, err := col.RebuildVectorIndex(def.Name); !errors.Is(err, injected) {
			t.Fatalf("RebuildVectorIndex error=%v want injected", err)
		}
		restore()
		afterSegments := snapshotColumnAssetSegments5922(t, d, col)
		if !reflect.DeepEqual(afterSegments, beforeSegments) {
			t.Fatalf("failed non-normalized rebuild leaked segments: before=%v after=%v", beforeSegments, afterSegments)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		closed = true

		reopened := openCollectionCommandWALDB(t, dir)
		defer func() { _ = reopened.Close() }()
		reopenedCol, err := NewCollectionManager(reopened).OpenCollection(col.Meta().Name)
		if err != nil {
			t.Fatalf("OpenCollection after reopen: %v", err)
		}
		stats, err := reopenedCol.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{})
		if err != nil {
			t.Fatalf("ColumnAssetGC after reopen: %v", err)
		}
		if !stats.Plan.Complete || stats.Plan.Segments.Unknown != 0 || stats.SegmentsDeleted != 0 {
			t.Fatalf("GC stats=%+v plan=%+v want complete clean plan with zero unknown/deleted", stats, stats.Plan.Segments)
		}
	})

	t.Run("cosine_normalized_base_and_graph_pre_publish_failure", func(t *testing.T) {
		meta := cosineNormalizedF32V1TestMeta()
		dir, d, col := openTypedMinimaCollectionMeta(t, meta)
		closed := false
		defer func() {
			if !closed {
				_ = d.Close()
			}
		}()
		ids := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
		docs := [][]byte{[]byte(`{"id":"a"}`), []byte(`{"id":"b"}`), []byte(`{"id":"c"}`)}
		vecs := [][]float32{
			{1, 0, 0, 0, 0, 0, 0, 0},
			{0, 1, 0, 0, 0, 0, 0, 0},
			{0, 0, 1, 0, 0, 0, 0, 0},
		}
		columns := []TypedColumnBatch{
			{Name: "embedding", Float32Vectors: vecs},
			{Name: "content", Strings: []string{"alpha", "beta", "gamma"}},
			{Name: "user", Strings: []string{"u1", "u2", "u3"}},
			{Name: "path", Strings: []string{"file1", "file2", "file3"}},
		}
		if _, _, err := col.InsertTypedBatchWithStats(ids, docs, columns); err != nil {
			t.Fatalf("InsertTypedBatchWithStats: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		beforeSegments := snapshotColumnAssetSegments5922(t, d, col)
		injected := errors.New("injected pre-publish cosine normalized failure after base transfer")
		restore := setColumnVectorGraphStablePublishTestHook(func(*columnVectorGraphPreparedPhysicalAsset) error {
			return injected
		})
		defer restore()

		if _, err := col.RebuildVectorIndex("embedding_graph"); !errors.Is(err, injected) {
			t.Fatalf("RebuildVectorIndex error=%v want injected", err)
		}
		restore()
		afterSegments := snapshotColumnAssetSegments5922(t, d, col)
		if !reflect.DeepEqual(afterSegments, beforeSegments) {
			t.Fatalf("failed cosine-normalized rebuild leaked segments: before=%v after=%v", beforeSegments, afterSegments)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		closed = true

		reopened := openTypedMinimaDB(t, dir)
		defer func() { _ = reopened.Close() }()
		reopenedCol, err := NewCollectionManager(reopened).OpenCollection(meta.Name)
		if err != nil {
			t.Fatalf("OpenCollection after reopen: %v", err)
		}
		stats, err := reopenedCol.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{})
		if err != nil {
			t.Fatalf("ColumnAssetGC after reopen: %v", err)
		}
		if !stats.Plan.Complete || stats.Plan.Segments.Unknown != 0 || stats.SegmentsDeleted != 0 {
			t.Fatalf("GC stats=%+v plan=%+v want complete clean plan with zero unknown/deleted", stats, stats.Plan.Segments)
		}
	})

	t.Run("cosine_normalized_base_preflight_concurrent_mutation_cleanup", func(t *testing.T) {
		meta := cosineNormalizedF32V1TestMeta()
		dir, d, col := openTypedMinimaCollectionMeta(t, meta)
		closed := false
		defer func() {
			if !closed {
				_ = d.Close()
			}
		}()
		ids := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
		docs := [][]byte{[]byte(`{"id":"a"}`), []byte(`{"id":"b"}`), []byte(`{"id":"c"}`)}
		vecs := [][]float32{
			{1, 0, 0, 0, 0, 0, 0, 0},
			{0, 1, 0, 0, 0, 0, 0, 0},
			{0, 0, 1, 0, 0, 0, 0, 0},
		}
		columns := []TypedColumnBatch{
			{Name: "embedding", Float32Vectors: vecs},
			{Name: "content", Strings: []string{"alpha", "beta", "gamma"}},
			{Name: "user", Strings: []string{"u1", "u2", "u3"}},
			{Name: "path", Strings: []string{"file1", "file2", "file3"}},
		}
		if _, _, err := col.InsertTypedBatchWithStats(ids, docs, columns); err != nil {
			t.Fatalf("InsertTypedBatchWithStats: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		otherMgr := NewCollectionManager(d)
		otherCol, err := otherMgr.OpenCollection(meta.Name)
		if err != nil {
			t.Fatalf("OpenCollection(concurrent writer): %v", err)
		}
		var insertErr error
		var afterInsertSegments map[string]int64
		restoreBuild := setColumnVectorGraphRebuildBeforeBuildTestHook(func() {
			_, _, insertErr = otherCol.InsertTypedBatchWithStats(
				[][]byte{[]byte("d")},
				[][]byte{[]byte(`{"id":"d"}`)},
				[]TypedColumnBatch{
					{Name: "embedding", Float32Vectors: [][]float32{{0, 0, 0, 1, 0, 0, 0, 0}}},
					{Name: "content", Strings: []string{"delta"}},
					{Name: "user", Strings: []string{"u4"}},
					{Name: "path", Strings: []string{"file4"}},
				},
			)
			if insertErr == nil {
				insertErr = otherMgr.FlushAll()
			}
			if insertErr == nil {
				afterInsertSegments = snapshotColumnAssetSegments5922(t, d, otherCol)
			}
		})
		defer restoreBuild()

		if _, err := col.RebuildVectorIndex("embedding_graph"); err == nil || (!errors.Is(err, ErrConcurrentMutation) && !strings.Contains(err.Error(), "concurrent schema modification detected")) {
			t.Fatalf("RebuildVectorIndex error=%v want concurrent modification preflight rejection", err)
		}
		restoreBuild()
		if insertErr != nil {
			t.Fatalf("concurrent insert during rebuild: %v", insertErr)
		}
		afterRebuildSegments := snapshotColumnAssetSegments5922(t, d, otherCol)
		if !reflect.DeepEqual(afterRebuildSegments, afterInsertSegments) {
			t.Fatalf("preflight-failed cosine rebuild leaked basePrepared segments: want=%v got=%v", afterInsertSegments, afterRebuildSegments)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint after preflight failure: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		closed = true

		reopened := openTypedMinimaDB(t, dir)
		defer func() { _ = reopened.Close() }()
		reopenedCol, err := NewCollectionManager(reopened).OpenCollection(meta.Name)
		if err != nil {
			t.Fatalf("OpenCollection after reopen: %v", err)
		}
		stats, err := reopenedCol.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{})
		if err != nil {
			t.Fatalf("ColumnAssetGC after reopen: %v", err)
		}
		if !stats.Plan.Complete || stats.Plan.Segments.Unknown != 0 || stats.SegmentsDeleted != 0 {
			t.Fatalf("GC stats=%+v plan=%+v want complete clean plan with zero unknown/deleted", stats, stats.Plan.Segments)
		}
	})
}

func TestColumnAssetGCPrePublishStableInsertFailureCleansUpTail5922(t *testing.T) {
	requireColumnAssetExactDestructiveGCTest(t)

	cases := []struct {
		name     string
		install  bool
		transfer bool
	}{
		{name: "abandon_before_install"},
		{name: "finish_failure_before_transfer", install: true},
		{name: "finish_failure_after_transfer_pre_publish", install: true, transfer: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
			d := openCollectionCommandWALDB(t, dir)
			closed := false
			defer func() {
				if !closed {
					_ = d.Close()
				}
			}()
			col := openEventsCollection5922(t, d)
			if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
				t.Fatalf("Insert e1: %v", err)
			}
			if err := d.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint: %v", err)
			}

			view, releaseView, err := col.prepareColumnPhysicalScanSnapshotView()
			if err != nil {
				t.Fatalf("prepareColumnPhysicalScanSnapshotView: %v", err)
			}
			cfg := view.FullConfig
			if releaseView != nil {
				releaseView()
			}
			livePlan, err := col.PlanColumnAssetReachability(context.Background(), ColumnAssetReachabilityOptions{SegmentDetails: true})
			if err != nil || !livePlan.Complete || len(livePlan.SegmentEntries) == 0 {
				t.Fatalf("initial reachability plan err=%v complete=%t entries=%+v", err, livePlan.Complete, livePlan.SegmentEntries)
			}
			liveFileID := livePlan.SegmentEntries[0].FileID
			committedSize := livePlan.SegmentEntries[0].Bytes

			candidate := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, 90, []byte("unrelated-reclaimable-candidate"))
			candidatePath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), candidate)
			if err != nil {
				t.Fatalf("columnAssetSegmentPath(candidate): %v", err)
			}

			captureLease, err := d.AcquireStableResourceCaptureLease()
			if err != nil {
				t.Fatalf("AcquireStableResourceCaptureLease: %v", err)
			}
			refs, stableResources, err := AppendColumnPhysicalAssetsWithStableResources(
				d.ColumnAssetRootDir(),
				cfg,
				liveFileID,
				[]StableColumnPhysicalAssetAppend{{
					Payload:    []byte("unpublished-stable-tail-payload"),
					Kind:       ColumnAssetKindTCS1PartImage,
					Generation: livePlan.ActiveManifestGeneration + 1,
					PartID:     999,
				}},
				d.StableResourceIdentityPinRegistry(),
				captureLease,
			)
			captureLease.Release()
			if err != nil {
				t.Fatalf("AppendColumnPhysicalAssetsWithStableResources: %v", err)
			}
			if len(refs) != 1 || stableResources == nil {
				t.Fatalf("refs=%d stableResources=%v want 1 non-nil", len(refs), stableResources)
			}
			lease, err := newColumnPublishPlanLease(col, ColumnPublishPlan{
				Enabled:              true,
				Collection:           col.Meta().Name,
				AppliedCommandLSN:    77,
				ManifestRootBaseID:   44,
				RootDelta:            ColumnManifestRootDelta{BaseRootID: 44},
				PreparedAssets:       []ColumnPreparedAsset{{Ref: refs[0], Rows: 1, Bytes: refs[0].Length, GenerationID: refs[0].Generation}},
				stableResources:      stableResources,
				stablePreparedAssets: true,
			})
			if err != nil {
				t.Fatalf("newColumnPublishPlanLease: %v", err)
			}

			var cleanupErr error
			if !tc.install {
				cleanupErr = lease.Abandon()
			} else {
				if _, err := lease.beginInstall(col.Meta().Name, 77, 44); err != nil {
					t.Fatalf("beginInstall: %v", err)
				}
				if tc.transfer {
					// Simulate transfer into a publisher context that fails pre-publication
					// and releases the transferred StableResourceSet.
					if err := lease.transferStableResources(backenddb.CommandWALPublishContext{}); err != nil && !errors.Is(err, rootpublication.ErrResourceOwnership) {
						t.Fatalf("transferStableResources: %v", err)
					}
				}
				cleanupErr = lease.finishFailure(errors.New("injected pre-publish failure"))
			}
			if cleanupErr != nil {
				t.Fatalf("pre-publish stable cleanup returned error=%v (want clean truncation without quarantine)", cleanupErr)
			}

			livePath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), refs[0])
			if err != nil {
				t.Fatalf("columnAssetSegmentPath(live): %v", err)
			}
			info, err := os.Stat(livePath)
			if err != nil {
				t.Fatalf("Stat(livePath): %v", err)
			}
			if info.Size() != committedSize {
				t.Fatalf("live segment size after pre-publish cleanup=%d want committedSize=%d", info.Size(), committedSize)
			}
			if err := d.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint before reopen: %v", err)
			}
			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			closed = true

			reopened := openCollectionCommandWALDB(t, dir)
			reopenedClosed := false
			defer func() {
				if !reopenedClosed {
					_ = reopened.Close()
				}
			}()
			reopenedCol := openEventsCollection5922(t, reopened)
			stats, err := reopenedCol.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
				CandidateRefs: []ColumnAssetRef{candidate},
			})
			if err != nil {
				t.Fatalf("default ColumnAssetGC after reopen failed: %v (stats=%+v)", err, stats)
			}
			if !stats.Plan.Complete || stats.Plan.Segments.Unknown != 0 || stats.SegmentsDeleted != 1 {
				t.Fatalf("GC stats=%+v plan=%+v want complete plan deleting unrelated candidate", stats, stats.Plan.Segments)
			}
			if _, err := os.Stat(candidatePath); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("candidate segment stat err=%v want ErrNotExist", err)
			}
			got, err := reopenedCol.Get([]byte("e1"))
			if err != nil || !bytes.Contains(got, []byte(`"did":"d1"`)) {
				t.Fatalf("Get(e1) after GC=%q err=%v", got, err)
			}
			if err := reopened.Checkpoint(); err != nil {
				t.Fatalf("Checkpoint after GC: %v", err)
			}
			if err := reopened.Close(); err != nil {
				t.Fatalf("Close after GC: %v", err)
			}
			reopenedClosed = true

			reopened2 := openCollectionCommandWALDB(t, dir)
			defer func() { _ = reopened2.Close() }()
			reopenedCol2 := openEventsCollection5922(t, reopened2)
			got2, err := reopenedCol2.Get([]byte("e1"))
			if err != nil || !bytes.Contains(got2, []byte(`"did":"d1"`)) {
				t.Fatalf("Get(e1) after second reopen=%q err=%v", got2, err)
			}
		})
	}
}

func TestColumnAssetGCTruncateUnpublishedTails5922(t *testing.T) {
	requireColumnAssetExactDestructiveGCTest(t)

	t.Run("recovers_crash_tail_and_reclaims_unrelated_candidate", func(t *testing.T) {
		dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
		d := openCollectionCommandWALDB(t, dir)
		closed := false
		defer func() {
			if !closed {
				_ = d.Close()
			}
		}()
		col := openEventsCollection5922(t, d)
		if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
			t.Fatalf("Insert e1: %v", err)
		}
		if _, err := col.Insert([]byte("e2"), []byte(`{"time_us":2,"kind":"post","did":"d2"}`)); err != nil {
			t.Fatalf("Insert e2: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		livePlan, err := col.PlanColumnAssetReachability(context.Background(), ColumnAssetReachabilityOptions{SegmentDetails: true})
		if err != nil || !livePlan.Complete || len(livePlan.SegmentEntries) == 0 {
			t.Fatalf("initial reachability plan err=%v complete=%t entries=%+v", err, livePlan.Complete, livePlan.SegmentEntries)
		}
		liveEntry := livePlan.SegmentEntries[0]
		committedSize := liveEntry.Bytes

		candidate := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, 90, []byte("unrelated-reclaimable-segment"))
		candidatePath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), candidate)
		if err != nil {
			t.Fatalf("columnAssetSegmentPath(candidate): %v", err)
		}

		// Simulate crash-left unpublished append tail past committed EOF.
		tailBytes := bytes.Repeat([]byte{0xAB}, 256)
		f, err := os.OpenFile(liveEntry.Path, os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			t.Fatalf("OpenFile(live segment): %v", err)
		}
		if _, err := f.Write(tailBytes); err != nil {
			_ = f.Close()
			t.Fatalf("Write tail: %v", err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatalf("Sync tail: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close tail: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close setup DB: %v", err)
		}
		closed = true

		reopened := openCollectionCommandWALDB(t, dir)
		reopenedClosed := false
		defer func() {
			if !reopenedClosed {
				_ = reopened.Close()
			}
		}()
		reopenedCol := openEventsCollection5922(t, reopened)

		// Default ColumnAssetGC MUST remain fail-closed.
		defaultStats, defaultErr := reopenedCol.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
			CandidateRefs: []ColumnAssetRef{candidate},
		})
		if !errors.Is(defaultErr, ErrColumnAssetReachabilityIncomplete) || !strings.Contains(defaultErr.Error(), "unknown_segments=1") {
			t.Fatalf("default ColumnAssetGC err=%v want ErrColumnAssetReachabilityIncomplete with unknown_segments=1", defaultErr)
		}
		if defaultStats.SegmentsDeleted != 0 || defaultStats.BytesDeleted != 0 {
			t.Fatalf("default GC unexpectedly deleted segments: %+v", defaultStats)
		}
		if info, err := os.Stat(liveEntry.Path); err != nil || info.Size() != committedSize+int64(len(tailBytes)) {
			t.Fatalf("default GC mutated tail segment: size=%d err=%v want %d", info.Size(), err, committedSize+int64(len(tailBytes)))
		}
		if _, err := os.Stat(candidatePath); err != nil {
			t.Fatalf("default GC removed candidate segment: %v", err)
		}

		// DryRun with TruncateUnpublishedTails: true MUST NOT mutate disk.
		dryStats, dryErr := reopenedCol.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
			DryRun:                   true,
			TruncateUnpublishedTails: true,
			CandidateRefs:            []ColumnAssetRef{candidate},
		})
		if dryErr != nil {
			t.Fatalf("DryRun ColumnAssetGC(TruncateUnpublishedTails=true): %v", dryErr)
		}
		if dryStats.Plan.Complete || dryStats.Plan.Segments.Unknown != 1 || dryStats.SegmentsDeleted != 0 {
			t.Fatalf("DryRun stats=%+v plan=%+v want incomplete dry-run", dryStats, dryStats.Plan.Segments)
		}
		if info, err := os.Stat(liveEntry.Path); err != nil || info.Size() != committedSize+int64(len(tailBytes)) {
			t.Fatalf("DryRun mutated tail segment: size=%d err=%v", info.Size(), err)
		}

		// Opt-in TruncateUnpublishedTails: true MUST truncate only the unpublished tail,
		// re-plan cleanly, and delete the unrelated reclaimable candidate segment.
		gcStats, gcErr := reopenedCol.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
			TruncateUnpublishedTails: true,
			CandidateRefs:            []ColumnAssetRef{candidate},
		})
		if gcErr != nil {
			t.Fatalf("ColumnAssetGC(TruncateUnpublishedTails=true): %v (stats=%+v)", gcErr, gcStats)
		}
		if !gcStats.Plan.Complete || gcStats.Plan.Segments.Unknown != 0 || gcStats.SegmentsDeleted != 1 {
			t.Fatalf("GC stats=%+v plan=%+v want complete plan and 1 deleted candidate", gcStats, gcStats.Plan.Segments)
		}
		if info, err := os.Stat(liveEntry.Path); err != nil || info.Size() != committedSize {
			t.Fatalf("post-GC live segment size=%d err=%v want committedSize=%d", info.Size(), err, committedSize)
		}
		if _, err := os.Stat(candidatePath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("candidate segment stat err=%v want ErrNotExist", err)
		}
		for _, tc := range []struct{ id, want string }{{"e1", `"did":"d1"`}, {"e2", `"did":"d2"`}} {
			got, err := reopenedCol.Get([]byte(tc.id))
			if err != nil || !bytes.Contains(got, []byte(tc.want)) {
				t.Fatalf("Get(%s) after tail-truncating GC=%q err=%v", tc.id, got, err)
			}
		}
		if err := reopened.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint after tail-truncating GC: %v", err)
		}
		if err := reopened.Close(); err != nil {
			t.Fatalf("Close after tail-truncating GC: %v", err)
		}
		reopenedClosed = true

		reopened2 := openCollectionCommandWALDB(t, dir)
		defer func() { _ = reopened2.Close() }()
		reopenedCol2 := openEventsCollection5922(t, reopened2)
		for _, tc := range []struct{ id, want string }{{"e1", `"did":"d1"`}, {"e2", `"did":"d2"`}} {
			got, err := reopenedCol2.Get([]byte(tc.id))
			if err != nil || !bytes.Contains(got, []byte(tc.want)) {
				t.Fatalf("Get(%s) after final reopen=%q err=%v", tc.id, got, err)
			}
		}
	})

	t.Run("negative_control_directory_entry_fails_closed", func(t *testing.T) {
		dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
		d := openCollectionCommandWALDB(t, dir)
		closed := false
		defer func() {
			if !closed {
				_ = d.Close()
			}
		}()
		col := openEventsCollection5922(t, d)
		if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
			t.Fatalf("Insert e1: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		livePlan, err := col.PlanColumnAssetReachability(context.Background(), ColumnAssetReachabilityOptions{SegmentDetails: true})
		if err != nil || !livePlan.Complete || len(livePlan.SegmentEntries) == 0 {
			t.Fatalf("initial reachability plan err=%v complete=%t entries=%+v", err, livePlan.Complete, livePlan.SegmentEntries)
		}
		liveEntry := livePlan.SegmentEntries[0]
		tailSize := liveEntry.Bytes + 128
		f, err := os.OpenFile(liveEntry.Path, os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			t.Fatalf("OpenFile: %v", err)
		}
		if _, err := f.Write(bytes.Repeat([]byte{0xCD}, 128)); err != nil {
			_ = f.Close()
			t.Fatalf("Write: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		namespace, err := columnAssetManagerNamespaceForRoot(d.ColumnAssetRootDir(), col.columnAssetLifecycleScope().namespace)
		if err != nil {
			t.Fatalf("columnAssetManagerNamespaceForRoot: %v", err)
		}
		if err := os.Mkdir(filepath.Join(namespace.SegmentDir, columnAssetSegmentFileName(99)), 0o700); err != nil {
			t.Fatalf("Mkdir: %v", err)
		}
		candidate := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, 90, []byte("must-retain-candidate"))
		candidatePath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), candidate)
		if err != nil {
			t.Fatalf("columnAssetSegmentPath: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		closed = true

		reopened := openCollectionCommandWALDB(t, dir)
		defer func() { _ = reopened.Close() }()
		reopenedCol := openEventsCollection5922(t, reopened)
		stats, err := reopenedCol.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
			TruncateUnpublishedTails: true,
			CandidateRefs:            []ColumnAssetRef{candidate},
		})
		if !errors.Is(err, ErrColumnAssetReachabilityIncomplete) {
			t.Fatalf("ColumnAssetGC(TruncateUnpublishedTails=true) with dir entry err=%v want ErrColumnAssetReachabilityIncomplete", err)
		}
		if stats.SegmentsDeleted != 0 {
			t.Fatalf("GC deleted segments despite non-eligible dir entry: %+v", stats)
		}
		if info, err := os.Stat(liveEntry.Path); err != nil || info.Size() != tailSize {
			t.Fatalf("live tail segment was mutated despite non-eligible sibling: size=%d err=%v want %d", info.Size(), err, tailSize)
		}
		if _, err := os.Stat(candidatePath); err != nil {
			t.Fatalf("candidate segment was deleted despite non-eligible dir entry: %v", err)
		}
	})

	t.Run("negative_control_interior_gap_fails_closed", func(t *testing.T) {
		dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
		d := openCollectionCommandWALDB(t, dir)
		closed := false
		defer func() {
			if !closed {
				_ = d.Close()
			}
		}()
		col := openEventsCollection5922(t, d)
		if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
			t.Fatalf("Insert e1: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		livePlan, err := col.PlanColumnAssetReachability(context.Background(), ColumnAssetReachabilityOptions{SegmentDetails: true})
		if err != nil || !livePlan.Complete || len(livePlan.SegmentEntries) == 0 {
			t.Fatalf("initial reachability plan err=%v complete=%t entries=%+v", err, livePlan.Complete, livePlan.SegmentEntries)
		}
		liveEntry := livePlan.SegmentEntries[0]

		// Write an 8 KiB non-zero interior gap + a second candidate ref + trailing 128 bytes.
		gap := bytes.Repeat([]byte{0x5A}, 8192)
		secondPayload := []byte("second-ref-after-large-interior-gap")
		trailing := bytes.Repeat([]byte{0xEE}, 128)
		secondOffset := liveEntry.Bytes + int64(len(gap))
		totalSize := secondOffset + int64(len(secondPayload)) + int64(len(trailing))
		f, err := os.OpenFile(liveEntry.Path, os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			t.Fatalf("OpenFile: %v", err)
		}
		for _, chunk := range [][]byte{gap, secondPayload, trailing} {
			if _, err := f.Write(chunk); err != nil {
				_ = f.Close()
				t.Fatalf("Write: %v", err)
			}
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatalf("Sync: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		afterGapRef := ColumnAssetRef{
			Kind:       ColumnAssetKindTCS1PartImage,
			Namespace:  col.columnAssetLifecycleScope().namespace,
			Generation: livePlan.ActiveManifestGeneration + 1,
			PartID:     555,
			FileID:     liveEntry.FileID,
			Offset:     secondOffset,
			Length:     int64(len(secondPayload)),
			Checksum:   page.Checksum(secondPayload),
		}
		candidate := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, 90, []byte("must-retain-candidate-on-interior-gap"))
		candidatePath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), candidate)
		if err != nil {
			t.Fatalf("columnAssetSegmentPath: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		closed = true

		reopened := openCollectionCommandWALDB(t, dir)
		defer func() { _ = reopened.Close() }()
		reopenedCol := openEventsCollection5922(t, reopened)
		stats, err := reopenedCol.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
			TruncateUnpublishedTails: true,
			CandidateRefs:            []ColumnAssetRef{afterGapRef, candidate},
		})
		if !errors.Is(err, ErrColumnAssetReachabilityIncomplete) {
			t.Fatalf("ColumnAssetGC(TruncateUnpublishedTails=true) with interior gap err=%v want ErrColumnAssetReachabilityIncomplete", err)
		}
		if stats.SegmentsDeleted != 0 {
			t.Fatalf("GC deleted segments despite interior gap: %+v", stats)
		}
		if info, err := os.Stat(liveEntry.Path); err != nil || info.Size() != totalSize {
			t.Fatalf("interior-gap segment was truncated: size=%d err=%v want %d", info.Size(), err, totalSize)
		}
		if _, err := os.Stat(candidatePath); err != nil {
			t.Fatalf("candidate segment was deleted despite interior gap: %v", err)
		}
	})

	t.Run("negative_control_inflight_stable_writer_pin_fails_closed", func(t *testing.T) {
		dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
		d := openCollectionCommandWALDB(t, dir)
		defer func() { _ = d.Close() }()
		col := openEventsCollection5922(t, d)
		if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
			t.Fatalf("Insert e1: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		livePlan, err := col.PlanColumnAssetReachability(context.Background(), ColumnAssetReachabilityOptions{SegmentDetails: true})
		if err != nil || !livePlan.Complete || len(livePlan.SegmentEntries) == 0 {
			t.Fatalf("initial reachability plan err=%v complete=%t entries=%+v", err, livePlan.Complete, livePlan.SegmentEntries)
		}
		liveEntry := livePlan.SegmentEntries[0]
		committedSize := liveEntry.Bytes

		view, releaseView, err := col.prepareColumnPhysicalScanSnapshotView()
		if err != nil {
			t.Fatalf("prepareColumnPhysicalScanSnapshotView: %v", err)
		}
		cfg := view.FullConfig
		if releaseView != nil {
			releaseView()
		}
		// Simulate an in-flight writer that appended bytes and holds a live
		// StableResourceSet (pre-lease / pre-publish) protecting its frontier.
		captureLease, err := d.AcquireStableResourceCaptureLease()
		if err != nil {
			t.Fatalf("AcquireStableResourceCaptureLease: %v", err)
		}
		refs, inflightResources, err := AppendColumnPhysicalAssetsWithStableResources(
			d.ColumnAssetRootDir(),
			cfg,
			liveEntry.FileID,
			[]StableColumnPhysicalAssetAppend{{
				Payload:    []byte("inflight-unpublished-writer-payload"),
				Kind:       ColumnAssetKindTCS1PartImage,
				Generation: livePlan.ActiveManifestGeneration + 1,
				PartID:     777,
			}},
			d.StableResourceIdentityPinRegistry(),
			captureLease,
		)
		captureLease.Release()
		if err != nil {
			t.Fatalf("AppendColumnPhysicalAssetsWithStableResources: %v", err)
		}
		released := false
		defer func() {
			if !released && inflightResources != nil {
				inflightResources.Release()
			}
		}()
		inflightEnd := refs[0].Offset + refs[0].Length

		candidate := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), col, 90, []byte("candidate-blocked-by-inflight-pin"))
		candidatePath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), candidate)
		if err != nil {
			t.Fatalf("columnAssetSegmentPath(candidate): %v", err)
		}

		// While inflightResources is held, TruncateUnpublishedTails MUST fail
		// closed without truncating the writer's synced bytes or deleting candidate.
		blockedStats, blockedErr := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
			TruncateUnpublishedTails: true,
			CandidateRefs:            []ColumnAssetRef{candidate},
		})
		if !errors.Is(blockedErr, ErrColumnAssetReachabilityIncomplete) {
			t.Fatalf("ColumnAssetGC(TruncateUnpublishedTails=true) with live writer pin err=%v want ErrColumnAssetReachabilityIncomplete", blockedErr)
		}
		if blockedStats.SegmentsDeleted != 0 {
			t.Fatalf("GC deleted segments despite live writer pin: %+v", blockedStats)
		}
		if info, err := os.Stat(liveEntry.Path); err != nil || info.Size() != inflightEnd {
			t.Fatalf("live writer bytes were truncated while StableResourceSet pinned: size=%d err=%v want %d", info.Size(), err, inflightEnd)
		}
		if _, err := os.Stat(candidatePath); err != nil {
			t.Fatalf("candidate segment was deleted despite live writer pin: %v", err)
		}

		// Once the writer abandons and releases its StableResourceSet, opt-in
		// tail truncation recovers the tail and deletes the unrelated candidate.
		inflightResources.Release()
		released = true

		recoveredStats, recoveredErr := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
			TruncateUnpublishedTails: true,
			CandidateRefs:            []ColumnAssetRef{candidate},
		})
		if recoveredErr != nil {
			t.Fatalf("ColumnAssetGC(TruncateUnpublishedTails=true) after writer pin release: %v (stats=%+v)", recoveredErr, recoveredStats)
		}
		if !recoveredStats.Plan.Complete || recoveredStats.Plan.Segments.Unknown != 0 || recoveredStats.SegmentsDeleted != 1 {
			t.Fatalf("post-release GC stats=%+v plan=%+v want complete plan deleting candidate", recoveredStats, recoveredStats.Plan.Segments)
		}
		if info, err := os.Stat(liveEntry.Path); err != nil || info.Size() != committedSize {
			t.Fatalf("post-release segment size=%d err=%v want committedSize=%d", info.Size(), err, committedSize)
		}
		if _, err := os.Stat(candidatePath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("candidate segment stat err=%v want ErrNotExist", err)
		}
	})

	t.Run("negative_control_older_pinned_snapshot_fails_closed", func(t *testing.T) {
		dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
		d := openCollectionCommandWALDB(t, dir)
		defer func() { _ = d.Close() }()
		col := openEventsCollection5922(t, d)
		if _, err := col.Insert([]byte("e1"), []byte(`{"time_us":1,"kind":"like","did":"d1"}`)); err != nil {
			t.Fatalf("Insert e1: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint(1): %v", err)
		}
		// Hold an older reader snapshot before a later write advances PlanCommitSeq.
		olderSnap := d.AcquireSnapshot()
		if olderSnap == nil {
			t.Fatal("AcquireSnapshot returned nil")
		}
		snapClosed := false
		defer func() {
			if !snapClosed {
				_ = olderSnap.Close()
			}
		}()

		if _, err := col.Insert([]byte("e2"), []byte(`{"time_us":2,"kind":"post","did":"d2"}`)); err != nil {
			t.Fatalf("Insert e2: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint(2): %v", err)
		}
		livePlan, err := col.PlanColumnAssetReachability(context.Background(), ColumnAssetReachabilityOptions{SegmentDetails: true})
		if err != nil || !livePlan.Complete || len(livePlan.SegmentEntries) == 0 {
			t.Fatalf("reachability plan err=%v complete=%t entries=%+v", err, livePlan.Complete, livePlan.SegmentEntries)
		}
		liveEntry := livePlan.SegmentEntries[0]
		committedSize := liveEntry.Bytes

		// Append trailing bytes that look unpublished to the active manifest while
		// olderSnap is pinned below PlanCommitSeq.
		tailBytes := bytes.Repeat([]byte{0x77}, 128)
		f, err := os.OpenFile(liveEntry.Path, os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			t.Fatalf("OpenFile: %v", err)
		}
		if _, err := f.Write(tailBytes); err != nil {
			_ = f.Close()
			t.Fatalf("Write tail: %v", err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatalf("Sync tail: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close tail: %v", err)
		}
		withTailSize := committedSize + int64(len(tailBytes))

		// While olderSnap is pinned, TruncateUnpublishedTails MUST fail closed
		// without truncating the segment.
		blockedStats, blockedErr := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
			TruncateUnpublishedTails: true,
		})
		if !errors.Is(blockedErr, ErrColumnAssetReachabilityIncomplete) {
			t.Fatalf("ColumnAssetGC(TruncateUnpublishedTails=true) with older pinned snapshot err=%v want ErrColumnAssetReachabilityIncomplete", blockedErr)
		}
		if blockedStats.SegmentsDeleted != 0 {
			t.Fatalf("GC deleted segments despite older pinned snapshot: %+v", blockedStats)
		}
		if info, err := os.Stat(liveEntry.Path); err != nil || info.Size() != withTailSize {
			t.Fatalf("segment was truncated while older snapshot pinned: size=%d err=%v want %d", info.Size(), err, withTailSize)
		}

		// After releasing the older snapshot, opt-in tail truncation succeeds.
		if err := olderSnap.Close(); err != nil {
			t.Fatalf("olderSnap.Close: %v", err)
		}
		snapClosed = true
		recoveredStats, recoveredErr := col.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
			TruncateUnpublishedTails: true,
		})
		if recoveredErr != nil {
			t.Fatalf("ColumnAssetGC(TruncateUnpublishedTails=true) after snapshot release: %v", recoveredErr)
		}
		if !recoveredStats.Plan.Complete || recoveredStats.Plan.Segments.Unknown != 0 {
			t.Fatalf("post-snapshot-release stats=%+v plan=%+v want complete clean plan", recoveredStats, recoveredStats.Plan.Segments)
		}
		if info, err := os.Stat(liveEntry.Path); err != nil || info.Size() != committedSize {
			t.Fatalf("post-snapshot-release segment size=%d err=%v want %d", info.Size(), err, committedSize)
		}
	})
}

func TestColumnAssetGCAfterCompactionAndCompactStorageColumnShredded6123(t *testing.T) {
	requireColumnAssetExactDestructiveGCTest(t)
	ctx := context.Background()

	openShreddedCollectionInDir := func(t *testing.T) (string, *backenddb.DB, *Collection) {
		t.Helper()
		dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
		d := openCollectionCommandWALDB(t, dir)
		mgr := NewCollectionManager(d)
		if _, err := mgr.CreateCollection(&CollectionMeta{
			Name: "bluesky",
			Options: CollectionOptions{
				PrimaryLayout: PrimaryLayoutColumnShredded,
				ColumnStore: &ColumnStoreConfig{
					Enabled: true,
					Columns: []ColumnStoreColumn{
						{Name: "time_us", Path: "time_us", ValueType: ColumnStoreValueInt64},
						{Name: "kind", Path: "kind", ValueType: ColumnStoreValueString},
						{Name: "did", Path: "did", ValueType: ColumnStoreValueString},
					},
					RetainedPayload:         ColumnRetainedPayloadNonColumn,
					RetainedPayloadEncoding: ColumnRetainedPayloadEncodingSemanticStreamV1,
					Reconstruction:          ColumnReconstructionRetainedPayloadAndColumns,
				},
			},
		}); err != nil {
			_ = d.Close()
			t.Fatalf("CreateCollection: %v", err)
		}
		col, err := mgr.OpenCollection("bluesky")
		if err != nil {
			_ = d.Close()
			t.Fatalf("OpenCollection: %v", err)
		}
		// Insert multiple batches so compaction has multiple insert-only parts to merge.
		for batch := 0; batch < 3; batch++ {
			ids := make([][]byte, 0, 10)
			docs := make([][]byte, 0, 10)
			for i := 0; i < 10; i++ {
				n := batch*10 + i
				ids = append(ids, []byte(fmt.Sprintf("doc-%04d", n)))
				docs = append(docs, []byte(fmt.Sprintf(`{"time_us":%d,"kind":"commit","did":"did:plc:%04d","extra":"payload-%d"}`, 1700000000+n, n, n)))
			}
			if _, err := col.InsertBatch(ids, docs); err != nil {
				_ = d.Close()
				t.Fatalf("InsertBatch %d: %v", batch, err)
			}
		}
		return dir, d, col
	}

	openShreddedCollection := func(t *testing.T) (*backenddb.DB, *Collection) {
		t.Helper()
		_, d, col := openShreddedCollectionInDir(t)
		t.Cleanup(func() { _ = d.Close() })
		return d, col
	}

	t.Run("jsonbench_compact_after_load_sequence", func(t *testing.T) {
		d, col := openShreddedCollection(t)

		mergeStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts:   true,
			TargetMergedPartRows:   DefaultTargetMergedPartRows,
			TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
		})
		if err != nil {
			t.Fatalf("ColumnStoreCompact: %v", err)
		}
		if !mergeStats.Compacted || len(mergeStats.SupersededRefs) == 0 {
			t.Fatalf("expected insert-only merge compaction with superseded refs, got %+v", mergeStats)
		}

		rwStats, err := col.ColumnAssetRewrite(ctx, ColumnAssetRewriteOptions{
			CandidateRefs: mergeStats.SupersededRefs,
		})
		if err != nil {
			t.Fatalf("ColumnAssetRewrite: %v", err)
		}
		supersededRefs := make([]ColumnAssetRef, 0, len(mergeStats.SupersededRefs)+len(rwStats.SupersededRefs))
		supersededRefs = append(supersededRefs, mergeStats.SupersededRefs...)
		supersededRefs = append(supersededRefs, rwStats.SupersededRefs...)

		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		if _, err := col.CompactStorage(ctx, CompactStorageOptions{SyncEachPhase: true}); err != nil {
			t.Fatalf("CompactStorage: %v", err)
		}
		if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
			t.Fatalf("AdvanceColumnAssetDurableFallback: %v", err)
		}
		gcStats, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{
			CandidateRefs: supersededRefs,
		})
		if err != nil {
			t.Fatalf("ColumnAssetGC after CompactStorage: %v", err)
		}
		if !gcStats.Plan.Complete || gcStats.Plan.Segments.Missing != 0 {
			t.Fatalf("post-compaction GC plan incomplete or missing: %+v", gcStats.Plan.Segments)
		}

		// Verify documents remain fully readable and reconstructible.
		got, err := col.Get([]byte("doc-0015"))
		if err != nil {
			t.Fatalf("Get doc-0015 after compaction+GC: %v", err)
		}
		if !strings.Contains(string(got), `"payload-15"`) || !strings.Contains(string(got), `"did:plc:0015"`) {
			t.Fatalf("unexpected reconstructed doc-0015: %s", got)
		}
	})

	t.Run("idempotent_gc_with_already_reclaimed_candidate_refs", func(t *testing.T) {
		_, col := openShreddedCollection(t)

		mergeStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts:   true,
			TargetMergedPartRows:   DefaultTargetMergedPartRows,
			TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
		})
		if err != nil {
			t.Fatalf("ColumnStoreCompact: %v", err)
		}
		if !mergeStats.Compacted || len(mergeStats.SupersededRefs) == 0 {
			t.Fatalf("expected insert-only merge compaction with superseded refs, got %+v", mergeStats)
		}
		if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
			t.Fatalf("AdvanceColumnAssetDurableFallback: %v", err)
		}
		firstGC, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{
			CandidateRefs: mergeStats.SupersededRefs,
		})
		if err != nil {
			t.Fatalf("first ColumnAssetGC: %v", err)
		}
		if firstGC.SegmentsDeleted == 0 {
			t.Fatalf("expected first ColumnAssetGC to delete superseded segment, got %+v", firstGC)
		}
		// Calling ColumnAssetGC again with the same already-reclaimed CandidateRefs
		// must succeed as a no-op instead of failing with missing_segments=1.
		secondGC, err := col.ColumnAssetGC(ctx, ColumnAssetGCOptions{
			CandidateRefs: mergeStats.SupersededRefs,
		})
		if err != nil {
			t.Fatalf("second ColumnAssetGC with already-reclaimed CandidateRefs: %v", err)
		}
		if !secondGC.Plan.Complete || secondGC.Plan.Segments.Missing != 0 || secondGC.SegmentsDeleted != 0 {
			t.Fatalf("second GC stats=%+v plan=%+v want complete no-op", secondGC, secondGC.Plan.Segments)
		}
	})

	t.Run("fail_closed_when_missing_segment_is_protected_or_snapshot_pinned", func(t *testing.T) {
		d, col := openShreddedCollection(t)

		// Pin an older snapshot before compaction so CandidateRefs are promoted
		// to PinnedSnapshot (Protected) during destructive GC.
		olderSnap := d.AcquireSnapshot()
		defer func() { _ = olderSnap.Close() }()

		mergeStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts:   true,
			TargetMergedPartRows:   DefaultTargetMergedPartRows,
			TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
		})
		if err != nil {
			t.Fatalf("ColumnStoreCompact: %v", err)
		}
		if !mergeStats.Compacted || len(mergeStats.SupersededRefs) == 0 {
			t.Fatalf("expected insert-only merge compaction with superseded refs, got %+v", mergeStats)
		}
		if err := col.AdvanceColumnAssetDurableFallback(ctx); err != nil {
			t.Fatalf("AdvanceColumnAssetDurableFallback: %v", err)
		}
		// Remove the superseded segment out-of-band while olderSnap still pins it.
		supersededPath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), mergeStats.SupersededRefs[0])
		if err != nil {
			t.Fatalf("columnAssetSegmentPath: %v", err)
		}
		if err := os.Remove(supersededPath); err != nil {
			t.Fatalf("os.Remove superseded segment: %v", err)
		}

		// Because olderSnap is pinned, ProtectCandidateRefsForOlderSnapshots marks
		// CandidateRefs as Protected; the missing segment MUST still fail closed.
		_, err = col.ColumnAssetGC(ctx, ColumnAssetGCOptions{
			CandidateRefs: mergeStats.SupersededRefs,
		})
		if !errors.Is(err, ErrColumnAssetReachabilityIncomplete) || !strings.Contains(err.Error(), "missing_segments=1") {
			t.Fatalf("ColumnAssetGC with snapshot-pinned missing candidate err=%v want ErrColumnAssetReachabilityIncomplete with missing_segments=1", err)
		}

		// A missing segment referenced by PinnedRefs must also fail closed even
		// after the older snapshot is closed.
		if err := olderSnap.Close(); err != nil {
			t.Fatalf("olderSnap.Close: %v", err)
		}
		_, err = col.ColumnAssetGC(ctx, ColumnAssetGCOptions{
			PinnedRefs: []ColumnAssetRef{mergeStats.SupersededRefs[0]},
		})
		if !errors.Is(err, ErrColumnAssetReachabilityIncomplete) || !strings.Contains(err.Error(), "missing_segments=1") {
			t.Fatalf("ColumnAssetGC with missing PinnedRef err=%v want ErrColumnAssetReachabilityIncomplete with missing_segments=1", err)
		}
	})

	t.Run("reopen_with_already_reclaimed_candidate_refs", func(t *testing.T) {
		dir, d, col := openShreddedCollectionInDir(t)

		mergeStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts:   true,
			TargetMergedPartRows:   DefaultTargetMergedPartRows,
			TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
		})
		if err != nil {
			_ = d.Close()
			t.Fatalf("ColumnStoreCompact: %v", err)
		}
		if !mergeStats.Compacted || len(mergeStats.SupersededRefs) == 0 {
			_ = d.Close()
			t.Fatalf("expected insert-only merge compaction with superseded refs, got %+v", mergeStats)
		}
		if err := d.Checkpoint(); err != nil {
			_ = d.Close()
			t.Fatalf("Checkpoint: %v", err)
		}
		if _, err := col.CompactStorage(ctx, CompactStorageOptions{SyncEachPhase: true}); err != nil {
			_ = d.Close()
			t.Fatalf("CompactStorage: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close before reopen: %v", err)
		}

		// Reopen the database and run ColumnAssetGC with the previously
		// collected (and already reclaimed) CandidateRefs.
		reopenedDB := openCollectionCommandWALDB(t, dir)
		defer func() { _ = reopenedDB.Close() }()
		reopenedCol, err := NewCollectionManager(reopenedDB).OpenCollection("bluesky")
		if err != nil {
			t.Fatalf("OpenCollection after reopen: %v", err)
		}
		gcStats, err := reopenedCol.ColumnAssetGC(ctx, ColumnAssetGCOptions{
			CandidateRefs: mergeStats.SupersededRefs,
		})
		if err != nil {
			t.Fatalf("ColumnAssetGC after reopen with already-reclaimed CandidateRefs: %v", err)
		}
		if !gcStats.Plan.Complete || gcStats.Plan.Segments.Missing != 0 || gcStats.SegmentsDeleted != 0 {
			t.Fatalf("post-reopen GC stats=%+v plan=%+v want complete no-op", gcStats, gcStats.Plan.Segments)
		}

		got, err := reopenedCol.Get([]byte("doc-0015"))
		if err != nil {
			t.Fatalf("Get doc-0015 after reopen+GC: %v", err)
		}
		if !strings.Contains(string(got), `"payload-15"`) || !strings.Contains(string(got), `"did:plc:0015"`) {
			t.Fatalf("unexpected reconstructed doc-0015 after reopen: %s", got)
		}
	})

	t.Run("reopen_fail_closed_when_recovery_protected_segment_missing", func(t *testing.T) {
		dir, d, col := openShreddedCollectionInDir(t)

		mergeStats, err := col.ColumnStoreCompact(ctx, ColumnStoreCompactOptions{
			MergeInsertOnlyParts:   true,
			TargetMergedPartRows:   DefaultTargetMergedPartRows,
			TypedColumnCompression: ColumnStoreTypedColumnCompressionZSTD,
		})
		if err != nil {
			_ = d.Close()
			t.Fatalf("ColumnStoreCompact: %v", err)
		}
		if !mergeStats.Compacted || len(mergeStats.SupersededRefs) == 0 || len(mergeStats.PublishedRefs) == 0 {
			_ = d.Close()
			t.Fatalf("expected insert-only merge compaction with superseded and published refs, got %+v", mergeStats)
		}
		if err := d.Checkpoint(); err != nil {
			_ = d.Close()
			t.Fatalf("Checkpoint: %v", err)
		}
		if _, err := col.CompactStorage(ctx, CompactStorageOptions{SyncEachPhase: true}); err != nil {
			_ = d.Close()
			t.Fatalf("CompactStorage: %v", err)
		}
		liveSegPath, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), mergeStats.PublishedRefs[0])
		if err != nil {
			_ = d.Close()
			t.Fatalf("columnAssetSegmentPath live segment: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close before reopen: %v", err)
		}

		reopenedDB := openCollectionCommandWALDB(t, dir)
		defer func() { _ = reopenedDB.Close() }()
		reopenedCol, err := NewCollectionManager(reopenedDB).OpenCollection("bluesky")
		if err != nil {
			t.Fatalf("OpenCollection after reopen: %v", err)
		}

		// A missing segment referenced by PinnedRefs must fail closed after reopen.
		_, err = reopenedCol.ColumnAssetGC(ctx, ColumnAssetGCOptions{
			PinnedRefs: []ColumnAssetRef{mergeStats.SupersededRefs[0]},
		})
		if !errors.Is(err, ErrColumnAssetReachabilityIncomplete) || !strings.Contains(err.Error(), "missing_segments=1") {
			t.Fatalf("ColumnAssetGC after reopen with missing PinnedRef err=%v want ErrColumnAssetReachabilityIncomplete with missing_segments=1", err)
		}

		// Delete the active/recovery-protected live segment after reopen.
		// Even with already-reclaimed CandidateRefs passed in, GC must fail
		// closed on the missing recovery-protected live segment without
		// deleting anything.
		if err := os.Remove(liveSegPath); err != nil {
			t.Fatalf("os.Remove live segment after reopen: %v", err)
		}
		gcStats, err := reopenedCol.ColumnAssetGC(ctx, ColumnAssetGCOptions{
			CandidateRefs: mergeStats.SupersededRefs,
		})
		if err == nil {
			t.Fatalf("ColumnAssetGC after reopen with missing recovery-protected segment succeeded unexpectedly: %+v", gcStats)
		}
		if !errors.Is(err, ErrColumnAssetReachabilityIncomplete) && !strings.Contains(err.Error(), filepath.Base(liveSegPath)) {
			t.Fatalf("ColumnAssetGC after reopen with missing recovery-protected segment err=%v want fail-closed error referencing %s", err, filepath.Base(liveSegPath))
		}
		if gcStats.SegmentsDeleted != 0 {
			t.Fatalf("ColumnAssetGC deleted segments despite missing recovery-protected segment: %+v", gcStats)
		}
	})
}

func openEventsCollectionForColumnAssetGCTest(t testing.TB, mgr *CollectionManager) *Collection {
	t.Helper()
	col, err := mgr.OpenCollection("events")
	if err != nil {
		t.Fatalf("OpenCollection(events): %v", err)
	}
	return col
}

func TestColumnAssetGCMaxStalePlanRetriesConvergesAfterPartialDeletion(t *testing.T) {
	requireColumnAssetExactDestructiveGCTest(t)
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()

	mgrA := NewCollectionManager(d)
	mgrB := NewCollectionManager(d)
	colA := openEventsCollectionForColumnAssetGCTest(t, mgrA)
	colB := openEventsCollectionForColumnAssetGCTest(t, mgrB)

	if _, err := colA.Insert([]byte("seed"), []byte(`{"time_us":1,"kind":"like","did":"d0"}`)); err != nil {
		t.Fatalf("seed Insert: %v", err)
	}
	c1 := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), colA, 201, []byte("stale-retry-seg-1"))
	c2 := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), colA, 202, []byte("stale-retry-seg-2-longer"))
	c3 := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), colA, 203, []byte("stale-retry-seg-3-longest"))
	p1, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), c1)
	if err != nil {
		t.Fatalf("p1: %v", err)
	}
	p2, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), c2)
	if err != nil {
		t.Fatalf("p2: %v", err)
	}
	p3, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), c3)
	if err != nil {
		t.Fatalf("p3: %v", err)
	}

	// First prove default MaxStalePlanRetries=0 still returns ErrColumnAssetGCPlanStale
	// after partial deletion progress when root publication advances mid-loop.
	advances := 0
	restoreHooks := setColumnAssetGCTestHooks(func(path string) error {
		removeErr := os.Remove(path)
		if removeErr == nil && path == p1 {
			advances++
			if _, insErr := colB.Insert([]byte("adv-default"), []byte(`{"time_us":2,"kind":"like","did":"d1"}`)); insErr != nil {
				t.Errorf("concurrent insert adv-default: %v", insErr)
			} else if cpErr := d.Checkpoint(); cpErr != nil {
				t.Errorf("checkpoint after adv-default: %v", cpErr)
			}
		}
		return removeErr
	}, nil)
	partialStats, partialErr := colA.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		CandidateRefs: []ColumnAssetRef{c1, c2, c3},
	})
	restoreHooks()
	if !errors.Is(partialErr, ErrColumnAssetGCPlanStale) {
		t.Fatalf("default ColumnAssetGC err=%v want ErrColumnAssetGCPlanStale", partialErr)
	}
	if partialStats.SegmentsDeleted != 1 || partialStats.BytesDeleted != c1.Length {
		t.Fatalf("default partial stats=%+v want 1 deleted (%d bytes)", partialStats, c1.Length)
	}
	if _, err := os.Stat(p1); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("p1 stat err=%v want ErrNotExist", err)
	}

	// Re-create c1 so we exercise 3 segments with 2 mid-loop root advances and
	// verify MaxStalePlanRetries converges cleanly across 3 passes.
	c1 = writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), colA, 201, []byte("stale-retry-seg-1"))
	advances = 0
	restoreHooks = setColumnAssetGCTestHooks(func(path string) error {
		removeErr := os.Remove(path)
		if removeErr == nil && (path == p1 || path == p2) {
			advances++
			docID := []byte(fmt.Sprintf("adv-retry-%d", advances))
			doc := []byte(fmt.Sprintf(`{"time_us":%d,"kind":"post","did":"d%d"}`, 10+advances, advances))
			if _, insErr := colB.Insert(docID, doc); insErr != nil {
				t.Errorf("concurrent insert %s: %v", docID, insErr)
			} else if cpErr := d.Checkpoint(); cpErr != nil {
				t.Errorf("checkpoint after %s: %v", docID, cpErr)
			}
		}
		return removeErr
	}, nil)
	defer restoreHooks()

	stats, err := colA.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		CandidateRefs:       []ColumnAssetRef{c1, c2, c3},
		MaxStalePlanRetries: 8,
	})
	if err != nil {
		t.Fatalf("ColumnAssetGC with MaxStalePlanRetries: %v", err)
	}
	wantBytes := c1.Length + c2.Length + c3.Length
	if stats.SegmentsDeleted != 3 || stats.BytesDeleted != wantBytes {
		t.Fatalf("cumulative deleted stats=%+v want 3 segments, %d bytes", stats, wantBytes)
	}
	if stats.SegmentsEligible != 3 || stats.BytesEligible != wantBytes {
		t.Fatalf("cumulative eligible stats=%+v want 3 segments, %d bytes", stats, wantBytes)
	}
	if advances != 2 {
		t.Fatalf("expected 2 mid-loop root advances, got %d", advances)
	}
	for _, p := range []string{p1, p2, p3} {
		if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("candidate %q still exists or unexpected stat error: %v", p, err)
		}
	}
	for _, id := range []string{"seed", "adv-default", "adv-retry-1", "adv-retry-2"} {
		if _, err := colA.Get([]byte(id)); err != nil {
			t.Fatalf("live doc %q unreadable after multi-pass GC: %v", id, err)
		}
	}
}

func TestColumnAssetGCMaxStalePlanRetriesBoundAndContextCancel(t *testing.T) {
	requireColumnAssetExactDestructiveGCTest(t)
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()

	mgrA := NewCollectionManager(d)
	mgrB := NewCollectionManager(d)
	colA := openEventsCollectionForColumnAssetGCTest(t, mgrA)
	colB := openEventsCollectionForColumnAssetGCTest(t, mgrB)

	if _, err := colA.Insert([]byte("seed"), []byte(`{"time_us":1,"kind":"like","did":"d0"}`)); err != nil {
		t.Fatalf("seed Insert: %v", err)
	}
	c1 := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), colA, 211, []byte("bound-seg-1"))
	c2 := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), colA, 212, []byte("bound-seg-2"))
	c3 := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), colA, 213, []byte("bound-seg-3"))

	// Trigger a root advance on every removal so MaxStalePlanRetries=1 (2 total
	// attempts) deletes c1 and c2, then exhausts retries and returns stale with
	// cumulative progress preserved.
	seq := 0
	restoreHooks := setColumnAssetGCTestHooks(func(path string) error {
		removeErr := os.Remove(path)
		if removeErr == nil {
			seq++
			docID := []byte(fmt.Sprintf("bound-adv-%d", seq))
			doc := []byte(fmt.Sprintf(`{"time_us":%d,"kind":"like","did":"d%d"}`, 20+seq, seq))
			if _, insErr := colB.Insert(docID, doc); insErr != nil {
				t.Errorf("concurrent insert %s: %v", docID, insErr)
			} else if cpErr := d.Checkpoint(); cpErr != nil {
				t.Errorf("checkpoint after %s: %v", docID, cpErr)
			}
		}
		return removeErr
	}, nil)
	stats, err := colA.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		CandidateRefs:       []ColumnAssetRef{c1, c2, c3},
		MaxStalePlanRetries: 1,
	})
	restoreHooks()
	if !errors.Is(err, ErrColumnAssetGCPlanStale) && !errors.Is(err, backenddb.ErrRecoverableRootSetStale) {
		t.Fatalf("bounded retry err=%v want ErrColumnAssetGCPlanStale or ErrRecoverableRootSetStale", err)
	}
	if stats.SegmentsDeleted != 2 || stats.BytesDeleted != c1.Length+c2.Length {
		t.Fatalf("bounded retry stats=%+v want 2 deleted (%d bytes)", stats, c1.Length+c2.Length)
	}

	// Verify canceled context terminates cleanly without further deletion.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	_, cancelErr := colA.ColumnAssetGC(canceledCtx, ColumnAssetGCOptions{
		CandidateRefs:       []ColumnAssetRef{c3},
		MaxStalePlanRetries: 8,
	})
	if !errors.Is(cancelErr, context.Canceled) {
		t.Fatalf("canceled ColumnAssetGC err=%v want context.Canceled", cancelErr)
	}
}

func TestColumnAssetGCMaxStalePlanRetriesConcurrentWriterRace(t *testing.T) {
	requireColumnAssetExactDestructiveGCTest(t)
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()

	mgrA := NewCollectionManager(d)
	mgrB := NewCollectionManager(d)
	colA := openEventsCollectionForColumnAssetGCTest(t, mgrA)
	colB := openEventsCollectionForColumnAssetGCTest(t, mgrB)

	if _, err := colA.Insert([]byte("seed"), []byte(`{"time_us":1,"kind":"like","did":"d0"}`)); err != nil {
		t.Fatalf("seed Insert: %v", err)
	}
	candidates := make([]ColumnAssetRef, 0, 4)
	for i := 0; i < 4; i++ {
		candidates = append(candidates, writeColumnAssetGCCandidateSegmentM15B(
			t, d.ColumnAssetRootDir(), colA, uint32(220+i),
			[]byte(fmt.Sprintf("concurrent-gc-candidate-%d", i)),
		))
	}

	// Run a bounded burst of background writes while GC retries from fresh plans.
	errCh := make(chan error, 1)
	go func() {
		for i := 0; i < 6; i++ {
			docID := []byte(fmt.Sprintf("bg-doc-%d", i))
			doc := []byte(fmt.Sprintf(`{"time_us":%d,"kind":"post","did":"bg%d"}`, 100+i, i))
			if _, err := colB.Insert(docID, doc); err != nil {
				errCh <- err
				return
			}
		}
		errCh <- nil
	}()

	stats, gcErr := colA.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		CandidateRefs:       candidates,
		MaxStalePlanRetries: 16,
	})
	if writerErr := <-errCh; writerErr != nil {
		t.Fatalf("concurrent writer: %v", writerErr)
	}
	totalDeleted := stats.SegmentsDeleted
	needFollowUp := false
	if gcErr != nil {
		// A concurrent insert can append column-asset bytes after GC captures its
		// manifest references, causing reachability to fail closed with
		// ErrColumnAssetReachabilityIncomplete (unknown_segments>0), or exhaust
		// stale-plan retries under heavy scheduling contention. Once the writer
		// burst finishes, a follow-up GC pass must converge cleanly.
		if !errors.Is(gcErr, ErrColumnAssetReachabilityIncomplete) &&
			!errors.Is(gcErr, ErrColumnAssetGCPlanStale) &&
			!errors.Is(gcErr, backenddb.ErrRecoverableRootSetStale) {
			t.Fatalf("ColumnAssetGC with concurrent writer burst: unexpected error %v (stats=%+v)", gcErr, stats)
		}
		needFollowUp = true
	} else if totalDeleted < len(candidates) {
		// Under ProtectCandidateRefsForOlderSnapshots, an active transient
		// reader snapshot held by the concurrent writer burst can legitimately
		// pin the candidate refs and complete cleanly without deleting them.
		// Require an observed snapshot pin (never silent retention) and verify
		// post-burst convergence below.
		if stats.Plan.Sources.PinnedRefs == 0 {
			t.Fatalf("concurrent GC retained candidates without error or snapshot pin: deleted=%d want=%d (initial stats=%+v)", totalDeleted, len(candidates), stats)
		}
		needFollowUp = true
	}
	if needFollowUp {
		var remaining []ColumnAssetRef
		for _, ref := range candidates {
			p, pathErr := columnAssetSegmentPath(d.ColumnAssetRootDir(), ref)
			if pathErr != nil {
				t.Fatalf("columnAssetSegmentPath(%d): %v", ref.FileID, pathErr)
			}
			if _, statErr := os.Stat(p); statErr == nil {
				remaining = append(remaining, ref)
			} else if !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("stat %q: %v", p, statErr)
			}
		}
		if len(remaining) > 0 {
			followStats, followErr := colA.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
				CandidateRefs:       remaining,
				MaxStalePlanRetries: 16,
			})
			if followErr != nil {
				t.Fatalf("follow-up ColumnAssetGC after writer burst: %v (stats=%+v)", followErr, followStats)
			}
			if followStats.Plan.Sources.PinnedRefs != 0 {
				t.Fatalf("follow-up ColumnAssetGC after writer burst still saw PinnedRefs=%d (stats=%+v)", followStats.Plan.Sources.PinnedRefs, followStats)
			}
			totalDeleted += followStats.SegmentsDeleted
		}
	}
	if totalDeleted != len(candidates) {
		t.Fatalf("concurrent GC total deleted=%d want %d (initial stats=%+v)", totalDeleted, len(candidates), stats)
	}
	for _, ref := range candidates {
		p, pathErr := columnAssetSegmentPath(d.ColumnAssetRootDir(), ref)
		if pathErr != nil {
			t.Fatalf("columnAssetSegmentPath(%d): %v", ref.FileID, pathErr)
		}
		if _, statErr := os.Stat(p); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("candidate %q still exists or unexpected stat error: %v", p, statErr)
		}
	}
	if _, err := colA.Get([]byte("seed")); err != nil {
		t.Fatalf("Get seed after concurrent GC: %v", err)
	}
	for i := 0; i < 6; i++ {
		id := []byte(fmt.Sprintf("bg-doc-%d", i))
		if _, err := colA.Get(id); err != nil {
			t.Fatalf("Get %q after concurrent GC: %v", id, err)
		}
	}
}

func TestColumnAssetGCMaxStalePlanRetriesPreservesJoinedSyncError(t *testing.T) {
	requireColumnAssetExactDestructiveGCTest(t)
	dir := prepareColumnAssetReachabilityCommandWALDirM15A(t)
	d := openCollectionCommandWALDB(t, dir)
	defer func() { _ = d.Close() }()

	mgrA := NewCollectionManager(d)
	mgrB := NewCollectionManager(d)
	colA := openEventsCollectionForColumnAssetGCTest(t, mgrA)
	colB := openEventsCollectionForColumnAssetGCTest(t, mgrB)

	if _, err := colA.Insert([]byte("seed"), []byte(`{"time_us":1,"kind":"like","did":"d0"}`)); err != nil {
		t.Fatalf("seed Insert: %v", err)
	}
	c1 := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), colA, 231, []byte("sync-err-seg-1"))
	c2 := writeColumnAssetGCCandidateSegmentM15B(t, d.ColumnAssetRootDir(), colA, 232, []byte("sync-err-seg-2"))
	p1, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), c1)
	if err != nil {
		t.Fatalf("p1: %v", err)
	}
	p2, err := columnAssetSegmentPath(d.ColumnAssetRootDir(), c2)
	if err != nil {
		t.Fatalf("p2: %v", err)
	}

	injectedSyncErr := errors.New("injected column asset dir sync failure")
	syncCalls := 0
	restoreHooks := setColumnAssetGCTestHooks(func(path string) error {
		removeErr := os.Remove(path)
		if removeErr == nil && path == p1 {
			if _, insErr := colB.Insert([]byte("adv-sync-err"), []byte(`{"time_us":2,"kind":"like","did":"d1"}`)); insErr != nil {
				t.Errorf("concurrent insert adv-sync-err: %v", insErr)
			} else if cpErr := d.Checkpoint(); cpErr != nil {
				t.Errorf("checkpoint after adv-sync-err: %v", cpErr)
			}
		}
		return removeErr
	}, func(string) error {
		syncCalls++
		return injectedSyncErr
	})
	defer restoreHooks()

	stats, gcErr := colA.ColumnAssetGC(context.Background(), ColumnAssetGCOptions{
		CandidateRefs:       []ColumnAssetRef{c1, c2},
		MaxStalePlanRetries: 8,
	})
	if !errors.Is(gcErr, ErrColumnAssetGCPlanStale) || !errors.Is(gcErr, injectedSyncErr) {
		t.Fatalf("ColumnAssetGC err=%v want joined ErrColumnAssetGCPlanStale + injectedSyncErr", gcErr)
	}
	if syncCalls != 1 {
		t.Fatalf("expected GC to stop after first pass with sync error, syncCalls=%d", syncCalls)
	}
	if stats.SegmentsDeleted != 1 {
		t.Fatalf("stats.SegmentsDeleted=%d want 1 (no retry past sync failure)", stats.SegmentsDeleted)
	}
	if _, err := os.Stat(p2); err != nil {
		t.Fatalf("c2 should remain untouched when retry aborts on joined sync error: %v", err)
	}
}
