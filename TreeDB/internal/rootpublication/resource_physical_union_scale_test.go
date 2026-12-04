package rootpublication

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/retainedalloc"
)

func createTestSegmentFile(tb testing.TB, dir string, registry *IdentityPinRegistry, fileID uint32) *os.File {
	tb.Helper()
	path := filepath.Join(dir, fmt.Sprintf("seg-%04d.bin", fileID))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		tb.Fatal(err)
	}
	if _, err := f.Write([]byte("header")); err != nil {
		_ = f.Close()
		tb.Fatal(err)
	}
	if err := f.Truncate(1 << 20); err != nil {
		_ = f.Close()
		tb.Fatal(err)
	}
	identity, err := StableIdentityFromFile(f)
	if err != nil {
		_ = f.Close()
		tb.Fatal(err)
	}
	if err := registry.Observe(identity); err != nil {
		_ = f.Close()
		tb.Fatal(err)
	}
	tb.Cleanup(func() {
		_ = registry.Unobserve(identity)
		_ = f.Close()
	})
	return f
}

func makeSharedSegmentResourceSet(tb testing.TB, owner *retainedalloc.Owner, registry *IdentityPinRegistry, files []*os.File, frontierFor func(fileIdx int, kind ResourceKind) uint64, digestSalt byte) *StableResourceSet {
	tb.Helper()
	builder, err := NewStableResourceSetBuilderWithMetadata(owner)
	if err != nil {
		tb.Fatal(err)
	}
	kinds := []struct {
		kind         ResourceKind
		reachability ReachabilityField
	}{
		{ResourceColumnAsset, ReachabilityColumnManifest},
		{ResourceTypedColumnAsset, ReachabilityTypedColumnValue},
	}
	for i, f := range files {
		fileID := uint32(i + 1)
		for _, k := range kinds {
			digest := sha256.Sum256([]byte(fmt.Sprintf("seg-%d-%s-%d", fileID, k.kind, digestSalt)))
			tok, err := NewStableResourceToken(StableResourceSpec{
				Kind:           k.kind,
				LogicalLane:    "events",
				ResourceID:     fmt.Sprint(fileID),
				Generation:     uint64(fileID),
				DiagnosticPath: fmt.Sprintf("columns/seg-%04d.bin", fileID),
				File:           f,
				Frontier:       DurableFrontier{Bytes: frontierFor(i, k.kind)},
				Digest:         digest,
				Reachability:   k.reachability,
				ContentSynced:  true,
				PinRegistry:    registry,
				MetadataOwner:  owner,
			})
			if err != nil {
				_ = builder.AbandonWithError()
				tb.Fatal(err)
			}
			if err := builder.Add(tok); err != nil {
				_ = tok.ReleaseWithError()
				_ = builder.AbandonWithError()
				tb.Fatal(err)
			}
		}
	}
	set, err := builder.Freeze()
	if err != nil {
		_ = builder.AbandonWithError()
		tb.Fatal(err)
	}
	return set
}

func TestCanCoalesceOwnedPhysicalHistorySharedFileAcrossKinds(t *testing.T) {
	dir := t.TempDir()
	registry := NewIdentityPinRegistry()
	files := []*os.File{
		createTestSegmentFile(t, dir, registry, 1),
		createTestSegmentFile(t, dir, registry, 2),
	}
	var owner retainedalloc.Owner
	base := makeSharedSegmentResourceSet(t, &owner, registry, files, func(i int, _ ResourceKind) uint64 { return uint64(100 * (i + 1)) }, 0)
	defer func() {
		if err := base.ReleaseWithError(); err != nil {
			t.Fatalf("release base: %v", err)
		}
		if got := owner.Bytes(); got != 0 {
			t.Fatalf("leaked retained bytes=%d", got)
		}
	}()

	// Build a single-entry update for ResourceColumnAsset on file 1 (which shares
	// its physical file with ResourceTypedColumnAsset in base).
	incBuilder, err := NewStableResourceSetBuilderWithMetadata(&owner)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte("seg-1-column-asset-0"))
	tok, err := NewStableResourceToken(StableResourceSpec{
		Kind:           ResourceColumnAsset,
		LogicalLane:    "events",
		ResourceID:     "1",
		Generation:     1,
		DiagnosticPath: "columns/seg-0001.bin",
		File:           files[0],
		Frontier:       DurableFrontier{Bytes: 512},
		Digest:         digest,
		Reachability:   ReachabilityColumnManifest,
		ContentSynced:  true,
		PinRegistry:    registry,
		MetadataOwner:  &owner,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := incBuilder.Add(tok); err != nil {
		t.Fatal(err)
	}
	inc, err := incBuilder.Freeze()
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := inc.ReleaseWithError(); err != nil {
			t.Fatalf("release inc: %v", err)
		}
	}()

	ok, err := canCoalesceOwnedPhysicalHistory(base.kindViews, inc.kindViews)
	if err != nil {
		t.Fatalf("canCoalesceOwnedPhysicalHistory err=%v", err)
	}
	if !ok {
		t.Fatal("canCoalesceOwnedPhysicalHistory=false for orthogonal shared-file ResourceKind, want true")
	}

	merged, err := mergeOwnedResourceKindBackings(base.kindViews, inc.kindViews)
	if err != nil {
		t.Fatalf("mergeOwnedResourceKindBackings: %v", err)
	}
	defer func() {
		if err := merged.release(); err != nil {
			t.Fatalf("release merged: %v", err)
		}
	}()
	if got := stableResourceKindViewCount(merged); got != 4 {
		t.Fatalf("merged count=%d, want 4", got)
	}
	colView, found := merged.lookup(ResourceColumnAsset)
	if !found {
		t.Fatal("missing ResourceColumnAsset in merged view")
	}
	entry := findStableResourceLogical(colView.logical, tok.logicalKey())
	if entry == nil || entry.frontier.Bytes != 512 {
		t.Fatalf("updated frontier=%v, want 512", entry)
	}

	// Conflicting digest on same kind + file must still fail with ErrResourceConflict.
	badBuilder, err := NewStableResourceSetBuilderWithMetadata(&owner)
	if err != nil {
		t.Fatal(err)
	}
	badTok, err := NewStableResourceToken(StableResourceSpec{
		Kind:           ResourceColumnAsset,
		LogicalLane:    "events",
		ResourceID:     "1",
		Generation:     1,
		DiagnosticPath: "columns/seg-0001.bin",
		File:           files[0],
		Frontier:       DurableFrontier{Bytes: 512},
		Digest:         sha256.Sum256([]byte("conflicting-digest")),
		Reachability:   ReachabilityColumnManifest,
		ContentSynced:  true,
		PinRegistry:    registry,
		MetadataOwner:  &owner,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := badBuilder.Add(badTok); err != nil {
		t.Fatal(err)
	}
	badSet, err := badBuilder.Freeze()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = badSet.ReleaseWithError() }()
	if _, err := mergeOwnedResourceKindBackings(base.kindViews, badSet.kindViews); !errors.Is(err, ErrResourceConflict) {
		t.Fatalf("conflicting digest err=%v, want ErrResourceConflict", err)
	}
}

func TestBuildOwnedPhysicalUnionSharedSegmentsScaleAndAccounting(t *testing.T) {
	dir := t.TempDir()
	registry := NewIdentityPinRegistry()
	const numFiles = 32
	const numCandidates = 32
	files := make([]*os.File, numFiles)
	for i := range files {
		files[i] = createTestSegmentFile(t, dir, registry, uint32(i+1))
	}
	var owner retainedalloc.Owner
	sets := make([]*StableResourceSet, numCandidates)
	for c := 0; c < numCandidates; c++ {
		cIdx := c
		sets[c] = makeSharedSegmentResourceSet(t, &owner, registry, files, func(fileIdx int, kind ResourceKind) uint64 {
			base := uint64(1024 * (fileIdx + 1))
			if fileIdx == numFiles-1 && kind == ResourceColumnAsset {
				return base + uint64(cIdx+1)*64
			}
			return base
		}, 0)
	}
	union, err := buildOwnedPhysicalUnion(&owner, func(visit func(*StableResourceSet) error) error {
		for _, s := range sets {
			if err := visit(s); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("buildOwnedPhysicalUnion: %v", err)
	}
	if got := union.Len(); got != numFiles*2 {
		t.Fatalf("union.Len()=%d, want %d", got, numFiles*2)
	}
	wantFrontier := uint64(1024*numFiles + numCandidates*64)
	var gotFrontier uint64
	union.rangeEntries(func(e *stableResourceEntry) bool {
		if e.token.kind == ResourceColumnAsset && e.resourceID == fmt.Sprint(numFiles) {
			gotFrontier = e.frontier.Bytes
		}
		return true
	})
	if gotFrontier != wantFrontier {
		t.Fatalf("active segment frontier=%d, want %d", gotFrontier, wantFrontier)
	}
	if err := union.ReleaseWithError(); err != nil {
		t.Fatalf("release union: %v", err)
	}
	for _, s := range sets {
		if err := s.ReleaseWithError(); err != nil {
			t.Fatalf("release source set: %v", err)
		}
	}
	if got := owner.Bytes(); got != 0 {
		t.Fatalf("retainedalloc leaked %d bytes after releasing union and sources", got)
	}
}

func BenchmarkBuildOwnedPhysicalUnionSharedSegments(b *testing.B) {
	dir := b.TempDir()
	registry := NewIdentityPinRegistry()
	const numFiles = 128
	const numCandidates = 32
	files := make([]*os.File, numFiles)
	for i := range files {
		files[i] = createTestSegmentFile(b, dir, registry, uint32(i+1))
	}
	var owner retainedalloc.Owner
	sets := make([]*StableResourceSet, numCandidates)
	for c := 0; c < numCandidates; c++ {
		cIdx := c
		sets[c] = makeSharedSegmentResourceSet(b, &owner, registry, files, func(fileIdx int, kind ResourceKind) uint64 {
			base := uint64(1024 * (fileIdx + 1))
			if fileIdx == numFiles-1 && kind == ResourceColumnAsset {
				return base + uint64(cIdx+1)*64
			}
			return base
		}, 0)
	}
	b.Cleanup(func() {
		for _, s := range sets {
			_ = s.ReleaseWithError()
		}
	})
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		union, err := buildOwnedPhysicalUnion(&owner, func(visit func(*StableResourceSet) error) error {
			for _, s := range sets {
				if err := visit(s); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			b.Fatal(err)
		}
		if err := union.ReleaseWithError(); err != nil {
			b.Fatal(err)
		}
	}
}
