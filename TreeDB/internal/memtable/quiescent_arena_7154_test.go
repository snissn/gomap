package memtable

import "testing"

func TestQuiescentArena7154_ReleaseQuiescentAppendOnlyEntryPools(t *testing.T) {
	DropAppendOnlyEntryPools()
	t.Cleanup(DropAppendOnlyEntryPools)

	// Populate small and large bins in appendOnlyEntryPoolBins.
	small := getAppendOnlyEntries(appendOnlyMinInitialEntries)
	med := getAppendOnlyEntries(4096)
	large1 := getAppendOnlyEntries(appendOnlyEntryPoolRetainMaxCap)
	large2 := getAppendOnlyEntries(appendOnlyEntryPoolRetainMaxCap)

	putAppendOnlyEntries(small)
	putAppendOnlyEntries(med)
	putAppendOnlyEntries(large1)
	putAppendOnlyEntries(large2)

	before := AppendOnlyEntryPoolStatsSnapshot().RetainedBytesEstimate
	smallBytes := appendOnlyEntryPoolBytes(cap(small))
	medBytes := appendOnlyEntryPoolBytes(cap(med))
	if before <= smallBytes+medBytes {
		t.Fatalf("expected large bins retained before trim, got=%d small+med=%d", before, smallBytes+medBytes)
	}

	// Trim to a budget that keeps small+med but drops both large slices.
	target := smallBytes + medBytes
	dropped := ReleaseQuiescentAppendOnlyEntryPools(target)
	if dropped == 0 {
		t.Fatalf("expected non-zero dropped bytes when trimming %d -> %d", before, target)
	}
	after := AppendOnlyEntryPoolStatsSnapshot().RetainedBytesEstimate
	if after > target {
		t.Fatalf("retained bytes after partial trim=%d want <= %d", after, target)
	}

	// Small buffer should still be reusable from the warm bin.
	reused := getAppendOnlyEntries(appendOnlyMinInitialEntries)
	if len(reused) != appendOnlyMinInitialEntries {
		t.Fatalf("reused len=%d want %d", len(reused), appendOnlyMinInitialEntries)
	}
	putAppendOnlyEntries(reused)

	// Trim to 0 drops everything cleanly.
	droppedZero := ReleaseQuiescentAppendOnlyEntryPools(0)
	if droppedZero == 0 {
		t.Fatalf("expected non-zero dropped bytes on zero trim")
	}
	if got := AppendOnlyEntryPoolStatsSnapshot().RetainedBytesEstimate; got != 0 {
		t.Fatalf("retained bytes after zero trim=%d want 0", got)
	}
}
