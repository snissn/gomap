package treedb

import "testing"

func TestStandaloneCOWMemtableLimits(t *testing.T) {
	limits := StandaloneCOWMemtableLimits()
	if err := limits.Validate(); err != nil {
		t.Fatalf("StandaloneCOWMemtableLimits().Validate() = %v, want nil", err)
	}
	if limits.MaxSources < 512 {
		t.Fatalf("MaxSources = %d, want >= 512", limits.MaxSources)
	}
	if limits.MaxGenerations < 1024 {
		t.Fatalf("MaxGenerations = %d, want >= 1024", limits.MaxGenerations)
	}
	if limits.MaxResources < 4096 {
		t.Fatalf("MaxResources = %d, want >= 4096", limits.MaxResources)
	}
	if limits.MaxTotalBytes < 4<<30 {
		t.Fatalf("MaxTotalBytes = %d, want >= %d", limits.MaxTotalBytes, uint64(4<<30))
	}
	if limits.MaxRetiredBytes < 4<<30 {
		t.Fatalf("MaxRetiredBytes = %d, want >= %d", limits.MaxRetiredBytes, uint64(4<<30))
	}
}
