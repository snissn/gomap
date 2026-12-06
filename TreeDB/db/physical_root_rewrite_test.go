package db

import (
	"testing"

	"github.com/snissn/gomap/TreeDB/pager"
)

func TestPhysicalRootRewriteCertificatesInvalidateOnRetirementAndIncarnation(t *testing.T) {
	var d DB
	p1 := &pager.Pager{}
	p2 := &pager.Pager{}

	// Physical rewrite A(10) -> B(20) at commitSeq 12 (A was live at <= 11).
	d.applyPhysicalRootRewriteCommit(p1, []uint64{10}, map[uint64]uint64{10: 20}, 12)
	if !d.IsPhysicalRootRewrite(p1, 10, 10, 20) {
		t.Fatal("expected A(seq=10) -> B to be certified")
	}
	if !d.IsPhysicalRootRewrite(p1, 10, 11, 20) {
		t.Fatal("expected A(seq=11) -> B to be certified")
	}
	// A later incarnation of page 10 observed at seq=12 must NOT match.
	if d.IsPhysicalRootRewrite(p1, 10, 12, 20) {
		t.Fatal("expected reused page A(seq=12) -> B to be rejected")
	}
	// Different pager must NOT match.
	if d.IsPhysicalRootRewrite(p2, 10, 10, 20) {
		t.Fatal("expected different pager to be rejected")
	}

	// Chained physical rewrite B(20) -> C(30) at commitSeq 15 collapses A -> C
	// while preserving A's original fromCommitSeq=11.
	d.applyPhysicalRootRewriteCommit(p1, []uint64{20}, map[uint64]uint64{20: 30}, 15)
	if !d.IsPhysicalRootRewrite(p1, 10, 11, 30) {
		t.Fatal("expected chained A(seq=11) -> C to be certified")
	}
	if d.IsPhysicalRootRewrite(p1, 10, 12, 30) {
		t.Fatal("expected chained A(seq=12) -> C to preserve original fromCommitSeq bound")
	}
	if !d.IsPhysicalRootRewrite(p1, 20, 14, 30) {
		t.Fatal("expected B(seq=14) -> C to be certified")
	}
	if d.IsPhysicalRootRewrite(p1, 10, 10, 20) {
		t.Fatal("expected superseded A -> B to no longer be certified")
	}

	// Logical commit retiring C(30) immediately invalidates both A -> C and B -> C
	// before page 30 can be reclaimed or reused by the freelist allocator.
	d.applyPhysicalRootRewriteCommit(p1, []uint64{30}, nil, 16)
	if d.IsPhysicalRootRewrite(p1, 10, 10, 30) {
		t.Fatal("expected A -> C to be invalidated when C is retired")
	}
	if d.IsPhysicalRootRewrite(p1, 20, 14, 30) {
		t.Fatal("expected B -> C to be invalidated when C is retired")
	}
	if d.physicalRootRewritesActive.Load() {
		t.Fatal("expected physicalRootRewritesActive=false after all certificates invalidated")
	}
}
