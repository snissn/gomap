package memtable

import (
	"errors"
	"testing"
	"unsafe"
)

func TestCOWNativeAllocationSplitTransfersExactPromiseAfterClose(t *testing.T) {
	if child, err := (*COWExternalLease)(nil).SplitNativeBytes(0, 0); !errors.Is(err, ErrCOWClosed) || child != nil {
		t.Fatal(child, err)
	}
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	header := COWAllocationCharge(uint64(unsafe.Sizeof(COWExternalLease{})))
	floor, bytes := COWAllocationCharge(91), COWAllocationCharge(173)
	parent, err := b.AcquireExternal(floor + bytes + header)
	if err != nil {
		t.Fatal(err)
	}
	before := b.Stats()
	b.Close()
	child, err := parent.SplitNativeBytes(bytes, floor)
	if err != nil {
		t.Fatal(err)
	}
	after := b.Stats()
	if after.TotalBytes != before.TotalBytes || after.ReservedBytes != before.ReservedBytes || after.ExternalBytes != before.ExternalBytes || after.ExternalLeases != before.ExternalLeases+1 {
		t.Fatal("split changed original byte admission", before, after)
	}
	if parent.charge != floor+header || child.charge != bytes+header || child.budget != b {
		t.Fatal("split lost original ledger floor or budget identity")
	}
	parent.Close()
	parent = nil
	if got := b.Stats(); got.TotalBytes != before.ControlBytes+bytes+header || got.ExternalLeases != 1 {
		t.Fatal("parent completion refunded child", got)
	}
	child.Close()
	child = nil
	if got := b.Stats(); got.TotalBytes != 0 || got.ExternalLeases != 0 {
		t.Fatal(got)
	}
}

func TestCOWNativeAllocationSplitRefusalPreservesOriginalReceipt(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	parent, err := b.AcquireExternal(1024)
	if err != nil {
		t.Fatal(err)
	}
	before, charge := b.Stats(), parent.charge
	for _, request := range [][2]uint64{{1024, 1}, {1, 1024}, {^uint64(0), 0}, {0, ^uint64(0)}} {
		if child, err := parent.SplitNativeBytes(request[0], request[1]); !errors.Is(err, ErrCOWCapacity) || child != nil {
			t.Fatal(child, err)
		}
		if got := b.Stats(); got != before || parent.charge != charge {
			t.Fatal("failed split changed original proof", got, before)
		}
	}
	parent.Close()
	if child, err := parent.SplitNativeBytes(0, 0); !errors.Is(err, ErrCOWClosed) || child != nil {
		t.Fatal(child, err)
	}
	parent = nil
	b.Close()
	if b.Stats().TotalBytes != 0 {
		t.Fatal(b.Stats())
	}
}

func TestCOWNativeAllocationShrinkPreservesRetainedChildren(t *testing.T) {
	if err := (*COWExternalLease)(nil).ShrinkNativeBytes(0, 0); !errors.Is(err, ErrCOWClosed) {
		t.Fatal(err)
	}
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	header := COWAllocationCharge(uint64(unsafe.Sizeof(COWExternalLease{})))
	floor, workspace, childBytes := uint64(91), uint64(173), uint64(211)
	parent, err := b.AcquireExternal(floor + workspace + COWAllocationCharge(childBytes) + header)
	if err != nil {
		t.Fatal(err)
	}
	child, err := parent.SplitNativeBytes(childBytes, floor+workspace)
	if err != nil {
		t.Fatal(err)
	}
	before, charge := b.Stats(), parent.charge
	for _, request := range [][2]uint64{{workspace + 1, floor}, {workspace, floor + 1}, {^uint64(0), 0}, {0, ^uint64(0)}} {
		if err := parent.ShrinkNativeBytes(request[0], request[1]); !errors.Is(err, ErrCOWCapacity) {
			t.Fatal(request, err)
		}
		if got := b.Stats(); got != before || parent.charge != charge {
			t.Fatal("refused shrink changed retained ownership", got, before)
		}
	}
	b.Close()
	before = b.Stats()
	if err := parent.ShrinkNativeBytes(workspace, floor); err != nil {
		t.Fatal(err)
	}
	want := before
	want.TotalBytes -= workspace
	want.ReservedBytes -= workspace
	want.ExternalBytes -= workspace
	if got := b.Stats(); got != want || parent.charge != floor+header {
		t.Fatal("phase credit changed surviving ownership", got, want)
	}
	parent.Close()
	if got := b.Stats(); got.TotalBytes != before.ControlBytes+child.charge || got.ExternalLeases != 1 {
		t.Fatal("parent cleanup released retained child", got)
	}
	if err := parent.ShrinkNativeBytes(0, 0); !errors.Is(err, ErrCOWClosed) {
		t.Fatal(err)
	}
	child.Close()
	if got := b.Stats(); got.TotalBytes != 0 || got.ExternalLeases != 0 {
		t.Fatal(got)
	}
}

func TestCOWNativeAllocationShrinkToNativeFloorAndMaintenanceRefunds(t *testing.T) {
	if err := (*COWExternalLease)(nil).ShrinkToNativeFloor(0); !errors.Is(err, ErrCOWClosed) {
		t.Fatalf("nil ShrinkToNativeFloor err=%v want ErrCOWClosed", err)
	}
	parentBudget, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer parentBudget.Close()
	maint, err := parentBudget.ReserveMaintenance(1 << 20)
	if err != nil {
		t.Fatal(err)
	}

	embedded, err := maint.AcquireExternalValue(256)
	if err != nil {
		t.Fatal(err)
	}
	if err := embedded.ShrinkToNativeFloor(0); !errors.Is(err, ErrCOWCapacity) {
		t.Fatalf("embedded ShrinkToNativeFloor err=%v want ErrCOWCapacity", err)
	}
	embedded.Close()

	header := COWAllocationCharge(uint64(unsafe.Sizeof(COWExternalLease{})))
	floor, promise, childBytes := uint64(1920), uint64(64<<10), uint64(512)
	parent, err := maint.AcquireExternal(floor + promise + COWAllocationCharge(childBytes) + header)
	if err != nil {
		t.Fatal(err)
	}
	child, err := parent.SplitNativeBytes(childBytes, floor+promise)
	if err != nil {
		t.Fatal(err)
	}

	beforeStats := maint.Stats()
	_, refundsBefore := maint.MaintenanceUsage()

	// Invalid floor requests must leave budget accounting untouched.
	for _, bad := range []uint64{floor + promise + 1, ^uint64(0)} {
		if err := parent.ShrinkToNativeFloor(bad); !errors.Is(err, ErrCOWCapacity) {
			t.Fatalf("ShrinkToNativeFloor(%d) err=%v want ErrCOWCapacity", bad, err)
		}
		if got := maint.Stats(); got != beforeStats {
			t.Fatalf("failed ShrinkToNativeFloor(%d) mutated stats: got=%+v want=%+v", bad, got, beforeStats)
		}
	}

	// ShrinkNativeBytes on a maintenance child bumps maintenanceRefunds on non-zero shrink only.
	if err := parent.ShrinkNativeBytes(0, floor+promise); err != nil {
		t.Fatalf("zero ShrinkNativeBytes err=%v", err)
	}
	if _, refunds := maint.MaintenanceUsage(); refunds != refundsBefore {
		t.Fatalf("zero ShrinkNativeBytes incremented maintenanceRefunds: got=%d want=%d", refunds, refundsBefore)
	}
	halfPromise := promise / 2
	if err := parent.ShrinkNativeBytes(halfPromise, floor+halfPromise); err != nil {
		t.Fatalf("ShrinkNativeBytes half err=%v", err)
	}
	if _, refunds := maint.MaintenanceUsage(); refunds != refundsBefore+1 {
		t.Fatalf("ShrinkNativeBytes did not increment maintenanceRefunds: got=%d want=%d", refunds, refundsBefore+1)
	}

	// ShrinkToNativeFloor trims the remaining unused promise down to floor and bumps refunds.
	beforeFloor := maint.Stats()
	if err := parent.ShrinkToNativeFloor(floor); err != nil {
		t.Fatalf("ShrinkToNativeFloor(floor) err=%v", err)
	}
	wantAfterFloor := beforeFloor
	wantAfterFloor.TotalBytes -= halfPromise
	wantAfterFloor.ReservedBytes -= halfPromise
	wantAfterFloor.ExternalBytes -= halfPromise
	if got := maint.Stats(); got != wantAfterFloor || parent.charge != floor+header {
		t.Fatalf("ShrinkToNativeFloor stats=%+v want=%+v parent.charge=%d want=%d", got, wantAfterFloor, parent.charge, floor+header)
	}
	if _, refunds := maint.MaintenanceUsage(); refunds != refundsBefore+2 {
		t.Fatalf("ShrinkToNativeFloor did not increment maintenanceRefunds: got=%d want=%d", refunds, refundsBefore+2)
	}

	// Repeating ShrinkToNativeFloor at the same floor is an idempotent no-op.
	if err := parent.ShrinkToNativeFloor(floor); err != nil {
		t.Fatalf("idempotent ShrinkToNativeFloor err=%v", err)
	}
	if _, refunds := maint.MaintenanceUsage(); refunds != refundsBefore+2 {
		t.Fatalf("idempotent ShrinkToNativeFloor bumped maintenanceRefunds: got=%d want=%d", refunds, refundsBefore+2)
	}

	// ShrinkToNativeFloor remains valid after budget Close.
	parentBudget.Close()
	if err := parent.ShrinkToNativeFloor(0); err != nil {
		t.Fatalf("post-Close ShrinkToNativeFloor err=%v", err)
	}
	if parent.charge != header {
		t.Fatalf("post-Close parent.charge=%d want=%d", parent.charge, header)
	}

	parent.Close()
	if err := parent.ShrinkToNativeFloor(0); !errors.Is(err, ErrCOWClosed) {
		t.Fatalf("closed parent ShrinkToNativeFloor err=%v want ErrCOWClosed", err)
	}
	child.Close()
	if got := maint.Stats(); got.TotalBytes != 0 || got.ExternalLeases != 0 {
		t.Fatalf("leaked maintenance stats: %+v", got)
	}
}
