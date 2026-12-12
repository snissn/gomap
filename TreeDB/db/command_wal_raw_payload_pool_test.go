package db

import (
	"bytes"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/commitlog"
)

func TestRawKVBatchPayloadPlanFlagsAndEncodeTo(t *testing.T) {
	opsSetOnly := []commitlog.RawKVOperation{
		{Op: commitlog.RawKVOpSet, Key: []byte("k1"), Value: []byte("v1")},
		{Op: commitlog.RawKVOpSet, Key: []byte("k2"), Value: []byte("v2"), Revision: 7},
	}
	scanSetOnly := func(emit func(commitlog.RawKVOperation) error) error {
		for i := range opsSetOnly {
			if err := emit(opsSetOnly[i]); err != nil {
				return err
			}
		}
		return nil
	}
	plan, err := commitlog.PlanRawKVBatchPayloadScan(scanSetOnly)
	if err != nil {
		t.Fatalf("PlanRawKVBatchPayloadScan(setOnly): %v", err)
	}
	if !plan.AllSetOps || plan.HasExternalRIDOp {
		t.Fatalf("unexpected setOnly flags: AllSetOps=%v HasExternalRIDOp=%v", plan.AllSetOps, plan.HasExternalRIDOp)
	}

	want, err := commitlog.EncodeRawKVBatchPayloadPlanned(plan, scanSetOnly)
	if err != nil {
		t.Fatalf("EncodeRawKVBatchPayloadPlanned: %v", err)
	}
	buf := acquireRawKVDirectPayloadBuf(plan.PayloadLen)
	got, err := commitlog.EncodeRawKVBatchPayloadPlannedTo(buf, plan, scanSetOnly)
	if err != nil {
		releaseRawKVDirectPayloadBuf(buf)
		t.Fatalf("EncodeRawKVBatchPayloadPlannedTo: %v", err)
	}
	if !bytes.Equal(got, want) {
		releaseRawKVDirectPayloadBuf(buf)
		t.Fatalf("EncodeRawKVBatchPayloadPlannedTo mismatch: got=%x want=%x", got, want)
	}
	releaseRawKVDirectPayloadBuf(buf)

	opsMixed := []commitlog.RawKVOperation{
		{Op: commitlog.RawKVOpSet, Key: []byte("k1"), Value: []byte("v1")},
		{Op: commitlog.RawKVOpDelete, Key: []byte("k2")},
	}
	planMixed, err := commitlog.PlanRawKVBatchPayloadScan(func(emit func(commitlog.RawKVOperation) error) error {
		for i := range opsMixed {
			if err := emit(opsMixed[i]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("PlanRawKVBatchPayloadScan(mixed): %v", err)
	}
	if planMixed.AllSetOps || planMixed.HasExternalRIDOp {
		t.Fatalf("unexpected mixed flags: AllSetOps=%v HasExternalRIDOp=%v", planMixed.AllSetOps, planMixed.HasExternalRIDOp)
	}

	opsRID := []commitlog.RawKVOperation{
		{Op: commitlog.RawKVOpSetRID, Key: []byte("k1"), RID: 99},
	}
	planRID, err := commitlog.PlanRawKVBatchPayloadScan(func(emit func(commitlog.RawKVOperation) error) error {
		for i := range opsRID {
			if err := emit(opsRID[i]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("PlanRawKVBatchPayloadScan(rid): %v", err)
	}
	if planRID.AllSetOps || !planRID.HasExternalRIDOp {
		t.Fatalf("unexpected rid flags: AllSetOps=%v HasExternalRIDOp=%v", planRID.AllSetOps, planRID.HasExternalRIDOp)
	}
}
