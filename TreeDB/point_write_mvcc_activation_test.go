package treedb

import (
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/internal/mvccadmission"
)

func TestPublicPointWriteFastPath_MVCCAdmissionActivationInvalidatesRequest(t *testing.T) {
	opts := OptionsFor(ProfileFast, t.TempDir())
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = database.Close() }()

	// Before any MVCC capability is issued, raw point writes use the fast path.
	for i := 0; i < 64; i++ {
		if err := database.Set([]byte(fmt.Sprintf("pre-%03d", i)), []byte("v")); err != nil {
			t.Fatalf("pre Set(%d): %v", i, err)
		}
	}
	if err := database.Delete([]byte("pre-000")); err != nil {
		t.Fatalf("pre Delete: %v", err)
	}

	// Issuing an MVCC capability must activate MVCC admission cuts and fence
	// any concurrent raw writers.
	cap := database.NewMVCCAdmission()
	if cap == nil {
		t.Fatal("NewMVCCAdmission returned nil")
	}
	defer cap.Close()

	work := iterator.OrdinalScanWork{RecordLimit: ^uint64(0), ByteLimit: ^uint64(0)}
	req, ok, err := cap.CaptureRequest(10, &work)
	if err != nil || !ok {
		t.Fatalf("CaptureRequest ok=%v err=%v", ok, err)
	}
	if valid, err := req.Validate(&work); err != nil || !valid {
		t.Fatalf("Validate before foreign write valid=%v err=%v", valid, err)
	}

	// A raw Set after activation MUST invalidate the captured MVCC request.
	if err := database.Set([]byte("foreign-set"), []byte("v2")); err != nil {
		t.Fatalf("foreign Set: %v", err)
	}
	if valid, err := req.Validate(&work); valid || !errors.Is(err, mvccadmission.ErrRequestInvalid) {
		t.Fatalf("Validate after foreign Set valid=%v err=%v, want ErrRequestInvalid", valid, err)
	}

	// Capture a fresh request and confirm raw Delete also invalidates it.
	req2, ok, err := cap.CaptureRequest(11, &work)
	if err != nil || !ok {
		t.Fatalf("CaptureRequest2 ok=%v err=%v", ok, err)
	}
	if err := database.Delete([]byte("foreign-set")); err != nil {
		t.Fatalf("foreign Delete: %v", err)
	}
	if valid, err := req2.Validate(&work); valid || !errors.Is(err, mvccadmission.ErrRequestInvalid) {
		t.Fatalf("Validate after foreign Delete valid=%v err=%v, want ErrRequestInvalid", valid, err)
	}
}

func TestPublicPointWriteFastPath_ConcurrentMVCCActivationRace(t *testing.T) {
	opts := OptionsFor(ProfileFast, t.TempDir())
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = database.Close() }()

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for w := 0; w < 4; w++ {
		id := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				k := []byte(fmt.Sprintf("k-%d-%03d", id, i%32))
				if err := database.Set(k, []byte("val")); err != nil {
					errCh <- err
					return
				}
				if i%10 == 0 {
					if err := database.Delete(k); err != nil {
						errCh <- err
						return
					}
				}
			}
		}()
	}

	// Activate MVCC admission concurrently with active raw point writers.
	cap := database.NewMVCCAdmission()
	if cap == nil {
		t.Fatal("NewMVCCAdmission returned nil")
	}
	defer cap.Close()

	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestPublicProfileFast_ConcurrentOverlappingBatchesAtomic(t *testing.T) {
	opts := OptionsFor(ProfileFast, t.TempDir())
	database, err := Open(opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = database.Close() }()

	const keyCount = 4096
	keys := make([][]byte, keyCount)
	for i := 0; i < keyCount; i++ {
		keys[i] = []byte(fmt.Sprintf("atomic-batch-key-%05d", i))
	}

	valA := []byte("a")
	valB := []byte("b")

	for round := 0; round < 8; round++ {
		ba := database.NewBatchWithSize(keyCount)
		bb := database.NewBatchWithSize(keyCount)
		for i := 0; i < keyCount; i++ {
			if err := ba.Set(keys[i], valA); err != nil {
				_ = ba.Close()
				_ = bb.Close()
				t.Fatalf("round %d ba.Set(%d): %v", round, i, err)
			}
			if err := bb.Set(keys[i], valB); err != nil {
				_ = ba.Close()
				_ = bb.Close()
				t.Fatalf("round %d bb.Set(%d): %v", round, i, err)
			}
		}

		start := make(chan struct{})
		errCh := make(chan error, 2)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			errCh <- ba.Write()
		}()
		go func() {
			defer wg.Done()
			<-start
			errCh <- bb.Write()
		}()
		close(start)
		wg.Wait()
		close(errCh)
		_ = ba.Close()
		_ = bb.Close()

		for err := range errCh {
			if err != nil {
				t.Fatalf("round %d concurrent Write: %v", round, err)
			}
		}

		var countA, countB, countOther int
		for i := 0; i < keyCount; i++ {
			got, err := database.Get(keys[i])
			if err != nil {
				t.Fatalf("round %d Get(%d): %v", round, i, err)
			}
			switch string(got) {
			case "a":
				countA++
			case "b":
				countB++
			default:
				countOther++
			}
		}
		if countOther != 0 || (countA != keyCount && countB != keyCount) {
			t.Fatalf("round %d torn concurrent batch state: a=%d b=%d other=%d (want all %d a or all %d b)",
				round, countA, countB, countOther, keyCount, keyCount)
		}
	}
}
