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
