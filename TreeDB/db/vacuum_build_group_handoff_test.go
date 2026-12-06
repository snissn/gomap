package db

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestVacuumRetiresCoordinatorBeforeBuildGroupAcquire(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on windows")
	}
	for _, tc := range []struct {
		name      string
		withBasis bool
		borrowed  bool
	}{
		{name: "unbound"},
		{name: "snapshot", withBasis: true},
		{name: "borrowed", withBasis: true, borrowed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := Options{Dir: t.TempDir(), ChunkSize: 64 << 20}
			d, err := Open(opts)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if d != nil {
					if err := d.Close(); err != nil {
						t.Error(err)
					}
				}
			}()
			if err := d.SetSync([]byte("before"), []byte("original")); err != nil {
				t.Fatal(err)
			}
			oldRuntime := d.rootPublication
			if oldRuntime == nil || oldRuntime.coordinator == nil {
				t.Fatal("fixture requires a live root-publication coordinator")
			}

			var basis *Snapshot
			if tc.withBasis {
				basis = d.AcquireSnapshot()
				if basis == nil {
					t.Fatal("capture basis")
				}
				defer basis.Close()
			}
			var lease *StableResourceCaptureLease
			if tc.borrowed {
				lease, err = d.AcquireStableResourceCaptureLease()
				if err != nil {
					t.Fatal(err)
				}
				defer lease.Release()
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			captured, resume := make(chan struct{}), make(chan struct{})
			var captureOnce, resumeOnce sync.Once
			d.testBuildGroupAfterRuntimeCaptureHook = func() {
				captureOnce.Do(func() {
					close(captured)
					<-resume
				})
			}
			type result struct {
				group *RootPublicationBuildGroup
				err   error
			}
			finished := make(chan result, 1)
			go func() {
				var r result
				switch {
				case tc.borrowed:
					r.group, r.err = d.BeginRootPublicationBuildGroupBorrowingLease(basis, lease)
				case tc.withBasis:
					r.group, r.err = d.BeginRootPublicationBuildGroupFromSnapshot(basis)
				default:
					r.group, r.err = d.BeginRootPublicationBuildGroup()
				}
				finished <- r
				close(finished)
			}()
			resumeAcquire := func() { resumeOnce.Do(func() { close(resume) }) }
			defer func() {
				resumeAcquire()
				for r := range finished {
					if r.group != nil {
						if err := r.group.Close(); err != nil {
							t.Error(err)
						}
					}
				}
			}()

			select {
			case <-captured:
			case <-ctx.Done():
				t.Fatal("builder did not capture the runtime", ctx.Err())
			}
			// There is no acquired builder to pin the old coordinator. Vacuum
			// must complete cutover and retire it before admission resumes.
			if err := d.VacuumIndexOnline(ctx); err != nil {
				t.Fatal(err)
			}
			if d.rootPublication == oldRuntime || oldRuntime.coordinator != nil {
				t.Fatal("vacuum did not retire the captured coordinator")
			}
			resumeAcquire()
			var opened result
			select {
			case opened = <-finished:
			case <-ctx.Done():
				t.Fatal("build group did not finish admission", ctx.Err())
			}
			if opened.group != nil {
				defer opened.group.Close()
			}
			if tc.withBasis {
				if opened.group != nil || !errors.Is(opened.err, ErrRootPublicationBasisMismatch) {
					t.Fatalf("admitting displaced snapshot: group=%t err=%v", opened.group != nil, opened.err)
				}
				if v, err := basis.Get([]byte("before")); err != nil || string(v) != "original" {
					t.Fatalf("retained basis value=%q err=%v", v, err)
				}
				if lease != nil {
					if err := lease.ValidateDBV1(d); err != nil {
						t.Fatalf("borrowed capture lease lost ownership: %v", err)
					}
				}
				return
			}
			if opened.err != nil || opened.group == nil {
				t.Fatalf("unbound group did not use successor: %v", opened.err)
			}
			if opened.group.coordinator != d.rootPublication.coordinator {
				t.Fatal("successful group used the displaced coordinator")
			}
			b := d.NewPhysicalBatch().(*Batch)
			defer b.Close()
			if err := b.Set([]byte("after"), []byte("successor")); err != nil {
				t.Fatal(err)
			}
			if err := b.SetRootPublicationBuildGroup(opened.group, true); err != nil {
				t.Fatal(err)
			}
			if err := b.WriteSync(); err != nil {
				t.Fatal(err)
			}
			if !opened.group.Accepted() {
				t.Fatal("successor group did not accept the final batch")
			}
			if err := opened.group.Close(); err != nil {
				t.Fatal(err)
			}
			if err := d.Close(); err != nil {
				t.Fatal(err)
			}
			d = nil
			reopened, err := Open(opts)
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close()
			for key, want := range map[string]string{"before": "original", "after": "successor"} {
				if v, err := reopened.Get([]byte(key)); err != nil || string(v) != want {
					t.Fatalf("reopen %q: value=%q err=%v; want %q", key, v, err, want)
				}
			}
		})
	}
}
