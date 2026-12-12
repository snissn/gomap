package memtable

import (
	"errors"
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/node"
)

func TestCOWCursorForEachAndNextRecordParity(t *testing.T) {
	b, err := NewCOWBudget(DefaultCOWLimits())
	if err != nil {
		t.Fatalf("NewCOWBudget: %v", err)
	}
	defer b.Close()

	w, err := NewCOWWriter(b)
	if err != nil {
		t.Fatalf("NewCOWWriter: %v", err)
	}
	defer w.Close()

	var root *COWRoot
	defer func() {
		if root != nil {
			ret := root.Release()
			ret.Drain()
		}
	}()

	// Seed multiple bulk runs with interleaved/overlapping key ranges,
	// ties (newer run overrides older), and tombstones, plus L0 point overrides.
	for run := 0; run < 6; run++ {
		muts := make([]COWMutation, 0, 128)
		for i := 0; i < 128; i++ {
			k := fmt.Sprintf("k-%02d-%04d", (run*3+i/32)%8, i*2+run%2)
			flags := byte(node.FlagInline)
			val := fmt.Appendf(nil, "v-run%d-%04d", run, i)
			if run == 4 && i%7 == 0 {
				flags = byte(node.FlagTombstone)
				val = nil
			}
			muts = append(muts, COWMutation{
				Key:   []byte(k),
				Value: val,
				Flags: flags,
			})
		}
		for i := 1; i < len(muts); i++ {
			for j := i; j > 0 && string(muts[j].Key) < string(muts[j-1].Key); j-- {
				muts[j], muts[j-1] = muts[j-1], muts[j]
			}
		}
		dedup := muts[:0]
		for _, m := range muts {
			if len(dedup) > 0 && string(dedup[len(dedup)-1].Key) == string(m.Key) {
				dedup[len(dedup)-1] = m
				continue
			}
			dedup = append(dedup, m)
		}
		next := cowTestPublish(t, w, dedup)
		if root != nil {
			ret := root.Release()
			ret.Drain()
		}
		root = next
	}
	// Add L0 point overrides and a tombstone.
	next := cowTestPublish(t, w, []COWMutation{
		{Key: []byte("k-02-0010"), Value: []byte("l0-override"), Flags: node.FlagInline},
		{Key: []byte("k-03-0020"), Flags: node.FlagTombstone},
	})
	if root != nil {
		ret := root.Release()
		ret.Drain()
	}
	root = next

	for _, bounds := range []struct {
		name  string
		start []byte
		end   []byte
	}{
		{name: "full", start: nil, end: nil},
		{name: "bounded", start: []byte("k-01-0010"), end: []byte("k-05-0100")},
	} {
		t.Run(bounds.name, func(t *testing.T) {
			// Reference scan via Record + Next.
			refCur, err := root.Cursor(bounds.start, bounds.end)
			if err != nil {
				t.Fatalf("ref Cursor: %v", err)
			}
			defer refCur.Close()
			var want []COWRecord
			for {
				rec, ok, err := refCur.Record()
				if err != nil {
					t.Fatalf("ref Record: %v", err)
				}
				if !ok {
					break
				}
				want = append(want, rec)
				if err := refCur.Next(); err != nil {
					t.Fatalf("ref Next: %v", err)
				}
			}
			if len(want) == 0 {
				t.Fatalf("expected non-empty reference scan")
			}

			// Scan via NextRecord.
			nrCur, err := root.Cursor(bounds.start, bounds.end)
			if err != nil {
				t.Fatalf("nr Cursor: %v", err)
			}
			defer nrCur.Close()
			var gotNR []COWRecord
			if rec, ok, err := nrCur.Record(); err != nil {
				t.Fatalf("nr Record: %v", err)
			} else if ok {
				gotNR = append(gotNR, rec)
				for {
					rec, ok, err := nrCur.NextRecord()
					if err != nil {
						t.Fatalf("NextRecord: %v", err)
					}
					if !ok {
						break
					}
					gotNR = append(gotNR, rec)
				}
			}
			if len(gotNR) != len(want) {
				t.Fatalf("NextRecord len=%d want %d", len(gotNR), len(want))
			}
			for i := range want {
				if gotNR[i] != want[i] {
					t.Fatalf("NextRecord[%d]=%+v want %+v", i, gotNR[i], want[i])
				}
			}

			// Scan via ForEach.
			feCur, err := root.Cursor(bounds.start, bounds.end)
			if err != nil {
				t.Fatalf("fe Cursor: %v", err)
			}
			defer feCur.Close()
			var gotFE []COWRecord
			if err := feCur.ForEach(func(rec COWRecord) error {
				gotFE = append(gotFE, rec)
				return nil
			}); err != nil {
				t.Fatalf("ForEach: %v", err)
			}
			if len(gotFE) != len(want) {
				t.Fatalf("ForEach len=%d want %d", len(gotFE), len(want))
			}
			for i := range want {
				if gotFE[i] != want[i] {
					t.Fatalf("ForEach[%d]=%+v want %+v", i, gotFE[i], want[i])
				}
			}

			// Early stop in ForEach leaves cursor positioned at the stopped record.
			stopErr := errors.New("stop")
			stopAt := len(want) / 3
			stopCur, err := root.Cursor(bounds.start, bounds.end)
			if err != nil {
				t.Fatalf("stop Cursor: %v", err)
			}
			defer stopCur.Close()
			seen := 0
			err = stopCur.ForEach(func(rec COWRecord) error {
				if seen == stopAt {
					return stopErr
				}
				seen++
				return nil
			})
			if !errors.Is(err, stopErr) {
				t.Fatalf("ForEach stop err=%v want stopErr", err)
			}
			rec, ok, err := stopCur.Record()
			if err != nil || !ok || rec != want[stopAt] {
				t.Fatalf("post-stop Record=(%+v,%v,%v) want %+v", rec, ok, err, want[stopAt])
			}
		})
	}
}
