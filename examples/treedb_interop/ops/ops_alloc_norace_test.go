//go:build !race

package ops

import "testing"

func TestAcquireReleaseZeroAllocsAbove256(t *testing.T) {
	d, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	h := Register(d)
	defer Close(h)
	if h <= 256 {
		t.Fatalf("expected handle > 256, got %d", h)
	}
	allocs := testing.AllocsPerRun(1000, func() {
		l, ok := Acquire(h)
		if !ok || l.DB() == nil {
			t.Fatal("acquire failed")
		}
		l.Release()
	})
	if allocs != 0 {
		t.Fatalf("Acquire/Release allocated %.2f allocs/op, want 0", allocs)
	}
}
