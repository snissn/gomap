//go:build js && wasm

package pager

import (
	"strings"
	"testing"
	"time"
)

func TestBrowserWritebackRejectsRetiredDirtyChunk(t *testing.T) {
	p := &Pager{}
	if err := p.syncDirtyChunk(0); err == nil || !strings.Contains(err.Error(), "retired before writeback") {
		t.Fatalf("expected a disappeared dirty chunk to fail, got %v", err)
	}
}

func TestBrowserFenceBlocksOtherFencesAndRetirement(t *testing.T) {
	for name, operation := range map[string]func(*Pager) error{
		"whole": func(p *Pager) error { return p.syncDirtyChunks(false, 0) },
		"ranges": func(p *Pager) error {
			_, err := p.SyncPagesWithStableFileWithCallerControl(nil, []uint64{1}, nil, 0, 0)
			return err
		},
		"retirement": func(p *Pager) error { _, err := p.closePhysical(); return err },
	} {
		t.Run(name, func(t *testing.T) {
			p := &Pager{}
			p.mappingIO.Lock() // a first buffered fence owns detached dirty bytes
			finished := make(chan error, 1)
			go func() { finished <- operation(p) }()
			select {
			case err := <-finished:
				p.mappingIO.Unlock()
				t.Fatalf("overlapped unresolved writeback: %v", err)
			case <-time.After(10 * time.Millisecond):
			}
			p.mappingIO.Unlock()
			select {
			case <-finished:
			case <-time.After(time.Second):
				t.Fatal("blocked forever after release")
			}
		})
	}
}
