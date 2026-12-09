//go:build unix && !solaris && !illumos

package collections

import (
	"context"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

func TestIngestFiles_RejectsNonRegularFIFO(t *testing.T) {
	dir := t.TempDir()
	fifoPath := filepath.Join(dir, "pipe.ndjson")
	if err := syscall.Mkfifo(fifoPath, 0o600); err != nil {
		t.Skipf("mkfifo unavailable: %v", err)
	}

	mgr := ingestFilesOpenTestManager(t)
	col := ingestFilesCreateCollection(t, mgr, "fifo_guard", CollectionOptions{DocumentFormat: DocumentFormatJSON})

	cases := []struct {
		name     string
		patterns []string
		opts     IngestFilesOptions
	}{
		{
			name:     "literal",
			patterns: []string{fifoPath},
			opts:     IngestFilesOptions{Workers: 1},
		},
		{
			name:     "glob",
			patterns: []string{filepath.Join(dir, "*.ndjson")},
			opts:     IngestFilesOptions{Workers: 1},
		},
		{
			name:     "literal_paths_flag",
			patterns: []string{fifoPath},
			opts:     IngestFilesOptions{Workers: 1, LiteralPaths: true},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := col.IngestFiles(context.Background(), tc.patterns, tc.opts)
			if err == nil {
				t.Fatalf("expected error for FIFO path (%s), got nil", tc.name)
			}
			if !strings.Contains(err.Error(), "not a regular file") {
				t.Fatalf("expected 'not a regular file' error for FIFO (%s), got: %v", tc.name, err)
			}
		})
	}
}
