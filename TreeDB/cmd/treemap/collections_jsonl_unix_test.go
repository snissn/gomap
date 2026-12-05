//go:build unix

package main

import (
	"io"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func TestTreemapCollectionsJSONL_PrivateNamedExport(t *testing.T) {
	srcDir := makeJSONLExportSource(t)
	out := filepath.Join(t.TempDir(), "dump.jsonl")

	// Keep this test non-parallel because umask applies to the whole process.
	oldUmask := unix.Umask(0)
	t.Cleanup(func() { unix.Umask(oldUmask) })

	for _, stage := range []string{"new", "replacement"} {
		t.Run(stage, func(t *testing.T) {
			if stage == "replacement" {
				if err := os.Chmod(out, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if err := execCollectionsExportJSONL(srcDir, []string{"--out", out}, io.Discard, io.Discard); err != nil {
				t.Fatal(err)
			}
			info, err := os.Stat(out)
			if err != nil {
				t.Fatal(err)
			}
			if mode := info.Mode().Perm(); mode != 0o600 {
				t.Errorf("%s output permission = %#o, want 0600", stage, mode)
			}
		})
	}
}
