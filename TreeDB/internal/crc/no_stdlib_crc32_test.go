package crc

import (
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// TestNoStdlibCRC32InProduction enforces that production Go files under TreeDB/
// route all CRC-32/IEEE and CRC-32C (Castagnoli) computations through
// github.com/snissn/gomap/TreeDB/internal/crc (backed by go-crc32-asm) instead
// of importing stdlib "hash/crc32" directly.
func TestNoStdlibCRC32InProduction(t *testing.T) {
	t.Parallel()

	// Locate TreeDB/ root relative to TreeDB/internal/crc/.
	treedbRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve TreeDB root: %v", err)
	}

	fset := token.NewFileSet()
	var violations []string
	var filesChecked int

	err = filepath.WalkDir(treedbRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			name := d.Name()
			if name == ".git" || name == "vendor" || name == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		name := d.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			return nil
		}
		f, parseErr := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if parseErr != nil {
			t.Errorf("parse %s: %v", path, parseErr)
			return nil
		}
		filesChecked++
		for _, imp := range f.Imports {
			importPath, unquoteErr := strconv.Unquote(imp.Path.Value)
			if unquoteErr != nil {
				continue
			}
			if importPath == "hash/crc32" {
				rel, relErr := filepath.Rel(treedbRoot, path)
				if relErr != nil {
					rel = path
				}
				violations = append(violations, filepath.ToSlash(rel))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", treedbRoot, err)
	}
	if filesChecked == 0 {
		t.Fatalf("expected to inspect production Go files under %s, checked 0", treedbRoot)
	}
	if len(violations) > 0 {
		t.Fatalf("stdlib hash/crc32 import forbidden in TreeDB production code (use TreeDB/internal/crc instead): %v", violations)
	}
}
