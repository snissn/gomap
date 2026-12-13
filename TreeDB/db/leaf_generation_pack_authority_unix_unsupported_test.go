//go:build darwin || freebsd || netbsd || openbsd

package db

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

func TestLeafGenerationPackPromotionPreflightFailsClosedWithoutAtomicMove(t *testing.T) {
	// On darwin/BSDs, direct-in-destination O_CREATE|O_EXCL Mode B promotion
	// is supported via exact retained-parent descriptors.
	if err := leafGenerationPackPromotionPreflight(); err != nil {
		t.Fatalf("preflight error=%v want nil for direct-destination Mode B", err)
	}
	// Staged cross-parent Mode A promotion still fails closed without an atomic
	// cross-parent no-replace move primitive.
	root := t.TempDir()
	stagingRoot := filepath.Join(root, "staging")
	stagingDir := filepath.Join(stagingRoot, "leaf_vlog")
	destDir := filepath.Join(root, "leaf_vlog")
	for _, dir := range []string{stagingDir, destDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	registry := rootpublication.NewIdentityPinRegistry()
	authority, err := newLeafGenerationPackPromotionAuthority(&DB{dir: root, valueLogIdentityPins: registry}, stagingRoot, stagingDir, destDir)
	if authority != nil {
		_ = authority.release()
		t.Fatal("Mode A staged cross-parent promotion returned authority on platform without atomic cross-parent move")
	}
	if !errors.Is(err, rootpublication.ErrNamespacePersistenceUnsupported) {
		t.Fatalf("Mode A error=%v want typed namespace unsupported", err)
	}
}
