package powerlossoracle

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

func TestOverlayOpenFailurePreservesPathError(t *testing.T) {
	root := t.TempDir()
	first, removed := filepath.Join(root, "a-first"), filepath.Join(root, "z-removed")
	for _, path := range []string{first, removed} {
		if err := os.WriteFile(path, []byte("stable"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	model, err := Capture(root)
	if err != nil {
		t.Fatal(err)
	}
	fingerprint := model.StableFingerprint()
	identityFromFile := model.identityFromFile
	didRemove := false
	// WalkDir has already enumerated both names before visiting a-first. Reuse
	// the existing per-model identity seam, without a new observer or read hook.
	model.identityFromFile = func(file *os.File) (rootpublication.StableIdentity, error) {
		identity, err := identityFromFile(file)
		if err == nil && file.Name() == first && !didRemove {
			if err := os.Remove(removed); err != nil {
				return identity, err
			}
			didRemove = true
		}
		return identity, err
	}
	err = model.Overlay(root)
	var pathErr *os.PathError
	if !didRemove || !errors.Is(err, os.ErrNotExist) || !errors.As(err, &pathErr) {
		t.Fatalf("enumerated-name failure lost: removed=%t err=%v", didRemove, err)
	}
	if errors.Unwrap(err) != pathErr || pathErr.Op != "open" || pathErr.Path != removed ||
		!strings.HasPrefix(err.Error(), "powerlossoracle: overlay-regular-capture \"z-removed\": ") {
		t.Fatalf("overlay stage or original error identity lost: %v", err)
	}
	if model.StableFingerprint() != fingerprint {
		t.Fatal("failed overlay changed stable image")
	}
}

func TestOverlayOpenFailurePreservesIdentityError(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "value")
	if err := os.WriteFile(path, []byte("stable"), 0o600); err != nil {
		t.Fatal(err)
	}
	model, err := Capture(root)
	if err != nil {
		t.Fatal(err)
	}
	identityFromFile := model.identityFromFile
	want := errors.New("identity failure")
	model.identityFromFile = func(file *os.File) (rootpublication.StableIdentity, error) {
		if file.Name() == path {
			return rootpublication.StableIdentity{}, want
		}
		return identityFromFile(file)
	}
	if err := model.Overlay(root); !errors.Is(err, want) || errors.Unwrap(err) != want ||
		!strings.HasPrefix(err.Error(), "powerlossoracle: overlay-regular-capture \"value\": ") {
		t.Fatalf("original identity error replaced: %v", err)
	}
}

func TestOverlayOpenContextPreservesSuccessfulObserve(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "value")
	if err := os.WriteFile(path, []byte("stable"), 0o600); err != nil {
		t.Fatal(err)
	}
	model, err := Capture(root)
	if err != nil {
		t.Fatal(err)
	}
	fingerprint := model.StableFingerprint()
	if err := os.WriteFile(path, []byte("volatile"), 0o600); err != nil {
		t.Fatal(err)
	}
	event := durabilitycut.Event{Point: durabilitycut.BeforeDependencyFileSync, Resource: durabilitycut.ResourceValueLog, Path: path}
	if err := model.Observe(root, event); err != nil {
		t.Fatal(err)
	}
	if model.StableFingerprint() != fingerprint {
		t.Fatal("before-sync observation changed stable image")
	}
	assertStableContents(t, model, "value", "stable")
	event.Point = durabilitycut.AfterDependencyFileSync
	if err := model.Observe(root, event); err != nil {
		t.Fatal(err)
	}
	assertStableContents(t, model, "value", "volatile")
}

func TestOverlayIgnoresVanishedManifestStageTempAndPreservesRenameSync(t *testing.T) {
	root := t.TempDir()
	leafDir := filepath.Join(root, "leaf_vlog")
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		t.Fatal(err)
	}
	first := filepath.Join(leafDir, "a-first")
	if err := os.WriteFile(first, []byte("stable"), 0o600); err != nil {
		t.Fatal(err)
	}
	model, err := Capture(root)
	if err != nil {
		t.Fatal(err)
	}

	stage := filepath.Join(leafDir, "manifest.stage.tmp.0000000000000002")
	durable := filepath.Join(leafDir, "manifest.durable.0000000000000002.json")
	if err := os.WriteFile(stage, []byte(`{"revision":2}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := model.Observe(root, durabilitycut.Event{
		Namespace: durabilitycut.NamespaceCreate,
		Resource:  durabilitycut.ResourceOuterLeaf,
		Root:      leafDir,
		NewPath:   stage,
	}); err != nil {
		t.Fatalf("observe stage create: %v", err)
	}
	if err := model.Observe(root, durabilitycut.Event{
		Point:    durabilitycut.AfterDependencyFileSync,
		Resource: durabilitycut.ResourceOuterLeaf,
		Root:     leafDir,
		Path:     stage,
	}); err != nil {
		t.Fatalf("observe stage sync: %v", err)
	}

	identityFromFile := model.identityFromFile
	didPublish := false
	// WalkDir enumerates leaf_vlog before visiting a-first, so publishing and
	// unlinking manifest.stage.tmp.* here reproduces the exact concurrent
	// producer race between WalkDir enumeration and captureRegularPathSnapshot.
	model.identityFromFile = func(file *os.File) (rootpublication.StableIdentity, error) {
		identity, err := identityFromFile(file)
		if err == nil && file.Name() == first && !didPublish {
			if err := os.Rename(stage, durable); err != nil {
				return identity, err
			}
			didPublish = true
		}
		return identity, err
	}
	if err := model.Overlay(root); err != nil {
		t.Fatalf("overlay failed on vanished manifest stage temp: %v", err)
	}
	if !didPublish {
		t.Fatal("expected staged manifest to be renamed during overlay walk")
	}

	// The producer's subsequent NamespaceRename and directory sync callbacks
	// must recover the detached staging inode and promote its synced bytes.
	if err := model.Observe(root, durabilitycut.Event{
		Namespace: durabilitycut.NamespaceRename,
		Resource:  durabilitycut.ResourceOuterLeaf,
		Root:      leafDir,
		OldPath:   stage,
		NewPath:   durable,
	}); err != nil {
		t.Fatalf("observe stage rename: %v", err)
	}
	if err := model.Observe(root, durabilitycut.Event{
		Point:    durabilitycut.AfterNewFileDirectorySync,
		Resource: durabilitycut.ResourceOuterLeaf,
		Root:     leafDir,
		Path:     leafDir,
	}); err != nil {
		t.Fatalf("observe leaf_vlog dir sync: %v", err)
	}
	assertStableContents(t, model, "leaf_vlog/manifest.durable.0000000000000002.json", `{"revision":2}`)
	if stable, err := model.PathStable(root, stage); err != nil || stable {
		t.Fatalf("staged temp path should not be stable: stable=%t err=%v", stable, err)
	}
}

func TestOverlayRIDWatermarkRenameDuringWalk(t *testing.T) {
	for _, tc := range []struct {
		name      string
		transient bool
	}{
		{"vlog_rid_watermark.json.tmp.781026337", true},
		{"vlog_rid_watermark.json", false},
		{"vlog_rid_watermark.json.tmp.", false},
		{"vlog_rid_watermark.json.tmp.1.old", false},
		{"other.json.tmp.123", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			first := filepath.Join(root, "a-first")
			if err := os.WriteFile(first, []byte("stable"), 0o600); err != nil {
				t.Fatal(err)
			}
			model, err := Capture(root)
			if err != nil {
				t.Fatal(err)
			}
			before := model.StableFingerprint()
			src := filepath.Join(root, tc.name)
			dst := filepath.Join(root, "moved")
			if tc.transient {
				dst = filepath.Join(root, "vlog_rid_watermark.json")
			}
			if err := os.WriteFile(src, []byte("new"), 0o600); err != nil {
				t.Fatal(err)
			}
			// WalkDir has enumerated src but has not opened it yet.
			identityFromFile := model.identityFromFile
			renamed := false
			model.identityFromFile = func(file *os.File) (rootpublication.StableIdentity, error) {
				id, err := identityFromFile(file)
				if err == nil && file.Name() == first && !renamed {
					err = os.Rename(src, dst)
					renamed = err == nil
				}
				return id, err
			}
			err = model.Overlay(root)
			if !renamed || (tc.transient && err != nil) || (!tc.transient && !errors.Is(err, os.ErrNotExist)) {
				t.Fatalf("renamed=%t transient=%t overlay=%v", renamed, tc.transient, err)
			}
			if model.StableFingerprint() != before {
				t.Fatal("rename without sync changed stable image")
			}
		})
	}
}
