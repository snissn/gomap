// Package powerlossoracle provides deterministic test infrastructure for
// TreeDB power-loss tests. It is not imported by production packages.
package powerlossoracle

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	pathpkg "path"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

// CutPoint is a stable identifier emitted by the durability harness.
type CutPoint = durabilitycut.Point

const (
	BeforeDependencyAppend      = durabilitycut.BeforeDependencyAppend
	AfterDependencyAppend       = durabilitycut.AfterDependencyAppend
	BeforeUserspaceFlush        = durabilitycut.BeforeUserspaceFlush
	AfterUserspaceFlush         = durabilitycut.AfterUserspaceFlush
	BeforeDependencyFileSync    = durabilitycut.BeforeDependencyFileSync
	AfterDependencyFileSync     = durabilitycut.AfterDependencyFileSync
	BeforeNewFileDirectorySync  = durabilitycut.BeforeNewFileDirectorySync
	AfterNewFileDirectorySync   = durabilitycut.AfterNewFileDirectorySync
	BeforeIndexDataSync         = durabilitycut.BeforeIndexDataSync
	AfterIndexDataSync          = durabilitycut.AfterIndexDataSync
	BeforePublicationSealWrite  = durabilitycut.BeforePublicationSealWrite
	AfterPublicationSealWrite   = durabilitycut.AfterPublicationSealWrite
	BeforeMetaWrite             = durabilitycut.BeforeMetaWrite
	AfterMetaWrite              = durabilitycut.AfterMetaWrite
	BeforeMetaSync              = durabilitycut.BeforeMetaSync
	AfterMetaSync               = durabilitycut.AfterMetaSync
	BeforeAppliedLSNAdvance     = durabilitycut.BeforeAppliedLSNAdvance
	AfterAppliedLSNAdvance      = durabilitycut.AfterAppliedLSNAdvance
	BeforeWALOrAssetUnlink      = durabilitycut.BeforeWALOrAssetUnlink
	AfterWALOrAssetUnlink       = durabilitycut.AfterWALOrAssetUnlink
	BeforeDeletionDirectorySync = durabilitycut.BeforeDeletionDirectorySync
	AfterDeletionDirectorySync  = durabilitycut.AfterDeletionDirectorySync
)

// CutPoints is the canonical deterministic enumeration order.
var CutPoints = []CutPoint{
	BeforeDependencyAppend,
	AfterDependencyAppend,
	BeforeUserspaceFlush,
	AfterUserspaceFlush,
	BeforeDependencyFileSync,
	AfterDependencyFileSync,
	BeforeNewFileDirectorySync,
	AfterNewFileDirectorySync,
	BeforeIndexDataSync,
	AfterIndexDataSync,
	BeforePublicationSealWrite,
	AfterPublicationSealWrite,
	BeforeMetaWrite,
	AfterMetaWrite,
	BeforeMetaSync,
	AfterMetaSync,
	BeforeAppliedLSNAdvance,
	AfterAppliedLSNAdvance,
	BeforeWALOrAssetUnlink,
	AfterWALOrAssetUnlink,
	BeforeDeletionDirectorySync,
	AfterDeletionDirectorySync,
}

type inode struct {
	volatile       []byte
	stable         []byte
	stableIdentity rootpublication.StableIdentity
}

// directoryEntries stores durable immediate entries on the directory inode,
// independently of the volatile/stable path by which that inode is reachable.
// A parent sync publishes an edge; it never syncs the child's contents.
type directoryEntries struct {
	files map[string]uint64
	dirs  map[string]rootpublication.StableIdentity
}

type ByteRange struct{ Offset, Length int64 }

// Model separates the process-visible namespace and bytes from the bytes and
// names that survive power loss. Names reference inode identities so that file
// sync followed by rename and directory sync has realistic semantics.
type Model struct {
	mu sync.Mutex

	// Observations identify live directory objects when native stable IDs are unavailable.
	// They are not persistence authority; durableDirs remains the only authority.
	directoryObservations map[rootpublication.StableIdentity]fs.FileInfo
	identityFromFile      func(*os.File) (rootpublication.StableIdentity, error)

	nextID    uint64
	nextDirID uint64
	inodes    map[uint64]*inode
	volatile  map[string]uint64
	stable    map[string]uint64
	// Sync callbacks that have been serialized after Capture. A delayed
	// same-inode create callback may invalidate Capture's provisional stable
	// baseline, but it must not roll back these later completed promotions.
	syncedFiles map[uint64]struct{}
	syncedDirs  map[rootpublication.StableIdentity]struct{}
	// overlayDetached retains the inode behind a process-visible name that a
	// post-operation scan no longer sees. Concurrent producers can complete a
	// rename before their synchronous observation callbacks acquire the test's
	// serialization lock; a different callback may therefore overlay the
	// destination first. Keeping the detached source lets the later explicit
	// rename preserve prior file-sync state instead of inventing a new inode.
	overlayDetached     map[string]uint64
	overlayDetachedDirs map[string]rootpublication.StableIdentity
	// durableDirs is the directory counterpart of inodes. stable and stableDirs
	// are derived reachable path projections, never a second persistence source.
	durableDirs      map[rootpublication.StableIdentity]*directoryEntries
	stableRoot       rootpublication.StableIdentity
	volatileDirs     map[string]rootpublication.StableIdentity
	stableDirs       map[string]rootpublication.StableIdentity
	excludeLockFiles bool
	trace            []string
}

// Capture imports a real directory as an initially stable image. Process-local
// Lock files coordinate live handles rather than representing durable database
// state, and may be unreadable while held on Windows. Composite TreeDB layouts
// can contain independently-opened nested databases and command-WAL owners, so
// omit their process-local lock files at every depth.
func Capture(root string) (*Model, error) {
	return capture(root, true, nil)
}

func isProcessLocalLockFile(name string) bool {
	return name == "LOCK" || name == "command-wal-journal-owner.lock"
}

// isTransientStagingFile reports whether name is a production staging or
// preallocation temp file that a concurrent producer can atomically publish
// and unlink before its synchronous durabilitycut callback acquires the
// observer lock. When such a file vanishes between WalkDir enumeration and
// snapshot open, ignoring ENOENT lets overlayLocked move any previously
// observed volatile entry into overlayDetached so the producer's subsequent
// NamespaceRename/NamespaceUnlink callback preserves inode and sync state.
func isTransientStagingFile(name string) bool {
	if strings.HasPrefix(name, ".wal-ahead-") || strings.HasPrefix(name, "manifest.stage.tmp.") {
		return true
	}
	// SaveRIDWatermark uses atomicfile.Write with an os.CreateTemp suffix.
	// A missing published watermark must still fail capture.
	suffix, ok := strings.CutPrefix(name, "vlog_rid_watermark.json.tmp.")
	return ok && suffix != "" && strings.Trim(suffix, "0123456789") == ""
}

func captureExcluding(root string, excluded ...string) (*Model, error) {
	return capture(root, false, excluded)
}

func capture(root string, excludeLockFiles bool, excluded []string) (*Model, error) {
	return captureWithIdentity(root, excludeLockFiles, excluded, captureStableIdentityFromFile)
}

func captureWithIdentity(root string, excludeLockFiles bool, excluded []string, identityFromFile func(*os.File) (rootpublication.StableIdentity, error)) (*Model, error) {
	excludedPaths := make(map[string]struct{}, len(excluded))
	for _, path := range excluded {
		rel, err := normalize(path)
		if err != nil {
			return nil, fmt.Errorf("powerlossoracle: exclude %q: %w", path, err)
		}
		excludedPaths[rel] = struct{}{}
	}
	m := newModel()
	m.excludeLockFiles = excludeLockFiles
	m.identityFromFile = identityFromFile
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, os.ErrNotExist) && isTransientStagingFile(filepath.Base(path)) {
				return nil
			}
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel, err = normalize(filepath.ToSlash(rel))
		if err != nil {
			return err
		}
		if _, excluded := excludedPaths[rel]; excluded {
			if entry.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if excludeLockFiles && !entry.IsDir() && isProcessLocalLockFile(entry.Name()) {
			return nil
		}
		if entry.IsDir() {
			info, _, identity, err := m.capturePathSnapshot(path)
			if err != nil {
				return err
			}
			if !info.IsDir() {
				return fmt.Errorf("powerlossoracle: captured directory %q rebound to %s", rel, info.Mode())
			}
			identity = m.directoryIdentity(info, identity)
			m.volatileDirs[rel] = identity
			m.stableDirs[rel] = identity
			return nil
		}
		if !entry.Type().IsRegular() {
			return fmt.Errorf("powerlossoracle: unsupported entry %q (%s)", rel, entry.Type())
		}
		data, identity, err := m.captureRegularPathSnapshot(path)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) && isTransientStagingFile(entry.Name()) {
				return nil
			}
			return err
		}
		id := m.allocateWithIdentity(data, data, identity)
		m.volatile[rel] = id
		m.stable[rel] = id
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := m.captureDirectoryEntries(); err != nil {
		return nil, err
	}
	return m, nil
}

func newModel() *Model {
	rootIdentity := syntheticDirectoryIdentity(1)
	return &Model{
		nextDirID:             1,
		inodes:                make(map[uint64]*inode),
		volatile:              make(map[string]uint64),
		stable:                make(map[string]uint64),
		syncedFiles:           make(map[uint64]struct{}),
		syncedDirs:            make(map[rootpublication.StableIdentity]struct{}),
		directoryObservations: make(map[rootpublication.StableIdentity]fs.FileInfo),
		identityFromFile:      captureStableIdentityFromFile,
		overlayDetached:       make(map[string]uint64),
		overlayDetachedDirs:   make(map[string]rootpublication.StableIdentity),
		durableDirs:           map[rootpublication.StableIdentity]*directoryEntries{rootIdentity: {files: make(map[string]uint64), dirs: make(map[string]rootpublication.StableIdentity)}},
		stableRoot:            rootIdentity,
		volatileDirs:          map[string]rootpublication.StableIdentity{".": rootIdentity},
		stableDirs:            map[string]rootpublication.StableIdentity{".": rootIdentity},
	}
}

func (m *Model) allocate(volatile, stable []byte) uint64 {
	return m.allocateWithIdentity(volatile, stable, rootpublication.StableIdentity{})
}

func (m *Model) allocateWithIdentity(volatile, stable []byte, identity rootpublication.StableIdentity) uint64 {
	m.nextID++
	m.inodes[m.nextID] = &inode{
		volatile:       clone(volatile),
		stable:         clone(stable),
		stableIdentity: physicalStableIdentity(identity),
	}
	return m.nextID
}

// Clone returns a deep copy suitable for evaluating another crash cut.
func (m *Model) Clone() *Model {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := newModel()
	out.identityFromFile = m.identityFromFile
	for identity, info := range m.directoryObservations {
		out.directoryObservations[identity] = info
	}
	out.nextID = m.nextID
	out.nextDirID = m.nextDirID
	out.excludeLockFiles = m.excludeLockFiles
	out.stableRoot = m.stableRoot
	out.durableDirs = make(map[rootpublication.StableIdentity]*directoryEntries, len(m.durableDirs))
	for identity, entries := range m.durableDirs {
		copyEntries := &directoryEntries{files: make(map[string]uint64), dirs: make(map[string]rootpublication.StableIdentity)}
		for name, id := range entries.files {
			copyEntries.files[name] = id
		}
		for name, child := range entries.dirs {
			copyEntries.dirs[name] = child
		}
		out.durableDirs[identity] = copyEntries
	}
	for path, identity := range m.overlayDetachedDirs {
		out.overlayDetachedDirs[path] = identity
	}
	for id, node := range m.inodes {
		out.inodes[id] = &inode{
			volatile:       clone(node.volatile),
			stable:         clone(node.stable),
			stableIdentity: node.stableIdentity,
		}
	}
	for path, id := range m.volatile {
		out.volatile[path] = id
	}
	for path, id := range m.stable {
		out.stable[path] = id
	}
	for id := range m.syncedFiles {
		out.syncedFiles[id] = struct{}{}
	}
	for dir := range m.syncedDirs {
		out.syncedDirs[dir] = struct{}{}
	}
	for path, id := range m.overlayDetached {
		out.overlayDetached[path] = id
	}
	for path, identity := range m.volatileDirs {
		out.volatileDirs[path] = identity
	}
	for path, identity := range m.stableDirs {
		out.stableDirs[path] = identity
	}
	out.trace = append([]string(nil), m.trace...)
	return out
}

// PathStable reports whether path's process-visible name and complete bytes
// are present in the stable image under the same inode identity. Callers use
// this to derive resource-closure evidence from the model instead of assuming
// that a named sync cut made an entire generation complete.
func (m *Model) PathStable(root, path string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return false, err
	}
	rel, err = normalize(filepath.ToSlash(rel))
	if err != nil {
		return false, err
	}
	volatileID, volatileOK := m.volatile[rel]
	stableID, stableOK := m.stable[rel]
	if !volatileOK || !stableOK || volatileID != stableID {
		return false, nil
	}
	if !stableDirReachable(m.stableDirs, cleanInternal(pathpkg.Dir(rel))) {
		return false, nil
	}
	node := m.inodes[volatileID]
	return node != nil && bytes.Equal(node.volatile, node.stable), nil
}

// DependencyStable checks a decoded manifest's required prefix, not later
// process-visible appends. root is the model-relative publishing directory. LSN/RID frontiers need their own producer validator;
// this byte-prefix seam refuses them rather than treating them as byte fences.
func (m *Model) DependencyStable(root string, entry rootpublication.DependencyManifestEntryV1) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if entry.Frontier.Bytes == 0 || entry.Frontier.MaxLSN != 0 || len(entry.Frontier.RIDs()) != 0 {
		return false, fmt.Errorf("powerlossoracle: unsupported dependency frontier for %q", entry.DiagnosticPath)
	}
	rel, err := normalize(filepath.ToSlash(entry.DiagnosticPath))
	if err != nil {
		return false, err
	}
	base, err := normalize(filepath.ToSlash(root))
	if err != nil {
		return false, err
	}
	rel = cleanInternal(pathpkg.Join(base, rel))
	volatileID, volatileOK := m.volatile[rel]
	stableID, stableOK := m.stable[rel]
	if !volatileOK || !stableOK || volatileID != stableID || !stableDirReachable(m.stableDirs, cleanInternal(pathpkg.Dir(rel))) {
		return false, nil
	}
	node := m.inodes[stableID]
	if node == nil || !rootpublication.SamePhysicalIdentity(node.stableIdentity, entry.Identity) ||
		entry.Frontier.Bytes > uint64(len(node.stable)) || entry.Frontier.Bytes > uint64(len(node.volatile)) ||
		!bytes.Equal(node.stable[:entry.Frontier.Bytes], node.volatile[:entry.Frontier.Bytes]) {
		return false, nil
	}
	if namespace := entry.Namespace; namespace != nil {
		parent := cleanInternal(pathpkg.Join(base, namespace.DiagnosticPath))
		identity, ok := m.stableDirs[parent]
		if !ok || !stableDirReachable(m.stableDirs, parent) ||
			!rootpublication.SamePhysicalIdentity(identity, namespace.ParentIdentity) ||
			pathpkg.Join(parent, namespace.NewName) != rel {
			return false, nil
		}
	}
	return true, nil
}

// Overlay makes another real directory the volatile process-visible state.
// No stable bytes or names change until SyncFile or SyncDir is called.
func (m *Model) Overlay(root string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.overlayLocked(root)
}

func (m *Model) overlayLocked(root string) error {
	seenFiles := make(map[string]struct{})
	seenDirs := make(map[string]rootpublication.StableIdentity)
	// An overlay can see a completed rename before its explicit callback. Match
	// physical inodes across paths rather than allocating a second byte object.
	knownInodes := make(map[rootpublication.StableIdentity]uint64, len(m.volatile)+len(m.overlayDetached))
	remember := func(id uint64) {
		identity := physicalStableIdentity(m.inodes[id].stableIdentity)
		if validStableIdentity(identity) {
			if prior, ok := knownInodes[identity]; !ok || id < prior {
				knownInodes[identity] = id
			}
		}
	}
	// Stable-only inodes still back crash-visible names, but their native IDs
	// can have been recycled by the real filesystem after unlink. Only live
	// names and explicitly detached observation races establish reuse authority.
	for _, id := range m.volatile {
		remember(id)
	}
	for _, id := range m.overlayDetached {
		remember(id)
	}
	importFile := func(data []byte, identity rootpublication.StableIdentity) uint64 {
		key := physicalStableIdentity(identity)
		if id, ok := knownInodes[key]; ok && validStableIdentity(key) {
			m.inodes[id].volatile = clone(data)
			return id
		}
		id := m.allocateWithIdentity(data, nil, identity)
		if validStableIdentity(key) {
			knownInodes[key] = id
		}
		return id
	}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, os.ErrNotExist) && isTransientStagingFile(filepath.Base(path)) {
				return nil
			}
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel, err = normalize(filepath.ToSlash(rel))
		if err != nil {
			return err
		}
		if m.excludeLockFiles && !entry.IsDir() && isProcessLocalLockFile(entry.Name()) {
			return nil
		}
		if entry.IsDir() {
			info, _, identity, err := m.capturePathSnapshot(path)
			if err != nil {
				return err
			}
			if !info.IsDir() {
				return fmt.Errorf("powerlossoracle: overlaid directory %q rebound to %s", rel, info.Mode())
			}
			seenDirs[rel] = m.directoryIdentity(info, identity)
			return nil
		}
		if !entry.Type().IsRegular() {
			return fmt.Errorf("powerlossoracle: unsupported entry %q (%s)", rel, entry.Type())
		}
		data, identity, err := m.captureRegularPathSnapshot(path)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) && isTransientStagingFile(entry.Name()) {
				return nil
			}
			return fmt.Errorf("powerlossoracle: overlay-regular-capture %q: %w", rel, err)
		}
		seenFiles[rel] = struct{}{}
		if id, ok := m.volatile[rel]; ok {
			node := m.inodes[id]
			switch {
			case !validStableIdentity(node.stableIdentity):
				node.stableIdentity = physicalStableIdentity(identity)
				node.volatile = clone(data)
			case validStableIdentity(identity) && !rootpublication.SamePhysicalIdentity(node.stableIdentity, identity):
				m.volatile[rel] = importFile(data, identity)
			default:
				node.volatile = clone(data)
			}
		} else {
			m.volatile[rel] = importFile(data, identity)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for path := range m.volatile {
		if _, ok := seenFiles[path]; !ok {
			m.overlayDetached[path] = m.volatile[path]
			delete(m.volatile, path)
		}
	}
	for path, identity := range m.volatileDirs {
		if seen, ok := seenDirs[path]; !ok || !rootpublication.SamePhysicalIdentity(identity, seen) {
			m.overlayDetachedDirs[path] = identity
		}
	}
	m.volatileDirs = seenDirs
	m.trace = append(m.trace, "overlay:"+root)
	return nil
}

// Observe imports the process-visible bytes from an actual TreeDB cut event
// and promotes only the persistence boundary completed by that event.
func (m *Model) Observe(root string, event durabilitycut.Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	overlaid := false
	if event.Namespace != "" {
		if event.StableParent != nil {
			if err := m.overlayLocked(root); err != nil {
				return err
			}
			overlaid = true
			parent, err := m.stableDirectoryPath(event.StableParent)
			if err != nil {
				return err
			}
			event.OldPath = stableChildObservationPath(root, parent, event.StableOldName)
			event.NewPath = stableChildObservationPath(root, parent, event.StableNewName)
		}
		if err := m.observeNamespace(root, event); err != nil {
			return err
		}
	}
	pathRequired := false
	switch event.Point {
	case durabilitycut.BeforeDependencyFileSync, durabilitycut.AfterDependencyFileSync,
		durabilitycut.BeforeNewFileDirectorySync, durabilitycut.AfterNewFileDirectorySync,
		durabilitycut.BeforeIndexDataSync, durabilitycut.AfterIndexDataSync,
		durabilitycut.BeforeMetaSync, durabilitycut.AfterMetaSync,
		durabilitycut.BeforeDeletionDirectorySync, durabilitycut.AfterDeletionDirectorySync:
		pathRequired = true
	}
	var eventPaths []string
	if pathRequired {
		rawPaths := event.Paths
		if event.Path != "" {
			rawPaths = append(append([]string(nil), rawPaths...), event.Path)
		}
		if len(rawPaths) == 0 {
			return fmt.Errorf("powerlossoracle: cut %s requires an exact path", event.Point)
		}
		eventPaths = make([]string, 0, len(rawPaths))
		for _, path := range rawPaths {
			if event.StablePath != nil {
				if !overlaid {
					if err := m.overlayLocked(root); err != nil {
						return err
					}
					overlaid = true
				}
				stablePath, err := m.stableOpenFilePath(event.StablePath)
				if err != nil {
					return err
				}
				eventPaths = append(eventPaths, stablePath)
				continue
			}
			if path == "" {
				return fmt.Errorf("powerlossoracle: cut %s contains an empty exact path", event.Point)
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return fmt.Errorf("powerlossoracle: cut %s path %q: %w", event.Point, path, err)
			}
			normalized, err := normalize(filepath.ToSlash(rel))
			if err != nil {
				return fmt.Errorf("powerlossoracle: cut %s path %q is outside root %q: %w", event.Point, path, root, err)
			}
			eventPaths = append(eventPaths, normalized)
		}
	}
	createdDirectory := ""
	if event.CreatedDirectory != "" {
		if event.Point != durabilitycut.BeforeNewFileDirectorySync && event.Point != durabilitycut.AfterNewFileDirectorySync {
			return fmt.Errorf("powerlossoracle: cut %s carries a created-directory target", event.Point)
		}
		rel, err := filepath.Rel(root, event.CreatedDirectory)
		if err != nil {
			return fmt.Errorf("powerlossoracle: cut %s created directory %q: %w", event.Point, event.CreatedDirectory, err)
		}
		createdDirectory, err = normalize(filepath.ToSlash(rel))
		if err != nil {
			return fmt.Errorf("powerlossoracle: cut %s created directory %q is outside root %q: %w", event.Point, event.CreatedDirectory, root, err)
		}
	}
	if !overlaid {
		if err := m.overlayLocked(root); err != nil {
			return err
		}
	}
	switch event.Point {
	case durabilitycut.AfterDependencyFileSync:
		for _, path := range eventPaths {
			if err := m.syncFileLocked(path); err != nil {
				return err
			}
		}
	case durabilitycut.AfterNewFileDirectorySync:
		dir := eventPaths[0]
		if createdDirectory != "" {
			if _, ok := m.volatileDirs[createdDirectory]; !ok {
				return fmt.Errorf("powerlossoracle: created-directory sync missing directory %q", createdDirectory)
			}
			dir = cleanInternal(pathpkg.Dir(createdDirectory))
		}
		if err := m.syncDirLocked(dir); err != nil {
			return err
		}
	case durabilitycut.AfterIndexDataSync, durabilitycut.AfterMetaSync:
		if err := m.syncFileLocked(eventPaths[0]); err != nil {
			return err
		}
	case durabilitycut.AfterDeletionDirectorySync:
		if err := m.syncDirLocked(eventPaths[0]); err != nil {
			return err
		}
	}
	m.trace = append(m.trace, "cut:"+string(event.Point)+":"+string(event.Resource))
	return nil
}

func stableChildObservationPath(root, parent, name string) string {
	if name == "" {
		return ""
	}
	return filepath.Join(root, filepath.FromSlash(parent), name)
}

func (m *Model) stableDirectoryPath(file *os.File) (string, error) {
	identity, err := m.identityFromFile(file)
	if err != nil {
		return "", err
	}
	if !validStableIdentity(identity) {
		info, err := file.Stat()
		if err != nil {
			return "", err
		}
		identity = m.directoryIdentity(info, identity)
	}
	for path, candidate := range m.volatileDirs {
		if rootpublication.SamePhysicalIdentity(candidate, identity) {
			return path, nil
		}
	}
	return "", fmt.Errorf("powerlossoracle: retained directory handle %q is outside the observed namespace", file.Name())
}

func (m *Model) stableOpenFilePath(file *os.File) (string, error) {
	info, err := file.Stat()
	if err != nil {
		return "", err
	}
	if info.IsDir() {
		return m.stableDirectoryPath(file)
	}
	identity, err := m.identityFromFile(file)
	if err != nil {
		return "", err
	}
	for path, id := range m.volatile {
		node := m.inodes[id]
		if node != nil && rootpublication.SamePhysicalIdentity(node.stableIdentity, identity) {
			return path, nil
		}
	}
	return "", fmt.Errorf("powerlossoracle: retained file handle %q is outside the observed namespace", file.Name())
}

// observeNamespace applies the explicit production mutation before Overlay.
// Doing this first is what preserves the source inode across rename: a plain
// post-operation directory scan would otherwise misclassify the destination
// as a newly-created inode and lose file-sync-versus-directory-sync semantics.
func (m *Model) observeNamespace(root string, event durabilitycut.Event) error {
	rel := func(path string) (string, error) {
		if path == "" {
			return "", errors.New("powerlossoracle: namespace event contains an empty path")
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return "", err
		}
		normalized, err := normalize(filepath.ToSlash(relative))
		if err != nil {
			return "", fmt.Errorf("powerlossoracle: namespace path %q is outside root %q: %w", path, root, err)
		}
		return normalized, nil
	}

	switch event.Namespace {
	case durabilitycut.NamespaceCreate:
		path, err := rel(event.NewPath)
		if err != nil {
			return err
		}
		info, data, identity, err := m.capturePathSnapshot(event.NewPath)
		if err != nil {
			return fmt.Errorf("powerlossoracle: capture created path %q: %w", event.NewPath, err)
		}
		if info.IsDir() {
			m.ensureVolatileParents(path)
			m.volatileDirs[path] = m.directoryIdentity(info, identity)
			m.trace = append(m.trace, "create-dir:"+path)
			return nil
		}
		if id, exists := m.volatile[path]; exists {
			node := m.inodes[id]
			if stableID, stable := m.stable[path]; stable {
				// Capture can race a background CreateTemp between the real
				// namespace mutation and its synchronous observer callback. If
				// the volatile and stable names still reference the same model
				// inode and both observations name the same physical file,
				// reconcile the delayed callback with the captured baseline.
				// The captured stable baseline is provisional. Demote only the
				// portions that no later serialized sync has promoted: a file
				// sync preserves bytes and a parent-directory sync preserves the
				// name independently.
				// A replacement overlay or different physical inode remains a
				// genuine duplicate-create error.
				if id == stableID &&
					validStableIdentity(node.stableIdentity) && validStableIdentity(identity) &&
					rootpublication.SamePhysicalIdentity(node.stableIdentity, identity) {
					node.volatile = clone(data)
					if _, synced := m.syncedFiles[id]; !synced {
						node.stable = nil
					}
					parent := physicalStableIdentity(m.volatileDirs[cleanInternal(pathpkg.Dir(path))])
					if _, synced := m.syncedDirs[parent]; !synced {
						if entries := m.durableDirs[parent]; entries != nil {
							delete(entries.files, pathpkg.Base(path))
						}
						if err := m.rebuildStableNamespace(); err != nil {
							return err
						}
					}
					m.trace = append(m.trace, "create-captured:"+path)
					return nil
				}
				return fmt.Errorf("powerlossoracle: file already exists %q", path)
			}
			node.volatile = clone(data)
			node.stableIdentity = physicalStableIdentity(identity)
			m.trace = append(m.trace, "create-observed:"+path)
			return nil
		}
		return m.createWithIdentity(path, data, identity)
	case durabilitycut.NamespaceRename:
		oldPath, err := rel(event.OldPath)
		if err != nil {
			return err
		}
		newPath, err := rel(event.NewPath)
		if err != nil {
			return err
		}
		return m.renameLocked(oldPath, newPath)
	case durabilitycut.NamespaceUnlink:
		path, err := rel(event.OldPath)
		if err != nil {
			return err
		}
		return m.unlinkLocked(path)
	default:
		return fmt.Errorf("powerlossoracle: unknown namespace operation %q", event.Namespace)
	}
}

// PromoteRange models a physically permitted partial dirty-byte writeback.
// The bytes must have been imported from the actual process-visible file first.
func (m *Model) PromoteRange(path string, offset, length int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var err error
	path, err = normalize(path)
	if err != nil {
		return err
	}
	id, ok := m.volatile[path]
	if !ok {
		return fmt.Errorf("powerlossoracle: promote missing file %q", path)
	}
	n := m.inodes[id]
	if offset < 0 || length < 0 || offset > int64(len(n.volatile)) || offset+length > int64(len(n.volatile)) {
		return fmt.Errorf("powerlossoracle: promote range %s [%d,%d) outside %d", path, offset, offset+length, len(n.volatile))
	}
	end := offset + length
	if int64(len(n.stable)) < end {
		n.stable = append(n.stable, make([]byte, end-int64(len(n.stable)))...)
	}
	copy(n.stable[offset:end], n.volatile[offset:end])
	m.trace = append(m.trace, fmt.Sprintf("promote-range:%s:%d:%d", path, offset, length))
	return nil
}

// ChangedRanges returns actual process-visible byte runs that differ from the
// captured stable bytes. Adjacent changed bytes are coalesced deterministically.
func (m *Model) ChangedRanges(path string) ([]ByteRange, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var err error
	path, err = normalize(path)
	if err != nil {
		return nil, err
	}
	id, ok := m.volatile[path]
	if !ok {
		return nil, fmt.Errorf("powerlossoracle: diff missing file %q", path)
	}
	n := m.inodes[id]
	max := len(n.volatile)
	if len(n.stable) > max {
		max = len(n.stable)
	}
	var out []ByteRange
	for i := 0; i < max; {
		equal := i < len(n.volatile) && i < len(n.stable) && n.volatile[i] == n.stable[i]
		if equal {
			i++
			continue
		}
		start := i
		for i < max {
			eq := i < len(n.volatile) && i < len(n.stable) && n.volatile[i] == n.stable[i]
			if eq {
				break
			}
			i++
		}
		// Only volatile bytes can be promoted; truncation remains a namespace/file-size operation.
		if start < len(n.volatile) {
			end := i
			if end > len(n.volatile) {
				end = len(n.volatile)
			}
			out = append(out, ByteRange{Offset: int64(start), Length: int64(end - start)})
		}
	}
	return out, nil
}

// Write dirties process-visible file bytes without making them stable.
func (m *Model) Write(path string, data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var err error
	path, err = normalize(path)
	if err != nil {
		return err
	}
	id, ok := m.volatile[path]
	if !ok {
		return fmt.Errorf("powerlossoracle: write missing file %q", path)
	}
	m.inodes[id].volatile = clone(data)
	m.trace = append(m.trace, "write:"+path)
	return nil
}

// Create creates a volatile file and any volatile parent directories.
func (m *Model) Create(path string, data []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.createWithIdentity(path, data, rootpublication.StableIdentity{})
}

func (m *Model) createWithIdentity(path string, data []byte, identity rootpublication.StableIdentity) error {
	var err error
	path, err = normalize(path)
	if err != nil {
		return err
	}
	if path == "." {
		return errors.New("powerlossoracle: cannot create root")
	}
	if _, ok := m.volatile[path]; ok {
		return fmt.Errorf("powerlossoracle: file already exists %q", path)
	}
	m.ensureVolatileParents(path)
	m.volatile[path] = m.allocateWithIdentity(data, nil, identity)
	m.trace = append(m.trace, "create:"+path)
	return nil
}

// Rename changes only the volatile namespace.
func (m *Model) Rename(oldPath, newPath string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.renameLocked(oldPath, newPath)
}

func (m *Model) renameLocked(oldPath, newPath string) error {
	var err error
	oldPath, err = normalize(oldPath)
	if err != nil {
		return err
	}
	newPath, err = normalize(newPath)
	if err != nil {
		return err
	}
	if oldPath == "." || newPath == "." {
		return errors.New("powerlossoracle: cannot rename root")
	}
	if _, ok := m.volatileDirs[cleanInternal(pathpkg.Dir(newPath))]; !ok {
		return fmt.Errorf("powerlossoracle: rename destination has missing parent %q", newPath)
	}
	if identity, ok := m.volatileDirs[oldPath]; ok {
		return m.renameDirectory(oldPath, newPath, identity)
	}
	if identity, ok := m.overlayDetachedDirs[oldPath]; ok {
		return m.renameDirectory(oldPath, newPath, identity)
	}
	id, ok := m.volatile[oldPath]
	if !ok {
		id, ok = m.overlayDetached[oldPath]
		if !ok {
			return fmt.Errorf("powerlossoracle: rename missing file %q", oldPath)
		}
	}
	m.ensureVolatileParents(newPath)
	delete(m.volatile, oldPath)
	delete(m.overlayDetached, oldPath)
	m.volatile[newPath] = id
	m.trace = append(m.trace, "rename:"+oldPath+"->"+newPath)
	return nil
}

// Unlink changes only the volatile namespace.
func (m *Model) Unlink(path string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.unlinkLocked(path)
}

func (m *Model) unlinkLocked(path string) error {
	var err error
	path, err = normalize(path)
	if err != nil {
		return err
	}
	if _, ok := m.volatile[path]; ok {
		delete(m.volatile, path)
		delete(m.overlayDetached, path)
		m.trace = append(m.trace, "unlink:"+path)
		return nil
	}
	if _, ok := m.overlayDetached[path]; ok {
		delete(m.overlayDetached, path)
		m.trace = append(m.trace, "unlink-detached:"+path)
		return nil
	}
	if path == "." {
		return errors.New("powerlossoracle: cannot unlink root")
	}
	if _, ok := m.volatileDirs[path]; !ok {
		if _, detached := m.overlayDetachedDirs[path]; !detached {
			return fmt.Errorf("powerlossoracle: unlink missing file or directory %q", path)
		}
	}
	prefix := path + "/"
	for file := range m.volatile {
		if strings.HasPrefix(file, prefix) {
			delete(m.volatile, file)
		}
	}
	for dir := range m.volatileDirs {
		if dir == path || strings.HasPrefix(dir, prefix) {
			delete(m.volatileDirs, dir)
		}
	}
	for file := range m.overlayDetached {
		if strings.HasPrefix(file, prefix) {
			delete(m.overlayDetached, file)
		}
	}
	for dir := range m.overlayDetachedDirs {
		if dir == path || strings.HasPrefix(dir, prefix) {
			delete(m.overlayDetachedDirs, dir)
		}
	}
	m.trace = append(m.trace, "unlink-tree:"+path)
	return nil
}

// Flush is deliberately stability-neutral: it represents userspace/kernel
// visibility, not an fsync boundary.
func (m *Model) Flush(path string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var err error
	path, err = normalize(path)
	if err != nil {
		return err
	}
	if _, ok := m.volatile[path]; !ok {
		return fmt.Errorf("powerlossoracle: flush missing file %q", path)
	}
	m.trace = append(m.trace, "flush:"+path)
	return nil
}

// SyncFile promotes all process-visible bytes for one inode. It does not make a
// newly-created or renamed name stable; that requires SyncDir.
func (m *Model) SyncFile(path string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.syncFileLocked(path)
}

func (m *Model) syncFileLocked(path string) error {
	var err error
	path, err = normalize(path)
	if err != nil {
		return err
	}
	id, ok := m.volatile[path]
	if !ok {
		return fmt.Errorf("powerlossoracle: sync missing file %q", path)
	}
	m.inodes[id].stable = clone(m.inodes[id].volatile)
	m.syncedFiles[id] = struct{}{}
	m.trace = append(m.trace, "sync-file:"+path)
	return nil
}

// SyncDir promotes immediate child names and removals for one directory inode.
// Previously synced contents follow that inode across a rename; the rename's
// parent edge and every descendant's bytes remain separate durability barriers.
func (m *Model) SyncDir(dir string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.syncDirLocked(dir)
}

func (m *Model) syncDirLocked(dir string) error {
	var err error
	dir, err = normalize(dir)
	if err != nil {
		return err
	}
	identity, ok := m.volatileDirs[dir]
	if !ok {
		return fmt.Errorf("powerlossoracle: sync missing directory %q", dir)
	}
	entries := &directoryEntries{files: make(map[string]uint64), dirs: make(map[string]rootpublication.StableIdentity)}
	for path, id := range m.volatile {
		if cleanInternal(pathpkg.Dir(path)) == dir {
			entries.files[pathpkg.Base(path)] = id
		}
	}
	for child, childIdentity := range m.volatileDirs {
		if child != "." && cleanInternal(pathpkg.Dir(child)) == dir {
			entries.dirs[pathpkg.Base(child)] = physicalStableIdentity(childIdentity)
		}
	}
	m.durableDirs[physicalStableIdentity(identity)] = entries
	m.syncedDirs[physicalStableIdentity(identity)] = struct{}{}
	if err := m.rebuildStableNamespace(); err != nil {
		return err
	}
	m.trace = append(m.trace, "sync-dir:"+dir)
	return nil
}

// captureDirectoryEntries imports Capture's already-stable namespace once.
func (m *Model) captureDirectoryEntries() error {
	m.stableRoot = physicalStableIdentity(m.stableDirs["."])
	m.durableDirs = make(map[rootpublication.StableIdentity]*directoryEntries, len(m.stableDirs))
	for _, identity := range m.stableDirs {
		m.durableDirs[physicalStableIdentity(identity)] = &directoryEntries{files: make(map[string]uint64), dirs: make(map[string]rootpublication.StableIdentity)}
	}
	for path, id := range m.stable {
		parent := physicalStableIdentity(m.stableDirs[cleanInternal(pathpkg.Dir(path))])
		m.durableDirs[parent].files[pathpkg.Base(path)] = id
	}
	for path, identity := range m.stableDirs {
		if path != "." {
			parent := physicalStableIdentity(m.stableDirs[cleanInternal(pathpkg.Dir(path))])
			m.durableDirs[parent].dirs[pathpkg.Base(path)] = physicalStableIdentity(identity)
		}
	}
	return m.rebuildStableNamespace()
}

// rebuildStableNamespace projects durable directory entries from the root.
// Unsynced/unreachable directory objects retain their contents, but no pathname
// reaches them until every ancestor edge is durable. Cross-parent selective
// sync can temporarily expose two names for one inode, as for file rename.
func (m *Model) rebuildStableNamespace() error {
	files := make(map[string]uint64)
	dirs := make(map[string]rootpublication.StableIdentity)
	ancestors := make(map[rootpublication.StableIdentity]bool)
	var visit func(string, rootpublication.StableIdentity) error
	visit = func(path string, identity rootpublication.StableIdentity) error {
		identity = physicalStableIdentity(identity)
		// Reject a cyclic namespace instead of silently dropping a durable edge
		// or pretending to model filesystem-specific rename journaling.
		if ancestors[identity] {
			return fmt.Errorf("powerlossoracle: cyclic durable directory namespace at %q", path)
		}
		dirs[path] = identity
		entries := m.durableDirs[identity]
		if entries == nil {
			return nil
		}
		ancestors[identity] = true
		for name, id := range entries.files {
			files[cleanInternal(pathpkg.Join(path, name))] = id
		}
		for name, child := range entries.dirs {
			if err := visit(cleanInternal(pathpkg.Join(path, name)), child); err != nil {
				return err
			}
		}
		delete(ancestors, identity)
		return nil
	}
	if err := visit(".", m.stableRoot); err != nil {
		return err
	}
	m.stable, m.stableDirs = files, dirs
	return nil
}

// Crash discards every volatile byte and namespace mutation.
func (m *Model) Crash() {
	m.mu.Lock()
	defer m.mu.Unlock()
	reachableDirs, reachableFiles := reachableNamespace(m.stableDirs, m.stable)
	m.stableDirs = reachableDirs
	m.stable = reachableFiles
	m.volatile = make(map[string]uint64, len(reachableFiles))
	for path, id := range reachableFiles {
		m.volatile[path] = id
		m.inodes[id].volatile = clone(m.inodes[id].stable)
	}
	m.volatileDirs = make(map[string]rootpublication.StableIdentity, len(reachableDirs))
	m.overlayDetached = make(map[string]uint64)
	m.overlayDetachedDirs = make(map[string]rootpublication.StableIdentity)
	// Power loss discards unreachable directory objects as well as volatile
	// names. Keep one shared object for every surviving directory identity.
	surviving := make(map[rootpublication.StableIdentity]*directoryEntries)
	for _, identity := range reachableDirs {
		identity = physicalStableIdentity(identity)
		if entries, ok := m.durableDirs[identity]; ok {
			surviving[identity] = entries
		}
	}
	m.durableDirs = surviving
	for dir, identity := range reachableDirs {
		m.volatileDirs[dir] = identity
	}
	m.trace = append(m.trace, "crash")
}

// MaterializeStable writes only stable bytes reachable through stable names.
// The result never contains process-volatile bytes.
func (m *Model) MaterializeStable(root string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.materialize(root, m.stableDirs, m.stable, func(node *inode) []byte { return node.stable }, "stable")
}

// MaterializeVolatile writes the process-visible namespace and bytes at the
// modeled cut. It is evidence of the dirty pre-crash image and must never be
// used as the recovery input.
func (m *Model) MaterializeVolatile(root string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.materialize(root, m.volatileDirs, m.volatile, func(node *inode) []byte { return node.volatile }, "volatile")
}

func (m *Model) materialize(root string, dirs map[string]rootpublication.StableIdentity, files map[string]uint64, bytesFor func(*inode) []byte, label string) error {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return err
	}
	if label == "stable" {
		dirs, files = reachableNamespace(dirs, files)
	}
	dirPaths := keys(dirs)
	sort.Slice(dirPaths, func(i, j int) bool {
		di, dj := strings.Count(dirPaths[i], "/"), strings.Count(dirPaths[j], "/")
		if di == dj {
			return dirPaths[i] < dirPaths[j]
		}
		return di < dj
	})
	for _, dir := range dirPaths {
		if dir == "." {
			continue
		}
		parent := cleanInternal(pathpkg.Dir(dir))
		if _, ok := dirs[parent]; !ok {
			return fmt.Errorf("powerlossoracle: %s directory %q has missing parent %q", label, dir, parent)
		}
		if err := os.Mkdir(filepath.Join(root, filepath.FromSlash(dir)), 0o755); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
	}
	paths := make([]string, 0, len(files))
	for path := range files {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	for _, path := range paths {
		parent := cleanInternal(pathpkg.Dir(path))
		if _, ok := dirs[parent]; !ok {
			return fmt.Errorf("powerlossoracle: %s file %q has missing parent %q", label, path, parent)
		}
		node := m.inodes[files[path]]
		if node == nil {
			return fmt.Errorf("powerlossoracle: %s file %q references missing inode", label, path)
		}
		if err := os.WriteFile(filepath.Join(root, filepath.FromSlash(path)), bytesFor(node), 0o644); err != nil {
			return err
		}
	}
	return nil
}

// InstallStableIdentityOverrides installs the model's original physical
// identities for a materialized stable image. A real power loss preserves
// those identities; recreating the same stable bytes in a temporary directory
// does not. Callers must release the returned scope after closing the image.
func (m *Model) InstallStableIdentityOverrides(root string) (func(), error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	reachableDirs, reachableFiles := reachableNamespace(m.stableDirs, m.stable)
	overrides := make(map[string]rootpublication.StableIdentity, len(reachableFiles)+len(reachableDirs))
	for dir, identity := range reachableDirs {
		if validStableIdentity(identity) {
			overrides[filepath.Join(root, filepath.FromSlash(dir))] = physicalStableIdentity(identity)
		}
	}
	for path, id := range reachableFiles {
		identity := m.inodes[id].stableIdentity
		if validStableIdentity(identity) {
			overrides[filepath.Join(root, filepath.FromSlash(path))] = physicalStableIdentity(identity)
		}
	}
	return rootpublication.InstallStableIdentityOverridesForTesting(overrides)
}

// StablePaths returns stable regular-file paths in deterministic order.
func (m *Model) StablePaths() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, reachableFiles := reachableNamespace(m.stableDirs, m.stable)
	paths := make([]string, 0, len(reachableFiles))
	for path := range reachableFiles {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	return paths
}

// VolatilePaths returns process-visible regular-file paths in deterministic order.
func (m *Model) VolatilePaths() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	paths := make([]string, 0, len(m.volatile))
	for path := range m.volatile {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	return paths
}

// reachableNamespace projects per-directory durable contents onto the names
// reachable from the materialized root. A child directory can be synced before
// its own parent entry; its durable contents become reachable only if a later
// ancestor sync persists the chain.
func reachableNamespace(dirs map[string]rootpublication.StableIdentity, files map[string]uint64) (map[string]rootpublication.StableIdentity, map[string]uint64) {
	reachableDirs := make(map[string]rootpublication.StableIdentity, len(dirs))
	if identity, ok := dirs["."]; ok {
		reachableDirs["."] = identity
	}
	dirPaths := keys(dirs)
	sort.Slice(dirPaths, func(i, j int) bool {
		di, dj := strings.Count(dirPaths[i], "/"), strings.Count(dirPaths[j], "/")
		if di == dj {
			return dirPaths[i] < dirPaths[j]
		}
		return di < dj
	})
	for _, dir := range dirPaths {
		if dir == "." {
			continue
		}
		if _, ok := reachableDirs[cleanInternal(pathpkg.Dir(dir))]; ok {
			reachableDirs[dir] = dirs[dir]
		}
	}
	reachableFiles := make(map[string]uint64, len(files))
	for path, id := range files {
		if _, ok := reachableDirs[cleanInternal(pathpkg.Dir(path))]; ok {
			reachableFiles[path] = id
		}
	}
	return reachableDirs, reachableFiles
}

func stableDirReachable(dirs map[string]rootpublication.StableIdentity, dir string) bool {
	for {
		if _, ok := dirs[dir]; !ok {
			return false
		}
		if dir == "." {
			return true
		}
		dir = cleanInternal(pathpkg.Dir(dir))
	}
}

// Trace returns the deterministic operation trace used in failure diagnostics.
func (m *Model) Trace() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.trace...)
}

// BeginReplayWindow records a stable address boundary without discarding the
// persistence trace that precedes it. Tests with asynchronous setup can use a
// window-relative cut occurrence while retained evidence still shows every
// resource and namespace event that made the setup durable.
func (m *Model) BeginReplayWindow(variantID string) error {
	if m == nil {
		return errorsf("begin replay window on nil model")
	}
	if strings.TrimSpace(variantID) == "" || strings.ContainsAny(variantID, "\r\n") {
		return errorsf("invalid replay window variant %q", variantID)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.trace = append(m.trace, replayWindowMarker(variantID))
	return nil
}

func replayWindowMarker(variantID string) string {
	return "replay-window:" + variantID
}

// UseObservedTrace binds an adversarial selective-writeback model to the
// operation trace captured from the corresponding real production cut. It
// intentionally changes no namespace or byte state: callers first derive the
// selective stable/dirty image from an older baseline, then attach the trace
// from the independently observed cut that produced those dirty bytes.
func (m *Model) UseObservedTrace(observed *Model) error {
	if m == nil || observed == nil {
		return errorsf("cannot bind an observed trace from a nil model")
	}
	trace := observed.Trace()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.trace = append(m.trace[:0], trace...)
	return nil
}

// StableFingerprint identifies the exact stable namespace, inode identities,
// and bytes at a cut without materializing them.
func (m *Model) StableFingerprint() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	h := sha256.New()
	reachableDirs, reachableFiles := reachableNamespace(m.stableDirs, m.stable)
	dirs := keys(reachableDirs)
	sort.Strings(dirs)
	for _, dir := range dirs {
		identity := physicalStableIdentity(reachableDirs[dir])
		_, _ = fmt.Fprintf(h, "d:%s:%s:%d:%x\x00", dir, identity.Platform, identity.VolumeID, identity.ObjectID)
	}
	paths := keys(reachableFiles)
	sort.Strings(paths)
	for _, path := range paths {
		id := reachableFiles[path]
		_, _ = fmt.Fprintf(h, "f:%s:%d:", path, id)
		_, _ = h.Write(m.inodes[id].stable)
		_, _ = h.Write([]byte{0})
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

func (m *Model) ensureVolatileParents(path string) {
	for dir := cleanInternal(pathpkg.Dir(path)); ; dir = cleanInternal(pathpkg.Dir(dir)) {
		if _, exists := m.volatileDirs[dir]; !exists {
			m.nextDirID++
			m.volatileDirs[dir] = syntheticDirectoryIdentity(m.nextDirID)
		}
		if dir == "." {
			return
		}
	}
}

// directoryIdentity imports an observation, never a durability boundary. On
// platforms without native IDs, SameFile distinguishes live host objects while
// synthetic IDs preserve the model's directory-inode graph through rename.
func (m *Model) directoryIdentity(info fs.FileInfo, identity rootpublication.StableIdentity) rootpublication.StableIdentity {
	identity = physicalStableIdentity(identity)
	if !validStableIdentity(identity) {
		find := func(names map[string]rootpublication.StableIdentity) rootpublication.StableIdentity {
			for _, candidate := range names {
				if observed := m.directoryObservations[candidate]; observed != nil && os.SameFile(observed, info) {
					return candidate
				}
			}
			return rootpublication.StableIdentity{}
		}
		identity = find(m.volatileDirs)
		if !validStableIdentity(identity) {
			identity = find(m.overlayDetachedDirs)
		}
		if !validStableIdentity(identity) {
			m.nextDirID++
			identity = syntheticDirectoryIdentity(m.nextDirID)
		}
	}
	m.directoryObservations[identity] = info
	return identity
}

func syntheticDirectoryIdentity(id uint64) rootpublication.StableIdentity {
	var objectID [16]byte
	binary.BigEndian.PutUint64(objectID[8:], id)
	return rootpublication.StableIdentity{Platform: "powerlossoracle", ObjectID: objectID}
}

func (m *Model) capturePathSnapshot(path string) (fs.FileInfo, []byte, rootpublication.StableIdentity, error) {
	return capturePathSnapshotWithIdentity(path, m.identityFromFile)
}

func capturePathSnapshot(path string) (fs.FileInfo, []byte, rootpublication.StableIdentity, error) {
	return capturePathSnapshotWithIdentity(path, captureStableIdentityFromFile)
}

func capturePathSnapshotWithIdentity(path string, identityFromFile func(*os.File) (rootpublication.StableIdentity, error)) (fs.FileInfo, []byte, rootpublication.StableIdentity, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, nil, rootpublication.StableIdentity{}, err
	}
	defer file.Close()
	return captureOpenFileSnapshotWithIdentity(file, identityFromFile)
}

func captureRegularPathSnapshot(path string) ([]byte, rootpublication.StableIdentity, error) {
	return captureRegularPathSnapshotWithIdentity(path, captureStableIdentityFromFile)
}

func (m *Model) captureRegularPathSnapshot(path string) ([]byte, rootpublication.StableIdentity, error) {
	return captureRegularPathSnapshotWithIdentity(path, m.identityFromFile)
}

func captureRegularPathSnapshotWithIdentity(path string, identityFromFile func(*os.File) (rootpublication.StableIdentity, error)) ([]byte, rootpublication.StableIdentity, error) {
	info, data, identity, err := capturePathSnapshotWithIdentity(path, identityFromFile)
	if err != nil {
		return nil, rootpublication.StableIdentity{}, err
	}
	if !info.Mode().IsRegular() {
		return nil, rootpublication.StableIdentity{}, fmt.Errorf("powerlossoracle: regular file %q rebound to %s", path, info.Mode())
	}
	return data, identity, nil
}

func captureOpenFileSnapshot(file *os.File) (fs.FileInfo, []byte, rootpublication.StableIdentity, error) {
	return captureOpenFileSnapshotWithIdentity(file, captureStableIdentityFromFile)
}

func captureOpenFileSnapshotWithIdentity(file *os.File, identityFromFile func(*os.File) (rootpublication.StableIdentity, error)) (fs.FileInfo, []byte, rootpublication.StableIdentity, error) {
	if file == nil {
		return nil, nil, rootpublication.StableIdentity{}, os.ErrInvalid
	}
	info, err := file.Stat()
	if err != nil {
		return nil, nil, rootpublication.StableIdentity{}, err
	}
	identity, err := identityFromFile(file)
	if err != nil {
		return nil, nil, rootpublication.StableIdentity{}, err
	}
	if info.IsDir() {
		return info, nil, identity, nil
	}
	if !info.Mode().IsRegular() {
		return nil, nil, rootpublication.StableIdentity{}, fmt.Errorf("powerlossoracle: path %q is unsupported type %s", file.Name(), info.Mode())
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, nil, rootpublication.StableIdentity{}, err
	}
	data, err := io.ReadAll(file)
	if err != nil {
		return nil, nil, rootpublication.StableIdentity{}, err
	}
	return info, data, identity, nil
}

func captureStableIdentityFromFile(file *os.File) (rootpublication.StableIdentity, error) {
	identity, err := rootpublication.StableIdentityFromFile(file)
	if errors.Is(err, rootpublication.ErrStableIdentityUnsupported) {
		return rootpublication.StableIdentity{}, nil
	}
	if err != nil {
		return rootpublication.StableIdentity{}, err
	}
	return physicalStableIdentity(identity), nil
}

func validStableIdentity(identity rootpublication.StableIdentity) bool {
	return identity.Platform != "" && identity.ObjectID != [16]byte{}
}

func physicalStableIdentity(identity rootpublication.StableIdentity) rootpublication.StableIdentity {
	identity.Generation = 0
	return identity
}

func normalize(name string) (string, error) {
	// Model paths are logical root-relative names, not host filesystem paths.
	// Canonicalizing both separator spellings here keeps traces, fingerprints,
	// and path lists identical on every platform. It also prevents a Windows
	// rooted path (for example `\\absolute`) from reaching parent traversal.
	logical := strings.ReplaceAll(name, "\\", "/")
	if logical == "" || strings.HasPrefix(logical, "/") || hasWindowsVolume(logical) {
		return "", fmt.Errorf("powerlossoracle: path must be relative: %q", name)
	}
	cleaned := pathpkg.Clean(logical)
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("powerlossoracle: path escapes root: %q", name)
	}
	return cleaned, nil
}

func cleanInternal(name string) string {
	name = pathpkg.Clean(name)
	if name == "" {
		return "."
	}
	return name
}

func hasWindowsVolume(name string) bool {
	return len(name) >= 2 && ((name[0] >= 'A' && name[0] <= 'Z') || (name[0] >= 'a' && name[0] <= 'z')) && name[1] == ':'
}

func clone(in []byte) []byte { return append([]byte(nil), in...) }

func keys[T any](m map[string]T) []string {
	out := make([]string, 0, len(m))
	for key := range m {
		out = append(out, key)
	}
	return out
}
