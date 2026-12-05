package valuelog

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/retainedalloc"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/stableio"
	"github.com/snissn/gomap/TreeDB/page"
)

var newValueLogStableNamespaceToken = rootpublication.NewStableNamespaceToken
var newValueLogStableNamespaceCreationProof = rootpublication.NewStableNamespaceCreationProof
var bindValueLogStableNamespaceCreationProof = func(proof *rootpublication.StableNamespaceCreationProof, parent *os.File, parentGeneration uint64, name, diagnosticPath string) (*rootpublication.StableNamespaceToken, error) {
	return proof.Bind(parent, parentGeneration, name, diagnosticPath)
}

// Keep retained-current and pending-successor binding as separate seams so
// failure tests can target either ownership phase without perturbing the other.
var bindRetainedValueLogStableNamespaceCreationProof = func(proof *rootpublication.StableNamespaceCreationProof, parent *os.File, parentGeneration uint64, name, diagnosticPath string) (*rootpublication.StableNamespaceToken, error) {
	return proof.Bind(parent, parentGeneration, name, diagnosticPath)
}
var openStableValueLogParent = rootpublication.OpenStableParent

type pendingValueLogSuccessor struct {
	writerFileReserve    uint64
	parentOwned          bool
	parentCloseAttempted bool
	cleanupAttempted     bool
	fileMetadataCharge   uint64
	parentMetadataCharge uint64
	parent               *os.File
	file                 *os.File
	path                 string
	fileID               uint32
	active               StableResourceRegistration
	stableIdentity       rootpublication.StableIdentity
	stableObserved       bool
	observerEmitted      bool
	creationProof        *rootpublication.StableNamespaceCreationProof
	failStop             bool
	metadata             *retainedalloc.Owner
	metadataCharge       uint64
	cleanup              *rootpublication.OriginalCleanupCustody
	failure              stableSuccessorCleanupError
}
type stableSuccessorCleanupError struct {
	causes [4]error
	count  int
}

func (e *stableSuccessorCleanupError) add(err error) {
	if err != nil && e.count < len(e.causes) {
		e.causes[e.count] = err
		e.count++
	}
}
func (e *stableSuccessorCleanupError) Error() string {
	return "value-log pending successor cleanup failed"
}
func (e *stableSuccessorCleanupError) Is(target error) bool {
	for i := 0; i < e.count; i++ {
		if errors.Is(e.causes[i], target) {
			return true
		}
	}
	return false
}

// This is the existing pending successor owner, admitted before opening its
// private file. A failed physical close stays at the original identity registry.
func newPendingStableSuccessor(parent *os.File, path string, fileID uint32, active StableResourceRegistration, producerOwner ...*retainedalloc.Owner) (*pendingValueLogSuccessor, error) {
	owner := active.MetadataOwner
	if owner == nil && len(producerOwner) != 0 && producerOwner[0] != nil {
		owner = producerOwner[0]
	}
	fileCharge, err := rootpublication.StableFileMetadataCharge(uint64(len(path)))
	if err != nil {
		return nil, err
	}
	if owner == nil {
		return &pendingValueLogSuccessor{parent: parent, path: path, fileID: fileID, fileMetadataCharge: fileCharge, active: cloneStableResourceRegistration(active)}, nil
	}
	charge := retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(pendingValueLogSuccessor{}))) + retainedalloc.AllocationCharge(uint64(len(path)))
	for _, v := range []string{string(active.Kind), active.LogicalLane, active.DiagnosticPath, string(active.Reachability), active.OldName, active.NewName} {
		charge += retainedalloc.AllocationCharge(uint64(len(v)))
	}
	charge += retainedalloc.AllocationCharge(uint64(len(active.ExternalRIDs)) * 8)
	charge += fileCharge
	if err = owner.AddPending(charge); err != nil {
		return nil, err
	}
	var cleanup *rootpublication.OriginalCleanupCustody
	if active.PinRegistry != nil {
		cleanup, err = rootpublication.NewOriginalCleanupCustody(active.PinRegistry, owner)
	}
	if err != nil {
		owner.RemovePending(charge)
		return nil, err
	}
	active.Kind = rootpublication.ResourceKind(strings.Clone(string(active.Kind)))
	active.Reachability = rootpublication.ReachabilityField(strings.Clone(string(active.Reachability)))
	active.LogicalLane, active.DiagnosticPath = strings.Clone(active.LogicalLane), strings.Clone(active.DiagnosticPath)
	active.OldName, active.NewName = strings.Clone(active.OldName), strings.Clone(active.NewName)
	active.ExternalRIDs = append([]uint64(nil), active.ExternalRIDs...)
	return &pendingValueLogSuccessor{parent: parent, path: strings.Clone(path), fileID: fileID, active: active, metadata: owner, metadataCharge: charge, fileMetadataCharge: fileCharge, cleanup: cleanup}, nil
}
func releaseStableCreationProof(proof *rootpublication.StableNamespaceCreationProof, custody *rootpublication.OriginalCleanupCustody) error {
	e := proof.ReleaseWithError()
	custody.Complete(proof, e)
	return e
}
func (pending *pendingValueLogSuccessor) disposeMetadata() {
	if pending.metadata == nil {
		return
	}
	if pending.failure.count != 0 {
		pending.cleanup.Complete(pending, &pending.failure)
		return
	}
	owner, charge, cleanup := pending.metadata, pending.metadataCharge, pending.cleanup
	pending.parent, pending.file, pending.creationProof, pending.metadata, pending.cleanup = nil, nil, nil, nil, nil
	pending.path = ""
	pending.active = StableResourceRegistration{}
	pending.metadataCharge = 0
	cleanup.Complete(nil, nil)
	owner.RemovePending(charge)
}

func (w *Writer) newStableCreationProof(parent, child *os.File, path string, metadata ...*retainedalloc.Owner) (*rootpublication.StableNamespaceCreationProof, error) {
	resource := segmentNamespaceResource(path)
	dir := filepath.Dir(path)
	if err := durabilitycut.EmitPath(durabilitycut.BeforeNewFileDirectorySync, resource, "", dir); err != nil {
		return nil, err
	}
	started := time.Now()
	var proof *rootpublication.StableNamespaceCreationProof
	var err error
	if len(metadata) != 0 && metadata[0] != nil {
		proof, err = rootpublication.NewOwnedStableNamespaceCreationProof(parent, child, filepath.Base(path), metadata[0])
	} else {
		proof, err = newValueLogStableNamespaceCreationProof(parent, child, filepath.Base(path))
	}
	w.directorySyncCalls.Add(1)
	if ns := time.Since(started).Nanoseconds(); ns > 0 {
		w.directorySyncNs.Add(uint64(ns))
	}
	if err != nil {
		w.directorySyncErrors.Add(1)
		return nil, err
	}
	return proof, durabilitycut.EmitPath(durabilitycut.AfterNewFileDirectorySync, resource, "", dir)
}

func (w *Writer) prepareStableCreationProof(parent, child *os.File, path string, created, syncDirectory, retainProof bool) (*rootpublication.StableNamespaceCreationProof, bool, bool, error) {
	if created && retainProof && syncDirectory {
		if rootpublication.StableRelativeNamespaceSupported() {
			proof, err := w.newStableCreationProof(parent, child, path, w.metadata)
			return proof, false, false, err
		}
		if err := syncNewFileDirectory(w, path); err != nil {
			return nil, true, false, err
		}
		return nil, true, false, nil
	}
	if created && retainProof && !syncDirectory {
		return nil, false, true, nil
	}
	if syncDirectory {
		return nil, false, false, syncNewFileDirectory(w, path)
	}
	return nil, false, false, nil
}

func cloneStableResourceRegistration(registration StableResourceRegistration) StableResourceRegistration {
	registration.ExternalRIDs = append([]uint64(nil), registration.ExternalRIDs...)
	return registration
}

func sameStableResourceRegistration(left, right StableResourceRegistration) bool {
	return left.MetadataOwner == right.MetadataOwner && left.Kind == right.Kind && left.LogicalLane == right.LogicalLane &&
		left.Generation == right.Generation && left.DiagnosticPath == right.DiagnosticPath &&
		left.Reachability == right.Reachability && left.Digest == right.Digest &&
		left.ParentGeneration == right.ParentGeneration && left.NamespaceOperation == right.NamespaceOperation &&
		left.OldName == right.OldName && left.NewName == right.NewName &&
		left.NamespaceParent == right.NamespaceParent && left.PinRegistry == right.PinRegistry &&
		slices.Equal(left.ExternalRIDs, right.ExternalRIDs)
}

func normalizeStableValueLogActiveRegistration(parent *os.File, path string, active StableResourceRegistration) (StableResourceRegistration, error) {
	if active.NamespaceParent != nil && active.NamespaceParent != parent {
		return StableResourceRegistration{}, fmt.Errorf("%w: valuelog active parent differs from retained writer parent", rootpublication.ErrResourceConflict)
	}
	active.NamespaceParent = parent
	name := filepath.Base(path)
	if active.NewName != "" && active.NewName != name {
		return StableResourceRegistration{}, fmt.Errorf("%w: valuelog active namespace name %q differs from %q", rootpublication.ErrResourceConflict, active.NewName, name)
	}
	active.NewName = name
	return active, nil
}

func observeStableWriterFile(file *os.File, registry *rootpublication.IdentityPinRegistry) (rootpublication.StableIdentity, error) {
	if registry == nil {
		return rootpublication.StableIdentity{}, nil
	}
	identity, err := rootpublication.StableIdentityFromFile(file)
	if err != nil {
		return rootpublication.StableIdentity{}, err
	}
	if err := registry.Observe(identity); err != nil {
		return rootpublication.StableIdentity{}, err
	}
	return identity, nil
}

func (w *Writer) observeStableResourceFile(file *os.File, registry *rootpublication.IdentityPinRegistry) error {
	if w == nil || registry == nil {
		return nil
	}
	identity, err := observeStableWriterFile(file, registry)
	if err != nil {
		return err
	}
	w.stableResourcePins = registry
	w.stableResourceIdentity = identity
	w.stableResourceObserved = true
	return nil
}

func (w *Writer) releaseStableResourceObservation() error {
	if w == nil || !w.stableResourceObserved || w.stableResourcePins == nil {
		return nil
	}
	err := w.stableResourcePins.Unobserve(w.stableResourceIdentity)
	if err == nil {
		w.stableResourceIdentity = rootpublication.StableIdentity{}
		w.stableResourceObserved = false
	}
	return err
}

func (w *Writer) bindStableResourcePinRegistry(registration *StableResourceRegistration) error {
	if w == nil || registration == nil {
		return nil
	}
	if registration.PinRegistry != nil {
		if w.stableResourcePins == nil || !w.stableResourceObserved {
			return fmt.Errorf("%w: writer registry must be installed before the file becomes deletable", rootpublication.ErrUnresolvedResource)
		}
		if registration.PinRegistry != w.stableResourcePins {
			return fmt.Errorf("%w: writer stable identity registry differs from registration", rootpublication.ErrResourceConflict)
		}
		return nil
	}
	if w.stableResourcePins != nil {
		registration.PinRegistry = w.stableResourcePins
	}
	return nil
}

// SetStableResourcePinRegistry only accepts the registry already installed by
// the constructor. Installing a registry after the initial directory scan can
// resurrect an identity another manager already committed as deleted.
func (m *Manager) SetStableResourcePinRegistry(registry *rootpublication.IdentityPinRegistry) error {
	if m == nil || registry == nil {
		return errors.New("valuelog: nil stable resource pin registry")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stableResourcePins == nil {
		return fmt.Errorf("%w: stable resource pin registry must be installed at manager construction", rootpublication.ErrUnresolvedResource)
	}
	if m.stableResourcePins != registry {
		return errors.New("valuelog: stable resource pin registry already installed")
	}
	return nil
}

// StableResourcePinRegistry returns the deletion gate installed before this
// manager's files became eligible for removal.
func (m *Manager) StableResourcePinRegistry() *rootpublication.IdentityPinRegistry {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.stableResourcePins
}

// RegisteredStableIdentity returns the immutable identity stamped when this
// registered handle was opened. Holding its Set/File lease is required.
func (f *File) RegisteredStableIdentity() (rootpublication.StableIdentity, bool) {
	if f == nil {
		return rootpublication.StableIdentity{}, false
	}
	return f.stableIdentity, f.stableIdentity != (rootpublication.StableIdentity{})
}

// StableSegmentIdentity returns the immutable physical identity captured when
// the manager opened fileID. Callers can carry it across an intentional evict
// and reject a pathname replacement before fallback cleanup.
func (m *Manager) StableSegmentIdentity(fileID uint32) (rootpublication.StableIdentity, bool) {
	if m == nil {
		return rootpublication.StableIdentity{}, false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	file := m.files[fileID]
	if file == nil || file.stableIdentity == (rootpublication.StableIdentity{}) {
		return rootpublication.StableIdentity{}, false
	}
	return file.stableIdentity, true
}

// StableResourceToken borrows the SAME manager-owned file under the membership
// lock. Namespace construction and physical cleanup run after unlocking.
func (m *Manager) StableResourceToken(fileID uint32, registration StableResourceRegistration) (token *rootpublication.StableResourceToken, err error) {
	file, registry, err := m.borrowOriginalStableFile(fileID)
	if err != nil {
		return nil, err
	}
	defer func() {
		err = errors.Join(err, m.releaseOriginalFileBorrow(file))
		if err != nil && token != nil {
			err = errors.Join(err, token.ReleaseWithError())
			token = nil
		}
	}()
	registration.PinRegistry = registry
	return stableResourceTokenFromOriginal(file, fileID, registration)
}
func stableResourceTokenFromOriginal(file *File, fileID uint32, registration StableResourceRegistration) (token *rootpublication.StableResourceToken, err error) {
	namespace, err := stableValueLogNamespaceToken(file.File, registration)
	if err != nil {
		return nil, err
	}
	defer func() {
		err = errors.Join(err, namespace.ReleaseWithError())
		if err != nil && token != nil {
			err = errors.Join(err, token.ReleaseWithError())
			token = nil
		}
	}()
	return stableValueLogResourceToken(file.File, fileID, registration, namespace, false)
}

func (m *Manager) borrowOriginalStableFile(fileID uint32) (*File, *rootpublication.IdentityPinRegistry, error) {
	if m == nil {
		return nil, nil, errors.New("valuelog: nil manager")
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	file := m.files[fileID]
	if file == nil || file.File == nil {
		return nil, nil, &fileNotFoundError{id: fileID}
	}
	if m.closing || file.closed.Load() {
		return nil, nil, os.ErrClosed
	}
	if m.stableResourcePins == nil || !file.stableObserved {
		return nil, nil, fmt.Errorf("%w: manager segment has no stable identity observer", rootpublication.ErrUnresolvedResource)
	}
	file.RefCount.Add(1)
	return file, m.stableResourcePins, nil
}

// StableExternalRIDSegment describes the exact value-log child required by an
// active command-WAL V2 external-RID fence. Pointers are positionally aligned
// with RIDs and are validated through the manager-owned open handle before the
// child is pinned. This producer-side closure is intentionally separate from
// the still-dormant typed CommandEnvelope.ExternalRefs section.
type StableExternalRIDSegment struct {
	FileID   uint32
	RIDs     []uint64
	Pointers []page.ValuePtr
	Digest   [32]byte
}

// StableExternalRIDFence is the independently derived command-payload fence
// that a physical value-log closure must satisfy before V2 command-WAL append.
type StableExternalRIDFence struct {
	Count  uint32
	Digest [32]byte
}

// NewStableExternalRIDFence canonicalizes the command payload's complete RID
// set without accepting any physical segment assignment.
func NewStableExternalRIDFence(rids []uint64) (StableExternalRIDFence, error) {
	canonical, err := canonicalStableExternalRIDs(rids)
	if err != nil {
		return StableExternalRIDFence{}, err
	}
	if uint64(len(canonical)) > uint64(^uint32(0)) {
		return StableExternalRIDFence{}, fmt.Errorf("%w: external-RID fence exceeds uint32 count", rootpublication.ErrResourceConflict)
	}
	h := sha256.New()
	var encoded [8]byte
	for _, rid := range canonical {
		binary.LittleEndian.PutUint64(encoded[:], rid)
		_, _ = h.Write(encoded[:])
	}
	var fence StableExternalRIDFence
	fence.Count = uint32(len(canonical))
	copy(fence.Digest[:], h.Sum(nil))
	return fence, nil
}

func canonicalStableExternalRIDs(rids []uint64) ([]uint64, error) {
	canonical := append([]uint64(nil), rids...)
	for _, rid := range canonical {
		if rid == 0 {
			return nil, fmt.Errorf("%w: external-RID fence contains zero RID", rootpublication.ErrUnresolvedResource)
		}
	}
	sort.Slice(canonical, func(i, j int) bool { return canonical[i] < canonical[j] })
	unique := canonical[:0]
	for _, rid := range canonical {
		if len(unique) == 0 || unique[len(unique)-1] != rid {
			unique = append(unique, rid)
		}
	}
	if len(unique) == 0 {
		return nil, fmt.Errorf("%w: external-RID fence has no RIDs", rootpublication.ErrUnresolvedResource)
	}
	return unique, nil
}

// CaptureStableExternalRIDFence captures every manager-owned value-log child
// needed by the independently derived fence. The manager fixes the producer,
// reachability field, exact handles, and shared deletion gate; callers cannot
// omit a segment/RID, substitute paths, or provide identity overrides.
func (m *Manager) CaptureStableExternalRIDFence(fence StableExternalRIDFence, segments []StableExternalRIDSegment) (resources *rootpublication.StableResourceSet, err error) {
	if m == nil || fence.Count == 0 || len(segments) == 0 {
		return nil, fmt.Errorf("%w: external-RID fence has no value-log children", rootpublication.ErrUnresolvedResource)
	}
	ordered := append([]StableExternalRIDSegment(nil), segments...)
	for i := range ordered {
		ordered[i].RIDs = append([]uint64(nil), ordered[i].RIDs...)
		ordered[i].Pointers = append([]page.ValuePtr(nil), ordered[i].Pointers...)
		if ordered[i].FileID == 0 || len(ordered[i].RIDs) == 0 || len(ordered[i].Pointers) != len(ordered[i].RIDs) {
			return nil, fmt.Errorf("%w: external-RID child has empty file ID or mismatched RID/pointer set", rootpublication.ErrUnresolvedResource)
		}
	}
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].FileID < ordered[j].FileID })
	for i := 1; i < len(ordered); i++ {
		if ordered[i-1].FileID == ordered[i].FileID {
			return nil, fmt.Errorf("%w: duplicate external-RID value-log child %d", rootpublication.ErrResourceConflict, ordered[i].FileID)
		}
	}
	physicalRIDs := make([]uint64, 0)
	ridOwners := make(map[uint64]uint32)
	for _, child := range ordered {
		for _, rid := range child.RIDs {
			if owner, exists := ridOwners[rid]; exists && owner != child.FileID {
				return nil, fmt.Errorf("%w: external RID %d is assigned to value-log children %d and %d", rootpublication.ErrResourceConflict, rid, owner, child.FileID)
			}
			ridOwners[rid] = child.FileID
			physicalRIDs = append(physicalRIDs, rid)
		}
	}
	actualFence, err := NewStableExternalRIDFence(physicalRIDs)
	if err != nil {
		return nil, err
	}
	if actualFence != fence {
		return nil, fmt.Errorf("%w: external-RID physical closure count=%d digest=%x does not satisfy expected count=%d digest=%x", rootpublication.ErrUnresolvedResource, actualFence.Count, actualFence.Digest, fence.Count, fence.Digest)
	}

	files := make([]*File, len(ordered))
	defer func() {
		for i := range files {
			if files[i] != nil {
				err = errors.Join(err, m.releaseOriginalFileBorrow(files[i]))
				files[i] = nil
			}
		}
		if err != nil && resources != nil {
			err = errors.Join(err, resources.ReleaseWithError())
			resources = nil
		}
	}()
	var registry *rootpublication.IdentityPinRegistry
	for i, child := range ordered {
		file, capturedRegistry, captureErr := m.borrowOriginalStableFile(child.FileID)
		if captureErr != nil {
			return nil, fmt.Errorf("external-RID value-log child %d: %w", child.FileID, captureErr)
		}
		files[i], registry = file, capturedRegistry
	}
	for i, child := range ordered {
		if err := validateStableExternalRIDMembership(files[i], child); err != nil {
			return nil, err
		}
	}

	m.mu.RLock()
	for i, child := range ordered {
		if m.files[child.FileID] != files[i] || m.closing {
			m.mu.RUnlock()
			return nil, fmt.Errorf("%w: external-RID value-log child %d changed during membership validation", rootpublication.ErrResourceConflict, child.FileID)
		}
	}
	m.mu.RUnlock()
	builder := rootpublication.NewStableResourceSetBuilder(rootpublication.ReachabilityCommandWALExternalRIDFence)
	defer func() { err = errors.Join(err, builder.AbandonWithError()) }()
	for i, child := range ordered {
		token, err := stableResourceTokenFromOriginal(files[i], child.FileID, StableResourceRegistration{
			PinRegistry: registry,
			Kind:        rootpublication.ResourceCommandWALExternalRID, LogicalLane: "command-wal-v2/external-rid",
			Generation:     uint64(child.FileID),
			DiagnosticPath: filepath.Join(filepath.Base(m.dir), fmt.Sprintf("%06d.vlog", child.FileID)),
			Reachability:   rootpublication.ReachabilityCommandWALExternalRIDFence,
			ExternalRIDs:   child.RIDs, Digest: child.Digest,
		})
		if err != nil {
			return nil, fmt.Errorf("external-RID value-log child %d: %w", child.FileID, err)
		}
		if err := builder.Add(token); err != nil {
			return nil, errors.Join(err, token.ReleaseWithError())
		}
	}
	resources, err = builder.Freeze()
	if err != nil {
		return nil, err
	}
	return resources, nil
}

func validateStableExternalRIDMembership(file *File, child StableExternalRIDSegment) error {
	for i, rid := range child.RIDs {
		ptr := child.Pointers[i]
		if ptr.FileID != child.FileID {
			return fmt.Errorf("%w: external RID %d pointer names value-log child %d, want %d", rootpublication.ErrResourceConflict, rid, ptr.FileID, child.FileID)
		}
		actualRID, err := file.ReadRIDUnverified(ptr)
		if err != nil {
			return fmt.Errorf("%w: validate external RID %d in value-log child %d: %v", rootpublication.ErrUnresolvedResource, rid, child.FileID, err)
		}
		if actualRID != rid {
			return fmt.Errorf("%w: external RID %d does not belong to value-log child %d at supplied pointer (found %d)", rootpublication.ErrResourceConflict, rid, child.FileID, actualRID)
		}
	}
	return nil
}

// StableExistingPhysicalResourceToken captures an exact manager-owned segment
// for a producer outside the value-log domain. The returned token certifies or
// reuses the segment's exact durable namespace link, then adds the shared
// physical deletion pin and the caller's producer classification.
func (m *Manager) StableExistingPhysicalResourceToken(
	fileID uint32,
	spec rootpublication.StableResourceSpec,
	constructor func(rootpublication.StableResourceSpec) (*rootpublication.StableResourceToken, error),
) (token *rootpublication.StableResourceToken, err error) {
	if m == nil || constructor == nil {
		return nil, errors.New("valuelog: stable physical capture unavailable")
	}
	file, registry, err := m.borrowOriginalStableFile(fileID)
	if err != nil {
		return nil, err
	}
	spec.File, spec.PinRegistry = file.File, registry
	// This runs after namespace and temporary File cleanup. Never return a
	// private token alongside a cleanup error that would make callers lose it.
	defer func() {
		if err != nil && token != nil {
			err = errors.Join(err, token.ReleaseWithError())
			token = nil
		}
	}()
	defer func() { err = errors.Join(err, m.releaseOriginalFileBorrow(file)) }()
	if spec.Namespace == nil {
		var namespace *rootpublication.StableNamespaceToken
		metadata := spec.MetadataOwner
		if metadata == nil {
			// Generic callers share the SAME original registry producer. Namespace
			// capture never creates a replacement owner or bypasses admission.
			metadata = registry.MetadataOwner()
		}
		if spec.MetadataOwner == nil {
			namespace, err = rootpublication.CaptureKnownStableNamespaceWithMetadata(metadata, registry, filepath.Dir(file.Path), file.File, filepath.Base(file.Path), filepath.Dir(spec.DiagnosticPath))
		} else {
			namespace, err = rootpublication.CaptureStableNamespaceWithMetadata(metadata, registry, filepath.Dir(file.Path), file.File, filepath.Base(file.Path), filepath.Dir(spec.DiagnosticPath))
		}
		if err != nil {
			return nil, err
		}
		defer func() {
			if releaseErr := namespace.ReleaseWithError(); releaseErr != nil {
				err = errors.Join(err, releaseErr)
			}
		}()
		spec.Namespace = namespace
	}
	return constructor(spec)
}

// openRegisteredSegmentParent captures namespace authority before the child
// open. Unsupported identity platforms may open for reads, but have no proof
// authorizing retirement or registry observation.
func openRegisteredSegmentParent(path string) (*os.File, rootpublication.StableIdentity, error) {
	resolved, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil {
		return nil, rootpublication.StableIdentity{}, err
	}
	parent, err := openStableValueLogParent(resolved)
	if err != nil {
		return parent, rootpublication.StableIdentity{}, err
	}
	identity, err := rootpublication.StableIdentityFromFile(parent)
	if err != nil {
		return parent, rootpublication.StableIdentity{}, err
	}
	return parent, identity, nil
}

func validateRegisteredSegmentParent(path string, original *File, parent *os.File, identity rootpublication.StableIdentity) error {
	file := original.File
	owned, err := rootpublication.StableIdentityFromFile(file)
	if err != nil {
		return err
	}
	linked, err := stableIdentityAtChild(parent, filepath.Base(path))
	if err != nil {
		return err
	}
	if !rootpublication.SamePhysicalIdentity(owned, linked) {
		return fmt.Errorf("%w: registered parent does not name opened segment", rootpublication.ErrResourceConflict)
	}
	// Detect an alias rebound during the open, including one containing a hard
	// link to the same child. This is a checked capture, not an atomic alias API.
	current, currentIdentity, err := openRegisteredSegmentParent(path)
	original.constructionParents[1] = current
	if err != nil {
		return err
	}
	if !rootpublication.SamePhysicalIdentity(identity, currentIdentity) {
		return fmt.Errorf("%w: segment parent changed during registration", rootpublication.ErrResourceConflict)
	}
	return nil
}

// Registration publication checks the constructor's original parent proof;
// it never adopts a later parent, even when both parents link the same inode.
func validateRegisteredSegmentAuthority(file *File) error {
	owned, err := rootpublication.StableIdentityFromFile(file.File)
	if err != nil {
		return err
	}
	if file.registeredParentIdentity == (rootpublication.StableIdentity{}) {
		return fmt.Errorf("%w: missing original registered segment parent", rootpublication.ErrUnresolvedResource)
	}
	linked, err := stableIdentityAtPath(file.Path, file.registeredParentIdentity)
	if err != nil {
		return err
	}
	if !rootpublication.SamePhysicalIdentity(owned, linked) {
		return fmt.Errorf("%w: registered segment child was rebound", rootpublication.ErrResourceConflict)
	}
	return nil
}

func stableSegmentNamespace(parent rootpublication.StableIdentity, base string) (string, error) {
	if parent == (rootpublication.StableIdentity{}) {
		return "", fmt.Errorf("%w: missing registered segment parent", rootpublication.ErrUnresolvedResource)
	}
	return fmt.Sprintf("%s:%d:%x/%s", parent.Platform, parent.VolumeID, parent.ObjectID, base), nil
}

func (m *Manager) observeStableFileLocked(file *File) error {
	if m == nil || m.stableResourcePins == nil {
		return nil
	}
	return m.observeStableFileWithRegistryLocked(file, m.stableResourcePins)
}

func (m *Manager) observeStableFileWithRegistryLocked(file *File, registry *rootpublication.IdentityPinRegistry) error {
	if file == nil || registry == nil || file.stableObserved {
		return nil
	}
	identity, err := rootpublication.StableIdentityFromFile(file.File)
	if err != nil {
		return err
	}
	if err := registry.Observe(identity); err != nil {
		return err
	}
	namespace, err := stableSegmentNamespace(file.registeredParentIdentity, filepath.Base(file.Path))
	if err != nil {
		_ = registry.Unobserve(identity)
		return err
	}
	file.stableIdentity = identity
	file.stableNamespace = namespace
	file.stableObserved = true
	return nil
}

func (m *Manager) unobserveStableFileLocked(file *File) error {
	if m == nil || m.stableResourcePins == nil || file == nil || !file.stableObserved {
		return nil
	}
	file.stableObserved = false
	return m.stableResourcePins.Unobserve(file.stableIdentity)
}

func (m *Manager) stableDeleteLease(file *File) (*rootpublication.IdentityDeleteLease, error) {
	if m == nil || file == nil || m.stableResourcePins == nil {
		return nil, nil
	}
	identity := file.stableIdentity
	if identity == (rootpublication.StableIdentity{}) {
		var err error
		identity, err = rootpublication.StableIdentityFromFile(file.File)
		if err != nil {
			return nil, err
		}
	}
	namespace := file.stableNamespace
	if namespace == "" {
		var err error
		namespace, err = stableSegmentNamespace(file.registeredParentIdentity, filepath.Base(file.Path))
		if err != nil {
			return nil, err
		}
	}
	lease, err := m.stableResourcePins.BeginDeleteAt(identity, namespace)
	if errors.Is(err, rootpublication.ErrResourcePinned) {
		return nil, &filePinnedError{id: file.ID, op: "delete stable resource"}
	}
	return lease, err
}

// ownsUnpinnedRetiredSegmentLocked keeps the exact observation live across the
// registry query: Manager.mu excludes this owner's Unobserve, and another
// owner's release cannot evict a state that this File still observes. Retired
// state cannot admit a new pin/observer or become live again in that interval.
func (m *Manager) ownsUnpinnedRetiredSegmentLocked(file *File) bool {
	return m.stableResourcePins != nil && file != nil && file.stableObserved &&
		m.files[file.ID] == file && file.RefCount.Load() == 0 && file.deletionAdmissions == 0 &&
		m.stableResourcePins.IsRetired(file.stableIdentity)
}

// reconcileRetiredSegmentLocked consumes only this Manager's stale original
// observation after another owner completed deletion. A retired registry identity
// is not sufficient: the exact captured physical parent must also prove the
// canonical child absent. Never unlink here or reinterpret a replacement child.
// The returned original completion must run after releasing Manager.mu.
func (m *Manager) reconcileRetiredSegmentLocked(file *File, admissionErr error) (func() error, error) {
	if !errors.Is(admissionErr, rootpublication.ErrResourceConflict) || !m.ownsUnpinnedRetiredSegmentLocked(file) {
		return nil, admissionErr
	}
	parent, release, err := borrowRetirementParent(file)
	if err != nil {
		return nil, errors.Join(admissionErr, err)
	}
	_, proofErr := requireRetirementChildAbsent(parent, filepath.Base(file.Path))
	proofErr = errors.Join(proofErr, release())
	if proofErr != nil {
		return nil, errors.Join(admissionErr, proofErr)
	}
	// Exclude all later admissions before dropping discovery and observation.
	// The original cleanup guard keeps failed Close ownership and accounting.
	m.retainSegmentForDeletionLocked(file)
	parentToClose := m.forgetSegmentLocked(file)
	unobserveErr := m.unobserveStableFileLocked(file)
	m.retryWorkers.Add(1)
	return func() error {
		defer m.retryWorkers.Done()
		defer m.finishDeletionAdmission(file)
		return m.finishOriginalDeletion(file, errors.Join(unobserveErr, file.Close()), parentToClose)
	}, nil
}

// ReconcileRetiredSegments closes and detaches unpinned non-zombie segment
// observations whose exact physical identities are already positively marked
// retired in the shared stable-resource pin registry by another manager.
//
// Each candidate captures or reuses its registered physical parent and proves
// the original canonical child absent before releasing its observation and
// closing handles outside m.mu. Never unlinks any child; a replacement child,
// rebound parent, live reference, or failed close preserves refusal and
// original cleanup accounting.
func (m *Manager) ReconcileRetiredSegments() error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	if m.closing || m.stableResourcePins == nil || len(m.files) == 0 {
		m.mu.Unlock()
		return nil
	}
	var completions []func() error
	var parentsToClose []*os.File
	var errs []error
	for _, file := range m.files {
		if file == nil || file.IsZombie.Load() || file.closed.Load() {
			continue
		}
		if !m.ownsUnpinnedRetiredSegmentLocked(file) {
			if file.stableObserved && file.RefCount.Load() > 0 && file.deletionAdmissions == 0 &&
				m.stableResourcePins.IsRetired(file.stableIdentity) {
				file.pendingRetiredReconcile.Store(true)
			}
			continue
		}
		if _, parentToClose, err := m.prepareRetirementIdentityLocked(file); err != nil {
			if parentToClose != nil {
				parentsToClose = append(parentsToClose, parentToClose)
			}
			errs = append(errs, err)
			continue
		}
		complete, err := m.reconcileRetiredSegmentLocked(file, rootpublication.ErrResourceConflict)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if complete != nil {
			completions = append(completions, complete)
		}
	}
	m.mu.Unlock()
	for _, parent := range parentsToClose {
		if err := closeRetirementParent(parent); err != nil {
			errs = append(errs, err)
		}
	}
	for _, complete := range completions {
		if err := complete(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// ReconcileRetiredSegment closes and detaches a single unpinned non-zombie
// segment observation if its exact physical identity is already positively
// marked retired in the shared stable-resource pin registry.
func (m *Manager) ReconcileRetiredSegment(id uint32) error {
	if m == nil || id == 0 {
		return nil
	}
	m.mu.Lock()
	if m.closing || m.stableResourcePins == nil {
		m.mu.Unlock()
		return nil
	}
	file := m.files[id]
	if file == nil || file.IsZombie.Load() || file.closed.Load() {
		m.mu.Unlock()
		return nil
	}
	if !m.ownsUnpinnedRetiredSegmentLocked(file) {
		if file.stableObserved && file.RefCount.Load() > 0 && file.deletionAdmissions == 0 &&
			m.stableResourcePins.IsRetired(file.stableIdentity) {
			file.pendingRetiredReconcile.Store(true)
		}
		m.mu.Unlock()
		return nil
	}
	if _, parentToClose, err := m.prepareRetirementIdentityLocked(file); err != nil {
		m.mu.Unlock()
		return errors.Join(err, closeRetirementParent(parentToClose))
	}
	complete, err := m.reconcileRetiredSegmentLocked(file, rootpublication.ErrResourceConflict)
	m.mu.Unlock()
	if err != nil {
		return err
	}
	if complete != nil {
		return complete()
	}
	return nil
}

// SetOnSegmentRetired registers an optional non-blocking notification callback
// invoked outside m.mu after this manager completes physical deletion and
// commits registry retirement for a segment. Callbacks must not acquire locks
// across DB layers or perform blocking I/O; secondary reconciliation must run
// asynchronously outside primary locks and never pollute primary deletion
// outcomes.
func (m *Manager) SetOnSegmentRetired(fn func(fileID uint32)) {
	if m == nil {
		return
	}
	m.onSegmentRetiredMu.Lock()
	m.onSegmentRetired = fn
	m.onSegmentRetiredMu.Unlock()
}

func (m *Manager) onSegmentRetiredSnapshot() func(fileID uint32) {
	if m == nil {
		return nil
	}
	m.onSegmentRetiredMu.Lock()
	fn := m.onSegmentRetired
	m.onSegmentRetiredMu.Unlock()
	return fn
}

// SetOnRetiredBorrowReleased registers an optional non-blocking notification
// callback invoked outside m.mu when the last active Set borrow releases a
// non-zombie segment that was previously observed as retired while pinned.
// Normal non-retired releases perform only a single atomic load and never
// query the pin registry.
func (m *Manager) SetOnRetiredBorrowReleased(fn func(fileID uint32)) {
	if m == nil {
		return
	}
	m.onSegmentRetiredMu.Lock()
	m.onRetiredBorrowReleased = fn
	m.onSegmentRetiredMu.Unlock()
}

func (m *Manager) onRetiredBorrowReleasedSnapshot() func(fileID uint32) {
	if m == nil {
		return nil
	}
	m.onSegmentRetiredMu.Lock()
	fn := m.onRetiredBorrowReleased
	m.onSegmentRetiredMu.Unlock()
	return fn
}

func stableDeleteNamespace(path string) (string, error) {
	if path == "" {
		return "", fmt.Errorf("%w: empty value-log path", rootpublication.ErrUnresolvedResource)
	}
	parent, err := os.Open(filepath.Dir(path))
	if err != nil {
		return "", err
	}
	defer parent.Close()
	identity, err := rootpublication.StableIdentityFromFile(parent)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s:%d:%x/%s", identity.Platform, identity.VolumeID, identity.ObjectID, filepath.Base(path)), nil
}

// prepareRetirementIdentityLocked preserves the original physical identity
// before a handle can be closed. Registry observation and its reader-visible
// identity remain separate: a pinned reader may access those without mu.
// An error may return a final shared-parent close token; callers must release
// manager.mu before closing it. Successful admission always returns a nil token.
func (m *Manager) prepareRetirementIdentityLocked(file *File) (rootpublication.StableIdentity, *os.File, error) {
	if file == nil || file.File == nil || file.Path == "" {
		return rootpublication.StableIdentity{}, nil, fmt.Errorf("%w: invalid value-log retirement target", rootpublication.ErrUnresolvedResource)
	}
	if file.retirementIdentity != (rootpublication.StableIdentity{}) {
		return file.retirementIdentity, nil, nil
	}
	if file.registeredParentIdentity == (rootpublication.StableIdentity{}) {
		return rootpublication.StableIdentity{}, nil, fmt.Errorf("%w: missing original registered parent proof", rootpublication.ErrUnresolvedResource)
	}
	identity := file.stableIdentity
	if identity == (rootpublication.StableIdentity{}) {
		var err error
		identity, err = rootpublication.StableIdentityFromFile(file.File)
		if err != nil {
			return rootpublication.StableIdentity{}, nil, err
		}
	}
	parentPath, err := filepath.EvalSymlinks(filepath.Dir(file.Path))
	if err != nil {
		return rootpublication.StableIdentity{}, nil, err
	}
	parent, err := rootpublication.OpenStableParentForRetention(parentPath)
	if err != nil {
		return rootpublication.StableIdentity{}, nil, err
	}
	parentIdentity, err := rootpublication.StableIdentityFromFile(parent)
	if err != nil {
		return rootpublication.StableIdentity{}, parent, err
	}
	if !rootpublication.SamePhysicalIdentity(file.registeredParentIdentity, parentIdentity) {
		return rootpublication.StableIdentity{}, parent, fmt.Errorf("%w: original registered segment parent was rebound", rootpublication.ErrResourceConflict)
	}
	// Verify the exact opened parent still names this handle. Resolving an alias
	// and reopening its target must not combine two different namespaces.
	linkedIdentity, err := stableIdentityAtChild(parent, filepath.Base(file.Path))
	if err != nil {
		if !os.IsNotExist(err) {
			return rootpublication.StableIdentity{}, parent, err
		}
		// A different Manager may have completed deletion before this owner
		// captured its retirement parent. Only positive exact retirement plus
		// absence through this same original physical parent admits capture;
		// the resulting authority can only reconcile the stale owner, never
		// authorize a new unlink or a replacement child.
		if !m.ownsUnpinnedRetiredSegmentLocked(file) {
			return rootpublication.StableIdentity{}, parent, fmt.Errorf("%w: retirement admission cannot prove the original linked child: %v", rootpublication.ErrResourceConflict, err)
		}
		if _, proofErr := requireRetirementChildAbsent(parent, filepath.Base(file.Path)); proofErr != nil {
			return rootpublication.StableIdentity{}, parent, errors.Join(rootpublication.ErrResourceConflict, proofErr)
		}
	} else if !rootpublication.SamePhysicalIdentity(identity, linkedIdentity) {
		return rootpublication.StableIdentity{}, parent, fmt.Errorf("%w: retirement parent does not name captured segment", rootpublication.ErrResourceConflict)
	}
	if m.retirementParents == nil {
		m.retirementParents = &retirementParentPool{}
	}
	retained, temporary := m.retirementParents.acquire(parent, parentIdentity)
	if temporary != nil {
		if err := temporary.Close(); err != nil {
			// Admission failed; balance the owner before publishing anything,
			// but defer any final shared close until the caller releases mu.
			return rootpublication.StableIdentity{}, retained.drop(true), err
		}
	}
	file.retirementParentMu.Lock()
	file.retirementParent = retained
	file.retirementParentIdentity = parentIdentity
	file.retirementParentMu.Unlock()
	file.retirementIdentity = identity
	return identity, nil, nil
}

// retainSegmentForDeletionLocked excludes a destructive admission from new
// snapshots while retaining its exact owner through close and physical unlink.
func (m *Manager) retainSegmentForDeletionLocked(file *File) {
	file.deletionAdmissions++
	file.producerDeleteGuards.Add(1)
	if !file.IsZombie.Load() {
		m.retiredCount++
		file.IsZombie.Store(true)
	}
}

// finishDeletionAdmission releases the eviction guard without holding mu
// during Close, unlink, or retry backoff. Successful deletion may already have
// forgotten this exact File; its admission is still balanced here.
func (m *Manager) finishDeletionAdmission(file *File) {
	m.mu.Lock()
	file.deletionAdmissions--
	var done chan struct{}
	if file.deletionAdmissions == 0 && file.deletionDone != nil {
		done, file.deletionDone = file.deletionDone, nil
	}
	file.producerDeleteGuards.Add(-1)
	m.mu.Unlock()
	if done != nil {
		close(done)
	}
	file.refundProducerMetadata()
}

// finishDirectSegmentDeletion runs after admission releases mu. Incomplete
// physical deletion leaves the zombie and its registry observation owned by the
// manager, so Refresh and retries cannot adopt a replacement. Only successful
// physical deletion releases ownership; Force deliberately has no refcount gate.
func (m *Manager) finishDirectSegmentDeletion(file *File, identity rootpublication.StableIdentity, lease *rootpublication.IdentityDeleteLease) error {
	defer m.retryWorkers.Done()
	defer m.finishDeletionAdmission(file)
	if m.directDeleteAdmissionHook != nil {
		m.directDeleteAdmissionHook()
	}
	deleted, closeFile, removeErr := removeStableSegmentFileForRetirement(file, identity, runtime.GOOS != "windows")
	if !deleted {
		abortStableDeleteLease(lease)
		return removeErr
	}
	m.mu.Lock()
	// Publish retirement and remove this Manager's discovery authority under
	// the same lock used by delete admission. Otherwise a queued contender can
	// observe a tracked original whose registry identity is already retired.
	commitStableDeleteLease(lease)
	var unobserveErr error
	var parent *os.File
	if m.files[file.ID] == file {
		parent = m.forgetSegmentLocked(file)
		unobserveErr = m.unobserveStableFileLocked(file)
	}
	m.mu.Unlock()
	var closeErr error
	if closeFile != nil {
		closeErr = closeFile()
	}
	finishErr := m.finishOriginalDeletion(file, errors.Join(removeErr, closeErr, unobserveErr), parent)
	if onRetired := m.onSegmentRetiredSnapshot(); onRetired != nil {
		onRetired(file.ID)
	}
	return finishErr
}

// forgetSegmentLocked balances retirement ownership at every removal site.
func (m *Manager) forgetSegmentLocked(file *File) *os.File {
	m.detachSegmentLocked(file)
	return releaseRetirementParent(file)
}

func (m *Manager) detachSegmentLocked(file *File) {
	if file.IsZombie.Load() {
		m.retiredCount--
	}
	delete(m.files, file.ID)
	file.producerDetached.Store(true)
}

func validateStableDeletePathIdentity(path string, identity rootpublication.StableIdentity) error {
	if identity == (rootpublication.StableIdentity{}) {
		return fmt.Errorf("%w: missing value-log retirement identity", rootpublication.ErrUnresolvedResource)
	}
	linkedIdentity, err := stableIdentityAtPath(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	if !rootpublication.SamePhysicalIdentity(identity, linkedIdentity) {
		return fmt.Errorf("%w: value-log path no longer names captured identity", rootpublication.ErrResourceConflict)
	}
	return nil
}

// borrowRetirementParent keeps an admitted operation valid through explicit
// eviction. File membership prevents new borrows after owner release; the pool
// keeps existing borrows indexed even after the final owner disappears.
func borrowRetirementParent(file *File) (*os.File, func() error, error) {
	file.retirementParentMu.Lock()
	defer file.retirementParentMu.Unlock()
	if file.retirementParent == nil || file.retirementParentReleased {
		return nil, nil, fmt.Errorf("%w: missing value-log retirement parent", rootpublication.ErrUnresolvedResource)
	}
	parent := file.retirementParent
	parent.pool.mu.Lock()
	parent.borrowers++
	parent.pool.mu.Unlock()
	var once sync.Once
	var releaseErr error
	return parent.file, func() error {
		once.Do(func() { releaseErr = closeRetirementParent(parent.drop(false)) })
		return releaseErr
	}, nil
}

// releaseRetirementParent drops one File's membership exactly once. Final
// shared Close belongs to the caller after manager.mu is unlocked, or to the
// last active borrow callback; no pool callback enters manager.mu.
func releaseRetirementParent(file *File) *os.File {
	file.retirementParentMu.Lock()
	parent := file.retirementParent
	file.retirementParent = nil
	file.retirementParentReleased = true
	file.retirementParentMu.Unlock()
	if parent != nil {
		return parent.drop(true)
	}
	return nil
}

func closeRetirementParent(parent *os.File) error {
	if parent != nil {
		return parent.Close()
	}
	return nil
}

func requireRetirementChildAbsent(parent *os.File, name string) (bool, error) {
	_, err := stableIdentityAtChild(parent, name)
	if os.IsNotExist(err) {
		return true, nil
	}
	if err != nil {
		// Windows can deny child opens through an already deleted directory.
		// Only exact-handle delete-pending directory evidence proves absence.
		deleted, proofErr := retirementParentDeleted(parent, err)
		if proofErr != nil {
			return false, errors.Join(err, proofErr)
		}
		if deleted {
			return true, nil
		}
		return false, err
	}
	return false, fmt.Errorf("%w: configured retirement path is absent but physical target remains", rootpublication.ErrResourceConflict)
}

func validateRetirementPath(file *File, identity rootpublication.StableIdentity) error {
	if identity == (rootpublication.StableIdentity{}) {
		return fmt.Errorf("%w: missing value-log retirement identity", rootpublication.ErrUnresolvedResource)
	}
	linkedIdentity, err := stableIdentityAtPath(file.Path, file.retirementParentIdentity)
	if err == nil {
		if !rootpublication.SamePhysicalIdentity(identity, linkedIdentity) {
			return fmt.Errorf("%w: value-log path no longer names captured identity", rootpublication.ErrResourceConflict)
		}
		return nil
	}
	if !os.IsNotExist(err) {
		return err
	}
	parent, release, err := borrowRetirementParent(file)
	if err != nil {
		return err
	}
	_, proofErr := requireRetirementChildAbsent(parent, filepath.Base(file.Path))
	return errors.Join(proofErr, release())
}

func abortStableDeleteLease(lease *rootpublication.IdentityDeleteLease) {
	if lease != nil {
		lease.Abort()
	}
}

func commitStableDeleteLease(lease *rootpublication.IdentityDeleteLease) {
	if lease != nil {
		lease.Commit()
	}
}

func finishStableDeleteLease(lease *rootpublication.IdentityDeleteLease, deleted bool) {
	if deleted {
		commitStableDeleteLease(lease)
	} else {
		abortStableDeleteLease(lease)
	}
}

// closeAndRemoveStableSegmentFileResult closes the manager's own handle before
// unlink (required on Windows), then revalidates that the path still names the
// identity captured before close. The registry lease excludes process-local
// pin and delete races across this boundary.
func closeAndRemoveStableSegmentFileResult(file *File, identity rootpublication.StableIdentity) (deleted bool, resultErr error) {
	deleted, _, resultErr = removeStableSegmentFileForRetirement(file, identity, false)
	return deleted, resultErr
}

// removeStableSegmentFileForRetirement closes file and unlinks it after
// validating its captured identity. When holdInode is true (Unix), a dup'd
// file descriptor keeps the underlying inode alive until the caller commits
// the delete lease and drops its registry observation, preventing the kernel
// from reusing the freed inode for a concurrent segment creation while
// admitted deletion is active.
func removeStableSegmentFileForRetirement(file *File, identity rootpublication.StableIdentity, holdInode bool) (deleted bool, releaseInode func() error, resultErr error) {
	if file == nil {
		return true, nil, nil
	}
	if identity == (rootpublication.StableIdentity{}) {
		return false, nil, fmt.Errorf("%w: missing value-log retirement identity", rootpublication.ErrUnresolvedResource)
	}
	// All callers release manager.mu before waiting here. In particular, a
	// second nil-registry caller must not reuse a stale preflight. Physical
	// completion belongs to this File even before manager ownership finalizes:
	// after unlink, the filesystem may reuse the original inode identity.
	file.deleteMu.Lock()
	defer func() { file.deleteMu.Unlock(); file.refundProducerMetadata() }()
	if file.deleteCompleted {
		return true, nil, nil
	}
	// Retain an exact-parent handle across Close and namespace operations. The
	// configured alias may disappear while the physical target still exists.
	parent, release, err := borrowRetirementParent(file)
	if err != nil {
		return false, nil, err
	}
	defer func() { resultErr = errors.Join(resultErr, release()) }()
	if err := validateRetirementPath(file, identity); err != nil {
		return false, nil, err
	}
	var holdRelease func() error
	if holdInode {
		holdRelease = retainInodeAcrossUnlink(file.File)
	}
	closeErr := file.Close()
	removed, removeErr := removeSegmentFileWithRetryStable(file.Path, identity, parent)
	if removed {
		file.deleteCompleted = true
		return true, holdRelease, errors.Join(closeErr, removeErr)
	}
	if holdRelease != nil {
		_ = holdRelease()
	}
	return false, nil, errors.Join(closeErr, removeErr)
}

const stableDeleteQuarantineMarker = ".delete-"

func stableDeleteQuarantinePaths(path string, identity rootpublication.StableIdentity) (string, string, error) {
	base := filepath.Base(path)
	if path == "" || base == "." || base == string(filepath.Separator) || identity.Platform == "" || identity.ObjectID == [16]byte{} {
		return "", "", fmt.Errorf("%w: invalid stable delete quarantine intent", rootpublication.ErrUnresolvedResource)
	}
	name := fmt.Sprintf(".%s%s%016x-%032x", base, stableDeleteQuarantineMarker, identity.VolumeID, identity.ObjectID)
	dir := filepath.Join(filepath.Dir(path), name)
	return dir, filepath.Join(dir, base), nil
}

func parseStableDeleteQuarantineName(name string) (string, rootpublication.StableIdentity, bool) {
	marker := strings.LastIndex(name, stableDeleteQuarantineMarker)
	if !strings.HasPrefix(name, ".") || marker <= 1 {
		return "", rootpublication.StableIdentity{}, false
	}
	base := name[1:marker]
	encoded := name[marker+len(stableDeleteQuarantineMarker):]
	if filepath.Base(base) != base || len(encoded) != 49 || encoded[16] != '-' {
		return "", rootpublication.StableIdentity{}, false
	}
	volumeID, err := strconv.ParseUint(encoded[:16], 16, 64)
	if err != nil {
		return "", rootpublication.StableIdentity{}, false
	}
	objectBytes, err := hex.DecodeString(encoded[17:])
	if err != nil || len(objectBytes) != 16 {
		return "", rootpublication.StableIdentity{}, false
	}
	var objectID [16]byte
	copy(objectID[:], objectBytes)
	if objectID == [16]byte{} {
		return "", rootpublication.StableIdentity{}, false
	}
	return base, rootpublication.StableIdentity{Platform: runtime.GOOS, VolumeID: volumeID, ObjectID: objectID}, true
}

func stableIdentityAtPath(path string, expectedParent ...rootpublication.StableIdentity) (rootpublication.StableIdentity, error) {
	// A rebound pathname can name a link or FIFO. Use the existing exact-parent,
	// no-follow child primitive, which is nonblocking on Unix, before inspecting
	// identity. This also protects quarantine recovery from special-file opens.
	// Segment directories may be configured through symlinks. Resolve only the
	// parent; the child name must still be opened without following links.
	parentPath, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil {
		return rootpublication.StableIdentity{}, err
	}
	parent, err := rootpublication.OpenStableParent(parentPath)
	if err != nil {
		return rootpublication.StableIdentity{}, err
	}
	defer parent.Close()
	if len(expectedParent) != 0 {
		identity, err := rootpublication.StableIdentityFromFile(parent)
		if err != nil {
			return rootpublication.StableIdentity{}, err
		}
		if !rootpublication.SamePhysicalIdentity(identity, expectedParent[0]) {
			return rootpublication.StableIdentity{}, fmt.Errorf("%w: retirement physical parent changed", rootpublication.ErrResourceConflict)
		}
	}
	return stableIdentityAtChild(parent, filepath.Base(path))
}

func stableIdentityAtChild(parent *os.File, name string) (rootpublication.StableIdentity, error) {
	file, err := rootpublication.OpenStableChildFile(parent, name, os.O_RDONLY, 0)
	if err != nil {
		return rootpublication.StableIdentity{}, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return rootpublication.StableIdentity{}, err
	}
	if !info.Mode().IsRegular() {
		return rootpublication.StableIdentity{}, fmt.Errorf("%w: value-log path is not a regular file", rootpublication.ErrResourceConflict)
	}
	return rootpublication.StableIdentityFromFile(file)
}

// openStableDeleteRoot captures the configured parent at the operation boundary.
// The Root pins all later quarantine operations even if that alias changes.
// A retained parent is comparison authority, never a fallback deletion path.
func openStableDeleteRoot(path string, expected *os.File) (*os.Root, error) {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return nil, err
	}
	parent, err := rootpublication.OpenStableParent(resolved)
	if err != nil {
		return nil, err
	}
	defer parent.Close()
	if expected != nil {
		want, err := rootpublication.StableIdentityFromFile(expected)
		if err != nil {
			return nil, err
		}
		got, err := rootpublication.StableIdentityFromFile(parent)
		if err != nil {
			return nil, err
		}
		if !rootpublication.SamePhysicalIdentity(want, got) {
			return nil, fmt.Errorf("%w: retirement physical parent changed after Close", rootpublication.ErrResourceConflict)
		}
	}
	root, err := os.OpenRoot(resolved)
	if err != nil {
		return nil, err
	}
	want, err := parent.Stat()
	if err != nil {
		_ = root.Close()
		return nil, err
	}
	got, err := root.Stat(".")
	if err != nil {
		_ = root.Close()
		return nil, err
	}
	if !os.SameFile(want, got) {
		_ = root.Close()
		return nil, fmt.Errorf("%w: stable root parent changed during capture", rootpublication.ErrResourceConflict)
	}
	return root, nil
}

// stableIdentityInRoot keeps exact-child, no-follow/nonblocking validation while
// all nested names are resolved through the same retained operation root.
func stableIdentityInRoot(root *os.Root, name string) (rootpublication.StableIdentity, error) {
	parentRoot := root
	if dir := filepath.Dir(name); dir != "." {
		info, err := root.Lstat(dir)
		if err != nil {
			return rootpublication.StableIdentity{}, err
		}
		if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return rootpublication.StableIdentity{}, fmt.Errorf("%w: stable child parent is not a directory", rootpublication.ErrResourceConflict)
		}
		nested, err := root.OpenRoot(dir)
		if err != nil {
			return rootpublication.StableIdentity{}, err
		}
		defer nested.Close()
		opened, err := nested.Stat(".")
		if err != nil {
			return rootpublication.StableIdentity{}, err
		}
		if !os.SameFile(info, opened) {
			return rootpublication.StableIdentity{}, fmt.Errorf("%w: stable child parent changed", rootpublication.ErrResourceConflict)
		}
		parentRoot = nested
	}
	parent, err := parentRoot.Open(".")
	if err != nil {
		return rootpublication.StableIdentity{}, err
	}
	defer parent.Close()
	return stableIdentityAtChild(parent, filepath.Base(name))
}

// recoverStableDeleteQuarantines reconciles deterministic same-parent delete
// intents before the manager exposes any segment from that directory. A
// matching quarantined inode is the delete target and can be finished. An
// unexpected inode is conservatively restored when the canonical name is
// absent, while ambiguous two-inode states fail closed.
func recoverStableDeleteQuarantines(parent string) error {
	root, err := openStableDeleteRoot(parent, nil)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	entries, err := dir.ReadDir(-1)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		base, expected, ok := parseStableDeleteQuarantineName(entry.Name())
		if !ok || !entry.IsDir() {
			continue
		}
		if _, err := recoverStableDeleteQuarantine(root, parent, entry.Name(), base, expected); err != nil {
			return err
		}
	}
	return nil
}

func requireNoStableDeleteQuarantines(parent string) error {
	entries, err := os.ReadDir(parent)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if _, _, ok := parseStableDeleteQuarantineName(entry.Name()); ok && entry.IsDir() {
			return fmt.Errorf("%w: %w: pending quarantine %q", ErrStableDeleteRecoveryRequired, rootpublication.ErrRecoveryRequired, filepath.Join(parent, entry.Name()))
		}
	}
	return nil
}

// retirementQuarantine retains both the directory root and its exact file
// handle until every child operation and rollback has finished.
type retirementQuarantine struct {
	root   *os.Root
	parent *os.File
}

func openRetirementQuarantine(root *os.Root, name string) (*retirementQuarantine, error) {
	info, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("%w: stable quarantine is not a directory", rootpublication.ErrResourceConflict)
	}
	nested, err := root.OpenRoot(name)
	if err != nil {
		return nil, err
	}
	parent, err := nested.Open(".")
	if err != nil {
		_ = nested.Close()
		return nil, err
	}
	opened, err := parent.Stat()
	if err != nil || !os.SameFile(info, opened) {
		_ = parent.Close()
		_ = nested.Close()
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("%w: stable quarantine changed during capture", rootpublication.ErrResourceConflict)
	}
	return &retirementQuarantine{root: nested, parent: parent}, nil
}

func (q *retirementQuarantine) close() error {
	return errors.Join(q.parent.Close(), q.root.Close())
}

func (q *retirementQuarantine) removeDirectory(root *os.Root, parent *os.File, name string) error {
	info, err := root.Lstat(name)
	if err != nil {
		return err
	}
	captured, err := q.parent.Stat()
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || !os.SameFile(info, captured) {
		return fmt.Errorf("%w: stable quarantine directory link changed", rootpublication.ErrResourceConflict)
	}
	// Directory-only removal refuses a detected replacement/link. Unix does not
	// expose an atomic directory-identity-and-unlink predicate; no such broader
	// attacker guarantee is claimed. Child operations never re-resolve this name.
	return retirementRemoveDirectory(parent, q.parent, name)
}

// restoreRetirementQuarantine restores visibility without replacing a successor.
// A crash after link and before unlink leaves two names for one inode; recovery
// reconciles that state with alreadyLinked=true. Create follows exact q unlink.
func restoreRetirementQuarantine(q *retirementQuarantine, parent *os.File, base, parentPath, path string, alreadyLinked bool) error {
	if !alreadyLinked {
		if err := retirementLinkChild(q.parent, base, parent, base); err != nil {
			if os.IsExist(err) {
				return errors.Join(fmt.Errorf("%w: canonical segment appeared during restoration", rootpublication.ErrResourceConflict), err)
			}
			return err
		}
	}
	if err := q.root.Remove(base); err != nil {
		return err
	}
	return durabilitycut.EmitNamespace(durabilitycut.NamespaceCreate, segmentNamespaceResource(path), parentPath, "", path)
}

func recoverStableDeleteQuarantine(root *os.Root, parent, quarantineName, base string, expected rootpublication.StableIdentity) (bool, error) {
	quarantineDir := filepath.Join(parent, quarantineName)
	quarantinePath := filepath.Join(quarantineDir, base)
	q, err := openRetirementQuarantine(root, quarantineName)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer q.close()
	parentHandle, err := root.Open(".")
	if err != nil {
		return false, err
	}
	defer parentHandle.Close()
	entries, err := q.parent.ReadDir(-1)
	if err != nil {
		return false, err
	}
	if len(entries) == 0 {
		return false, q.removeDirectory(root, parentHandle, quarantineName)
	}
	if len(entries) != 1 || entries[0].Name() != base || entries[0].IsDir() {
		return false, fmt.Errorf("%w: stable delete quarantine %q contains unexpected entries", rootpublication.ErrResourceConflict, quarantineDir)
	}
	quarantinedIdentity, err := stableIdentityAtChild(q.parent, base)
	if err != nil {
		return false, err
	}
	originalPath := filepath.Join(parent, base)
	originalIdentity, originalErr := stableIdentityAtChild(parentHandle, base)
	originalExists := originalErr == nil
	if originalErr != nil && !os.IsNotExist(originalErr) {
		return false, originalErr
	}
	if originalExists && rootpublication.SamePhysicalIdentity(originalIdentity, quarantinedIdentity) {
		if err := restoreRetirementQuarantine(q, parentHandle, base, parent, originalPath, true); err != nil {
			return false, err
		}
		return false, q.removeDirectory(root, parentHandle, quarantineName)
	}
	if rootpublication.SamePhysicalIdentity(quarantinedIdentity, expected) {
		if err := q.root.Remove(base); err != nil && !os.IsNotExist(err) {
			return false, err
		}
		cleanupErr := q.removeDirectory(root, parentHandle, quarantineName)
		completed := !originalExists || !rootpublication.SamePhysicalIdentity(originalIdentity, quarantinedIdentity)
		return completed, cleanupErr
	}
	if originalExists {
		return false, fmt.Errorf("%w: stable delete quarantine %q and canonical path %q name different unexpected identities", rootpublication.ErrResourceConflict, quarantinePath, originalPath)
	}
	if err := restoreRetirementQuarantine(q, parentHandle, base, parent, originalPath, false); err != nil {
		return false, err
	}
	return false, q.removeDirectory(root, parentHandle, quarantineName)
}

// removeStableSegmentFileOnce first moves the linked name into a private
// same-directory quarantine and records that completed canonical-name unlink.
// It then validates and unlinks the renamed object. A replacement created at
// the original name after the rename is never passed to the unlink syscall.
func removeStableSegmentFileOnce(path string, identity rootpublication.StableIdentity, capturedParent ...*os.File) (bool, error) {
	parent := filepath.Dir(path)
	var expectedParent *os.File
	if len(capturedParent) != 0 {
		expectedParent = capturedParent[0]
	}
	root, err := openStableDeleteRoot(parent, expectedParent)
	if err != nil {
		if os.IsNotExist(err) && expectedParent != nil {
			return requireRetirementChildAbsent(expectedParent, filepath.Base(path))
		}
		if os.IsNotExist(err) {
			return true, nil
		}
		return false, err
	}
	defer root.Close()
	parentHandle, err := root.Open(".")
	if err != nil {
		return false, err
	}
	defer parentHandle.Close()

	resource := segmentNamespaceResource(path)
	quarantineDir, quarantinePath, err := stableDeleteQuarantinePaths(path, identity)
	if err != nil {
		return false, err
	}
	baseName := filepath.Base(path)
	quarantineName := filepath.Base(quarantineDir)
	// Production deletion supplies its retained physical parent. A pathname
	// ENOENT is successful only if that exact namespace has no canonical child.
	absent := func() (bool, error) {
		if len(capturedParent) != 0 {
			return requireRetirementChildAbsent(capturedParent[0], filepath.Base(path))
		}
		return true, nil
	}
	// Refuse a substituted canonical child before creating any new intent.
	// Existing intents still reconcile through the same operation root below.
	if _, intentErr := root.Lstat(quarantineName); os.IsNotExist(intentErr) {
		linked, err := stableIdentityInRoot(root, baseName)
		if os.IsNotExist(err) {
			return absent()
		}
		if err != nil {
			return false, err
		}
		if !rootpublication.SamePhysicalIdentity(linked, identity) {
			return false, fmt.Errorf("%w: post-Close child no longer names captured identity", rootpublication.ErrResourceConflict)
		}
	} else if intentErr != nil {
		return false, intentErr
	}
	if err := root.Mkdir(quarantineName, 0o700); err != nil {
		if os.IsNotExist(err) {
			return absent()
		}
		if !os.IsExist(err) {
			return false, err
		}
		base, expected, ok := parseStableDeleteQuarantineName(filepath.Base(quarantineDir))
		if !ok {
			return false, fmt.Errorf("%w: invalid existing stable delete quarantine %q", rootpublication.ErrResourceConflict, quarantineDir)
		}
		completed, err := recoverStableDeleteQuarantine(root, parent, quarantineName, base, expected)
		if completed {
			return true, err
		}
		if err != nil {
			return false, err
		}
		if _, err := root.Lstat(baseName); os.IsNotExist(err) {
			return absent()
		} else if err != nil {
			return false, err
		}
		if err := root.Mkdir(quarantineName, 0o700); err != nil {
			return false, err
		}
	}
	q, err := openRetirementQuarantine(root, quarantineName)
	if err != nil {
		return false, err
	}
	defer q.close()
	if err := retirementRenameChild(parentHandle, baseName, q.parent, baseName); err != nil {
		_ = q.removeDirectory(root, parentHandle, quarantineName)
		if os.IsNotExist(err) {
			return absent()
		}
		return false, err
	}
	if err := durabilitycut.EmitNamespace(durabilitycut.NamespaceUnlink, resource, parent, path, ""); err != nil {
		// The canonical name is already gone. Commit the identity deletion even
		// though the injected cut deliberately leaves the private inode behind.
		return true, err
	}
	restore := func() error {
		return restoreRetirementQuarantine(q, parentHandle, baseName, parent, path, false)
	}
	quarantinedIdentity, validationErr := stableIdentityAtChild(q.parent, baseName)
	if validationErr == nil && !rootpublication.SamePhysicalIdentity(identity, quarantinedIdentity) {
		validationErr = fmt.Errorf("%w: quarantine no longer names captured identity", rootpublication.ErrResourceConflict)
	}
	if err := validationErr; err != nil {
		restoreErr := restore()
		if restoreErr == nil {
			restoreErr = q.removeDirectory(root, parentHandle, quarantineName)
		}
		return false, errors.Join(err, restoreErr)
	}
	removeErr := removeSegmentPath(quarantinePath, func(diagnostic string) error {
		if diagnostic != quarantinePath {
			return fmt.Errorf("%w: stable removal target changed", rootpublication.ErrResourceConflict)
		}
		return q.root.Remove(baseName)
	})
	if removeErr != nil && !os.IsNotExist(removeErr) {
		if restoreErr := restore(); restoreErr != nil {
			return false, errors.Join(fmt.Errorf("%w: stable delete and quarantine restore failed", rootpublication.ErrResourceConflict), removeErr, restoreErr)
		}
		return false, errors.Join(removeErr, q.removeDirectory(root, parentHandle, quarantineName))
	}
	cleanupErr := q.removeDirectory(root, parentHandle, quarantineName)
	return true, cleanupErr
}

func (m *Manager) deleteZombieFile(file *File) error {
	if m == nil || file == nil {
		return nil
	}
	m.mu.Lock()
	current, exists := m.files[file.ID]
	if m.closing || !exists || current != file || file.RefCount.Load() != 0 || !file.IsZombie.Load() {
		m.mu.Unlock()
		return nil
	}
	m.retryWorkers.Add(1)
	defer m.retryWorkers.Done()
	identity, parentToClose, err := m.prepareRetirementIdentityLocked(file)
	if err != nil {
		m.mu.Unlock()
		return errors.Join(err, closeRetirementParent(parentToClose))
	}
	lease, err := m.stableDeleteLease(file)
	if errors.Is(err, ErrFilePinned) {
		m.mu.Unlock()
		m.startZombieRetry(file)
		return nil
	}
	if err != nil {
		complete, reconcileErr := m.reconcileRetiredSegmentLocked(file, err)
		m.mu.Unlock()
		if complete != nil {
			return complete()
		}
		return reconcileErr
	}
	if err := validateRetirementPath(file, identity); err != nil {
		abortStableDeleteLease(lease)
		m.mu.Unlock()
		return err
	}
	file.deletionAdmissions++
	file.producerDeleteGuards.Add(1)
	m.mu.Unlock()
	defer m.finishDeletionAdmission(file)
	if m.directDeleteAdmissionHook != nil {
		m.directDeleteAdmissionHook()
	}

	deleted, closeFile, unlinkErr := removeStableSegmentFileForRetirement(file, identity, runtime.GOOS != "windows")
	if !deleted {
		abortStableDeleteLease(lease)
		if isWindowsSharingViolationError(unlinkErr) {
			m.startZombieRetry(file)
			return nil
		}
		return unlinkErr
	}
	syncErr := m.syncDeferredDeletion(file.Path)
	m.mu.Lock()
	// Admission must not observe registry retirement before owner detachment.
	commitStableDeleteLease(lease)
	var unobserveErr error
	var parent *os.File
	if current, exists := m.files[file.ID]; exists && current == file && file.RefCount.Load() == 0 && file.IsZombie.Load() {
		parent = m.forgetSegmentLocked(file)
		unobserveErr = m.unobserveStableFileLocked(file)
	}
	m.mu.Unlock()
	var closeErr error
	if closeFile != nil {
		closeErr = closeFile()
	}
	finishErr := m.finishOriginalDeletion(file, errors.Join(unlinkErr, closeErr, syncErr, unobserveErr), parent)
	if onRetired := m.onSegmentRetiredSnapshot(); onRetired != nil {
		onRetired(file.ID)
	}
	return finishErr
}

func captureStableValueLogParent(path string, resource *os.File) (*os.File, error) {
	parent, err := openStableValueLogParent(filepath.Dir(path))
	if err != nil {
		return parent, err
	}
	if err := rootpublication.ValidateStableChildLink(parent, resource, filepath.Base(path)); err != nil {
		return parent, err
	}
	return parent, nil
}

// NewStableValueLogResourceToken registers an exact already-open persistent
// value-log handle, including the external-RID fence view used by command WAL.
func NewStableValueLogResourceToken(spec rootpublication.StableResourceSpec) (*rootpublication.StableResourceToken, error) {
	switch spec.Reachability {
	case rootpublication.ReachabilityValueLogPointer:
		return rootpublication.NewStableProducerResourceTokenForDomain(rootpublication.StableProducerValueLog, spec, "authoritative")
	case rootpublication.ReachabilityCommandWALExternalRIDFence:
		return rootpublication.NewStableProducerResourceTokenForDomain(rootpublication.StableProducerValueLog, spec, "authoritative-transitive")
	default:
		return nil, fmt.Errorf("%w: value-log producer does not own reachability field %q", rootpublication.ErrUnresolvedResource, spec.Reachability)
	}
}

// NewStableOuterLeafRawResourceToken registers the exact raw outer-leaf log
// handle before its active lane can rotate.
func NewStableOuterLeafRawResourceToken(spec rootpublication.StableResourceSpec) (*rootpublication.StableResourceToken, error) {
	if spec.Reachability != rootpublication.ReachabilityOuterLeafRawPointer {
		return nil, fmt.Errorf("%w: raw outer-leaf producer does not own reachability field %q", rootpublication.ErrUnresolvedResource, spec.Reachability)
	}
	return rootpublication.NewStableProducerResourceTokenForDomain(rootpublication.StableProducerOuterLeaf, spec, "authoritative")
}

// StableResourceRegistration describes the logical placement and immutable
// metadata attached to the writer's already-open segment. DiagnosticPath is
// informational and must be relative to the DB root; identity is always read
// from the pinned file handle.
type StableResourceRegistration struct {
	// MetadataOwner admits newly captured descriptors before their physical effects.
	MetadataOwner      *retainedalloc.Owner
	Kind               rootpublication.ResourceKind
	LogicalLane        string
	Generation         uint64
	DiagnosticPath     string
	Reachability       rootpublication.ReachabilityField
	Digest             [32]byte
	ExternalRIDs       []uint64
	ParentGeneration   uint64
	NamespaceOperation rootpublication.NamespaceOperation
	OldName            string
	NewName            string
	NamespaceParent    *os.File
	PinRegistry        *rootpublication.IdentityPinRegistry
}

// NewOuterLeafStableRegistration constructs only the producer's synchronous
// registration scratch. The caller retains/refunds charge after its last use;
// pending rotation owns an independent admitted copy before effects.
func NewOuterLeafStableRegistration(root, path string, lane uint32, parentGeneration uint64, operation rootpublication.NamespaceOperation, registry *rootpublication.IdentityPinRegistry, owner *retainedalloc.Owner) (StableResourceRegistration, uint64, error) {
	if owner == nil {
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return StableResourceRegistration{}, 0, err
		}
		if relative == "." || filepath.IsAbs(relative) {
			return StableResourceRegistration{}, 0, rootpublication.ErrResourceConflict
		}
		name := ""
		if operation != rootpublication.NamespaceNone {
			name = filepath.Base(path)
		}
		return StableResourceRegistration{Kind: rootpublication.ResourceOuterLeafLog, LogicalLane: fmt.Sprintf("outer-leaf-%d", lane), Generation: 0, DiagnosticPath: filepath.ToSlash(relative), Reachability: rootpublication.ReachabilityOuterLeafRawPointer, ParentGeneration: parentGeneration, NamespaceOperation: operation, NewName: name, PinRegistry: registry}, 0, nil
	}
	// Actual producers supply canonical absolute paths; validate without
	// allocation before slicing the existing producer-owned path.
	if !filepath.IsAbs(root) || !filepath.IsAbs(path) || !cleanStableRegistrationPath(root) || !cleanStableRegistrationPath(path) || !strings.HasPrefix(path, root) {
		return StableResourceRegistration{}, 0, rootpublication.ErrResourceConflict
	}
	offset := len(root)
	if root[len(root)-1] != filepath.Separator {
		if len(path) <= offset || path[offset] != filepath.Separator {
			return StableResourceRegistration{}, 0, rootpublication.ErrResourceConflict
		}
		offset++
	}
	if len(path) <= offset {
		return StableResourceRegistration{}, 0, rootpublication.ErrResourceConflict
	}
	relative := path[offset:]
	var laneBytes [32]byte
	v := append(laneBytes[:0], "outer-leaf-"...)
	v = strconv.AppendUint(v, uint64(lane), 10)
	charge := retainedalloc.AllocationCharge(uint64(len(v))) + retainedalloc.AllocationCharge(uint64(len(relative)))
	if err := owner.AddPending(charge); err != nil {
		return StableResourceRegistration{}, 0, err
	}
	var diagnostic string
	if filepath.Separator == '/' {
		diagnostic = strings.Clone(relative)
	} else {
		// A Builder owns one admitted backing even when relative contains no
		// separator; ReplaceAll could otherwise return a borrowed input alias.
		var builder strings.Builder
		builder.Grow(len(relative))
		for i := 0; i < len(relative); i++ {
			b := relative[i]
			if b == byte(filepath.Separator) {
				b = '/'
			}
			builder.WriteByte(b)
		}
		diagnostic = builder.String()
	}
	name := ""
	if operation != rootpublication.NamespaceNone {
		name = filepath.Base(diagnostic)
	}
	return StableResourceRegistration{MetadataOwner: owner, Kind: rootpublication.ResourceOuterLeafLog, LogicalLane: string(v), DiagnosticPath: diagnostic, Reachability: rootpublication.ReachabilityOuterLeafRawPointer, ParentGeneration: parentGeneration, NamespaceOperation: operation, NewName: name, PinRegistry: registry}, charge, nil
}
func cleanStableRegistrationPath(path string) bool {
	start := len(filepath.VolumeName(path)) + 1
	if len(path) == start {
		return true
	}
	for i := start; i <= len(path); i++ {
		if i < len(path) && path[i] != byte(filepath.Separator) {
			continue
		}
		part := path[start:i]
		if part == "" || part == "." || part == ".." {
			return false
		}
		start = i + 1
	}
	return true
}

// StableResourceRotation retains exact handles for the segment closed by a
// rotation and the new active segment. Callers transfer each token into a
// candidate builder or release the unused remainder.
type StableResourceRotation struct {
	releaseMu        sync.Mutex
	releaseAttempted bool
	releaseErr       error
	releaseFailure   StableRotationCleanupFailure
	Closed           *rootpublication.StableResourceToken
	Active           *rootpublication.StableResourceToken
	metadata         *retainedalloc.Owner
	metadataCharge   uint64
}

func (rotation *StableResourceRotation) TakeClosed() *rootpublication.StableResourceToken {
	if rotation == nil {
		return nil
	}
	token := rotation.Closed
	rotation.Closed = nil
	return token
}

func (rotation *StableResourceRotation) TakeActive() *rootpublication.StableResourceToken {
	if rotation == nil {
		return nil
	}
	token := rotation.Active
	rotation.Active = nil
	return token
}

func (rotation *StableResourceRotation) Release() { _ = rotation.ReleaseWithError() }

// ReleaseWithError consumes original token edges once and retains the same
// containing rotation until both selected physical completions succeed.
func (rotation *StableResourceRotation) ReleaseWithError() error {
	if rotation == nil {
		return nil
	}
	rotation.releaseMu.Lock()
	defer rotation.releaseMu.Unlock()
	if rotation.releaseAttempted {
		return rotation.releaseErr
	}
	rotation.releaseAttempted = true
	rotation.releaseFailure.rotation = rotation
	if rotation.Closed != nil {
		err := rotation.Closed.ReleaseWithError()
		if err == nil {
			rotation.Closed = nil
		} else {
			rotation.releaseFailure.causes[0] = err
		}
	}
	if rotation.Active != nil {
		err := rotation.Active.ReleaseWithError()
		if err == nil {
			rotation.Active = nil
		} else {
			rotation.releaseFailure.causes[1] = err
		}
	}
	if rotation.releaseFailure.causes[0] != nil || rotation.releaseFailure.causes[1] != nil {
		rotation.releaseErr = &rotation.releaseFailure
		if rotation.metadata != nil {
			rotation.metadata.CleanupFailed()
		}
		return rotation.releaseErr
	}
	owner, charge := rotation.metadata, rotation.metadataCharge
	rotation.metadata, rotation.metadataCharge = nil, 0
	if owner != nil {
		owner.RemovePending(charge)
	}
	return nil
}

// StableCreationNamespacePending reports whether the current segment was
// created by this writer and therefore requires NamespaceCreate evidence when
// it is captured. Existing-file opens return false; the subsequent token
// registration remains responsible for typed unsupported or uncertified
// failures.
func (w *Writer) StableCreationNamespacePending() (bool, error) {
	if w == nil || w.f == nil {
		return false, errors.New("valuelog: stable resource requires file-backed writer")
	}
	return w.creationProof != nil || w.creationUnsupported || w.creationUncertified, nil
}

// StableCreationNamespaceUncertified reports whether the current segment was
// created by this writer with its parent directory sync deferred (not yet
// certified into a creation proof).
func (w *Writer) StableCreationNamespaceUncertified() bool {
	return w != nil && w.f != nil && w.creationUncertified
}

// StableNamespaceParentGeneration returns the logical epoch derived from the
// exact retained parent directory handle used by stable creation and rotation.
func (w *Writer) StableNamespaceParentGeneration() (uint64, error) {
	if w == nil || w.stableParent == nil {
		if w != nil && w.stableParentErr != nil {
			return 0, w.stableParentErr
		}
		return 0, fmt.Errorf("%w: stable value-log parent unavailable", rootpublication.ErrUnresolvedResource)
	}
	return rootpublication.StableNamespaceParentGeneration(w.stableParent)
}

// CertifyStableCreationNamespace converts an exact relaxed-rotation successor
// into stable creation evidence before a stable caller appends bytes to it.
// The writer and its retained parent remain unchanged on failure, so a caller
// can retry without publishing an unreachable record.
func (w *Writer) CertifyStableCreationNamespace() error {
	if w == nil || w.f == nil {
		return errors.New("valuelog: stable resource requires file-backed writer")
	}
	if !w.creationUncertified {
		return nil
	}
	if w.stableParentErr != nil || w.stableParent == nil {
		if w.stableParentErr != nil {
			return fmt.Errorf("valuelog: stable parent unavailable: %w", w.stableParentErr)
		}
		return errors.New("valuelog: stable parent unavailable")
	}
	if w.creationProof != nil || w.creationUnsupported {
		return fmt.Errorf("%w: inconsistent uncertified value-log creation state", rootpublication.ErrResourceConflict)
	}
	proof, err := w.newStableCreationProof(w.stableParent, w.f, w.f.Name())
	if proof != nil {
		// The parent sync may have completed before an injected after-sync cut.
		// Retain that exact proof so retry does not repeat structural durability.
		w.creationProof = proof
		w.creationUncertified = false
	}
	return err
}

// StableResourceToken flushes accepted bytes and captures a duplicate of the
// current file descriptor. It does not fsync the file; publication owns the
// later FlushThrough/SyncThrough boundary on the token.
func (w *Writer) StableResourceToken(registration StableResourceRegistration) (*rootpublication.StableResourceToken, error) {
	if w == nil || w.f == nil {
		return nil, errors.New("valuelog: stable resource requires file-backed writer")
	}
	if err := w.bindStableResourcePinRegistry(&registration); err != nil {
		return nil, err
	}
	if err := w.Flush(); err != nil {
		return nil, err
	}
	return w.stableResourceTokenAfterFlush(registration)
}

func (w *Writer) stableResourceTokenAfterFlush(registration StableResourceRegistration) (*rootpublication.StableResourceToken, error) {
	return w.stableResourceTokenAfterFlushWithContentState(registration, false)
}

func (w *Writer) stableResourceTokenAfterFlushWithContentState(registration StableResourceRegistration, contentSynced bool) (*rootpublication.StableResourceToken, error) {
	if w == nil || w.f == nil {
		return nil, errors.New("valuelog: stable resource requires file-backed writer")
	}
	creationPending := w.creationProof != nil || w.creationUnsupported || w.creationUncertified
	if creationPending && registration.NamespaceOperation != rootpublication.NamespaceCreate {
		return nil, fmt.Errorf("%w: current value-log segment requires NamespaceCreate evidence", rootpublication.ErrNamespaceUnstable)
	}
	if registration.NamespaceOperation == rootpublication.NamespaceCreate && registration.NamespaceParent == nil {
		registration.NamespaceParent = w.stableParent
	}
	if registration.NamespaceOperation == rootpublication.NamespaceCreate && w.creationUnsupported {
		return nil, fmt.Errorf("%w: current value-log segment creation cannot be certified on this platform", rootpublication.ErrNamespacePersistenceUnsupported)
	}
	var namespace *rootpublication.StableNamespaceToken
	var err error
	if registration.NamespaceOperation == rootpublication.NamespaceCreate {
		if w.creationProof == nil {
			if w.stableResourcePins != nil && !w.creationUnsupported {
				if w.creationUncertified {
					return nil, fmt.Errorf("%w: asynchronously created value-log segment has no stable namespace proof", rootpublication.ErrUnresolvedResource)
				}
				return nil, fmt.Errorf("%w: existing value-log segment has no creation namespace proof", rootpublication.ErrUnresolvedResource)
			}
			namespace, err = stableValueLogNamespaceToken(w.f, registration)
		} else {
			parent := registration.NamespaceParent
			if parent == nil {
				parent = w.stableParent
			}
			name := registration.NewName
			if name == "" {
				name = filepath.Base(w.f.Name())
			}
			if registration.MetadataOwner != nil {
				namespace, err = captureSelectedValueLogNamespace(w.creationProof, w.f, registration)
			} else {
				namespace, err = bindRetainedValueLogStableNamespaceCreationProof(w.creationProof, parent, registration.ParentGeneration, name, filepath.Dir(registration.DiagnosticPath))
			}
		}
	} else {
		namespace, err = stableValueLogNamespaceToken(w.f, registration)
	}
	if err != nil {
		return nil, err
	}
	defer namespace.Release()
	return stableValueLogResourceToken(w.f, w.fileID, registration, namespace, contentSynced)
}

func stableValueLogResourceToken(file *os.File, fileID uint32, registration StableResourceRegistration, namespace *rootpublication.StableNamespaceToken, contentSynced bool) (*rootpublication.StableResourceToken, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	var frontier rootpublication.DurableFrontier
	if registration.MetadataOwner != nil {
		scratch, e := rootpublication.AcquireRIDFrontierMetadata(registration.MetadataOwner, registration.ExternalRIDs)
		if e != nil {
			return nil, e
		}
		defer scratch.Close()
		frontier = scratch.Frontier()
	} else {
		frontier = rootpublication.NewRIDFrontier(registration.ExternalRIDs)
	}
	frontier.Bytes = uint64(info.Size())
	domain, kind, _, err := stableValueLogProducerPolicy(registration.Reachability)
	if err != nil {
		return nil, err
	}
	if registration.Kind != "" && registration.Kind != kind {
		return nil, fmt.Errorf("%w: valuelog field %q requires kind %q, got %q", rootpublication.ErrResourceConflict, registration.Reachability, kind, registration.Kind)
	}
	spec := rootpublication.StableResourceSpec{
		MetadataOwner: registration.MetadataOwner, Kind: kind, LogicalLane: registration.LogicalLane,
		ResourceID: strconv.FormatUint(uint64(fileID), 10), Generation: registration.Generation,
		DiagnosticPath: registration.DiagnosticPath, File: file, Frontier: frontier,
		Digest: registration.Digest, Reachability: registration.Reachability, Namespace: namespace,
		ContentSynced: contentSynced, PinRegistry: registration.PinRegistry,
	}
	switch domain {
	case rootpublication.StableProducerValueLog:
		return NewStableValueLogResourceToken(spec)
	case rootpublication.StableProducerOuterLeaf:
		return NewStableOuterLeafRawResourceToken(spec)
	default:
		return nil, fmt.Errorf("%w: unsupported valuelog producer domain %q", rootpublication.ErrUnresolvedResource, domain)
	}
}

// stableValueLogProducerPolicy is deliberately independent of the generic
// inventory lookup. This writer family may pin only its three exact-handle
// products; a foreign registerable field must fail instead of echoing that
// field's generic policy back into the checked constructor.
func stableValueLogProducerPolicy(field rootpublication.ReachabilityField) (rootpublication.StableProducerDomain, rootpublication.ResourceKind, string, error) {
	switch field {
	case rootpublication.ReachabilityValueLogPointer:
		return rootpublication.StableProducerValueLog, rootpublication.ResourceValueLog, "authoritative", nil
	case rootpublication.ReachabilityOuterLeafRawPointer:
		return rootpublication.StableProducerOuterLeaf, rootpublication.ResourceOuterLeafLog, "authoritative", nil
	case rootpublication.ReachabilityCommandWALExternalRIDFence:
		return rootpublication.StableProducerValueLog, rootpublication.ResourceCommandWALExternalRID, "authoritative-transitive", nil
	default:
		return "", "", "", fmt.Errorf("%w: valuelog producer does not own reachability field %q", rootpublication.ErrUnresolvedResource, field)
	}
}

// Selected metadata is independently admitted while the writer retains its
// original creation proof/namespace/deletion authority. Match the actual parent
// and child before constructing the new descriptor; no foreign name is repaired.
func captureSelectedValueLogNamespace(proof *rootpublication.StableNamespaceCreationProof, file *os.File, registration StableResourceRegistration) (*rootpublication.StableNamespaceToken, error) {
	if registration.MetadataOwner == nil || registration.NamespaceOperation != rootpublication.NamespaceCreate ||
		registration.NamespaceParent == nil || registration.PinRegistry == nil {
		return nil, rootpublication.ErrResourceOwnership
	}
	generation, err := rootpublication.StableNamespaceParentGeneration(registration.NamespaceParent)
	if err != nil {
		return nil, err
	}
	if generation != registration.ParentGeneration {
		return nil, rootpublication.ErrResourceConflict
	}
	name := registration.NewName
	if name == "" {
		name = filepath.Base(file.Name())
	}
	if err := rootpublication.ValidateStableChildLink(registration.NamespaceParent, file, name); err != nil {
		return nil, err
	}
	token, err := proof.BindWithMetadata(registration.NamespaceParent, registration.ParentGeneration, name, filepath.Dir(registration.DiagnosticPath), registration.MetadataOwner)
	if err != nil {
		return nil, err
	}
	if err = token.BindCleanupRegistry(registration.PinRegistry); err != nil {
		token.Release()
		return nil, err
	}
	return token, nil
}

func stableValueLogNamespaceToken(file *os.File, registration StableResourceRegistration) (*rootpublication.StableNamespaceToken, error) {
	// This fresh captured-segment route has no selected rename producer. Refuse
	// unsupported selected namespace work before any physical/admission effect;
	// nil-owner writer and rotation producers preserve their existing semantics.
	if registration.MetadataOwner != nil && registration.NamespaceOperation != rootpublication.NamespaceNone {
		return nil, rootpublication.ErrResourceOwnership
	}
	if registration.NamespaceOperation == rootpublication.NamespaceNone {
		return nil, nil
	}
	if registration.NamespaceParent == nil {
		return nil, fmt.Errorf("%w: valuelog namespace operation requires exact parent handle", rootpublication.ErrUnresolvedResource)
	}
	newName := registration.NewName
	if newName == "" {
		if registration.NamespaceOperation == rootpublication.NamespaceRename {
			return nil, fmt.Errorf("%w: valuelog rename requires exact new name", rootpublication.ErrUnresolvedResource)
		}
		newName = filepath.Base(file.Name())
	}
	if filepath.Base(newName) != newName {
		return nil, fmt.Errorf("%w: valuelog namespace name must be a base name", rootpublication.ErrUnresolvedResource)
	}
	namespace, err := newValueLogStableNamespaceToken(rootpublication.StableNamespaceSpec{
		Parent: registration.NamespaceParent, LinkedResource: file, ParentGeneration: registration.ParentGeneration,
		Operation: registration.NamespaceOperation, OldName: registration.OldName,
		NewName: newName, DiagnosticPath: filepath.Dir(registration.DiagnosticPath),
	})
	if err != nil {
		return nil, err
	}
	if err := namespace.Stabilize(); err != nil {
		namespace.Release()
		return nil, err
	}
	return namespace, nil
}

func openStableValueLogFile(parent *os.File, path string) (*os.File, error) {
	return rootpublication.OpenStableChildFile(parent, filepath.Base(path), os.O_RDWR|os.O_APPEND|os.O_CREATE|os.O_EXCL, 0o600)
}

func pendingValueLogFailure(parent, file *os.File, path string, err error) error {
	return errors.Join(err, rootpublication.ValidateStableChildLink(parent, file, filepath.Base(path)))
}

// RotateToWithStableResources pins the flushed old segment before writer state
// switches, attaching any retained proof from its original creation without a
// second directory sync. It then pins the newly-created active segment after
// that segment's namespace operation has been made persistent.
func (w *Writer) RotateToWithStableResources(path string, fileID uint32, syncCurrent bool, closed, active StableResourceRegistration) (*StableResourceRotation, error) {
	if w != nil && (w.closeAttempted || w.failedPredecessor.failed || (w.pendingStableSuccessor != nil && w.pendingStableSuccessor.failStop)) {
		return nil, fmt.Errorf("%w: value-log stable rotation stopped after old-writer close failure", rootpublication.ErrResourceOwnership)
	}
	if w == nil || w.f == nil {
		return nil, errors.New("valuelog: stable rotation requires file-backed writer")
	}
	if w.creationUncertified {
		return nil, fmt.Errorf("%w: asynchronously created current segment cannot enter a stable rotation", rootpublication.ErrUnresolvedResource)
	}
	if active.NamespaceOperation != rootpublication.NamespaceCreate {
		return nil, fmt.Errorf("%w: stable rotation creates its successor and requires active namespace operation %q, got %q",
			rootpublication.ErrNamespaceUnstable, rootpublication.NamespaceCreate, active.NamespaceOperation)
	}
	if w.stableParentErr != nil || w.stableParent == nil {
		if w.stableParentErr != nil {
			return nil, fmt.Errorf("valuelog: stable parent unavailable: %w", w.stableParentErr)
		}
		return nil, errors.New("valuelog: stable parent unavailable")
	}
	if closed.MetadataOwner != active.MetadataOwner {
		return nil, rootpublication.ErrResourceOwnership
	}
	// Registration inputs remain synchronous borrows. Only the pending successor
	// persists them, and its constructor independently copies/admit them.
	var rotationCharge uint64
	if active.MetadataOwner != nil {
		rotationCharge = retainedalloc.AllocationCharge(uint64(unsafe.Sizeof(StableResourceRotation{})))
		if err := active.MetadataOwner.AddPending(rotationCharge); err != nil {
			return nil, err
		}
	}
	transferred := false
	defer func() {
		if !transferred && rotationCharge != 0 {
			active.MetadataOwner.RemovePending(rotationCharge)
		}
	}()
	if err := w.bindStableResourcePinRegistry(&closed); err != nil {
		return nil, err
	}
	if err := w.bindStableResourcePinRegistry(&active); err != nil {
		return nil, err
	}
	normalizedActive, err := normalizeStableValueLogActiveRegistration(w.stableParent, path, active)
	if err != nil {
		return nil, err
	}
	if w.creationProof != nil || w.creationUnsupported || w.creationUncertified {
		switch closed.NamespaceOperation {
		case rootpublication.NamespaceNone:
			closed.NamespaceOperation = rootpublication.NamespaceCreate
		case rootpublication.NamespaceCreate:
		default:
			return nil, fmt.Errorf("%w: current value-log segment creation requires NamespaceCreate evidence", rootpublication.ErrNamespaceUnstable)
		}
		if closed.ParentGeneration == 0 {
			closed.ParentGeneration = normalizedActive.ParentGeneration
		}
	}
	if pending := w.pendingStableSuccessor; pending != nil {
		if pending.parent != w.stableParent || pending.path != path || pending.fileID != fileID ||
			!sameStableResourceRegistration(pending.active, normalizedActive) {
			return nil, errors.Join(rootpublication.ErrResourceOwnership,
				fmt.Errorf("%w: stable value-log retry does not match the pending exact successor", rootpublication.ErrResourceConflict))
		}
	}
	if err := w.Flush(); err != nil {
		return nil, err
	}
	if syncCurrent {
		if err := w.syncFile(); err != nil {
			return nil, err
		}
	}
	closedToken, err := w.stableResourceTokenAfterFlushWithContentState(closed, syncCurrent)
	if err != nil {
		return nil, err
	}
	pending := w.pendingStableSuccessor
	if pending == nil {
		pending, err = newPendingStableSuccessor(w.stableParent, path, fileID, normalizedActive, w.metadata)
		if err != nil {
			w.releaseUnusedStableToken(closedToken)
			return nil, err
		}
		w.pendingStableSuccessor = pending
		// A different existing producer owner must reserve its successor's actual
		// file contribution before that physical file is allocated.
		if w.metadata != nil && w.metadata != pending.metadata {
			if err = w.metadata.AddPending(pending.fileMetadataCharge); err != nil {
				pending.disposeMetadata()
				w.pendingStableSuccessor = nil
				w.releaseUnusedStableToken(closedToken)
				return nil, err
			}
			pending.writerFileReserve = pending.fileMetadataCharge
			w.metadataCharge += pending.writerFileReserve
		}
		prepared, openErr := openStableValueLogFile(w.stableParent, path)
		if openErr != nil {
			pending.file = prepared
			w.closeMu.Lock()
			cleanupErr := w.disposePendingSuccessorLocked()
			w.closeMu.Unlock()
			w.releaseUnusedStableToken(closedToken)
			return nil, errors.Join(openErr, cleanupErr)
		}
		pending.file = prepared
		preparedIdentity, observeErr := observeStableWriterFile(prepared, w.stableResourcePins)
		if observeErr != nil {
			validateErr := rootpublication.ValidateStableChildLink(w.stableParent, prepared, filepath.Base(path))
			closeErr := prepared.Close()
			var removeErr, syncErr error
			if validateErr == nil {
				removeErr = rootpublication.RemoveStableChildFile(w.stableParent, filepath.Base(path))
				syncErr = stableio.SyncDirectory(w.stableParent)
			}
			pending.failure.add(validateErr)
			pending.failure.add(closeErr)
			pending.failure.add(removeErr)
			pending.failure.add(syncErr)
			if closeErr == nil {
				pending.file = nil
			}
			pending.cleanupAttempted = true
			pending.failStop = pending.failure.count != 0
			w.closeMu.Lock()
			for _, actual := range []error{validateErr, closeErr, removeErr, syncErr} {
				w.addCleanupFailureLocked(actual)
			}
			if pending.failure.count == 0 {
				w.refundPendingWriterReserveLocked(pending)
				pending.disposeMetadata()
				w.pendingStableSuccessor = nil
			} else {
				pending.disposeMetadata()
			}
			cleanupErr := w.closeErr
			w.closeMu.Unlock()
			w.releaseUnusedStableToken(closedToken)
			return nil, errors.Join(observeErr, cleanupErr)
		}
		pending.stableIdentity = preparedIdentity
		pending.stableObserved = w.stableResourcePins != nil
		w.pendingStableSuccessor = pending
	}
	prepared := pending.file
	if !pending.observerEmitted {
		pending.observerEmitted = true
		if observeErr := durabilitycut.EmitNamespace(durabilitycut.NamespaceCreate, segmentNamespaceResource(path), filepath.Dir(path), "", path); observeErr != nil {
			w.releaseUnusedStableToken(closedToken)
			return nil, pendingValueLogFailure(w.stableParent, prepared, path, observeErr)
		}
	}
	if pending.creationProof == nil {
		proof, proofErr := w.newStableCreationProof(w.stableParent, prepared, pending.path, pending.metadata)
		pending.creationProof = proof
		if proofErr != nil {
			w.releaseUnusedStableToken(closedToken)
			return nil, pendingValueLogFailure(w.stableParent, prepared, path, proofErr)
		}
	}
	preparedInfo, err := prepared.Stat()
	if err != nil {
		w.releaseUnusedStableToken(closedToken)
		return nil, pendingValueLogFailure(w.stableParent, prepared, path, err)
	}
	var namespace *rootpublication.StableNamespaceToken
	if normalizedActive.MetadataOwner != nil {
		namespace, err = captureSelectedValueLogNamespace(pending.creationProof, prepared, normalizedActive)
	} else {
		namespace, err = bindValueLogStableNamespaceCreationProof(pending.creationProof, normalizedActive.NamespaceParent, normalizedActive.ParentGeneration,
			normalizedActive.NewName, filepath.Dir(normalizedActive.DiagnosticPath))
	}
	if err != nil {
		w.releaseUnusedStableToken(closedToken)
		return nil, pendingValueLogFailure(w.stableParent, prepared, path, err)
	}
	activeToken, err := stableValueLogResourceToken(prepared, fileID, normalizedActive, namespace, false)
	namespace.Release()
	if err != nil {
		w.releaseUnusedStableToken(closedToken)
		return nil, err
	}
	// Move the original predecessor before any destructive action. The parent
	// is shared with the exact successor; it remains the current Writer operand.
	w.failedPredecessor = writerPredecessor{file: w.f, proof: w.creationProof, custody: w.creationProofCustody, identity: w.stableResourceIdentity, observed: w.stableResourceObserved, fileCharge: w.fileMetadataCharge}
	w.f, w.creationProof, w.creationProofCustody = nil, nil, nil
	w.stableResourceIdentity = rootpublication.StableIdentity{}
	w.stableResourceObserved = false
	w.closeMu.Lock()
	retireErr := w.disposePredecessorLocked()
	w.closeMu.Unlock()
	if retireErr != nil {
		pending.failStop = true
		w.releaseUnusedStableToken(activeToken)
		w.releaseUnusedStableToken(closedToken)
		return nil, retireErr
	}
	w.f = prepared
	if w.metadata != nil && w.metadata == pending.metadata {
		w.metadataCharge += pending.fileMetadataCharge
		pending.metadataCharge -= pending.fileMetadataCharge
	}
	w.fileMetadataCharge = pending.fileMetadataCharge
	pending.writerFileReserve = 0 // already belongs to the installed Writer
	pending.file = nil
	w.creationProof = pending.creationProof
	w.creationProofCustody = pending.cleanup
	pending.cleanup = nil
	pending.creationProof = nil
	w.creationUnsupported, w.creationUncertified = false, false
	w.bw = nil
	w.size = preparedInfo.Size()
	w.writtenFileBytes = w.size
	w.writebackBytes = w.size
	w.fileID = fileID
	w.appendMax = defaultBufferSize
	w.appendBuf = w.appendBuf[:0]
	w.trimTransientScratchBuffers()
	if pending.stableObserved {
		w.stableResourceIdentity = pending.stableIdentity
		w.stableResourceObserved = true
		pending.stableObserved = false
	}
	pending.disposeMetadata()
	w.pendingStableSuccessor = nil
	transferred = true
	return &StableResourceRotation{Closed: closedToken, Active: activeToken, metadata: active.MetadataOwner, metadataCharge: rotationCharge}, nil
}
