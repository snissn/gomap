package db

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/snissn/gomap/TreeDB/internal/durabilitycut"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
	"github.com/snissn/gomap/TreeDB/page"
)

const (
	leafGenerationManifestFileName = "manifest.json"
	leafGenerationManifestVersion  = 2

	leafGenerationStateWritable = "writable"
	leafGenerationStateSealed   = "sealed"
	leafGenerationStateRetiring = "retiring"
	leafGenerationStateDeleted  = "deleted"
)

// ErrLeafGenerationManifestIncompatible reports an on-disk split-leaf
// manifest version or revision that this pre-alpha binary will not migrate.
var ErrLeafGenerationManifestIncompatible = errors.New("treedb: incompatible leaf generation manifest")

type leafGenerationManifest struct {
	Version             int                    `json:"version"`
	ManifestRevision    uint64                 `json:"manifest_revision"`
	CurrentGenerationID uint64                 `json:"current_generation_id"`
	NextGenerationID    uint64                 `json:"next_generation_id"`
	Generations         []leafGenerationRecord `json:"generations"`
}

type leafGenerationRecord struct {
	GenerationID       uint64   `json:"generation_id"`
	State              string   `json:"state"`
	FileIDs            []uint32 `json:"file_ids,omitempty"`
	CreatedCommitSeq   uint64   `json:"created_commit_seq,omitempty"`
	SealedCommitSeq    uint64   `json:"sealed_commit_seq,omitempty"`
	RetiredCommitSeq   uint64   `json:"retired_commit_seq,omitempty"`
	DeletedCommitSeq   uint64   `json:"deleted_commit_seq,omitempty"`
	PublishedCommitSeq uint64   `json:"published_commit_seq,omitempty"`
}

func leafGenerationManifestPath(leafDir string) string {
	if leafDir == "" {
		return ""
	}
	return filepath.Join(leafDir, leafGenerationManifestFileName)
}

func newLeafGenerationManifest(commitSeq uint64) *leafGenerationManifest {
	return &leafGenerationManifest{
		Version:             leafGenerationManifestVersion,
		ManifestRevision:    0,
		CurrentGenerationID: 1,
		NextGenerationID:    2,
		Generations: []leafGenerationRecord{{
			GenerationID:       1,
			State:              leafGenerationStateWritable,
			CreatedCommitSeq:   commitSeq,
			PublishedCommitSeq: commitSeq,
		}},
	}
}

func (m *leafGenerationManifest) currentGenerationIndex() int {
	if m == nil {
		return -1
	}
	for i := range m.Generations {
		if m.Generations[i].GenerationID == m.CurrentGenerationID {
			return i
		}
	}
	return -1
}

func (m *leafGenerationManifest) registerCurrentGenerationFileID(fileID uint32, commitSeq uint64) (bool, error) {
	if m == nil {
		return false, errors.New("treedb: leaf generation manifest is nil")
	}
	if fileID == 0 {
		return false, errors.New("treedb: leaf generation file_id must be non-zero")
	}
	idx := m.currentGenerationIndex()
	if idx < 0 {
		return false, fmt.Errorf("treedb: %s current_generation_id %d not found in generations", leafGenerationManifestFileName, m.CurrentGenerationID)
	}
	gen := &m.Generations[idx]
	if gen.State != leafGenerationStateWritable {
		return false, fmt.Errorf("treedb: current generation %d is not writable (state=%q)", gen.GenerationID, gen.State)
	}
	for _, existingGen := range m.Generations {
		if existingGen.State == leafGenerationStateDeleted {
			continue
		}
		for _, existing := range existingGen.FileIDs {
			if existing == fileID {
				return false, nil
			}
		}
	}
	if len(gen.FileIDs) == 0 {
		gen.FileIDs = append(gen.FileIDs, fileID)
		if commitSeq > gen.PublishedCommitSeq {
			gen.PublishedCommitSeq = commitSeq
		}
		return true, nil
	}

	maxID := uint64(0)
	for i := range m.Generations {
		if m.Generations[i].GenerationID > maxID {
			maxID = m.Generations[i].GenerationID
		}
	}
	if m.NextGenerationID <= maxID {
		m.NextGenerationID = maxID + 1
	}
	newID := m.NextGenerationID
	m.NextGenerationID++
	gen.State = leafGenerationStateSealed
	if commitSeq > gen.SealedCommitSeq {
		gen.SealedCommitSeq = commitSeq
	}
	if commitSeq > gen.PublishedCommitSeq {
		gen.PublishedCommitSeq = commitSeq
	}
	m.CurrentGenerationID = newID
	m.Generations = append(m.Generations, leafGenerationRecord{
		GenerationID:       newID,
		State:              leafGenerationStateWritable,
		FileIDs:            []uint32{fileID},
		CreatedCommitSeq:   commitSeq,
		PublishedCommitSeq: commitSeq,
	})
	return true, nil
}

func (m *leafGenerationManifest) sealCurrentGeneration(commitSeq uint64) ([]uint32, bool, error) {
	if m == nil {
		return nil, false, errors.New("treedb: leaf generation manifest is nil")
	}
	idx := m.currentGenerationIndex()
	if idx < 0 {
		return nil, false, fmt.Errorf("treedb: %s current_generation_id %d not found in generations", leafGenerationManifestFileName, m.CurrentGenerationID)
	}
	gen := &m.Generations[idx]
	if gen.State != leafGenerationStateWritable {
		return nil, false, fmt.Errorf("treedb: current generation %d is not writable (state=%q)", gen.GenerationID, gen.State)
	}
	if len(gen.FileIDs) == 0 {
		return nil, false, nil
	}
	maxID := uint64(0)
	for i := range m.Generations {
		if m.Generations[i].GenerationID > maxID {
			maxID = m.Generations[i].GenerationID
		}
	}
	if m.NextGenerationID <= maxID {
		m.NextGenerationID = maxID + 1
	}
	newID := m.NextGenerationID
	m.NextGenerationID++
	gen.State = leafGenerationStateSealed
	if commitSeq > gen.SealedCommitSeq {
		gen.SealedCommitSeq = commitSeq
	}
	if commitSeq > gen.PublishedCommitSeq {
		gen.PublishedCommitSeq = commitSeq
	}
	m.CurrentGenerationID = newID
	m.Generations = append(m.Generations, leafGenerationRecord{
		GenerationID:       newID,
		State:              leafGenerationStateWritable,
		CreatedCommitSeq:   commitSeq,
		PublishedCommitSeq: commitSeq,
	})
	return append([]uint32(nil), gen.FileIDs...), true, nil
}

func (m *leafGenerationManifest) appendRecoveredSealedGenerationFileID(fileID uint32, commitSeq uint64) (bool, error) {
	if m == nil {
		return false, errors.New("treedb: leaf generation manifest is nil")
	}
	if fileID == 0 {
		return false, errors.New("treedb: leaf generation file_id must be non-zero")
	}
	for _, gen := range m.Generations {
		if gen.State == leafGenerationStateDeleted {
			continue
		}
		for _, existing := range gen.FileIDs {
			if existing == fileID {
				return false, nil
			}
		}
	}
	maxID := uint64(0)
	for i := range m.Generations {
		if m.Generations[i].GenerationID > maxID {
			maxID = m.Generations[i].GenerationID
		}
	}
	if m.NextGenerationID <= maxID {
		m.NextGenerationID = maxID + 1
	}
	newID := m.NextGenerationID
	m.NextGenerationID++
	m.Generations = append(m.Generations, leafGenerationRecord{
		GenerationID:       newID,
		State:              leafGenerationStateSealed,
		FileIDs:            []uint32{fileID},
		CreatedCommitSeq:   commitSeq,
		SealedCommitSeq:    commitSeq,
		PublishedCommitSeq: commitSeq,
	})
	return true, nil
}

func (m *leafGenerationManifest) currentGenerationMaxRecoveredSeq() uint32 {
	if m == nil {
		return 0
	}
	idx := m.currentGenerationIndex()
	if idx < 0 {
		return 0
	}
	return maxLeafGenerationFileSeq(m.Generations[idx].FileIDs)
}

func (m *leafGenerationManifest) maxNonDeletedRecoveredSeq() uint32 {
	if m == nil {
		return 0
	}
	maxSeq := uint32(0)
	for i := range m.Generations {
		gen := m.Generations[i]
		if gen.State == leafGenerationStateDeleted {
			continue
		}
		if seq := maxLeafGenerationFileSeq(gen.FileIDs); seq > maxSeq {
			maxSeq = seq
		}
	}
	return maxSeq
}

func (m *leafGenerationManifest) hasNonDeletedFileID(fileID uint32) bool {
	if m == nil || fileID == 0 {
		return false
	}
	for _, gen := range m.Generations {
		if gen.State == leafGenerationStateDeleted {
			continue
		}
		for _, existing := range gen.FileIDs {
			if existing == fileID {
				return true
			}
		}
	}
	return false
}

func maxLeafGenerationFileSeq(fileIDs []uint32) uint32 {
	maxSeq := uint32(0)
	for _, rawFileID := range fileIDs {
		if rawFileID == 0 {
			continue
		}
		_, seq := valuelog.DecodeSegmentID(rawFileID)
		if seq > maxSeq {
			maxSeq = seq
		}
	}
	return maxSeq
}

func (m *leafGenerationManifest) clone() *leafGenerationManifest {
	if m == nil {
		return nil
	}
	out := &leafGenerationManifest{
		Version:             m.Version,
		ManifestRevision:    m.ManifestRevision,
		CurrentGenerationID: m.CurrentGenerationID,
		NextGenerationID:    m.NextGenerationID,
		Generations:         make([]leafGenerationRecord, len(m.Generations)),
	}
	copy(out.Generations, m.Generations)
	for i := range out.Generations {
		if len(m.Generations[i].FileIDs) == 0 {
			continue
		}
		out.Generations[i].FileIDs = append([]uint32(nil), m.Generations[i].FileIDs...)
	}
	return out
}

func validatePersistedLeafGenerationManifest(m *leafGenerationManifest) error {
	if m == nil {
		return fmt.Errorf("%w: nil manifest", ErrLeafGenerationManifestIncompatible)
	}
	if m.Version != leafGenerationManifestVersion {
		return fmt.Errorf("%w: version=%d want=%d", ErrLeafGenerationManifestIncompatible, m.Version, leafGenerationManifestVersion)
	}
	if m.ManifestRevision == 0 {
		return fmt.Errorf("%w: manifest_revision must be non-zero", ErrLeafGenerationManifestIncompatible)
	}
	if err := validateLeafGenerationManifest(m); err != nil {
		return fmt.Errorf("%w: %v", ErrLeafGenerationManifestIncompatible, err)
	}
	return nil
}

func validateLeafGenerationManifest(m *leafGenerationManifest) error {
	if m == nil {
		return errors.New("treedb: leaf generation manifest is nil")
	}
	if m.Version != leafGenerationManifestVersion {
		return fmt.Errorf("treedb: unsupported %s version %d", leafGenerationManifestFileName, m.Version)
	}
	if m.CurrentGenerationID == 0 {
		return fmt.Errorf("treedb: %s current_generation_id must be non-zero", leafGenerationManifestFileName)
	}
	if m.NextGenerationID == 0 {
		return fmt.Errorf("treedb: %s next_generation_id must be non-zero", leafGenerationManifestFileName)
	}
	if len(m.Generations) == 0 {
		return fmt.Errorf("treedb: %s must contain at least one generation", leafGenerationManifestFileName)
	}

	currentFound := false
	writableCount := 0
	maxID := uint64(0)
	for i := range m.Generations {
		gen := m.Generations[i]
		if gen.GenerationID == 0 {
			return fmt.Errorf("treedb: %s generation[%d] has zero generation_id", leafGenerationManifestFileName, i)
		}
		for j := 0; j < i; j++ {
			if m.Generations[j].GenerationID == gen.GenerationID {
				return fmt.Errorf("treedb: %s generation_id %d appears more than once", leafGenerationManifestFileName, gen.GenerationID)
			}
		}
		if gen.GenerationID > maxID {
			maxID = gen.GenerationID
		}
		switch gen.State {
		case leafGenerationStateWritable, leafGenerationStateSealed, leafGenerationStateRetiring, leafGenerationStateDeleted:
		default:
			return fmt.Errorf("treedb: %s generation[%d] has unsupported state %q", leafGenerationManifestFileName, i, gen.State)
		}
		if gen.State == leafGenerationStateWritable {
			writableCount++
		}
		if gen.GenerationID == m.CurrentGenerationID {
			currentFound = true
			if gen.State != leafGenerationStateWritable {
				return fmt.Errorf("treedb: %s current_generation_id %d must be writable, got %q", leafGenerationManifestFileName, m.CurrentGenerationID, gen.State)
			}
		}
	}
	if !currentFound {
		return fmt.Errorf("treedb: %s current_generation_id %d not found in generations", leafGenerationManifestFileName, m.CurrentGenerationID)
	}
	if writableCount != 1 {
		return fmt.Errorf("treedb: %s must contain exactly one writable generation, got %d", leafGenerationManifestFileName, writableCount)
	}
	if m.NextGenerationID <= maxID {
		return fmt.Errorf("treedb: %s next_generation_id %d must be greater than existing generation ids (max=%d)", leafGenerationManifestFileName, m.NextGenerationID, maxID)
	}
	return nil
}

type leafGenerationPendingFile struct {
	rawFileID uint32
	commitSeq uint64
}

func rawLeafGenerationFileID(fileID uint32) (uint32, bool) {
	rawFileID := page.ValueLogSegmentID(fileID)
	if rawFileID == 0 {
		return 0, false
	}
	return rawFileID, true
}

func (db *DB) queueLeafGenerationWritableFileID(fileID uint32) {
	db.queueLeafGenerationWritableFileIDAtCommit(fileID, 0)
}

func (db *DB) queueLeafGenerationWritableFileIDAtCommit(fileID uint32, commitSeq uint64) {
	// Writer registration can overlap manifest publication. The layout is
	// fixed at open; the pending inventory has its own lock below.
	if db == nil || !db.indexOuterLeavesInValueLog {
		return
	}
	rawFileID, ok := rawLeafGenerationFileID(fileID)
	if !ok {
		return
	}
	db.leafGenerationPendingMu.Lock()
	if db.leafGenerationPendingSet == nil {
		db.leafGenerationPendingSet = make(map[uint32]struct{})
	}
	if db.leafGenerationPendingCommitSeq == nil {
		db.leafGenerationPendingCommitSeq = make(map[uint32]uint64)
	}
	if _, exists := db.leafGenerationPendingSet[rawFileID]; !exists {
		db.leafGenerationPendingSet[rawFileID] = struct{}{}
		db.leafGenerationPendingFileIDs = append(db.leafGenerationPendingFileIDs, rawFileID)
	}
	if commitSeq > 0 {
		if existing := db.leafGenerationPendingCommitSeq[rawFileID]; existing == 0 || commitSeq < existing {
			db.leafGenerationPendingCommitSeq[rawFileID] = commitSeq
		}
	}
	db.leafGenerationPendingMu.Unlock()
}

func (db *DB) snapshotLeafGenerationPendingFileIDs(currentFileID uint32) []leafGenerationPendingFile {
	pending, _ := db.snapshotLeafGenerationPendingFileIDsWithLimit(currentFileID, -1)
	return pending
}

func (db *DB) snapshotLeafGenerationPendingFileIDsWithLimit(currentFileID uint32, maxPending int) ([]leafGenerationPendingFile, error) {
	if db == nil {
		return nil, nil
	}
	currentRawFileID, _ := rawLeafGenerationFileID(currentFileID)
	db.leafGenerationPendingMu.Lock()
	defer db.leafGenerationPendingMu.Unlock()
	// Registration does not hold the ordered publication lock. Reject under
	// the owner lock before allocating the pending-ID snapshot.
	pendingCount := len(db.leafGenerationPendingFileIDs)
	if currentRawFileID != 0 {
		if _, exists := db.leafGenerationPendingSet[currentRawFileID]; !exists {
			pendingCount++
		}
	}
	if maxPending >= 0 && pendingCount > maxPending {
		return nil, fmt.Errorf("treedb: pending leaf-generation IDs exceed prepared publication limit %d", maxPending)
	}
	if len(db.leafGenerationPendingFileIDs) == 0 && currentRawFileID == 0 {
		return nil, nil
	}
	out := make([]leafGenerationPendingFile, 0, pendingCount)
	for _, rawFileID := range db.leafGenerationPendingFileIDs {
		out = append(out, leafGenerationPendingFile{
			rawFileID: rawFileID,
			commitSeq: db.leafGenerationPendingCommitSeq[rawFileID],
		})
	}
	if currentRawFileID != 0 {
		if _, exists := db.leafGenerationPendingSet[currentRawFileID]; !exists {
			out = append(out, leafGenerationPendingFile{rawFileID: currentRawFileID})
		}
	}
	return out, nil
}

func (db *DB) clearLeafGenerationPendingFileIDs(fileIDs []uint32) {
	if db == nil || len(fileIDs) == 0 {
		return
	}
	db.leafGenerationPendingMu.Lock()
	defer db.leafGenerationPendingMu.Unlock()
	if len(db.leafGenerationPendingFileIDs) == 0 || len(db.leafGenerationPendingSet) == 0 {
		return
	}
	remove := make(map[uint32]struct{}, len(fileIDs))
	for _, fileID := range fileIDs {
		if fileID == 0 {
			continue
		}
		remove[fileID] = struct{}{}
		delete(db.leafGenerationPendingSet, fileID)
		delete(db.leafGenerationPendingCommitSeq, fileID)
	}
	dst := db.leafGenerationPendingFileIDs[:0]
	for _, fileID := range db.leafGenerationPendingFileIDs {
		if _, drop := remove[fileID]; drop {
			continue
		}
		if _, keep := db.leafGenerationPendingSet[fileID]; !keep {
			continue
		}
		dst = append(dst, fileID)
	}
	db.leafGenerationPendingFileIDs = dst
}

func (db *DB) noteLeafGenerationPendingFileIDs(currentFileID uint32, commitSeq uint64) error {
	if db == nil {
		return nil
	}
	if currentFileID == 0 {
		db.leafGenerationPendingMu.Lock()
		empty := len(db.leafGenerationPendingFileIDs) == 0
		db.leafGenerationPendingMu.Unlock()
		if empty {
			return nil
		}
	}
	db.durablePublishMu.Lock()
	defer db.durablePublishMu.Unlock()
	// An in-flight successor can consume the IDs before we get the gate.
	// Copy them only once, after acquiring publication ownership.
	pending := db.snapshotLeafGenerationPendingFileIDs(currentFileID)
	if len(pending) == 0 {
		return nil
	}
	batch := make([]uint32, 0, len(pending))
	batchCommitSeq := uint64(0)
	flushBatch := func() error {
		if len(batch) == 0 {
			return nil
		}
		flushed := append([]uint32(nil), batch...)
		if err := db.noteLeafGenerationWritableFileIDs(flushed, batchCommitSeq); err != nil {
			return err
		}
		db.clearLeafGenerationPendingFileIDs(flushed)
		batch = batch[:0]
		batchCommitSeq = 0
		return nil
	}
	for _, item := range pending {
		itemCommitSeq := item.commitSeq
		if itemCommitSeq == 0 {
			itemCommitSeq = commitSeq
		}
		if itemCommitSeq == 0 {
			continue
		}
		if batchCommitSeq != 0 && itemCommitSeq != batchCommitSeq {
			if err := flushBatch(); err != nil {
				return err
			}
		}
		if batchCommitSeq == 0 {
			batchCommitSeq = itemCommitSeq
		}
		batch = append(batch, item.rawFileID)
	}
	if err := flushBatch(); err != nil {
		return err
	}
	return nil
}

func noteLeafGenerationWritableFileIDsInManifest(manifest *leafGenerationManifest, fileIDs []uint32, commitSeq uint64) ([]uint32, bool, error) {
	if manifest == nil || commitSeq == 0 || len(fileIDs) == 0 {
		return nil, false, nil
	}
	changedAny := false
	sealedFileIDs := make(map[uint32]struct{}, len(fileIDs))
	for _, rawFileID := range fileIDs {
		if rawFileID == 0 {
			continue
		}
		idx := manifest.currentGenerationIndex()
		if idx >= 0 {
			current := manifest.Generations[idx]
			if current.State == leafGenerationStateWritable && len(current.FileIDs) > 0 {
				duplicate := false
				for _, existing := range current.FileIDs {
					if existing == rawFileID {
						duplicate = true
						break
					}
				}
				if !duplicate {
					for _, sealedRawFileID := range current.FileIDs {
						if sealedRawFileID != 0 {
							sealedFileIDs[sealedRawFileID] = struct{}{}
						}
					}
				}
			}
		}
		changed, err := manifest.registerCurrentGenerationFileID(rawFileID, commitSeq)
		if err != nil {
			return nil, false, err
		}
		if changed {
			changedAny = true
		}
	}
	if !changedAny {
		return nil, false, nil
	}
	out := make([]uint32, 0, len(sealedFileIDs))
	for rawFileID := range sealedFileIDs {
		out = append(out, rawFileID)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i] < out[j]
	})
	return out, true, nil
}

type stagedLeafGenerationManifestResult struct {
	manifest       *leafGenerationManifest
	changed        bool
	rawFileIDs     []uint32
	pendingFileIDs []uint32
}

func (db *DB) stagedLeafGenerationManifestWithPending(base *leafGenerationManifest, currentFileID uint32, commitSeq uint64) (*leafGenerationManifest, bool, error) {
	result, err := db.stagedLeafGenerationManifestWithPendingResult(base, currentFileID, commitSeq)
	if err != nil {
		return base, false, err
	}
	return result.manifest, result.changed, nil
}

func (db *DB) stagedLeafGenerationManifestWithPendingResult(base *leafGenerationManifest, currentFileID uint32, commitSeq uint64) (stagedLeafGenerationManifestResult, error) {
	return db.stagedLeafGenerationManifestWithPendingResultAndLimit(base, currentFileID, commitSeq, nil)
}

func (db *DB) stagedLeafGenerationManifestWithPendingResultAndLimit(base *leafGenerationManifest, currentFileID uint32, commitSeq uint64, limits *PreparedRootPublicationLimits, promotedPackFileIDs ...uint32) (stagedLeafGenerationManifestResult, error) {
	result := stagedLeafGenerationManifestResult{manifest: base}
	if db == nil || base == nil {
		return result, nil
	}
	maxPending := -1
	if limits != nil {
		maxPending = limits.MaxPendingLeafFileIDs
		fileIDs := 0
		for i := range base.Generations {
			if len(base.Generations[i].FileIDs) > limits.MaxLeafGenerationFileIDs-fileIDs {
				return result, errors.New("treedb: prepared leaf generation manifest exceeds admission limits")
			}
			fileIDs += len(base.Generations[i].FileIDs)
		}
		if len(base.Generations) > limits.MaxLeafGenerations {
			return result, errors.New("treedb: prepared leaf generation manifest exceeds admission limits")
		}
	}
	pending, err := db.snapshotLeafGenerationPendingFileIDsWithLimit(currentFileID, maxPending)
	if err != nil {
		return result, err
	}
	// Candidate-owned packed files are already promoted and identity-checked.
	// Register them in the same ordered batch as the pending descriptor leaves.
	// Applying a higher pack sequence first would suppress an earlier, still
	// writable raw segment after a refused descriptor publication.
	for _, rawFileID := range promotedPackFileIDs {
		pending = append(pending, leafGenerationPendingFile{rawFileID: rawFileID, commitSeq: commitSeq})
	}
	if len(pending) == 0 {
		return result, nil
	}
	// Process pending and promoted files in ascending segment-sequence order so
	// an earlier batch with a different commitSeq cannot raise maxSeq and
	// suppress a lower-sequence segment that still needs registration.
	sort.SliceStable(pending, func(i, j int) bool {
		_, seqI := valuelog.DecodeSegmentID(pending[i].rawFileID)
		_, seqJ := valuelog.DecodeSegmentID(pending[j].rawFileID)
		if seqI != seqJ {
			return seqI < seqJ
		}
		return pending[i].rawFileID < pending[j].rawFileID
	})
	working := base
	changedAny := false
	batch := make([]uint32, 0, len(pending))
	batchCommitSeq := uint64(0)
	flushBatch := func() error {
		if len(batch) == 0 {
			return nil
		}
		result.pendingFileIDs = append(result.pendingFileIDs, batch...)
		registrable, err := db.filterLeafGenerationRegistrableRawFileIDs(working, batch)
		if err != nil {
			return err
		}
		if len(registrable) == 0 {
			batch = batch[:0]
			batchCommitSeq = 0
			return nil
		}
		if working == base {
			working = base.clone()
		}
		rawFileIDs, changed, err := noteLeafGenerationWritableFileIDsInManifest(working, registrable, batchCommitSeq)
		if err != nil {
			return err
		}
		if changed {
			changedAny = true
			result.rawFileIDs = append(result.rawFileIDs, rawFileIDs...)
		}
		batch = batch[:0]
		batchCommitSeq = 0
		return nil
	}
	for _, item := range pending {
		itemCommitSeq := item.commitSeq
		if itemCommitSeq == 0 {
			itemCommitSeq = commitSeq
		}
		if itemCommitSeq == 0 {
			continue
		}
		if batchCommitSeq != 0 && itemCommitSeq != batchCommitSeq {
			if err := flushBatch(); err != nil {
				return result, err
			}
		}
		if batchCommitSeq == 0 {
			batchCommitSeq = itemCommitSeq
		}
		batch = append(batch, item.rawFileID)
	}
	if err := flushBatch(); err != nil {
		return result, err
	}
	if !changedAny {
		return result, nil
	}
	result.manifest = working
	result.changed = true
	result.rawFileIDs = dedupeLeafGenerationRawFileIDs(result.rawFileIDs)
	result.pendingFileIDs = dedupeLeafGenerationRawFileIDs(result.pendingFileIDs)
	return result, nil
}

func (db *DB) noteLeafGenerationWritableFileIDs(fileIDs []uint32, commitSeq uint64) error {
	if db == nil || commitSeq == 0 || len(fileIDs) == 0 {
		return nil
	}
	db.mu.RLock()
	baseManifest := db.leafGenerationManifest
	db.mu.RUnlock()
	if baseManifest == nil {
		return nil
	}
	registrable, err := db.filterLeafGenerationRegistrableRawFileIDs(baseManifest, fileIDs)
	if err != nil {
		return err
	}
	if len(registrable) == 0 {
		return nil
	}
	nextManifest := baseManifest.clone()
	sealedFileIDs, changedAny, err := noteLeafGenerationWritableFileIDsInManifest(nextManifest, registrable, commitSeq)
	if err != nil {
		return err
	}
	if !changedAny {
		return nil
	}
	if err := db.replaceLeafGenerationManifest(nextManifest); err != nil {
		return err
	}
	db.mu.Lock()
	db.leafGenerationManifest = nextManifest
	db.mu.Unlock()
	if err := db.publishLeafGenerationState(false); err != nil {
		return err
	}
	for _, rawFileID := range sealedFileIDs {
		// This compatibility registration has already published its manifest.
		_, _ = db.persistLeafGenerationRecordLengthIndex(rawFileID)
	}
	return nil
}

func (db *DB) noteLeafGenerationWritableFileID(fileID uint32, commitSeq uint64) error {
	if db == nil {
		return nil
	}
	rawFileID, ok := rawLeafGenerationFileID(fileID)
	if !ok {
		return errors.New("treedb: leaf generation file_id must be non-zero")
	}
	return db.noteLeafGenerationWritableFileIDs([]uint32{rawFileID}, commitSeq)
}

func loadCompatibilityLeafGenerationManifest(leafDir string) (*leafGenerationManifest, bool, error) {
	path := leafGenerationManifestPath(leafDir)
	if path == "" {
		return nil, false, errors.New("missing leaf_vlog dir")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	manifest, err := decodeLeafGenerationManifest(data, filepath.Base(path))
	if err != nil {
		return nil, false, err
	}
	return manifest, true, nil
}

func loadLeafGenerationManifest(leafDir string) (*leafGenerationManifest, bool, error) {
	if leafDir == "" {
		return nil, false, errors.New("missing leaf_vlog dir")
	}
	entries, err := os.ReadDir(leafDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, err
	}
	var maxRev uint64
	var maxName string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		rev, ok := parseLeafGenerationDurableManifestFileName(entry.Name())
		if !ok {
			continue
		}
		if rev > maxRev {
			maxRev = rev
			maxName = entry.Name()
		}
	}
	if maxRev > 0 {
		data, err := os.ReadFile(filepath.Join(leafDir, maxName))
		if err != nil {
			return nil, false, err
		}
		manifest, err := decodeLeafGenerationManifest(data, maxName)
		if err != nil {
			return nil, false, err
		}
		if manifest.ManifestRevision != maxRev {
			return nil, false, fmt.Errorf("%w: %s manifest_revision=%d does not match filename revision=%d", ErrLeafGenerationManifestIncompatible, maxName, manifest.ManifestRevision, maxRev)
		}
		return manifest, true, nil
	}
	return loadCompatibilityLeafGenerationManifest(leafDir)
}

func decodeLeafGenerationManifest(data []byte, diagnosticName string) (*leafGenerationManifest, error) {
	if len(data) == 0 {
		return nil, fmt.Errorf("%w: decode %s: empty file", ErrLeafGenerationManifestIncompatible, diagnosticName)
	}
	var manifest leafGenerationManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, fmt.Errorf("%w: decode %s: %w", ErrLeafGenerationManifestIncompatible, diagnosticName, err)
	}
	if err := validatePersistedLeafGenerationManifest(&manifest); err != nil {
		return nil, fmt.Errorf("%w: decode %s: %w", ErrLeafGenerationManifestIncompatible, diagnosticName, err)
	}
	return manifest.clone(), nil
}

func saveLeafGenerationManifest(leafDir string, manifest *leafGenerationManifest) error {
	mode := leafGenerationManifestReplacementModeForPlatform()
	var registry *rootpublication.IdentityPinRegistry
	if mode == leafGenerationManifestStable {
		if err := os.MkdirAll(leafDir, 0o700); err != nil {
			return err
		}
		registry = rootpublication.NewIdentityPinRegistry()
	}
	store := newLeafGenerationManifestStore(leafDir, registry, mode, nil)
	defer store.Close()
	token, err := store.Replace(manifest)
	if token != nil {
		token.Release()
	}
	return err
}

func (db *DB) replaceLeafGenerationManifest(manifest *leafGenerationManifest) error {
	return db.replaceLeafGenerationManifestOperationalWithOptions(manifest, nil, false)
}

func (db *DB) replaceLeafGenerationManifestOperationalWithOptions(manifest *leafGenerationManifest, syncDeps func() error, deferParentSync bool) error {
	return db.replaceLeafGenerationManifestOperationalWithWritebackOptions(manifest, nil, syncDeps, deferParentSync)
}

func (db *DB) replaceLeafGenerationManifestOperationalWithWritebackOptions(manifest *leafGenerationManifest, waitDepsWriteback func() error, syncDeps func() error, deferParentSync bool) error {
	if db == nil {
		return ErrClosed
	}
	leafDirSeq := db.leafLogDirUnsyncedSeq.Load()
	if db.leafGenerationManifestStore == nil {
		if waitDepsWriteback != nil {
			if err := waitDepsWriteback(); err != nil {
				return err
			}
		}
		if syncDeps != nil {
			if err := syncDeps(); err != nil {
				return err
			}
		}
		if err := saveLeafGenerationManifest(LeafLogDirPath(db.dir), manifest); err != nil {
			return err
		}
		db.markLeafLogDirSyncedThrough(leafDirSeq)
		return nil
	}
	token, err := db.leafGenerationManifestStore.replaceWithOptions(manifest, nil, leafGenerationManifestReplaceOptions{
		waitDepsWriteback: waitDepsWriteback,
		syncDeps:          syncDeps,
		deferParentSync:   deferParentSync,
	})
	if token != nil {
		// #3679 will transfer this token into the root candidate. Until that
		// ordering owner lands, current paths explicitly release the exact pin
		// after the replacement itself is certified.
		token.Release()
	}
	if err == nil {
		if deferParentSync && !durabilitycut.Enabled() && db.leafGenerationManifestStore.mode == leafGenerationManifestStable && db.leafGenerationManifestStore.hooks.BeforeParentSync == nil {
			db.NoteLeafLogDirSyncPending()
		} else {
			db.markLeafLogDirSyncedThrough(leafDirSeq)
		}
	}
	return err
}

func (db *DB) flushDeferredLeafGenerationManifest() error {
	if db == nil || db.readOnly || !db.indexOuterLeavesInValueLog || !db.leafGenerationManifestDirty.Load() {
		return nil
	}
	db.durablePublishMu.Lock()
	defer db.durablePublishMu.Unlock()
	return db.flushDeferredLeafGenerationManifestLocked()
}

// The caller holds durablePublishMu.
func (db *DB) flushDeferredLeafGenerationManifestLocked() error {
	if db == nil || db.readOnly || !db.indexOuterLeavesInValueLog || !db.leafGenerationManifestDirty.Load() {
		return nil
	}
	for db.leafGenerationManifestDirty.Load() {
		db.mu.RLock()
		current := db.leafGenerationManifest
		var snapshot *leafGenerationManifest
		if current != nil {
			snapshot = current.clone()
		}
		db.mu.RUnlock()
		if snapshot == nil {
			db.leafGenerationManifestDirty.Store(false)
			return nil
		}
		if err := db.replaceLeafGenerationManifest(snapshot); err != nil {
			return err
		}
		db.mu.Lock()
		if db.leafGenerationManifest == current {
			db.leafGenerationManifest = snapshot
			db.leafGenerationManifestDirty.Store(false)
			db.mu.Unlock()
			return nil
		}
		db.mu.Unlock()
	}
	return nil
}

type leafGenerationBootstrapFile struct {
	rawFileID uint32
	lane      uint32
	seq       uint32
}

func parseLeafGenerationBootstrapFileName(name string) (lane uint32, seq uint32, ok bool) {
	if !strings.HasPrefix(name, "value-l") || !strings.HasSuffix(name, ".log") {
		return 0, 0, false
	}
	body := strings.TrimSuffix(strings.TrimPrefix(name, "value-l"), ".log")
	lanePart, seqPart, found := strings.Cut(body, "-")
	if !found || lanePart == "" || seqPart == "" || strings.Contains(seqPart, "-") {
		return 0, 0, false
	}
	lane64, err := strconv.ParseUint(lanePart, 10, 32)
	if err != nil {
		return 0, 0, false
	}
	seq64, err := strconv.ParseUint(seqPart, 10, 32)
	if err != nil {
		return 0, 0, false
	}
	return uint32(lane64), uint32(seq64), true
}

func listLeafGenerationBootstrapFiles(leafDir string) ([]leafGenerationBootstrapFile, error) {
	entries, err := os.ReadDir(leafDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	return leafGenerationBootstrapFilesFromEntries(entries)
}

func leafGenerationBootstrapFilesFromEntries(entries []os.DirEntry) ([]leafGenerationBootstrapFile, error) {
	files := make([]leafGenerationBootstrapFile, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		lane, seq, ok := parseLeafGenerationBootstrapFileName(entry.Name())
		if !ok {
			continue
		}
		if lane != rewriteLeafLogLaneID {
			continue
		}
		rawFileID, err := valuelog.EncodeSegmentID(lane, seq)
		if err != nil {
			return nil, err
		}
		files = append(files, leafGenerationBootstrapFile{rawFileID: rawFileID, lane: lane, seq: seq})
	}
	sort.Slice(files, func(i, j int) bool {
		if files[i].lane != files[j].lane {
			return files[i].lane < files[j].lane
		}
		if files[i].seq != files[j].seq {
			return files[i].seq < files[j].seq
		}
		return files[i].rawFileID < files[j].rawFileID
	})
	return files, nil
}

func bootstrapLeafGenerationManifestFromDir(leafDir string, commitSeq uint64) (*leafGenerationManifest, error) {
	files, err := listLeafGenerationBootstrapFiles(leafDir)
	if err != nil {
		return nil, err
	}
	return bootstrapLeafGenerationManifestFromFiles(files, commitSeq)
}

func bootstrapLeafGenerationManifestFromFiles(files []leafGenerationBootstrapFile, commitSeq uint64) (*leafGenerationManifest, error) {
	if len(files) == 0 {
		return newLeafGenerationManifest(commitSeq), nil
	}
	manifest := &leafGenerationManifest{
		Version:             leafGenerationManifestVersion,
		ManifestRevision:    0,
		CurrentGenerationID: uint64(len(files)),
		NextGenerationID:    uint64(len(files) + 1),
		Generations:         make([]leafGenerationRecord, 0, len(files)),
	}
	for i, file := range files {
		generationID := uint64(i + 1)
		state := leafGenerationStateSealed
		sealedCommitSeq := commitSeq
		if i == len(files)-1 {
			state = leafGenerationStateWritable
			sealedCommitSeq = 0
		}
		manifest.Generations = append(manifest.Generations, leafGenerationRecord{
			GenerationID:       generationID,
			State:              state,
			FileIDs:            []uint32{file.rawFileID},
			CreatedCommitSeq:   commitSeq,
			SealedCommitSeq:    sealedCommitSeq,
			PublishedCommitSeq: commitSeq,
		})
	}
	return manifest, nil
}

func pruneMissingLeafGenerationManifestFileIDs(manifest *leafGenerationManifest, diskFiles map[uint32]struct{}, commitSeq uint64) bool {
	if manifest == nil {
		return false
	}
	changed := false
	for i := range manifest.Generations {
		gen := &manifest.Generations[i]
		if gen.State == leafGenerationStateDeleted {
			continue
		}
		if len(gen.FileIDs) == 0 {
			continue
		}
		kept := gen.FileIDs[:0]
		for _, rawFileID := range gen.FileIDs {
			if rawFileID == 0 {
				changed = true
				continue
			}
			if _, ok := diskFiles[rawFileID]; !ok {
				changed = true
				continue
			}
			kept = append(kept, rawFileID)
		}
		if len(kept) != len(gen.FileIDs) {
			changed = true
		}
		gen.FileIDs = append([]uint32(nil), kept...)
		if gen.State != leafGenerationStateWritable && len(gen.FileIDs) == 0 {
			gen.State = leafGenerationStateDeleted
			if commitSeq > gen.DeletedCommitSeq {
				gen.DeletedCommitSeq = commitSeq
			}
			if commitSeq > gen.PublishedCommitSeq {
				gen.PublishedCommitSeq = commitSeq
			}
			changed = true
		}
	}
	return changed
}

func leafGenerationRawFileExists(rootDir string, rawFileID uint32) (bool, error) {
	if rootDir == "" || rawFileID == 0 {
		return false, nil
	}
	path := leafGenerationFallbackPath(rootDir, rawFileID)
	if path == "" {
		return false, nil
	}
	if _, err := os.Stat(path); err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (db *DB) filterLeafGenerationRegistrableRawFileIDs(manifest *leafGenerationManifest, fileIDs []uint32) ([]uint32, error) {
	if db == nil || manifest == nil || len(fileIDs) == 0 {
		return nil, nil
	}
	maxSeq := manifest.maxNonDeletedRecoveredSeq()
	out := make([]uint32, 0, len(fileIDs))
	seen := make(map[uint32]struct{}, len(fileIDs))
	for _, rawFileID := range fileIDs {
		if rawFileID == 0 {
			continue
		}
		if _, ok := seen[rawFileID]; ok {
			continue
		}
		seen[rawFileID] = struct{}{}
		if manifest.hasNonDeletedFileID(rawFileID) {
			continue
		}
		exists, err := leafGenerationRawFileExists(db.dir, rawFileID)
		if err != nil {
			return nil, err
		}
		if !exists {
			continue
		}
		_, seq := valuelog.DecodeSegmentID(rawFileID)
		if maxSeq != 0 && seq <= maxSeq {
			continue
		}
		out = append(out, rawFileID)
	}
	sort.Slice(out, func(i, j int) bool {
		_, seqI := valuelog.DecodeSegmentID(out[i])
		_, seqJ := valuelog.DecodeSegmentID(out[j])
		if seqI != seqJ {
			return seqI < seqJ
		}
		return out[i] < out[j]
	})
	return out, nil
}

func reconcileLeafGenerationManifestWithDir(leafDir string, manifest *leafGenerationManifest, commitSeq uint64) (*leafGenerationManifest, bool, error) {
	if manifest == nil {
		return nil, false, nil
	}
	files, err := listLeafGenerationBootstrapFiles(leafDir)
	if err != nil {
		return nil, false, err
	}
	return reconcileLeafGenerationManifestWithFiles(manifest, files, commitSeq)
}

func reconcileLeafGenerationManifestWithFiles(manifest *leafGenerationManifest, files []leafGenerationBootstrapFile, commitSeq uint64) (*leafGenerationManifest, bool, error) {
	if manifest == nil {
		return nil, false, nil
	}
	diskFiles := make(map[uint32]struct{}, len(files))
	for _, file := range files {
		if file.rawFileID != 0 {
			diskFiles[file.rawFileID] = struct{}{}
		}
	}
	reconciled := manifest.clone()
	changedAny := pruneMissingLeafGenerationManifestFileIDs(reconciled, diskFiles, commitSeq)
	seen := make(map[uint32]struct{}, len(reconciled.Generations))
	for _, gen := range reconciled.Generations {
		if gen.State == leafGenerationStateDeleted {
			// A deleted record for a file that is still on disk is retry state for a
			// pending zombie delete. Keep it seen so reconciliation does not resurrect
			// the orphan into an active generation. Missing deleted files are ignored so
			// the raw file ID can be reused and registered by subsequent writes.
			for _, rawFileID := range gen.FileIDs {
				if rawFileID == 0 {
					continue
				}
				if _, ok := diskFiles[rawFileID]; ok {
					seen[rawFileID] = struct{}{}
				}
			}
			continue
		}
		for _, rawFileID := range gen.FileIDs {
			if rawFileID == 0 {
				continue
			}
			seen[rawFileID] = struct{}{}
		}
	}
	currentSeq := reconciled.maxNonDeletedRecoveredSeq()
	for _, file := range files {
		if _, ok := seen[file.rawFileID]; ok {
			continue
		}
		changed := false
		var err error
		if file.seq > currentSeq {
			changed, err = reconciled.registerCurrentGenerationFileID(file.rawFileID, commitSeq)
			if err == nil && file.seq > currentSeq {
				currentSeq = file.seq
			}
		} else {
			changed, err = reconciled.appendRecoveredSealedGenerationFileID(file.rawFileID, commitSeq)
		}
		if err != nil {
			return nil, false, err
		}
		if changed {
			changedAny = true
			seen[file.rawFileID] = struct{}{}
		}
	}
	if !changedAny {
		return manifest, false, nil
	}
	if err := validateLeafGenerationManifest(reconciled); err != nil {
		return nil, false, err
	}
	return reconciled, true, nil
}

func filterUnpublishedLeafGenerationBootstrapFiles(files []leafGenerationBootstrapFile, vm *valuelog.Manager) []leafGenerationBootstrapFile {
	if vm == nil || len(files) == 0 {
		return files
	}
	out := files[:0]
	for _, f := range files {
		if f.rawFileID != 0 && vm.IsUnpublishedSegment(page.ValueLogFileID(f.rawFileID)) {
			continue
		}
		out = append(out, f)
	}
	return out
}

func appendRemoteLeafGenerationBootstrapFiles(files []leafGenerationBootstrapFile, vm *valuelog.Manager) []leafGenerationBootstrapFile {
	if vm == nil {
		return files
	}
	set := vm.CurrentSetNoRefresh()
	if set == nil {
		return files
	}
	defer func() { _ = vm.Release(set) }()

	seen := make(map[uint32]struct{}, len(files))
	for _, f := range files {
		if f.rawFileID != 0 {
			seen[f.rawFileID] = struct{}{}
		}
	}
	added := false
	for fileID, f := range set.Files {
		if f == nil || !f.IsRemote() || f.IsZombie.Load() {
			continue
		}
		lane, seq := valuelog.DecodeFileID(fileID)
		if lane != rewriteLeafLogLaneID {
			continue
		}
		rawFileID, err := valuelog.EncodeSegmentID(lane, seq)
		if err != nil || rawFileID == 0 {
			continue
		}
		if _, ok := seen[rawFileID]; ok {
			continue
		}
		seen[rawFileID] = struct{}{}
		files = append(files, leafGenerationBootstrapFile{
			rawFileID: rawFileID,
			lane:      lane,
			seq:       seq,
		})
		added = true
	}
	if added {
		sort.Slice(files, func(i, j int) bool {
			if files[i].lane != files[j].lane {
				return files[i].lane < files[j].lane
			}
			if files[i].seq != files[j].seq {
				return files[i].seq < files[j].seq
			}
			return files[i].rawFileID < files[j].rawFileID
		})
	}
	return files
}

func loadOrCreateLeafGenerationManifest(leafDir string, commitSeq uint64, readOnly bool) (*leafGenerationManifest, error) {
	return loadOrCreateLeafGenerationManifestWithStoreAndRemote(leafDir, commitSeq, readOnly, nil, nil)
}

func loadOrCreateLeafGenerationManifestWithStore(leafDir string, commitSeq uint64, readOnly bool, store *leafGenerationManifestStore) (*leafGenerationManifest, error) {
	return loadOrCreateLeafGenerationManifestWithStoreAndRemote(leafDir, commitSeq, readOnly, store, nil)
}

func loadOrCreateLeafGenerationManifestWithStoreAndRemote(leafDir string, commitSeq uint64, readOnly bool, store *leafGenerationManifestStore, vm *valuelog.Manager) (*leafGenerationManifest, error) {
	var manifest *leafGenerationManifest
	var ok bool
	var err error
	if store == nil {
		manifest, ok, err = loadLeafGenerationManifest(leafDir)
	} else {
		manifest, ok, err = store.Load()
	}
	if err != nil {
		return nil, err
	}
	listFiles := func() ([]leafGenerationBootstrapFile, error) {
		var files []leafGenerationBootstrapFile
		var listErr error
		if store == nil {
			files, listErr = listLeafGenerationBootstrapFiles(leafDir)
		} else {
			files, listErr = store.listBootstrapFiles()
		}
		if listErr != nil {
			return nil, listErr
		}
		return filterUnpublishedLeafGenerationBootstrapFiles(appendRemoteLeafGenerationBootstrapFiles(files, vm), vm), nil
	}
	if ok {
		if !readOnly {
			if err := cleanupLeafGenerationPackDirectIntentMarkers(leafDir, manifest); err != nil {
				return nil, err
			}
		}
		files, err := listFiles()
		if err != nil {
			return nil, err
		}
		reconciled, changed, err := reconcileLeafGenerationManifestWithFiles(manifest, files, commitSeq)
		if err != nil {
			return nil, err
		}
		if changed {
			if !readOnly {
				if err := replaceLeafGenerationManifestWithStore(leafDir, reconciled, store); err != nil {
					return nil, err
				}
			}
			return reconciled, nil
		}
		return manifest, nil
	}
	files, err := listFiles()
	if err != nil {
		return nil, err
	}
	manifest, err = bootstrapLeafGenerationManifestFromFiles(files, commitSeq)
	if err != nil {
		return nil, err
	}
	if readOnly {
		return manifest, nil
	}
	if err := replaceLeafGenerationManifestWithStore(leafDir, manifest, store); err != nil {
		return nil, err
	}
	return manifest.clone(), nil
}

func replaceLeafGenerationManifestWithStore(leafDir string, manifest *leafGenerationManifest, store *leafGenerationManifestStore) error {
	if store == nil {
		return saveLeafGenerationManifest(leafDir, manifest)
	}
	token, err := store.Replace(manifest)
	if token != nil {
		token.Release()
	}
	return err
}

func (db *DB) reconcileLeafGenerationManifestWithDirInPlace(commitSeq uint64) (bool, error) {
	if db == nil || db.readOnly || !db.indexOuterLeavesInValueLog {
		return false, nil
	}
	db.writeMu.Lock()
	defer db.writeMu.Unlock()
	db.durablePublishMu.Lock()
	defer db.durablePublishMu.Unlock()
	return db.reconcileLeafGenerationManifestWithDirLocked(commitSeq)
}

// The caller holds writeMu and durablePublishMu through the operational update.
func (db *DB) reconcileLeafGenerationManifestWithDirLocked(commitSeq uint64) (bool, error) {
	if db == nil || db.readOnly || db.leafGenerationManifest == nil {
		return false, nil
	}
	leafDir := LeafLogDirPath(db.dir)
	var files []leafGenerationBootstrapFile
	var err error
	if db.leafGenerationManifestStore == nil {
		files, err = listLeafGenerationBootstrapFiles(leafDir)
	} else {
		files, err = db.leafGenerationManifestStore.listBootstrapFiles()
	}
	if err != nil {
		return false, err
	}
	files = filterUnpublishedLeafGenerationBootstrapFiles(appendRemoteLeafGenerationBootstrapFiles(files, db.valueLogManager), db.valueLogManager)
	reconciled, changed, err := reconcileLeafGenerationManifestWithFiles(db.leafGenerationManifest, files, commitSeq)
	if err != nil || !changed {
		return false, err
	}
	if err := db.replaceLeafGenerationManifest(reconciled); err != nil {
		return false, err
	}
	db.mu.Lock()
	db.leafGenerationManifest = reconciled
	db.leafGenerationManifestDirty.Store(false)
	db.mu.Unlock()
	if err := db.publishLeafGenerationState(false); err != nil {
		return false, err
	}
	return true, nil
}
