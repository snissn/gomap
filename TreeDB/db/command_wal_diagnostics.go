package db

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/snissn/gomap/TreeDB/internal/crypto"
	"strings"

	"github.com/snissn/gomap/TreeDB/page"
)

// CommandWALClosedDiagnosticsV1 describes a completed handle and its remaining
// files. It is observation only, never authority to delete or truncate a file.
// Counters are cumulative for this handle; segment classifications describe the
// post-close directory, not the decisions of any particular cleanup attempt.
// Close errors come from the existing terminal results; this does not retain a
// history of individual cleanup errors or infer which attempt retained a file.
type CommandWALClosedDiagnosticsV1 struct {
	RootObservation         string                          `json:"root_observation"`
	PublicationPoisoned     bool                            `json:"publication_poisoned"`
	CommandWALFlushPoisoned bool                            `json:"command_wal_flush_poisoned"`
	CloseError              string                          `json:"close_error,omitempty"`
	CloseCleanupError       string                          `json:"close_cleanup_error,omitempty"`
	SelectedSlot            uint64                          `json:"selected_slot"`
	Roots                   [2]CommandWALDiagnosticRootV1   `json:"roots"`
	DurableWALLSN           uint64                          `json:"durable_wal_lsn"`
	CleanupThrough          uint64                          `json:"cleanup_through"`
	ProofError              string                          `json:"proof_error,omitempty"`
	ReplayLineageValidated  bool                            `json:"replay_lineage_validated"`
	ScanError               string                          `json:"scan_error,omitempty"`
	CleanupCounters         map[string]string               `json:"cleanup_counters"`
	Segments                []CommandWALDiagnosticSegmentV1 `json:"segments"`
}

type CommandWALDiagnosticRootV1 struct {
	Slot              uint64             `json:"slot"`
	CommitSeq         uint64             `json:"commit_seq"`
	AppliedCommandLSN uint64             `json:"applied_command_lsn"`
	Meta              page.DurableMetaV1 `json:"meta"`
}

type CommandWALDiagnosticSegmentV1 struct {
	Path           string `json:"path"`
	PhysicalBytes  int64  `json:"physical_bytes"`
	LogicalBytes   int64  `json:"logical_bytes"`
	Frames         uint64 `json:"frames"`
	MinLSN         uint64 `json:"min_lsn"`
	MaxLSN         uint64 `json:"max_lsn"`
	ActiveByLane   bool   `json:"active_by_lane"`
	CoveredByRoots bool   `json:"covered_by_roots"`
	Error          string `json:"error,omitempty"`
}

// InspectClosedCommandWALV1 scans without opening a new DB owner or changing
// recovery/cleanup state. Call after Close has returned, and before any other
// owner opens or modifies this directory. Calls must not race Close (including
// another Close on this handle) or any other lifecycle operation. A failed Close
// may still have finished teardown. ProofError is the post-close assessment
// of whether conservative retention remains necessary; ScanError and
// the returned error indicate an incomplete diagnostic, with partial data kept.
func (db *DB) InspectClosedCommandWALV1() (CommandWALClosedDiagnosticsV1, error) {
	var out CommandWALClosedDiagnosticsV1
	if db == nil || !db.closeTeardownCompleted {
		return out, errors.New("command WAL diagnostics require completed Close")
	}
	if err := errors.Join(db.closeHooksErr, db.closeTeardownErr); err != nil {
		out.CloseError = err.Error()
	}
	if err := errors.Join(db.closeHooksErr, db.closeTeardownCleanupErr); err != nil {
		out.CloseCleanupError = err.Error()
	}
	// These are the closed handle's last runtime observations, not a readback
	// of the persisted slots or a fresh recovery selection. An ambiguous write
	// may have changed a persisted slot without updating these observations.
	out.RootObservation = "closed_handle_runtime_not_persisted_slot_verification"
	out.PublicationPoisoned = db.publicationPoisoned.Load()
	out.CommandWALFlushPoisoned = db.commandWALFlushPoisoned.Load()
	runtime := db.durableRoot
	out.SelectedSlot = runtime.slot
	out.DurableWALLSN = db.commandWALDurableLSN.Load()
	for slot := range out.Roots {
		out.Roots[slot] = CommandWALDiagnosticRootV1{Slot: uint64(slot), CommitSeq: runtime.slotCommit[slot], AppliedCommandLSN: runtime.slotRecord[slot].AppliedCommandLSN, Meta: runtime.slotMeta[slot]}
	}
	var proof durableWALCleanupProofV1
	proofErr := db.commandWALPoisonedError()
	if proofErr != nil {
		// Teardown may have released and cleared ambiguous candidates. The
		// persistent poison flags still prohibit treating stale runtime roots as
		// recovery authority, even if their identities are internally consistent.
		proofErr = fmt.Errorf("%w: closed handle is poisoned: %w", errDurableWALCleanupProofUnavailable, proofErr)
	} else {
		proof, proofErr = captureDurableWALCleanupProofFromRuntimeV1(runtime, out.DurableWALLSN)
	}
	if proofErr != nil {
		out.ProofError = proofErr.Error()
	} else {
		out.CleanupThrough = proof.cleanupThrough
	}
	stats := make(map[string]string)
	// This helper reads atomics and terminal handle state; it never scans files.
	writeCommandWALLifecycleStats(stats, db)
	out.CleanupCounters = make(map[string]string)
	for key, value := range stats {
		if strings.HasPrefix(key, "treedb.command_wal.cleanup.") {
			out.CleanupCounters[key] = value
		}
	}

	// This is a post-close proof assessment, not the proof used by an earlier
	// cleanup attempt. An unavailable proof supplies no replay lower bound.
	// Inventorying frames must not invent a zero lower bound: earlier legitimate
	// cleanup may already have removed that historical prefix.
	var validProof *durableWALCleanupProofV1
	if proofErr == nil {
		validProof = &proof
	}
	var scanErr error
	out.Segments, scanErr = scanCommandWALDiagnosticInventoryV1WithCipher(db.dir, db.walMaxSegmentBytes, validProof, db.frameCipher)
	if scanErr != nil {
		out.ScanError = scanErr.Error()
	}
	out.ReplayLineageValidated = validProof != nil && scanErr == nil
	return out, scanErr
}

// scanCommandWALDiagnosticInventoryV1 owns read-only handles only. Cross-file
// replay validation is permitted solely when a captured proof defines the lower
// and upper bounds; physical/frame inventory does not require that authority.
func scanCommandWALDiagnosticInventoryV1(dir string, maxSegmentBytes int64, proof *durableWALCleanupProofV1) ([]CommandWALDiagnosticSegmentV1, error) {
	return scanCommandWALDiagnosticInventoryV1WithCipher(dir, maxSegmentBytes, proof, nil)
}

func scanCommandWALDiagnosticInventoryV1WithCipher(dir string, maxSegmentBytes int64, proof *durableWALCleanupProofV1, cipher *crypto.FrameCipher) ([]CommandWALDiagnosticSegmentV1, error) {
	segments, err := listWALSegments(dir)
	if err != nil {
		return nil, err
	}
	activeByLane := commandWALActiveSeqByLane(segments)
	var out []CommandWALDiagnosticSegmentV1
	var scanErr error
	options := commandWALSegmentScanOptions{cipher: cipher}
	if proof != nil {
		options.seenLSNs = new(commandWALSeenLSNSet)
		options.seenLSNAppliedLSN = proof.cleanupThrough
		options.seenLSNMax = proof.durableWALLSN
	}
	for _, segment := range segments {
		if segment.valueLog || !isCommandWALLaneSegment(segment) {
			continue
		}
		rel, err := filepath.Rel(dir, segment.path)
		if err != nil {
			scanErr = errors.Join(scanErr, err)
			continue
		}
		item := CommandWALDiagnosticSegmentV1{Path: filepath.ToSlash(rel), LogicalBytes: segment.size, ActiveByLane: segment.seq == activeByLane[segment.lane]}
		file, openErr := os.Open(segment.path)
		if openErr != nil {
			item.Error = openErr.Error()
		} else {
			info, statErr := file.Stat()
			if statErr == nil {
				item.PhysicalBytes = info.Size()
			}
			segOpts := options
			segOpts.laneID = uint32(segment.lane)
			segOpts.segmentID = uint32(segment.seq)
			scan, frameErr := scanCommandWALSegmentFileWithOptions(file, maxSegmentBytes, item.ActiveByLane, segOpts)
			item.Frames, item.MinLSN, item.MaxLSN = scan.frames, scan.minLSN, scan.maxLSN
			item.CoveredByRoots = proof != nil && frameErr == nil && (scan.typed || scan.emptyFixed) && scan.maxLSN <= proof.cleanupThrough
			if itemErr := errors.Join(statErr, frameErr, file.Close()); itemErr != nil {
				item.Error = itemErr.Error()
			}
		}
		if item.Error != "" {
			scanErr = errors.Join(scanErr, fmt.Errorf("inventory command WAL segment %s: %s", item.Path, item.Error))
		}
		out = append(out, item)
	}
	if proof != nil {
		scanErr = errors.Join(scanErr, validateCommandWALCleanupReplayLineage(options.seenLSNs, proof.cleanupThrough, proof.durableWALLSN))
	}
	return out, scanErr
}
