package db

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/crc"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
)

func TestValidateDurableDependencyContent_ParallelObligationsAndTamperDetection(t *testing.T) {
	dir := t.TempDir()
	segPath := filepath.Join(dir, "segment-000001.tca")
	const (
		numObligations = 32
		partBytes      = 64 << 10
	)
	payload := make([]byte, numObligations*partBytes)
	for i := range payload {
		payload[i] = byte((i*31 + 17) & 0xff)
	}
	if err := os.WriteFile(segPath, payload, 0o600); err != nil {
		t.Fatalf("write segment: %v", err)
	}

	const (
		lane   = "collections/hits/column-assets"
		fileID = uint64(1)
	)
	obligations := make([]rootpublication.StableLogicalObligation, numObligations)
	for i := 0; i < numObligations; i++ {
		off := int64(i * partBytes)
		h := crc.NewIEEE()
		_, _ = h.Write(payload[off : off+partBytes])
		ob := rootpublication.StableLogicalObligation{
			Class:     "column-asset-ref-v1",
			Namespace: lane,
			FileID:    fileID,
			Offset:    off,
			Length:    partBytes,
			Checksum:  h.Sum32(),
		}
		ob.Digest = durableColumnLogicalObligationDigestV1(ob)
		obligations[i] = ob
	}
	entry := rootpublication.DependencyManifestEntryV1{
		Kind:               rootpublication.ResourceTypedColumnAsset,
		LogicalLane:        lane,
		ResourceID:         "1",
		Generation:         fileID,
		Digest:             durableColumnSegmentDigestV1(lane, uint32(fileID)),
		Frontier:           rootpublication.DurableFrontier{Bytes: uint64(len(payload))},
		LogicalObligations: obligations,
	}

	f, err := os.Open(segPath)
	if err != nil {
		t.Fatalf("open segment: %v", err)
	}
	defer func() { _ = f.Close() }()

	if err := validateDurableDependencyContent(f, entry, false); err != nil {
		t.Fatalf("validate valid parallel obligations: %v", err)
	}

	// Flip a single byte in the 20th obligation and confirm fail-closed mismatch.
	tampered := bytes.Clone(payload)
	tampered[19*partBytes+1234] ^= 0x01
	if err := os.WriteFile(segPath, tampered, 0o600); err != nil {
		t.Fatalf("write tampered segment: %v", err)
	}
	err = validateDurableDependencyContent(f, entry, false)
	if !errors.Is(err, rootpublication.ErrResourceConflict) {
		t.Fatalf("validate tampered obligation err=%v, want ErrResourceConflict", err)
	}
}
