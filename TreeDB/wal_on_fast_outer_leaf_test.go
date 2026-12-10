package treedb_test

import (
	"fmt"
	"testing"

	treedb "github.com/snissn/gomap/TreeDB"
)

func TestWALOnFast256B_LiveOuterLeafUsesLZ4AndOptInUsesZSTD(t *testing.T) {
	const numKeys = 1200

	expected := make(map[string][]byte, numKeys)
	for i := 0; i < numKeys; i++ {
		k := fmt.Sprintf("k%020d", i)
		v := fmt.Sprintf(`{"id":%08d,"kind":"commit","collection":"app.bsky.feed.post","op":"create","did":"did:plc:user%08d","ts":1733800000,"seq":%09d,"lang":"en","tags":["treedb","bench","kv"],"text":"outer leaf codec verification payload %08d"}`,
			i, i%1024, i, i)
		expected[k] = []byte(v)
	}

	t.Run("default_relaxed_uses_lz4_live", func(t *testing.T) {
		dir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
		if opts.ValueLog.AllowOuterLeafZSTD {
			t.Fatalf("ProfileCommandWALRelaxed AllowOuterLeafZSTD=true, want false")
		}
		if opts.ValueLog.BlockCodec != treedb.ValueLogBlockZSTD {
			t.Fatalf("ProfileCommandWALRelaxed BlockCodec=%v, want ValueLogBlockZSTD", opts.ValueLog.BlockCodec)
		}
		if opts.ValueLog.ReadIntegrity != treedb.IntegrityVerify {
			t.Fatalf("ProfileCommandWALRelaxed ReadIntegrity=%v, want IntegrityVerify", opts.ValueLog.ReadIntegrity)
		}
		if opts.ValueLog.CurrentWritableMmap {
			t.Fatalf("ProfileCommandWALRelaxed CurrentWritableMmap=true, want false")
		}
		opts.FlushThreshold = 256 << 10
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.BackgroundIndexVacuumInterval = -1
		opts.DisableBackgroundPrune = true

		d, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		b := d.NewBatch()
		for k, v := range expected {
			if err := b.Set([]byte(k), v); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Batch.Close: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		zstdFrames, lz4Frames, segPaths := countLeafVlogCodecs(t, dir)
		if lz4Frames == 0 || zstdFrames != 0 {
			t.Fatalf("default relaxed live leaf_vlog codecs: zstd=%d lz4=%d segs=%d, want zstd=0 and lz4>0", zstdFrames, lz4Frames, len(segPaths))
		}

		reopened, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("Reopen: %v", err)
		}
		verifyAllKeys(t, reopened, expected)
		if err := reopened.Close(); err != nil {
			t.Fatalf("Reopen.Close: %v", err)
		}
	})

	t.Run("relaxed_opt_in_allow_outer_leaf_zstd", func(t *testing.T) {
		dir := t.TempDir()
		opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
		opts.ValueLog.AllowOuterLeafZSTD = true
		opts.FlushThreshold = 256 << 10
		opts.BackgroundCheckpointInterval = -1
		opts.BackgroundCheckpointIdleDuration = -1
		opts.BackgroundIndexVacuumInterval = -1
		opts.DisableBackgroundPrune = true

		d, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		b := d.NewBatch()
		for k, v := range expected {
			if err := b.Set([]byte(k), v); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := b.Write(); err != nil {
			t.Fatalf("Write: %v", err)
		}
		if err := b.Close(); err != nil {
			t.Fatalf("Batch.Close: %v", err)
		}
		if err := d.Checkpoint(); err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		zstdFrames, lz4Frames, segPaths := countLeafVlogCodecs(t, dir)
		if zstdFrames == 0 || lz4Frames != 0 {
			t.Fatalf("opt-in relaxed leaf_vlog codecs: zstd=%d lz4=%d segs=%d, want zstd>0 and lz4=0", zstdFrames, lz4Frames, len(segPaths))
		}

		reopened, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("Reopen: %v", err)
		}
		verifyAllKeys(t, reopened, expected)
		if err := reopened.Close(); err != nil {
			t.Fatalf("Reopen.Close: %v", err)
		}
	})

	t.Run("durable_defaults_allow_outer_leaf_zstd", func(t *testing.T) {
		opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, t.TempDir())
		if !opts.ValueLog.AllowOuterLeafZSTD {
			t.Fatalf("ProfileCommandWALDurable AllowOuterLeafZSTD=false, want true")
		}
	})
}
