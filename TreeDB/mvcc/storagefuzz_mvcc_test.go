package mvcc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	treedb "github.com/snissn/gomap/TreeDB"
)

type mvccModelEntry struct {
	state ReadState
	value []byte
}

type mvccModel struct {
	history      map[string]map[uint64]mvccModelEntry
	discardFloor uint64
}

func newMVCCModel() *mvccModel {
	return &mvccModel{
		history: make(map[string]map[uint64]mvccModelEntry),
	}
}

func (m *mvccModel) applyMutations(ts uint64, mutations []Mutation) {
	for _, mut := range mutations {
		k := string(mut.Key)
		vers := m.history[k]
		if vers == nil {
			vers = make(map[uint64]mvccModelEntry)
			m.history[k] = vers
		}
		if mut.Delete {
			vers[ts] = mvccModelEntry{state: Tombstone}
		} else {
			var val []byte
			if len(mut.Value) > 0 {
				val = append([]byte(nil), mut.Value...)
			}
			vers[ts] = mvccModelEntry{state: Present, value: val}
		}
	}
}

func (m *mvccModel) applyGroups(groups []CommitGroup) {
	for _, g := range groups {
		m.applyMutations(g.Timestamp, g.Mutations)
	}
}

func (m *mvccModel) getAt(key string, readTS uint64) Result {
	vers := m.history[key]
	var bestTS uint64
	var best mvccModelEntry
	found := false
	for ts, entry := range vers {
		if ts <= readTS && (!found || ts > bestTS) {
			bestTS = ts
			best = entry
			found = true
		}
	}
	if !found {
		return Result{State: Absent}
	}
	if best.state == Tombstone {
		return Result{State: Tombstone, Timestamp: bestTS}
	}
	var val []byte
	if len(best.value) > 0 {
		val = append([]byte(nil), best.value...)
	}
	return Result{State: Present, Value: val, Timestamp: bestTS}
}

// prune mirrors Store.PruneVersions exact retention semantics:
//   - all versions with ts > floor are retained
//   - among versions with ts <= floor, only the newest (anchor) is considered:
//     if Present, it is retained and older <= floor versions are removed;
//     if Tombstone, the tombstone anchor and all older <= floor versions are removed.
func (m *mvccModel) prune(floor uint64) {
	for k, vers := range m.history {
		var anchorTS uint64
		var anchor mvccModelEntry
		haveAnchor := false
		for ts, entry := range vers {
			if ts <= floor && (!haveAnchor || ts > anchorTS) {
				anchorTS = ts
				anchor = entry
				haveAnchor = true
			}
		}
		if !haveAnchor {
			continue
		}
		for ts := range vers {
			if ts > floor {
				continue
			}
			if ts < anchorTS || (ts == anchorTS && anchor.state == Tombstone) {
				delete(vers, ts)
			}
		}
		if len(vers) == 0 {
			delete(m.history, k)
		}
	}
}

func (m *mvccModel) expectedVersions(opts VersionIteratorOptions) []Version {
	keys := make([]string, 0, len(m.history))
	for k := range m.history {
		kb := []byte(k)
		if opts.ExactKey != nil && !bytes.Equal(kb, opts.ExactKey) {
			continue
		}
		if len(opts.Prefix) > 0 && !bytes.HasPrefix(kb, opts.Prefix) {
			continue
		}
		if opts.LowerBound != nil && bytes.Compare(kb, opts.LowerBound) < 0 {
			continue
		}
		if opts.UpperBound != nil && bytes.Compare(kb, opts.UpperBound) >= 0 {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var out []Version
	for _, k := range keys {
		vers := m.history[k]
		tss := make([]uint64, 0, len(vers))
		for ts := range vers {
			if opts.ReadTimestamp != 0 && ts > opts.ReadTimestamp {
				continue
			}
			tss = append(tss, ts)
		}
		// Forward order is (logical key ascending, timestamp descending).
		sort.Slice(tss, func(i, j int) bool { return tss[i] > tss[j] })
		for _, ts := range tss {
			entry := vers[ts]
			var val []byte
			if entry.state == Present && len(entry.value) > 0 {
				val = append([]byte(nil), entry.value...)
			}
			out = append(out, Version{
				Key:       []byte(k),
				Value:     val,
				Timestamp: ts,
				State:     entry.state,
			})
		}
	}
	if opts.Reverse {
		for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
			out[i], out[j] = out[j], out[i]
		}
	}
	return out
}

func (m *mvccModel) liveKeysInRange(lo, hi string, readTS uint64) []string {
	var keys []string
	for k := range m.history {
		if k < lo || k >= hi {
			continue
		}
		if res := m.getAt(k, readTS); res.State == Present {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys
}

func (m *mvccModel) maxTimestamp() uint64 {
	var maxTS uint64
	for _, vers := range m.history {
		for ts := range vers {
			if ts > maxTS {
				maxTS = ts
			}
		}
	}
	return maxTS
}

type mvccPinnedSnap struct {
	id       int
	opts     VersionIteratorOptions
	it       *VersionIterator
	expected []Version
	cursor   int
}

func (p *mvccPinnedSnap) close(t *testing.T) {
	t.Helper()
	if p.it != nil {
		if err := p.it.Close(); err != nil {
			t.Fatalf("pinned snapshot %d Close: %v", p.id, err)
		}
		p.it = nil
	}
}

func (p *mvccPinnedSnap) advancePartial(t *testing.T, count int, label string) {
	t.Helper()
	for i := 0; i < count && p.cursor < len(p.expected); i++ {
		if !p.it.Valid() {
			t.Fatalf("%s: pinned snapshot %d exhausted early at idx=%d/%d (err=%v)", label, p.id, p.cursor, len(p.expected), p.it.Error())
		}
		got := p.it.Entry()
		assertVersionEqual(t, fmt.Sprintf("%s/pin%d/idx%d", label, p.id, p.cursor), got, p.expected[p.cursor])
		if p.opts.ReadTimestamp != 0 && got.Timestamp > p.opts.ReadTimestamp {
			t.Fatalf("%s: pinned snapshot %d observed future timestamp %d > %d", label, p.id, got.Timestamp, p.opts.ReadTimestamp)
		}
		p.cursor++
		p.it.Next()
	}
}

func (p *mvccPinnedSnap) drainAndVerify(t *testing.T, label string) {
	t.Helper()
	for p.it.Valid() {
		if p.cursor >= len(p.expected) {
			got := p.it.Entry()
			t.Fatalf("%s: pinned snapshot %d returned extra entry %q@%d state=%d beyond expected len=%d",
				label, p.id, got.Key, got.Timestamp, got.State, len(p.expected))
		}
		got := p.it.Entry()
		assertVersionEqual(t, fmt.Sprintf("%s/pin%d/idx%d", label, p.id, p.cursor), got, p.expected[p.cursor])
		if p.opts.ReadTimestamp != 0 && got.Timestamp > p.opts.ReadTimestamp {
			t.Fatalf("%s: pinned snapshot %d observed future timestamp %d > %d", label, p.id, got.Timestamp, p.opts.ReadTimestamp)
		}
		p.cursor++
		p.it.Next()
	}
	if err := p.it.Error(); err != nil {
		t.Fatalf("%s: pinned snapshot %d iterator error: %v", label, p.id, err)
	}
	if p.cursor != len(p.expected) {
		t.Fatalf("%s: pinned snapshot %d returned %d entries, want %d", label, p.id, p.cursor, len(p.expected))
	}
	p.close(t)
}

func assertVersionEqual(t *testing.T, label string, got, want Version) {
	t.Helper()
	if !bytes.Equal(got.Key, want.Key) || got.Timestamp != want.Timestamp || got.State != want.State || !bytes.Equal(got.Value, want.Value) {
		t.Fatalf("%s: got (key=%q ts=%d state=%d val=%q), want (key=%q ts=%d state=%d val=%q)",
			label, got.Key, got.Timestamp, got.State, got.Value, want.Key, want.Timestamp, want.State, want.Value)
	}
}

func assertResultEqual(t *testing.T, label string, got, want Result) {
	t.Helper()
	if got.State != want.State || got.Timestamp != want.Timestamp || !bytes.Equal(got.Value, want.Value) {
		t.Fatalf("%s: got (state=%d ts=%d val=%q), want (state=%d ts=%d val=%q)",
			label, got.State, got.Timestamp, got.Value, want.State, want.Timestamp, want.Value)
	}
}

type mvccFuzzConfig struct {
	name                  string
	profile               treedb.Profile
	pointers              bool
	indexPrimaryDirectory bool
	seed                  int64
	steps                 int
	keyCount              int
	reopenEvery           int
}

func openMVCCFuzzDB(t *testing.T, dir string, cfg mvccFuzzConfig) *treedb.DB {
	t.Helper()
	opts := treedb.OptionsFor(cfg.profile, dir)
	opts.MemtableMode = "cow_btree"
	opts.MemtableShards = 4
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundIndexVacuumInterval = -1
	opts.IndexPrimaryDirectory = cfg.indexPrimaryDirectory
	opts.ValueLog.ForcePointers = cfg.pointers
	if cfg.pointers {
		opts.ValueLog.PointerThreshold = 1
	} else {
		opts.ValueLog.PointerThreshold = 4096
	}
	db, err := treedb.Open(opts)
	if err != nil {
		t.Fatalf("treedb.Open(%s): %v", cfg.name, err)
	}
	return db
}

func verifyMVCCFullParity(t *testing.T, store *Store, model *mvccModel, keys []string, probeTSs []uint64, label string) {
	t.Helper()
	floor, err := store.DiscardFloor()
	if err != nil {
		t.Fatalf("%s: DiscardFloor: %v", label, err)
	}
	if floor != model.discardFloor {
		t.Fatalf("%s: DiscardFloor=%d, want %d", label, floor, model.discardFloor)
	}

	// Verify floor rejection boundary when floor > 0.
	if floor > 0 {
		if _, err := store.GetAt([]byte(keys[0]), floor); !errors.Is(err, ErrReadBeforeDiscardFloor) {
			t.Fatalf("%s: GetAt(floor=%d) err=%v, want ErrReadBeforeDiscardFloor", label, floor, err)
		}
		if _, err := store.GetManyAt([][]byte{[]byte(keys[0]), []byte(keys[1])}, floor); !errors.Is(err, ErrReadBeforeDiscardFloor) {
			t.Fatalf("%s: GetManyAt(floor=%d) err=%v, want ErrReadBeforeDiscardFloor", label, floor, err)
		}
		if it, err := store.IterateVersions(VersionIteratorOptions{ReadTimestamp: floor}); !errors.Is(err, ErrReadBeforeDiscardFloor) {
			if it != nil {
				_ = it.Close()
			}
			t.Fatalf("%s: IterateVersions(floor=%d) err=%v, want ErrReadBeforeDiscardFloor", label, floor, err)
		}
		if err := store.CommitAt(floor, []Mutation{{Key: []byte(keys[0]), Value: []byte("rejected")}}, CommitRelaxed); !errors.Is(err, ErrVersionBelowDiscardFloor) {
			t.Fatalf("%s: CommitAt(floor=%d) err=%v, want ErrVersionBelowDiscardFloor", label, floor, err)
		}
	}

	// Point reads (GetAt) and batch reads (GetManyAt) across probe timestamps > floor.
	batchKeys := make([][]byte, 0, min(len(keys), MaxGetManyAtKeys))
	for i := 0; i < len(keys) && i < MaxGetManyAtKeys; i++ {
		batchKeys = append(batchKeys, []byte(keys[i]))
	}
	for _, ts := range probeTSs {
		if ts == 0 || ts <= floor {
			continue
		}
		for _, k := range keys {
			got, err := store.GetAt([]byte(k), ts)
			if err != nil {
				t.Fatalf("%s: GetAt(%q, %d): %v", label, k, ts, err)
			}
			want := model.getAt(k, ts)
			assertResultEqual(t, fmt.Sprintf("%s/GetAt(%s@%d)", label, k, ts), got, want)
		}
		many, err := store.GetManyAt(batchKeys, ts)
		if err != nil {
			t.Fatalf("%s: GetManyAt(ts=%d): %v", label, ts, err)
		}
		if len(many) != len(batchKeys) {
			t.Fatalf("%s: GetManyAt(ts=%d) len=%d, want %d", label, ts, len(many), len(batchKeys))
		}
		for i, k := range batchKeys {
			if many[i].Err != nil {
				t.Fatalf("%s: GetManyAt[%d](%q@%d) item err: %v", label, i, k, ts, many[i].Err)
			}
			want := model.getAt(string(k), ts)
			assertResultEqual(t, fmt.Sprintf("%s/GetManyAt(%s@%d)", label, k, ts), many[i].Result, want)
		}
	}

	// Full forward + reverse retained version scan parity.
	for _, rev := range []bool{false, true} {
		opts := VersionIteratorOptions{Reverse: rev}
		it, err := store.IterateVersions(opts)
		if err != nil {
			t.Fatalf("%s: IterateVersions(rev=%t): %v", label, rev, err)
		}
		var got []Version
		for it.Valid() {
			got = append(got, it.Entry())
			it.Next()
		}
		if err := it.Error(); err != nil {
			_ = it.Close()
			t.Fatalf("%s: IterateVersions(rev=%t) iter err: %v", label, rev, err)
		}
		if err := it.Close(); err != nil {
			t.Fatalf("%s: IterateVersions(rev=%t) close err: %v", label, rev, err)
		}
		want := model.expectedVersions(opts)
		if len(got) != len(want) {
			t.Fatalf("%s: IterateVersions(rev=%t) len=%d, want %d", label, rev, len(got), len(want))
		}
		for i := range want {
			assertVersionEqual(t, fmt.Sprintf("%s/iter(rev=%t)[%d]", label, rev, i), got[i], want[i])
		}
	}

	// NextKey forward scan at newest probe timestamp > floor.
	for _, ts := range probeTSs {
		if ts == 0 || ts <= floor {
			continue
		}
		it, err := store.IterateVersions(VersionIteratorOptions{ReadTimestamp: ts})
		if err != nil {
			t.Fatalf("%s: IterateVersions(NextKey ts=%d): %v", label, ts, err)
		}
		itClosed := false
		defer func() {
			if !itClosed && it != nil {
				_ = it.Close()
			}
		}()
		seenKeys := make(map[string]struct{})
		for it.Valid() {
			v := it.Entry()
			k := string(v.Key)
			if _, dup := seenKeys[k]; dup {
				t.Fatalf("%s: NextKey(ts=%d) visited duplicate logical key %q", label, ts, k)
			}
			seenKeys[k] = struct{}{}
			want := model.getAt(k, ts)
			assertResultEqual(t, fmt.Sprintf("%s/NextKey(%s@%d)", label, k, ts), Result{State: v.State, Value: v.Value, Timestamp: v.Timestamp}, want)
			it.NextKey()
		}
		if err := it.Error(); err != nil {
			t.Fatalf("%s: NextKey(ts=%d) iter err: %v", label, ts, err)
		}
		if err := it.Close(); err != nil {
			t.Fatalf("%s: NextKey(ts=%d) close err: %v", label, ts, err)
		}
		itClosed = true
		for _, k := range keys {
			want := model.getAt(k, ts)
			_, seen := seenKeys[k]
			if want.State == Absent && seen {
				t.Fatalf("%s: NextKey(ts=%d) unexpectedly saw absent key %q", label, ts, k)
			}
			if want.State != Absent && !seen {
				t.Fatalf("%s: NextKey(ts=%d) missed visible key %q (state=%d ts=%d)", label, ts, k, want.State, want.Timestamp)
			}
		}
		break
	}
}

func runStorageMVCCFuzz(t *testing.T, cfg mvccFuzzConfig) {
	t.Helper()
	rng := rand.New(rand.NewSource(cfg.seed))
	dir := t.TempDir()
	db := openMVCCFuzzDB(t, dir, cfg)
	closed := false
	defer func() {
		if !closed && db != nil {
			_ = db.Close()
		}
	}()

	store := New(db)
	model := newMVCCModel()
	keys := make([]string, cfg.keyCount)
	for i := range keys {
		keys[i] = fmt.Sprintf("k/%03d", i)
	}

	var pinned []*mvccPinnedSnap
	closeAllPinned := func(label string) {
		for _, p := range pinned {
			p.drainAndVerify(t, label)
		}
		pinned = pinned[:0]
	}
	defer func() {
		for _, p := range pinned {
			if p.it != nil {
				_ = p.it.Close()
			}
		}
	}()

	var nextTS uint64 = 10
	nextPinID := 1
	randValue := func(step int) []byte {
		switch rng.Intn(5) {
		case 0:
			return []byte{} // empty value
		case 1:
			return bytes.Repeat([]byte{byte('a' + (step % 26))}, 128+rng.Intn(256))
		default:
			return []byte(fmt.Sprintf("v-%d-%d", step, rng.Intn(100000)))
		}
	}
	randMode := func() CommitMode {
		if rng.Intn(2) == 0 {
			return CommitDurable
		}
		return CommitRelaxed
	}
	probeTimestamps := func() []uint64 {
		set := map[uint64]struct{}{nextTS: {}, nextTS + 5: {}}
		if model.discardFloor > 0 {
			set[model.discardFloor+1] = struct{}{}
		}
		// Iterate sorted keys and sorted timestamps for deterministic seed replay.
		for _, k := range keys {
			vers := model.history[k]
			if len(vers) == 0 {
				continue
			}
			tss := make([]uint64, 0, len(vers))
			for ts := range vers {
				if ts > model.discardFloor {
					tss = append(tss, ts)
				}
			}
			sort.Slice(tss, func(i, j int) bool { return tss[i] < tss[j] })
			for _, ts := range tss {
				set[ts] = struct{}{}
				if len(set) >= 6 {
					break
				}
			}
			if len(set) >= 6 {
				break
			}
		}
		out := make([]uint64, 0, len(set))
		for ts := range set {
			out = append(out, ts)
		}
		sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
		return out
	}

	for step := 1; step <= cfg.steps; step++ {
		op := rng.Intn(100)
		switch {
		case op < 30:
			// Single or multi-key CommitAt (including occasional out-of-order timestamp > discardFloor).
			ts := nextTS
			nextTS += uint64(1 + rng.Intn(3))
			if model.discardFloor+2 < ts && rng.Intn(5) == 0 {
				// Pick a legal historical timestamp above discardFloor.
				span := ts - (model.discardFloor + 1)
				ts = model.discardFloor + 1 + uint64(rng.Int63n(int64(span)))
			}
			n := 1 + rng.Intn(4)
			seen := make(map[string]struct{}, n)
			muts := make([]Mutation, 0, n)
			for i := 0; i < n; i++ {
				k := keys[rng.Intn(len(keys))]
				if _, dup := seen[k]; dup {
					continue
				}
				seen[k] = struct{}{}
				if rng.Intn(4) == 0 {
					muts = append(muts, Mutation{Key: []byte(k), Delete: true})
				} else {
					muts = append(muts, Mutation{Key: []byte(k), Value: randValue(step)})
				}
			}
			if err := store.CommitAt(ts, muts, randMode()); err != nil {
				t.Fatalf("seed=%d step=%d CommitAt(ts=%d): %v", cfg.seed, step, ts, err)
			}
			model.applyMutations(ts, muts)

		case op < 46:
			// CommitGroupAt with 2-3 distinct timestamps (may touch same key across timestamps).
			gCount := 2 + rng.Intn(2)
			groups := make([]CommitGroup, 0, gCount)
			usedTS := make(map[uint64]struct{}, gCount)
			for g := 0; g < gCount; g++ {
				ts := nextTS
				nextTS += uint64(1 + rng.Intn(2))
				if _, dup := usedTS[ts]; dup {
					continue
				}
				usedTS[ts] = struct{}{}
				kCount := 1 + rng.Intn(3)
				seen := make(map[string]struct{}, kCount)
				muts := make([]Mutation, 0, kCount)
				for i := 0; i < kCount; i++ {
					k := keys[rng.Intn(len(keys))]
					if _, dup := seen[k]; dup {
						continue
					}
					seen[k] = struct{}{}
					if rng.Intn(3) == 0 {
						muts = append(muts, Mutation{Key: []byte(k), Delete: true})
					} else {
						muts = append(muts, Mutation{Key: []byte(k), Value: randValue(step + g)})
					}
				}
				groups = append(groups, CommitGroup{Timestamp: ts, Mutations: muts})
			}
			if err := store.CommitGroupAt(groups, randMode()); err != nil {
				t.Fatalf("seed=%d step=%d CommitGroupAt: %v", cfg.seed, step, err)
			}
			model.applyGroups(groups)

		case op < 58:
			// Logical range delete: atomically tombstone all live keys in [lo, hi).
			a := rng.Intn(len(keys))
			b := rng.Intn(len(keys))
			if a > b {
				a, b = b, a
			}
			lo := keys[a]
			hi := keys[b] + "\xff"
			ts := nextTS
			nextTS += 2
			live := model.liveKeysInRange(lo, hi, ts)
			if len(live) == 0 {
				continue
			}
			muts := make([]Mutation, len(live))
			for i, k := range live {
				muts[i] = Mutation{Key: []byte(k), Delete: true}
			}
			if err := store.CommitAt(ts, muts, randMode()); err != nil {
				t.Fatalf("seed=%d step=%d range-delete CommitAt(ts=%d, %d keys): %v", cfg.seed, step, ts, len(muts), err)
			}
			model.applyMutations(ts, muts)

		case op < 72:
			// Pin a historical snapshot iterator (max 4 concurrent pins).
			if len(pinned) >= 4 {
				// Drain oldest pin first.
				pinned[0].drainAndVerify(t, fmt.Sprintf("seed=%d/step=%d/unpin", cfg.seed, step))
				pinned = pinned[1:]
			}
			var readTS uint64
			if rng.Intn(4) != 0 {
				// Pin at a specific timestamp > discardFloor.
				minTS := model.discardFloor + 1
				maxTS := nextTS + 1
				if maxTS <= minTS {
					readTS = minTS
				} else {
					readTS = minTS + uint64(rng.Int63n(int64(maxTS-minTS)))
				}
			}
			opts := VersionIteratorOptions{
				ReadTimestamp: readTS,
				Reverse:       rng.Intn(3) == 0,
			}
			if rng.Intn(3) == 0 {
				a := rng.Intn(len(keys))
				b := rng.Intn(len(keys))
				if a > b {
					a, b = b, a
				}
				opts.LowerBound = []byte(keys[a])
				if b+1 < len(keys) {
					opts.UpperBound = []byte(keys[b+1])
				}
			}
			it, err := store.IterateVersions(opts)
			if err != nil {
				t.Fatalf("seed=%d step=%d IterateVersions(readTS=%d rev=%t): %v", cfg.seed, step, opts.ReadTimestamp, opts.Reverse, err)
			}
			snap := &mvccPinnedSnap{
				id:       nextPinID,
				opts:     opts,
				it:       it,
				expected: model.expectedVersions(opts),
			}
			nextPinID++
			// Append before advancePartial so deferred cleanup always closes the iterator on failure.
			pinned = append(pinned, snap)
			// Partially advance half the pinned iterators so we test mid-iteration snapshot stability across writes + prune.
			if len(snap.expected) > 1 && rng.Intn(2) == 0 {
				snap.advancePartial(t, 1+rng.Intn(len(snap.expected)/2), fmt.Sprintf("seed=%d/step=%d/partial", cfg.seed, step))
			}

		case op < 86:
			// AdvanceDiscardFloor + PruneVersions + optional Checkpoint / ValueLogGC while pinned snapshots remain open!
			maxTS := model.maxTimestamp()
			if maxTS > model.discardFloor+1 {
				delta := uint64(1 + rng.Int63n(int64(maxTS-model.discardFloor-1)))
				newFloor := model.discardFloor + delta
				if err := store.AdvanceDiscardFloor(newFloor, randMode()); err != nil {
					t.Fatalf("seed=%d step=%d AdvanceDiscardFloor(%d): %v", cfg.seed, step, newFloor, err)
				}
				model.discardFloor = newFloor
				batchSize := 1 + rng.Intn(8)
				if _, err := store.PruneVersions(PruneOptions{BatchSize: batchSize, Mode: randMode()}); err != nil {
					t.Fatalf("seed=%d step=%d PruneVersions(floor=%d): %v", cfg.seed, step, newFloor, err)
				}
				model.prune(newFloor)
				if rng.Intn(2) == 0 {
					if err := db.Checkpoint(); err != nil {
						t.Fatalf("seed=%d step=%d Checkpoint after prune: %v", cfg.seed, step, err)
					}
				}
				if cfg.pointers && rng.Intn(3) == 0 {
					if _, err := db.ValueLogGC(context.Background(), treedb.ValueLogGCOptions{}); err != nil {
						t.Fatalf("seed=%d step=%d ValueLogGC: %v", cfg.seed, step, err)
					}
				}
			}

		default:
			// Verify parity mid-run.
			verifyMVCCFullParity(t, store, model, keys, probeTimestamps(), fmt.Sprintf("seed=%d/step=%d/mid", cfg.seed, step))
		}

		if cfg.reopenEvery > 0 && step%cfg.reopenEvery == 0 {
			// Verify and close all pinned snapshots before clean close + reopen.
			closeAllPinned(fmt.Sprintf("seed=%d/step=%d/pre_reopen", cfg.seed, step))
			if err := db.Checkpoint(); err != nil {
				t.Fatalf("seed=%d step=%d pre-reopen Checkpoint: %v", cfg.seed, step, err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("seed=%d step=%d Close: %v", cfg.seed, step, err)
			}
			closed = true
			db = openMVCCFuzzDB(t, dir, cfg)
			closed = false
			store = New(db)
			verifyMVCCFullParity(t, store, model, keys, probeTimestamps(), fmt.Sprintf("seed=%d/step=%d/post_reopen", cfg.seed, step))
		}
	}

	// Drain remaining pinned snapshots (proving they survived all writes/prunes/checkpoints intact).
	closeAllPinned(fmt.Sprintf("seed=%d/final_pins", cfg.seed))
	verifyMVCCFullParity(t, store, model, keys, probeTimestamps(), fmt.Sprintf("seed=%d/final_live", cfg.seed))

	// Final clean reopen + full verification.
	if err := db.Close(); err != nil {
		t.Fatalf("seed=%d final Close: %v", cfg.seed, err)
	}
	closed = true
	db = openMVCCFuzzDB(t, dir, cfg)
	closed = false
	store = New(db)
	verifyMVCCFullParity(t, store, model, keys, probeTimestamps(), fmt.Sprintf("seed=%d/final_reopen", cfg.seed))
}

// runStorageMVCCPrimaryOnlyGenerationFuzz exercises PRIMARY-only replacement
// (IndexPrimaryDirectory=true) across randomized overwrite/DATA-materialization
// rounds, verifying allocator generation retention on PRIMARY-only replacements,
// generation advance on DATA materialization, and exact reopen persistence.
func runStorageMVCCPrimaryOnlyGenerationFuzz(t *testing.T, seed int64, rounds int) {
	t.Helper()
	rng := rand.New(rand.NewSource(seed))
	dir := t.TempDir()
	cfg := mvccFuzzConfig{
		name:                  "primary_only_gen",
		profile:               treedb.ProfileNoWALFast,
		pointers:              false,
		indexPrimaryDirectory: true,
		seed:                  seed,
	}
	db := openMVCCFuzzDB(t, dir, cfg)
	closed := false
	defer func() {
		if !closed && db != nil {
			_ = db.Close()
		}
	}()

	statUint := func(key string) uint64 {
		t.Helper()
		raw := db.Stats()[key]
		v, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || v == 0 {
			t.Fatalf("stat %s missing or invalid: %q (%v)", key, raw, err)
		}
		return v
	}

	store := New(db)
	model := newMVCCModel()
	var keys []string

	// Bootstrap initial keys + DATA generation materialization.
	initMuts := make([]Mutation, 32)
	for i := range initMuts {
		k := fmt.Sprintf("p%03d", i)
		keys = append(keys, k)
		initMuts[i] = Mutation{Key: []byte(k), Value: []byte("init")}
	}
	if err := store.CommitAt(10, initMuts, CommitDurable); err != nil {
		t.Fatalf("bootstrap CommitAt: %v", err)
	}
	model.applyMutations(10, initMuts)
	bootstrapGen := statUint("treedb.durable_root.freelist.generation")

	seedMuts := make([]Mutation, 64)
	for i := range seedMuts {
		k := fmt.Sprintf("s%03d", i)
		keys = append(keys, k)
		seedMuts[i] = Mutation{Key: []byte(k), Value: []byte("seed")}
	}
	if err := store.CommitAt(11, seedMuts, CommitDurable); err != nil {
		t.Fatalf("seed DATA CommitAt: %v", err)
	}
	model.applyMutations(11, seedMuts)
	curGen := statUint("treedb.durable_root.freelist.generation")
	if curGen <= bootstrapGen {
		t.Fatalf("setup did not materialize DATA generation: %d -> %d", bootstrapGen, curGen)
	}
	curSeq := statUint("treedb.durable_root.commit_seq")

	var nextTS uint64 = 20
	for r := 0; r < rounds; r++ {
		// Pin a historical snapshot before PRIMARY-only replacements.
		pinTS := nextTS - 1
		it, err := store.IterateVersions(VersionIteratorOptions{ReadTimestamp: pinTS})
		if err != nil {
			t.Fatalf("round %d IterateVersions(ts=%d): %v", r, pinTS, err)
		}
		pin := &mvccPinnedSnap{
			id:       r + 1,
			opts:     VersionIteratorOptions{ReadTimestamp: pinTS},
			it:       it,
			expected: model.expectedVersions(VersionIteratorOptions{ReadTimestamp: pinTS}),
		}

		// Perform PRIMARY-only single-key same-timestamp replacements on existing key p031.
		// Overwriting the exact same physical MVCC key at ts=10 stays PRIMARY-only and must
		// retain the allocator generation while advancing commit_seq.
		genBefore := statUint("treedb.durable_root.freelist.generation")
		for rep := 0; rep < 3; rep++ {
			val := []byte(fmt.Sprintf("rep-%d-%d-%d", r, rep, rng.Intn(1000)))
			mut := []Mutation{{Key: []byte("p031"), Value: val}}
			if err := store.CommitAt(10, mut, CommitDurable); err != nil {
				pin.close(t)
				t.Fatalf("round %d rep %d PRIMARY-only CommitAt: %v", r, rep, err)
			}
			model.applyMutations(10, mut)
			nextSeq := statUint("treedb.durable_root.commit_seq")
			gotGen := statUint("treedb.durable_root.freelist.generation")
			if nextSeq <= curSeq {
				pin.close(t)
				t.Fatalf("round %d rep %d commit_seq did not advance: %d -> %d", r, rep, curSeq, nextSeq)
			}
			if gotGen != genBefore {
				pin.close(t)
				t.Fatalf("round %d rep %d PRIMARY-only replacement rebuilt DATA generation: before=%d after=%d", r, rep, genBefore, gotGen)
			}
			curSeq = nextSeq
		}

		// Now materialize new DATA with a 64-key batch at nextTS; generation must advance.
		ts := nextTS
		nextTS += 2
		batchMuts := make([]Mutation, 64)
		for i := range batchMuts {
			k := fmt.Sprintf("r%02d_%03d", r, i)
			keys = append(keys, k)
			batchMuts[i] = Mutation{Key: []byte(k), Value: []byte(fmt.Sprintf("mat-%d-%d", r, i))}
		}
		if err := store.CommitAt(ts, batchMuts, CommitDurable); err != nil {
			pin.close(t)
			t.Fatalf("round %d DATA CommitAt(ts=%d): %v", r, ts, err)
		}
		model.applyMutations(ts, batchMuts)
		genAfter := statUint("treedb.durable_root.freelist.generation")
		if genAfter <= genBefore {
			pin.close(t)
			t.Fatalf("round %d DATA materialization reused generation %d (before %d)", r, genAfter, genBefore)
		}
		curSeq = statUint("treedb.durable_root.commit_seq")

		// Verify pinned snapshot NEVER observed the new mutations!
		pin.drainAndVerify(t, fmt.Sprintf("primary_gen/round%d/pin", r))

		// Reopen and verify exact persistence.
		if err := db.Close(); err != nil {
			t.Fatalf("round %d Close: %v", r, err)
		}
		closed = true
		db = openMVCCFuzzDB(t, dir, cfg)
		closed = false
		store = New(db)
		verifyMVCCFullParity(t, store, model, keys, []uint64{10, 11, ts}, fmt.Sprintf("primary_gen/round%d/reopen", r))
		curSeq = statUint("treedb.durable_root.commit_seq")
	}
}

func TestStorageMVCCSmoke(t *testing.T) {
	t.Run("cmdwal_durable_inline", func(t *testing.T) {
		runStorageMVCCFuzz(t, mvccFuzzConfig{
			name:        "smoke_cmdwal_durable_inline",
			profile:     treedb.ProfileCommandWALDurable,
			pointers:    false,
			seed:        2026065661,
			steps:       80,
			keyCount:    12,
			reopenEvery: 40,
		})
	})

	t.Run("cmdwal_relaxed_pointers", func(t *testing.T) {
		runStorageMVCCFuzz(t, mvccFuzzConfig{
			name:        "smoke_cmdwal_relaxed_pointers",
			profile:     treedb.ProfileCommandWALRelaxed,
			pointers:    true,
			seed:        2026065662,
			steps:       80,
			keyCount:    12,
			reopenEvery: 40,
		})
	})

	t.Run("primary_only_generation_retention", func(t *testing.T) {
		runStorageMVCCPrimaryOnlyGenerationFuzz(t, 2026065663, 2)
	})
}

func TestStorageMVCCStress(t *testing.T) {
	if os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1 to run MVCC storagefuzz stress suite")
	}

	profiles := []struct {
		name    string
		profile treedb.Profile
	}{
		{"cmdwal_durable", treedb.ProfileCommandWALDurable},
		{"cmdwal_relaxed", treedb.ProfileCommandWALRelaxed},
		{"nowal_fast", treedb.ProfileNoWALFast},
	}
	var seedBase int64 = 2026065670
	for i, p := range profiles {
		for j, pointers := range []bool{false, true} {
			cfg := mvccFuzzConfig{
				name:        fmt.Sprintf("stress_%s_ptr=%t", p.name, pointers),
				profile:     p.profile,
				pointers:    pointers,
				seed:        seedBase + int64(i*10+j),
				steps:       220,
				keyCount:    24,
				reopenEvery: 55,
			}
			t.Run(cfg.name, func(t *testing.T) {
				runStorageMVCCFuzz(t, cfg)
			})
		}
	}

	t.Run("primary_only_generation_retention_deep", func(t *testing.T) {
		runStorageMVCCPrimaryOnlyGenerationFuzz(t, 2026065699, 5)
	})
}

func TestStorageMVCCRaceStress(t *testing.T) {
	if os.Getenv("TREEDB_STORAGEFUZZ_STRESS") != "1" {
		t.Skip("set TREEDB_STORAGEFUZZ_STRESS=1 to run MVCC race stress suite")
	}

	for _, tc := range []struct {
		name     string
		profile  treedb.Profile
		pointers bool
		seed     int64
	}{
		{"cmdwal_durable_inline", treedb.ProfileCommandWALDurable, false, 2026065701},
		{"cmdwal_relaxed_pointers", treedb.ProfileCommandWALRelaxed, true, 2026065702},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runStorageMVCCRaceChaos(t, tc.profile, tc.pointers, tc.seed)
		})
	}
}

func runStorageMVCCRaceChaos(t *testing.T, profile treedb.Profile, pointers bool, seed int64) {
	t.Helper()
	dir := t.TempDir()
	cfg := mvccFuzzConfig{
		name:     "race_" + string(profile),
		profile:  profile,
		pointers: pointers,
		seed:     seed,
	}
	db := openMVCCFuzzDB(t, dir, cfg)
	closed := false
	defer func() {
		if !closed && db != nil {
			_ = db.Close()
		}
	}()

	store := New(db)

	const (
		numWriters   = 3
		numReaders   = 4
		keysPerSpace = 16
		writesPerW   = 80
	)

	// Seed baseline versions at ts=1..10 so readers can immediately pin distinct historical versions.
	var oracleMu sync.RWMutex
	committed := make(map[string]map[uint64]mvccModelEntry)
	acked := make(map[string]map[uint64]mvccModelEntry)
	recordInMap := func(dst map[string]map[uint64]mvccModelEntry, ts uint64, muts []Mutation) {
		for _, m := range muts {
			k := string(m.Key)
			if dst[k] == nil {
				dst[k] = make(map[uint64]mvccModelEntry)
			}
			if m.Delete {
				dst[k][ts] = mvccModelEntry{state: Tombstone}
			} else {
				dst[k][ts] = mvccModelEntry{state: Present, value: append([]byte(nil), m.Value...)}
			}
		}
	}
	recordIntent := func(ts uint64, muts []Mutation) {
		oracleMu.Lock()
		recordInMap(committed, ts, muts)
		oracleMu.Unlock()
	}
	recordAcked := func(ts uint64, muts []Mutation) {
		oracleMu.Lock()
		recordInMap(acked, ts, muts)
		oracleMu.Unlock()
	}

	allKeys := make([]string, keysPerSpace)
	for i := range allKeys {
		allKeys[i] = fmt.Sprintf("rk/%02d", i)
	}
	for ts := uint64(1); ts <= 10; ts++ {
		muts := make([]Mutation, len(allKeys))
		for i, k := range allKeys {
			muts[i] = Mutation{Key: []byte(k), Value: []byte(fmt.Sprintf("seed-%s-%d", k, ts))}
		}
		if err := store.CommitAt(ts, muts, CommitDurable); err != nil {
			t.Fatalf("seed CommitAt(ts=%d): %v", ts, err)
		}
		recordIntent(ts, muts)
		recordAcked(ts, muts)
	}

	// Pin long-lived historical iterators at distinct timestamps BEFORE chaos starts.
	pinnedTS := []uint64{3, 6, 9}
	type racePin struct {
		ts       uint64
		it       *VersionIterator
		expected []Version
	}
	pins := make([]*racePin, 0, len(pinnedTS))
	defer func() {
		for _, p := range pins {
			if p.it != nil {
				_ = p.it.Close()
			}
		}
	}()
	for _, ts := range pinnedTS {
		it, err := store.IterateVersions(VersionIteratorOptions{ReadTimestamp: ts})
		if err != nil {
			t.Fatalf("pin IterateVersions(ts=%d): %v", ts, err)
		}
		// Exact full version sequence in forward order: (key ascending, ts descending).
		exp := make([]Version, 0, len(allKeys)*int(ts))
		for _, k := range allKeys {
			for vts := ts; vts >= 1; vts-- {
				exp = append(exp, Version{
					Key:       []byte(k),
					Value:     []byte(fmt.Sprintf("seed-%s-%d", k, vts)),
					Timestamp: vts,
					State:     Present,
				})
			}
		}
		pins = append(pins, &racePin{ts: ts, it: it, expected: exp})
	}

	var tsGen atomic.Uint64
	tsGen.Store(20)

	stopCh := make(chan struct{})
	errCh := make(chan error, numWriters+numReaders+2)
	reportErr := func(err error) {
		select {
		case errCh <- err:
		default:
		}
	}

	var writerWG sync.WaitGroup
	for w := 0; w < numWriters; w++ {
		writerWG.Add(1)
		go func(wid int) {
			defer writerWG.Done()
			rng := rand.New(rand.NewSource(seed + int64(wid+1)*1009))
			for i := 0; i < writesPerW; i++ {
				ts := tsGen.Add(1)
				n := 1 + rng.Intn(3)
				seen := make(map[string]struct{}, n)
				muts := make([]Mutation, 0, n)
				for j := 0; j < n; j++ {
					k := allKeys[rng.Intn(len(allKeys))]
					if _, dup := seen[k]; dup {
						continue
					}
					seen[k] = struct{}{}
					if rng.Intn(4) == 0 {
						muts = append(muts, Mutation{Key: []byte(k), Delete: true})
					} else {
						muts = append(muts, Mutation{Key: []byte(k), Value: []byte(fmt.Sprintf("w%d-i%d-ts%d", wid, i, ts))})
					}
				}
				// Record in intent oracle before commit so concurrent readers validating
				// committed values never race ahead of oracle visibility.
				recordIntent(ts, muts)
				mode := CommitRelaxed
				if i%4 == 0 {
					mode = CommitDurable
				}
				if err := store.CommitAt(ts, muts, mode); err != nil {
					reportErr(fmt.Errorf("writer %d step %d CommitAt(ts=%d): %w", wid, i, ts, err))
					return
				}
				recordAcked(ts, muts)
			}
		}(w)
	}

	var bgWG sync.WaitGroup
	// Concurrent readers checking snapshot isolation at distinct timestamps.
	for r := 0; r < numReaders; r++ {
		bgWG.Add(1)
		go func(rid int) {
			defer bgWG.Done()
			rng := rand.New(rand.NewSource(seed + int64(rid+1)*2027))
			batchKeys := [][]byte{[]byte(allKeys[0]), []byte(allKeys[1]), []byte(allKeys[2]), []byte(allKeys[3])}
			for {
				select {
				case <-stopCh:
					return
				default:
				}
				curMax := tsGen.Load()
				readTS := uint64(11) + uint64(rng.Int63n(int64(curMax-10)))
				k := allKeys[rng.Intn(len(allKeys))]
				res, err := store.GetAt([]byte(k), readTS)
				if err != nil {
					if errors.Is(err, ErrReadBeforeDiscardFloor) {
						continue
					}
					reportErr(fmt.Errorf("reader %d GetAt(%q, %d): %w", rid, k, readTS, err))
					return
				}
				// Every key has a retained Present seed at ts=10 (floor stays <= 18 and no tombstones exist <= 18),
				// so readTS >= 11 must never observe Absent.
				if res.State == Absent {
					reportErr(fmt.Errorf("reader %d GetAt(%q, %d) unexpectedly returned Absent", rid, k, readTS))
					return
				}
				if res.Timestamp > readTS {
					reportErr(fmt.Errorf("reader %d GetAt(%q, %d) observed future ts=%d", rid, k, readTS, res.Timestamp))
					return
				}
				oracleMu.RLock()
				want, ok := committed[k][res.Timestamp]
				oracleMu.RUnlock()
				if !ok || want.state != res.State || !bytes.Equal(want.value, res.Value) {
					reportErr(fmt.Errorf("reader %d GetAt(%q, %d) returned unmatched version ts=%d state=%d val=%q", rid, k, readTS, res.Timestamp, res.State, res.Value))
					return
				}

				if rng.Intn(3) == 0 {
					many, err := store.GetManyAt(batchKeys, readTS)
					if err != nil {
						if errors.Is(err, ErrReadBeforeDiscardFloor) {
							continue
						}
						reportErr(fmt.Errorf("reader %d GetManyAt(ts=%d): %w", rid, readTS, err))
						return
					}
					if len(many) != len(batchKeys) {
						reportErr(fmt.Errorf("reader %d GetManyAt(ts=%d) len=%d, want %d", rid, readTS, len(many), len(batchKeys)))
						return
					}
					for i, item := range many {
						if item.Err != nil {
							reportErr(fmt.Errorf("reader %d GetManyAt[%d](ts=%d): %w", rid, i, readTS, item.Err))
							return
						}
						if item.Result.State == Absent {
							reportErr(fmt.Errorf("reader %d GetManyAt[%d](%q, %d) unexpectedly returned Absent", rid, i, batchKeys[i], readTS))
							return
						}
						if item.Result.Timestamp > readTS {
							reportErr(fmt.Errorf("reader %d GetManyAt[%d](ts=%d) observed future ts=%d", rid, i, readTS, item.Result.Timestamp))
							return
						}
						bk := string(batchKeys[i])
						oracleMu.RLock()
						bwant, bok := committed[bk][item.Result.Timestamp]
						oracleMu.RUnlock()
						if !bok || bwant.state != item.Result.State || !bytes.Equal(bwant.value, item.Result.Value) {
							reportErr(fmt.Errorf("reader %d GetManyAt[%d](%q, %d) returned unmatched version ts=%d state=%d val=%q", rid, i, bk, readTS, item.Result.Timestamp, item.Result.State, item.Result.Value))
							return
						}
					}
				}

				if rng.Intn(5) == 0 {
					it, err := store.IterateVersions(VersionIteratorOptions{ReadTimestamp: readTS, Reverse: rng.Intn(2) == 0})
					if err != nil {
						if errors.Is(err, ErrReadBeforeDiscardFloor) {
							continue
						}
						reportErr(fmt.Errorf("reader %d IterateVersions(ts=%d): %w", rid, readTS, err))
						return
					}
					for it.Valid() {
						v := it.Entry()
						if v.Timestamp > readTS {
							_ = it.Close()
							reportErr(fmt.Errorf("reader %d IterateVersions(ts=%d) observed future ts=%d for %q", rid, readTS, v.Timestamp, v.Key))
							return
						}
						it.Next()
					}
					if err := it.Error(); err != nil {
						_ = it.Close()
						reportErr(fmt.Errorf("reader %d IterateVersions(ts=%d) iter err: %w", rid, readTS, err))
						return
					}
					if err := it.Close(); err != nil {
						reportErr(fmt.Errorf("reader %d IterateVersions(ts=%d) close err: %w", rid, readTS, err))
						return
					}
				}
			}
		}(r)
	}

	// Concurrent GC/prune/checkpoint goroutine advancing discard floor past the pinned timestamps
	// (proving pre-existing pinned iterators remain completely isolated!).
	bgWG.Add(1)
	go func() {
		defer bgWG.Done()
		var floor uint64 = 4
		for {
			select {
			case <-stopCh:
				return
			case <-time.After(10 * time.Millisecond):
			}
			// Keep floor safely below active writer timestamps so writers don't get ErrVersionBelowDiscardFloor.
			limit := uint64(12)
			if cur := tsGen.Load(); cur > 35 {
				limit = 18
			}
			if floor < limit {
				floor += 2
				if err := store.AdvanceDiscardFloor(floor, CommitRelaxed); err != nil {
					reportErr(fmt.Errorf("gc AdvanceDiscardFloor(%d): %w", floor, err))
					return
				}
			}
			if _, err := store.PruneVersions(PruneOptions{BatchSize: 4, Mode: CommitRelaxed}); err != nil {
				reportErr(fmt.Errorf("gc PruneVersions: %w", err))
				return
			}
			if err := db.Checkpoint(); err != nil {
				reportErr(fmt.Errorf("gc Checkpoint: %w", err))
				return
			}
		}
	}()

	writerWG.Wait()
	close(stopCh)
	bgWG.Wait()

	select {
	case err := <-errCh:
		t.Fatalf("race chaos error: %v", err)
	default:
	}

	// Ensure discard floor definitely advanced past all pinned timestamps (max pin=9)
	// and PruneVersions + Checkpoint ran BEFORE draining the pins.
	curFloor, err := store.DiscardFloor()
	if err != nil {
		t.Fatalf("post-chaos DiscardFloor: %v", err)
	}
	if curFloor < 12 {
		if err := store.AdvanceDiscardFloor(12, CommitDurable); err != nil {
			t.Fatalf("post-chaos AdvanceDiscardFloor(12): %v", err)
		}
		curFloor = 12
	}
	if _, err := store.PruneVersions(PruneOptions{BatchSize: 4, Mode: CommitDurable}); err != nil {
		t.Fatalf("post-chaos PruneVersions: %v", err)
	}
	if err := db.Checkpoint(); err != nil {
		t.Fatalf("post-chaos Checkpoint: %v", err)
	}
	if curFloor <= pinnedTS[len(pinnedTS)-1] {
		t.Fatalf("discardFloor=%d did not advance past max pinned ts=%d", curFloor, pinnedTS[len(pinnedTS)-1])
	}

	// Verify all pre-chaos pinned iterators STILL yield EVERY exact historical version at ts={3,6,9}
	// (48 / 96 / 144 entries) even though discardFloor advanced past them and PruneVersions + Checkpoint ran!
	for _, p := range pins {
		idx := 0
		for p.it.Valid() {
			if idx >= len(p.expected) {
				v := p.it.Entry()
				t.Fatalf("pinned iterator ts=%d returned extra entry %q@%d beyond expected len=%d", p.ts, v.Key, v.Timestamp, len(p.expected))
			}
			v := p.it.Entry()
			if v.Timestamp > p.ts {
				t.Fatalf("pinned iterator ts=%d observed future ts=%d for %q", p.ts, v.Timestamp, v.Key)
			}
			assertVersionEqual(t, fmt.Sprintf("race_pin_ts=%d[%d]", p.ts, idx), v, p.expected[idx])
			idx++
			p.it.Next()
		}
		if err := p.it.Error(); err != nil {
			t.Fatalf("pinned iterator ts=%d err: %v", p.ts, err)
		}
		if err := p.it.Close(); err != nil {
			t.Fatalf("pinned iterator ts=%d close: %v", p.ts, err)
		}
		p.it = nil
		if idx != len(p.expected) {
			t.Fatalf("pinned iterator ts=%d returned %d versions, want %d", p.ts, idx, len(p.expected))
		}
	}

	// Reopen and verify exact newest acknowledged version for every key after concurrent chaos.
	if err := db.Close(); err != nil {
		t.Fatalf("post-chaos Close: %v", err)
	}
	closed = true
	db = openMVCCFuzzDB(t, dir, cfg)
	closed = false
	store = New(db)
	finalTS := tsGen.Load() + 10
	for _, k := range allKeys {
		res, err := store.GetAt([]byte(k), finalTS)
		if err != nil {
			t.Fatalf("post-reopen GetAt(%q, %d): %v", k, finalTS, err)
		}
		var wantTS uint64
		var want mvccModelEntry
		oracleMu.RLock()
		for ts, entry := range acked[k] {
			if ts > wantTS {
				wantTS = ts
				want = entry
			}
		}
		oracleMu.RUnlock()
		wantRes := Result{State: want.state, Value: want.value, Timestamp: wantTS}
		assertResultEqual(t, fmt.Sprintf("post_reopen/GetAt(%s@%d)", k, finalTS), res, wantRes)
	}
}
