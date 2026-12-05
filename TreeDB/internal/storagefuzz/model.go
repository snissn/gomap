package storagefuzz

import (
	"bytes"
	"fmt"
	"sort"
)

// KV is a single key/value pair returned by reference Model range queries.
type KV struct {
	Key   []byte
	Value []byte
}

var emptyValueBytes = []byte{}

// Model is a pure in-memory reference KV model with explicit key presence.
// Present empty values are stored as non-nil []byte{}; absent keys are not in
// the underlying map. Stored value slices are immutable after insertion so
// Clone can share value payloads safely without deep-copying bytes.
type Model struct {
	data map[string][]byte
}

// NewModel creates an empty reference Model.
func NewModel() *Model {
	return &Model{data: make(map[string][]byte)}
}

// Clone returns an isolated copy of m suitable for versioned snapshot
// verification. Because stored value slices are immutable, Clone copies only
// the map entries (O(keys)) rather than duplicating value bytes.
func (m *Model) Clone() *Model {
	out := &Model{data: make(map[string][]byte, len(m.data))}
	for k, v := range m.data {
		out.data[k] = v
	}
	return out
}

// Len returns the number of present keys in m.
func (m *Model) Len() int {
	return len(m.data)
}

// Get looks up key in m. A missing key returns (nil, false). A present empty
// value returns ([]byte{}, true).
func (m *Model) Get(key []byte) ([]byte, bool) {
	v, ok := m.data[string(key)]
	if !ok {
		return nil, false
	}
	cp := make([]byte, len(v))
	copy(cp, v)
	return cp, true
}

// Set writes key -> val into m. A nil val is normalized to present []byte{}.
// Input bytes are copied once and treated as immutable thereafter.
func (m *Model) Set(key, val []byte) {
	if len(val) == 0 {
		m.data[string(key)] = emptyValueBytes
		return
	}
	cp := make([]byte, len(val))
	copy(cp, val)
	m.data[string(key)] = cp
}

// Delete removes key from m.
func (m *Model) Delete(key []byte) {
	delete(m.data, string(key))
}

// IsDeleteRangeNoop matches TreeDB/batch.IsDeleteRangeNoop semantics:
// nil means unbounded; non-nil end <= non-nil start is empty/reversed;
// [nil, "") is empty because "" is the minimum concrete key.
func IsDeleteRangeNoop(start, end []byte) bool {
	if start != nil && end != nil && bytes.Compare(start, end) >= 0 {
		return true
	}
	return start == nil && end != nil && len(end) == 0
}

// KeyInRange reports whether key is inside the half-open interval [start, end),
// where nil means unbounded on that side.
func KeyInRange(key, start, end []byte) bool {
	if IsDeleteRangeNoop(start, end) {
		return false
	}
	if start != nil && bytes.Compare(key, start) < 0 {
		return false
	}
	if end != nil && bytes.Compare(key, end) >= 0 {
		return false
	}
	return true
}

// DeleteRange deletes all keys in the half-open interval [start, end).
func (m *Model) DeleteRange(start, end []byte) {
	if IsDeleteRangeNoop(start, end) {
		return
	}
	for k := range m.data {
		if KeyInRange([]byte(k), start, end) {
			delete(m.data, k)
		}
	}
}

// ApplyBatch atomically applies ops in exact submission order.
func (m *Model) ApplyBatch(ops []BatchOp) {
	for _, op := range ops {
		switch op.Kind {
		case BatchSet:
			m.Set(op.Key, op.Value.Materialize())
		case BatchDelete:
			m.Delete(op.Key)
		case BatchDeleteRange:
			start, end := op.RangeBounds()
			m.DeleteRange(start, end)
		}
	}
}

// Range returns all key/value pairs in [start, end) in ascending key order.
func (m *Model) Range(start, end []byte) []KV {
	if IsDeleteRangeNoop(start, end) {
		return nil
	}
	keys := make([]string, 0, len(m.data))
	for k := range m.data {
		if KeyInRange([]byte(k), start, end) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	out := make([]KV, 0, len(keys))
	for _, k := range keys {
		v := m.data[k]
		cp := make([]byte, len(v))
		copy(cp, v)
		out = append(out, KV{Key: []byte(k), Value: cp})
	}
	return out
}

// ReverseRange returns all key/value pairs in [start, end) in descending key order.
func (m *Model) ReverseRange(start, end []byte) []KV {
	fwd := m.Range(start, end)
	for i, j := 0, len(fwd)-1; i < j; i, j = i+1, j-1 {
		fwd[i], fwd[j] = fwd[j], fwd[i]
	}
	return fwd
}

// SnapshotMap returns a deep copy of m's full key/value map.
func (m *Model) SnapshotMap() map[string][]byte {
	out := make(map[string][]byte, len(m.data))
	for k, v := range m.data {
		cp := make([]byte, len(v))
		copy(cp, v)
		out[k] = cp
	}
	return out
}

// EqualMap checks exact key-set and value equality against got, distinguishing
// missing keys from present empty-value ([]byte{}) keys.
func (m *Model) EqualMap(got map[string][]byte) error {
	return compareStateMaps(m.data, got)
}

func compareStateMaps(want, got map[string][]byte) error {
	if len(want) != len(got) {
		// Report the first concrete key mismatch for actionable diagnostics.
		for k, wv := range want {
			gv, ok := got[k]
			if !ok {
				return fmt.Errorf("missing key %q (want len=%d)", k, len(wv))
			}
			if gv == nil {
				return fmt.Errorf("key %q has nil value slice (want non-nil len=%d)", k, len(wv))
			}
			if !bytes.Equal(wv, gv) {
				return fmt.Errorf("key %q value mismatch: got len=%d want len=%d", k, len(gv), len(wv))
			}
		}
		for k, gv := range got {
			if _, ok := want[k]; !ok {
				return fmt.Errorf("unexpected extra key %q (got len=%d)", k, len(gv))
			}
		}
		return fmt.Errorf("key count mismatch: got %d want %d", len(got), len(want))
	}
	for k, wv := range want {
		gv, ok := got[k]
		if !ok {
			return fmt.Errorf("missing key %q (want len=%d)", k, len(wv))
		}
		if gv == nil {
			return fmt.Errorf("key %q has nil value slice (want non-nil len=%d)", k, len(wv))
		}
		if !bytes.Equal(wv, gv) {
			return fmt.Errorf("key %q value mismatch: got len=%d want len=%d", k, len(gv), len(wv))
		}
	}
	return nil
}

// RecoveryMode specifies whether recovery must match the exact latest acked
// state (clean close/reopen) or any legal whole-history prefix at or above the
// last durability barrier (crash recovery).
type RecoveryMode uint8

const (
	// RecoveryClean requires exact equality with the latest acknowledged state.
	RecoveryClean RecoveryMode = iota
	// RecoveryCrash permits any whole-history prefix state from DurableIndex
	// through the latest issued atomic write unit (never mixing partial batches
	// or independent per-key states).
	RecoveryCrash
)

// HistoryEntry records one atomic write unit in the whole-history prefix log.
type HistoryEntry struct {
	Index   int
	Label   string
	Durable bool
	Acked   bool
	State   *Model
}

// HistoryOracle tracks the full ordered sequence of atomic write units,
// explicit durability barriers (SetSync, DeleteSync, Batch.WriteSync,
// Checkpoint, clean Close), and validates recovered DB states strictly against
// whole-history legal prefix states.
type HistoryOracle struct {
	entries      []HistoryEntry
	baseIndex    int
	durableIndex int
	ackedIndex   int
}

// NewHistoryOracle creates a HistoryOracle initialized at prefix index 0
// (empty durable state).
func NewHistoryOracle() *HistoryOracle {
	return &HistoryOracle{
		entries: []HistoryEntry{
			{
				Index:   0,
				Label:   "init",
				Durable: true,
				Acked:   true,
				State:   NewModel(),
			},
		},
		baseIndex:    0,
		durableIndex: 0,
		ackedIndex:   0,
	}
}

func (o *HistoryOracle) entryAt(idx int) *HistoryEntry {
	return &o.entries[idx-o.baseIndex]
}

func (o *HistoryOracle) pruneBeforeDurable() {
	drop := o.durableIndex - o.baseIndex
	if drop <= 0 {
		return
	}
	remaining := len(o.entries) - drop
	copy(o.entries[:remaining], o.entries[drop:])
	clear(o.entries[remaining:])
	o.entries = o.entries[:remaining]
	o.baseIndex = o.durableIndex
}

// Current returns a read-only view of the latest acknowledged Model.
func (o *HistoryOracle) Current() *Model {
	return o.entryAt(o.ackedIndex).State
}

// DurableState returns the Model at the highest guaranteed durability barrier.
func (o *HistoryOracle) DurableState() *Model {
	return o.entryAt(o.durableIndex).State
}

// DurableIndex returns the prefix index of the highest durability barrier.
func (o *HistoryOracle) DurableIndex() int {
	return o.durableIndex
}

// AckedIndex returns the prefix index of the latest acknowledged write unit.
func (o *HistoryOracle) AckedIndex() int {
	return o.ackedIndex
}

// LegalPrefixCount returns the number of legal crash-recovery prefix states
// currently in [DurableIndex, latest].
func (o *HistoryOracle) LegalPrefixCount() int {
	return len(o.entries) - (o.durableIndex - o.baseIndex)
}

// RecordWrite appends an acknowledged atomic write unit to the history.
// When durable is true (e.g., SetSync, DeleteSync, Batch.WriteSync, or any
// ordinary write under ProfileCommandWALDurable), the durability barrier
// advances to this new prefix index and obsolete pre-barrier states are pruned.
func (o *HistoryOracle) RecordWrite(label string, durable bool, apply func(m *Model)) int {
	next := o.entries[len(o.entries)-1].State.Clone()
	apply(next)
	idx := o.baseIndex + len(o.entries)
	o.entries = append(o.entries, HistoryEntry{
		Index:   idx,
		Label:   label,
		Durable: durable,
		Acked:   true,
		State:   next,
	})
	o.ackedIndex = idx
	if durable {
		o.durableIndex = idx
		o.pruneBeforeDurable()
	}
	return idx
}

// RecordInFlightWrite records an issued-but-unacknowledged atomic write unit
// (for example, a write that was in flight when a crash occurred). It adds a
// legal crash-recovery prefix without advancing AckedIndex or DurableIndex.
func (o *HistoryOracle) RecordInFlightWrite(label string, apply func(m *Model)) int {
	next := o.entries[len(o.entries)-1].State.Clone()
	apply(next)
	idx := o.baseIndex + len(o.entries)
	o.entries = append(o.entries, HistoryEntry{
		Index:   idx,
		Label:   label,
		Durable: false,
		Acked:   false,
		State:   next,
	})
	return idx
}

// RecordBarrier advances the durability barrier to the current AckedIndex
// (used for Checkpoint and clean Close) and prunes obsolete pre-barrier states.
func (o *HistoryOracle) RecordBarrier(label string) {
	o.durableIndex = o.ackedIndex
	o.entryAt(o.durableIndex).Durable = true
	o.pruneBeforeDurable()
}

// RecordSet records a single Set or SetSync operation.
func (o *HistoryOracle) RecordSet(key, val []byte, durable bool) int {
	label := "Set"
	if durable {
		label = "SetSync"
	}
	return o.RecordWrite(label, durable, func(m *Model) {
		m.Set(key, val)
	})
}

// RecordDelete records a single Delete or DeleteSync operation.
func (o *HistoryOracle) RecordDelete(key []byte, durable bool) int {
	label := "Delete"
	if durable {
		label = "DeleteSync"
	}
	return o.RecordWrite(label, durable, func(m *Model) {
		m.Delete(key)
	})
}

// RecordDeleteRange records a DeleteRange([start, end)) operation.
func (o *HistoryOracle) RecordDeleteRange(start, end []byte, durable bool) int {
	return o.RecordWrite("DeleteRange", durable, func(m *Model) {
		m.DeleteRange(start, end)
	})
}

// RecordBatch records an atomic Batch Write or WriteSync operation.
func (o *HistoryOracle) RecordBatch(ops []BatchOp, durable bool) int {
	label := "Batch.Write"
	if durable {
		label = "Batch.WriteSync"
	}
	return o.RecordWrite(label, durable, func(m *Model) {
		m.ApplyBatch(ops)
	})
}

// ValidateRecovered verifies that got matches a legal whole-history state for
// mode. For RecoveryClean, got must equal the exact AckedIndex state. For
// RecoveryCrash, got must equal one of the whole-history prefix states
// from DurableIndex through the latest issued atomic write unit. Unknown
// RecoveryMode values always return an error.
func (o *HistoryOracle) ValidateRecovered(got map[string][]byte, mode RecoveryMode) error {
	switch mode {
	case RecoveryClean:
		acked := o.entryAt(o.ackedIndex)
		if err := acked.State.EqualMap(got); err != nil {
			return fmt.Errorf("clean recovery mismatch vs acked prefix %d (%s): %w",
				o.ackedIndex, acked.Label, err)
		}
		return nil
	case RecoveryCrash:
		latestIdx := o.baseIndex + len(o.entries) - 1
		var firstErr error
		for idx := o.durableIndex; idx <= latestIdx; idx++ {
			err := o.entryAt(idx).State.EqualMap(got)
			if err == nil {
				return nil
			}
			if idx == o.durableIndex {
				firstErr = err
			}
		}
		durableEntry := o.entryAt(o.durableIndex)
		latestEntry := o.entryAt(latestIdx)
		lastErr := latestEntry.State.EqualMap(got)
		return fmt.Errorf("crash recovery state does not match any legal whole-history prefix in [%d..%d] (durable=%d %s: %v; latest=%d %s: %v)",
			o.durableIndex, latestIdx,
			o.durableIndex, durableEntry.Label, firstErr,
			latestIdx, latestEntry.Label, lastErr)
	default:
		return fmt.Errorf("storagefuzz: unknown recovery mode %d", mode)
	}
}
