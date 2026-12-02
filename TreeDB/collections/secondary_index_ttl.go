package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"
)

const (
	// ttlUnixMillisThreshold distinguishes unix milliseconds from unix seconds
	// for integer timestamps (1e11 ms is 1973-03-03; 1e11 s is year 5138).
	ttlUnixMillisThreshold = int64(100_000_000_000)

	defaultTTLSweepBatchLimit = 1024
)

// TTLPurgeStats reports work performed by Collection.PurgeExpiredTTL.
type TTLPurgeStats struct {
	IndexesScanned int
	EntriesScanned int
	DocsDeleted    int
	Truncated      bool
}

// ParseTTLTimestamp converts a decoded secondary index component value into a
// UTC timestamp for TTL expiration checks. Supported representations:
//   - BSON DateTime / Timestamp (CoveringIndexValue.IsTime == true)
//   - int64 unix seconds (< 1e11 in magnitude) or unix milliseconds (>= 1e11)
//   - float64 unix seconds (fractional seconds preserved)
//   - RFC3339 / RFC3339Nano strings
func ParseTTLTimestamp(v CoveringIndexValue) (time.Time, bool) {
	if v.IsTime {
		return time.UnixMilli(v.Timestamp).UTC(), true
	}
	switch v.Kind {
	case ProjectedScalarInt64:
		if v.Int64 >= ttlUnixMillisThreshold || v.Int64 <= -ttlUnixMillisThreshold {
			return time.UnixMilli(v.Int64).UTC(), true
		}
		return time.Unix(v.Int64, 0).UTC(), true
	case ProjectedScalarFloat64:
		if math.IsNaN(v.Float64) || math.IsInf(v.Float64, 0) {
			return time.Time{}, false
		}
		sec, frac := math.Modf(v.Float64)
		return time.Unix(int64(sec), int64(frac*1e9)).UTC(), true
	case ProjectedScalarString:
		if v.String == "" {
			return time.Time{}, false
		}
		ts, err := time.Parse(time.RFC3339Nano, v.String)
		if err != nil {
			return time.Time{}, false
		}
		return ts.UTC(), true
	default:
		return time.Time{}, false
	}
}

// PurgeExpiredTTL scans every TTL secondary index (ExpireAfterSeconds != nil)
// on the collection for entries whose timestamp is <= (now - ExpireAfterSeconds)
// and deletes matching documents atomically through the collection delete path
// (updating primary, all secondary, text, vector, and projected roots).
//
// If maxDeletes > 0, at most maxDeletes documents are deleted and
// TTLPurgeStats.Truncated is set to true if additional expired documents remain.
func (c *Collection) PurgeExpiredTTL(ctx context.Context, now time.Time, maxDeletes int) (TTLPurgeStats, error) {
	if c == nil {
		return TTLPurgeStats{}, errCollectionNil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return TTLPurgeStats{}, err
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}
	if maxDeletes < 0 {
		return TTLPurgeStats{}, errors.New("collections: maxDeletes cannot be negative")
	}

	meta := c.Meta()
	var ttlIndexes []IndexDefinition
	for _, idx := range meta.Indexes {
		if idx.ExpireAfterSeconds != nil {
			ttlIndexes = append(ttlIndexes, idx)
		}
	}
	if len(ttlIndexes) == 0 {
		return TTLPurgeStats{}, nil
	}

	var stats TTLPurgeStats
	seen := make(map[string]struct{})
	var expiredIDs [][]byte
	hitLimit := false

	for _, idx := range ttlIndexes {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		stats.IndexesScanned++
		cutoff := now.Add(-time.Duration(*idx.ExpireAfterSeconds) * time.Second)
		ranges, err := ttlIndexScanRanges(idx, cutoff)
		if err != nil {
			return stats, err
		}
		for _, rng := range ranges {
			if hitLimit {
				break
			}
			err := c.visitSecondaryIndexRange(ctx, idx.Name, rng.start, rng.end, false, func(key []byte) (bool, error) {
				stats.EntriesScanned++
				vals, docID, err := decodeSecondaryIndexKeyComponents(idx, key)
				if err != nil || len(vals) == 0 {
					return true, err
				}
				ts, ok := ParseTTLTimestamp(vals[0])
				if !ok || ts.After(cutoff) {
					return true, nil
				}
				if _, dup := seen[string(docID)]; dup {
					return true, nil
				}
				if maxDeletes > 0 && len(expiredIDs) >= maxDeletes {
					hitLimit = true
					stats.Truncated = true
					return false, nil
				}
				idCopy := bytes.Clone(docID)
				seen[string(idCopy)] = struct{}{}
				expiredIDs = append(expiredIDs, idCopy)
				return true, nil
			})
			if err != nil {
				return stats, err
			}
		}
	}

	if len(expiredIDs) == 0 {
		return stats, nil
	}
	sort.Slice(expiredIDs, func(i, j int) bool {
		return bytes.Compare(expiredIDs[i], expiredIDs[j]) < 0
	})
	deleted, err := c.DeleteBatch(expiredIDs)
	if err != nil {
		return stats, err
	}
	stats.DocsDeleted = deleted
	return stats, nil
}

type rawKeyRange struct {
	start []byte
	end   []byte
}

func ttlIndexScanRanges(idx IndexDefinition, cutoff time.Time) ([]rawKeyRange, error) {
	// Descending TTL indexes scan the full range (or suffix); keep it simple and exact.
	if len(idx.Components) == 1 && idx.Components[0].Direction == IndexDirectionDescending {
		return []rawKeyRange{{start: nil, end: nil}}, nil
	}
	switch idx.ValueType {
	case IndexValueInt64:
		secEnd, err := encodeIndexScalar(IndexValueInt64, cutoff.Unix())
		if err != nil {
			return nil, err
		}
		msStart, err := encodeIndexScalar(IndexValueInt64, ttlUnixMillisThreshold)
		if err != nil {
			return nil, err
		}
		msEnd, err := encodeIndexScalar(IndexValueInt64, cutoff.UnixMilli())
		if err != nil {
			return nil, err
		}
		out := []rawKeyRange{{start: nil, end: prefixEnd(secEnd)}}
		if cutoff.UnixMilli() >= ttlUnixMillisThreshold {
			out = append(out, rawKeyRange{start: msStart, end: prefixEnd(msEnd)})
		}
		return out, nil
	case IndexValueDouble:
		secEnd, err := encodeIndexScalar(IndexValueDouble, float64(cutoff.UnixNano())/1e9)
		if err != nil {
			return nil, err
		}
		return []rawKeyRange{{start: nil, end: prefixEnd(secEnd)}}, nil
	case IndexValueString:
		// RFC3339 strings can carry non-UTC timezone offsets (e.g. "+02:00"),
		// so scan all string entries and verify exact parsed UTC timestamp <= cutoff.
		return []rawKeyRange{{start: nil, end: nil}}, nil
	case IndexValueBSONOrderedV2:
		var out []rawKeyRange
		// 1. Numeric unix seconds [0..cutoff.Unix()] and unix millis [1e11..cutoff.UnixMilli()].
		numStart := []byte{bsonIndexKeyComponentV2AscendingMarker, bsonIndexKeyTagNumberV2}
		secEnd, err := encodeAnyIndexComponentInDirectionV2(cutoff.Unix(), IndexDirectionAscending)
		if err != nil {
			return nil, err
		}
		out = append(out, rawKeyRange{start: numStart, end: prefixEnd(secEnd)})
		if cutoff.UnixMilli() >= ttlUnixMillisThreshold {
			msStart, err := encodeAnyIndexComponentInDirectionV2(ttlUnixMillisThreshold, IndexDirectionAscending)
			if err != nil {
				return nil, err
			}
			msEnd, err := encodeAnyIndexComponentInDirectionV2(cutoff.UnixMilli(), IndexDirectionAscending)
			if err != nil {
				return nil, err
			}
			out = append(out, rawKeyRange{start: msStart, end: prefixEnd(msEnd)})
		}
		// 2. String RFC3339/RFC3339Nano entries.
		strStart := []byte{bsonIndexKeyComponentV2AscendingMarker, bsonIndexKeyTagStringV2}
		out = append(out, rawKeyRange{start: strStart, end: prefixEnd(strStart)})
		// 3. DateTime entries <= cutoff.UnixMilli().
		dtStart := []byte{bsonIndexKeyComponentV2AscendingMarker, bsonIndexKeyTagDateTimeV2}
		dtEnd, err := encodeAnyIndexComponentInDirectionV2(cutoff, IndexDirectionAscending)
		if err != nil {
			return nil, err
		}
		out = append(out, rawKeyRange{start: dtStart, end: prefixEnd(dtEnd)})
		return out, nil
	default:
		return nil, fmt.Errorf("collections: unsupported TTL index value type %q", idx.ValueType)
	}
}

// StartTTLSweeper starts a background goroutine on CollectionManager that
// periodically calls PurgeExpiredTTL on all collections declaring a TTL index.
// Calling StartTTLSweeper while a sweeper is already running replaces the
// existing interval cleanly. The sweeper is stopped automatically by Close().
func (m *CollectionManager) StartTTLSweeper(interval time.Duration) error {
	if m == nil {
		return errors.New("collections: nil CollectionManager")
	}
	if m.isClosing() {
		return errors.New("collections: manager is closed")
	}
	if interval <= 0 {
		return errors.New("collections: TTL sweeper interval must be positive")
	}
	m.StopTTLSweeper()

	m.ttlMu.Lock()
	if m.isClosing() {
		m.ttlMu.Unlock()
		return errors.New("collections: manager is closed")
	}
	stopCh := make(chan struct{})
	m.ttlStop = stopCh
	m.ttlRunning = true
	m.ttlWG.Add(1)
	m.ttlMu.Unlock()

	go func() {
		defer m.ttlWG.Done()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stopCh:
				return
			case now := <-ticker.C:
				m.runTTLSweepOnce(stopCh, now.UTC())
			}
		}
	}()
	return nil
}

// StopTTLSweeper stops any running background TTL sweeper goroutine and waits
// for it to exit cleanly. Safe to call multiple times or when not running.
func (m *CollectionManager) StopTTLSweeper() {
	if m == nil {
		return
	}
	m.ttlMu.Lock()
	if !m.ttlRunning {
		m.ttlMu.Unlock()
		return
	}
	stopCh := m.ttlStop
	m.ttlStop = nil
	m.ttlRunning = false
	close(stopCh)
	m.ttlMu.Unlock()
	m.ttlWG.Wait()
}

func (m *CollectionManager) runTTLSweepOnce(stopCh <-chan struct{}, now time.Time) {
	if m.isClosing() {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-stopCh:
			cancel()
		case <-ctx.Done():
		}
	}()
	metas, err := m.ListCollections()
	if err != nil {
		return
	}
	for _, colMeta := range metas {
		select {
		case <-stopCh:
			return
		default:
		}
		col, err := m.OpenCollection(colMeta.Name)
		if err != nil {
			continue
		}
		meta := col.Meta()
		hasTTL := false
		for _, idx := range meta.Indexes {
			if idx.ExpireAfterSeconds != nil {
				hasTTL = true
				break
			}
		}
		if !hasTTL {
			continue
		}
		_, _ = col.PurgeExpiredTTL(ctx, now, defaultTTLSweepBatchLimit)
	}
}
