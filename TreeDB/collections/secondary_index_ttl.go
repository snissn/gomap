package collections

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/commitlog"
	"github.com/snissn/gomap/TreeDB/internal/rootpublication"
	"github.com/snissn/gomap/TreeDB/tree"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	// ttlUnixMillisThreshold distinguishes unix milliseconds from unix seconds
	// for integer timestamps (1e11 ms is 1973-03-03; 1e11 s is year 5138).
	ttlUnixMillisThreshold = int64(100_000_000_000)

	defaultTTLSweepBatchLimit = 1024
	ttlDeleteMaxRetries       = 4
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
// on the collection for entries whose timestamp is <= (now - ExpireAfterSeconds),
// then revalidates each candidate document inside the deletion transaction
// before deleting only documents that remain expired at commit time.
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
	_, policy, bypassRLS, rlsErr := c.ResolveRLSPrincipal(ctx)
	if rlsErr != nil {
		return TTLPurgeStats{}, rlsErr
	}
	if policy.Enabled && !bypassRLS {
		return TTLPurgeStats{}, ErrRLSDenied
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
	var candidateIDs [][]byte
	hitLimit := false

	for _, idx := range ttlIndexes {
		if err := ctx.Err(); err != nil {
			return stats, err
		}
		stats.IndexesScanned++
		cutoff, cutoffOK := ttlCutoffTime(now, *idx.ExpireAfterSeconds)
		if !cutoffOK {
			continue
		}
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
				if !ttlCoveringValueExpiredAtCutoff(vals[0], cutoff) {
					return true, nil
				}
				if _, dup := seen[string(docID)]; dup {
					return true, nil
				}
				if maxDeletes > 0 && len(candidateIDs) >= maxDeletes {
					hitLimit = true
					stats.Truncated = true
					return false, nil
				}
				idCopy := bytes.Clone(docID)
				seen[string(idCopy)] = struct{}{}
				candidateIDs = append(candidateIDs, idCopy)
				return true, nil
			})
			if err != nil {
				return stats, err
			}
		}
	}

	if len(candidateIDs) == 0 {
		return stats, nil
	}
	sort.Slice(candidateIDs, func(i, j int) bool {
		return bytes.Compare(candidateIDs[i], candidateIDs[j]) < 0
	})

	if hook := c.testPurgeTTLBeforeDeleteHook.Load(); hook != nil && *hook != nil {
		(*hook)()
	}

	deleted, err := c.deleteVerifiedExpiredTTL(ctx, candidateIDs, now)
	if err != nil {
		return stats, err
	}
	stats.DocsDeleted = deleted
	return stats, nil
}

func (c *Collection) deleteVerifiedExpiredTTL(ctx context.Context, candidateIDs [][]byte, now time.Time) (int, error) {
	if c.nativeJSON != nil {
		return c.deleteNativeVerifiedExpiredTTL(ctx, candidateIDs, now)
	}
	return c.deleteLegacyVerifiedExpiredTTL(ctx, candidateIDs, now)
}

func (c *Collection) deleteNativeVerifiedExpiredTTL(ctx context.Context, candidateIDs [][]byte, now time.Time) (int, error) {
	if c.manager.isClosing() {
		return 0, backenddb.ErrClosed
	}
	for attempt := 0; attempt < ttlDeleteMaxRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		deleted, retry, err := c.tryDeleteNativeVerifiedExpiredTTLOnce(candidateIDs, now)
		if err == nil {
			return deleted, nil
		}
		if !retry {
			return 0, err
		}
	}
	return 0, errors.New("collections: TTL purge aborted after repeated concurrent write conflicts")
}

func (c *Collection) tryDeleteNativeVerifiedExpiredTTLOnce(candidateIDs [][]byte, now time.Time) (count int, retry bool, resultErr error) {
	unlockVector, _, err := c.prepareNativeProducerMutation()
	if err != nil {
		return 0, false, err
	}
	defer unlockVector()

	tx, err := c.nativeJSON.beginPreparedPooled(c.name)
	if err != nil {
		return 0, false, err
	}
	defer func() { resultErr = errors.Join(resultErr, tx.releasePooled()) }()

	g := tx.binding("")
	if g == nil {
		return 0, false, backenddb.ErrNativeSemanticUnsupported
	}
	meta := g.probe.meta
	ttlIndexes, ttlRuntimes, err := compileTTLIndexRuntimes(meta)
	if err != nil || len(ttlIndexes) == 0 {
		return 0, false, err
	}

	format := normalizedDocumentFormat(meta.Options.DocumentFormat)
	opts := collectionOptions{
		allowArrayValuesInIndex: meta.Options.AllowArrayValuesInIndex,
		documentFormat:          format,
	}
	if format == DocumentFormatTemplateV1 {
		opts, err = tx.templateOptions(g, opts)
		if err != nil {
			return 0, false, err
		}
	}

	stillExpired := make([][]byte, 0, len(candidateIDs))
	for _, id := range candidateIDs {
		doc, err := tx.Get(id)
		if err != nil {
			if errors.Is(err, tree.ErrKeyNotFound) {
				continue
			}
			return 0, false, err
		}
		expired, err := isDocumentTTLExpired(doc, ttlIndexes, ttlRuntimes, opts, now)
		if err != nil {
			return 0, false, err
		}
		if expired {
			stillExpired = append(stillExpired, id)
		}
	}
	if len(stillExpired) == 0 {
		return 0, false, nil
	}
	count, err = tx.DeleteBatch(stillExpired)
	if err != nil {
		return 0, false, err
	}
	if len(tx.members) == 0 {
		return 0, false, nil
	}
	csCaptured, csExclusive := c.manager.enterChangeStreamCommit()
	defer c.manager.exitChangeStreamCommit(csExclusive)
	var deletedIDs [][]byte
	if count > 0 && csCaptured && tx.members[0].PayloadFormat == commitlog.PayloadFormatCollectionDeleteBatchByIDV1 {
		if decoded, decErr := commitlog.DecodeCollectionDeleteBatchByIDPayload(tx.members[0].Payload); decErr == nil {
			deletedIDs = decoded.IDs
		}
	}
	err = tx.Commit()
	if (err == nil || backenddb.CommitPublicationAccepted(err) || errors.Is(err, ErrCommitAmbiguous)) && len(deletedIDs) > 0 {
		c.emitDeleteBatchChangeEvents(deletedIDs)
	}
	if err != nil {
		if errors.Is(err, rootpublication.ErrResourceConflict) {
			return 0, true, err
		}
		return 0, false, err
	}
	return count, false, nil
}

func (c *Collection) deleteLegacyVerifiedExpiredTTL(ctx context.Context, candidateIDs [][]byte, now time.Time) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	c.ttlDeleteMu.Lock()
	defer c.ttlDeleteMu.Unlock()
	if err := c.flushBufferedWrites(); err != nil {
		return 0, err
	}
	meta := c.Meta()
	ttlIndexes, ttlRuntimes, err := compileTTLIndexRuntimes(meta)
	if err != nil || len(ttlIndexes) == 0 {
		return 0, err
	}
	format := normalizedDocumentFormat(meta.Options.DocumentFormat)
	opts := collectionOptions{
		allowArrayValuesInIndex: meta.Options.AllowArrayValuesInIndex,
		documentFormat:          format,
	}
	if format == DocumentFormatTemplateV1 {
		snap := c.db.AcquireSnapshot()
		if snap == nil {
			return 0, backenddb.ErrClosed
		}
		defer func() { _ = snap.Close() }()
		catalog, err := c.catalogForSnapshot(snap)
		if err != nil {
			return 0, err
		}
		if catalog != nil {
			opts.templateResolver = &templateV1SnapshotResolver{
				snap:   snap,
				rootID: catalog.rootID(collectionTemplateRootName(catalog.meta.Name)),
			}
		}
	}
	stillExpired := make([][]byte, 0, len(candidateIDs))
	for _, id := range candidateIDs {
		doc, found, err := c.getIntoUnchecked(id, nil)
		if err != nil {
			return 0, err
		}
		if !found || doc == nil {
			continue
		}
		expired, err := isDocumentTTLExpired(doc, ttlIndexes, ttlRuntimes, opts, now)
		if err != nil {
			return 0, err
		}
		if expired {
			stillExpired = append(stillExpired, id)
		}
	}
	if len(stillExpired) == 0 {
		return 0, nil
	}
	return c.deleteBatchUnchecked(stillExpired)
}

func compileTTLIndexRuntimes(meta CollectionMeta) ([]IndexDefinition, []indexRuntime, error) {
	var ttlIndexes []IndexDefinition
	for _, idx := range meta.Indexes {
		if idx.ExpireAfterSeconds != nil {
			ttlIndexes = append(ttlIndexes, idx)
		}
	}
	if len(ttlIndexes) == 0 {
		return nil, nil, nil
	}
	runtimes, err := (insertBatchPlanner{
		indexes: plannerIndexes(ttlIndexes),
	}).indexRuntimes()
	if err != nil {
		return nil, nil, err
	}
	return ttlIndexes, runtimes, nil
}

func ttlCutoffDecimal(cutoff time.Time) normalizedDecimal {
	sec := cutoff.Unix()
	nsec := cutoff.Nanosecond()
	var s string
	if sec < 0 && nsec > 0 {
		s = fmt.Sprintf("-%d.%09d", -(sec + 1), 1_000_000_000-nsec)
	} else if nsec == 0 {
		s = fmt.Sprintf("%d", sec)
	} else {
		s = fmt.Sprintf("%d.%09d", sec, nsec)
	}
	d, _ := parseNormalizedDecimal(s)
	return d
}

func ttlCoveringValueExpiredAtCutoff(v CoveringIndexValue, cutoff time.Time) bool {
	if v.IsDecimal && v.Decimal != "" {
		d, ok := parseNormalizedDecimal(v.Decimal)
		if !ok {
			return false
		}
		return compareNormalizedDecimals(d, ttlCutoffDecimal(cutoff)) <= 0
	}
	ts, ok := ParseTTLTimestamp(v)
	return ok && !ts.After(cutoff)
}

func bsonRawValueTTLExpiredAtCutoff(v bson.RawValue, cutoff time.Time) bool {
	switch v.Type {
	case bson.TypeDateTime:
		dt, ok := v.DateTimeOK()
		return ok && !time.UnixMilli(dt).UTC().After(cutoff)
	case bson.TypeTimestamp:
		tSec, _, ok := v.TimestampOK()
		return ok && !time.Unix(int64(tSec), 0).UTC().After(cutoff)
	case bson.TypeInt32:
		i, ok := v.Int32OK()
		if !ok {
			return false
		}
		return ttlCoveringValueExpiredAtCutoff(CoveringIndexValue{Kind: ProjectedScalarInt64, Int64: int64(i)}, cutoff)
	case bson.TypeInt64:
		i, ok := v.Int64OK()
		if !ok {
			return false
		}
		return ttlCoveringValueExpiredAtCutoff(CoveringIndexValue{Kind: ProjectedScalarInt64, Int64: i}, cutoff)
	case bson.TypeDouble:
		f, ok := v.DoubleOK()
		if !ok || math.IsNaN(f) || math.IsInf(f, 0) {
			return false
		}
		d, ok := parseNormalizedDecimal(fmt.Sprintf("%.17g", f))
		return ok && compareNormalizedDecimals(d, ttlCutoffDecimal(cutoff)) <= 0
	case bson.TypeDecimal128:
		d128, ok := v.Decimal128OK()
		if !ok {
			return false
		}
		d, ok := parseNormalizedDecimal(d128.String())
		return ok && compareNormalizedDecimals(d, ttlCutoffDecimal(cutoff)) <= 0
	case bson.TypeString:
		s, ok := v.StringValueOK()
		if !ok {
			return false
		}
		return ttlCoveringValueExpiredAtCutoff(CoveringIndexValue{Kind: ProjectedScalarString, String: s}, cutoff)
	default:
		return false
	}
}

func isDocumentTTLExpired(
	doc []byte,
	ttlIndexes []IndexDefinition,
	ttlRuntimes []indexRuntime,
	opts collectionOptions,
	now time.Time,
) (bool, error) {
	format := normalizedDocumentFormat(opts.documentFormat)
	if format == DocumentFormatBSON {
		raw := bson.Raw(doc)
		for i, idx := range ttlIndexes {
			cutoff, cutoffOK := ttlCutoffTime(now, *idx.ExpireAfterSeconds)
			if !cutoffOK {
				continue
			}
			rt := ttlRuntimes[i]
			if rt.compiledPartial != nil {
				matched, err := rt.compiledPartial.matchesBSON(raw)
				if err != nil {
					return false, err
				}
				if !matched {
					continue
				}
			}
			vals, found, _, err := bsonIndexValuesForPath(raw, rt.path)
			if err != nil {
				return false, err
			}
			if !found || len(vals) == 0 {
				continue
			}
			if bsonRawValueTTLExpiredAtCutoff(vals[0], cutoff) {
				return true, nil
			}
		}
		return false, nil
	}

	state, err := orderedIndexStateForDocument(doc, ttlRuntimes, opts)
	if err != nil {
		return false, err
	}
	for i, idx := range ttlIndexes {
		cutoff, cutoffOK := ttlCutoffTime(now, *idx.ExpireAfterSeconds)
		if !cutoffOK {
			continue
		}
		for _, encodedComp := range state.valuesAt(i) {
			var val CoveringIndexValue
			if idx.ValueType == IndexValueBSONOrderedV2 {
				val, _, err = decodeBSONIndexKeyValueV2(encodedComp)
			} else {
				val, _, err = decodeLegacyIndexKeyComponent(idx.ValueType, encodedComp)
			}
			if err != nil {
				return false, err
			}
			if ttlCoveringValueExpiredAtCutoff(val, cutoff) {
				return true, nil
			}
		}
	}
	return false, nil
}

type rawKeyRange struct {
	start []byte
	end   []byte
}

func ttlIndexScanRanges(idx IndexDefinition, cutoff time.Time) ([]rawKeyRange, error) {
	// Descending TTL indexes scan the full range; verify exact timestamp <= cutoff.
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
		bound := math.Nextafter(float64(cutoff.Unix())+float64(cutoff.Nanosecond())/1e9, math.Inf(1))
		secEnd, err := encodeIndexScalar(IndexValueDouble, bound)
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
		// 1. Numeric unix seconds [0..cutoff.Unix()+1) (capturing fractional seconds
		//    up to cutoff; exact <= cutoff is verified by ParseTTLTimestamp) and
		//    unix millis [1e11..cutoff.UnixMilli()].
		numStart := []byte{bsonIndexKeyComponentV2AscendingMarker, bsonIndexKeyTagNumberV2}
		secBound := cutoff.Unix()
		if secBound < math.MaxInt64 {
			secBound++
		}
		secEnd, err := encodeAnyIndexComponentInDirectionV2(secBound, IndexDirectionAscending)
		if err != nil {
			return nil, err
		}
		out = append(out, rawKeyRange{start: numStart, end: secEnd})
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
		// 3. BSON DateTime entries <= cutoff.UnixMilli().
		dtStart := []byte{bsonIndexKeyComponentV2AscendingMarker, bsonIndexKeyTagDateTimeV2}
		dtEnd, err := encodeAnyIndexComponentInDirectionV2(cutoff, IndexDirectionAscending)
		if err != nil {
			return nil, err
		}
		out = append(out, rawKeyRange{start: dtStart, end: prefixEnd(dtEnd)})
		// 4. BSON Timestamp entries <= cutoff.Unix() (T field is uint32 unix seconds).
		if cutoffSec := cutoff.Unix(); cutoffSec >= 0 {
			tsStart := []byte{bsonIndexKeyComponentV2AscendingMarker, bsonIndexKeyTagTimestampV2}
			tsMaxT := uint32(math.MaxUint32)
			if cutoffSec <= math.MaxUint32 {
				tsMaxT = uint32(cutoffSec)
			}
			tsEnd, err := encodeAnyIndexComponentInDirectionV2(bson.Timestamp{T: tsMaxT, I: math.MaxUint32}, IndexDirectionAscending)
			if err != nil {
				return nil, err
			}
			out = append(out, rawKeyRange{start: tsStart, end: prefixEnd(tsEnd)})
		}
		return out, nil
	default:
		return nil, fmt.Errorf("collections: unsupported TTL index value type %q", idx.ValueType)
	}
}

// ttlCutoffTime computes (now - expireAfterSeconds) without overflowing time.Duration.
// Returns (zero, false) when (now.Unix() - expireAfterSeconds) underflows int64,
// meaning no timestamp can qualify as expired.
func ttlCutoffTime(now time.Time, expireAfterSeconds int64) (time.Time, bool) {
	const maxDurSeconds = int64(math.MaxInt64 / int64(time.Second))
	if expireAfterSeconds <= 0 {
		return now.UTC(), true
	}
	if expireAfterSeconds < maxDurSeconds {
		return now.Add(-time.Duration(expireAfterSeconds) * time.Second).UTC(), true
	}
	nowSec := now.Unix()
	if nowSec < math.MinInt64+expireAfterSeconds {
		return time.Time{}, false
	}
	return time.Unix(nowSec-expireAfterSeconds, int64(now.Nanosecond())).UTC(), true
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
	for {
		m.StopTTLSweeper()
		m.ttlMu.Lock()
		if m.isClosing() {
			m.ttlMu.Unlock()
			return errors.New("collections: manager is closed")
		}
		if m.ttlDone != nil {
			m.ttlMu.Unlock()
			continue
		}
		stopCh := make(chan struct{})
		doneCh := make(chan struct{})
		m.ttlStop = stopCh
		m.ttlDone = doneCh
		m.ttlRunning = true
		m.ttlMu.Unlock()

		go func() {
			defer func() {
				m.ttlMu.Lock()
				if m.ttlDone == doneCh {
					m.ttlDone = nil
					m.ttlStop = nil
					m.ttlRunning = false
				}
				m.ttlMu.Unlock()
				close(doneCh)
			}()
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
}

// StopTTLSweeper stops any running background TTL sweeper goroutine and waits
// for it to exit cleanly. Concurrent callers all wait until the active worker
// has fully exited. Safe to call multiple times or when not running.
func (m *CollectionManager) StopTTLSweeper() {
	if m == nil {
		return
	}
	m.ttlMu.Lock()
	doneCh := m.ttlDone
	if doneCh == nil {
		m.ttlMu.Unlock()
		return
	}
	if m.ttlStop != nil {
		close(m.ttlStop)
		m.ttlStop = nil
	}
	m.ttlMu.Unlock()
	<-doneCh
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
		sweepCtx := WithPrincipal(ctx, Principal{TenantID: "system-ttl-sweeper", AllowBypass: true})
		_, _ = col.PurgeExpiredTTL(sweepCtx, now, defaultTTLSweepBatchLimit)
	}
}
