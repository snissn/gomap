//go:build !windows

package main

import (
	"bytes"
	"context"
	"errors"

	"github.com/glycerine/yogadb"
	"github.com/snissn/gomap/kvstore"
)

func init() {
	RegisterHiddenDB("yogadb", NewYogaDB)
}

var (
	_ kvstore.DB                      = (*YogaDBWrapper)(nil)
	_ kvstore.Batcher                 = (*YogaDBWrapper)(nil)
	_ kvstore.RangeScanner            = (*YogaDBWrapper)(nil)
	_ kvstore.Syncer                  = (*YogaDBWrapper)(nil)
	_ kvstore.Compactor               = (*YogaDBWrapper)(nil)
	_ kvstore.RangeDeleteModeReporter = (*YogaDBWrapper)(nil)
	_ kvstore.Batch                   = (*YogaDBBatch)(nil)
	_ kvstore.BatchRangeDeleter       = (*YogaDBBatch)(nil)
	_ kvstore.Iterator                = (*YogaDBIterator)(nil)
)

// YogaDBWrapper adapts github.com/glycerine/yogadb (*yogadb.FlexDB) to kvstore.
type YogaDBWrapper struct {
	db     *yogadb.FlexDB
	noSync bool
}

func NewYogaDB(dir string) (kvstore.DB, error) {
	cfg := &yogadb.Config{
		OmitMemWalFsync:        *yogaDBNoSync,
		DisableBackgroundFlush: true,
	}
	if *yogaDBCacheMB > 0 {
		cfg.CacheMB = uint64(*yogaDBCacheMB)
	}
	db, err := yogadb.OpenFlexDB(dir, cfg)
	if err != nil {
		return nil, err
	}
	if !*yogaDBDeferAllowReads {
		db.AllowReads()
	}
	return &YogaDBWrapper{
		db:     db,
		noSync: *yogaDBNoSync,
	}, nil
}

func (w *YogaDBWrapper) Name() string { return "YogaDB" }

func (w *YogaDBWrapper) Close() error {
	if w == nil || w.db == nil {
		return nil
	}
	w.db.Close()
	w.db = nil
	return nil
}

func (w *YogaDBWrapper) Get(key []byte) ([]byte, error) {
	w.db.AllowReads()
	val, found, _, _, err := w.db.Get(string(key))
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, nil
	}
	if val == nil {
		return []byte{}, nil
	}
	return val, nil
}

func (w *YogaDBWrapper) Set(key, value []byte) error {
	w.db.AllowReads()
	_, err := w.db.Put(string(key), value, 0)
	return err
}

func (w *YogaDBWrapper) Delete(key []byte) error {
	w.db.AllowReads()
	return w.db.Delete(string(key))
}

func (w *YogaDBWrapper) SetSync(key, value []byte) error {
	w.db.AllowReads()
	if _, err := w.db.Put(string(key), value, 0); err != nil {
		return err
	}
	if w.noSync {
		return w.db.Sync()
	}
	return nil
}

func (w *YogaDBWrapper) DeleteSync(key []byte) error {
	w.db.AllowReads()
	if err := w.db.Delete(string(key)); err != nil {
		return err
	}
	if w.noSync {
		return w.db.Sync()
	}
	return nil
}

func (w *YogaDBWrapper) Checkpoint() error {
	if w == nil || w.db == nil {
		return nil
	}
	return w.db.Sync()
}

func (w *YogaDBWrapper) CompactStorage(ctx context.Context) error {
	if w == nil || w.db == nil {
		return kvstore.ErrUnsupported
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	w.db.AllowReads()
	if _, err := w.db.VacuumVLOG(); err != nil {
		return err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	_, err := w.db.VacuumKV()
	return err
}

func (w *YogaDBWrapper) RangeDeleteMode() string {
	return kvstore.RangeDeleteModeNative
}

func (w *YogaDBWrapper) NewBatch() (kvstore.Batch, error) {
	return &YogaDBBatch{
		db:     w.db,
		batch:  w.db.NewBatch(),
		noSync: w.noSync,
	}, nil
}

func (w *YogaDBWrapper) Iterator(start, end []byte) (kvstore.Iterator, error) {
	w.db.AllowReads()
	if yogaDBRangeIsEmpty(start, end) {
		return &YogaDBIterator{empty: true, closed: true}, nil
	}
	roTx := w.db.BeginView()
	it := roTx.NewIter()
	if len(start) > 0 {
		it.Seek(string(start))
	} else {
		it.SeekFirst()
	}
	return &YogaDBIterator{
		roTx:   roTx,
		it:     it,
		hasEnd: end != nil,
		end:    string(end),
	}, nil
}

func (w *YogaDBWrapper) ReverseIterator(start, end []byte) (kvstore.Iterator, error) {
	w.db.AllowReads()
	if yogaDBRangeIsEmpty(start, end) {
		return &YogaDBIterator{empty: true, closed: true, reverse: true}, nil
	}
	roTx := w.db.BeginView()
	it := roTx.NewIter()
	if end == nil {
		it.SeekLast()
	} else {
		it.Seek(string(end))
		if it.Valid() {
			it.Prev()
		} else {
			it.SeekLast()
		}
	}
	return &YogaDBIterator{
		roTx:    roTx,
		it:      it,
		reverse: true,
		hasEnd:  start != nil,
		end:     string(start),
	}, nil
}

func yogaDBRangeIsEmpty(start, end []byte) bool {
	if end == nil {
		return false
	}
	if len(end) == 0 {
		return true
	}
	return len(start) > 0 && bytes.Compare(start, end) >= 0
}

type yogaDBRangeOp struct {
	start []byte
	end   []byte
}

func cloneYogaDBBound(bound []byte) []byte {
	if bound == nil {
		return nil
	}
	out := make([]byte, len(bound))
	copy(out, bound)
	return out
}

// YogaDBBatch buffers point writes/deletes or native DeleteRange calls.
type YogaDBBatch struct {
	db       *yogadb.FlexDB
	batch    *yogadb.Batch
	noSync   bool
	pointOps int
	ranges   []yogaDBRangeOp
}

func (b *YogaDBBatch) Set(key, value []byte) error {
	if len(b.ranges) > 0 {
		return errors.New("yogadb: mixing point writes with DeleteRange in one batch is unsupported")
	}
	if err := b.batch.SetBytes(key, value, 0); err != nil {
		return err
	}
	b.pointOps++
	return nil
}

// SetView is Set without copying a large value: the batch refers to
// value until the commit returns (see yogadb Batch.SetBytesView).
func (b *YogaDBBatch) SetView(key, value []byte) error {
	if len(b.ranges) > 0 {
		return errors.New("yogadb: mixing point writes with DeleteRange in one batch is unsupported")
	}
	if err := b.batch.SetBytesView(key, value, 0); err != nil {
		return err
	}
	b.pointOps++
	return nil
}

func (b *YogaDBBatch) Delete(key []byte) error {
	if len(b.ranges) > 0 {
		return errors.New("yogadb: mixing point deletes with DeleteRange in one batch is unsupported")
	}
	b.batch.Delete(string(key))
	b.pointOps++
	return nil
}

func (b *YogaDBBatch) DeleteRange(start, end []byte) error {
	if b.pointOps > 0 {
		return errors.New("yogadb: mixing DeleteRange with point operations in one batch is unsupported")
	}
	b.ranges = append(b.ranges, yogaDBRangeOp{
		start: cloneYogaDBBound(start),
		end:   cloneYogaDBBound(end),
	})
	return nil
}

func (b *YogaDBBatch) Commit() error {
	return b.commit(!b.noSync)
}

func (b *YogaDBBatch) CommitSync() error {
	return b.commit(true)
}

func (b *YogaDBBatch) commit(wantSync bool) error {
	if len(b.ranges) > 0 {
		b.db.AllowReads()
		ranges := b.ranges
		b.ranges = nil
		for _, r := range ranges {
			if yogaDBRangeIsEmpty(r.start, r.end) {
				continue
			}
			begKey := string(r.start)
			begInc := len(r.start) > 0
			endKey := string(r.end)
			if _, _, err := b.db.DeleteRange(true, begKey, endKey, begInc, false); err != nil {
				return err
			}
		}
		if wantSync && b.noSync {
			return b.db.Sync()
		}
		return nil
	}

	b.pointOps = 0
	if wantSync && b.noSync {
		if _, err := b.batch.Commit(false); err != nil {
			return err
		}
		return b.db.Sync()
	}
	_, err := b.batch.Commit(wantSync)
	return err
}

func (b *YogaDBBatch) Close() error {
	b.ranges = nil
	b.pointOps = 0
	if b.batch != nil {
		b.batch.Close()
		b.batch = nil
	}
	return nil
}

// YogaDBIterator iterates over a ReadOnlyTx view using GetAnySize so both
// inline (<=64B) and VLOG (>64B) values are materialized transparently.
type YogaDBIterator struct {
	roTx    *yogadb.ReadOnlyTx
	it      *yogadb.Iter
	reverse bool
	hasEnd  bool
	end     string
	empty   bool
	keyBuf  []byte
	lastErr error
	closed  bool
}

func (i *YogaDBIterator) Valid() bool {
	if i.empty || i.closed || i.lastErr != nil || !i.it.Valid() {
		return false
	}
	if !i.hasEnd {
		return true
	}
	k := i.it.Key()
	if i.reverse {
		return k >= i.end
	}
	return k < i.end
}

func (i *YogaDBIterator) Next() {
	if i.empty || i.closed {
		return
	}
	if i.reverse {
		i.it.Prev()
	} else {
		i.it.Next()
	}
}

func (i *YogaDBIterator) Key() []byte {
	if !i.Valid() {
		return nil
	}
	i.keyBuf = append(i.keyBuf[:0], i.it.Key()...)
	return i.keyBuf
}

func (i *YogaDBIterator) Value() []byte {
	if !i.Valid() {
		return nil
	}
	_, val, _, _, _, err := i.it.GetAnySize()
	if err != nil {
		if i.lastErr == nil {
			i.lastErr = err
		}
		return nil
	}
	if val == nil {
		return []byte{}
	}
	return val
}

func (i *YogaDBIterator) KeyCopy(dst []byte) []byte {
	return append(dst, i.Key()...)
}

func (i *YogaDBIterator) ValueCopy(dst []byte) []byte {
	return append(dst, i.Value()...)
}

func (i *YogaDBIterator) Error() error { return i.lastErr }

func (i *YogaDBIterator) Close() error {
	if i.closed {
		return nil
	}
	i.closed = true
	if i.it != nil {
		i.it.Close()
		i.it = nil
	}
	if i.roTx != nil {
		i.roTx.Close()
		i.roTx = nil
	}
	return nil
}
