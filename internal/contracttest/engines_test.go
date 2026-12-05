package contracttest

import (
	"errors"

	"github.com/snissn/gomap/TreeDB"
)

type batchOpType uint8

const (
	batchOpPut batchOpType = iota
	batchOpDelete
)

type batchOp struct {
	Type  batchOpType
	Key   []byte
	Value []byte
}

func putOp(key, value []byte) batchOp {
	return batchOp{Type: batchOpPut, Key: key, Value: value}
}

func deleteOp(key []byte) batchOp {
	return batchOp{Type: batchOpDelete, Key: key}
}

type kv interface {
	Get(key []byte) ([]byte, error)
	Put(key, value []byte) error
	PutSync(key, value []byte) error
	Delete(key []byte) error
	DeleteSync(key []byte) error
	Close() error
}

type batchKV interface {
	kv
	ApplyBatch(ops []batchOp) error
	ApplyBatchSync(ops []batchOp) error
}

type iterableKV interface {
	kv
	ForEach(fn func(key, value []byte) error) error
}

type engine interface {
	Name() string
	Open(dir string) (kv, error)
}

type engineFunc struct {
	name string
	open func(dir string) (kv, error)
}

func (e engineFunc) Name() string                { return e.name }
func (e engineFunc) Open(dir string) (kv, error) { return e.open(dir) }

type treedbCached struct{ db *treedb.DB }

func (t treedbCached) Get(key []byte) ([]byte, error)  { return t.db.Get(key) }
func (t treedbCached) Put(key, value []byte) error     { return t.db.Set(key, value) }
func (t treedbCached) PutSync(key, value []byte) error { return t.db.SetSync(key, value) }
func (t treedbCached) Delete(key []byte) error         { return t.db.Delete(key) }
func (t treedbCached) DeleteSync(key []byte) error     { return t.db.DeleteSync(key) }
func (t treedbCached) ApplyBatch(ops []batchOp) error {
	b := t.db.NewBatch()
	if b == nil {
		return errors.New("treedb: batch unavailable (db closed)")
	}
	defer b.Close()
	for _, op := range ops {
		switch op.Type {
		case batchOpPut:
			if err := b.Set(op.Key, op.Value); err != nil {
				return err
			}
		case batchOpDelete:
			if err := b.Delete(op.Key); err != nil {
				return err
			}
		default:
			return errors.New("treedb: unknown batch op")
		}
	}
	return b.Write()
}
func (t treedbCached) ApplyBatchSync(ops []batchOp) error {
	b := t.db.NewBatch()
	if b == nil {
		return errors.New("treedb: batch unavailable (db closed)")
	}
	defer b.Close()
	for _, op := range ops {
		switch op.Type {
		case batchOpPut:
			if err := b.Set(op.Key, op.Value); err != nil {
				return err
			}
		case batchOpDelete:
			if err := b.Delete(op.Key); err != nil {
				return err
			}
		default:
			return errors.New("treedb: unknown batch op")
		}
	}
	return b.WriteSync()
}
func (t treedbCached) ForEach(fn func(key, value []byte) error) error {
	it, err := t.db.Iterator(nil, nil)
	if err != nil {
		return err
	}
	defer it.Close()

	for it.Valid() {
		k := append([]byte(nil), it.Key()...)
		v := append([]byte(nil), it.Value()...)
		if err := fn(k, v); err != nil {
			return err
		}
		it.Next()
	}
	return it.Error()
}
func (t treedbCached) Close() error { return t.db.Close() }

func openEngine(name, dir string) (kv, error) {
	switch name {
	case "treedb-cached":
		db, err := treedb.Open(treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir))
		if err != nil {
			return nil, err
		}
		return treedbCached{db: db}, nil
	default:
		return nil, errors.New("unknown engine: " + name)
	}
}
