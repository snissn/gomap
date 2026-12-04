//go:build js && wasm

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"syscall/js"

	treedb "github.com/snissn/gomap/TreeDB"
)

type request struct {
	args  js.Value
	reply js.Value
}

func main() {
	queue := make(chan request, 1)
	handler := js.FuncOf(func(_ js.Value, args []js.Value) any {
		if len(args) != 2 || args[1].Type() != js.TypeFunction {
			return false
		}
		select {
		case queue <- request{args[0], args[1]}:
			return true
		default:
			return false
		}
	})
	defer handler.Release()
	js.Global().Set("treedbRequest", handler)
	js.Global().Call("treedbReady")
	var db *treedb.DB
	for req := range queue {
		next, result, err := dispatch(db, req.args)
		db = next
		if err != nil {
			req.reply.Invoke(js.ValueOf(err.Error()), js.Null())
		} else {
			req.reply.Invoke(js.Null(), result)
		}
	}
}

func bytesArg(value js.Value, limit int) ([]byte, error) {
	if value.Type() != js.TypeObject || !value.InstanceOf(js.Global().Get("Uint8Array")) ||
		value.Get("length").Int() > limit {
		return nil, fmt.Errorf("expected a Uint8Array of at most %d bytes", limit)
	}
	buf := make([]byte, value.Get("length").Int())
	js.CopyBytesToGo(buf, value)
	return buf, nil
}

func jsBytes(data []byte) js.Value {
	v := js.Global().Get("Uint8Array").New(len(data))
	js.CopyBytesToJS(v, data)
	return v
}

func dispatch(db *treedb.DB, a js.Value) (*treedb.DB, js.Value, error) {
	null := js.Null()
	if a.Type() != js.TypeObject || a.IsNull() || a.Get("op").Type() != js.TypeString {
		return db, null, errors.New("invalid TreeDB request")
	}
	op := a.Get("op").String()
	if op == "open" {
		if db != nil {
			return db, null, errors.New("TreeDB is already open")
		}
		d, err := openEngine("/db")
		if err != nil {
			return nil, null, err
		}
		return d, js.ValueOf(d.DurabilityMode()), nil
	}
	if db == nil {
		return nil, null, errors.New("TreeDB is not open")
	}
	switch op {
	case "close":
		return nil, null, db.Close()
	case "checkpoint":
		return db, null, db.Checkpoint()
	case "batch":
		xs := a.Get("entries")
		if xs.Type() != js.TypeObject || !js.Global().Get("Array").Call("isArray", xs).Bool() || xs.Length() > 64 {
			return db, null, errors.New("expected at most 64 batch entries")
		}
		b := db.NewBatch()
		for i := 0; i < xs.Length(); i++ {
			item := xs.Index(i)
			if item.Type() != js.TypeObject || item.IsNull() {
				return db, null, errors.Join(errors.New("bad batch entry"), b.Close())
			}
			k, err := bytesArg(item.Get("key"), 4096)
			if err == nil {
				var v []byte
				v, err = bytesArg(item.Get("value"), 1<<20)
				if err == nil {
					err = b.Set(k, v)
				}
			}
			if err != nil {
				return db, null, errors.Join(err, b.Close())
			}
		}
		return db, null, errors.Join(b.WriteSync(), b.Close())
	case "bench":
		n, valueBytes := a.Get("n"), a.Get("valueBytes")
		if n.Type() != js.TypeNumber || valueBytes.Type() != js.TypeNumber {
			return db, null, errors.New("benchmark requires n and valueBytes")
		}
		r, err := benchmark(db, n.Int(), valueBytes.Int())
		if err != nil {
			return db, null, err
		}
		encoded, err := json.Marshal(r)
		return db, js.ValueOf(string(encoded)), err
	case "get", "set", "delete":
		key, err := bytesArg(a.Get("key"), 4096)
		if err != nil {
			return db, null, err
		}
		switch op {
		case "get":
			v, err := db.Get(key)
			if err != nil || v == nil {
				return db, null, err
			}
			return db, jsBytes(v), nil
		case "set":
			v, err := bytesArg(a.Get("value"), 1<<20)
			if err != nil {
				return db, null, err
			}
			return db, null, db.SetSync(key, v)
		default:
			return db, null, db.DeleteSync(key)
		}
	case "scan":
		lo, err := bytesArg(a.Get("lo"), 4096)
		if err != nil {
			return db, null, err
		}
		hi, err := bytesArg(a.Get("hi"), 4096)
		if err != nil {
			return db, null, err
		}
		it, err := db.Iterator(lo, hi)
		if err != nil {
			return db, null, err
		}
		rows := js.Global().Get("Array").New()
		for n := 0; n < 256 && it.Valid(); n++ {
			row := js.Global().Get("Array").New(2)
			row.SetIndex(0, jsBytes(it.Key()))
			row.SetIndex(1, jsBytes(it.Value()))
			rows.Call("push", row)
			it.Next()
		}
		return db, rows, errors.Join(it.Error(), it.Close())
	default:
		return db, null, fmt.Errorf("unknown TreeDB operation %q", op)
	}
}
