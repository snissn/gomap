package main

import (
	"fmt"
	"github.com/snissn/gomap/examples/treedb_interop/ops"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

const maxGetBatch = 64

var (
	// +1 byte detects bodies strictly larger than maxGetBatch*ops.K without allocating.
	getKeyBufPool = sync.Pool{
		New: func() any {
			var b [maxGetBatch*ops.K + 1]byte
			return &b
		},
	}
	getValBufPool = sync.Pool{
		New: func() any {
			var b [maxGetBatch * ops.V]byte
			return &b
		},
	}
)

func readBounded(r io.Reader, dst []byte) (int, error) {
	total := 0
	for total < len(dst) {
		n, err := r.Read(dst[total:])
		total += n
		if err == io.EOF {
			return total, nil
		}
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

func newHandler(d *ops.DB, dir, host string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/html")
		io.WriteString(w, "<!doctype html><title>TreeDB Rust/Wasm localhost benchmark</title>")
	})
	mux.HandleFunc("/worker.js", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, filepath.Join(dir, "browser", "worker.js"))
	})
	mux.HandleFunc("/guest.wasm", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, filepath.Join(dir, "bin", "guest.wasm"))
	})
	mux.HandleFunc("/get", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" {
			http.Error(w, "method", http.StatusMethodNotAllowed)
			return
		}
		kp := getKeyBufPool.Get().(*[maxGetBatch*ops.K + 1]byte)
		defer getKeyBufPool.Put(kp)
		nBytes, e := readBounded(r.Body, kp[:])
		if e != nil || nBytes == 0 || nBytes > maxGetBatch*ops.K || nBytes%ops.K != 0 {
			http.Error(w, "keys", http.StatusBadRequest)
			return
		}
		n := nBytes / ops.K
		vp := getValBufPool.Get().(*[maxGetBatch * ops.V]byte)
		defer getValBufPool.Put(vp)
		v := vp[:n*ops.V]
		rc := ops.IO(d, ops.OpRead, n, ops.K, ops.V, kp[:nBytes], v)
		if rc != int32(len(v)) {
			switch rc {
			case ops.Missing:
				http.Error(w, "lookup", http.StatusNotFound)
			case ops.Invalid:
				http.Error(w, "invalid", http.StatusBadRequest)
			default:
				http.Error(w, "storage", http.StatusInternalServerError)
			}
			return
		}
		h := w.Header()
		h["Content-Type"] = contentTypeOctetStream
		h["Content-Length"] = contentLengthStrings[n]
		w.Write(v)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != host || (r.Header.Get("Origin") != "" && r.Header.Get("Origin") != "http://"+host) {
			http.Error(w, "local origin only", http.StatusForbidden)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

// Preallocated read-only header value slices (len == cap == 1 so Header.Add
// always allocates a fresh slice rather than mutating the shared backing array).
var (
	contentTypeOctetStream = []string{"application/octet-stream"}
	contentLengthStrings   = func() [maxGetBatch + 1][]string {
		var tbl [maxGetBatch + 1][]string
		for i := 0; i <= maxGetBatch; i++ {
			tbl[i] = []string{strconv.Itoa(i * ops.V)}
		}
		return tbl
	}()
)

func main() {
	d, e := ops.Open(os.Args[1])
	if e != nil {
		panic(e)
	}
	defer d.Close()
	p := os.Args[2]
	ln, e := net.Listen("tcp4", "127.0.0.1:0")
	if e != nil {
		panic(e)
	}
	fmt.Println(ln.Addr())
	host := ln.Addr().String()
	svr := &http.Server{
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5 * time.Second,
		Handler:           newHandler(d, p, host),
	}
	if e := svr.Serve(ln); e != nil {
		panic(e)
	}
}
