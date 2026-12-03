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

const maxBatchSize = 64

var (
	// +1 byte detects bodies strictly larger than maxBatchSize*ops.KeyBytes without allocating.
	getKeyBufPool = sync.Pool{
		New: func() any {
			var buf [maxBatchSize*ops.KeyBytes + 1]byte
			return &buf
		},
	}
	getValBufPool = sync.Pool{
		New: func() any {
			var buf [maxBatchSize * ops.ValueBytes]byte
			return &buf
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

func newHandler(db *ops.DB, assetDir, host string) http.Handler {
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
		http.ServeFile(w, r, filepath.Join(assetDir, "browser", "worker.js"))
	})
	mux.HandleFunc("/guest.wasm", func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, filepath.Join(assetDir, "bin", "guest.wasm"))
	})
	mux.HandleFunc("/get", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method", http.StatusMethodNotAllowed)
			return
		}
		keyBuf := getKeyBufPool.Get().(*[maxBatchSize*ops.KeyBytes + 1]byte)
		defer getKeyBufPool.Put(keyBuf)
		nBytes, err := readBounded(r.Body, keyBuf[:])
		if err != nil || nBytes == 0 || nBytes > maxBatchSize*ops.KeyBytes || nBytes%ops.KeyBytes != 0 {
			http.Error(w, "keys", http.StatusBadRequest)
			return
		}
		batchSize := nBytes / ops.KeyBytes
		valBuf := getValBufPool.Get().(*[maxBatchSize * ops.ValueBytes]byte)
		defer getValBufPool.Put(valBuf)
		vals := valBuf[:batchSize*ops.ValueBytes]
		rc := ops.IO(db, ops.OpRead, batchSize, ops.KeyBytes, ops.ValueBytes, keyBuf[:nBytes], vals)
		if rc != int32(len(vals)) {
			switch rc {
			case ops.StatusMissing:
				http.Error(w, "lookup", http.StatusNotFound)
			case ops.StatusInvalid:
				http.Error(w, "invalid", http.StatusBadRequest)
			default:
				http.Error(w, "storage", http.StatusInternalServerError)
			}
			return
		}
		hdr := w.Header()
		hdr["Content-Type"] = contentTypeOctetStream
		hdr["Content-Length"] = contentLengthStrings[batchSize]
		w.Write(vals)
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
	contentLengthStrings   = func() [maxBatchSize + 1][]string {
		var tbl [maxBatchSize + 1][]string
		for i := 0; i <= maxBatchSize; i++ {
			tbl[i] = []string{strconv.Itoa(i * ops.ValueBytes)}
		}
		return tbl
	}()
)

func main() {
	if len(os.Args) != 3 {
		panic("usage: browserhost <db_dir> <asset_dir>")
	}
	db, err := ops.Open(os.Args[1])
	if err != nil {
		panic(err)
	}
	defer db.Close()
	assetDir := os.Args[2]
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	fmt.Println(ln.Addr())
	host := ln.Addr().String()
	svr := &http.Server{
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       5 * time.Second,
		WriteTimeout:      5 * time.Second,
		Handler:           newHandler(db, assetDir, host),
	}
	if err := svr.Serve(ln); err != nil {
		panic(err)
	}
}
