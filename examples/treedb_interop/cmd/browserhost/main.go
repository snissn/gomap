package main

import (
	"fmt"
	"github.com/snissn/gomap/examples/treedb_interop/ops"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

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
			http.Error(w, "method", 405)
			return
		}
		q, e := io.ReadAll(http.MaxBytesReader(w, r.Body, 64*8))
		if e != nil || len(q) == 0 || len(q)%8 != 0 {
			http.Error(w, "keys", 400)
			return
		}
		n := len(q) / 8
		v := make([]byte, n*ops.V)
		if ops.IO(d, 0, n, ops.K, ops.V, q, v) != int32(len(v)) {
			http.Error(w, "lookup", 404)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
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
