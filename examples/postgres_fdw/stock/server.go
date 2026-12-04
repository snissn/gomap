// A tiny fixture around the UNMODIFIED TreeDB production native collection server and public client.
package main

import (
	"context"
	"crypto/subtle"
	"fmt"
	td "github.com/snissn/gomap/TreeDB"
	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/nativewire"
	"github.com/snissn/gomap/cmd/internal/documentserviceowner"
	"io"
	"net"
	"os"
	"strings"
	"time"
)

func main() {
	secret := os.Getenv("FDWIPC_SECRET")
	if len(os.Args) != 2 || len(secret) != 64 {
		panic("fixture directory and temp token required")
	}
	o, e := documentserviceowner.Open(td.OptionsFor(td.ProfileCommandWALDurable, os.Args[1]), false)
	if e != nil {
		panic(e)
	}
	defer o.Close()
	srv := nativewire.NewServer(nativewire.ServerOptions{Collections: o.Manager, Backend: o.Backend, DocumentService: o.Service})
	defer srv.Close()
	ctx := context.Background()
	left, right := net.Pipe()
	go srv.ServeConn(ctx, right)
	cli := nativewire.NewClient(left)
	if e = cli.Hello(ctx); e != nil {
		panic(e)
	}
	_, e = cli.CreateCollection(ctx, collections.CollectionMeta{Name: "docs", Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON}})
	if e != nil {
		panic(e)
	}
	for i := 0; i < 16384; i += 128 {
		var ids, docs [][]byte
		for k := i; k < i+128; k++ {
			id := fmt.Sprintf("%08d", k)
			ids = append(ids, []byte(id))
			doc := fmt.Sprintf("{\"k\":\"%s\",\"v\":\"\"}", id)
			doc = strings.Replace(doc, "\"\"", "\""+strings.Repeat("a", 128-len(doc))+"\"", 1)
			docs = append(docs, []byte(doc))
		}
		if _, e = cli.InsertBatch(ctx, "docs", collections.DocumentFormatJSON, ids, docs, nativewire.AckSynced); e != nil {
			panic(e)
		}
	}
	cli.Close()
	ln, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		panic(e)
	}
	defer ln.Close()
	fmt.Println(ln.Addr())
	for {
		c, e := ln.Accept()
		if e != nil {
			panic(e)
		}
		c.SetDeadline(time.Now().Add(2 * time.Second))
		var buf [64]byte
		_, e = io.ReadFull(c, buf[:])
		if e != nil || subtle.ConstantTimeCompare(buf[:], []byte(secret)) != 1 {
			c.Close()
			continue
		}
		c.SetDeadline(time.Now().Add(90 * time.Second))
		ln.Close()
		e = srv.ServeConn(ctx, c)
		c.Close()
		if e != nil {
			fmt.Fprintln(os.Stderr, e)
		}
		break
	}
}
