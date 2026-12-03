// Experimental session-owned transactions in a PRIVATE payload protocol using the stock TDB1 frame codec.
// Deliberately not a drop-in client for the stock native collection service.
package main

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"flag"
	"fmt"
	td "github.com/snissn/gomap/TreeDB"
	nw "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"io"
	"math"
	"net"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	primary   = 1
	secondary = 2
	maxFrame  = 2 << 20
)

var le = binary.LittleEndian

func key(k byte, nums ...int64) []byte {
	b := make([]byte, 1+8*len(nums))
	b[0] = k
	for i, n := range nums {
		binary.BigEndian.PutUint64(b[1+8*i:], uint64(n)^(1<<63))
	}
	return b
}
func num(b []byte) int64             { return int64(binary.BigEndian.Uint64(b) ^ (1 << 63)) }
func add32(b []byte, n int) []byte   { return le.AppendUint32(b, uint32(n)) }
func add64(b []byte, n int64) []byte { return le.AppendUint64(b, uint64(n)) }

type cursor struct {
	it   td.Iterator
	kind byte
}
type conn struct {
	db     *td.DB
	tx     *td.ConditionalTxn
	cs     map[uint64]cursor
	sn     uint64
	echo   bool
	active bool
	out    []byte
	tmp    [inlineValue]byte
}

func (s *conn) finish(commit bool) error {
	for id, c := range s.cs {
		c.it.Close()
		delete(s.cs, id)
	}
	s.active = false
	if s.tx == nil {
		return nil
	}
	t := s.tx
	s.tx = nil
	if commit {
		err := t.CommitSync()
		if err != nil {
			t.Close()
		}
		return err
	}
	return t.Close()
}

type getter interface {
	GetAppend([]byte, []byte) ([]byte, error)
}

func (s *conn) row(src getter, b []byte, id int64, v []byte) ([]byte, error) {
	r, e := parseRow(v)
	if e != nil {
		return b, e
	}
	b = add64(b, id)
	b = add64(b, r.bucket)
	b = add32(b, r.n)
	b = append(b, r.first...)
	for i, rem := 0, r.n-len(r.first); rem > 0; i++ {
		n := min(rem, inlineValue)
		c, e := src.GetAppend(chunkKey(id, i), s.tmp[:0])
		if e != nil || len(c) != n {
			return b, errors.New("incomplete overflow")
		}
		b = append(b, c...)
		rem -= n
	}
	return b, nil
}
func (s *conn) mut(op byte, id, bucket int64, v []byte) error {
	if op < 1 || op > 3 || len(v) > maxPayload || len(s.cs) > 0 {
		return errors.New("invalid mutation or active cursor")
	}
	k := key(primary, id)
	data, e := s.tx.GetAppend(k, s.tmp[:0])
	var old rowShape
	if errors.Is(e, td.ErrKeyNotFound) {
		if op != 1 {
			return errors.New("missing update/delete")
		}
	} else if e != nil {
		return e
	} else if op == 1 {
		return errors.New("duplicate TreeDB id")
	} else {
		old, e = parseRow(data)
		if e != nil {
			return e
		}
	}
	if op == 3 || op == 2 && bucket != old.bucket {
		if e = s.tx.Delete(key(secondary, old.bucket, id)); e != nil {
			return e
		}
	}
	if op == 3 {
		if e = removeChunks(s.tx, id, 0, chunkCount(old.n)); e != nil {
			return e
		}
		return s.tx.Delete(k)
	}
	if e = writeDataBuffered(s.tx, k, id, bucket, v, old.n, s.tmp[:]); e != nil {
		return e
	}
	if op == 1 || bucket != old.bucket {
		return s.tx.Set(key(secondary, bucket, id), []byte{1})
	}
	return nil
}
func (s *conn) dispatch(b []byte) ([]byte, error) {
	bad := errors.New("malformed call or no active transaction")
	if len(b) < 1 {
		return nil, bad
	}
	op := b[0]
	p := b[1:]
	out := s.out[:0]
	switch op {
	case 'B':
		if s.active || (string(p) != "bench" && string(p) != "echo") {
			return nil, bad
		}
		s.echo = string(p) == "echo"
		if !s.echo {
			var e error
			s.tx, e = s.db.NewConditionalTxnWithSnapshot()
			if e != nil {
				return nil, e
			}
		}
		s.active = true
		return nil, nil
	case 'G', 'H':
		if s.active || len(p) != 8 {
			return nil, bad
		}
		id := int64(le.Uint64(p))
		if op == 'H' {
			out = add64(out, id)
			out = add64(out, id%128)
			out = add32(out, 128)
			return append(out, echoPayload...), nil
		}
		k := key(primary, id)
		v, e := s.db.GetAppend(k, s.tmp[:0])
		if errors.Is(e, td.ErrKeyNotFound) {
			return nil, nil
		}
		if e != nil {
			return nil, e
		}
		r, e := parseRow(v)
		if e != nil {
			return nil, e
		}
		if len(r.first) == r.n {
			return s.row(s.db, out, id, v)
		}
		// The inline point above was only a hint for an overflow row. Reread
		// its head and all fragments from ONE pinned snapshot to avoid torn rows.
		snap := s.db.AcquireSnapshot()
		if snap == nil {
			return nil, errors.New("snapshot unavailable")
		}
		defer snap.Close()
		v, e = snap.GetAppend(k, s.tmp[:0])
		if errors.Is(e, td.ErrKeyNotFound) {
			return nil, nil
		}
		if e != nil {
			return nil, e
		}
		return s.row(snap, out, id, v)
	case 'P':
		if !s.active || len(p) != 8 {
			return nil, bad
		}
		id := int64(le.Uint64(p))
		if s.echo {
			out = add64(out, id)
			out = add64(out, id%128)
			out = add32(out, 128)
			return append(out, echoPayload...), nil
		}
		v, e := s.tx.GetAppend(key(primary, id), s.tmp[:0])
		if errors.Is(e, td.ErrKeyNotFound) {
			return nil, nil
		}
		if e != nil {
			return nil, e
		}
		return s.row(s.tx, out, id, v)
	case 'M':
		if !s.active || s.echo || len(p) < 4 {
			return nil, bad
		}
		n := le.Uint32(p)
		p = p[4:]
		if n == 0 || n > 256 {
			return nil, bad
		}
		for i := uint32(0); i < n; i++ {
			if len(p) < 21 {
				return nil, bad
			}
			m, id, bucket, ln := p[0], int64(le.Uint64(p[1:])), int64(le.Uint64(p[9:])), int(le.Uint32(p[17:]))
			p = p[21:]
			if ln > len(p) {
				return nil, bad
			}
			if e := s.mut(m, id, bucket, p[:ln]); e != nil {
				return nil, e
			}
			p = p[ln:]
		}
		if len(p) != 0 {
			return nil, bad
		}
		return nil, nil
	case 'D':
		if !s.active || s.echo || len(p) != 24 || len(s.cs) >= 16 {
			return nil, bad
		}
		bucket, lo, hi := int64(le.Uint64(p)), int64(le.Uint64(p[8:])), int64(le.Uint64(p[16:]))
		if lo > hi {
			return nil, bad
		}
		upper := []byte{secondary + 1}
		if hi < math.MaxInt64 {
			upper = key(secondary, bucket, hi+1)
		} else if bucket < math.MaxInt64 {
			upper = key(secondary, bucket+1)
		}
		it, e := s.tx.Iterator(key(secondary, bucket, lo), upper)
		if e != nil {
			return nil, e
		}
		s.sn++
		s.cs[s.sn] = cursor{it, secondary}
		return s.page(add64(out, int64(s.sn)), s.sn)
	case 'S', 'R':
		if !s.active || s.echo || len(p) != 17 || len(s.cs) >= 16 {
			return nil, bad
		}
		kind := p[0]
		if kind != 1 && kind != 2 {
			return nil, bad
		}
		lo, hi := int64(le.Uint64(p[1:])), int64(le.Uint64(p[9:]))
		upper := []byte{kind + 1}
		if hi != math.MaxInt64 {
			upper = key(kind, hi+1)
		}
		it, e := s.tx.Iterator(key(kind, lo), upper)
		if e != nil {
			return nil, e
		}
		s.sn++
		s.cs[s.sn] = cursor{it, kind}
		out = add64(out, int64(s.sn))
		if op == 'S' {
			return out, nil
		}
		return s.page(out, s.sn)
	case 'N':
		if !s.active || len(p) != 8 {
			return nil, bad
		}
		return s.page(out, le.Uint64(p))
	case 'X':
		if len(p) != 8 {
			return nil, bad
		}
		id := le.Uint64(p)
		if c, ok := s.cs[id]; ok {
			c.it.Close()
			delete(s.cs, id)
		}
		return nil, nil
	case 'C', 'A':
		if !s.active || len(p) != 0 {
			return nil, bad
		}
		return nil, s.finish(op == 'C')
	default:
		return nil, bad
	}
}

func (s *conn) page(out []byte, id uint64) ([]byte, error) {
	const badmsg = "unknown cursor"
	c, ok := s.cs[id]
	bad := errors.New(badmsg)
	if !ok {
		return nil, bad
	}
	at := len(out)
	out = add32(out, 0)
	n := 0
	for c.it.Valid() && n < 128 && len(out) < (256<<10) {
		k := c.it.Key()
		var id int64
		var v []byte
		var e error
		if c.kind == 1 && len(k) == 9 {
			id = num(k[1:])
			v = c.it.Value()
		} else if c.kind == 2 && len(k) == 17 {
			id = num(k[9:])
			v, e = s.tx.GetAppend(key(primary, id), s.tmp[:0])
			if e != nil {
				return nil, e
			}
			r, e := parseRow(v)
			if e != nil || r.bucket != num(k[1:]) {
				return nil, errors.New("secondary mismatch")
			}
		} else {
			return nil, errors.New("bad indexed key")
		}
		out, e = s.row(s.tx, out, id, v)
		if e != nil {
			return nil, e
		}
		n++
		c.it.Next()
	}
	if e := c.it.Error(); e != nil {
		return nil, e
	}
	flags := uint32(n)
	if !c.it.Valid() {
		flags |= 1 << 31
		c.it.Close()
		delete(s.cs, id)
	}
	le.PutUint32(out[at:], flags)
	return out, nil
}

var echoPayload = bytes.Repeat([]byte{'a'}, 128)
var faultFile string
var counts [256]atomic.Uint64

func session(c net.Conn, db *td.DB, secret string) {
	defer c.Close()
	if t, ok := c.(*net.TCPConn); ok {
		if err := t.SetNoDelay(true); err != nil {
			return
		}
	}
	s := conn{db: db, cs: map[uint64]cursor{}}
	defer s.finish(false)
	var hdr [40]byte
	var buf, packet []byte
	var seq uint64
	hello := false
	for {
		c.SetDeadline(time.Now().Add(45 * time.Second))
		if _, e := io.ReadFull(c, hdr[:]); e != nil {
			return
		}
		h, e := nw.DecodeHeader(hdr[:], nw.Limits{MaxFrameSize: maxFrame})
		if e != nil || h.Version.Major != 1 || h.Version.Minor != 1 || h.RequestID != seq+1 || h.StreamID != 1 {
			return
		}
		seq++
		n := int(h.BodyLen)
		if cap(buf) < n {
			buf = make([]byte, n)
		}
		buf = buf[:n]
		if _, e = io.ReadFull(c, buf); e != nil {
			return
		}
		typ := nw.FrameResponse
		var ans []byte
		if !hello {
			if h.Type != nw.FrameHello || subtle.ConstantTimeCompare(buf, []byte("FDWTXN01"+secret)) != 1 {
				return
			}
			typ = nw.FrameHelloOK
			ans = []byte("FDWTXN01")
			hello = true
		} else if h.Type == nw.FramePing {
			typ = nw.FramePong
			ans = buf
		} else if h.Type == nw.FrameRequest {
			if n > 0 {
				counts[buf[0]].Add(1)
			}
			ans, e = s.dispatch(buf)
			if e != nil {
				typ = nw.FrameError
				ans = []byte(e.Error())
				s.finish(false)
			} else if cap(ans) > cap(s.out) {
				s.out = ans[:0]
			}
		} else {
			return
		}
		if h.Type == nw.FrameRequest && len(buf) > 0 && buf[0] == 'C' && typ == nw.FrameResponse && faultFile != "" {
			if e := os.Remove(faultFile); e == nil {
				return
			}
		} // deterministic test: CommitSync succeeded, ACK not delivered
		packet, e = nw.AppendHeader(packet[:0], nw.Header{Type: typ, StreamID: 1, RequestID: seq, BodyLen: uint64(len(ans))})
		if e != nil {
			return
		}
		vec := net.Buffers{packet, ans}
		if _, e = vec.WriteTo(c); e != nil {
			return
		}
	}
}
func main() {
	mode := flag.String("network", "unix", "unix or private loopback tcp")
	address := flag.String("addr", "", "socket path / 127.0.0.1:0")
	dir := flag.String("dir", "", "disposable TreeDB")
	flag.StringVar(&faultFile, "drop-ack-file", "", "private test marker; consume after CommitSync but before response")
	flag.Parse()
	secret := os.Getenv("FDWIPC_SECRET")
	if len(secret) != 64 || *dir == "" || (*mode != "unix" && (*mode != "tcp" || !privateTCP(*address))) {
		panic("private address and 64 hex-character session token required")
	}
	o := td.OptionsFor(td.ProfileCommandWALDurable, *dir)
	o.MemtableMode = "cow_btree"
	o.IndexOuterLeavesInValueLog = false
	db, e := td.Open(o)
	if e != nil {
		panic(e)
	}
	ln, e := net.Listen(*mode, *address)
	if e != nil {
		panic(e)
	}
	if *mode == "unix" {
		if e = os.Chmod(*address, 0600); e != nil {
			panic(e)
		}
	}
	fmt.Println(ln.Addr())
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() { <-ctx.Done(); ln.Close() }()
	var wg sync.WaitGroup
	slots := make(chan struct{}, 32)
	for {
		c, e := ln.Accept()
		if e != nil {
			break
		}
		select {
		case slots <- struct{}{}:
			wg.Add(1)
			go func() { defer wg.Done(); defer func() { <-slots }(); session(c, db, secret) }()
		default:
			c.Close()
		}
	}
	wg.Wait()
	e = db.Close()
	fmt.Fprint(os.Stderr, "rpc_counts ")
	for i := range counts {
		if n := counts[i].Load(); n > 0 {
			fmt.Fprintf(os.Stderr, "%c:%d ", i, n)
		}
	}
	fmt.Fprintln(os.Stderr, "close:", e)
}
