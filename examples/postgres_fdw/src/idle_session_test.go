package main

import (
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	nw "github.com/snissn/gomap/TreeDB/internal/nativewire"
)

func TestSessionIdleSurvivesBeyondRequestDeadline(t *testing.T) {
	origDeadline := rpcRequestDeadline
	rpcRequestDeadline = 120 * time.Millisecond
	t.Cleanup(func() { rpcRequestDeadline = origDeadline })

	db := openTestDB(t, t.TempDir())
	t.Cleanup(func() { _ = db.Close() })

	serverConn, clientConn := net.Pipe()
	secret := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	done := make(chan struct{})
	go func() {
		defer close(done)
		session(serverConn, db, secret)
	}()
	t.Cleanup(func() {
		_ = clientConn.Close()
		<-done
	})

	writeFrame := func(typ nw.FrameType, reqID uint64, body []byte) {
		t.Helper()
		pkt, err := nw.AppendHeader(nil, nw.Header{Type: typ, StreamID: 1, RequestID: reqID, BodyLen: uint64(len(body))})
		if err != nil {
			t.Fatalf("AppendHeader: %v", err)
		}
		pkt = append(pkt, body...)
		if _, err := clientConn.Write(pkt); err != nil {
			t.Fatalf("Write: %v", err)
		}
	}
	readFrame := func(wantType nw.FrameType, wantID uint64) []byte {
		t.Helper()
		var hdr [frameHeaderLen]byte
		if _, err := io.ReadFull(clientConn, hdr[:]); err != nil {
			t.Fatalf("ReadFull header: %v", err)
		}
		h, err := nw.DecodeHeader(hdr[:], nw.Limits{MaxFrameSize: maxFrame})
		if err != nil {
			t.Fatalf("DecodeHeader: %v", err)
		}
		if h.Type != wantType || h.RequestID != wantID {
			t.Fatalf("got frame type=%v req=%d want type=%v req=%d", h.Type, h.RequestID, wantType, wantID)
		}
		body := make([]byte, h.BodyLen)
		if len(body) > 0 {
			if _, err := io.ReadFull(clientConn, body); err != nil {
				t.Fatalf("ReadFull body: %v", err)
			}
		}
		return body
	}

	// 1. Handshake
	helloBody := append([]byte("FDWTXN01"), secret...)
	writeFrame(nw.FrameHello, 1, helloBody)
	readFrame(nw.FrameHelloOK, 1)

	// 2. First Ping
	var pingPayload [8]byte
	binary.LittleEndian.PutUint64(pingPayload[:], 42)
	writeFrame(nw.FramePing, 2, pingPayload[:])
	got := readFrame(nw.FramePong, 2)
	if len(got) != 8 || binary.LittleEndian.Uint64(got) != 42 {
		t.Fatalf("ping1 mismatch: %x", got)
	}

	// 3. Sleep > 2.5x rpcRequestDeadline while completely idle
	time.Sleep(320 * time.Millisecond)

	// 4. Second Ping MUST succeed without IPC disconnect
	binary.LittleEndian.PutUint64(pingPayload[:], 99)
	writeFrame(nw.FramePing, 3, pingPayload[:])
	got2 := readFrame(nw.FramePong, 3)
	if len(got2) != 8 || binary.LittleEndian.Uint64(got2) != 99 {
		t.Fatalf("ping2 after idle mismatch: %x", got2)
	}

}
