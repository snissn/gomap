package nativewire

import (
	"bytes"
	"context"
	"encoding/binary"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/snissn/gomap/TreeDB/collections"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
)

func TestNativeWireFrameCompressionCodecs(t *testing.T) {
	codecs := []CompressionCodec{CompressionZstd, CompressionSnappy, CompressionZlib}
	for _, codec := range codecs {
		t.Run(codec.String(), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			_, server, _, _ := serveCollectionPipeWithServer(t)

			cConn, sConn := net.Pipe()
			defer func() { _ = cConn.Close() }()
			done := make(chan struct{})
			go func() {
				defer close(done)
				_ = server.ServeConn(ctx, sConn)
			}()
			defer func() {
				_ = cConn.Close()
				<-done
			}()

			client := NewClient(cConn)
			client.SetCompression(codec)
			if err := client.Hello(ctx); err != nil {
				t.Fatalf("Hello(%s): %v", codec, err)
			}
			if got := client.Compression(); got != codec {
				t.Fatalf("negotiated compression=%v, want %v", got, codec)
			}

			if _, err := client.CreateCollection(ctx, collections.CollectionMeta{
				Name:    "docs",
				Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
			}); err != nil {
				t.Fatalf("CreateCollection: %v", err)
			}

			// Large compressible payload (>256B) exercises both request and response compression.
			payload := strings.Repeat("compressible-payload-data-", 64)
			doc := []byte(`{"_id":"k1","body":"` + payload + `"}`)
			if _, err := client.InsertBatch(ctx, "docs", collections.DocumentFormatJSON, [][]byte{[]byte("k1")}, [][]byte{doc}, AckVisible); err != nil {
				t.Fatalf("InsertBatch: %v", err)
			}
			docs, present, err := client.GetMany(ctx, "docs", [][]byte{[]byte("k1")})
			if err != nil {
				t.Fatalf("GetMany: %v", err)
			}
			if len(present) != 1 || !present[0] || !bytes.Equal(docs[0], doc) {
				t.Fatalf("GetMany mismatch: present=%v len=%d want %d", present, len(docs[0]), len(doc))
			}
		})
	}
}

func TestNativeWireCompressionZipBombRejected(t *testing.T) {
	limits := iwire.Limits{MaxFrameSize: 1024}
	// Construct a zstd payload that expands to 8192 bytes (> MaxFrameSize).
	huge := bytes.Repeat([]byte("A"), 8192)
	enc, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatalf("zstd.NewWriter: %v", err)
	}
	zBytes := enc.EncodeAll(huge, nil)
	_ = enc.Close()

	// Case 1: Declared uncompressedLen exceeds MaxFrameSize.
	var body1 []byte
	body1 = append(body1, byte(CompressionZstd))
	body1 = binary.AppendUvarint(body1, uint64(len(huge)))
	body1 = append(body1, zBytes...)
	if _, err := decompressFrameBody(body1, limits, nil); !isProtocolCode(err, iwire.ErrResourceExhausted) {
		t.Fatalf("declared huge uncompressedLen err=%v, want ErrResourceExhausted", err)
	}

	// Case 2: Declared small uncompressedLen (512) but actual zstd stream expands to 8192 (zip-bomb).
	var body2 []byte
	body2 = append(body2, byte(CompressionZstd))
	body2 = binary.AppendUvarint(body2, 512)
	body2 = append(body2, zBytes...)
	if _, err := decompressFrameBody(body2, limits, nil); !isProtocolCode(err, iwire.ErrMalformedFrame) {
		t.Fatalf("zip-bomb err=%v, want ErrMalformedFrame", err)
	}
}

func TestNativeWireRejectsUnnegotiatedCompressedFrame(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, server, _, _ := serveCollectionPipeWithServer(t)

	cConn, sConn := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = server.ServeConn(ctx, sConn)
	}()
	defer func() {
		_ = cConn.Close()
		<-done
	}()

	client := NewClient(cConn)
	// Negotiate WITHOUT compression.
	if err := client.Hello(ctx); err != nil {
		t.Fatalf("Hello: %v", err)
	}
	// Send a raw compressed frame without negotiating compression.
	if err := writeFrame(cConn, iwire.Header{
		Type:      iwire.FrameRequest,
		Flags:     iwire.FrameFlagCompressed,
		RequestID: 99,
	}, []byte{byte(CompressionZstd), 4, 0, 0}); err != nil {
		t.Fatalf("writeFrame: %v", err)
	}
	hdr, body, err := readFrame(cConn, iwire.DefaultLimits())
	if err != nil {
		t.Fatalf("readFrame: %v", err)
	}
	if hdr.Type != iwire.FrameError {
		t.Fatalf("expected FrameError, got %v", hdr.Type)
	}
	wireErr := decodeWireError(body, iwire.DefaultLimits(), false)
	if !isRemoteError(wireErr, iwire.ErrUnsupportedFeature) {
		t.Fatalf("expected ErrUnsupportedFeature, got %v", wireErr)
	}
}

func isProtocolCode(err error, code iwire.ErrorCode) bool {
	got, ok := iwire.ErrorCodeOf(err)
	return ok && got == code
}
