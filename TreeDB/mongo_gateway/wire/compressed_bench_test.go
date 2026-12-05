package wire

import (
	"fmt"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
)

var benchmarkCompressedSink []byte

func buildBenchOpMsgPayload(b *testing.B, approxPayloadBytes int) []byte {
	b.Helper()
	unit := `{"_id":42,"name":"alice","city":"honolulu","tags":["alpha","beta","gamma"],"score":99.5}`
	repeat := approxPayloadBytes / len(unit)
	if repeat < 1 {
		repeat = 1
	}
	rawDoc, err := bson.Marshal(bson.D{
		{Key: "ok", Value: 1.0},
		{Key: "payload", Value: strings.Repeat(unit, repeat)},
	})
	if err != nil {
		b.Fatalf("bson.Marshal: %v", err)
	}
	msg, err := AppendMsgMessage(nil, 1, 0, 0, rawDoc)
	if err != nil {
		b.Fatalf("AppendMsgMessage: %v", err)
	}
	return msg
}

func BenchmarkOpCompressedZstdRoundTrip(b *testing.B) {
	for _, size := range []int{256, 4096, 16384} {
		b.Run(fmt.Sprintf("bytes_%d", size), func(b *testing.B) {
			inner := buildBenchOpMsgPayload(b, size)
			compBuf := make([]byte, 0, len(inner)+64)
			decBuf := make([]byte, 0, len(inner))

			b.SetBytes(int64(len(inner)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				comp, err := AppendCompressedMessage(compBuf[:0], inner, CompressorZstd)
				if err != nil {
					b.Fatal(err)
				}
				compBuf = comp
				decoded, err := ParseCompressedInto(comp[HeaderLen:], decBuf[:0], DefaultMaxMessageLength)
				if err != nil {
					b.Fatal(err)
				}
				decBuf = decoded.Body
				benchmarkCompressedSink = decBuf
			}
		})
	}
}

func BenchmarkOpCompressedZlibRoundTrip(b *testing.B) {
	for _, size := range []int{256, 4096} {
		b.Run(fmt.Sprintf("bytes_%d", size), func(b *testing.B) {
			inner := buildBenchOpMsgPayload(b, size)
			compBuf := make([]byte, 0, len(inner)+64)
			decBuf := make([]byte, 0, len(inner))

			b.SetBytes(int64(len(inner)))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				comp, err := AppendCompressedMessage(compBuf[:0], inner, CompressorZlib)
				if err != nil {
					b.Fatal(err)
				}
				compBuf = comp
				decoded, err := ParseCompressedInto(comp[HeaderLen:], decBuf[:0], DefaultMaxMessageLength)
				if err != nil {
					b.Fatal(err)
				}
				decBuf = decoded.Body
				benchmarkCompressedSink = decBuf
			}
		})
	}
}
