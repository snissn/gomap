package node

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/internal/iterator"
	"github.com/snissn/gomap/TreeDB/page"
)

func buildTestInternalPrefixNode(t *testing.T, leafLog, compact bool) *Node {
	t.Helper()
	buf := make([]byte, page.PageSize)
	b := NewBuilderWithOptions(buf, page.PageTypeInternal, BuilderOptions{
		InternalPrefixCompression: true,
		InternalCompactChildRefs:  compact,
	})
	b.SetPageID(42)

	for i := 0; i < 80; i++ {
		var k []byte
		if i == 0 {
			k = []byte{}
		} else {
			k = []byte(fmt.Sprintf("e\x00compiler/packages/babel-plugin-react-compiler/src/Validation/ValidateNoDerivedComputationsInEffects.ts::sym_%04d", i))
		}
		var ref page.ChildRef
		if leafLog {
			fileID := uint32(10 + (i / 10))
			offset := uint64(4096 * (1000 + i*3 - (i%5)*2))
			lenHint := uint32(1024 + (i%7)*128)
			subIdx := uint16(0)
			if i%3 == 0 {
				lenHint |= 1 << 31
				subIdx = uint16(i % 16)
			}
			ref = page.LeafLogChildRef(page.LogRecordRef{
				FileID:           fileID,
				Offset:           offset,
				RecordLengthHint: lenHint,
				SubIndex:         subIdx,
			})
		} else {
			pid := uint64(5000 + i*7)
			if i == 5 {
				pid = 100
			} else if i == 17 {
				pid = 50
			}
			ref = page.PageChildRef(pid)
		}
		if err := b.AddInternalChildRef(k, ref); err != nil {
			if err == ErrNodeFull {
				break
			}
			t.Fatalf("AddInternalChildRef(%d): %v", i, err)
		}
	}

	n := b.Finish()
	if !n.InternalPrefixCompressedEnabled() {
		t.Fatalf("expected InternalPrefixCompressedEnabled=true")
	}
	if n.Count() < 36 {
		t.Fatalf("expected at least 36 entries across multiple restart blocks, got %d", n.Count())
	}
	return n
}

func decodeInternalWithWork(
	dec *ProjectionDecoder,
	n Node,
	index uint16,
	scratch []byte,
	recordLimit, byteLimit uint64,
) (LeafEntry, page.ChildRef, int, uint64, error) {
	w := iterator.OrdinalScanWork{RecordLimit: recordLimit, ByteLimit: byteLimit}
	quanta := 1
	var totalRecords uint64

	for {
		ready, err := dec.Begin(n, index, scratch, &w)
		if err != nil {
			return LeafEntry{}, page.ChildRef{}, quanta, totalRecords + w.Records, err
		}
		if ready {
			break
		}
		totalRecords += w.Records
		w.Records = 0
		w.Bytes = 0
		quanta++
		if quanta > 10000 {
			return LeafEntry{}, page.ChildRef{}, quanta, totalRecords, fmt.Errorf("Begin did not make progress")
		}
	}

	for {
		done, err := dec.Step(&w)
		if err != nil {
			return LeafEntry{}, page.ChildRef{}, quanta, totalRecords + w.Records, err
		}
		if done {
			totalRecords += w.Records
			entry, child := dec.Result()
			return entry, child, quanta, totalRecords, nil
		}
		totalRecords += w.Records
		w.Records = 0
		w.Bytes = 0
		quanta++
		if quanta > 10000 {
			return LeafEntry{}, page.ChildRef{}, quanta, totalRecords, fmt.Errorf("Step did not make progress")
		}
	}
}

func TestProjectionDecoderInternalPrefixParityAndPhasedWork(t *testing.T) {
	for _, leafLog := range []bool{false, true} {
		for _, compact := range []bool{false, true} {
			name := fmt.Sprintf("leafLog=%v/compact=%v", leafLog, compact)
			t.Run(name, func(t *testing.T) {
				n := buildTestInternalPrefixNode(t, leafLog, compact)
				scratch := make([]byte, page.PageSize)
				var dec ProjectionDecoder

				for i := uint16(0); i < n.Count(); i++ {
					want, err := n.GetInternalEntry(i)
					if err != nil {
						t.Fatalf("GetInternalEntry(%d): %v", i, err)
					}

					got, gotRef, quanta, totalRecords, err := decodeInternalWithWork(&dec, *n, i, scratch, 3, 1<<20)
					if err != nil {
						t.Fatalf("decodeInternalWithWork(%d): %v", i, err)
					}
					if !bytes.Equal(got.Key, want.Key) {
						t.Fatalf("entry %d key = %q, want %q", i, got.Key, want.Key)
					}
					if gotRef != want.ChildRef {
						t.Fatalf("entry %d childRef = %+v, want %+v", i, gotRef, want.ChildRef)
					}

					posInBlock := int(i % internalPrefixRestartInterval)
					minRecords := uint64(1 + 2*(posInBlock+1))
					if totalRecords < minRecords {
						t.Fatalf("entry %d charged %d records, want >= %d", i, totalRecords, minRecords)
					}
					if posInBlock == 0 && quanta != 1 {
						t.Fatalf("restart entry %d took %d quanta with RecordLimit=3, want 1", i, quanta)
					}
					if i == 15 || i == 31 {
						if quanta <= 1 {
							t.Fatalf("entry %d completed in %d quantum with RecordLimit=3; expected phased multi-quantum decode", i, quanta)
						}
					}
				}
			})
		}
	}
}

func TestProjectionDecoderInternalPrefixZeroAllocs(t *testing.T) {
	for _, leafLog := range []bool{false, true} {
		for _, compact := range []bool{false, true} {
			name := fmt.Sprintf("leafLog=%v/compact=%v", leafLog, compact)
			t.Run(name, func(t *testing.T) {
				n := buildTestInternalPrefixNode(t, leafLog, compact)
				nVal := *n
				scratch := make([]byte, page.PageSize)
				var dec ProjectionDecoder

				for _, idx := range []uint16{0, 15, 16, 31} {
					want, err := n.GetInternalEntry(idx)
					if err != nil {
						t.Fatalf("GetInternalEntry(%d): %v", idx, err)
					}
					allocs := testing.AllocsPerRun(50, func() {
						got, gotRef, _, _, err := decodeInternalWithWork(&dec, nVal, idx, scratch, 3, 1<<20)
						if err != nil {
							t.Fatalf("decodeInternalWithWork(%d): %v", idx, err)
						}
						if len(got.Key) != len(want.Key) || gotRef != want.ChildRef {
							t.Fatalf("entry %d mismatch", idx)
						}
					})
					if allocs != 0 {
						t.Fatalf("entry %d allocated %.2f times per run, want 0", idx, allocs)
					}
				}
			})
		}
	}
}
