package commitlog

import (
	"encoding/binary"
	"math"
)

const (
	CommandKindCollectionTxnBatch      CommandKind   = 109
	PayloadFormatCollectionTxnBatchV1  PayloadFormat = 21
	collectionTxnBatchPayloadVersionV1 uint16        = 1
)

// CollectionTxnBatch holds the deterministic net mutations for one collection
// within an atomic legacy multi-document/multi-collection transaction.
type CollectionTxnBatch struct {
	Collection string
	Puts       []CollectionDocument
	Deletes    [][]byte
}

// EncodeCollectionTxnBatchPayload encodes one or more per-collection net
// mutation batches into a canonical PayloadFormatCollectionTxnBatchV1 payload.
func EncodeCollectionTxnBatchPayload(batches []CollectionTxnBatch) ([]byte, error) {
	if len(batches) == 0 || uint64(len(batches)) > maxCommandFrameUint32 {
		return nil, ErrCorrupt
	}
	total := 2 + 4
	for i := range batches {
		b := &batches[i]
		if len(b.Collection) == 0 || uint64(len(b.Collection)) > maxCommandFrameUint32 {
			return nil, ErrCorrupt
		}
		if len(b.Puts) == 0 && len(b.Deletes) == 0 {
			return nil, ErrCorrupt
		}
		if uint64(len(b.Puts)) > maxCommandFrameUint32 || uint64(len(b.Deletes)) > maxCommandFrameUint32 {
			return nil, ErrCorrupt
		}
		if len(b.Collection) > math.MaxInt-total-12 {
			return nil, ErrCorrupt
		}
		total += 4 + len(b.Collection) + 4 + 4
		for j := range b.Puts {
			idLen := len(b.Puts[j].ID)
			docLen := len(b.Puts[j].Document)
			if idLen == 0 || uint64(idLen) > maxCommandFrameUint32 || uint64(docLen) > maxCommandFrameUint32 {
				return nil, ErrCorrupt
			}
			if idLen > math.MaxInt-total-8 || docLen > math.MaxInt-total-8-idLen {
				return nil, ErrCorrupt
			}
			total += 4 + idLen + 4 + docLen
		}
		for j := range b.Deletes {
			idLen := len(b.Deletes[j])
			if idLen == 0 || uint64(idLen) > maxCommandFrameUint32 {
				return nil, ErrCorrupt
			}
			if idLen > math.MaxInt-total-4 {
				return nil, ErrCorrupt
			}
			total += 4 + idLen
		}
	}

	out := make([]byte, 0, total)
	out = binary.LittleEndian.AppendUint16(out, collectionTxnBatchPayloadVersionV1)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(batches)))
	for i := range batches {
		b := &batches[i]
		out = binary.LittleEndian.AppendUint32(out, uint32(len(b.Collection)))
		out = append(out, b.Collection...)
		out = binary.LittleEndian.AppendUint32(out, uint32(len(b.Puts)))
		for j := range b.Puts {
			out = binary.LittleEndian.AppendUint32(out, uint32(len(b.Puts[j].ID)))
			out = append(out, b.Puts[j].ID...)
			out = binary.LittleEndian.AppendUint32(out, uint32(len(b.Puts[j].Document)))
			out = append(out, b.Puts[j].Document...)
		}
		out = binary.LittleEndian.AppendUint32(out, uint32(len(b.Deletes)))
		for j := range b.Deletes {
			out = binary.LittleEndian.AppendUint32(out, uint32(len(b.Deletes[j])))
			out = append(out, b.Deletes[j]...)
		}
	}
	return out, nil
}

// DecodeCollectionTxnBatchPayload decodes a PayloadFormatCollectionTxnBatchV1
// payload into its per-collection mutation batches.
func DecodeCollectionTxnBatchPayload(payload []byte) ([]CollectionTxnBatch, error) {
	if len(payload) < 6 {
		return nil, ErrCorrupt
	}
	version := binary.LittleEndian.Uint16(payload[0:2])
	if version != collectionTxnBatchPayloadVersionV1 {
		return nil, ErrCommandWALUnsupportedVersion
	}
	colCount := int(binary.LittleEndian.Uint32(payload[2:6]))
	if colCount <= 0 {
		return nil, ErrCorrupt
	}
	off := 6
	batches := make([]CollectionTxnBatch, 0, colCount)
	for c := 0; c < colCount; c++ {
		if off+4 > len(payload) {
			return nil, ErrCorrupt
		}
		nameLen := int(binary.LittleEndian.Uint32(payload[off : off+4]))
		off += 4
		if nameLen <= 0 || nameLen > len(payload)-off {
			return nil, ErrCorrupt
		}
		name := string(payload[off : off+nameLen])
		off += nameLen

		if off+4 > len(payload) {
			return nil, ErrCorrupt
		}
		putCount := int(binary.LittleEndian.Uint32(payload[off : off+4]))
		off += 4
		if putCount < 0 {
			return nil, ErrCorrupt
		}
		var puts []CollectionDocument
		if putCount > 0 {
			puts = make([]CollectionDocument, 0, putCount)
		}
		for i := 0; i < putCount; i++ {
			if off+4 > len(payload) {
				return nil, ErrCorrupt
			}
			idLen := int(binary.LittleEndian.Uint32(payload[off : off+4]))
			off += 4
			if idLen <= 0 || idLen > len(payload)-off {
				return nil, ErrCorrupt
			}
			id := append([]byte(nil), payload[off:off+idLen]...)
			off += idLen

			if off+4 > len(payload) {
				return nil, ErrCorrupt
			}
			docLen := int(binary.LittleEndian.Uint32(payload[off : off+4]))
			off += 4
			if docLen < 0 || docLen > len(payload)-off {
				return nil, ErrCorrupt
			}
			var doc []byte
			if docLen == 0 {
				doc = []byte{}
			} else {
				doc = make([]byte, docLen)
				copy(doc, payload[off:off+docLen])
			}
			off += docLen
			puts = append(puts, CollectionDocument{ID: id, Document: doc})
		}

		if off+4 > len(payload) {
			return nil, ErrCorrupt
		}
		delCount := int(binary.LittleEndian.Uint32(payload[off : off+4]))
		off += 4
		if delCount < 0 || (putCount == 0 && delCount == 0) {
			return nil, ErrCorrupt
		}
		var deletes [][]byte
		if delCount > 0 {
			deletes = make([][]byte, 0, delCount)
		}
		for i := 0; i < delCount; i++ {
			if off+4 > len(payload) {
				return nil, ErrCorrupt
			}
			idLen := int(binary.LittleEndian.Uint32(payload[off : off+4]))
			off += 4
			if idLen <= 0 || idLen > len(payload)-off {
				return nil, ErrCorrupt
			}
			id := append([]byte(nil), payload[off:off+idLen]...)
			off += idLen
			deletes = append(deletes, id)
		}

		batches = append(batches, CollectionTxnBatch{
			Collection: name,
			Puts:       puts,
			Deletes:    deletes,
		})
	}
	if off != len(payload) {
		return nil, ErrCorrupt
	}
	return batches, nil
}

func validateCollectionTxnBatchPayload(payload []byte) error {
	_, err := DecodeCollectionTxnBatchPayload(payload)
	return err
}
