package nativewire

import (
	"bytes"
	"testing"
)

func TestTxnWatchCodecRoundTrip(t *testing.T) {
	limits := DefaultLimits()

	t.Run("BeginTxn", func(t *testing.T) {
		for _, req := range []BeginTxnRequest{
			{},
			{ReadOnly: true},
			{TrackReadSet: true},
			{ReadOnly: true, TrackReadSet: true},
		} {
			enc := AppendBeginTxnRequest(nil, req)
			got, err := DecodeBeginTxnRequest(enc)
			if err != nil {
				t.Fatalf("DecodeBeginTxnRequest: %v", err)
			}
			if got != req {
				t.Fatalf("got %+v want %+v", got, req)
			}
		}
		if _, err := DecodeBeginTxnRequest([]byte{0x80}); err == nil {
			t.Fatal("expected unknown flag error")
		}
		resp := BeginTxnResponse{TxnID: 42}
		gotResp, err := DecodeBeginTxnResponse(AppendBeginTxnResponse(nil, resp))
		if err != nil || gotResp != resp {
			t.Fatalf("BeginTxnResponse roundtrip got=%+v err=%v", gotResp, err)
		}
	})

	t.Run("TxnGet", func(t *testing.T) {
		req := TxnGetRequest{TxnID: 7, Collection: "users", DocID: []byte("u1")}
		got, err := DecodeTxnGetRequest(AppendTxnGetRequest(nil, req), limits)
		if err != nil {
			t.Fatalf("DecodeTxnGetRequest: %v", err)
		}
		if got.TxnID != req.TxnID || got.Collection != req.Collection || !bytes.Equal(got.DocID, req.DocID) {
			t.Fatalf("got %+v want %+v", got, req)
		}
		for _, resp := range []TxnGetResponse{
			{Found: false},
			{Found: true, Doc: []byte(`{"_id":"u1","v":1}`)},
		} {
			gotResp, err := DecodeTxnGetResponse(AppendTxnGetResponse(nil, resp), limits)
			if err != nil {
				t.Fatalf("DecodeTxnGetResponse: %v", err)
			}
			if gotResp.Found != resp.Found || !bytes.Equal(gotResp.Doc, resp.Doc) {
				t.Fatalf("got %+v want %+v", gotResp, resp)
			}
		}
	})

	t.Run("TxnPut", func(t *testing.T) {
		for _, mode := range []TxnPutMode{TxnPutModeInsert, TxnPutModeReplace, TxnPutModeUpdate} {
			req := TxnPutRequest{
				TxnID:      99,
				Mode:       mode,
				Collection: "orders",
				DocID:      []byte("o1"),
				Doc:        []byte(`{"total":123}`),
			}
			got, err := DecodeTxnPutRequest(AppendTxnPutRequest(nil, req), limits)
			if err != nil {
				t.Fatalf("DecodeTxnPutRequest(%d): %v", mode, err)
			}
			if got.TxnID != req.TxnID || got.Mode != req.Mode || got.Collection != req.Collection ||
				!bytes.Equal(got.DocID, req.DocID) || !bytes.Equal(got.Doc, req.Doc) {
				t.Fatalf("got %+v want %+v", got, req)
			}
		}
		bad := AppendTxnPutRequest(nil, TxnPutRequest{TxnID: 1, Mode: 99, Collection: "c"})
		if _, err := DecodeTxnPutRequest(bad, limits); err == nil {
			t.Fatal("expected invalid mode error")
		}
		for _, resp := range []TxnPutResponse{
			{},
			{Found: true},
			{Found: true, Modified: true},
		} {
			gotResp, err := DecodeTxnPutResponse(AppendTxnPutResponse(nil, resp))
			if err != nil || gotResp != resp {
				t.Fatalf("TxnPutResponse got=%+v err=%v", gotResp, err)
			}
		}
	})

	t.Run("TxnDeleteCommitAbort", func(t *testing.T) {
		delReq := TxnDeleteRequest{TxnID: 11, Collection: "users", DocID: []byte("u1")}
		gotDel, err := DecodeTxnDeleteRequest(AppendTxnDeleteRequest(nil, delReq), limits)
		if err != nil || gotDel.TxnID != delReq.TxnID || gotDel.Collection != delReq.Collection || !bytes.Equal(gotDel.DocID, delReq.DocID) {
			t.Fatalf("TxnDeleteRequest got=%+v err=%v", gotDel, err)
		}
		for _, deleted := range []bool{false, true} {
			gotResp, err := DecodeTxnDeleteResponse(AppendTxnDeleteResponse(nil, TxnDeleteResponse{Deleted: deleted}))
			if err != nil || gotResp.Deleted != deleted {
				t.Fatalf("TxnDeleteResponse got=%+v err=%v", gotResp, err)
			}
		}
		gotCommit, err := DecodeTxnCommitRequest(AppendTxnCommitRequest(nil, TxnCommitRequest{TxnID: 12}))
		if err != nil || gotCommit.TxnID != 12 {
			t.Fatalf("TxnCommitRequest got=%+v err=%v", gotCommit, err)
		}
		gotAbort, err := DecodeTxnAbortRequest(AppendTxnAbortRequest(nil, TxnAbortRequest{TxnID: 13}))
		if err != nil || gotAbort.TxnID != 13 {
			t.Fatalf("TxnAbortRequest got=%+v err=%v", gotAbort, err)
		}
	})

	t.Run("WatchOpenNextClose", func(t *testing.T) {
		tok := []byte{1, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 2}
		openReq := WatchOpenRequest{
			Collection:       "events",
			CollectionPrefix: "app.",
			ResumeAfter:      tok,
			FullDocument:     "updateLookup",
			BufferSize:       512,
		}
		gotOpen, err := DecodeWatchOpenRequest(AppendWatchOpenRequest(nil, openReq), limits)
		if err != nil {
			t.Fatalf("DecodeWatchOpenRequest: %v", err)
		}
		if gotOpen.Collection != openReq.Collection ||
			gotOpen.CollectionPrefix != openReq.CollectionPrefix ||
			!bytes.Equal(gotOpen.ResumeAfter, openReq.ResumeAfter) ||
			gotOpen.FullDocument != openReq.FullDocument ||
			gotOpen.BufferSize != openReq.BufferSize {
			t.Fatalf("got %+v want %+v", gotOpen, openReq)
		}

		openResp := WatchOpenResponse{WatchID: 77, ResumeToken: tok}
		gotOpenResp, err := DecodeWatchOpenResponse(AppendWatchOpenResponse(nil, openResp), limits)
		if err != nil || gotOpenResp.WatchID != openResp.WatchID || !bytes.Equal(gotOpenResp.ResumeToken, openResp.ResumeToken) {
			t.Fatalf("WatchOpenResponse got=%+v err=%v", gotOpenResp, err)
		}

		nextReq := WatchNextRequest{WatchID: 77, MaxBatch: 32, MaxTimeMS: 250}
		gotNextReq, err := DecodeWatchNextRequest(AppendWatchNextRequest(nil, nextReq))
		if err != nil || gotNextReq != nextReq {
			t.Fatalf("WatchNextRequest got=%+v err=%v", gotNextReq, err)
		}

		nextResp := WatchNextResponse{
			PostBatchResumeToken: tok,
			Events: []WatchEventPayload{
				{
					Token:               tok,
					OperationType:       "update",
					Collection:          "events",
					DocumentID:          []byte("e1"),
					FullDocument:        []byte(`{"_id":"e1","n":2}`),
					PriorDocument:       []byte(`{"_id":"e1","n":1}`),
					ClusterTimeUnixNano: 1700000000123456789,
					CommittedLSN:        5,
					FullDocumentNull:    false,
				},
				{
					Token:               tok,
					OperationType:       "rename",
					Collection:          "events",
					ToCollection:        "events_v2",
					ClusterTimeUnixNano: 1700000000999999999,
					CommittedLSN:        6,
					FullDocumentNull:    true,
				},
			},
		}
		encNext := AppendWatchNextResponse(nil, nextResp)
		gotNextResp, err := DecodeWatchNextResponse(encNext, limits)
		if err != nil {
			t.Fatalf("DecodeWatchNextResponse: %v", err)
		}
		if !bytes.Equal(gotNextResp.PostBatchResumeToken, nextResp.PostBatchResumeToken) || len(gotNextResp.Events) != 2 {
			t.Fatalf("WatchNextResponse mismatch: %+v", gotNextResp)
		}
		if gotNextResp.Events[0].OperationType != "update" ||
			!bytes.Equal(gotNextResp.Events[0].PriorDocument, nextResp.Events[0].PriorDocument) ||
			gotNextResp.Events[0].ClusterTimeUnixNano != nextResp.Events[0].ClusterTimeUnixNano ||
			gotNextResp.Events[0].CommittedLSN != nextResp.Events[0].CommittedLSN {
			t.Fatalf("event[0] mismatch: %+v", gotNextResp.Events[0])
		}
		if gotNextResp.Events[1].ToCollection != "events_v2" || !gotNextResp.Events[1].FullDocumentNull {
			t.Fatalf("event[1] mismatch: %+v", gotNextResp.Events[1])
		}

		// Verify truncated payload fails cleanly.
		if _, err := DecodeWatchNextResponse(encNext[:len(encNext)-1], limits); err == nil {
			t.Fatal("expected truncated WatchNextResponse error")
		}
		// Verify trailing byte fails cleanly.
		if _, err := DecodeWatchNextResponse(append(encNext, 0), limits); err == nil {
			t.Fatal("expected trailing byte WatchNextResponse error")
		}

		closeReq := WatchCloseRequest{WatchID: 77}
		gotCloseReq, err := DecodeWatchCloseRequest(AppendWatchCloseRequest(nil, closeReq))
		if err != nil || gotCloseReq != closeReq {
			t.Fatalf("WatchCloseRequest got=%+v err=%v", gotCloseReq, err)
		}
		gotCloseResp, err := DecodeWatchCloseResponse(AppendWatchCloseResponse(nil, WatchCloseResponse{Closed: true}))
		if err != nil || !gotCloseResp.Closed {
			t.Fatalf("WatchCloseResponse got=%+v err=%v", gotCloseResp, err)
		}
	})
}

func TestTxnWatchSchemasRegistered(t *testing.T) {
	reg := MustV1Registry()
	for _, id := range []CommandID{
		CommandBeginTxn,
		CommandTxnGet,
		CommandTxnPut,
		CommandTxnDelete,
		CommandTxnCommit,
		CommandTxnAbort,
		CommandWatchOpen,
		CommandWatchNext,
		CommandWatchClose,
	} {
		if _, ok := reg.LookupCommand(id, 1); !ok {
			t.Fatalf("command %d v1 not registered", id)
		}
	}
}
