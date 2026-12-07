package nativewire

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
)

type acceptedPublicationCOWError struct {
	err error
}

func (e acceptedPublicationCOWError) Error() string { return e.err.Error() }
func (e acceptedPublicationCOWError) Unwrap() error { return e.err }
func (e acceptedPublicationCOWError) CommitPublicationAccepted() bool {
	return true
}

func TestNativewireInsertBatchCapacityFallbackHalving(t *testing.T) {
	const total = 256
	ids := make([][]byte, total)
	docs := make([][]byte, total)
	for i := 0; i < total; i++ {
		ids[i] = []byte(fmt.Sprintf("id-%04d", i))
		docs[i] = []byte(fmt.Sprintf(`{"n":%d}`, i))
	}

	for _, includeResultIDs := range []bool{true, false} {
		t.Run(fmt.Sprintf("includeResultIDs=%t", includeResultIDs), func(t *testing.T) {
			var calls []int
			var applied [][]byte
			gotIDs, err := runNativewireInsertBatchWithCapacityFallback(ids, docs, includeResultIDs, func(chunkIDs, chunkDocs [][]byte) ([][]byte, error) {
				calls = append(calls, len(chunkIDs))
				if len(chunkIDs) > 64 {
					return nil, fmt.Errorf("%w: %w", collections.ErrMutationNotAccepted, memtable.ErrCOWCapacity)
				}
				applied = append(applied, chunkIDs...)
				if !includeResultIDs {
					return nil, nil
				}
				out := make([][]byte, len(chunkIDs))
				for i := range chunkIDs {
					out[i] = bytes.Clone(chunkIDs[i])
				}
				return out, nil
			})
			if err != nil {
				t.Fatalf("runNativewireInsertBatchWithCapacityFallback: %v", err)
			}
			wantCalls := []int{256, 128, 64, 64, 64, 64}
			if len(calls) != len(wantCalls) {
				t.Fatalf("calls=%v want=%v", calls, wantCalls)
			}
			for i := range wantCalls {
				if calls[i] != wantCalls[i] {
					t.Fatalf("calls=%v want=%v", calls, wantCalls)
				}
			}
			if len(applied) != total {
				t.Fatalf("applied=%d want=%d", len(applied), total)
			}
			for i := 0; i < total; i++ {
				if !bytes.Equal(applied[i], ids[i]) {
					t.Fatalf("applied[%d]=%q want=%q", i, applied[i], ids[i])
				}
			}
			if includeResultIDs {
				if len(gotIDs) != total {
					t.Fatalf("gotIDs=%d want=%d", len(gotIDs), total)
				}
				for i := 0; i < total; i++ {
					if !bytes.Equal(gotIDs[i], ids[i]) {
						t.Fatalf("gotIDs[%d]=%q want=%q", i, gotIDs[i], ids[i])
					}
				}
			} else if gotIDs != nil {
				t.Fatalf("gotIDs=%v want nil when includeResultIDs=false", gotIDs)
			}
		})
	}
}

func TestNativewireInsertBatchCapacityFallbackNeverRetriesAmbiguousOrAccepted(t *testing.T) {
	ids := [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d")}
	docs := [][]byte{[]byte(`{"k":1}`), []byte(`{"k":2}`), []byte(`{"k":3}`), []byte(`{"k":4}`)}

	cases := []struct {
		name     string
		err      error
		wantCode iwire.ErrorCode
	}{
		{
			name:     "commit_ambiguous_with_cow_capacity",
			err:      fmt.Errorf("%w: %w: %w", collections.ErrCommitAmbiguous, collections.ErrMutationNotAccepted, memtable.ErrCOWCapacity),
			wantCode: iwire.ErrCommitAmbiguous,
		},
		{
			name: "publication_accepted_with_cow_capacity",
			err: acceptedPublicationCOWError{
				err: fmt.Errorf("%w: %w", collections.ErrMutationNotAccepted, memtable.ErrCOWCapacity),
			},
			wantCode: iwire.ErrCommitAmbiguous,
		},
		{
			name:     "recovery_required_with_cow_capacity",
			err:      fmt.Errorf("%w: %w: %w", collections.ErrRecoveryRequired, collections.ErrMutationNotAccepted, memtable.ErrCOWCapacity),
			wantCode: iwire.ErrDurabilityUnavailable,
		},
		{
			name:     "backend_recovery_required_with_cow_capacity",
			err:      fmt.Errorf("%w: %w: %w", backenddb.ErrRecoveryRequired, collections.ErrMutationNotAccepted, memtable.ErrCOWCapacity),
			wantCode: iwire.ErrDurabilityUnavailable,
		},
		{
			name:     "unwrapped_cow_capacity_without_not_accepted",
			err:      memtable.ErrCOWCapacity,
			wantCode: iwire.ErrInternal,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			attempts := 0
			_, err := runNativewireInsertBatchWithCapacityFallback(ids, docs, true, func(chunkIDs, chunkDocs [][]byte) ([][]byte, error) {
				attempts++
				return nil, tc.err
			})
			if attempts != 1 {
				t.Fatalf("attempts=%d want=1 (must never retry/split %s)", attempts, tc.name)
			}
			if err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
			if gotCode := errorCodeFor(err); gotCode != tc.wantCode {
				t.Fatalf("errorCodeFor(%v)=%v want=%v", err, gotCode, tc.wantCode)
			}
		})
	}
}

func TestNativewireInsertBatchCapacityFallbackPartialCommitReturnsAmbiguous(t *testing.T) {
	ids := [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("d")}
	docs := [][]byte{[]byte(`{"k":1}`), []byte(`{"k":2}`), []byte(`{"k":3}`), []byte(`{"k":4}`)}

	t.Run("terminal_capacity_after_partial_commit", func(t *testing.T) {
		committed := 0
		_, err := runNativewireInsertBatchWithCapacityFallback(ids, docs, true, func(chunkIDs, chunkDocs [][]byte) ([][]byte, error) {
			if len(chunkIDs) == 4 {
				return nil, fmt.Errorf("%w: %w", collections.ErrMutationNotAccepted, memtable.ErrCOWCapacity)
			}
			if committed == 0 && len(chunkIDs) == 2 {
				committed += len(chunkIDs)
				return chunkIDs, nil
			}
			return nil, fmt.Errorf("%w: %w", collections.ErrMutationNotAccepted, memtable.ErrCOWCapacity)
		})
		if !errors.Is(err, collections.ErrCommitAmbiguous) {
			t.Fatalf("err=%v want ErrCommitAmbiguous after partial commit", err)
		}
		if code := errorCodeFor(err); code != iwire.ErrCommitAmbiguous {
			t.Fatalf("errorCodeFor=%v want ErrCommitAmbiguous", code)
		}
		if retryableError(err, errorCodeFor(err)) {
			t.Fatalf("partial commit error must not be retryable")
		}
	})

	t.Run("conflict_after_partial_commit", func(t *testing.T) {
		committed := 0
		_, err := runNativewireInsertBatchWithCapacityFallback(ids, docs, false, func(chunkIDs, chunkDocs [][]byte) ([][]byte, error) {
			if len(chunkIDs) == 4 {
				return nil, fmt.Errorf("%w: %w", collections.ErrMutationNotAccepted, memtable.ErrCOWCapacity)
			}
			if committed == 0 {
				committed += len(chunkIDs)
				return nil, nil
			}
			return nil, collections.ErrUniqueIndexConflict
		})
		if !errors.Is(err, collections.ErrCommitAmbiguous) {
			t.Fatalf("err=%v want ErrCommitAmbiguous after partial commit conflict", err)
		}
		if code := errorCodeFor(err); code != iwire.ErrCommitAmbiguous {
			t.Fatalf("errorCodeFor=%v want ErrCommitAmbiguous", code)
		}
	})
}
