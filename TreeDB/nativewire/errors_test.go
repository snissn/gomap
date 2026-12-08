package nativewire

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/documentservice"
	"github.com/snissn/gomap/TreeDB/internal/dictdb"
	"github.com/snissn/gomap/TreeDB/internal/memtable"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"github.com/snissn/gomap/TreeDB/internal/raftcluster"
)

func TestErrorCodeForNativeSemanticUnsupported(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want iwire.ErrorCode
	}{
		{"unsupported", backenddb.ErrNativeSemanticUnsupported, iwire.ErrUnsupportedFeature},
		{"metadata_wrapped", metadataWrap(backenddb.ErrNativeSemanticUnsupported), iwire.ErrUnsupportedFeature},
		{"ambiguous", errors.Join(backenddb.ErrNativeSemanticUnsupported, collections.ErrCommitAmbiguous), iwire.ErrCommitAmbiguous},
		{"raft_ambiguous", errors.Join(backenddb.ErrNativeSemanticUnsupported, raftcluster.ErrCommitAmbiguous), iwire.ErrCommitAmbiguous},
		{"recovery", errors.Join(backenddb.ErrNativeSemanticUnsupported, collections.ErrRecoveryRequired), iwire.ErrDurabilityUnavailable},
		{"backend_recovery", errors.Join(backenddb.ErrNativeSemanticUnsupported, backenddb.ErrRecoveryRequired), iwire.ErrDurabilityUnavailable},
		{"documentservice_recovery", &documentservice.Error{Code: documentservice.CodeRecoveryRequired, Err: backenddb.ErrNativeSemanticUnsupported}, iwire.ErrDurabilityUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := errorCodeFor(tc.err); got != tc.want {
				t.Errorf("errorCodeFor(%v)=%d want=%d", tc.err, got, tc.want)
			}
			if retryableError(tc.err, tc.want) {
				t.Errorf("unsupported or uncertain mutation outcome must not be retryable: %v", tc.err)
			}
		})
	}
}

func TestErrorCodeForMutationOutcomeOutranksContext(t *testing.T) {
	if got := errorCodeFor(errors.Join(collections.ErrCommitAmbiguous, context.Canceled)); got != iwire.ErrCommitAmbiguous {
		t.Fatalf("ambiguous+canceled code=%v want=%v", got, iwire.ErrCommitAmbiguous)
	}
	if got := errorCodeFor(errors.Join(collections.ErrRecoveryRequired, context.DeadlineExceeded)); got != iwire.ErrDurabilityUnavailable {
		t.Fatalf("recovery+deadline code=%v want=%v", got, iwire.ErrDurabilityUnavailable)
	}
	if got := errorCodeFor(errors.Join(backenddb.ErrRecoveryRequired, context.Canceled)); got != iwire.ErrDurabilityUnavailable {
		t.Fatalf("backend recovery+canceled code=%v want=%v", got, iwire.ErrDurabilityUnavailable)
	}
}

func TestRetryableErrorKeepsRecoveryRequiredNonRetryable(t *testing.T) {
	for _, err := range []error{
		&documentservice.Error{Code: documentservice.CodeRecoveryRequired, Err: context.Canceled},
		errors.Join(collections.ErrRecoveryRequired, context.DeadlineExceeded),
		errors.Join(backenddb.ErrRecoveryRequired, context.Canceled),
	} {
		if code := errorCodeFor(err); code != iwire.ErrDurabilityUnavailable {
			t.Fatalf("errorCodeFor(%v)=%v want=%v", err, code, iwire.ErrDurabilityUnavailable)
		} else if retryableError(err, code) {
			t.Fatalf("retryableError(%v, %v)=true want false", err, code)
		}
	}
	if err := collections.ErrDurabilityUnavailable; !retryableError(err, errorCodeFor(err)) {
		t.Fatal("ordinary durability-unavailable error must remain retryable")
	}
}

func TestErrorCodeForPreservesWrappedDocumentServiceContextError(t *testing.T) {
	for _, tc := range []struct {
		name string
		ctx  context.Context
		want iwire.ErrorCode
	}{
		{name: "canceled", ctx: canceledContext(), want: iwire.ErrCanceled},
		{name: "deadline", ctx: expiredContext(), want: iwire.ErrTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := documentservice.New(nil).SearchDenseVector(tc.ctx, "docs", documentservice.DenseVectorSearchRequest{})
			if got := errorCodeFor(err); got != tc.want {
				t.Fatalf("errorCodeFor(%v)=%v want %v", err, got, tc.want)
			}
		})
	}
}

func canceledContext() context.Context {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	return ctx
}

func expiredContext() context.Context {
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	cancel()
	return ctx
}

type acceptedPublicationError struct {
	err error
}

func (e acceptedPublicationError) Error() string                   { return e.err.Error() }
func (e acceptedPublicationError) Unwrap() error                   { return e.err }
func (e acceptedPublicationError) CommitPublicationAccepted() bool { return true }

func TestErrorCodeForPrePublicationCapacityErrors(t *testing.T) {
	// Bare memtable.ErrCOWCapacity (e.g. from Checkpoint maintenance) must remain
	// non-retryable ErrInternal so the wire hides internal maintenance causes.
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "bare_cow_capacity", err: memtable.ErrCOWCapacity},
		{name: "bare_cow_capacity_wrapped", err: metadataWrap(memtable.ErrCOWCapacity)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code := errorCodeFor(tc.err)
			if code != iwire.ErrInternal {
				t.Fatalf("errorCodeFor(%v)=%v want %v", tc.err, code, iwire.ErrInternal)
			}
			if retryableError(tc.err, code) {
				t.Fatalf("retryableError(%v, %v)=true want false", tc.err, code)
			}
		})
	}

	// Pre-publication capacity sentinels must map to retryable ErrResourceExhausted.
	notAcceptedCOW := fmt.Errorf("%w: %w", collections.ErrMutationNotAccepted, memtable.ErrCOWCapacity)
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "mutation_not_accepted_cow_capacity", err: notAcceptedCOW},
		{name: "mutation_not_accepted_cow_capacity_wrapped", err: metadataWrap(notAcceptedCOW)},
		{name: "dict_read_definition_capacity", err: dictdb.ErrReadDefinitionCapacity},
		{name: "dict_read_definition_capacity_wrapped", err: metadataWrap(dictdb.ErrReadDefinitionCapacity)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code := errorCodeFor(tc.err)
			if code != iwire.ErrResourceExhausted {
				t.Fatalf("errorCodeFor(%v)=%v want %v", tc.err, code, iwire.ErrResourceExhausted)
			}
			retryable := retryableError(tc.err, code)
			if !retryable {
				t.Fatalf("retryableError(%v, %v)=false want true", tc.err, code)
			}
			// Verify encoded WireError roundtrip preserves Code and Retryable.
			payload := appendErrorPayload(nil, code, retryable, wireErrorMessage(code, tc.err))
			decCode, decRetryable, decMsg, err := decodeErrorPayload(payload)
			if err != nil {
				t.Fatalf("decodeErrorPayload: %v", err)
			}
			wireErr := &WireError{Code: decCode, Retryable: decRetryable, Message: decMsg}
			if wireErr.Code != iwire.ErrResourceExhausted || !wireErr.Retryable {
				t.Fatalf("WireError=%+v want Code=%v Retryable=true", wireErr, iwire.ErrResourceExhausted)
			}
		})
	}

	// Post-publication ambiguity or recovery state MUST outrank capacity sentinels
	// and remain strictly non-retryable.
	for _, tc := range []struct {
		name     string
		err      error
		wantCode iwire.ErrorCode
	}{
		{
			name:     "cow_capacity_with_commit_ambiguous",
			err:      errors.Join(notAcceptedCOW, collections.ErrCommitAmbiguous),
			wantCode: iwire.ErrCommitAmbiguous,
		},
		{
			name:     "cow_capacity_with_raft_commit_ambiguous",
			err:      errors.Join(notAcceptedCOW, raftcluster.ErrCommitAmbiguous),
			wantCode: iwire.ErrCommitAmbiguous,
		},
		{
			name:     "cow_capacity_with_accepted_publication",
			err:      acceptedPublicationError{err: notAcceptedCOW},
			wantCode: iwire.ErrCommitAmbiguous,
		},
		{
			name:     "dict_capacity_with_commit_ambiguous",
			err:      errors.Join(dictdb.ErrReadDefinitionCapacity, collections.ErrCommitAmbiguous),
			wantCode: iwire.ErrCommitAmbiguous,
		},
		{
			name:     "dict_capacity_with_accepted_publication",
			err:      acceptedPublicationError{err: dictdb.ErrReadDefinitionCapacity},
			wantCode: iwire.ErrCommitAmbiguous,
		},
		{
			name:     "cow_capacity_with_recovery_required",
			err:      errors.Join(notAcceptedCOW, collections.ErrRecoveryRequired),
			wantCode: iwire.ErrDurabilityUnavailable,
		},
		{
			name:     "dict_capacity_with_backend_recovery_required",
			err:      errors.Join(dictdb.ErrReadDefinitionCapacity, backenddb.ErrRecoveryRequired),
			wantCode: iwire.ErrDurabilityUnavailable,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code := errorCodeFor(tc.err)
			if code != tc.wantCode {
				t.Fatalf("errorCodeFor(%v)=%v want %v", tc.err, code, tc.wantCode)
			}
			if retryableError(tc.err, code) {
				t.Fatalf("retryableError(%v, %v)=true want false", tc.err, code)
			}
		})
	}
}

func TestErrorCodeForConcurrentMutationConflicts(t *testing.T) {
	for _, tc := range []struct {
		name          string
		err           error
		wantCode      iwire.ErrorCode
		wantRetryable bool
	}{
		{
			name:          "collections_concurrent_mutation",
			err:           collections.ErrConcurrentMutation,
			wantCode:      iwire.ErrCatalogChanged,
			wantRetryable: true,
		},
		{
			name:          "backend_concurrent_modification",
			err:           backenddb.ErrConcurrentModification,
			wantCode:      iwire.ErrCatalogChanged,
			wantRetryable: true,
		},
		{
			name:          "wrapped_concurrent_modification",
			err:           fmt.Errorf("patch commit: %w", backenddb.ErrConcurrentModification),
			wantCode:      iwire.ErrCatalogChanged,
			wantRetryable: true,
		},
		{
			name:          "concurrent_mutation_with_commit_ambiguous",
			err:           errors.Join(collections.ErrConcurrentMutation, collections.ErrCommitAmbiguous),
			wantCode:      iwire.ErrCommitAmbiguous,
			wantRetryable: false,
		},
		{
			name:          "concurrent_modification_with_accepted_publication",
			err:           acceptedPublicationError{err: backenddb.ErrConcurrentModification},
			wantCode:      iwire.ErrCommitAmbiguous,
			wantRetryable: false,
		},
		{
			name:          "concurrent_mutation_with_recovery_required",
			err:           errors.Join(collections.ErrConcurrentMutation, collections.ErrRecoveryRequired),
			wantCode:      iwire.ErrDurabilityUnavailable,
			wantRetryable: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			code := errorCodeFor(tc.err)
			if code != tc.wantCode {
				t.Fatalf("errorCodeFor(%v)=%v want %v", tc.err, code, tc.wantCode)
			}
			if got := retryableError(tc.err, code); got != tc.wantRetryable {
				t.Fatalf("retryableError(%v, %v)=%v want %v", tc.err, code, got, tc.wantRetryable)
			}
		})
	}
}

func TestDurabilityUnavailableDiagnosticHelpers(t *testing.T) {
	if !isRecoveryRequiredError(collections.ErrRecoveryRequired) {
		t.Fatal("collections.ErrRecoveryRequired should be detected as recovery required")
	}
	if !isRecoveryRequiredError(backenddb.ErrRecoveryRequired) {
		t.Fatal("backenddb.ErrRecoveryRequired should be detected as recovery required")
	}
	if !isRecoveryRequiredError(&documentservice.Error{Code: documentservice.CodeRecoveryRequired}) {
		t.Fatal("documentservice.CodeRecoveryRequired should be detected as recovery required")
	}
	if isRecoveryRequiredError(collections.ErrDurabilityUnavailable) {
		t.Fatal("collections.ErrDurabilityUnavailable should not be classified as recovery required")
	}
	if !hasProtocolErrorReason(protocolError(iwire.ErrDurabilityUnavailable, "explicit reason")) {
		t.Fatal("protocolError with reason should report hasProtocolErrorReason=true")
	}
	if hasProtocolErrorReason(backenddb.ErrRecoveryRequired) {
		t.Fatal("non-protocol error should report hasProtocolErrorReason=false")
	}
	if got := wireErrorMessage(iwire.ErrDurabilityUnavailable, backenddb.ErrRecoveryRequired); got != "durability unavailable" {
		t.Fatalf("wireErrorMessage=%q want %q", got, "durability unavailable")
	}
}
