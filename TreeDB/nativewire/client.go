package nativewire

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
)

// Client serializes requests on one native-wire connection.
//
// Byte slices returned by result APIs are immutable views into the client's
// response buffer. They remain valid until the next round trip on the same
// client; callers that need to keep them longer must copy them.
type Client struct {
	peerAdmission                 *peerNodeAdmissionV1
	conn                          net.Conn
	local                         *localEndpoint
	limits                        iwire.Limits
	nextReq                       atomic.Uint64
	catalogVersionPlusOne         atomic.Uint64
	mu                            sync.Mutex
	requestBody                   []byte
	writeBody                     []byte
	readBody                      []byte
	vectorSections                []iwire.Section
	denseRequest                  []byte
	denseIDs                      [][]byte
	denseDocuments                [][]byte
	denseResults                  []DenseVectorSearchResult
	denseTypedNegotiated          bool
	denseTypedQuantizedNegotiated bool
	denseNormalizedNegotiated     bool
	denseOrdinaryNegotiated       bool
	requestedCompression          CompressionCodec
	activeCompression             CompressionCodec
	compressScratch               []byte
	decompressScratch             []byte
}

// requestNotSubmittedError marks failures before local handler dispatch or a
// network write. Mutation callers can distinguish these from unknown outcomes.
type requestNotSubmittedError struct{ err error }

func (e *requestNotSubmittedError) Error() string { return e.err.Error() }
func (e *requestNotSubmittedError) Unwrap() error { return e.err }

// NewClient returns a native-wire client that owns conn until Close.
func NewClient(conn net.Conn) *Client {
	return &Client{conn: conn, limits: iwire.DefaultLimits()}
}

// NewClientWithMaxFrameSize returns a native-wire client with an explicit frame bound.
func NewClientWithMaxFrameSize(conn net.Conn, maxFrameSize uint64) *Client {
	client := NewClient(conn)
	if maxFrameSize != 0 {
		client.limits.MaxFrameSize = maxFrameSize
	}
	return client
}

// Close closes the underlying client connection.
func (c *Client) Close() error {
	if c == nil {
		return nil
	}
	if c.local != nil {
		return c.local.close()
	}
	if c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

// Hello performs the native-wire hello handshake.
func (c *Client) Hello(ctx context.Context) error {
	if c == nil {
		return io.ErrClosedPipe
	}
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.denseTypedNegotiated = false
	c.denseTypedQuantizedNegotiated = false
	c.denseNormalizedNegotiated = false
	c.denseOrdinaryNegotiated = false
	c.activeCompression = CompressionNone
	var helloBody []byte
	if c.requestedCompression != CompressionNone {
		var err error
		helloBody, err = iwire.AppendSection(nil, iwire.Section{
			ID:    iwire.SectionCompression,
			Bytes: []byte{byte(c.requestedCompression)},
		})
		if err != nil {
			return err
		}
	}
	_, response, err := c.roundTripLocked(ctx, iwire.FrameHello, helloBody, iwire.FrameHelloOK)
	if err != nil {
		return err
	}
	sections, err := iwire.DecodeSections(response, c.limits)
	if err != nil {
		return err
	}
	if compRaw, compFound, compErr := singletonSection(sections, iwire.SectionCompression); compErr != nil {
		return compErr
	} else if compFound && len(compRaw) == 1 {
		codec := CompressionCodec(compRaw[0])
		if validCompressionCodec(codec) {
			c.activeCompression = codec
		}
	}
	raw, found, err := singletonSection(sections, iwire.SectionCapabilitySet)
	if err != nil || !found {
		return err
	}
	caps, err := decodeStringMap(raw)
	if err != nil {
		return err
	}
	for _, version := range strings.Split(caps["dense_vector_search_versions"], ",") {
		if version == "2" {
			c.denseTypedNegotiated = true
		}
		if version == "3" {
			c.denseTypedQuantizedNegotiated = true
		}
		if version == "4" {
			c.denseNormalizedNegotiated = true
		}
		if version == "5" {
			c.denseOrdinaryNegotiated = true
		}
	}
	return nil
}

// Ping sends a ping frame and waits for a pong response.
func (c *Client) Ping(ctx context.Context) error {
	_, _, err := c.roundTrip(ctx, iwire.FramePing, nil, iwire.FramePong)
	return err
}

// Goaway asks the server to close the connection gracefully.
func (c *Client) Goaway(ctx context.Context) error {
	_, _, err := c.roundTrip(ctx, iwire.FrameGoaway, nil, iwire.FrameGoaway)
	return err
}

// Stats fetches the server stats map over the native-wire stats command.
func (c *Client) Stats(ctx context.Context) (map[string]string, error) {
	sections, err := c.commandSections(ctx, iwire.CommandStats)
	if err != nil {
		return nil, err
	}
	payload, ok, err := singletonSection(sections, iwire.SectionResponseMeta)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, protocolError(iwire.ErrMalformedFrame, "stats response missing response_meta")
	}
	return decodeStringMap(payload)
}

func (c *Client) commandSections(ctx context.Context, commandID iwire.CommandID, sections ...iwire.Section) ([]iwire.Section, error) {
	return c.commandSectionsOnStream(ctx, 0, commandID, sections...)
}

func (c *Client) commandSectionsOnStream(ctx context.Context, streamID uint64, commandID iwire.CommandID, sections ...iwire.Section) ([]iwire.Section, error) {
	body, err := appendCommandRequestBody(nil, commandID, sections...)
	if err != nil {
		return nil, err
	}
	_, response, err := c.roundTripStream(ctx, streamID, iwire.FrameRequest, body, iwire.FrameResponse)
	if err != nil {
		return nil, err
	}
	return iwire.DecodeSections(response, c.limits)
}

func (c *Client) roundTrip(ctx context.Context, typ iwire.FrameType, body []byte, want iwire.FrameType) (iwire.Header, []byte, error) {
	return c.roundTripStream(ctx, 0, typ, body, want)
}

func (c *Client) roundTripStream(ctx context.Context, streamID uint64, typ iwire.FrameType, body []byte, want iwire.FrameType) (iwire.Header, []byte, error) {
	if c == nil {
		return iwire.Header{}, nil, io.ErrClosedPipe
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx != nil && ctx.Err() != nil {
		return iwire.Header{}, nil, ctx.Err()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.roundTripLockedStream(ctx, streamID, typ, body, want, false)
}

func (c *Client) roundTripLocked(ctx context.Context, typ iwire.FrameType, body []byte, want iwire.FrameType) (iwire.Header, []byte, error) {
	return c.roundTripLockedStream(ctx, 0, typ, body, want, false)
}

func (c *Client) roundTripLockedStream(ctx context.Context, streamID uint64, typ iwire.FrameType, body []byte, want iwire.FrameType, denseWorkAllowed bool) (iwire.Header, []byte, error) {
	version := uint64(0)
	if denseWorkAllowed {
		version = iwire.DenseVectorSearchTypedVersion
	}
	return c.roundTripLockedStreamVersion(ctx, streamID, typ, body, want, version)
}

func (c *Client) roundTripLockedStreamVersion(ctx context.Context, streamID uint64, typ iwire.FrameType, body []byte, want iwire.FrameType, denseVersion uint64) (iwire.Header, []byte, error) {
	if c == nil {
		return iwire.Header{}, nil, &requestNotSubmittedError{io.ErrClosedPipe}
	}
	c.clearBorrowedResponseViews()
	c.readBody = retainSmallPayloadScratch(c.readBody)
	var reqFlags uint32
	wireBody := body
	if typ == iwire.FrameRequest && c.activeCompression != CompressionNone {
		compressed, ok, compErr := compressFrameBody(c.activeCompression, body, c.compressScratch)
		if compErr != nil {
			return iwire.Header{}, nil, &requestNotSubmittedError{compErr}
		}
		if ok {
			wireBody = compressed
			c.compressScratch = compressed[:0]
			reqFlags |= iwire.FrameFlagCompressed
		}
	}
	if c.local != nil {
		header, response, err := c.local.roundTripVersionFlags(ctx, streamID, typ, reqFlags, c.nextReq.Add(1), wireBody, want, c.limits, c.readBody, true, denseVersion)
		c.readBody = response[:0]
		if err == nil && header.Flags&iwire.FrameFlagCompressed != 0 {
			var decErr error
			response, decErr = decompressFrameBody(response, c.limits, c.decompressScratch)
			if decErr != nil {
				return header, nil, decErr
			}
			c.decompressScratch = response[:0]
		}
		return header, response, err
	}
	if c.conn == nil {
		return iwire.Header{}, nil, &requestNotSubmittedError{io.ErrClosedPipe}
	}
	if ctx != nil && ctx.Err() != nil {
		return iwire.Header{}, nil, &requestNotSubmittedError{ctx.Err()}
	}
	if c.peerAdmission != nil {
		if uint64(len(body))+uint64(iwire.FrameHeaderLenV1) > c.limits.MaxFrameSize {
			return iwire.Header{}, nil, protocolError(iwire.ErrResourceExhausted, "authenticated native frame exceeds bound")
		}
		work, err := c.peerAdmission.request(ctx, "native", int64(c.limits.MaxFrameSize)*4, peerRequestDescendantV1)
		if err != nil {
			return iwire.Header{}, nil, &requestNotSubmittedError{err}
		}
		defer work.release()
		ctx = work.ctx
	}
	requestID := c.nextReq.Add(1)
	if deadline, ok := ctxDeadline(ctx); ok {
		_ = c.conn.SetDeadline(deadline)
	}
	stopCancel := c.interruptDeadlineOnContextCancel(ctx)
	defer func() {
		stopCancel()
		_ = c.conn.SetDeadline(noDeadline)
	}()
	onWire := true
	var err error
	c.writeBody, err = writeFrameBuffered(c.conn, iwire.Header{
		Version:   iwire.Version{Major: iwire.ProtocolMajorV1, Minor: iwire.ProtocolMinorV1},
		Type:      typ,
		Flags:     reqFlags,
		StreamID:  streamID,
		RequestID: requestID,
	}, wireBody, c.writeBody)
	if err != nil {
		return iwire.Header{}, nil, c.closeOnProtocolError(c.errorOrCanceledOnWire(ctx, onWire, err))
	}
	header, response, err := readFrameInto(c.conn, c.limits, c.readBody)
	if err != nil {
		return iwire.Header{}, nil, c.closeOnProtocolError(c.errorOrCanceledOnWire(ctx, onWire, err))
	}
	c.readBody = response[:0]
	if err := iwire.ValidateHeaderVersion(header, iwire.Version{Major: iwire.ProtocolMajorV1, Minor: iwire.ProtocolMinorV1}); err != nil {
		return header, response, c.closeOnProtocolError(err)
	}
	if header.RequestID != requestID {
		return header, response, c.closeOnProtocolError(protocolError(iwire.ErrMalformedFrame, "response request_id %d want %d", header.RequestID, requestID))
	}
	if header.Flags&iwire.FrameFlagCompressed != 0 {
		if c.activeCompression == CompressionNone {
			return header, nil, c.closeOnProtocolError(protocolError(iwire.ErrUnsupportedFeature, "unnegotiated compressed response frame"))
		}
		var decErr error
		response, decErr = decompressFrameBody(response, c.limits, c.decompressScratch)
		if decErr != nil {
			return header, nil, c.closeOnProtocolError(decErr)
		}
		c.decompressScratch = response[:0]
	}
	if header.Type == iwire.FrameError {
		return header, response, c.closeOnProtocolError(decodeWireErrorVersion(response, c.limits, denseVersion))
	}
	if header.Type != want {
		return header, response, c.closeOnProtocolError(protocolError(iwire.ErrMalformedFrame, "response frame type %d want %d", header.Type, want))
	}
	return header, response, nil
}

func (c *Client) roundTripLockedDiscardResponse(ctx context.Context, typ iwire.FrameType, body []byte, want iwire.FrameType) error {
	if c == nil {
		return io.ErrClosedPipe
	}
	c.clearBorrowedResponseViews()
	c.readBody = retainSmallPayloadScratch(c.readBody)
	var reqFlags uint32
	wireBody := body
	if typ == iwire.FrameRequest && c.activeCompression != CompressionNone {
		compressed, ok, compErr := compressFrameBody(c.activeCompression, body, c.compressScratch)
		if compErr != nil {
			return compErr
		}
		if ok {
			wireBody = compressed
			c.compressScratch = compressed[:0]
			reqFlags |= iwire.FrameFlagCompressed
		}
	}
	if c.local != nil {
		_, _, err := c.local.roundTripVersionFlags(ctx, 0, typ, reqFlags, c.nextReq.Add(1), wireBody, want, c.limits, nil, false, 0)
		return err
	}
	if c.conn == nil {
		return io.ErrClosedPipe
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if c.peerAdmission != nil {
		if uint64(len(body))+uint64(iwire.FrameHeaderLenV1) > c.limits.MaxFrameSize {
			return protocolError(iwire.ErrResourceExhausted, "authenticated native frame exceeds bound")
		}
		work, err := c.peerAdmission.request(ctx, "native", int64(c.limits.MaxFrameSize)*4, peerRequestDescendantV1)
		if err != nil {
			return err
		}
		defer work.release()
		ctx = work.ctx
	}
	requestID := c.nextReq.Add(1)
	if deadline, ok := ctxDeadline(ctx); ok {
		_ = c.conn.SetDeadline(deadline)
	}
	stopCancel := c.interruptDeadlineOnContextCancel(ctx)
	defer func() {
		stopCancel()
		_ = c.conn.SetDeadline(noDeadline)
	}()
	onWire := true
	var err error
	c.writeBody, err = writeFrameBuffered(c.conn, iwire.Header{
		Version:   iwire.Version{Major: iwire.ProtocolMajorV1, Minor: iwire.ProtocolMinorV1},
		Type:      typ,
		Flags:     reqFlags,
		RequestID: requestID,
	}, wireBody, c.writeBody)
	if err != nil {
		return c.errorOrCanceledOnWire(ctx, onWire, err)
	}
	header, response, err := readFrameInto(c.conn, c.limits, c.readBody)
	if err != nil {
		return c.closeOnProtocolError(c.errorOrCanceledOnWire(ctx, onWire, err))
	}
	c.readBody = response[:0]
	if err := iwire.ValidateHeaderVersion(header, iwire.Version{Major: iwire.ProtocolMajorV1, Minor: iwire.ProtocolMinorV1}); err != nil {
		return c.closeOnProtocolError(err)
	}
	if header.RequestID != requestID {
		return c.closeOnProtocolError(protocolError(iwire.ErrMalformedFrame, "response request_id %d want %d", header.RequestID, requestID))
	}
	if header.Type == iwire.FrameError {
		return decodeWireError(response, c.limits, false)
	}
	if header.Type != want {
		return c.closeOnProtocolError(protocolError(iwire.ErrMalformedFrame, "response frame type %d want %d", header.Type, want))
	}
	return nil
}

func (c *Client) clearBorrowedResponseViews() {
	clear(c.vectorSections[:cap(c.vectorSections)])
	c.vectorSections = c.vectorSections[:0]
	clear(c.denseIDs[:cap(c.denseIDs)])
	if cap(c.denseIDs) > maxRetainedGetManyScratchItems {
		c.denseIDs = nil
	} else {
		c.denseIDs = c.denseIDs[:0]
	}
	clear(c.denseDocuments[:cap(c.denseDocuments)])
	if cap(c.denseDocuments) > maxRetainedGetManyScratchItems {
		c.denseDocuments = nil
	} else {
		c.denseDocuments = c.denseDocuments[:0]
	}
	clear(c.denseResults[:cap(c.denseResults)])
	if cap(c.denseResults) > maxRetainedGetManyScratchItems {
		c.denseResults = nil
	} else {
		c.denseResults = c.denseResults[:0]
	}
}

func (c *Client) interruptDeadlineOnContextCancel(ctx context.Context) func() {
	if c == nil || c.conn == nil || ctx == nil || ctx.Done() == nil {
		return func() {}
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		_ = c.conn.SetDeadline(time.Now())
	})
	return func() {
		if stop() {
			close(done)
		}
		<-done
	}
}

func (c *Client) errorOrCanceledOnWire(ctx context.Context, onWire bool, err error) error {
	if ctx != nil {
		ctxErr := ctx.Err()
		if ctxErr == nil {
			if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
				ctxErr = context.DeadlineExceeded
			}
		}
		if ctxErr != nil {
			if onWire && c != nil && c.conn != nil {
				_ = c.conn.Close()
			}
			return ctxErr
		}
	}
	return err
}

func (c *Client) closeOnProtocolError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := iwire.ErrorCodeOf(err); ok && c != nil && c.conn != nil {
		_ = c.conn.Close()
	}
	return err
}

func decodeWireError(body []byte, limits iwire.Limits, denseWorkAllowed bool) error {
	version := uint64(0)
	if denseWorkAllowed {
		version = iwire.DenseVectorSearchTypedVersion
	}
	return decodeWireErrorVersion(body, limits, version)
}

func decodeWireErrorVersion(body []byte, limits iwire.Limits, denseVersion uint64) error {
	sections, err := iwire.DecodeSections(body, limits)
	if err != nil {
		return err
	}
	denseWorkAllowed := denseVersion == iwire.DenseVectorSearchTypedVersion || denseVersion == iwire.DenseVectorSearchTypedQuantizedVersion || denseVersion == iwire.DenseVectorSearchNormalizedVersion
	out := new(WireError)
	var workErr, scoreErr error
	if denseWorkAllowed {
		workRaw, workFound, candidateErr := singletonSection(sections, iwire.SectionDenseSearchWork)
		workErr = candidateErr
		if workErr == nil && workFound {
			decoded, candidateErr := decodeDenseWork(workRaw)
			workErr = candidateErr
			if workErr == nil {
				out.DenseWork = &decoded
			}
		}
	}
	if denseVersion == iwire.DenseVectorSearchTypedQuantizedVersion || denseVersion == iwire.DenseVectorSearchNormalizedVersion {
		scoreRaw, scoreFound, candidateErr := singletonSection(sections, iwire.SectionDenseSearchScorePlaneProof)
		scoreErr = candidateErr
		if scoreErr == nil && scoreFound {
			var decoded collections.ColumnGraphScorePlaneWork
			if denseVersion == iwire.DenseVectorSearchNormalizedVersion {
				decoded, candidateErr = decodeDenseScorePlaneV2(scoreRaw, limits)
			} else {
				decoded, candidateErr = decodeDenseScorePlane(scoreRaw, limits)
			}
			scoreErr = candidateErr
			if scoreErr == nil {
				out.ScorePlane = &decoded
			}
		}
	}
	withProofs := func(candidate error) error {
		if candidate == nil || (out.DenseWork == nil && out.ScorePlane == nil) {
			return candidate
		}
		return &DenseVectorSearchDecodeError{Err: candidate, DenseWork: out.DenseWork, ScorePlane: out.ScorePlane}
	}
	for _, section := range sections {
		if denseVersion == iwire.DenseVectorSearchNormalizedVersion && section.ID != iwire.SectionError && section.ID != iwire.SectionDenseSearchWork && section.ID != iwire.SectionDenseSearchScorePlaneProof {
			return withProofs(protocolError(iwire.ErrMalformedFrame, "unexpected normalized dense error section"))
		}
		if denseVersion == iwire.DenseVectorSearchNormalizedVersion && section.ID == iwire.SectionError && section.Flags != 0 {
			return withProofs(protocolError(iwire.ErrMalformedFrame, "normalized dense error section flags are invalid"))
		}
		if section.ID == iwire.SectionDenseSearchWork && !denseWorkAllowed {
			return withProofs(protocolError(iwire.ErrMalformedFrame, "dense error work is unavailable for this call"))
		}
		if section.ID == iwire.SectionDenseSearchWork && denseWorkAllowed && section.Flags != iwire.SectionFlagCritical {
			return withProofs(protocolError(iwire.ErrMalformedFrame, "dense error work section must be critical"))
		}
		if section.ID == iwire.SectionDenseSearchScorePlaneProof && denseVersion != iwire.DenseVectorSearchTypedQuantizedVersion && denseVersion != iwire.DenseVectorSearchNormalizedVersion {
			return withProofs(protocolError(iwire.ErrMalformedFrame, "dense score-plane proof is unavailable for this call"))
		}
		if section.ID == iwire.SectionDenseSearchScorePlaneProof && (denseVersion == iwire.DenseVectorSearchTypedQuantizedVersion || denseVersion == iwire.DenseVectorSearchNormalizedVersion) && section.Flags != iwire.SectionFlagCritical {
			return withProofs(protocolError(iwire.ErrMalformedFrame, "dense error score-plane proof section must be critical"))
		}
		if denseWorkAllowed && section.ID != iwire.SectionError && section.ID != iwire.SectionDenseSearchWork && section.ID != iwire.SectionDenseSearchScorePlaneProof && section.Flags&iwire.SectionFlagCritical != 0 {
			return withProofs(protocolError(iwire.ErrUnsupportedFeature, "unknown critical dense error section"))
		}
	}
	payload, ok, err := singletonSection(sections, iwire.SectionError)
	if err != nil {
		return withProofs(err)
	}
	if !ok {
		return withProofs(protocolError(iwire.ErrMalformedFrame, "error frame missing error section"))
	}
	code, retryable, message, err := decodeErrorPayload(payload)
	if err != nil {
		return withProofs(err)
	}
	if workErr != nil {
		return &DenseVectorSearchDecodeError{Err: workErr, ScorePlane: out.ScorePlane}
	}
	if scoreErr != nil {
		return &DenseVectorSearchDecodeError{Err: scoreErr, DenseWork: out.DenseWork}
	}
	out.Code, out.Retryable, out.Message = code, retryable, message
	return out
}

func ctxDeadline(ctx context.Context) (time.Time, bool) {
	if ctx == nil {
		return time.Time{}, false
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return time.Time{}, false
	}
	return deadline, true
}

var noDeadline time.Time

func isRemoteError(err error, code iwire.ErrorCode) bool {
	var wireErr *WireError
	return errors.As(err, &wireErr) && wireErr.Code == code
}
