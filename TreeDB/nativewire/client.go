package nativewire

import (
	"bufio"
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
	reader                        *bufio.Reader
	headerBuf                     [iwire.FrameHeaderLenV1]byte
	local                         *localEndpoint
	limits                        iwire.Limits
	nextReq                       atomic.Uint64
	catalogVersionPlusOne         atomic.Uint64
	mu                            sync.Mutex
	requestBody                   []byte
	writevBufs                    net.Buffers
	writeBody                     []byte
	readBody                      []byte
	vectorSections                []iwire.Section
	denseRequest                  []byte
	denseOptions                  []byte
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

	closed              atomic.Bool
	cancelWatchMu       sync.Mutex
	cancelWatchDoneCh   <-chan struct{}
	cancelWatchStop     func() bool
	cancelWatchCallback chan struct{}
	cancelWatchFired    atomic.Bool
	lastConnDeadline    time.Time
	hasLastConnDeadline bool
}

// requestNotSubmittedError marks failures before local handler dispatch or a
// network write. Mutation callers can distinguish these from unknown outcomes.
type requestNotSubmittedError struct{ err error }

func (e *requestNotSubmittedError) Error() string { return e.err.Error() }
func (e *requestNotSubmittedError) Unwrap() error { return e.err }

// NewClient returns a native-wire client that owns conn until Close.
func NewClient(conn net.Conn) *Client {
	var reader *bufio.Reader
	if conn != nil {
		reader = bufio.NewReaderSize(conn, 32<<10)
	}
	return &Client{conn: conn, reader: reader, limits: iwire.DefaultLimits()}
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
	c.closed.Store(true)
	var err error
	if c.local != nil {
		err = c.local.close()
	} else if c.conn != nil {
		err = c.conn.Close()
	}
	c.clearCancelWatch()
	return err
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
	if c.peerAdmission != nil {
		if deadline, ok := ctxDeadline(ctx); ok {
			_ = c.conn.SetDeadline(deadline)
		}
		stopCancel := c.interruptDeadlineOnContextCancel(ctx)
		defer func() {
			stopCancel()
			_ = c.conn.SetDeadline(noDeadline)
			c.hasLastConnDeadline = false
		}()
	} else if err := c.prepareWireContextLocked(ctx); err != nil {
		return iwire.Header{}, nil, &requestNotSubmittedError{err}
	}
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
	var r io.Reader = c.conn
	if c.reader != nil {
		r = c.reader
	}
	header, response, err := readFrameIntoAdmissionWithHeaderV1(r, c.limits, c.readBody, &c.headerBuf, nil)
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
	if c.peerAdmission != nil {
		if deadline, ok := ctxDeadline(ctx); ok {
			_ = c.conn.SetDeadline(deadline)
		}
		stopCancel := c.interruptDeadlineOnContextCancel(ctx)
		defer func() {
			stopCancel()
			_ = c.conn.SetDeadline(noDeadline)
			c.hasLastConnDeadline = false
		}()
	} else if err := c.prepareWireContextLocked(ctx); err != nil {
		return err
	}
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

func (c *Client) clearCancelWatch() {
	if c == nil {
		return
	}
	c.cancelWatchMu.Lock()
	stop := c.cancelWatchStop
	cbDone := c.cancelWatchCallback
	c.cancelWatchDoneCh = nil
	c.cancelWatchStop = nil
	c.cancelWatchCallback = nil
	c.cancelWatchMu.Unlock()
	if stop != nil {
		if !stop() {
			<-cbDone
		}
	}
}

func (c *Client) prepareWireContextLocked(ctx context.Context) error {
	if c == nil || c.conn == nil {
		return io.ErrClosedPipe
	}
	var ctxDone <-chan struct{}
	if ctx != nil {
		ctxDone = ctx.Done()
	}
	deadline, ok := ctxDeadline(ctx)
	if !ok {
		deadline = noDeadline
	}

	c.cancelWatchMu.Lock()
	fired := c.cancelWatchFired.Load()
	needRebind := c.cancelWatchDoneCh != ctxDone || fired
	if !needRebind {
		// Fast path: watcher is already bound to this ctx and has not fired.
		if !c.hasLastConnDeadline || !deadline.Equal(c.lastConnDeadline) {
			if ctx != nil && ctx.Err() != nil {
				c.cancelWatchMu.Unlock()
				return ctx.Err()
			}
			_ = c.conn.SetDeadline(deadline)
			c.lastConnDeadline = deadline
			c.hasLastConnDeadline = true
		}
		c.cancelWatchMu.Unlock()
		return nil
	}

	oldStop := c.cancelWatchStop
	oldDone := c.cancelWatchCallback
	c.cancelWatchDoneCh = nil
	c.cancelWatchStop = nil
	c.cancelWatchCallback = nil
	c.cancelWatchMu.Unlock()

	if oldStop != nil {
		if !oldStop() {
			<-oldDone
		}
	}

	if ctx != nil && ctx.Err() != nil {
		c.cancelWatchMu.Lock()
		c.cancelWatchFired.Store(false)
		c.hasLastConnDeadline = false
		c.cancelWatchMu.Unlock()
		return ctx.Err()
	}

	c.cancelWatchMu.Lock()
	defer c.cancelWatchMu.Unlock()

	c.cancelWatchFired.Store(false)
	c.hasLastConnDeadline = false

	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}

	// Apply the normal deadline under cancelWatchMu BEFORE enabling the new
	// cancellation callback so a concurrent cancellation can never have its
	// immediate deadline overwritten.
	_ = c.conn.SetDeadline(deadline)
	c.lastConnDeadline = deadline
	c.hasLastConnDeadline = true

	if ctxDone != nil && !c.closed.Load() {
		cbDone := make(chan struct{})
		conn := c.conn
		stop := context.AfterFunc(ctx, func() {
			defer close(cbDone)
			c.cancelWatchMu.Lock()
			c.cancelWatchFired.Store(true)
			_ = conn.SetDeadline(time.Now())
			c.cancelWatchMu.Unlock()
		})
		c.cancelWatchDoneCh = ctxDone
		c.cancelWatchStop = stop
		c.cancelWatchCallback = cbDone
	}
	return nil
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

// BeginTxn starts a connection-scoped multi-document MVCC transaction on the
// remote server and returns its transaction handle ID.
func (c *Client) BeginTxn(ctx context.Context, opts ...collections.TransactionOptions) (uint64, error) {
	var opt collections.TransactionOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	reqBytes := iwire.AppendBeginTxnRequest(nil, iwire.BeginTxnRequest{
		ReadOnly:     opt.ReadOnly,
		TrackReadSet: opt.TrackReadSet,
	})
	resp, err := c.commandSections(ctx, iwire.CommandBeginTxn, iwire.Section{
		ID:    iwire.SectionTxnPayload,
		Bytes: reqBytes,
	})
	if err != nil {
		return 0, err
	}
	raw, ok, err := singletonSection(resp, iwire.SectionTxnPayload)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, protocolError(iwire.ErrMalformedFrame, "begin_txn response missing txn_payload")
	}
	decoded, err := iwire.DecodeBeginTxnResponse(raw)
	if err != nil {
		return 0, err
	}
	return decoded.TxnID, nil
}

// TxnGet reads a document inside the active transaction view.
func (c *Client) TxnGet(ctx context.Context, txnID uint64, collection string, docID []byte) ([]byte, bool, error) {
	reqBytes := iwire.AppendTxnGetRequest(nil, iwire.TxnGetRequest{
		TxnID:      txnID,
		Collection: collection,
		DocID:      docID,
	})
	resp, err := c.commandSections(ctx, iwire.CommandTxnGet, iwire.Section{
		ID:    iwire.SectionTxnPayload,
		Bytes: reqBytes,
	})
	if err != nil {
		return nil, false, err
	}
	raw, ok, err := singletonSection(resp, iwire.SectionTxnPayload)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, protocolError(iwire.ErrMalformedFrame, "txn_get response missing txn_payload")
	}
	decoded, err := iwire.DecodeTxnGetResponse(raw, c.limits)
	if err != nil {
		return nil, false, err
	}
	return decoded.Doc, decoded.Found, nil
}

func (c *Client) txnPut(ctx context.Context, txnID uint64, mode iwire.TxnPutMode, collection string, docID, doc []byte) (iwire.TxnPutResponse, error) {
	reqBytes := iwire.AppendTxnPutRequest(nil, iwire.TxnPutRequest{
		TxnID:      txnID,
		Mode:       mode,
		Collection: collection,
		DocID:      docID,
		Doc:        doc,
	})
	resp, err := c.commandSections(ctx, iwire.CommandTxnPut, iwire.Section{
		ID:    iwire.SectionTxnPayload,
		Bytes: reqBytes,
	})
	if err != nil {
		return iwire.TxnPutResponse{}, err
	}
	raw, ok, err := singletonSection(resp, iwire.SectionTxnPayload)
	if err != nil {
		return iwire.TxnPutResponse{}, err
	}
	if !ok {
		return iwire.TxnPutResponse{}, protocolError(iwire.ErrMalformedFrame, "txn_put response missing txn_payload")
	}
	return iwire.DecodeTxnPutResponse(raw)
}

// TxnInsert stages a new document insert inside an active transaction.
func (c *Client) TxnInsert(ctx context.Context, txnID uint64, collection string, docID, doc []byte) error {
	_, err := c.txnPut(ctx, txnID, iwire.TxnPutModeInsert, collection, docID, doc)
	return err
}

// TxnReplace stages a replacement of an existing document inside an active transaction.
func (c *Client) TxnReplace(ctx context.Context, txnID uint64, collection string, docID, doc []byte) (bool, error) {
	res, err := c.txnPut(ctx, txnID, iwire.TxnPutModeReplace, collection, docID, doc)
	if err != nil {
		return false, err
	}
	return res.Found, nil
}

// TxnUpdate stages an update of an existing document inside an active transaction.
func (c *Client) TxnUpdate(ctx context.Context, txnID uint64, collection string, docID, doc []byte) (found bool, modified bool, err error) {
	res, err := c.txnPut(ctx, txnID, iwire.TxnPutModeUpdate, collection, docID, doc)
	if err != nil {
		return false, false, err
	}
	return res.Found, res.Modified, nil
}

// TxnDelete stages a document deletion inside an active transaction.
func (c *Client) TxnDelete(ctx context.Context, txnID uint64, collection string, docID []byte) (bool, error) {
	reqBytes := iwire.AppendTxnDeleteRequest(nil, iwire.TxnDeleteRequest{
		TxnID:      txnID,
		Collection: collection,
		DocID:      docID,
	})
	resp, err := c.commandSections(ctx, iwire.CommandTxnDelete, iwire.Section{
		ID:    iwire.SectionTxnPayload,
		Bytes: reqBytes,
	})
	if err != nil {
		return false, err
	}
	raw, ok, err := singletonSection(resp, iwire.SectionTxnPayload)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, protocolError(iwire.ErrMalformedFrame, "txn_delete response missing txn_payload")
	}
	decoded, err := iwire.DecodeTxnDeleteResponse(raw)
	if err != nil {
		return false, err
	}
	return decoded.Deleted, nil
}

// CommitTxn atomically commits all mutations staged in txnID and releases the handle.
func (c *Client) CommitTxn(ctx context.Context, txnID uint64) error {
	reqBytes := iwire.AppendTxnCommitRequest(nil, iwire.TxnCommitRequest{TxnID: txnID})
	_, err := c.commandSections(ctx, iwire.CommandTxnCommit, iwire.Section{
		ID:    iwire.SectionTxnPayload,
		Bytes: reqBytes,
	})
	return err
}

// AbortTxn aborts txnID and releases the handle on the server.
func (c *Client) AbortTxn(ctx context.Context, txnID uint64) error {
	reqBytes := iwire.AppendTxnAbortRequest(nil, iwire.TxnAbortRequest{TxnID: txnID})
	_, err := c.commandSections(ctx, iwire.CommandTxnAbort, iwire.Section{
		ID:    iwire.SectionTxnPayload,
		Bytes: reqBytes,
	})
	return err
}

// WatchOpen opens a connection-scoped resumable change stream on the server.
func (c *Client) WatchOpen(ctx context.Context, opts WatchOpenOptions) (WatchOpenResult, error) {
	reqBytes := iwire.AppendWatchOpenRequest(nil, iwire.WatchOpenRequest{
		Collection:       opts.Collection,
		CollectionPrefix: opts.CollectionPrefix,
		ResumeAfter:      opts.ResumeAfter,
		StartAfter:       opts.StartAfter,
		FullDocument:     opts.FullDocument,
		BufferSize:       opts.BufferSize,
	})
	resp, err := c.commandSections(ctx, iwire.CommandWatchOpen, iwire.Section{
		ID:    iwire.SectionWatchPayload,
		Bytes: reqBytes,
	})
	if err != nil {
		return WatchOpenResult{}, err
	}
	raw, ok, err := singletonSection(resp, iwire.SectionWatchPayload)
	if err != nil {
		return WatchOpenResult{}, err
	}
	if !ok {
		return WatchOpenResult{}, protocolError(iwire.ErrMalformedFrame, "watch_open response missing watch_payload")
	}
	decoded, err := iwire.DecodeWatchOpenResponse(raw, c.limits)
	if err != nil {
		return WatchOpenResult{}, err
	}
	return WatchOpenResult{
		WatchID:     decoded.WatchID,
		ResumeToken: decoded.ResumeToken,
	}, nil
}

// WatchNext fetches up to maxBatch change events from watchID, waiting up to
// maxTimeMS milliseconds if no events are immediately buffered.
func (c *Client) WatchNext(ctx context.Context, watchID uint64, maxBatch, maxTimeMS uint32) (WatchNextResult, error) {
	reqBytes := iwire.AppendWatchNextRequest(nil, iwire.WatchNextRequest{
		WatchID:   watchID,
		MaxBatch:  maxBatch,
		MaxTimeMS: maxTimeMS,
	})
	resp, err := c.commandSections(ctx, iwire.CommandWatchNext, iwire.Section{
		ID:    iwire.SectionWatchPayload,
		Bytes: reqBytes,
	})
	if err != nil {
		return WatchNextResult{}, err
	}
	raw, ok, err := singletonSection(resp, iwire.SectionWatchPayload)
	if err != nil {
		return WatchNextResult{}, err
	}
	if !ok {
		return WatchNextResult{}, protocolError(iwire.ErrMalformedFrame, "watch_next response missing watch_payload")
	}
	decoded, err := iwire.DecodeWatchNextResponse(raw, c.limits)
	if err != nil {
		return WatchNextResult{}, err
	}
	out := WatchNextResult{
		PostBatchResumeToken: decoded.PostBatchResumeToken,
	}
	if len(decoded.Events) > 0 {
		out.Events = make([]WatchEvent, len(decoded.Events))
		for i := range decoded.Events {
			ev := &decoded.Events[i]
			out.Events[i] = WatchEvent{
				Token:               ev.Token,
				OperationType:       collections.ChangeOperationType(ev.OperationType),
				Collection:          ev.Collection,
				ToCollection:        ev.ToCollection,
				DocumentID:          ev.DocumentID,
				FullDocument:        ev.FullDocument,
				PriorDocument:       ev.PriorDocument,
				ClusterTimeUnixNano: ev.ClusterTimeUnixNano,
				CommittedLSN:        ev.CommittedLSN,
				FullDocumentNull:    ev.FullDocumentNull,
			}
		}
	}
	return out, nil
}

// WatchClose closes watchID and frees its server-side handle.
func (c *Client) WatchClose(ctx context.Context, watchID uint64) (bool, error) {
	reqBytes := iwire.AppendWatchCloseRequest(nil, iwire.WatchCloseRequest{WatchID: watchID})
	resp, err := c.commandSections(ctx, iwire.CommandWatchClose, iwire.Section{
		ID:    iwire.SectionWatchPayload,
		Bytes: reqBytes,
	})
	if err != nil {
		return false, err
	}
	raw, ok, err := singletonSection(resp, iwire.SectionWatchPayload)
	if err != nil {
		return false, err
	}
	if !ok {
		return false, protocolError(iwire.ErrMalformedFrame, "watch_close response missing watch_payload")
	}
	decoded, err := iwire.DecodeWatchCloseResponse(raw)
	if err != nil {
		return false, err
	}
	return decoded.Closed, nil
}
