package nativewire

import (
	"context"
	"encoding/binary"
	"io"
	"math"

	"github.com/snissn/gomap/TreeDB/collections"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
)

// DocumentsResult is a batched read result. ID and document slices returned by
// client APIs borrow the client's response buffer unless documented otherwise.
type DocumentsResult struct {
	IDs       [][]byte
	Docs      [][]byte
	Present   []bool
	Cursor    CursorMeta
	Truncated bool
	ReadMeta  ReadMetadata
}

type IDResult struct {
	IDs       [][]byte
	Truncated bool
	ReadMeta  ReadMetadata
}

// GetMany fetches documents by ID. Returned document slices borrow the client's
// response buffer and remain valid until the next round trip on this client.
func (c *Client) GetMany(ctx context.Context, collection string, ids [][]byte) ([][]byte, []bool, error) {
	result, err := c.getMany(ctx, collection, 0, false, ids, ReadOptions{})
	return result.Docs, result.Present, err
}

// GetManyHandle fetches documents by ID through an open collection handle.
// Returned document slices borrow the client's response buffer and remain valid
// until the next round trip on this client.
func (c *Client) GetManyHandle(ctx context.Context, handle CollectionHandle, ids [][]byte) ([][]byte, []bool, error) {
	result, err := c.getMany(ctx, "", handle, true, ids, ReadOptions{})
	return result.Docs, result.Present, err
}

func (c *Client) GetManyWithOptions(ctx context.Context, collection string, ids [][]byte, opts ReadOptions) (DocumentsResult, error) {
	return c.getMany(ctx, collection, 0, false, ids, opts)
}

func (c *Client) GetManyHandleWithOptions(ctx context.Context, handle CollectionHandle, ids [][]byte, opts ReadOptions) (DocumentsResult, error) {
	return c.getMany(ctx, "", handle, true, ids, opts)
}

func (c *Client) getMany(ctx context.Context, collection string, handle CollectionHandle, useHandle bool, ids [][]byte, opts ReadOptions) (DocumentsResult, error) {
	if c == nil {
		return DocumentsResult{}, io.ErrClosedPipe
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	body, err := appendGetManyRequestBodyRefOptions(c.requestBody[:0], collection, handle, useHandle, ids, opts)
	if err != nil {
		return DocumentsResult{}, err
	}
	_, response, err := c.roundTripLocked(ctx, iwire.FrameRequest, body, iwire.FrameResponse)
	c.requestBody = body[:0]
	if err != nil {
		return DocumentsResult{}, err
	}
	var sectionBuf [4]iwire.Section
	sections, err := iwire.DecodeSectionsInto(sectionBuf[:0], response, c.limits)
	if err != nil {
		return DocumentsResult{}, err
	}
	return decodeGetManyResult(sections, c.limits, ids)
}

func decodeGetManyResult(sections []iwire.Section, limits iwire.Limits, requestedIDs [][]byte) (DocumentsResult, error) {
	var out DocumentsResult
	out.IDs = requestedIDs
	rawDocs, ok, err := singletonSection(sections, iwire.SectionDocuments)
	if err != nil {
		return out, err
	}
	if !ok {
		return out, protocolError(iwire.ErrMalformedFrame, "get_many missing documents")
	}
	out.Docs, err = decodeByteVectorBorrowed(rawDocs, limits)
	if err != nil {
		return out, err
	}
	if len(out.Docs) != len(requestedIDs) {
		return out, protocolError(iwire.ErrMalformedFrame, "get_many documents length %d does not match requested ids length %d", len(out.Docs), len(requestedIDs))
	}
	rawPresence, ok, err := singletonSection(sections, iwire.SectionPresenceBitmap)
	if err != nil {
		return out, err
	}
	if !ok {
		return out, protocolError(iwire.ErrMalformedFrame, "get_many missing presence bitmap")
	}
	out.Present, err = decodePresenceBitmap(rawPresence, len(requestedIDs))
	if err != nil {
		return out, err
	}
	out.ReadMeta, err = decodeReadMetadataFromSections(sections)
	if err != nil {
		return out, err
	}
	return out, nil
}

func appendGetManyRequestBody(dst []byte, collection string, ids [][]byte) ([]byte, error) {
	return appendGetManyRequestBodyRef(dst, collection, 0, false, ids)
}

func appendGetManyRequestBodyRef(dst []byte, collection string, handle CollectionHandle, useHandle bool, ids [][]byte) ([]byte, error) {
	return appendGetManyRequestBodyRefOptions(dst, collection, handle, useHandle, ids, ReadOptions{})
}

func appendGetManyRequestBodyRefOptions(dst []byte, collection string, handle CollectionHandle, useHandle bool, ids [][]byte, opts ReadOptions) ([]byte, error) {
	var commandHeader [16]byte
	commandPayload := iwire.AppendCommandHeader(commandHeader[:0], iwire.CommandHeader{ID: iwire.CommandGetMany, Version: 1})
	var refBuf [1 + binary.MaxVarintLen64]byte
	var refPayload []byte
	refLen := collectionNameRefPayloadLen(collection)
	if useHandle {
		refPayload = appendCollectionHandleRefPayload(refBuf[:0], handle)
		refLen = len(refPayload)
	}
	idsLen := iwire.ByteVectorEncodedLen(ids)
	total := iwire.SectionHeaderEncodedLen(iwire.SectionCommandHeader, 0, len(commandPayload)) + len(commandPayload)
	var err error
	total, err = addRequestBodyLen(total, iwire.SectionHeaderEncodedLen(iwire.SectionCollectionRef, 0, refLen)+refLen)
	if err != nil {
		return nil, err
	}
	total, err = addRequestBodyLen(total, iwire.SectionHeaderEncodedLen(iwire.SectionDocumentIDs, 0, idsLen)+idsLen)
	if err != nil {
		return nil, err
	}
	consistencySection, hasConsistency, err := consistencyPolicySectionFromOptions(opts)
	if err != nil {
		return nil, err
	}
	if hasConsistency {
		total, err = addRequestBodyLen(total, iwire.SectionEncodedLen(consistencySection))
		if err != nil {
			return nil, err
		}
	}
	dst, err = growRequestBody(dst, total)
	if err != nil {
		return nil, err
	}
	body, err := appendRawSection(dst, iwire.SectionCommandHeader, commandPayload)
	if err != nil {
		return nil, err
	}
	if useHandle {
		body, err = appendRawSection(body, iwire.SectionCollectionRef, refPayload)
	} else {
		body, err = appendCollectionNameRefSection(body, collection)
	}
	if err != nil {
		return nil, err
	}
	body, err = appendByteVectorSectionKnownLen(body, iwire.SectionDocumentIDs, idsLen, ids)
	if err != nil {
		return nil, err
	}
	if hasConsistency {
		body, err = iwire.AppendSection(body, consistencySection)
		if err != nil {
			return nil, err
		}
	}
	return body, nil
}

// IndexLookup returns IDs matching an index value. Returned ID slices borrow the
// client's response buffer and remain valid until the next round trip.
func (c *Client) IndexLookup(ctx context.Context, collection, index string, value any, limits CursorLimits) ([][]byte, bool, error) {
	result, err := c.IndexLookupWithOptions(ctx, collection, index, value, limits, ReadOptions{})
	return result.IDs, result.Truncated, err
}

func (c *Client) IndexLookupWithOptions(ctx context.Context, collection, index string, value any, limits CursorLimits, opts ReadOptions) (IDResult, error) {
	scalar, err := encodeScalar(value)
	if err != nil {
		return IDResult{}, err
	}
	req := []iwire.Section{
		collectionNameRef(collection),
		{ID: iwire.SectionIndexName, Bytes: encodeIndexName(index)},
		{ID: iwire.SectionIndexValue, Bytes: scalar},
	}
	if limits.MaxItems > 0 || limits.MaxBytes > 0 {
		req = append(req, iwire.Section{ID: iwire.SectionCursorLimits, Bytes: encodeCursorLimits(limits)})
	}
	req, err = appendReadOptionsChecked(req, opts)
	if err != nil {
		return IDResult{}, err
	}
	sections, err := c.commandSections(ctx, iwire.CommandIndexLookup, req...)
	if err != nil {
		return IDResult{}, err
	}
	return decodeIDResult(sections, c.limits)
}

// IndexRange returns IDs within an index range. Returned ID slices borrow the
// client's response buffer and remain valid until the next round trip.
func (c *Client) IndexRange(ctx context.Context, collection, index string, opts IndexRange) ([][]byte, bool, error) {
	result, err := c.IndexRangeWithOptions(ctx, collection, index, opts, ReadOptions{})
	return result.IDs, result.Truncated, err
}

func (c *Client) IndexRangeWithOptions(ctx context.Context, collection, index string, opts IndexRange, readOpts ReadOptions) (IDResult, error) {
	req := []iwire.Section{
		collectionNameRef(collection),
		{ID: iwire.SectionIndexName, Bytes: encodeIndexName(index)},
	}
	if !opts.LowerUnbounded {
		raw, err := encodeIndexBound(opts.Lower.Value, opts.LowerInclusive, false)
		if err != nil {
			return IDResult{}, err
		}
		req = append(req, iwire.Section{ID: iwire.SectionIndexLowerBound, Bytes: raw})
	}
	if !opts.UpperUnbounded {
		raw, err := encodeIndexBound(opts.Upper.Value, opts.UpperInclusive, false)
		if err != nil {
			return IDResult{}, err
		}
		req = append(req, iwire.Section{ID: iwire.SectionIndexUpperBound, Bytes: raw})
	}
	if opts.Limit > 0 || opts.MaxBytes > 0 {
		req = append(req, iwire.Section{ID: iwire.SectionCursorLimits, Bytes: encodeCursorLimits(CursorLimits{
			MaxItems: opts.Limit,
			MaxBytes: opts.MaxBytes,
		})})
	}
	var err error
	req, err = appendReadOptionsChecked(req, readOpts)
	if err != nil {
		return IDResult{}, err
	}
	sections, err := c.commandSections(ctx, iwire.CommandIndexRange, req...)
	if err != nil {
		return IDResult{}, err
	}
	return decodeIDResult(sections, c.limits)
}

// IndexLookupDocuments returns matching document IDs and payloads in a single
// round trip. Returned ID and document slices borrow the client's response
// buffer and remain valid until the next round trip on this client.
func (c *Client) IndexLookupDocuments(ctx context.Context, ref CollectionRef, index string, value any, limits CursorLimits) (DocumentsResult, error) {
	return c.IndexLookupDocumentsWithOptions(ctx, ref, index, value, limits, ReadOptions{})
}

// IndexLookupDocumentsWithOptions returns matching document IDs and payloads in
// a single round trip with explicit read options.
func (c *Client) IndexLookupDocumentsWithOptions(ctx context.Context, ref CollectionRef, index string, value any, limits CursorLimits, opts ReadOptions) (DocumentsResult, error) {
	if c == nil {
		return DocumentsResult{}, io.ErrClosedPipe
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return DocumentsResult{}, ctx.Err()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	body, err := appendIndexLookupDocumentsRequestBody(c.requestBody[:0], ref, index, value, limits, opts)
	if err != nil {
		return DocumentsResult{}, err
	}
	_, response, err := c.roundTripLocked(ctx, iwire.FrameRequest, body, iwire.FrameResponse)
	c.requestBody = body[:0]
	if err != nil {
		return DocumentsResult{}, err
	}
	var sectionBuf [6]iwire.Section
	sections, err := iwire.DecodeSectionsInto(sectionBuf[:0], response, c.limits)
	if err != nil {
		return DocumentsResult{}, err
	}
	return decodeDocumentsResult(sections, c.limits)
}

// IndexRangeDocuments returns matching document IDs and payloads for an index
// range in a single round trip. Returned ID and document slices borrow the
// client's response buffer and remain valid until the next round trip on this
// client.
func (c *Client) IndexRangeDocuments(ctx context.Context, ref CollectionRef, index string, opts IndexRange) (DocumentsResult, error) {
	return c.IndexRangeDocumentsWithOptions(ctx, ref, index, opts, ReadOptions{})
}

// IndexRangeDocumentsWithOptions returns matching document IDs and payloads for
// an index range in a single round trip with explicit read options.
func (c *Client) IndexRangeDocumentsWithOptions(ctx context.Context, ref CollectionRef, index string, opts IndexRange, readOpts ReadOptions) (DocumentsResult, error) {
	if c == nil {
		return DocumentsResult{}, io.ErrClosedPipe
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return DocumentsResult{}, ctx.Err()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	body, err := appendIndexRangeDocumentsRequestBody(c.requestBody[:0], ref, index, opts, readOpts)
	if err != nil {
		return DocumentsResult{}, err
	}
	_, response, err := c.roundTripLocked(ctx, iwire.FrameRequest, body, iwire.FrameResponse)
	c.requestBody = body[:0]
	if err != nil {
		return DocumentsResult{}, err
	}
	var sectionBuf [6]iwire.Section
	sections, err := iwire.DecodeSectionsInto(sectionBuf[:0], response, c.limits)
	if err != nil {
		return DocumentsResult{}, err
	}
	return decodeDocumentsResult(sections, c.limits)
}

func appendScalarInto(dst []byte, value any) ([]byte, error) {
	switch v := value.(type) {
	case string:
		dst = binary.AppendUvarint(dst, 1)
		return appendString(dst, v), nil
	case bool:
		dst = binary.AppendUvarint(dst, 2)
		return appendBool(dst, v), nil
	case int:
		dst = binary.AppendUvarint(dst, 3)
		return binary.AppendVarint(dst, int64(v)), nil
	case int64:
		dst = binary.AppendUvarint(dst, 3)
		return binary.AppendVarint(dst, v), nil
	case float64:
		dst = binary.AppendUvarint(dst, 4)
		return binary.LittleEndian.AppendUint64(dst, math.Float64bits(v)), nil
	default:
		return nil, protocolError(iwire.ErrInvalidCommand, "unsupported scalar type %T", value)
	}
}

func appendIndexBoundInto(dst []byte, value any, inclusive, unbounded bool) ([]byte, error) {
	dst = appendBool(dst, unbounded)
	dst = appendBool(dst, inclusive)
	if unbounded {
		return dst, nil
	}
	return appendScalarInto(dst, value)
}

func appendCursorLimitsInto(dst []byte, limits CursorLimits) []byte {
	dst = binary.AppendUvarint(dst, uint64(max(0, limits.MaxItems)))
	return binary.AppendUvarint(dst, uint64(max(0, limits.MaxBytes)))
}

func appendCollectionRefSection(dst []byte, ref CollectionRef) ([]byte, error) {
	if ref.UseHandle {
		var refBuf [1 + binary.MaxVarintLen64]byte
		return appendRawSection(dst, iwire.SectionCollectionRef, appendCollectionHandleRefPayload(refBuf[:0], ref.Handle))
	}
	return appendCollectionNameRefSection(dst, ref.Name)
}

func appendIndexNameSection(dst []byte, index string) ([]byte, error) {
	payloadLen := uvarintLen(uint64(len(index))) + len(index)
	body, err := iwire.AppendSectionHeader(dst, iwire.SectionIndexName, 0, payloadLen)
	if err != nil {
		return nil, err
	}
	return appendString(body, index), nil
}

func appendIndexLookupDocumentsRequestBody(dst []byte, ref CollectionRef, index string, value any, limits CursorLimits, opts ReadOptions) ([]byte, error) {
	var scalarBuf [128]byte
	scalar, err := appendScalarInto(scalarBuf[:0], value)
	if err != nil {
		return nil, err
	}
	consistencySection, hasConsistency, err := consistencyPolicySectionFromOptions(opts)
	if err != nil {
		return nil, err
	}
	body, err := appendCommandHeaderSectionFlags(dst, iwire.CommandIndexLookup, iwire.CommandFlagIncludeDocuments)
	if err != nil {
		return nil, err
	}
	body, err = appendCollectionRefSection(body, ref)
	if err != nil {
		return nil, err
	}
	body, err = appendIndexNameSection(body, index)
	if err != nil {
		return nil, err
	}
	body, err = appendRawSection(body, iwire.SectionIndexValue, scalar)
	if err != nil {
		return nil, err
	}
	if limits.MaxItems > 0 || limits.MaxBytes > 0 {
		var limBuf [2 * binary.MaxVarintLen64]byte
		body, err = appendRawSection(body, iwire.SectionCursorLimits, appendCursorLimitsInto(limBuf[:0], limits))
		if err != nil {
			return nil, err
		}
	}
	if hasConsistency {
		body, err = iwire.AppendSection(body, consistencySection)
		if err != nil {
			return nil, err
		}
	}
	return body, nil
}

func appendIndexRangeDocumentsRequestBody(dst []byte, ref CollectionRef, index string, opts IndexRange, readOpts ReadOptions) ([]byte, error) {
	var (
		lowerBuf [128]byte
		upperBuf [128]byte
		lower    []byte
		upper    []byte
		err      error
	)
	if !opts.LowerUnbounded {
		lower, err = appendIndexBoundInto(lowerBuf[:0], opts.Lower.Value, opts.LowerInclusive, false)
		if err != nil {
			return nil, err
		}
	}
	if !opts.UpperUnbounded {
		upper, err = appendIndexBoundInto(upperBuf[:0], opts.Upper.Value, opts.UpperInclusive, false)
		if err != nil {
			return nil, err
		}
	}
	consistencySection, hasConsistency, err := consistencyPolicySectionFromOptions(readOpts)
	if err != nil {
		return nil, err
	}
	body, err := appendCommandHeaderSectionFlags(dst, iwire.CommandIndexRange, iwire.CommandFlagIncludeDocuments)
	if err != nil {
		return nil, err
	}
	body, err = appendCollectionRefSection(body, ref)
	if err != nil {
		return nil, err
	}
	body, err = appendIndexNameSection(body, index)
	if err != nil {
		return nil, err
	}
	if !opts.LowerUnbounded {
		body, err = appendRawSection(body, iwire.SectionIndexLowerBound, lower)
		if err != nil {
			return nil, err
		}
	}
	if !opts.UpperUnbounded {
		body, err = appendRawSection(body, iwire.SectionIndexUpperBound, upper)
		if err != nil {
			return nil, err
		}
	}
	if opts.Limit > 0 || opts.MaxBytes > 0 {
		var limBuf [2 * binary.MaxVarintLen64]byte
		body, err = appendRawSection(body, iwire.SectionCursorLimits, appendCursorLimitsInto(limBuf[:0], CursorLimits{
			MaxItems: opts.Limit,
			MaxBytes: opts.MaxBytes,
		}))
		if err != nil {
			return nil, err
		}
	}
	if hasConsistency {
		body, err = iwire.AppendSection(body, consistencySection)
		if err != nil {
			return nil, err
		}
	}
	return body, nil
}

// OpenScan starts a collection scan. Returned ID and document slices borrow the
// client's response buffer and remain valid until the next round trip.
func (c *Client) OpenScan(ctx context.Context, collection string, limits CursorLimits) (DocumentsResult, error) {
	return c.OpenScanWithOptions(ctx, collection, limits, ReadOptions{})
}

func (c *Client) OpenScanWithOptions(ctx context.Context, collection string, limits CursorLimits, opts ReadOptions) (DocumentsResult, error) {
	req := []iwire.Section{collectionNameRef(collection)}
	if limits.MaxItems > 0 || limits.MaxBytes > 0 {
		req = append(req, iwire.Section{ID: iwire.SectionCursorLimits, Bytes: encodeCursorLimits(limits)})
	}
	var err error
	req, err = appendReadOptionsChecked(req, opts)
	if err != nil {
		return DocumentsResult{}, err
	}
	sections, err := c.commandSections(ctx, iwire.CommandOpenScan, req...)
	if err != nil {
		return DocumentsResult{}, err
	}
	return decodeDocumentsResult(sections, c.limits)
}

// OpenScanFilter starts a filtered collection scan, returning up to resultLimit
// matching documents (0 means unbounded up to server MaxScanDocuments) paged by
// limits. Returned ID and document slices borrow the client's response buffer.
func (c *Client) OpenScanFilter(ctx context.Context, collection string, filter collections.DocumentFilter, resultLimit int, limits CursorLimits) (DocumentsResult, error) {
	return c.OpenScanFilterWithOptions(ctx, collection, filter, resultLimit, limits, ReadOptions{})
}

func (c *Client) OpenScanFilterWithOptions(ctx context.Context, collection string, filter collections.DocumentFilter, resultLimit int, limits CursorLimits, opts ReadOptions) (DocumentsResult, error) {
	if resultLimit < 0 {
		return DocumentsResult{}, protocolError(iwire.ErrInvalidCommand, "scan filter resultLimit must not be negative")
	}
	req := []iwire.Section{
		collectionNameRef(collection),
		{ID: iwire.SectionTier1Payload, Bytes: appendScanFilterReq(nil, filter, resultLimit)},
	}
	if limits.MaxItems > 0 || limits.MaxBytes > 0 {
		req = append(req, iwire.Section{ID: iwire.SectionCursorLimits, Bytes: encodeCursorLimits(limits)})
	}
	var err error
	req, err = appendReadOptionsChecked(req, opts)
	if err != nil {
		return DocumentsResult{}, err
	}
	sections, err := c.commandSections(ctx, iwire.CommandOpenScan, req...)
	if err != nil {
		return DocumentsResult{}, err
	}
	return decodeDocumentsResult(sections, c.limits)
}

// CursorNext fetches the next cursor batch. Returned ID and document slices
// borrow the client's response buffer and remain valid until the next round trip.
func (c *Client) CursorNext(ctx context.Context, cursorID uint64, limits CursorLimits) (DocumentsResult, error) {
	return c.CursorNextWithOptions(ctx, cursorID, limits, ReadOptions{})
}

func (c *Client) CursorNextWithOptions(ctx context.Context, cursorID uint64, limits CursorLimits, opts ReadOptions) (DocumentsResult, error) {
	req := []iwire.Section{
		{ID: iwire.SectionCursorRef, Bytes: encodeCursorRef(cursorID)},
		{ID: iwire.SectionCursorLimits, Bytes: encodeCursorLimits(limits)},
	}
	var err error
	req, err = appendReadOptionsChecked(req, opts)
	if err != nil {
		return DocumentsResult{}, err
	}
	sections, err := c.commandSectionsOnStream(ctx, cursorID, iwire.CommandCursorNext,
		req...,
	)
	if err != nil {
		return DocumentsResult{}, err
	}
	return decodeDocumentsResult(sections, c.limits)
}

func (c *Client) CursorClose(ctx context.Context, cursorID uint64) error {
	_, err := c.commandSectionsOnStream(ctx, cursorID, iwire.CommandCursorClose,
		iwire.Section{ID: iwire.SectionCursorRef, Bytes: encodeCursorRef(cursorID)},
	)
	return err
}

func appendReadOptionsChecked(req []iwire.Section, opts ReadOptions) ([]iwire.Section, error) {
	section, ok, err := consistencyPolicySectionFromOptions(opts)
	if err != nil || !ok {
		return req, err
	}
	return append(req, section), nil
}

func decodeIDResult(sections []iwire.Section, limits iwire.Limits) (IDResult, error) {
	var out IDResult
	rawIDs, ok, err := singletonSection(sections, iwire.SectionDocumentIDs)
	if err != nil {
		return out, err
	}
	if !ok {
		return out, protocolError(iwire.ErrMalformedFrame, "missing document_ids")
	}
	out.IDs, err = decodeByteVectorBorrowed(rawIDs, limits)
	if err != nil {
		return out, err
	}
	if raw, ok, err := singletonSection(sections, iwire.SectionTruncated); err != nil {
		return out, err
	} else if ok {
		out.Truncated, err = decodeBoolPayload(raw, "truncated")
		if err != nil {
			return out, err
		}
	}
	out.ReadMeta, err = decodeReadMetadataFromSections(sections)
	if err != nil {
		return out, err
	}
	return out, nil
}

func decodeIDsAndTruncated(sections []iwire.Section, limits iwire.Limits) ([][]byte, bool, error) {
	result, err := decodeIDResult(sections, limits)
	return result.IDs, result.Truncated, err
}

func decodeDocumentsResult(sections []iwire.Section, limits iwire.Limits) (DocumentsResult, error) {
	var out DocumentsResult
	rawIDs, ok, err := singletonSection(sections, iwire.SectionDocumentIDs)
	if err != nil {
		return out, err
	}
	if ok {
		out.IDs, err = decodeByteVectorBorrowed(rawIDs, limits)
		if err != nil {
			return out, err
		}
	}
	rawDocs, ok, err := singletonSection(sections, iwire.SectionDocuments)
	if err != nil {
		return out, err
	}
	if ok {
		out.Docs, err = decodeByteVectorBorrowed(rawDocs, limits)
		if err != nil {
			return out, err
		}
	}
	rawMeta, ok, err := singletonSection(sections, iwire.SectionCursorMeta)
	if err != nil {
		return out, err
	}
	if ok {
		out.Cursor, err = decodeCursorMeta(rawMeta)
		if err != nil {
			return out, err
		}
	}
	if raw, ok, err := singletonSection(sections, iwire.SectionTruncated); err != nil {
		return out, err
	} else if ok {
		out.Truncated, err = decodeBoolPayload(raw, "truncated")
		if err != nil {
			return out, err
		}
	}
	out.ReadMeta, err = decodeReadMetadataFromSections(sections)
	if err != nil {
		return out, err
	}
	if out.IDs != nil && out.Docs != nil && len(out.IDs) != len(out.Docs) {
		return out, protocolError(iwire.ErrMalformedFrame, "document_ids length %d does not match documents length %d", len(out.IDs), len(out.Docs))
	}
	return out, nil
}

func decodeBoolPayload(raw []byte, name string) (bool, error) {
	off := 0
	value, err := readBool(raw, &off)
	if err != nil {
		return false, err
	}
	if off != len(raw) {
		return false, protocolError(iwire.ErrMalformedFrame, "%s bool has %d trailing bytes", name, len(raw)-off)
	}
	return value, nil
}

func scalarFromIndexValueType(valueType collections.IndexValueType, value any) Scalar {
	return Scalar{Type: valueType, Value: value}
}
