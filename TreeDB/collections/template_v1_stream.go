package collections

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync"
	"unicode/utf16"
	"unicode/utf8"
)

const (
	templateV1StreamMaxPoolBufCap              = 256 << 10
	templateV1StreamMaxPoolEntriesCap          = 4096
	templateV1StreamMaxPoolRecsCap             = 1024
	templateV1StreamMaxCachedRecordRawLen      = 4096
	templateV1EncoderShapeCacheMaxEntries      = 4096
	templateV1EncoderShapeCacheMaxRecordRawLen = 4096
	templateV1EncoderShapeCacheMaxBytes        = 2 << 20
	templateV1JSONMaxDepth                     = 10000

	templateV1FNVOffset64 uint64 = 14695981039346656037
	templateV1FNVPrime64  uint64 = 1099511628211
)

type templateV1StreamFieldEntry struct {
	keyStart    int
	keyLen      int
	keyInBuf    bool
	valStart    int
	valEnd      int
	recStart    int
	recEnd      int
	order       int
	deferredErr error
}

type templateV1ShapeCacheEntry struct {
	fingerprint uint64
	record      templateV1Record
	fields      []string
	valid       bool
}

// templateV1StreamPoolShapeCache is a bounded 64-entry (32-set, 2-way) shape
// cache attached to pooled streaming encoders so repeated shapes skip
// buildTemplateV1Record and sha256.Sum256.
type templateV1StreamPoolShapeCache struct {
	sets [32][2]templateV1ShapeCacheEntry
	next [32]uint8
}

func (c *templateV1StreamPoolShapeCache) lookup(s *templateV1JSONStreamEncoder, raw []byte, entries []templateV1StreamFieldEntry, fp uint64) (templateV1Record, bool) {
	setIdx := fp & 31
	set := &c.sets[setIdx]
	if set[0].valid && set[0].fingerprint == fp && s.matchesFields(raw, entries, set[0].fields) {
		return set[0].record, true
	}
	if set[1].valid && set[1].fingerprint == fp && s.matchesFields(raw, entries, set[1].fields) {
		return set[1].record, true
	}
	return templateV1Record{}, false
}

func (c *templateV1StreamPoolShapeCache) insert(fp uint64, record templateV1Record, fields []string) {
	if len(record.raw) > templateV1StreamMaxCachedRecordRawLen {
		return
	}
	setIdx := fp & 31
	way := c.next[setIdx] & 1
	c.next[setIdx] = way ^ 1
	c.sets[setIdx][way] = templateV1ShapeCacheEntry{
		fingerprint: fp,
		record:      record,
		fields:      fields,
		valid:       true,
	}
}

// templateV1EncoderShapeCache caches shape fingerprint -> templateV1Record
// on a TemplateV1Encoder. Learned template IDs are never cached inside the
// shape cache and are always resolved from the calling encoder's ids map;
// owner tracks the owning encoder pointer so a copied TemplateV1Encoder
// detaches into its own cache.
type templateV1EncoderShapeCache struct {
	owner         *TemplateV1Encoder
	last          templateV1ShapeCacheEntry
	buckets       map[uint64][]templateV1ShapeCacheEntry
	count         int
	retainedBytes int
}

func (c *templateV1EncoderShapeCache) lookup(owner *TemplateV1Encoder, s *templateV1JSONStreamEncoder, raw []byte, entries []templateV1StreamFieldEntry, fp uint64) (templateV1Record, bool) {
	if c == nil || c.owner != owner {
		return templateV1Record{}, false
	}
	if c.last.valid && c.last.fingerprint == fp && s.matchesFields(raw, entries, c.last.fields) {
		return c.last.record, true
	}
	bucket := c.buckets[fp]
	for i := range bucket {
		if s.matchesFields(raw, entries, bucket[i].fields) {
			c.last = bucket[i]
			return bucket[i].record, true
		}
	}
	return templateV1Record{}, false
}

func (c *templateV1EncoderShapeCache) insert(fp uint64, record templateV1Record, fields []string) {
	if c == nil || len(record.raw) > templateV1EncoderShapeCacheMaxRecordRawLen {
		return
	}
	entryBytes := len(record.raw)*2 + len(fields)*16
	entry := templateV1ShapeCacheEntry{
		fingerprint: fp,
		record:      record,
		fields:      fields,
		valid:       true,
	}
	c.last = entry
	if c.count >= templateV1EncoderShapeCacheMaxEntries || c.retainedBytes+entryBytes > templateV1EncoderShapeCacheMaxBytes {
		c.buckets = nil
		c.count = 0
		c.retainedBytes = 0
	}
	if c.buckets == nil {
		c.buckets = make(map[uint64][]templateV1ShapeCacheEntry, 16)
	}
	c.buckets[fp] = append(c.buckets[fp], entry)
	c.count++
	c.retainedBytes += entryBytes
}

type templateV1JSONStreamEncoder struct {
	valBuf       []byte
	keyBuf       []byte
	tmpBuf       []byte
	fieldEntries []templateV1StreamFieldEntry
	objRecs      []templateV1Record
	uniqueRecs   []templateV1Record
	pendingErr   error
	shapeCache   templateV1StreamPoolShapeCache
}

var templateV1JSONStreamPool = sync.Pool{
	New: func() any {
		return &templateV1JSONStreamEncoder{
			valBuf:       make([]byte, 0, 1024),
			keyBuf:       make([]byte, 0, 256),
			tmpBuf:       make([]byte, 0, 512),
			fieldEntries: make([]templateV1StreamFieldEntry, 0, 32),
			objRecs:      make([]templateV1Record, 0, 8),
			uniqueRecs:   make([]templateV1Record, 0, 8),
		}
	},
}

func getTemplateV1JSONStreamEncoder() *templateV1JSONStreamEncoder {
	return templateV1JSONStreamPool.Get().(*templateV1JSONStreamEncoder)
}

func putTemplateV1JSONStreamEncoder(s *templateV1JSONStreamEncoder) {
	if s == nil {
		return
	}
	s.pendingErr = nil
	clear(s.fieldEntries)
	clear(s.objRecs)
	clear(s.uniqueRecs)
	if cap(s.valBuf) > templateV1StreamMaxPoolBufCap {
		s.valBuf = nil
	} else {
		s.valBuf = s.valBuf[:0]
	}
	if cap(s.keyBuf) > templateV1StreamMaxPoolBufCap {
		s.keyBuf = nil
	} else {
		s.keyBuf = s.keyBuf[:0]
	}
	if cap(s.tmpBuf) > templateV1StreamMaxPoolBufCap {
		s.tmpBuf = nil
	} else {
		s.tmpBuf = s.tmpBuf[:0]
	}
	if cap(s.fieldEntries) > templateV1StreamMaxPoolEntriesCap {
		s.fieldEntries = nil
	} else {
		s.fieldEntries = s.fieldEntries[:0]
	}
	if cap(s.objRecs) > templateV1StreamMaxPoolRecsCap {
		s.objRecs = nil
	} else {
		s.objRecs = s.objRecs[:0]
	}
	if cap(s.uniqueRecs) > templateV1StreamMaxPoolRecsCap {
		s.uniqueRecs = nil
	} else {
		s.uniqueRecs = s.uniqueRecs[:0]
	}
	templateV1JSONStreamPool.Put(s)
}

func (s *templateV1JSONStreamEncoder) resetScratch() {
	s.valBuf = s.valBuf[:0]
	s.keyBuf = s.keyBuf[:0]
	s.tmpBuf = s.tmpBuf[:0]
	clear(s.fieldEntries)
	s.fieldEntries = s.fieldEntries[:0]
	clear(s.objRecs)
	s.objRecs = s.objRecs[:0]
	clear(s.uniqueRecs)
	s.uniqueRecs = s.uniqueRecs[:0]
	s.pendingErr = nil
}

func (s *templateV1JSONStreamEncoder) truncateObjRecs(newLen int) {
	if newLen < len(s.objRecs) {
		clear(s.objRecs[newLen:])
		s.objRecs = s.objRecs[:newLen]
	}
}

func (s *templateV1JSONStreamEncoder) entryKeyBytes(raw []byte, e templateV1StreamFieldEntry) []byte {
	if e.keyInBuf {
		return s.keyBuf[e.keyStart : e.keyStart+e.keyLen]
	}
	return raw[e.keyStart : e.keyStart+e.keyLen]
}

func (s *templateV1JSONStreamEncoder) matchesFields(raw []byte, entries []templateV1StreamFieldEntry, fields []string) bool {
	if len(entries) != len(fields) {
		return false
	}
	for i, entry := range entries {
		if string(s.entryKeyBytes(raw, entry)) != fields[i] {
			return false
		}
	}
	return true
}

func (s *templateV1JSONStreamEncoder) encodeDocument(raw []byte, enc *TemplateV1Encoder) ([]byte, error) {
	if enc != nil && len(enc.ids) > 0 {
		out, ok, err := s.encodeDocumentDirectStored(raw, enc)
		if err != nil {
			return nil, err
		}
		if ok {
			return out, nil
		}
	}
	return s.encodeDocumentHashMode(raw, enc)
}

func (s *templateV1JSONStreamEncoder) encodeDocumentDirectStored(raw []byte, enc *TemplateV1Encoder) ([]byte, bool, error) {
	s.resetScratch()
	pos := skipJSONWhitespace(raw, 0)
	if pos >= len(raw) {
		return nil, false, errors.New("collections: template-v1 JSON input: EOF")
	}
	if raw[pos] != '{' {
		if err := s.validateNonObjectTopLevel(raw, pos); err != nil {
			return nil, false, err
		}
		return nil, false, errors.New("collections: template-v1 JSON input must be an object")
	}

	nextPos, rootRec, rootID, ok, err := s.parseRootObject(raw, pos, enc, true)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		return nil, false, nil
	}
	nextPos = skipJSONWhitespace(raw, nextPos)
	if nextPos != len(raw) {
		return nil, false, errors.New("collections: template-v1 JSON input: trailing JSON value")
	}

	entries := s.fieldEntries
	valuesLen := 0
	for _, entry := range entries {
		valuesLen += entry.valEnd - entry.valStart
	}
	_ = rootRec
	if len(entries) >= td1sSlottedMinFields {
		meta, wide, tableLen := td1sMeta(len(entries), valuesLen)
		out := make([]byte, 0, len(templateV1StoredMagic)+1+2*binary.MaxVarintLen64+tableLen+valuesLen)
		out = append(out, templateV1StoredMagic...)
		out = append(out, td1sSlottedRootSentinel)
		out = appendTemplateV1Uvarint(out, rootID)
		out = appendTemplateV1Uvarint(out, meta)
		cur := entries[0].valEnd - entries[0].valStart
		if !wide {
			var buf [2]byte
			for i := 1; i < len(entries); i++ {
				binary.LittleEndian.PutUint16(buf[:], uint16(cur))
				out = append(out, buf[:]...)
				cur += entries[i].valEnd - entries[i].valStart
			}
		} else {
			var buf [4]byte
			for i := 1; i < len(entries); i++ {
				binary.LittleEndian.PutUint32(buf[:], uint32(cur))
				out = append(out, buf[:]...)
				cur += entries[i].valEnd - entries[i].valStart
			}
		}
		for _, entry := range entries {
			out = append(out, s.valBuf[entry.valStart:entry.valEnd]...)
		}
		return out, true, nil
	}
	out := make([]byte, 0, len(templateV1StoredMagic)+binary.MaxVarintLen64+valuesLen)
	out = append(out, templateV1StoredMagic...)
	out = appendTemplateV1Uvarint(out, rootID)
	for _, entry := range entries {
		out = append(out, s.valBuf[entry.valStart:entry.valEnd]...)
	}
	return out, true, nil
}

func (s *templateV1JSONStreamEncoder) encodeDocumentHashMode(raw []byte, enc *TemplateV1Encoder) ([]byte, error) {
	s.resetScratch()
	pos := skipJSONWhitespace(raw, 0)
	if pos >= len(raw) {
		return nil, errors.New("collections: template-v1 JSON input: EOF")
	}
	if raw[pos] != '{' {
		if err := s.validateNonObjectTopLevel(raw, pos); err != nil {
			return nil, err
		}
		return nil, errors.New("collections: template-v1 JSON input must be an object")
	}

	nextPos, rootRec, _, _, err := s.parseRootObject(raw, pos, enc, false)
	if err != nil {
		return nil, err
	}
	nextPos = skipJSONWhitespace(raw, nextPos)
	if nextPos != len(raw) {
		return nil, errors.New("collections: template-v1 JSON input: trailing JSON value")
	}

	// Deduplicate surviving records (preserving rootRec first).
	unique := s.uniqueRecs[:0]
	unique = append(unique, rootRec)
	for _, rec := range s.objRecs {
		dup := false
		for i := range unique {
			if unique[i].hash == rec.hash {
				dup = true
				break
			}
		}
		if !dup {
			unique = append(unique, rec)
		}
	}
	s.uniqueRecs = unique

	entries := s.fieldEntries
	valuesLen := 0
	for _, entry := range entries {
		valuesLen += entry.valEnd - entry.valStart
	}

	// Rare edge case: a duplicate key overwrote an unseen nested object so all
	// surviving records actually have known IDs in enc.ids. Match EncodeDocument
	// by emitting TD1D.
	if enc != nil && len(enc.ids) > 0 {
		allKnown := true
		for i := range unique {
			if enc.ids[unique[i].hash] == 0 {
				allKnown = false
				break
			}
		}
		if allKnown {
			var state templateV1BuildState
			for i := range unique {
				state.addRecord(unique[i])
			}
			root := make([]byte, 0, len(templateV1InsertDocumentMagic)+32+valuesLen)
			root = append(root, templateV1InsertDocumentMagic...)
			root = append(root, rootRec.hash[:]...)
			for _, entry := range entries {
				root = append(root, s.valBuf[entry.valStart:entry.valEnd]...)
			}
			stored, ok, convErr := enc.encodeStoredDocumentWithLearnedTemplates(root, &state)
			if convErr != nil {
				return nil, convErr
			}
			if ok {
				return stored, nil
			}
		}
	}

	// Filter records through enc.includeTemplateV1Record (only after full parse
	// succeeds so errors never mutate enc.emitted).
	included := unique
	if enc != nil {
		filtered := unique[:0]
		for _, rec := range unique {
			if enc.includeTemplateV1Record(rec) {
				filtered = append(filtered, rec)
			}
		}
		included = filtered
	}
	if len(included) > 1 {
		sortTemplateV1Records(included)
	}

	rootLen := len(templateV1InsertDocumentMagic) + 32 + valuesLen
	totalLen := rootLen
	if len(included) > 0 {
		totalLen += len(templateV1InputMagic) + binary.MaxVarintLen64
		for _, rec := range included {
			totalLen += 32 + binary.MaxVarintLen64 + len(rec.raw)
		}
	}

	out := make([]byte, 0, totalLen)
	if len(included) > 0 {
		out = append(out, templateV1InputMagic...)
		out = appendTemplateV1Uvarint(out, uint64(len(included)))
		for _, rec := range included {
			out = append(out, rec.hash[:]...)
			out = appendTemplateV1Uvarint(out, uint64(len(rec.raw)))
			out = append(out, rec.raw...)
		}
	}
	out = append(out, templateV1InsertDocumentMagic...)
	out = append(out, rootRec.hash[:]...)
	for _, entry := range entries {
		out = append(out, s.valBuf[entry.valStart:entry.valEnd]...)
	}
	return out, nil
}

// validateNonObjectTopLevel returns a syntax error if raw[pos:] is malformed
// JSON, or nil if it is a valid non-object JSON value (so the caller returns
// the "must be an object" error).
func (s *templateV1JSONStreamEncoder) validateNonObjectTopLevel(raw []byte, pos int) error {
	nextPos, _, err := s.parseValue(raw, pos, 0, nil, false)
	if err != nil {
		return err
	}
	nextPos = skipJSONWhitespace(raw, nextPos)
	if nextPos != len(raw) {
		return errors.New("collections: template-v1 JSON input: trailing JSON value")
	}
	return nil
}

func (s *templateV1JSONStreamEncoder) parseRootObject(raw []byte, pos int, enc *TemplateV1Encoder, storedMode bool) (int, templateV1Record, uint64, bool, error) {
	pos++ // consume '{'
	pos = skipJSONWhitespace(raw, pos)
	if pos >= len(raw) {
		return 0, templateV1Record{}, 0, false, errors.New("collections: template-v1 JSON input: unexpected EOF in object")
	}

	if raw[pos] == '}' {
		rec, id, ok, err := s.resolveObjectShape(raw, nil, enc, storedMode)
		if err != nil || !ok {
			return 0, templateV1Record{}, 0, ok, err
		}
		return pos + 1, rec, id, true, nil
	}

	alreadySorted := true
	order := 0
	for {
		if raw[pos] != '"' {
			return 0, templateV1Record{}, 0, false, errors.New("collections: template-v1 JSON input: expected string object key")
		}
		keyStart, keyLen, keyInBuf, nextPos, err := s.parseObjectKey(raw, pos)
		if err != nil {
			return 0, templateV1Record{}, 0, false, err
		}
		pos = skipJSONWhitespace(raw, nextPos)
		if pos >= len(raw) || raw[pos] != ':' {
			return 0, templateV1Record{}, 0, false, errors.New("collections: template-v1 JSON input: expected ':' after object key")
		}
		pos = skipJSONWhitespace(raw, pos+1)
		if pos >= len(raw) {
			return 0, templateV1Record{}, 0, false, errors.New("collections: template-v1 JSON input: unexpected EOF after ':'")
		}

		valStart := len(s.valBuf)
		recStart := len(s.objRecs)
		s.pendingErr = nil
		nextPos, ok, err := s.parseValue(raw, pos, 1, enc, storedMode)
		if err != nil {
			s.pendingErr = nil
			return 0, templateV1Record{}, 0, false, err
		}
		if !ok {
			s.pendingErr = nil
			return 0, templateV1Record{}, 0, false, nil
		}
		deferredErr := s.pendingErr
		s.pendingErr = nil
		valEnd := len(s.valBuf)
		recEnd := len(s.objRecs)

		entry := templateV1StreamFieldEntry{
			keyStart:    keyStart,
			keyLen:      keyLen,
			keyInBuf:    keyInBuf,
			valStart:    valStart,
			valEnd:      valEnd,
			recStart:    recStart,
			recEnd:      recEnd,
			order:       order,
			deferredErr: deferredErr,
		}
		if order > 0 && alreadySorted {
			prev := s.fieldEntries[len(s.fieldEntries)-1]
			if bytes.Compare(s.entryKeyBytes(raw, prev), s.entryKeyBytes(raw, entry)) >= 0 {
				alreadySorted = false
			}
		}
		s.fieldEntries = append(s.fieldEntries, entry)
		order++

		pos = skipJSONWhitespace(raw, nextPos)
		if pos >= len(raw) {
			return 0, templateV1Record{}, 0, false, errors.New("collections: template-v1 JSON input: unexpected EOF in object")
		}
		if raw[pos] == ',' {
			pos = skipJSONWhitespace(raw, pos+1)
			if pos >= len(raw) {
				return 0, templateV1Record{}, 0, false, errors.New("collections: template-v1 JSON input: unexpected EOF after ','")
			}
			continue
		}
		if raw[pos] == '}' {
			pos++
			break
		}
		return 0, templateV1Record{}, 0, false, errors.New("collections: template-v1 JSON input: expected ',' or '}' in object")
	}

	if !alreadySorted {
		s.fieldEntries = s.sortAndDedupeEntries(raw, s.fieldEntries, 0, storedMode)
	}
	for _, entry := range s.fieldEntries {
		if entry.deferredErr != nil {
			return 0, templateV1Record{}, 0, false, entry.deferredErr
		}
	}

	rec, id, ok, err := s.resolveObjectShape(raw, s.fieldEntries, enc, storedMode)
	if err != nil || !ok {
		return 0, templateV1Record{}, 0, ok, err
	}
	return pos, rec, id, true, nil
}

var templateV1ZeroHashHeader [1 + 32]byte

func (s *templateV1JSONStreamEncoder) parseNestedObject(raw []byte, pos int, depth int, enc *TemplateV1Encoder, storedMode bool) (int, bool, error) {
	if depth >= templateV1JSONMaxDepth {
		return 0, false, errors.New("collections: template-v1 JSON input: exceeded max depth")
	}
	pos++ // consume '{'
	pos = skipJSONWhitespace(raw, pos)
	if pos >= len(raw) {
		return 0, false, errors.New("collections: template-v1 JSON input: unexpected EOF in object")
	}

	if raw[pos] == '}' {
		rec, id, ok, err := s.resolveObjectShape(raw, nil, enc, storedMode)
		if err != nil || !ok {
			return 0, ok, err
		}
		s.valBuf = append(s.valBuf, templateV1KindObject)
		if storedMode {
			s.valBuf = appendTemplateV1Uvarint(s.valBuf, id)
		} else {
			s.valBuf = append(s.valBuf, rec.hash[:]...)
			s.objRecs = append(s.objRecs, rec)
		}
		return pos + 1, true, nil
	}

	entryBase := len(s.fieldEntries)
	keyBufBase := len(s.keyBuf)
	valBufBase := len(s.valBuf)
	recBase := len(s.objRecs)
	savedParentErr := s.pendingErr

	// Reserve the object header slot upfront so single-field and already-sorted
	// nested objects write their header in place with zero payload recopying
	// (avoiding O(depth * payload) copies on deeply nested objects).
	reservedHeaderLen := 1 + 32
	if storedMode {
		reservedHeaderLen = 2
		s.valBuf = append(s.valBuf, templateV1KindObject, 0)
	} else {
		s.valBuf = append(s.valBuf, templateV1ZeroHashHeader[:]...)
	}

	alreadySorted := true
	order := 0
	for {
		if raw[pos] != '"' {
			s.pendingErr = savedParentErr
			return 0, false, errors.New("collections: template-v1 JSON input: expected string object key")
		}
		keyStart, keyLen, keyInBuf, nextPos, err := s.parseObjectKey(raw, pos)
		if err != nil {
			s.pendingErr = savedParentErr
			return 0, false, err
		}
		pos = skipJSONWhitespace(raw, nextPos)
		if pos >= len(raw) || raw[pos] != ':' {
			s.pendingErr = savedParentErr
			return 0, false, errors.New("collections: template-v1 JSON input: expected ':' after object key")
		}
		pos = skipJSONWhitespace(raw, pos+1)
		if pos >= len(raw) {
			s.pendingErr = savedParentErr
			return 0, false, errors.New("collections: template-v1 JSON input: unexpected EOF after ':'")
		}

		valStart := len(s.valBuf)
		recStart := len(s.objRecs)
		s.pendingErr = nil
		nextPos, ok, err := s.parseValue(raw, pos, depth+1, enc, storedMode)
		if err != nil {
			s.pendingErr = savedParentErr
			return 0, false, err
		}
		if !ok {
			s.pendingErr = savedParentErr
			return 0, false, nil
		}
		deferredErr := s.pendingErr
		s.pendingErr = nil
		valEnd := len(s.valBuf)
		recEnd := len(s.objRecs)

		entry := templateV1StreamFieldEntry{
			keyStart:    keyStart,
			keyLen:      keyLen,
			keyInBuf:    keyInBuf,
			valStart:    valStart,
			valEnd:      valEnd,
			recStart:    recStart,
			recEnd:      recEnd,
			order:       order,
			deferredErr: deferredErr,
		}
		if order > 0 && alreadySorted {
			prev := s.fieldEntries[len(s.fieldEntries)-1]
			if bytes.Compare(s.entryKeyBytes(raw, prev), s.entryKeyBytes(raw, entry)) >= 0 {
				alreadySorted = false
			}
		}
		s.fieldEntries = append(s.fieldEntries, entry)
		order++

		pos = skipJSONWhitespace(raw, nextPos)
		if pos >= len(raw) {
			return 0, false, errors.New("collections: template-v1 JSON input: unexpected EOF in object")
		}
		if raw[pos] == ',' {
			pos = skipJSONWhitespace(raw, pos+1)
			if pos >= len(raw) {
				return 0, false, errors.New("collections: template-v1 JSON input: unexpected EOF after ','")
			}
			continue
		}
		if raw[pos] == '}' {
			pos++
			break
		}
		return 0, false, errors.New("collections: template-v1 JSON input: expected ',' or '}' in object")
	}

	entries := s.fieldEntries[entryBase:]
	if !alreadySorted {
		entries = s.sortAndDedupeEntries(raw, entries, recBase, storedMode)
	}

	var nestedErr error
	for _, entry := range entries {
		if entry.deferredErr != nil {
			nestedErr = entry.deferredErr
			break
		}
	}

	var rec templateV1Record
	var id uint64
	if nestedErr == nil {
		var ok bool
		var err error
		rec, id, ok, err = s.resolveObjectShape(raw, entries, enc, storedMode)
		if err != nil {
			// Defer template-v1 field-name validation errors on nested objects
			// until enclosing duplicate-key winners are resolved.
			nestedErr = err
		} else if !ok {
			s.pendingErr = savedParentErr
			return 0, false, nil
		}
	}
	if nestedErr != nil {
		s.valBuf = s.valBuf[:valBufBase]
		clear(s.fieldEntries[entryBase:])
		s.fieldEntries = s.fieldEntries[:entryBase]
		s.keyBuf = s.keyBuf[:keyBufBase]
		s.truncateObjRecs(recBase)
		if savedParentErr != nil {
			s.pendingErr = savedParentErr
		} else {
			s.pendingErr = nestedErr
		}
		return pos, true, nil
	}
	s.pendingErr = savedParentErr

	if len(entries) >= td1sSlottedMinFields {
		valuesLen := 0
		for _, entry := range entries {
			valuesLen += entry.valEnd - entry.valStart
		}
		meta, wide, _ := td1sMeta(len(entries), valuesLen)
		s.tmpBuf = s.tmpBuf[:0]
		s.tmpBuf = append(s.tmpBuf, templateV1KindSlottedObject)
		if storedMode {
			s.tmpBuf = appendTemplateV1Uvarint(s.tmpBuf, id)
		} else {
			s.tmpBuf = append(s.tmpBuf, rec.hash[:]...)
			s.objRecs = append(s.objRecs, rec)
		}
		s.tmpBuf = appendTemplateV1Uvarint(s.tmpBuf, meta)
		cur := entries[0].valEnd - entries[0].valStart
		if !wide {
			var buf [2]byte
			for i := 1; i < len(entries); i++ {
				binary.LittleEndian.PutUint16(buf[:], uint16(cur))
				s.tmpBuf = append(s.tmpBuf, buf[:]...)
				cur += entries[i].valEnd - entries[i].valStart
			}
		} else {
			var buf [4]byte
			for i := 1; i < len(entries); i++ {
				binary.LittleEndian.PutUint32(buf[:], uint32(cur))
				s.tmpBuf = append(s.tmpBuf, buf[:]...)
				cur += entries[i].valEnd - entries[i].valStart
			}
		}
		for _, entry := range entries {
			s.tmpBuf = append(s.tmpBuf, s.valBuf[entry.valStart:entry.valEnd]...)
		}
		s.valBuf = append(s.valBuf[:valBufBase], s.tmpBuf...)
	} else if alreadySorted {
		// Fast in-place header patch: child values are already contiguous and in
		// sorted field order starting at valBufBase + reservedHeaderLen.
		s.valBuf[valBufBase] = templateV1KindObject
		if storedMode {
			if id < 0x80 {
				s.valBuf[valBufBase+1] = byte(id)
			} else {
				var varintBuf [binary.MaxVarintLen64]byte
				n := binary.PutUvarint(varintBuf[:], id)
				extra := n - (reservedHeaderLen - 1)
				oldLen := len(s.valBuf)
				s.valBuf = append(s.valBuf, varintBuf[:extra]...)
				copy(s.valBuf[valBufBase+1+n:], s.valBuf[valBufBase+reservedHeaderLen:oldLen])
				copy(s.valBuf[valBufBase+1:valBufBase+1+n], varintBuf[:n])
			}
		} else {
			copy(s.valBuf[valBufBase+1:valBufBase+1+32], rec.hash[:])
			s.objRecs = append(s.objRecs, rec)
		}
	} else {
		// Reordered or deduplicated object: assemble into tmpBuf, then copy back.
		s.tmpBuf = s.tmpBuf[:0]
		s.tmpBuf = append(s.tmpBuf, templateV1KindObject)
		if storedMode {
			s.tmpBuf = appendTemplateV1Uvarint(s.tmpBuf, id)
		} else {
			s.tmpBuf = append(s.tmpBuf, rec.hash[:]...)
			s.objRecs = append(s.objRecs, rec)
		}
		for _, entry := range entries {
			s.tmpBuf = append(s.tmpBuf, s.valBuf[entry.valStart:entry.valEnd]...)
		}
		s.valBuf = append(s.valBuf[:valBufBase], s.tmpBuf...)
	}
	clear(s.fieldEntries[entryBase:])
	s.fieldEntries = s.fieldEntries[:entryBase]
	s.keyBuf = s.keyBuf[:keyBufBase]
	return pos, true, nil
}

func (s *templateV1JSONStreamEncoder) sortAndDedupeEntries(raw []byte, entries []templateV1StreamFieldEntry, recBase int, storedMode bool) []templateV1StreamFieldEntry {
	n := len(entries)
	if n <= 32 {
		// Inline insertion sort avoids closure overhead on typical JSON objects.
		for i := 1; i < n; i++ {
			cur := entries[i]
			curKey := s.entryKeyBytes(raw, cur)
			j := i - 1
			for j >= 0 {
				cmp := bytes.Compare(s.entryKeyBytes(raw, entries[j]), curKey)
				if cmp < 0 || (cmp == 0 && entries[j].order < cur.order) {
					break
				}
				entries[j+1] = entries[j]
				j--
			}
			entries[j+1] = cur
		}
	} else {
		slices.SortFunc(entries, func(a, b templateV1StreamFieldEntry) int {
			if cmp := bytes.Compare(s.entryKeyBytes(raw, a), s.entryKeyBytes(raw, b)); cmp != 0 {
				return cmp
			}
			if a.order < b.order {
				return -1
			}
			if a.order > b.order {
				return 1
			}
			return 0
		})
	}

	// Last-key-wins deduplication (since equal keys are ordered ascending by appearance order).
	w := 0
	hasOverwrittenRecs := false
	for i := 0; i < n; i++ {
		if i+1 < n && bytes.Equal(s.entryKeyBytes(raw, entries[i]), s.entryKeyBytes(raw, entries[i+1])) {
			if entries[i].recEnd > entries[i].recStart {
				hasOverwrittenRecs = true
			}
			continue
		}
		entries[w] = entries[i]
		w++
	}
	entries = entries[:w]

	// If any overwritten duplicate key contained nested objects in hash mode,
	// compact s.objRecs[recBase:] so overwritten objects' templates are dropped.
	if hasOverwrittenRecs && !storedMode {
		// Copy surviving records into a temporary slice and write back to recBase.
		// Overwritten nested objects are rare, so a small allocation here is fine.
		oldLen := len(s.objRecs)
		surviving := make([]templateV1Record, 0, oldLen-recBase)
		for _, entry := range entries {
			if entry.recEnd > entry.recStart {
				surviving = append(surviving, s.objRecs[entry.recStart:entry.recEnd]...)
			}
		}
		s.objRecs = append(s.objRecs[:recBase], surviving...)
		if len(s.objRecs) < oldLen {
			clear(s.objRecs[len(s.objRecs):oldLen])
		}
	}

	return entries
}

func (s *templateV1JSONStreamEncoder) resolveObjectShape(raw []byte, entries []templateV1StreamFieldEntry, enc *TemplateV1Encoder, storedMode bool) (templateV1Record, uint64, bool, error) {
	fp := templateV1FNVOffset64
	for _, entry := range entries {
		kb := s.entryKeyBytes(raw, entry)
		if len(kb) == 0 {
			return templateV1Record{}, 0, false, errors.New("collections: template-v1 field name cannot be empty")
		}
		for i := 0; i < len(kb); i++ {
			b := kb[i]
			if b == 0 {
				return templateV1Record{}, 0, false, fmt.Errorf("collections: template-v1 field %q contains NUL byte", string(kb))
			}
			fp ^= uint64(b)
			fp *= templateV1FNVPrime64
		}
		fp *= templateV1FNVPrime64
	}

	if enc != nil {
		if rec, hit := enc.shapeCache.lookup(enc, s, raw, entries, fp); hit {
			var id uint64
			if len(enc.ids) > 0 {
				id = enc.ids[rec.hash]
			}
			if storedMode && id == 0 {
				return templateV1Record{}, 0, false, nil
			}
			return rec, id, true, nil
		}
	} else {
		if rec, hit := s.shapeCache.lookup(s, raw, entries, fp); hit {
			return rec, 0, true, nil
		}
	}

	fields := make([]string, len(entries))
	for i, entry := range entries {
		fields[i] = string(s.entryKeyBytes(raw, entry))
	}
	rec, err := buildTemplateV1Record(fields)
	if err != nil {
		return templateV1Record{}, 0, false, err
	}

	var id uint64
	if enc != nil {
		if len(enc.ids) > 0 {
			id = enc.ids[rec.hash]
		}
		if enc.shapeCache == nil || enc.shapeCache.owner != enc {
			enc.shapeCache = &templateV1EncoderShapeCache{owner: enc}
		}
		enc.shapeCache.insert(fp, rec, fields)
		if storedMode && id == 0 {
			return templateV1Record{}, 0, false, nil
		}
		return rec, id, true, nil
	}

	s.shapeCache.insert(fp, rec, fields)
	return rec, 0, true, nil
}

func (s *templateV1JSONStreamEncoder) parseValue(raw []byte, pos int, depth int, enc *TemplateV1Encoder, storedMode bool) (int, bool, error) {
	if pos >= len(raw) {
		return 0, false, errors.New("collections: template-v1 JSON input: unexpected EOF")
	}
	switch raw[pos] {
	case '"':
		nextPos, err := s.parseStringValue(raw, pos)
		if err != nil {
			return 0, false, err
		}
		return nextPos, true, nil
	case '{':
		return s.parseNestedObject(raw, pos, depth, enc, storedMode)
	case '[':
		return s.parseArray(raw, pos, depth, enc, storedMode)
	case 't':
		if pos+4 <= len(raw) && raw[pos+1] == 'r' && raw[pos+2] == 'u' && raw[pos+3] == 'e' {
			s.valBuf = append(s.valBuf, templateV1KindTrue)
			return pos + 4, true, nil
		}
		return 0, false, errors.New("collections: template-v1 JSON input: invalid literal")
	case 'f':
		if pos+5 <= len(raw) && raw[pos+1] == 'a' && raw[pos+2] == 'l' && raw[pos+3] == 's' && raw[pos+4] == 'e' {
			s.valBuf = append(s.valBuf, templateV1KindFalse)
			return pos + 5, true, nil
		}
		return 0, false, errors.New("collections: template-v1 JSON input: invalid literal")
	case 'n':
		if pos+4 <= len(raw) && raw[pos+1] == 'u' && raw[pos+2] == 'l' && raw[pos+3] == 'l' {
			s.valBuf = append(s.valBuf, templateV1KindNull)
			return pos + 4, true, nil
		}
		return 0, false, errors.New("collections: template-v1 JSON input: invalid literal")
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		nextPos, err := s.parseNumberValue(raw, pos)
		if err != nil {
			return 0, false, err
		}
		return nextPos, true, nil
	default:
		return 0, false, fmt.Errorf("collections: template-v1 JSON input: invalid character %q", raw[pos])
	}
}

func (s *templateV1JSONStreamEncoder) parseArray(raw []byte, pos int, depth int, enc *TemplateV1Encoder, storedMode bool) (int, bool, error) {
	if depth >= templateV1JSONMaxDepth {
		return 0, false, errors.New("collections: template-v1 JSON input: exceeded max depth")
	}
	pos++ // consume '['
	pos = skipJSONWhitespace(raw, pos)
	if pos >= len(raw) {
		return 0, false, errors.New("collections: template-v1 JSON input: unexpected EOF in array")
	}
	if raw[pos] == ']' {
		s.valBuf = append(s.valBuf, templateV1KindArray, 0)
		return pos + 1, true, nil
	}

	headerPos := len(s.valBuf)
	s.valBuf = append(s.valBuf, templateV1KindArray, 0) // 1-byte placeholder for uvarint count
	var count uint64
	for {
		nextPos, ok, err := s.parseValue(raw, pos, depth+1, enc, storedMode)
		if err != nil {
			return 0, false, err
		}
		if !ok {
			return 0, false, nil
		}
		count++
		if count > templateV1MaxArrayElements {
			return 0, false, fmt.Errorf("collections: template-v1 array length exceeds maximum %d", templateV1MaxArrayElements)
		}
		pos = skipJSONWhitespace(raw, nextPos)
		if pos >= len(raw) {
			return 0, false, errors.New("collections: template-v1 JSON input: unexpected EOF in array")
		}
		if raw[pos] == ',' {
			pos = skipJSONWhitespace(raw, pos+1)
			if pos >= len(raw) {
				return 0, false, errors.New("collections: template-v1 JSON input: unexpected EOF after ',' in array")
			}
			continue
		}
		if raw[pos] == ']' {
			pos++
			break
		}
		return 0, false, errors.New("collections: template-v1 JSON input: expected ',' or ']' in array")
	}

	if count < 0x80 {
		s.valBuf[headerPos+1] = byte(count)
	} else {
		var varintBuf [binary.MaxVarintLen64]byte
		n := binary.PutUvarint(varintBuf[:], count)
		extra := n - 1
		oldLen := len(s.valBuf)
		s.valBuf = append(s.valBuf, varintBuf[:extra]...)
		copy(s.valBuf[headerPos+1+n:], s.valBuf[headerPos+2:oldLen])
		copy(s.valBuf[headerPos+1:headerPos+1+n], varintBuf[:n])
	}
	return pos, true, nil
}

func (s *templateV1JSONStreamEncoder) parseNumberValue(raw []byte, pos int) (int, error) {
	start := pos
	if raw[pos] == '-' {
		pos++
	}
	if pos >= len(raw) {
		return 0, errors.New("collections: template-v1 JSON input: invalid number")
	}
	switch {
	case raw[pos] == '0':
		pos++
		if pos < len(raw) && raw[pos] >= '0' && raw[pos] <= '9' {
			return 0, errors.New("collections: template-v1 JSON input: invalid leading zero in number")
		}
	case raw[pos] >= '1' && raw[pos] <= '9':
		pos++
		for pos < len(raw) && raw[pos] >= '0' && raw[pos] <= '9' {
			pos++
		}
	default:
		return 0, errors.New("collections: template-v1 JSON input: invalid number")
	}
	if pos < len(raw) && raw[pos] == '.' {
		pos++
		if pos >= len(raw) || raw[pos] < '0' || raw[pos] > '9' {
			return 0, errors.New("collections: template-v1 JSON input: invalid fraction in number")
		}
		for pos < len(raw) && raw[pos] >= '0' && raw[pos] <= '9' {
			pos++
		}
	}
	if pos < len(raw) && (raw[pos] == 'e' || raw[pos] == 'E') {
		pos++
		if pos < len(raw) && (raw[pos] == '+' || raw[pos] == '-') {
			pos++
		}
		if pos >= len(raw) || raw[pos] < '0' || raw[pos] > '9' {
			return 0, errors.New("collections: template-v1 JSON input: invalid exponent in number")
		}
		for pos < len(raw) && raw[pos] >= '0' && raw[pos] <= '9' {
			pos++
		}
	}

	numBytes := raw[start:pos]
	s.valBuf = append(s.valBuf, templateV1KindJSONNumber)
	s.valBuf = appendTemplateV1Uvarint(s.valBuf, uint64(len(numBytes)))
	s.valBuf = append(s.valBuf, numBytes...)
	return pos, nil
}

func (s *templateV1JSONStreamEncoder) parseObjectKey(raw []byte, pos int) (keyStart int, keyLen int, keyInBuf bool, nextPos int, err error) {
	pos++ // consume opening '"'
	start := pos
	for pos < len(raw) {
		c := raw[pos]
		if c == '"' {
			return start, pos - start, false, pos + 1, nil
		}
		if c == '\\' || c < 0x20 || c >= utf8.RuneSelf {
			break
		}
		pos++
	}
	if pos >= len(raw) {
		return 0, 0, false, 0, errors.New("collections: template-v1 JSON input: unterminated string")
	}
	if raw[pos] < 0x20 {
		return 0, 0, false, 0, errors.New("collections: template-v1 JSON input: invalid control character in string")
	}

	// Slow path: non-ASCII UTF-8 or escape sequence.
	bufStart := len(s.keyBuf)
	buf := append(s.keyBuf, raw[start:pos]...)
	var unescErr error
	buf, nextPos, unescErr = unescapeJSONStringTail(buf, raw, pos)
	if unescErr != nil {
		s.keyBuf = buf[:bufStart]
		return 0, 0, false, 0, unescErr
	}
	s.keyBuf = buf
	return bufStart, len(s.keyBuf) - bufStart, true, nextPos, nil
}

func (s *templateV1JSONStreamEncoder) parseStringValue(raw []byte, pos int) (int, error) {
	pos++ // consume opening '"'
	start := pos
	for pos < len(raw) {
		c := raw[pos]
		if c == '"' {
			strBytes := raw[start:pos]
			s.valBuf = append(s.valBuf, templateV1KindString)
			s.valBuf = appendTemplateV1Uvarint(s.valBuf, uint64(len(strBytes)))
			s.valBuf = append(s.valBuf, strBytes...)
			return pos + 1, nil
		}
		if c == '\\' || c < 0x20 || c >= utf8.RuneSelf {
			break
		}
		pos++
	}
	if pos >= len(raw) {
		return 0, errors.New("collections: template-v1 JSON input: unterminated string")
	}
	if raw[pos] < 0x20 {
		return 0, errors.New("collections: template-v1 JSON input: invalid control character in string")
	}

	// Slow path: unescape into keyBuf scratch tail, then emit into valBuf and restore keyBuf.
	mark := len(s.keyBuf)
	buf := append(s.keyBuf, raw[start:pos]...)
	var nextPos int
	var err error
	buf, nextPos, err = unescapeJSONStringTail(buf, raw, pos)
	if err != nil {
		s.keyBuf = buf[:mark]
		return 0, err
	}
	strBytes := buf[mark:]
	s.valBuf = append(s.valBuf, templateV1KindString)
	s.valBuf = appendTemplateV1Uvarint(s.valBuf, uint64(len(strBytes)))
	s.valBuf = append(s.valBuf, strBytes...)
	s.keyBuf = buf[:mark]
	return nextPos, nil
}

func unescapeJSONStringTail(dst []byte, raw []byte, pos int) ([]byte, int, error) {
	for pos < len(raw) {
		c := raw[pos]
		if c == '"' {
			return dst, pos + 1, nil
		}
		if c < 0x20 {
			return dst, 0, errors.New("collections: template-v1 JSON input: invalid control character in string")
		}
		if c == '\\' {
			pos++
			if pos >= len(raw) {
				return dst, 0, errors.New("collections: template-v1 JSON input: unterminated escape sequence")
			}
			switch raw[pos] {
			case '"', '\\', '/':
				dst = append(dst, raw[pos])
				pos++
			case 'b':
				dst = append(dst, '\b')
				pos++
			case 'f':
				dst = append(dst, '\f')
				pos++
			case 'n':
				dst = append(dst, '\n')
				pos++
			case 'r':
				dst = append(dst, '\r')
				pos++
			case 't':
				dst = append(dst, '\t')
				pos++
			case 'u':
				pos++
				r1, ok := parseJSONHex4(raw, pos)
				if !ok {
					return dst, 0, errors.New("collections: template-v1 JSON input: invalid unicode escape")
				}
				pos += 4
				if utf16.IsSurrogate(r1) {
					if pos+6 <= len(raw) && raw[pos] == '\\' && raw[pos+1] == 'u' {
						if r2, ok := parseJSONHex4(raw, pos+2); ok {
							if dec := utf16.DecodeRune(r1, r2); dec != utf8.RuneError {
								pos += 6
								dst = utf8.AppendRune(dst, dec)
								continue
							}
						}
					}
					dst = utf8.AppendRune(dst, utf8.RuneError)
					continue
				}
				dst = utf8.AppendRune(dst, r1)
			default:
				return dst, 0, fmt.Errorf("collections: template-v1 JSON input: invalid escape character %q", raw[pos])
			}
			continue
		}
		if c < utf8.RuneSelf {
			dst = append(dst, c)
			pos++
			continue
		}
		r, size := utf8.DecodeRune(raw[pos:])
		if r == utf8.RuneError && size == 1 {
			dst = utf8.AppendRune(dst, utf8.RuneError)
			pos++
			continue
		}
		dst = append(dst, raw[pos:pos+size]...)
		pos += size
	}
	return dst, 0, errors.New("collections: template-v1 JSON input: unterminated string")
}

func parseJSONHex4(raw []byte, pos int) (rune, bool) {
	if pos+4 > len(raw) {
		return 0, false
	}
	var r rune
	for i := 0; i < 4; i++ {
		c := raw[pos+i]
		var v rune
		switch {
		case '0' <= c && c <= '9':
			v = rune(c - '0')
		case 'a' <= c && c <= 'f':
			v = rune(c - 'a' + 10)
		case 'A' <= c && c <= 'F':
			v = rune(c - 'A' + 10)
		default:
			return 0, false
		}
		r = (r << 4) | v
	}
	return r, true
}
