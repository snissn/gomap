package collections

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"

	"github.com/buger/jsonparser"
)

// The cursor owns only block-local parser scratch. A document beyond this
// structural depth is handed to the established collector by the preparation
// seam, preserving current behavior without retaining an unbounded parse tree.
const columnRetainedSemanticStreamV1JSONCursorMaxDepth = 1024

// Nodes and members describe structure, not payload bytes. Capping them keeps
// the reusable cursor arena bounded even when a document has an adversarially
// wide object; the prepare seam falls back before retained emission.
const columnRetainedSemanticStreamV1JSONCursorMaxDescriptors = 4096

// Escaped keys require temporary decoded bytes for trie lookup. Keep a normal
// key's scratch reusable, but do not pin an unusually large escaped key for
// the rest of a multi-document preparation block.
const columnRetainedSemanticStreamV1JSONCursorMaxRetainedUnescapeScratch = 64 << 10

var (
	errColumnRetainedSemanticStreamV1JSONCursorDepth   = errors.New("collections: semantic-stream-v1 JSON cursor depth exceeds block-local bound")
	errColumnRetainedSemanticStreamV1JSONCursorScratch = errors.New("collections: semantic-stream-v1 JSON cursor descriptor budget exceeds block-local bound")
)

// columnRetainedSemanticStreamV1JSONCursor is a private structural cursor for
// the generic semantic-stream-v1 retained path. It records source ranges and
// object-key slices in one validation walk, then emits retained and declared
// values from that immutable in-memory structure. Keys are decoded only when
// their object is semantically visited, matching the established collector's
// behavior for terminal skipped subtrees.
//
// Its slices are reset between documents and retained for one preparation
// block, avoiding per-document parser allocation while keeping all ownership
// local to the prepare worker.
type columnRetainedSemanticStreamV1JSONCursor struct {
	maxDepth        int
	maxDescriptors  int
	maxKeyBytes     int
	document        []byte
	pos             int
	nodeStack       [64]columnRetainedSemanticStreamV1JSONCursorNode
	nodes           []columnRetainedSemanticStreamV1JSONCursorNode
	memberStack     [64]columnRetainedSemanticStreamV1JSONCursorMember
	members         []columnRetainedSemanticStreamV1JSONCursorMember
	unescapeScratch []byte
	declaredScratch []byte
	pathInterner    *columnRetainedSemanticStreamV1PathSegmentInterner
}

func (c *columnRetainedSemanticStreamV1JSONCursor) depthLimit() int {
	if c.maxDepth > 0 {
		return c.maxDepth
	}
	return columnRetainedSemanticStreamV1JSONCursorMaxDepth
}

func (c *columnRetainedSemanticStreamV1JSONCursor) descriptorLimit() int {
	if c.maxDescriptors > 0 {
		return c.maxDescriptors
	}
	return columnRetainedSemanticStreamV1JSONCursorMaxDescriptors
}

type columnRetainedSemanticStreamV1JSONCursorNode struct {
	valueType   jsonparser.ValueType
	rawStart    int
	rawEnd      int
	valueStart  int
	valueEnd    int
	firstMember int
}

type columnRetainedSemanticStreamV1JSONCursorMember struct {
	keyStart int
	keyEnd   int // bitwise-negated (^keyEnd) when the raw key contains a backslash escape
	node     int
	next     int
}

func (c *columnRetainedSemanticStreamV1JSONCursor) reset(document []byte, pathInterner *columnRetainedSemanticStreamV1PathSegmentInterner) {
	c.document = document
	c.pos = 0
	if cap(c.nodes) < len(c.nodeStack) {
		c.nodes = c.nodeStack[:0]
	} else {
		c.nodes = c.nodes[:0]
	}
	if cap(c.members) < len(c.memberStack) {
		c.members = c.memberStack[:0]
	} else {
		c.members = c.members[:0]
	}
	if cap(c.unescapeScratch) > columnRetainedSemanticStreamV1JSONCursorMaxRetainedUnescapeScratch {
		c.unescapeScratch = nil
	} else {
		c.unescapeScratch = c.unescapeScratch[:0]
	}
	if cap(c.declaredScratch) > columnRetainedSemanticStreamV1JSONCursorMaxRetainedUnescapeScratch {
		c.declaredScratch = nil
	} else {
		c.declaredScratch = c.declaredScratch[:0]
	}
	c.pathInterner = pathInterner
}

func (c *columnRetainedSemanticStreamV1JSONCursor) parseDocument(document []byte, pathInterner *columnRetainedSemanticStreamV1PathSegmentInterner) (int, error) {
	c.reset(document, pathInterner)
	c.skipSpace()
	root, err := c.parseValue(0, true)
	if err != nil {
		return 0, err
	}
	c.skipSpace()
	if c.pos != len(c.document) {
		return 0, errors.New("trailing JSON bytes")
	}
	if c.nodes[root].valueType != jsonparser.Object {
		return 0, errors.New("column retained payload root must be a JSON object")
	}
	return root, nil
}

func (c *columnRetainedSemanticStreamV1JSONCursor) parseValue(depth int, retainObject bool) (int, error) {
	if depth > c.depthLimit() {
		return 0, errColumnRetainedSemanticStreamV1JSONCursorDepth
	}
	doc := c.document
	n := len(doc)
	if c.pos < n && doc[c.pos] <= ' ' {
		c.skipSpace()
	}
	if c.pos >= n {
		return 0, errors.New("unexpected end of JSON value")
	}
	start := c.pos
	switch doc[c.pos] {
	case '{':
		if !retainObject {
			if err := c.skipObject(depth); err != nil {
				return 0, err
			}
			return -1, nil
		}
		return c.parseObject(depth)
	case '[':
		if err := c.skipArray(depth); err != nil {
			return 0, err
		}
		if !retainObject {
			return -1, nil
		}
		return c.appendNode(jsonparser.Array, start, c.pos, start, c.pos, -1)
	case '"':
		valueStart, valueEnd, _, err := c.scanStringAfterQuote()
		if err != nil {
			return 0, err
		}
		if !retainObject {
			return -1, nil
		}
		return c.appendNode(jsonparser.String, start, c.pos, valueStart, valueEnd, -1)
	case 't':
		if !c.consumeLiteral("true") {
			return 0, errors.New("invalid JSON literal")
		}
		if !retainObject {
			return -1, nil
		}
		return c.appendNode(jsonparser.Boolean, start, c.pos, start, c.pos, -1)
	case 'f':
		if !c.consumeLiteral("false") {
			return 0, errors.New("invalid JSON literal")
		}
		if !retainObject {
			return -1, nil
		}
		return c.appendNode(jsonparser.Boolean, start, c.pos, start, c.pos, -1)
	case 'n':
		if !c.consumeLiteral("null") {
			return 0, errors.New("invalid JSON literal")
		}
		if !retainObject {
			return -1, nil
		}
		return c.appendNode(jsonparser.Null, start, c.pos, start, c.pos, -1)
	default:
		if err := c.scanNumber(); err != nil {
			return 0, err
		}
		if !retainObject {
			return -1, nil
		}
		return c.appendNode(jsonparser.Number, start, c.pos, start, c.pos, -1)
	}
}

func (c *columnRetainedSemanticStreamV1JSONCursor) parseObject(depth int) (int, error) {
	doc := c.document
	n := len(doc)
	start := c.pos
	c.pos++
	nodeIdx, err := c.appendNode(jsonparser.Object, start, 0, start, 0, -1)
	if err != nil {
		return 0, err
	}
	if c.pos < n && doc[c.pos] <= ' ' {
		c.skipSpace()
	}
	if c.pos < n && doc[c.pos] == '}' {
		c.pos++
		c.nodes[nodeIdx].rawEnd = c.pos
		c.nodes[nodeIdx].valueEnd = c.pos
		return nodeIdx, nil
	}
	lastMember := -1
	for {
		if c.pos < n && doc[c.pos] <= ' ' {
			c.skipSpace()
		}
		if c.pos >= n || doc[c.pos] != '"' {
			return 0, errors.New("JSON object key must be a string")
		}
		keyStart, keyEnd, hasEscape, err := c.scanStringAfterQuote()
		if err != nil {
			return 0, err
		}
		if c.pos < n && doc[c.pos] <= ' ' {
			c.skipSpace()
		}
		if c.pos >= n || doc[c.pos] != ':' {
			return 0, errors.New("missing JSON object colon")
		}
		c.pos++
		child, err := c.parseValue(depth+1, true)
		if err != nil {
			return 0, err
		}
		if len(c.members) >= c.descriptorLimit() {
			return 0, errColumnRetainedSemanticStreamV1JSONCursorScratch
		}
		encodedKeyEnd := keyEnd
		if hasEscape {
			encodedKeyEnd = ^keyEnd
		}
		memberIdx := len(c.members)
		c.members = append(c.members, columnRetainedSemanticStreamV1JSONCursorMember{keyStart: keyStart, keyEnd: encodedKeyEnd, node: child, next: -1})
		if lastMember < 0 {
			c.nodes[nodeIdx].firstMember = memberIdx
		} else {
			c.members[lastMember].next = memberIdx
		}
		lastMember = memberIdx
		if c.pos < n && doc[c.pos] <= ' ' {
			c.skipSpace()
		}
		if c.pos < n && doc[c.pos] == '}' {
			c.pos++
			c.nodes[nodeIdx].rawEnd = c.pos
			c.nodes[nodeIdx].valueEnd = c.pos
			return nodeIdx, nil
		}
		if c.pos >= n || doc[c.pos] != ',' {
			return 0, errors.New("missing JSON object comma")
		}
		c.pos++
	}
}

func (c *columnRetainedSemanticStreamV1JSONCursor) skipObject(depth int) error {
	if !c.consumeByte('{') {
		return errors.New("missing JSON object start")
	}
	c.skipSpace()
	if c.consumeByte('}') {
		return nil
	}
	for {
		c.skipSpace()
		if c.pos >= len(c.document) || c.document[c.pos] != '"' {
			return errors.New("JSON object key must be a string")
		}
		if _, _, _, err := c.scanString(); err != nil {
			return err
		}
		c.skipSpace()
		if !c.consumeByte(':') {
			return errors.New("missing JSON object colon")
		}
		if _, err := c.parseValue(depth+1, false); err != nil {
			return err
		}
		c.skipSpace()
		if c.consumeByte('}') {
			return nil
		}
		if !c.consumeByte(',') {
			return errors.New("missing JSON object comma")
		}
	}
}

func (c *columnRetainedSemanticStreamV1JSONCursor) skipArray(depth int) error {
	if !c.consumeByte('[') {
		return errors.New("missing JSON array start")
	}
	c.skipSpace()
	if c.consumeByte(']') {
		return nil
	}
	for {
		if _, err := c.parseValue(depth+1, false); err != nil {
			return err
		}
		c.skipSpace()
		if c.consumeByte(']') {
			return nil
		}
		if !c.consumeByte(',') {
			return errors.New("missing JSON array comma")
		}
	}
}

func (c *columnRetainedSemanticStreamV1JSONCursor) scanString() (int, int, bool, error) {
	if c.pos >= len(c.document) || c.document[c.pos] != '"' {
		return 0, 0, false, errors.New("missing JSON string quote")
	}
	return c.scanStringAfterQuote()
}

func (c *columnRetainedSemanticStreamV1JSONCursor) scanStringAfterQuote() (int, int, bool, error) {
	doc := c.document
	pos := c.pos + 1
	n := len(doc)
	start := pos
	hasEscape := false
	for pos < n {
		for pos+8 <= n {
			w := binary.LittleEndian.Uint64(doc[pos:])
			x := w ^ 0x2222222222222222
			y := w ^ 0x5c5c5c5c5c5c5c5c
			m := (((w - 0x2020202020202020) & ^w) |
				((x - 0x0101010101010101) & ^x) |
				((y - 0x0101010101010101) & ^y)) & 0x8080808080808080
			if m == 0 {
				pos += 8
				continue
			}
			pos += bits.TrailingZeros64(m) >> 3
			break
		}
		if pos >= n {
			break
		}
		ch := doc[pos]
		if ch == '"' {
			c.pos = pos + 1
			return start, pos, hasEscape, nil
		}
		if ch < 0x20 {
			c.pos = pos
			return 0, 0, false, errors.New("invalid control character in JSON string")
		}
		if ch != '\\' {
			pos++
			continue
		}
		hasEscape = true
		pos++
		if pos >= n {
			c.pos = pos
			return 0, 0, false, errors.New("truncated JSON string escape")
		}
		escape := doc[pos]
		pos++
		switch escape {
		case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
		case 'u':
			if pos+4 > n {
				c.pos = pos
				return 0, 0, false, errors.New("truncated JSON unicode escape")
			}
			if !columnRetainedSemanticStreamV1JSONCursorHex(doc[pos]) ||
				!columnRetainedSemanticStreamV1JSONCursorHex(doc[pos+1]) ||
				!columnRetainedSemanticStreamV1JSONCursorHex(doc[pos+2]) ||
				!columnRetainedSemanticStreamV1JSONCursorHex(doc[pos+3]) {
				c.pos = pos
				return 0, 0, false, errors.New("invalid JSON unicode escape")
			}
			pos += 4
		default:
			c.pos = pos
			return 0, 0, false, errors.New("invalid JSON string escape")
		}
	}
	c.pos = pos
	return 0, 0, false, errors.New("unterminated JSON string")
}

func (c *columnRetainedSemanticStreamV1JSONCursor) scanNumber() error {
	start := c.pos
	if c.consumeByte('-') && c.pos >= len(c.document) {
		return errors.New("truncated JSON number")
	}
	if c.pos >= len(c.document) {
		return errors.New("missing JSON number")
	}
	if c.document[c.pos] == '0' {
		c.pos++
		if c.pos < len(c.document) && c.document[c.pos] >= '0' && c.document[c.pos] <= '9' {
			return errors.New("invalid leading zero in JSON number")
		}
	} else {
		if c.document[c.pos] < '1' || c.document[c.pos] > '9' {
			return errors.New("invalid JSON value")
		}
		for c.pos < len(c.document) && c.document[c.pos] >= '0' && c.document[c.pos] <= '9' {
			c.pos++
		}
	}
	if c.consumeByte('.') {
		fractionStart := c.pos
		for c.pos < len(c.document) && c.document[c.pos] >= '0' && c.document[c.pos] <= '9' {
			c.pos++
		}
		if c.pos == fractionStart {
			return errors.New("missing JSON number fraction")
		}
	}
	if c.pos < len(c.document) && (c.document[c.pos] == 'e' || c.document[c.pos] == 'E') {
		c.pos++
		if c.pos < len(c.document) && (c.document[c.pos] == '+' || c.document[c.pos] == '-') {
			c.pos++
		}
		exponentStart := c.pos
		for c.pos < len(c.document) && c.document[c.pos] >= '0' && c.document[c.pos] <= '9' {
			c.pos++
		}
		if c.pos == exponentStart {
			return errors.New("missing JSON number exponent")
		}
	}
	if c.pos == start {
		return errors.New("missing JSON number")
	}
	return nil
}

func (c *columnRetainedSemanticStreamV1JSONCursor) appendNode(valueType jsonparser.ValueType, rawStart, rawEnd, valueStart, valueEnd, firstMember int) (int, error) {
	if len(c.nodes) >= c.descriptorLimit() {
		return 0, errColumnRetainedSemanticStreamV1JSONCursorScratch
	}
	idx := len(c.nodes)
	c.nodes = append(c.nodes, columnRetainedSemanticStreamV1JSONCursorNode{
		valueType:   valueType,
		rawStart:    rawStart,
		rawEnd:      rawEnd,
		valueStart:  valueStart,
		valueEnd:    valueEnd,
		firstMember: firstMember,
	})
	return idx, nil
}

func (c *columnRetainedSemanticStreamV1JSONCursor) skipSpace() {
	doc := c.document
	pos := c.pos
	n := len(doc)
	if pos < n && doc[pos] > ' ' {
		return
	}
	for pos < n {
		switch doc[pos] {
		case ' ', '\n', '\r', '\t':
			pos++
		default:
			c.pos = pos
			return
		}
	}
	c.pos = pos
}

func (c *columnRetainedSemanticStreamV1JSONCursor) consumeByte(want byte) bool {
	if c.pos >= len(c.document) || c.document[c.pos] != want {
		return false
	}
	c.pos++
	return true
}

func (c *columnRetainedSemanticStreamV1JSONCursor) consumeLiteral(want string) bool {
	if len(c.document)-c.pos < len(want) {
		return false
	}
	for i := range len(want) {
		if c.document[c.pos+i] != want[i] {
			return false
		}
	}
	c.pos += len(want)
	return true
}

func columnRetainedSemanticStreamV1JSONCursorHex(ch byte) bool {
	return ch >= '0' && ch <= '9' || ch >= 'a' && ch <= 'f' || ch >= 'A' && ch <= 'F'
}

func collectColumnRetainedSemanticStreamV1JSONCursorDocument(cfg ColumnStoreConfig, skip *columnRetainedSemanticStreamV1RetainedSkipTrie, document []byte, row uint64, streamEntryCapacity int, streams *columnRetainedSemanticStreamStreams, pathInterner *columnRetainedSemanticStreamV1PathSegmentInterner, declared *columnRetainedSemanticStreamV1DeclaredPathTrie, declaredValues []columnDeclaredValue, declaredStringInterner *columnDeclaredStringInterner, cursor *columnRetainedSemanticStreamV1JSONCursor) ([]columnDeclaredValue, error) {
	if cfg.RetainedPayload != ColumnRetainedPayloadNonColumn {
		return nil, fmt.Errorf("collections: retained payload policy %q cannot produce object payload", cfg.RetainedPayload)
	}
	if cursor == nil {
		cursor = &columnRetainedSemanticStreamV1JSONCursor{}
	}
	root, err := cursor.parseDocument(document, pathInterner)
	if err != nil {
		return nil, fmt.Errorf("collections: invalid JSON document for column retained payload: %w", err)
	}
	var valuesRaw []jsonParserIndexValue
	if declared != nil {
		var stackValues [8]jsonParserIndexValue
		valuesRaw = stackValues[:]
		if len(cfg.Columns) > len(stackValues) {
			valuesRaw = make([]jsonParserIndexValue, len(cfg.Columns))
		} else {
			valuesRaw = valuesRaw[:len(cfg.Columns)]
		}
	}
	if err := cursor.collectObjectAt(root, nil, &streams.root, row, streamEntryCapacity, skip, streams, declared, valuesRaw); err != nil {
		return nil, err
	}
	if streams.err != nil {
		return nil, streams.err
	}
	if declared == nil {
		return nil, nil
	}
	values := declaredValues
	if values == nil && len(cfg.Columns) == 0 {
		values = make([]columnDeclaredValue, 0)
	}
	if len(values) != len(cfg.Columns) {
		values = make([]columnDeclaredValue, len(cfg.Columns))
	}
	scratch := cursor.declaredScratch[:0]
	for colIdx, col := range cfg.Columns {
		var stringInterner *columnDeclaredStringInterner
		if col.ValueType == ColumnStoreValueString && col.Dictionary {
			stringInterner = declaredStringInterner
		}
		value, err := convertColumnDeclaredJSONParserValueWithStringInterner(col, valuesRaw[colIdx], &scratch, stringInterner)
		if err != nil {
			if errors.Is(err, ErrPreparedInsertResourceLimit) {
				return nil, err
			}
			return nil, fmt.Errorf("%w: column[%d] %q: %v", ErrColumnDeclaredValueUnsupported, colIdx, col.Name, err)
		}
		values[colIdx] = value
	}
	cursor.declaredScratch = scratch[:0]
	return values, nil
}

func (c *columnRetainedSemanticStreamV1JSONCursor) collectObject(nodeIdx int, path []string, row uint64, streamEntryCapacity int, skip *columnRetainedSemanticStreamV1RetainedSkipTrie, streams *columnRetainedSemanticStreamStreams, declared *columnRetainedSemanticStreamV1DeclaredPathTrie, declaredValues []jsonParserIndexValue) error {
	return c.collectObjectAt(nodeIdx, path, &streams.root, row, streamEntryCapacity, skip, streams, declared, declaredValues)
}

func (c *columnRetainedSemanticStreamV1JSONCursor) collectObjectAt(nodeIdx int, path []string, streamNode *columnRetainedSemanticStreamPathNode, row uint64, streamEntryCapacity int, skip *columnRetainedSemanticStreamV1RetainedSkipTrie, streams *columnRetainedSemanticStreamStreams, declared *columnRetainedSemanticStreamV1DeclaredPathTrie, declaredValues []jsonParserIndexValue) error {
	type retainedObjectValue struct {
		path         string
		node         int
		streamNode   *columnRetainedSemanticStreamPathNode
		skip         *columnRetainedSemanticStreamV1RetainedSkipTrie
		skipTerminal bool
		declared     *columnRetainedSemanticStreamV1DeclaredPathTrie
	}
	var stack [8]retainedObjectValue
	values := stack[:0]
	var seenEntriesMask uint64
	unifiedSkipDeclared := skip != nil && declared != nil
	for memberIdx := c.nodes[nodeIdx].firstMember; memberIdx >= 0; memberIdx = c.members[memberIdx].next {
		member := c.members[memberIdx]
		rawKey, err := c.memberKeyBytes(member)
		if err != nil {
			return err
		}
		node := c.nodes[member.node]
		var childSkip *columnRetainedSemanticStreamV1RetainedSkipTrie
		var childDeclared *columnRetainedSemanticStreamV1DeclaredPathTrie
		var skipTerminal bool
		var skipHasChildren bool
		if unifiedSkipDeclared {
			childDeclared = declared.lookupBytes(rawKey)
			if childDeclared != nil {
				skipTerminal = len(childDeclared.columnIndexes) > 0
				skipHasChildren = childDeclared.hasChildren()
				if skipTerminal && !skipHasChildren {
					raw := c.declaredRaw(node)
					for _, colIdx := range childDeclared.columnIndexes {
						declaredValues[colIdx] = jsonParserIndexValue{raw: raw, valueType: node.valueType}
					}
					continue
				}
				if skipHasChildren && node.valueType == jsonparser.Object {
					childSkip = skip // non-nil sentinel; childDeclared carries the exact subtree
				}
			}
		} else {
			if skip != nil {
				childSkip = skip.lookupBytes(rawKey)
				if childSkip != nil {
					skipTerminal = childSkip.terminal
					skipHasChildren = childSkip.hasChildren()
				}
			}
			if declared != nil {
				childDeclared = declared.lookupBytes(rawKey)
			}
			if skipTerminal && childDeclared == nil {
				continue
			}
			if skipTerminal && childDeclared != nil && !childDeclared.hasChildren() {
				raw := c.declaredRaw(node)
				for _, colIdx := range childDeclared.columnIndexes {
					declaredValues[colIdx] = jsonParserIndexValue{raw: raw, valueType: node.valueType}
				}
				continue
			}
		}
		var childStream *columnRetainedSemanticStreamPathNode
		var key string
		entryIdx := -1
		if streamNode != nil {
			childStream, key, entryIdx = streamNode.lookupBytesHint(rawKey, len(values))
		}
		if childStream == nil {
			key = c.pathInterner.intern(rawKey)
			if c.pathInterner.err != nil {
				return c.pathInterner.err
			}
		}
		next := retainedObjectValue{
			path:         key,
			node:         member.node,
			streamNode:   childStream,
			declared:     childDeclared,
			skipTerminal: skipTerminal,
		}
		if skipHasChildren && node.valueType == jsonparser.Object {
			next.skip = childSkip
		}
		if entryIdx >= 0 && entryIdx < 64 {
			bit := uint64(1) << uint(entryIdx)
			if seenEntriesMask&bit == 0 {
				seenEntriesMask |= bit
				values = append(values, next)
				continue
			}
		}
		replaced := false
		for i := range values {
			if (childStream != nil && values[i].streamNode == childStream) || values[i].path == key {
				values[i] = next
				replaced = true
				break
			}
		}
		if !replaced {
			values = append(values, next)
		}
	}
	useSpans := streams.sourceDocs != nil && streams.maxEntries == 0 && uint64(len(c.document)) <= math.MaxUint32
	if len(values) == 0 {
		if len(path) > 0 {
			if useSpans {
				streams.appendSpanAtNode(streamNode, path, row, columnRetainedSemanticStreamEmptyObjectSpanStart, 0, streamEntryCapacity)
			} else {
				streams.appendAtNode(streamNode, path, row, columnRetainedSemanticStreamEmptyObjectBytes, streamEntryCapacity)
			}
			if streams.err != nil {
				return streams.err
			}
		}
		return nil
	}
	var pathStack [8]string
	retainedAny := false
	for _, value := range values {
		node := c.nodes[value.node]
		if value.declared != nil {
			if len(value.declared.columnIndexes) > 0 {
				raw := c.declaredRaw(node)
				for _, colIdx := range value.declared.columnIndexes {
					declaredValues[colIdx] = jsonParserIndexValue{raw: raw, valueType: node.valueType}
				}
			}
			if value.skipTerminal {
				if value.declared.hasChildren() && node.valueType == jsonparser.Object {
					if err := c.collectDeclared(value.node, value.declared, declaredValues); err != nil {
						return err
					}
				}
				continue
			}
		}
		retainedAny = true
		childStream := value.streamNode
		if childStream == nil {
			childStream = streams.getOrAddChild(streamNode, value.path)
			if streams.err != nil {
				return streams.err
			}
		}
		if node.valueType == jsonparser.Object {
			var nextPath []string
			if len(path) == 0 && cap(path) == 0 {
				nextPath = append(pathStack[:0], value.path)
			} else {
				nextPath = append(path, value.path)
			}
			var nextSkip *columnRetainedSemanticStreamV1RetainedSkipTrie
			if value.skip != nil {
				nextSkip = value.skip
			}
			var nextDeclared *columnRetainedSemanticStreamV1DeclaredPathTrie
			if value.skip != nil || (value.declared != nil && value.declared.hasChildren()) {
				nextDeclared = value.declared
			}
			if err := c.collectObjectAt(value.node, nextPath, childStream, row, streamEntryCapacity, nextSkip, streams, nextDeclared, declaredValues); err != nil {
				return err
			}
			continue
		}
		var nextPath []string
		if childStream.stream == nil {
			if len(path) == 0 && cap(path) == 0 {
				nextPath = append(pathStack[:0], value.path)
			} else {
				nextPath = append(path, value.path)
			}
		}
		if useSpans {
			streams.appendSpanAtNode(childStream, nextPath, row, uint32(node.rawStart), uint32(node.rawEnd), streamEntryCapacity)
		} else {
			streams.appendAtNode(childStream, nextPath, row, c.raw(node), streamEntryCapacity)
		}
		if streams.err != nil {
			return streams.err
		}
	}
	if !retainedAny && len(path) > 0 {
		if useSpans {
			streams.appendSpanAtNode(streamNode, path, row, columnRetainedSemanticStreamEmptyObjectSpanStart, 0, streamEntryCapacity)
		} else {
			streams.appendAtNode(streamNode, path, row, columnRetainedSemanticStreamEmptyObjectBytes, streamEntryCapacity)
		}
		if streams.err != nil {
			return streams.err
		}
	}
	return nil
}

func (c *columnRetainedSemanticStreamV1JSONCursor) collectDeclared(nodeIdx int, declared *columnRetainedSemanticStreamV1DeclaredPathTrie, declaredValues []jsonParserIndexValue) error {
	if !declared.hasChildren() {
		return nil
	}
	type declaredValue struct {
		node     int
		declared *columnRetainedSemanticStreamV1DeclaredPathTrie
	}
	var stack [8]declaredValue
	values := stack[:0]
	for memberIdx := c.nodes[nodeIdx].firstMember; memberIdx >= 0; memberIdx = c.members[memberIdx].next {
		member := c.members[memberIdx]
		rawKey, err := c.memberKeyBytes(member)
		if err != nil {
			return err
		}
		child := declared.lookupBytes(rawKey)
		if child == nil {
			continue
		}
		next := declaredValue{node: member.node, declared: child}
		replaced := false
		for i := range values {
			if values[i].declared == child {
				values[i] = next
				replaced = true
				break
			}
		}
		if !replaced {
			values = append(values, next)
		}
	}
	for _, value := range values {
		node := c.nodes[value.node]
		if len(value.declared.columnIndexes) > 0 {
			raw := c.declaredRaw(node)
			for _, colIdx := range value.declared.columnIndexes {
				declaredValues[colIdx] = jsonParserIndexValue{raw: raw, valueType: node.valueType}
			}
		}
		if value.declared.hasChildren() && node.valueType == jsonparser.Object {
			if err := c.collectDeclared(value.node, value.declared, declaredValues); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *columnRetainedSemanticStreamV1JSONCursor) raw(node columnRetainedSemanticStreamV1JSONCursorNode) []byte {
	return c.document[node.rawStart:node.rawEnd]
}

func (c *columnRetainedSemanticStreamV1JSONCursor) declaredRaw(node columnRetainedSemanticStreamV1JSONCursorNode) []byte {
	return c.document[node.valueStart:node.valueEnd]
}

func (c *columnRetainedSemanticStreamV1JSONCursor) memberKeyBytes(member columnRetainedSemanticStreamV1JSONCursorMember) ([]byte, error) {
	keyEnd := member.keyEnd
	hasEscape := keyEnd < 0
	if hasEscape {
		keyEnd = ^keyEnd
	}
	key := c.document[member.keyStart:keyEnd]
	if c.maxKeyBytes > 0 && len(key) > c.maxKeyBytes {
		return nil, fmt.Errorf("%w: retained key exceeds %d bytes", ErrPreparedInsertResourceLimit, c.maxKeyBytes)
	}
	if hasEscape {
		decoded, err := jsonparser.Unescape(key, c.unescapeScratch[:0])
		if err != nil {
			return nil, err
		}
		c.unescapeScratch = decoded[:0]
		return decoded, nil
	}
	return key, nil
}
