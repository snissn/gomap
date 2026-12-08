package sql

import (
	"context"
	stdsql "database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"time"
	"unsafe"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
	"go.mongodb.org/mongo-driver/v2/bson"
)

var (
	// ErrNoActiveTransaction is returned when a savepoint control statement
	// (SAVEPOINT, ROLLBACK TO SAVEPOINT, RELEASE SAVEPOINT) is executed outside
	// an active transaction (PostgreSQL SQLSTATE 25P01).
	ErrNoActiveTransaction = errors.New("treedb/sql: no active transaction")

	// ErrSavepointNotFound is returned when ROLLBACK TO SAVEPOINT or RELEASE
	// SAVEPOINT references a savepoint name that does not exist (PostgreSQL
	// SQLSTATE 3B001).
	ErrSavepointNotFound = collections.ErrSavepointNotFound
)

type sqlTxnControlKind uint8

const (
	sqlTxnControlNone sqlTxnControlKind = iota
	sqlTxnControlBegin
	sqlTxnControlCommit
	sqlTxnControlRollback
	sqlTxnControlSavepoint
	sqlTxnControlRollbackToSavepoint
	sqlTxnControlReleaseSavepoint
)

// matchSQLTxnControl checks whether queryStr is a standalone SQL transaction
// control statement (BEGIN / COMMIT / ROLLBACK [TRANSACTION | WORK] [;]) with
// optional leading/trailing whitespace and SQL comments (-- or /* */).
// It performs zero heap allocations on both matching and non-matching inputs.
func matchSQLTxnControl(queryStr string) (sqlTxnControlKind, bool) {
	n := len(queryStr)
	i, ok := skipSQLSpaceAndComments(queryStr, 0)
	if !ok {
		return sqlTxnControlNone, false
	}
	if i >= n {
		return sqlTxnControlNone, false
	}

	// Fast reject on first byte before scanning word.
	switch queryStr[i] {
	case 'b', 'B', 'c', 'C', 'r', 'R':
	default:
		return sqlTxnControlNone, false
	}

	// Read first identifier word.
	w1Start := i
	for i < n && isASCIILetter(queryStr[i]) {
		i++
	}
	if i == w1Start {
		return sqlTxnControlNone, false
	}
	// If followed immediately by identifier-continuation char (e.g., digit or '_'), not a keyword.
	if i < n && (queryStr[i] == '_' || (queryStr[i] >= '0' && queryStr[i] <= '9')) {
		return sqlTxnControlNone, false
	}
	w1 := queryStr[w1Start:i]

	var kind sqlTxnControlKind
	switch {
	case strings.EqualFold(w1, "BEGIN"):
		kind = sqlTxnControlBegin
	case strings.EqualFold(w1, "COMMIT"):
		kind = sqlTxnControlCommit
	case strings.EqualFold(w1, "ROLLBACK"):
		kind = sqlTxnControlRollback
	default:
		return sqlTxnControlNone, false
	}

	i, ok = skipSQLSpaceAndComments(queryStr, i)
	if !ok {
		return sqlTxnControlNone, false
	}
	if i < n && isASCIILetter(queryStr[i]) {
		w2Start := i
		for i < n && isASCIILetter(queryStr[i]) {
			i++
		}
		if i < n && (queryStr[i] == '_' || (queryStr[i] >= '0' && queryStr[i] <= '9')) {
			return sqlTxnControlNone, false
		}
		w2 := queryStr[w2Start:i]
		if !strings.EqualFold(w2, "TRANSACTION") && !strings.EqualFold(w2, "WORK") {
			return sqlTxnControlNone, false
		}
		i, ok = skipSQLSpaceAndComments(queryStr, i)
		if !ok {
			return sqlTxnControlNone, false
		}
	}

	// Optional single trailing semicolon.
	if i < n && queryStr[i] == ';' {
		i++
		i, ok = skipSQLSpaceAndComments(queryStr, i)
		if !ok {
			return sqlTxnControlNone, false
		}
	}

	if i != n {
		return sqlTxnControlNone, false
	}
	return kind, true
}

func isASCIILetter(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

func skipSQLSpaceAndComments(s string, i int) (int, bool) {
	n := len(s)
	for i < n {
		c := s[i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v' {
			i++
			continue
		}
		if c == '-' && i+1 < n && s[i+1] == '-' {
			i += 2
			for i < n && s[i] != '\n' {
				i++
			}
			continue
		}
		if c == '/' && i+1 < n && s[i+1] == '*' {
			i += 2
			closed := false
			for i+1 < n {
				if s[i] == '*' && s[i+1] == '/' {
					i += 2
					closed = true
					break
				}
				i++
			}
			if !closed {
				return n, false
			}
			continue
		}
		break
	}
	return i, true
}

// sqlTx implements driver.Tx backed by a Wave D1 COW MVCC collections.Transaction.
type sqlTx struct {
	conn     *sqlConn
	tx       *collections.Transaction
	readOnly bool
	done     bool
}

const txDDLBarrierLockKey = "\x00tx_ddl_barrier"

func (c *sqlConn) acquireTxDDLReadLock(ctx context.Context) error {
	if c.txDDLUnlock != nil || c.connector == nil || c.connector.mgr == nil {
		return nil
	}
	unlock, err := acquireTableReadLock(ctx, c.connector.mgr, txDDLBarrierLockKey)
	if err != nil {
		return err
	}
	c.txDDLUnlock = unlock
	return nil
}

func (c *sqlConn) detachTxDDLUnlock() func() {
	if c == nil || c.txDDLUnlock == nil {
		return nil
	}
	u := c.txDDLUnlock
	c.txDDLUnlock = nil
	return u
}

func releaseTxDDLUnlock(u func()) {
	if u != nil {
		u()
	}
}

func (t *sqlTx) Commit() error {
	if t == nil || t.done || t.tx == nil {
		return fmt.Errorf("treedb/sql: transaction already closed")
	}
	t.done = true
	tx := t.tx
	t.tx = nil
	if t.conn != nil {
		return t.conn.commitActiveTx(context.Background(), tx)
	}
	if err := tx.Commit(context.Background()); err != nil {
		_ = tx.Abort()
		return err
	}
	return nil
}

func (t *sqlTx) Rollback() error {
	if t == nil || t.done || t.tx == nil {
		return fmt.Errorf("treedb/sql: transaction already closed")
	}
	t.done = true
	tx := t.tx
	t.tx = nil
	var unlock func()
	if t.conn != nil {
		if t.conn.connector != nil {
			cleanupRolledBackSerialSequences(t.conn.connector.mgr, tx)
		}
		unlock = t.conn.detachTxDDLUnlock()
		t.conn.clearActiveTx(tx)
	}
	defer releaseTxDDLUnlock(unlock)
	return tx.Abort()
}

func (c *sqlConn) clearActiveTx(tx *collections.Transaction) {
	if c.activeTx == tx {
		c.activeTx = nil
		c.inReadOnlyTx = false
		c.txManagedByDriver = false
		c.inAutocommitConstraintTx = false
		c.stagedTemplateJSON = nil
		c.savepoints = nil
		c.txDDLOps = nil
		c.txTempTables = nil
		c.txTypeBindings = nil
		c.txConstraintMode = nil
		c.txConstraintAllDeferred = nil
		c.txDeferredFKChecks = nil
		c.restoreLocalSearchPath()
	}
}

func (c *sqlConn) abortActiveTx() error {
	unlock := c.detachTxDDLUnlock()
	defer releaseTxDDLUnlock(unlock)
	if c.activeTx == nil {
		c.inReadOnlyTx = false
		c.txManagedByDriver = false
		c.inAutocommitConstraintTx = false
		c.stagedTemplateJSON = nil
		c.savepoints = nil
		c.txDDLOps = nil
		c.txTempTables = nil
		c.txTypeBindings = nil
		c.txConstraintMode = nil
		c.txConstraintAllDeferred = nil
		c.txDeferredFKChecks = nil
		c.restoreLocalSearchPath()
		return nil
	}
	tx := c.activeTx
	if c.connector != nil {
		cleanupRolledBackSerialSequences(c.connector.mgr, tx)
	}
	c.activeTx = nil
	c.inReadOnlyTx = false
	c.txManagedByDriver = false
	c.inAutocommitConstraintTx = false
	c.stagedTemplateJSON = nil
	c.savepoints = nil
	c.txDDLOps = nil
	c.txTempTables = nil
	c.txTypeBindings = nil
	c.txConstraintMode = nil
	c.txConstraintAllDeferred = nil
	c.txDeferredFKChecks = nil
	c.restoreLocalSearchPath()
	return tx.Abort()
}

func cloneStagedTemplateJSON(src map[string]map[string][]byte) map[string]map[string][]byte {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string]map[string][]byte, len(src))
	for tbl, docs := range src {
		if len(docs) == 0 {
			continue
		}
		clonedDocs := make(map[string][]byte, len(docs))
		for k, v := range docs {
			clonedDocs[k] = v
		}
		dst[tbl] = clonedDocs
	}
	if len(dst) == 0 {
		return nil
	}
	return dst
}

// ParseSavepointName extracts and normalizes a SQL savepoint identifier token.
// Unquoted identifiers are case-folded to lowercase per PostgreSQL semantics;
// quoted identifiers preserve exact case with doubled quote escapes unescaped.
func ParseSavepointName(tok Token) (string, error) {
	switch tok.Kind {
	case TokQuotedIdent:
		name := tok.Raw
		if tok.Quote == '"' {
			name = strings.ReplaceAll(name, `""`, `"`)
		} else if tok.Quote == '`' {
			name = strings.ReplaceAll(name, "``", "`")
		}
		if name == "" {
			return "", fmt.Errorf("%w: zero-length delimited savepoint identifier", ErrSyntax)
		}
		return name, nil
	default:
		if tok.Kind == TokIdent || (len(tok.Raw) > 0 && (isASCIILetter(tok.Raw[0]) || tok.Raw[0] == '_')) {
			return strings.ToLower(tok.Raw), nil
		}
		return "", fmt.Errorf("%w: invalid savepoint name %q", ErrSyntax, tok.Raw)
	}
}

// matchSQLSavepointControl checks whether queryStr is a standalone
// SAVEPOINT <name>, ROLLBACK [WORK|TRANSACTION] TO [SAVEPOINT] <name>, or
// RELEASE [SAVEPOINT] <name> statement. It performs zero heap allocations on
// non-matching inputs.
func matchSQLSavepointControl(queryStr string) (sqlTxnControlKind, string, bool, error) {
	n := len(queryStr)
	i, ok := skipSQLSpaceAndComments(queryStr, 0)
	if !ok || i >= n {
		return sqlTxnControlNone, "", false, nil
	}

	// Fast reject on first byte.
	switch queryStr[i] {
	case 's', 'S', 'r', 'R':
	default:
		return sqlTxnControlNone, "", false, nil
	}

	w1Start := i
	for i < n && isASCIILetter(queryStr[i]) {
		i++
	}
	if i == w1Start {
		return sqlTxnControlNone, "", false, nil
	}
	if i < n && (queryStr[i] == '_' || (queryStr[i] >= '0' && queryStr[i] <= '9')) {
		return sqlTxnControlNone, "", false, nil
	}
	w1 := queryStr[w1Start:i]
	if !strings.EqualFold(w1, "SAVEPOINT") && !strings.EqualFold(w1, "RELEASE") && !strings.EqualFold(w1, "ROLLBACK") {
		return sqlTxnControlNone, "", false, nil
	}

	lex := NewLexer(queryStr)
	var toks []Token
	for {
		tok := lex.Next()
		if tok.Kind == TokError {
			return sqlTxnControlNone, "", true, fmt.Errorf("%w: %s", ErrSyntax, tok.Raw)
		}
		if tok.Kind == TokEOF {
			break
		}
		if tok.Kind == TokSemicolon {
			next := lex.Next()
			if next.Kind != TokEOF {
				return sqlTxnControlNone, "", false, nil
			}
			break
		}
		toks = append(toks, tok)
	}
	if len(toks) == 0 {
		return sqlTxnControlNone, "", false, nil
	}

	cmd := strings.ToUpper(toks[0].Raw)
	switch cmd {
	case "SAVEPOINT":
		if len(toks) != 2 {
			return sqlTxnControlSavepoint, "", true, fmt.Errorf("%w: expected SAVEPOINT <name>", ErrSyntax)
		}
		name, err := ParseSavepointName(toks[1])
		if err != nil {
			return sqlTxnControlSavepoint, "", true, err
		}
		return sqlTxnControlSavepoint, name, true, nil

	case "RELEASE":
		idx := 1
		if idx < len(toks) && toks[idx].Kind != TokQuotedIdent && strings.EqualFold(toks[idx].Raw, "SAVEPOINT") {
			idx++
		}
		if idx >= len(toks) || idx+1 != len(toks) {
			return sqlTxnControlReleaseSavepoint, "", true, fmt.Errorf("%w: expected RELEASE [SAVEPOINT] <name>", ErrSyntax)
		}
		name, err := ParseSavepointName(toks[idx])
		if err != nil {
			return sqlTxnControlReleaseSavepoint, "", true, err
		}
		return sqlTxnControlReleaseSavepoint, name, true, nil

	case "ROLLBACK":
		idx := 1
		if idx < len(toks) && toks[idx].Kind != TokQuotedIdent && (strings.EqualFold(toks[idx].Raw, "WORK") || strings.EqualFold(toks[idx].Raw, "TRANSACTION")) {
			idx++
		}
		if idx >= len(toks) || toks[idx].Kind == TokQuotedIdent || !strings.EqualFold(toks[idx].Raw, "TO") {
			return sqlTxnControlNone, "", false, nil
		}
		idx++
		if idx < len(toks) && toks[idx].Kind != TokQuotedIdent && strings.EqualFold(toks[idx].Raw, "SAVEPOINT") {
			idx++
		}
		if idx >= len(toks) || idx+1 != len(toks) {
			return sqlTxnControlRollbackToSavepoint, "", true, fmt.Errorf("%w: expected ROLLBACK [WORK|TRANSACTION] TO [SAVEPOINT] <name>", ErrSyntax)
		}
		name, err := ParseSavepointName(toks[idx])
		if err != nil {
			return sqlTxnControlRollbackToSavepoint, "", true, err
		}
		return sqlTxnControlRollbackToSavepoint, name, true, nil
	}
	return sqlTxnControlNone, "", false, nil
}

func (c *sqlConn) execSQLSavepointControl(ctx context.Context, kind sqlTxnControlKind, name string, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(args) != 0 {
		return nil, fmt.Errorf("%w: savepoint control statement takes no arguments, got %d", ErrSyntax, len(args))
	}
	if c.activeTx == nil {
		switch kind {
		case sqlTxnControlSavepoint:
			return nil, fmt.Errorf("%w: SAVEPOINT can only be used in transaction blocks", ErrNoActiveTransaction)
		case sqlTxnControlRollbackToSavepoint:
			return nil, fmt.Errorf("%w: ROLLBACK TO SAVEPOINT can only be used in transaction blocks", ErrNoActiveTransaction)
		case sqlTxnControlReleaseSavepoint:
			return nil, fmt.Errorf("%w: RELEASE SAVEPOINT can only be used in transaction blocks", ErrNoActiveTransaction)
		default:
			return nil, ErrNoActiveTransaction
		}
	}

	switch kind {
	case sqlTxnControlSavepoint:
		if err := c.activeTx.Savepoint(name); err != nil {
			return nil, err
		}
		c.savepoints = append(c.savepoints, sqlSavepoint{
			name:                    name,
			stagedTemplateJSON:      cloneStagedTemplateJSON(c.stagedTemplateJSON),
			txDDLOpsLen:             len(c.txDDLOps),
			txTempTables:            cloneStringBoolMap(c.txTempTables),
			txTypeBindings:          cloneTxTypeBindings(c.txTypeBindings),
			txConstraintMode:        cloneStringBoolMap(c.txConstraintMode),
			txConstraintAllDeferred: cloneBoolPtr(c.txConstraintAllDeferred),
			txDeferredFKChecksLen:   len(c.txDeferredFKChecks),
			searchPath:              append([]string(nil), c.searchPath...),
			searchPathSet:           c.searchPathSet,
			hasLocalSearchPath:      c.txHasLocalSearchPath,
		})
		return driver.RowsAffected(0), nil

	case sqlTxnControlRollbackToSavepoint:
		if err := c.activeTx.RollbackToSavepoint(name); err != nil {
			return nil, err
		}
		for i := len(c.savepoints) - 1; i >= 0; i-- {
			if c.savepoints[i].name == name {
				c.stagedTemplateJSON = cloneStagedTemplateJSON(c.savepoints[i].stagedTemplateJSON)
				if c.savepoints[i].txDDLOpsLen <= len(c.txDDLOps) {
					c.txDDLOps = c.txDDLOps[:c.savepoints[i].txDDLOpsLen]
				}
				c.txTempTables = cloneStringBoolMap(c.savepoints[i].txTempTables)
				c.txTypeBindings = cloneTxTypeBindings(c.savepoints[i].txTypeBindings)
				c.txConstraintMode = cloneStringBoolMap(c.savepoints[i].txConstraintMode)
				c.txConstraintAllDeferred = cloneBoolPtr(c.savepoints[i].txConstraintAllDeferred)
				if c.savepoints[i].txDeferredFKChecksLen <= len(c.txDeferredFKChecks) {
					c.txDeferredFKChecks = c.txDeferredFKChecks[:c.savepoints[i].txDeferredFKChecksLen]
				}
				c.searchPath = append([]string(nil), c.savepoints[i].searchPath...)
				c.searchPathSet = c.savepoints[i].searchPathSet
				c.txHasLocalSearchPath = c.savepoints[i].hasLocalSearchPath
				c.savepoints = c.savepoints[:i+1]
				break
			}
		}
		return driver.RowsAffected(0), nil

	case sqlTxnControlReleaseSavepoint:
		if err := c.activeTx.ReleaseSavepoint(name); err != nil {
			return nil, err
		}
		for i := len(c.savepoints) - 1; i >= 0; i-- {
			if c.savepoints[i].name == name {
				c.savepoints = c.savepoints[:i]
				break
			}
		}
		return driver.RowsAffected(0), nil

	default:
		return nil, fmt.Errorf("%w: unknown savepoint control statement", ErrSyntax)
	}
}

func setStagedTemplateJSON(m *map[string]map[string][]byte, table string, id, rawJSON []byte) {
	if *m == nil {
		*m = make(map[string]map[string][]byte)
	}
	tbl := (*m)[table]
	if tbl == nil {
		tbl = make(map[string][]byte)
		(*m)[table] = tbl
	}
	tbl[string(id)] = append([]byte(nil), rawJSON...)
}

func deleteStagedTemplateJSON(m map[string]map[string][]byte, table string, id []byte) {
	if m == nil {
		return
	}
	if tbl := m[table]; tbl != nil {
		delete(tbl, string(id))
	}
}

func lookupStagedTemplateJSON(m map[string]map[string][]byte, table string, id []byte) ([]byte, bool) {
	if m == nil {
		return nil, false
	}
	if tbl := m[table]; tbl != nil {
		raw, ok := tbl[string(id)]
		return raw, ok
	}
	return nil, false
}

func extractJSONFieldsForTx(rawJSON []byte, paths []string, rowSchema *collections.RowSchema, out []query.Value) error {
	for i := range out {
		out[i] = query.MissingValue()
	}
	if len(paths) == 0 {
		return nil
	}
	dec := json.NewDecoder(strings.NewReader(string(rawJSON)))
	dec.UseNumber()
	root, err := decodeOrderedJSONValue(dec)
	if err != nil {
		return err
	}
	for i, path := range paths {
		v := lookupOrderedJSONPathValue(root, path)
		if rowSchema != nil {
			v = coerceRowSchemaQueryValue(rowSchema, path, v)
		}
		out[i] = v
	}
	return nil
}

func coerceRowSchemaQueryValue(schema *collections.RowSchema, path string, v query.Value) query.Value {
	if v.IsNullOrMissing() {
		return v
	}
	for _, col := range schema.Columns {
		if col.Name != path {
			continue
		}
		switch col.Type {
		case collections.RowColBytes:
			if v.Kind == query.KindString {
				if decoded, err := base64.StdEncoding.DecodeString(string(v.Bytes)); err == nil {
					return query.BytesValue(decoded)
				}
			}
		case collections.RowColUint64:
			if v.Kind == query.KindInt64 && v.I64 >= 0 {
				return query.Uint64Value(uint64(v.I64))
			}
		case collections.RowColJSON:
			if col.ArrayElementType != "" {
				return decodeStoredArrayLeaves(col.ArrayElementType, v)
			}
		case collections.RowColFloat64:
			switch v.Kind {
			case query.KindInt64:
				return query.Float64Value(float64(v.I64))
			case query.KindUint64:
				return query.Float64Value(float64(v.U64))
			}
		}
		break
	}
	return v
}

func decodeOrderedJSONValue(dec *json.Decoder) (query.Value, error) {
	tok, err := dec.Token()
	if err != nil {
		return query.Value{}, err
	}
	return decodeOrderedJSONToken(dec, tok)
}

func decodeOrderedJSONToken(dec *json.Decoder, tok json.Token) (query.Value, error) {
	switch x := tok.(type) {
	case nil:
		return query.NullValue(), nil
	case bool:
		return query.BoolValue(x), nil
	case string:
		return query.StringValue(x), nil
	case json.Number:
		if i64, err := x.Int64(); err == nil {
			return query.Int64Value(i64), nil
		}
		if u64, err := strconv.ParseUint(x.String(), 10, 64); err == nil {
			return query.Uint64Value(u64), nil
		}
		if f64, err := x.Float64(); err == nil {
			return query.Float64Value(f64), nil
		}
		return query.StringValue(x.String()), nil
	case float64:
		return query.Float64Value(x), nil
	case json.Delim:
		switch x {
		case '{':
			var pairs []query.Value
			for dec.More() {
				ktok, err := dec.Token()
				if err != nil {
					return query.Value{}, err
				}
				key, ok := ktok.(string)
				if !ok {
					return query.Value{}, fmt.Errorf("sql: expected JSON object key string, got %T", ktok)
				}
				val, err := decodeOrderedJSONValue(dec)
				if err != nil {
					return query.Value{}, err
				}
				pairs = append(pairs, query.StringValue(key), val)
			}
			endTok, err := dec.Token()
			if err != nil {
				return query.Value{}, err
			}
			if d, ok := endTok.(json.Delim); !ok || d != '}' {
				return query.Value{}, fmt.Errorf("sql: expected JSON object closing brace")
			}
			return query.ObjectValue(pairs), nil
		case '[':
			var elems []query.Value
			for dec.More() {
				elem, err := decodeOrderedJSONValue(dec)
				if err != nil {
					return query.Value{}, err
				}
				elems = append(elems, elem)
			}
			endTok, err := dec.Token()
			if err != nil {
				return query.Value{}, err
			}
			if d, ok := endTok.(json.Delim); !ok || d != ']' {
				return query.Value{}, fmt.Errorf("sql: expected JSON array closing bracket")
			}
			return query.ArrayValue(elems), nil
		default:
			return query.Value{}, fmt.Errorf("sql: unexpected JSON delimiter %q", x)
		}
	default:
		return anyToQueryValue(x), nil
	}
}

func lookupOrderedJSONPathValue(root query.Value, path string) query.Value {
	cur := root
	parts := strings.Split(path, ".")
	for _, p := range parts {
		if cur.Kind != query.KindObject {
			return query.MissingValue()
		}
		found := false
		var next query.Value
		for i := 0; i+1 < len(cur.Elems); i += 2 {
			if cur.Elems[i].AsString() == p {
				next = cur.Elems[i+1]
				found = true
			}
		}
		if !found {
			return query.MissingValue()
		}
		cur = next
	}
	return cur
}

func anyToQueryValue(v any) query.Value {
	switch x := v.(type) {
	case nil:
		return query.NullValue()
	case bool:
		return query.BoolValue(x)
	case json.Number:
		if i64, err := x.Int64(); err == nil {
			return query.Int64Value(i64)
		}
		if u64, err := strconv.ParseUint(x.String(), 10, 64); err == nil {
			return query.Uint64Value(u64)
		}
		if f64, err := x.Float64(); err == nil {
			return query.Float64Value(f64)
		}
		return query.StringValue(x.String())
	case float64:
		return query.Float64Value(x)
	case string:
		return query.StringValue(x)
	case []any:
		elems := make([]query.Value, len(x))
		for i, item := range x {
			elems[i] = anyToQueryValue(item)
		}
		return query.ArrayValue(elems)
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		pairs := make([]query.Value, 0, len(keys)*2)
		for _, k := range keys {
			pairs = append(pairs, query.StringValue(k), anyToQueryValue(x[k]))
		}
		return query.ObjectValue(pairs)
	default:
		if raw, err := json.Marshal(x); err == nil {
			return query.StringValue(string(raw))
		}
		return query.NullValue()
	}
}

func fillTupleFromScalarsForTx(
	col *collections.Collection,
	docFmt collections.DocumentFormat,
	doc []byte,
	paths []string,
	scalars []collections.ProjectedScalar,
	tuple []query.Value,
) error {
	var hasOther bool
	for i, s := range scalars {
		if s.Kind == collections.ProjectedScalarOther {
			hasOther = true
		} else {
			tuple[i] = query.ValueFromProjectedScalar(s)
		}
	}
	if !hasOther {
		return nil
	}
	var rawJSON []byte
	switch docFmt {
	case collections.DocumentFormatTemplateV1:
		mat, err := col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return err
		}
		defer func() { _ = mat.Close() }()
		rawJSON, err = mat.MaterializeJSONInto(nil, doc)
		if err != nil {
			return err
		}
	case collections.DocumentFormatBSON:
		var docD bson.D
		if err := bson.Unmarshal(doc, &docD); err != nil {
			return err
		}
		for i, s := range scalars {
			if s.Kind == collections.ProjectedScalarOther {
				v, err := lookupBSONPathValue(docD, paths[i])
				if err != nil {
					return err
				}
				tuple[i] = v
			}
		}
		return nil
	default:
		rawJSON = doc
	}
	dec := json.NewDecoder(strings.NewReader(string(rawJSON)))
	dec.UseNumber()
	root, err := decodeOrderedJSONValue(dec)
	if err != nil {
		return err
	}
	for i, s := range scalars {
		if s.Kind == collections.ProjectedScalarOther {
			tuple[i] = lookupOrderedJSONPathValue(root, paths[i])
		}
	}
	return nil
}

func lookupBSONPathValue(root any, path string) (query.Value, error) {
	var cur any = root
	parts := strings.Split(path, ".")
	for _, p := range parts {
		switch m := cur.(type) {
		case bson.M:
			next, exists := m[p]
			if !exists {
				return query.MissingValue(), nil
			}
			cur = next
		case bson.D:
			found := false
			for _, e := range m {
				if e.Key == p {
					cur = e.Value
					found = true
					break
				}
			}
			if !found {
				return query.MissingValue(), nil
			}
		default:
			return query.MissingValue(), nil
		}
	}
	return bsonAnyToQueryValue(cur)
}

func bsonAnyToQueryValue(v any) (query.Value, error) {
	switch x := v.(type) {
	case nil, bson.Undefined:
		return query.NullValue(), nil
	case bool:
		return query.BoolValue(x), nil
	case int32:
		return query.Int64Value(int64(x)), nil
	case int64:
		return query.Int64Value(x), nil
	case uint64:
		return query.Uint64Value(x), nil
	case float64:
		return query.Float64Value(x), nil
	case string:
		return query.StringValue(x), nil
	case bson.DateTime:
		return query.Int64Value(int64(x)), nil
	case bson.Binary:
		return query.BytesWithSubtypeValue(append([]byte(nil), x.Data...), x.Subtype), nil
	case bson.ObjectID:
		return query.ObjectIDValue([12]byte(x)), nil
	case bson.Decimal128:
		ds := x.String()
		if r, rok := new(big.Rat).SetString(ds); rok && r.IsInt() {
			if num := r.Num(); num.IsInt64() {
				return query.Int64Value(num.Int64()), nil
			}
			if num := r.Num(); num.IsUint64() {
				return query.Uint64Value(num.Uint64()), nil
			}
		}
		return query.Value{}, fmt.Errorf("%w: BSON Decimal128 %s is not an exact integer", query.ErrUnsupportedPlan, ds)
	case bson.A:
		elems := make([]query.Value, len(x))
		for i, item := range x {
			ev, err := bsonAnyToQueryValue(item)
			if err != nil {
				return query.Value{}, err
			}
			elems[i] = ev
		}
		return query.ArrayValue(elems), nil
	case bson.D:
		pairs := make([]query.Value, 0, len(x)*2)
		for _, e := range x {
			ev, err := bsonAnyToQueryValue(e.Value)
			if err != nil {
				return query.Value{}, err
			}
			pairs = append(pairs, query.StringValue(e.Key), ev)
		}
		return query.ObjectValue(pairs), nil
	case bson.M:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		pairs := make([]query.Value, 0, len(keys)*2)
		for _, k := range keys {
			ev, err := bsonAnyToQueryValue(x[k])
			if err != nil {
				return query.Value{}, err
			}
			pairs = append(pairs, query.StringValue(k), ev)
		}
		return query.ObjectValue(pairs), nil
	default:
		return query.Value{}, fmt.Errorf("%w: unsupported BSON type %T", query.ErrUnsupportedPlan, x)
	}
}

func (c *sqlConn) beginMVCC(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.activeTx != nil {
		return nil, fmt.Errorf("%w: nested transactions are not supported", ErrTransactionsUnsupported)
	}
	var txOpts collections.TransactionOptions
	txOpts.ReadOnly = opts.ReadOnly
	switch stdsql.IsolationLevel(opts.Isolation) {
	case stdsql.LevelDefault, stdsql.LevelSnapshot, stdsql.LevelRepeatableRead:
		// Snapshot isolation (default MVCC semantics).
		txOpts.Isolation = collections.IsolationRepeatableRead
	case stdsql.LevelReadCommitted:
		txOpts.Isolation = collections.IsolationReadCommitted
	case stdsql.LevelSerializable:
		txOpts.Isolation = collections.IsolationSerializable
	default:
		// Reject unsupported isolation levels fail-closed.
		return nil, fmt.Errorf("%w: isolation level %s is not supported", ErrTransactionsUnsupported, stdsql.IsolationLevel(opts.Isolation))
	}

	tx, err := c.connector.mgr.BeginTransaction(txOpts)
	if err != nil {
		return nil, err
	}
	c.activeTx = tx
	c.inReadOnlyTx = opts.ReadOnly
	c.txManagedByDriver = true
	return &sqlTx{
		conn:     c,
		tx:       tx,
		readOnly: opts.ReadOnly,
	}, nil
}

func (c *sqlConn) execSQLTxnControl(ctx context.Context, kind sqlTxnControlKind, args []driver.NamedValue) (driver.Result, error) {
	if len(args) != 0 {
		return nil, fmt.Errorf("%w: transaction control statement takes no arguments, got %d", ErrSyntax, len(args))
	}
	if c.txManagedByDriver {
		return nil, fmt.Errorf("%w: cannot execute SQL transaction control inside a driver-managed transaction", ErrTransactionsUnsupported)
	}

	switch kind {
	case sqlTxnControlBegin:
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if c.activeTx != nil {
			return nil, fmt.Errorf("%w: nested transactions are not supported", ErrTransactionsUnsupported)
		}
		tx, err := c.connector.mgr.BeginTransaction()
		if err != nil {
			return nil, err
		}
		c.activeTx = tx
		c.inReadOnlyTx = false
		c.txManagedByDriver = false
		return driver.RowsAffected(0), nil

	case sqlTxnControlCommit:
		if c.activeTx == nil {
			return nil, fmt.Errorf("%w: COMMIT with no active transaction", ErrTransactionsUnsupported)
		}
		if err := c.commitActiveTx(ctx, c.activeTx); err != nil {
			return nil, err
		}
		return driver.RowsAffected(0), nil

	case sqlTxnControlRollback:
		if c.activeTx == nil {
			return nil, fmt.Errorf("%w: ROLLBACK with no active transaction", ErrTransactionsUnsupported)
		}
		tx := c.activeTx
		if c.connector != nil {
			cleanupRolledBackSerialSequences(c.connector.mgr, tx)
		}
		unlock := c.detachTxDDLUnlock()
		defer releaseTxDDLUnlock(unlock)
		c.clearActiveTx(tx)
		if err := tx.Abort(); err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return driver.RowsAffected(0), nil

	default:
		return nil, fmt.Errorf("%w: unknown transaction control statement", ErrSyntax)
	}
}

func (c *sqlConn) refreshReadCommittedSnapshot() error {
	if c.activeTx == nil || c.activeTx.Isolation() != collections.IsolationReadCommitted {
		return nil
	}
	return c.activeTx.RefreshSnapshot()
}

// --- Transactional DML ---

func (c *sqlConn) execDMLASTInTx(ctx context.Context, stmt Stmt, args []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.inReadOnlyTx {
		return nil, ErrReadOnlyTransaction
	}
	switch stmt.(type) {
	case *TruncateTableStmt, *CreateViewStmt, *DropViewStmt, *CreateMaterializedViewStmt, *RefreshMaterializedViewStmt, *DropMaterializedViewStmt, *CommentStmt, *CreateFunctionStmt, *DropFunctionStmt, *CreateTriggerStmt, *DropTriggerStmt, *CreateTypeStmt, *DropTypeStmt, *CreateDomainStmt, *DropDomainStmt, *AlterTypeAddValueStmt, *CreateSchemaStmt, *DropSchemaStmt:
		return nil, fmt.Errorf("%w: DDL statements are not permitted inside a transaction", ErrTransactionsUnsupported)
	}
	if expected := stmtNumParams(stmt); expected >= 0 && len(args) != expected {
		return nil, fmt.Errorf("%w: expected %d statement arguments, got %d", ErrSyntax, expected, len(args))
	}
	params, err := convertNamedValues(args)
	if err != nil {
		return nil, err
	}
	if err := c.refreshReadCommittedSnapshot(); err != nil {
		return nil, err
	}

	switch s := stmt.(type) {
	case *SetConstraintsStmt:
		return c.execSetConstraints(ctx, s)

	case *InsertStmt:
		s, err = rewriteInsertForView(ctx, c.connector.mgr, s)
		if err != nil {
			return nil, err
		}
		var res driver.Result
		err = c.withTriggerStmtSavepoint(s.Table, func() error {
			prevIns, prevUpd := c.lastOnConflictInserted, c.lastOnConflictUpdated
			defer func() {
				c.lastOnConflictInserted, c.lastOnConflictUpdated = prevIns, prevUpd
			}()
			if len(s.Returning) > 0 {
				insStmt, _, mErr := c.materializeInsertSelectForTriggersInTx(ctx, s, params)
				if mErr != nil {
					return mErr
				}
				if err := c.fireInsertBeforeTriggersInTx(ctx, insStmt, int64(len(insStmt.Rows))); err != nil {
					return err
				}
				rows, err := c.execInsertReturningInTx(ctx, insStmt, params)
				if err != nil {
					return err
				}
				n, err := countAndCloseReturningRows(rows)
				if err != nil {
					return err
				}
				if err := c.fireInsertAfterTriggersInTx(ctx, insStmt, n, c.lastOnConflictInserted, c.lastOnConflictUpdated); err != nil {
					return err
				}
				res = driver.RowsAffected(n)
				return nil
			}
			if isReservedInternalCollection(s.Table) {
				return fmt.Errorf("treedb/sql: cannot INSERT into reserved collection %q", s.Table)
			}
			if err := c.acquireTxDDLReadLock(ctx); err != nil {
				return err
			}
			insStmt, selectColCount, sErr := c.materializeInsertSelectForTriggersInTx(ctx, s, params)
			if sErr != nil {
				return sErr
			}
			if err := c.fireInsertBeforeTriggersInTx(ctx, insStmt, int64(len(insStmt.Rows))); err != nil {
				return err
			}
			n, err := execInsertInTx(ctx, c, c.connector.mgr, c.activeTx, &c.stagedTemplateJSON, insStmt, params, selectColCount)
			if err != nil {
				return err
			}
			if err := c.fireInsertAfterTriggersInTx(ctx, insStmt, n, c.lastOnConflictInserted, c.lastOnConflictUpdated); err != nil {
				return err
			}
			res = driver.RowsAffected(n)
			return nil
		})
		return res, err

	case *UpdateStmt:
		s, err = rewriteUpdateForView(ctx, c.connector.mgr, s)
		if err != nil {
			return nil, err
		}
		updCols := updateAssignmentColumns(s.Assignments)
		var res driver.Result
		err = c.withTriggerStmtSavepoint(s.Table, func() error {
			if err := c.fireBeforeMutationTriggersInTx(ctx, s.Table, s.Alias, triggerEventUpdate, updCols, s.From, s.FromJoins, s.Where, params, args, 0); err != nil {
				return err
			}
			if len(s.Returning) > 0 {
				rows, err := c.execUpdateReturningInTx(ctx, s, params)
				if err != nil {
					return err
				}
				n, err := countAndCloseReturningRows(rows)
				if err != nil {
					return err
				}
				if err := c.fireTriggersInTx(ctx, s.Table, triggerTimingAfter, triggerEventUpdate, updCols, n); err != nil {
					return err
				}
				res = driver.RowsAffected(n)
				return nil
			}
			if isReservedInternalCollection(s.Table) {
				return fmt.Errorf("treedb/sql: cannot UPDATE reserved collection %q", s.Table)
			}
			if err := c.acquireTxDDLReadLock(ctx); err != nil {
				return err
			}
			n, err := execUpdateInTx(ctx, c, c.connector.mgr, c.activeTx, &c.stagedTemplateJSON, s, params, c.effectiveQueryOptsWithCtx(ctx))
			if err != nil {
				return err
			}
			if err := c.fireTriggersInTx(ctx, s.Table, triggerTimingAfter, triggerEventUpdate, updCols, n); err != nil {
				return err
			}
			res = driver.RowsAffected(n)
			return nil
		})
		return res, err

	case *DeleteStmt:
		s, err = rewriteDeleteForView(ctx, c.connector.mgr, s)
		if err != nil {
			return nil, err
		}
		var res driver.Result
		err = c.withTriggerStmtSavepoint(s.Table, func() error {
			if err := c.fireBeforeMutationTriggersInTx(ctx, s.Table, s.Alias, triggerEventDelete, nil, s.Using, s.UsingJoins, s.Where, params, args, 0); err != nil {
				return err
			}
			if len(s.Returning) > 0 {
				rows, err := c.execDeleteReturningInTx(ctx, s, params)
				if err != nil {
					return err
				}
				n, err := countAndCloseReturningRows(rows)
				if err != nil {
					return err
				}
				if err := c.fireTriggersInTx(ctx, s.Table, triggerTimingAfter, triggerEventDelete, nil, n); err != nil {
					return err
				}
				res = driver.RowsAffected(n)
				return nil
			}
			if isReservedInternalCollection(s.Table) {
				return fmt.Errorf("treedb/sql: cannot DELETE from reserved collection %q", s.Table)
			}
			if err := c.acquireTxDDLReadLock(ctx); err != nil {
				return err
			}
			n, err := execDeleteInTx(ctx, c, c.connector.mgr, c.activeTx, &c.stagedTemplateJSON, s, params, c.effectiveQueryOptsWithCtx(ctx))
			if err != nil {
				return err
			}
			if err := c.fireTriggersInTx(ctx, s.Table, triggerTimingAfter, triggerEventDelete, nil, n); err != nil {
				return err
			}
			res = driver.RowsAffected(n)
			return nil
		})
		return res, err

	case *CreateTableStmt:
		return c.execCreateTableInTx(ctx, s, params)

	case *DropTableStmt:
		return c.execDropTableInTx(ctx, s)

	case *CreateIndexStmt:
		return c.execCreateIndexInTx(ctx, s)

	case *DropIndexStmt:
		return c.execDropIndexInTx(ctx, s)

	case *AlterTableAddColumnStmt:
		return c.execAlterTableAddColumnInTx(ctx, s)

	case *AlterTableStmt:
		return c.execAlterTableInTx(ctx, s)

	default:
		return nil, fmt.Errorf("%w: Exec requires INSERT, UPDATE, DELETE, CREATE, or DROP", ErrSyntax)
	}
}

func (c *sqlConn) materializeSelectForInsertInTx(
	ctx context.Context,
	sel *SelectStmt,
	params []ParamValue,
) (int, [][]query.Value, error) {
	if sel.Explain {
		return 0, nil, fmt.Errorf("%w: EXPLAIN is not allowed in INSERT INTO ... SELECT", ErrUnsupportedSQL)
	}
	var rows driver.Rows
	var qErr error
	selIsPart, pErr := selectInvolvesPartitionedParent(c.connector.mgr, sel)
	if pErr != nil {
		return 0, nil, pErr
	}
	if sel.HasExtended || selIsPart || sel.From.Name == "" || sel.Join != nil || len(sel.ExtraJoins) > 0 || sel.Unnest != nil ||
		resolvesToVirtualCatalog(ctx, c.connector.mgr, sel.From.Name) ||
		(sel.Join != nil && resolvesToVirtualCatalog(ctx, c.connector.mgr, sel.Join.Table)) {
		rows, qErr = c.execExtendedSelectInTx(ctx, sel, params)
	} else {
		if _, metaErr := c.activeTx.Meta(sel.From.Name); metaErr != nil {
			if errors.Is(metaErr, collections.ErrCollectionNotFound) {
				if _, isView, vErr := lookupView(ctx, c.connector.mgr, sel.From.Name); vErr == nil && isView {
					rows, qErr = c.execExtendedSelectInTx(ctx, sel, params)
				} else {
					return 0, nil, metaErr
				}
			} else {
				return 0, nil, metaErr
			}
		} else {
			col := openCollectionOptionalInTx(c.connector.mgr, c.activeTx, sel.From.Name)
			cs, res, err := executeSelectInTx(ctx, col, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, sel, params, c.effectiveQueryOptsWithCtx(ctx))
			if err != nil {
				return 0, nil, err
			}
			rows = newQueryRows(cs, res)
		}
	}
	if qErr != nil {
		return 0, nil, qErr
	}
	return drainDriverRowsToQueryValues(rows)
}

func (c *sqlConn) execInsertReturningInTx(
	ctx context.Context,
	stmt *InsertStmt,
	params []ParamValue,
) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.inReadOnlyTx {
		return nil, ErrReadOnlyTransaction
	}
	if stmt.OnConflict != nil {
		if isPartitionedParentTable(c.connector.mgr, stmt.Table) {
			return nil, fmt.Errorf("%w: INSERT ... ON CONFLICT on partitioned table %q is not supported", ErrUnsupportedSQL, stmt.Table)
		}
		return c.execInsertOnConflictReturningInTx(ctx, stmt, params)
	}
	if err := validateReturningItems(stmt.Returning); err != nil {
		return nil, err
	}
	if isReservedInternalCollection(stmt.Table) {
		return nil, fmt.Errorf("treedb/sql: cannot INSERT into reserved collection %q", stmt.Table)
	}
	if err := c.acquireTxDDLReadLock(ctx); err != nil {
		return nil, err
	}
	budget := newMemBudget(c.effectiveQueryOptsWithCtx(ctx))
	selectColCount := -1
	effectiveStmt := stmt
	if stmt.Select != nil {
		colCount, selRows, err := c.materializeSelectForInsertInTx(ctx, stmt.Select, params)
		if err != nil {
			return nil, err
		}
		selectColCount = colCount
		copied := *stmt
		copied.Select = nil
		copied.Rows = valuesToLiteralExprRows(selRows)
		effectiveStmt = &copied
	}
	if partMeta, isPart, pErr := lookupPartitionedParent(c.connector.mgr, effectiveStmt.Table); pErr != nil {
		return nil, pErr
	} else if isPart {
		return c.execPartitionedInsertReturningInTx(ctx, partMeta, effectiveStmt, selectColCount, params)
	}
	meta, err := c.activeTx.Meta(effectiveStmt.Table)
	if err != nil {
		return nil, err
	}
	col := openCollectionOptionalInTx(c.connector.mgr, c.activeTx, effectiveStmt.Table)
	format := docFormatForTx(col, meta)
	dbName := DatabaseNameFromContext(ctx)
	if err := prevalidateReturningProjection(meta, effectiveStmt.Table, dbName, effectiveStmt.Returning, params); err != nil {
		return nil, err
	}

	if len(effectiveStmt.Columns) == 0 {
		schemaCols := DeclaredSchemaColumns(meta)
		if len(schemaCols) == 0 {
			return nil, fmt.Errorf("treedb/sql: positional INSERT INTO %q requires declared schema columns; specify an explicit column list", effectiveStmt.Table)
		}
		if selectColCount >= 0 && selectColCount > len(schemaCols) {
			return nil, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", effectiveStmt.Table, selectColCount, len(schemaCols))
		}
		for _, row := range effectiveStmt.Rows {
			if len(row) > len(schemaCols) {
				return nil, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", effectiveStmt.Table, len(row), len(schemaCols))
			}
		}
		copied := *effectiveStmt
		copied.Columns = schemaCols
		effectiveStmt = &copied
	} else if selectColCount >= 0 && selectColCount != len(effectiveStmt.Columns) {
		return nil, fmt.Errorf("%w: INSERT SELECT column count %d does not match target column count %d", ErrSyntax, selectColCount, len(effectiveStmt.Columns))
	}

	idColIdx, docColIdx, err := resolveInsertColumnLayout(meta, effectiveStmt)
	if err != nil {
		return nil, err
	}
	if len(effectiveStmt.Rows) == 0 {
		emptyTbl := buildEmptyReturningMemTable(meta, effectiveStmt.Table, dbName)
		emptyTbl.sessionLookup = SessionParamLookupFromContext(ctx)
		return projectReturningMemTable(emptyTbl, effectiveStmt.Returning, params, budget)
	}

	if meta.Options.RowSchema != nil {
		if docColIdx >= 0 {
			return nil, fmt.Errorf("%w: raw %q document insert is not supported on strict row-schema table %q; insert declared columns instead", ErrUnsupportedSQL, effectiveStmt.Columns[docColIdx], effectiveStmt.Table)
		}
		ids, rowValues, err := prepareInsertRowSchema(ctx, c.connector.mgr, col, meta.Options.RowSchema, effectiveStmt, params, idColIdx)
		if err != nil {
			return nil, err
		}
		src, err := buildReturningMemTableFromRowSchema(effectiveStmt.Table, meta.Options.RowSchema, ids, rowValues, dbName, budget)
		if err != nil {
			return nil, err
		}
		src.sessionLookup = SessionParamLookupFromContext(ctx)
		rows, err := projectReturningMemTable(src, effectiveStmt.Returning, params, budget)
		if err != nil {
			return nil, err
		}
		docs, rawJSONs, err := encodeRowSchemaValuesForTx(meta.Options.RowSchema, rowValues, format)
		if err != nil {
			return nil, err
		}
		if err := precheckTxInsertIDs(ctx, c.activeTx, effectiveStmt.Table, ids); err != nil {
			return nil, err
		}
		if len(meta.Options.RowSchema.CheckConstraints) > 0 {
			for _, rv := range rowValues {
				if err := validateCheckConstraintsOnRowValues(effectiveStmt.Table, meta.Options.RowSchema, rv); err != nil {
					return nil, err
				}
			}
		}
		runInsert := func() error {
			for i := range ids {
				if err := ctx.Err(); err != nil {
					rollbackStagedTxInserts(c.activeTx, c.stagedTemplateJSON, effectiveStmt.Table, ids[:i])
					return err
				}
				if _, err := c.activeTx.Insert(effectiveStmt.Table, ids[i], docs[i]); err != nil {
					rollbackStagedTxInserts(c.activeTx, c.stagedTemplateJSON, effectiveStmt.Table, ids[:i])
					return err
				}
				if format == collections.DocumentFormatTemplateV1 && len(rawJSONs) > i {
					setStagedTemplateJSON(&c.stagedTemplateJSON, effectiveStmt.Table, ids[i], rawJSONs[i])
				}
			}
			if len(meta.Options.RowSchema.ForeignKeys) > 0 {
				for _, rv := range rowValues {
					tuple := rowValuesToQueryTuple(meta.Options.RowSchema, rv)
					if err := c.validateChildFKsOnTupleInTx(ctx, c.activeTx, effectiveStmt.Table, meta.Options.RowSchema, tuple); err != nil {
						return err
					}
				}
			}
			return nil
		}
		if len(meta.Options.RowSchema.ForeignKeys) > 0 {
			if err := c.withStmtSavepoint(runInsert); err != nil {
				return nil, err
			}
		} else if err := runInsert(); err != nil {
			return nil, err
		}
		return rows, nil
	}

	ids, docs, err := prepareInsertDocsWithMgr(ctx, c.connector.mgr, effectiveStmt, params, format, idColIdx, docColIdx)
	if err != nil {
		return nil, err
	}
	for i := range ids {
		if len(ids[i]) == 0 {
			ids[i] = []byte(bson.NewObjectID().Hex())
		}
	}
	rawFmt := format
	if rawFmt == collections.DocumentFormatTemplateV1 {
		rawFmt = collections.DocumentFormatJSON
	}
	src, err := buildReturningMemTableFromRawDocs(meta, effectiveStmt.Table, ids, docs, rawFmt, dbName, budget)
	if err != nil {
		return nil, err
	}
	src.sessionLookup = SessionParamLookupFromContext(ctx)
	rows, err := projectReturningMemTable(src, effectiveStmt.Returning, params, budget)
	if err != nil {
		return nil, err
	}

	var rawJSONs [][]byte
	if format == collections.DocumentFormatTemplateV1 {
		rawJSONs = make([][]byte, len(docs))
		for i, rawJSON := range docs {
			rawJSONs[i] = rawJSON
			var enc collections.TemplateV1Encoder
			b, err := enc.EncodeDocumentJSON(rawJSON)
			if err != nil {
				return nil, err
			}
			docs[i] = b
		}
	}
	if err := precheckTxInsertIDs(ctx, c.activeTx, effectiveStmt.Table, ids); err != nil {
		return nil, err
	}
	for i := range ids {
		if err := ctx.Err(); err != nil {
			rollbackStagedTxInserts(c.activeTx, c.stagedTemplateJSON, effectiveStmt.Table, ids[:i])
			return nil, err
		}
		if _, err := c.activeTx.Insert(effectiveStmt.Table, ids[i], docs[i]); err != nil {
			rollbackStagedTxInserts(c.activeTx, c.stagedTemplateJSON, effectiveStmt.Table, ids[:i])
			return nil, err
		}
		if format == collections.DocumentFormatTemplateV1 && len(rawJSONs) > i {
			setStagedTemplateJSON(&c.stagedTemplateJSON, effectiveStmt.Table, ids[i], rawJSONs[i])
		}
	}
	return rows, nil
}

func (c *sqlConn) execUpdateReturningInTx(
	ctx context.Context,
	stmt *UpdateStmt,
	params []ParamValue,
) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.inReadOnlyTx {
		return nil, ErrReadOnlyTransaction
	}
	if err := validateReturningItems(stmt.Returning); err != nil {
		return nil, err
	}
	if isReservedInternalCollection(stmt.Table) {
		return nil, fmt.Errorf("treedb/sql: cannot UPDATE reserved collection %q", stmt.Table)
	}
	if err := c.acquireTxDDLReadLock(ctx); err != nil {
		return nil, err
	}
	if partMeta, isPart, pErr := lookupPartitionedParent(c.connector.mgr, stmt.Table); pErr != nil {
		return nil, pErr
	} else if isPart {
		return c.execPartitionedUpdateReturningInTx(ctx, partMeta, stmt, params)
	}
	meta, err := c.activeTx.Meta(stmt.Table)
	if err != nil {
		return nil, err
	}
	col := openCollectionOptionalInTx(c.connector.mgr, c.activeTx, stmt.Table)
	format := docFormatForTx(col, meta)
	qOpts := c.effectiveQueryOptsWithCtx(ctx)
	budget := newMemBudget(qOpts)

	var (
		ids        [][]byte
		singleOps  []compiledUpdateOp
		perRowOps  [][]compiledUpdateOp
		joinRes    *multiDMLJoinResult
		rowIndices []int
	)
	if stmt.From != nil {
		txLoader := func(loadCtx context.Context, loadCol *collections.Collection, name, alias string, b *memBudget) (*memTable, error) {
			return loadCollectionToMemTableInTx(loadCtx, loadCol, c.activeTx, c.stagedTemplateJSON, name, alias, qOpts, b)
		}
		var err error
		joinRes, err = evalMultiDMLJoin(ctx, c.connector.mgr, stmt.Table, stmt.Alias, stmt.From, stmt.FromJoins, stmt.Where, params, qOpts, budget, txLoader)
		if err != nil {
			return nil, err
		}
		perRowOps, err = evalMultiUpdateOps(joinRes, stmt.Assignments, params, meta.Options.RowSchema)
		if err != nil {
			return nil, err
		}
		for _, rowOps := range perRowOps {
			if err := validateUpdateOpsEnumColumns(ctx, c.connector.mgr, stmt.Table, rowOps); err != nil {
				return nil, err
			}
		}
		ids = joinRes.matchedIDs
	} else {
		if err := prevalidateReturningProjectionWithAlias(meta, stmt.Table, stmt.Alias, DatabaseNameFromContext(ctx), stmt.Returning, params); err != nil {
			return nil, err
		}
		var err error
		singleOps, err = compileUpdateOpsWithMgr(ctx, stmt.Assignments, params, meta.Options.RowSchema, c.connector.mgr, stmt.Table)
		if err != nil {
			return nil, err
		}
		if pointID, ok, err := extractPointIDPredicateForSchema(stmt.Where, params, meta.Options.RowSchema, stmt.Table, dmlTargetAlias(stmt.Table, stmt.Alias)); err != nil {
			return nil, err
		} else if ok {
			ids = [][]byte{pointID}
		} else {
			ids, err = resolveMatchingIDsInTx(ctx, col, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, stmt.Table, stmt.Alias, stmt.Where, params, qOpts)
			if err != nil {
				return nil, err
			}
		}
	}

	type pendingTxUpdate struct {
		id          []byte
		newID       []byte
		original    []byte
		replacement []byte
		prevRawJSON []byte
		hadPrevRaw  bool
		newRawJSON  []byte
		changed     bool
	}
	pending := make([]pendingTxUpdate, 0, len(ids))
	matchedIDs := make([][]byte, 0, len(ids))
	postDocs := make([][]byte, 0, len(ids))
	if joinRes != nil {
		rowIndices = make([]int, 0, len(ids))
	}
	for i, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		cur, found, err := c.activeTx.GetInto(stmt.Table, id, nil)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		rowOps := singleOps
		if joinRes != nil {
			rowOps = perRowOps[i]
		}
		stagedRaw, hasStagedRaw := lookupStagedTemplateJSON(c.stagedTemplateJSON, stmt.Table, id)
		repl, patchedJSON, changed, err := patchDocBytesWithGeneratedCols(ctx, c.connector.mgr, col, meta.Options.RowSchema, stmt.Table, id, format, cur, stagedRaw, hasStagedRaw, rowOps)
		if err != nil {
			return nil, err
		}
		newID := id
		if updateAssignmentsTouchPrimaryKey(meta.Options.RowSchema, stmt.Assignments) && changed && meta.Options.RowSchema != nil {
			schema := meta.Options.RowSchema
			nt, err := extractSchemaTupleFromTxDoc(col, format, repl, patchedJSON, len(patchedJSON) > 0, id, schema)
			if err != nil {
				return nil, err
			}
			pkCol, pkIdx, ok := rowSchemaPKColWithIndex(schema)
			if !ok {
				return nil, fmt.Errorf("%w: primary key column not found on %q", ErrUnsupportedSQL, stmt.Table)
			}
			if nt[pkIdx].IsNullOrMissing() {
				return nil, fmt.Errorf("treedb/sql: primary key column %q cannot be NULL", pkCol.Name)
			}
			rv, err := queryValueToRowValue(nt[pkIdx], pkCol.Type)
			if err != nil {
				return nil, err
			}
			newID, err = EncodeRowPrimaryKeyID(pkCol, rv)
			if err != nil {
				return nil, err
			}
		}
		if err := budget.addBytes(int64(len(newID)) + 24); err != nil {
			return nil, err
		}
		postDoc := cur
		if changed {
			postDoc = repl
		}
		pending = append(pending, pendingTxUpdate{
			id:          id,
			newID:       newID,
			original:    cur,
			replacement: repl,
			prevRawJSON: stagedRaw,
			hadPrevRaw:  hasStagedRaw,
			newRawJSON:  patchedJSON,
			changed:     changed,
		})
		matchedIDs = append(matchedIDs, newID)
		postDocs = append(postDocs, postDoc)
		if joinRes != nil {
			rowIndices = append(rowIndices, i)
		}
	}

	// Build and project RETURNING rows BEFORE staging any tx mutations so
	// memory-budget or runtime expression errors leave zero partial writes.
	src, err := buildReturningMemTableFromStoredDocs(ctx, col, meta, stmt.Table, matchedIDs, postDocs, format, budget)
	if err != nil {
		return nil, err
	}
	if joinRes != nil {
		src = attachFromColsForReturning(src, stmt.Table, stmt.Alias, joinRes, rowIndices)
	} else {
		registerReturningTableAlias(src, stmt.Alias)
	}
	rows, err := projectReturningMemTable(src, stmt.Returning, params, budget)
	if err != nil {
		return nil, err
	}

	rollbackUpdates := func(limit int) {
		for j := limit - 1; j >= 0; j-- {
			if pending[j].changed {
				_, _ = c.activeTx.Replace(stmt.Table, pending[j].id, pending[j].original)
				if format == collections.DocumentFormatTemplateV1 {
					if pending[j].hadPrevRaw {
						setStagedTemplateJSON(&c.stagedTemplateJSON, stmt.Table, pending[j].id, pending[j].prevRawJSON)
					} else {
						deleteStagedTemplateJSON(c.stagedTemplateJSON, stmt.Table, pending[j].id)
					}
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	hasConstraints := c.tableHasConstraintsInTx(c.activeTx, stmt.Table, true)
	touchesPK := updateAssignmentsTouchPrimaryKey(meta.Options.RowSchema, stmt.Assignments)
	var (
		oldTuples [][]query.Value
		newTuples [][]query.Value
	)
	if hasConstraints && meta.Options.RowSchema != nil {
		schema := meta.Options.RowSchema
		oldTuples = make([][]query.Value, len(pending))
		newTuples = make([][]query.Value, len(pending))
		for i, pu := range pending {
			ot, err := extractSchemaTupleFromTxDoc(col, format, pu.original, pu.prevRawJSON, pu.hadPrevRaw, pu.id, schema)
			if err != nil {
				return nil, err
			}
			oldTuples[i] = ot
			if pu.changed {
				nt, err := extractSchemaTupleFromTxDoc(col, format, pu.replacement, pu.newRawJSON, len(pu.newRawJSON) > 0, pu.newID, schema)
				if err != nil {
					return nil, err
				}
				if err := validateCheckConstraintsOnTuple(stmt.Table, schema, nt); err != nil {
					return nil, err
				}
				newTuples[i] = nt
			} else {
				if err := validateCheckConstraintsOnTuple(stmt.Table, schema, ot); err != nil {
					return nil, err
				}
				newTuples[i] = ot
			}
		}
	}
	runUpdate := func() error {
		if touchesPK {
			for _, pu := range pending {
				if pu.changed && string(pu.newID) != string(pu.id) {
					if _, err := c.activeTx.Delete(stmt.Table, pu.id); err != nil {
						return err
					}
					if format == collections.DocumentFormatTemplateV1 {
						deleteStagedTemplateJSON(c.stagedTemplateJSON, stmt.Table, pu.id)
					}
				}
			}
		}
		for i, pu := range pending {
			if pu.changed {
				if touchesPK && string(pu.newID) != string(pu.id) {
					if _, err := c.activeTx.Insert(stmt.Table, pu.newID, pu.replacement); err != nil {
						return err
					}
					if format == collections.DocumentFormatTemplateV1 {
						if len(pu.newRawJSON) > 0 {
							setStagedTemplateJSON(&c.stagedTemplateJSON, stmt.Table, pu.newID, pu.newRawJSON)
						} else {
							deleteStagedTemplateJSON(c.stagedTemplateJSON, stmt.Table, pu.newID)
						}
					}
				} else {
					if _, err := c.activeTx.Replace(stmt.Table, pu.id, pu.replacement); err != nil {
						rollbackUpdates(i)
						return err
					}
					if format == collections.DocumentFormatTemplateV1 {
						if len(pu.newRawJSON) > 0 {
							setStagedTemplateJSON(&c.stagedTemplateJSON, stmt.Table, pu.id, pu.newRawJSON)
						} else {
							deleteStagedTemplateJSON(c.stagedTemplateJSON, stmt.Table, pu.id)
						}
					}
				}
			}
		}
		if hasConstraints && meta.Options.RowSchema != nil {
			schema := meta.Options.RowSchema
			var parentChanges []parentRowChange
			for i := range pending {
				if err := c.validateChildFKsOnTupleInTx(ctx, c.activeTx, stmt.Table, schema, newTuples[i]); err != nil {
					return err
				}
				if pending[i].changed {
					parentChanges = append(parentChanges, parentRowChange{oldTuple: oldTuples[i], newTuple: newTuples[i]})
				}
			}
			if len(parentChanges) > 0 {
				if err := c.enforceParentUpdateFKsInTx(ctx, c.activeTx, stmt.Table, schema, parentChanges, nil); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if hasConstraints || touchesPK {
		if err := c.withStmtSavepoint(runUpdate); err != nil {
			return nil, err
		}
	} else if err := runUpdate(); err != nil {
		return nil, err
	}
	return rows, nil
}

func (c *sqlConn) execDeleteReturningInTx(
	ctx context.Context,
	stmt *DeleteStmt,
	params []ParamValue,
) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.inReadOnlyTx {
		return nil, ErrReadOnlyTransaction
	}
	if err := validateReturningItems(stmt.Returning); err != nil {
		return nil, err
	}
	if isReservedInternalCollection(stmt.Table) {
		return nil, fmt.Errorf("treedb/sql: cannot DELETE from reserved collection %q", stmt.Table)
	}
	if err := c.acquireTxDDLReadLock(ctx); err != nil {
		return nil, err
	}
	if partMeta, isPart, pErr := lookupPartitionedParent(c.connector.mgr, stmt.Table); pErr != nil {
		return nil, pErr
	} else if isPart {
		return c.execPartitionedDeleteReturningInTx(ctx, partMeta, stmt, params)
	}
	meta, err := c.activeTx.Meta(stmt.Table)
	if err != nil {
		return nil, err
	}
	col := openCollectionOptionalInTx(c.connector.mgr, c.activeTx, stmt.Table)
	format := docFormatForTx(col, meta)
	qOpts := c.effectiveQueryOptsWithCtx(ctx)
	budget := newMemBudget(qOpts)

	var (
		ids        [][]byte
		joinRes    *multiDMLJoinResult
		rowIndices []int
	)
	if stmt.Using != nil {
		txLoader := func(loadCtx context.Context, loadCol *collections.Collection, name, alias string, b *memBudget) (*memTable, error) {
			return loadCollectionToMemTableInTx(loadCtx, loadCol, c.activeTx, c.stagedTemplateJSON, name, alias, qOpts, b)
		}
		var err error
		joinRes, err = evalMultiDMLJoin(ctx, c.connector.mgr, stmt.Table, stmt.Alias, stmt.Using, stmt.UsingJoins, stmt.Where, params, qOpts, budget, txLoader)
		if err != nil {
			return nil, err
		}
		ids = joinRes.matchedIDs
	} else {
		if err := prevalidateReturningProjectionWithAlias(meta, stmt.Table, stmt.Alias, DatabaseNameFromContext(ctx), stmt.Returning, params); err != nil {
			return nil, err
		}
		if pointID, ok, err := extractPointIDPredicateForSchema(stmt.Where, params, meta.Options.RowSchema, stmt.Table, dmlTargetAlias(stmt.Table, stmt.Alias)); err != nil {
			return nil, err
		} else if ok {
			ids = [][]byte{pointID}
		} else {
			ids, err = resolveMatchingIDsInTx(ctx, col, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, stmt.Table, stmt.Alias, stmt.Where, params, qOpts)
			if err != nil {
				return nil, err
			}
		}
	}

	type pendingTxDelete struct {
		id          []byte
		original    []byte
		prevRawJSON []byte
		hadPrevRaw  bool
		deleted     bool
	}
	pending := make([]pendingTxDelete, 0, len(ids))
	matchedIDs := make([][]byte, 0, len(ids))
	origDocs := make([][]byte, 0, len(ids))
	if joinRes != nil {
		rowIndices = make([]int, 0, len(ids))
	}
	for i, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		cur, found, err := c.activeTx.GetInto(stmt.Table, id, nil)
		if err != nil {
			return nil, err
		}
		if !found {
			continue
		}
		if err := budget.addBytes(int64(len(id)) + 24); err != nil {
			return nil, err
		}
		prevRaw, hadPrev := lookupStagedTemplateJSON(c.stagedTemplateJSON, stmt.Table, id)
		pending = append(pending, pendingTxDelete{
			id:          id,
			original:    cur,
			prevRawJSON: prevRaw,
			hadPrevRaw:  hadPrev,
		})
		matchedIDs = append(matchedIDs, id)
		origDocs = append(origDocs, cur)
		if joinRes != nil {
			rowIndices = append(rowIndices, i)
		}
	}

	// Build and project RETURNING rows BEFORE staging any deletes so
	// memory-budget or runtime expression errors leave zero partial deletes.
	src, err := buildReturningMemTableFromStoredDocs(ctx, col, meta, stmt.Table, matchedIDs, origDocs, format, budget)
	if err != nil {
		return nil, err
	}
	if joinRes != nil {
		src = attachFromColsForReturning(src, stmt.Table, stmt.Alias, joinRes, rowIndices)
	} else {
		registerReturningTableAlias(src, stmt.Alias)
	}
	rows, err := projectReturningMemTable(src, stmt.Returning, params, budget)
	if err != nil {
		return nil, err
	}

	rollbackDeletes := func(limit int) {
		for j := limit - 1; j >= 0; j-- {
			if pending[j].deleted {
				_, _ = c.activeTx.Insert(stmt.Table, pending[j].id, pending[j].original)
				if pending[j].hadPrevRaw {
					setStagedTemplateJSON(&c.stagedTemplateJSON, stmt.Table, pending[j].id, pending[j].prevRawJSON)
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	hasConstraints := c.tableHasConstraintsInTx(c.activeTx, stmt.Table, true)
	var deletedTuples [][]query.Value
	if hasConstraints && meta.Options.RowSchema != nil && len(pending) > 0 {
		schema := meta.Options.RowSchema
		deletedTuples = make([][]query.Value, 0, len(pending))
		for _, pd := range pending {
			dt, err := extractSchemaTupleFromTxDoc(col, format, pd.original, pd.prevRawJSON, pd.hadPrevRaw, pd.id, schema)
			if err != nil {
				return nil, err
			}
			deletedTuples = append(deletedTuples, dt)
		}
	}
	runDelete := func() error {
		var actualDeleted [][]query.Value
		for i := range pending {
			deleted, err := c.activeTx.Delete(stmt.Table, pending[i].id)
			if err != nil {
				rollbackDeletes(i)
				return err
			}
			if deleted {
				pending[i].deleted = true
				deleteStagedTemplateJSON(c.stagedTemplateJSON, stmt.Table, pending[i].id)
				if i < len(deletedTuples) {
					actualDeleted = append(actualDeleted, deletedTuples[i])
				}
			}
		}
		if hasConstraints && meta.Options.RowSchema != nil && len(actualDeleted) > 0 {
			if err := c.enforceParentDeleteFKsInTx(ctx, c.activeTx, stmt.Table, meta.Options.RowSchema, actualDeleted, nil); err != nil {
				return err
			}
		}
		return nil
	}
	if hasConstraints {
		if err := c.withStmtSavepoint(runDelete); err != nil {
			return nil, err
		}
	} else if err := runDelete(); err != nil {
		return nil, err
	}
	return rows, nil
}

func execInsertInTx(
	ctx context.Context,
	conn *sqlConn,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON *map[string]map[string][]byte,
	stmt *InsertStmt,
	params []ParamValue,
	selectColCount int,
) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if partMeta, isPart, pErr := lookupPartitionedParent(mgr, stmt.Table); pErr != nil {
		return 0, pErr
	} else if isPart {
		return execPartitionedInsertInTx(ctx, conn, mgr, tx, stagedTemplateJSON, partMeta, stmt, params, selectColCount)
	}
	if stmt.OnConflict != nil {
		return execInsertOnConflictInTx(ctx, conn, mgr, tx, stagedTemplateJSON, stmt, params, selectColCount)
	}
	meta, err := tx.Meta(stmt.Table)
	if err != nil {
		return 0, err
	}
	col := openCollectionOptionalInTx(mgr, tx, stmt.Table)
	format := docFormatForTx(col, meta)

	effectiveStmt := stmt
	if len(stmt.Columns) == 0 {
		schemaCols := DeclaredSchemaColumns(meta)
		if len(schemaCols) == 0 {
			return 0, fmt.Errorf("treedb/sql: positional INSERT INTO %q requires declared schema columns; specify an explicit column list", stmt.Table)
		}
		if selectColCount >= 0 && selectColCount > len(schemaCols) {
			return 0, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", stmt.Table, selectColCount, len(schemaCols))
		}
		for _, row := range stmt.Rows {
			if len(row) > len(schemaCols) {
				return 0, fmt.Errorf("treedb/sql: INSERT into %q has more expressions (%d) than target columns (%d)", stmt.Table, len(row), len(schemaCols))
			}
		}
		copied := *stmt
		copied.Columns = schemaCols
		effectiveStmt = &copied
	} else if selectColCount >= 0 && selectColCount != len(stmt.Columns) {
		return 0, fmt.Errorf("%w: INSERT SELECT column count %d does not match target column count %d", ErrSyntax, selectColCount, len(stmt.Columns))
	}
	stmt = effectiveStmt

	idColIdx, docColIdx, err := resolveInsertColumnLayout(meta, stmt)
	if err != nil {
		return 0, err
	}
	if len(stmt.Rows) == 0 {
		return 0, nil
	}

	if meta.Options.RowSchema != nil {
		if docColIdx >= 0 {
			return 0, fmt.Errorf("%w: raw %q document insert is not supported on strict row-schema table %q; insert declared columns instead", ErrUnsupportedSQL, stmt.Columns[docColIdx], stmt.Table)
		}
		ids, rowValues, err := prepareInsertRowSchema(ctx, mgr, col, meta.Options.RowSchema, stmt, params, idColIdx)
		if err != nil {
			return 0, err
		}
		docs, rawJSONs, err := encodeRowSchemaValuesForTx(meta.Options.RowSchema, rowValues, format)
		if err != nil {
			return 0, err
		}
		// Pre-validate all IDs before staging any row so a mid-statement
		// duplicate or existing-key failure leaves zero partial writes staged.
		if err := precheckTxInsertIDs(ctx, tx, stmt.Table, ids); err != nil {
			return 0, err
		}
		if len(meta.Options.RowSchema.CheckConstraints) > 0 {
			for _, rv := range rowValues {
				if err := validateCheckConstraintsOnRowValues(stmt.Table, meta.Options.RowSchema, rv); err != nil {
					return 0, err
				}
			}
		}
		var inserted int64
		runInsert := func() error {
			for i := range ids {
				if err := ctx.Err(); err != nil {
					rollbackStagedTxInserts(tx, *stagedTemplateJSON, stmt.Table, ids[:i])
					return err
				}
				if _, err := tx.Insert(stmt.Table, ids[i], docs[i]); err != nil {
					rollbackStagedTxInserts(tx, *stagedTemplateJSON, stmt.Table, ids[:i])
					return err
				}
				if format == collections.DocumentFormatTemplateV1 && len(rawJSONs) > i {
					setStagedTemplateJSON(stagedTemplateJSON, stmt.Table, ids[i], rawJSONs[i])
				}
				inserted++
			}
			if conn != nil && len(meta.Options.RowSchema.ForeignKeys) > 0 {
				for _, rv := range rowValues {
					tuple := rowValuesToQueryTuple(meta.Options.RowSchema, rv)
					if err := conn.validateChildFKsOnTupleInTx(ctx, tx, stmt.Table, meta.Options.RowSchema, tuple); err != nil {
						return err
					}
				}
			}
			return nil
		}
		if conn != nil && len(meta.Options.RowSchema.ForeignKeys) > 0 {
			if err := conn.withStmtSavepoint(runInsert); err != nil {
				return 0, err
			}
		} else if err := runInsert(); err != nil {
			return 0, err
		}
		return inserted, nil
	}

	ids, docs, err := prepareInsertDocsWithMgr(ctx, mgr, stmt, params, format, idColIdx, docColIdx)
	if err != nil {
		return 0, err
	}

	var rawJSONs [][]byte
	if format == collections.DocumentFormatTemplateV1 {
		rawJSONs = make([][]byte, len(docs))
		for i, rawJSON := range docs {
			rawJSONs[i] = rawJSON
			// Use a fresh encoder per staged document so every staged TD1I
			// carries its own template definition independently of later
			// in-transaction deletes/updates to earlier rows.
			var enc collections.TemplateV1Encoder
			b, err := enc.EncodeDocumentJSON(rawJSON)
			if err != nil {
				return 0, err
			}
			docs[i] = b
		}
	}

	for i := range ids {
		if len(ids[i]) == 0 {
			ids[i] = []byte(bson.NewObjectID().Hex())
		}
	}
	if err := precheckTxInsertIDs(ctx, tx, stmt.Table, ids); err != nil {
		return 0, err
	}

	var inserted int64
	for i := range ids {
		if err := ctx.Err(); err != nil {
			rollbackStagedTxInserts(tx, *stagedTemplateJSON, stmt.Table, ids[:i])
			return 0, err
		}
		if _, err := tx.Insert(stmt.Table, ids[i], docs[i]); err != nil {
			rollbackStagedTxInserts(tx, *stagedTemplateJSON, stmt.Table, ids[:i])
			return 0, err
		}
		if format == collections.DocumentFormatTemplateV1 && len(rawJSONs) > i {
			setStagedTemplateJSON(stagedTemplateJSON, stmt.Table, ids[i], rawJSONs[i])
		}
		inserted++
	}
	return inserted, nil
}

func precheckTxInsertIDs(ctx context.Context, tx *collections.Transaction, table string, ids [][]byte) error {
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		key := string(id)
		if _, dup := seen[key]; dup {
			return collections.ErrDocumentExists
		}
		seen[key] = struct{}{}
		_, found, err := tx.GetInto(table, id, nil)
		if err != nil {
			return err
		}
		if found {
			return collections.ErrDocumentExists
		}
	}
	return nil
}

func rollbackStagedTxInserts(tx *collections.Transaction, stagedTemplateJSON map[string]map[string][]byte, table string, ids [][]byte) {
	for i := len(ids) - 1; i >= 0; i-- {
		_, _ = tx.Delete(table, ids[i])
		deleteStagedTemplateJSON(stagedTemplateJSON, table, ids[i])
	}
}

func encodeRowSchemaValuesForTx(schema *collections.RowSchema, rows [][]collections.RowValue, format collections.DocumentFormat) ([][]byte, [][]byte, error) {
	docs := make([][]byte, len(rows))
	var rawJSONs [][]byte
	if format == collections.DocumentFormatTemplateV1 {
		rawJSONs = make([][]byte, len(rows))
	}
	for ri, cells := range rows {
		m := make(map[string]any, len(schema.Columns))
		for ci, col := range schema.Columns {
			rv := cells[ci]
			if rv.IsNull {
				m[col.Name] = nil
				continue
			}
			switch col.Type {
			case collections.RowColInt64:
				m[col.Name] = rv.Int64
			case collections.RowColUint64:
				m[col.Name] = rv.Uint64
			case collections.RowColFloat64:
				m[col.Name] = rv.Float64
			case collections.RowColBool:
				m[col.Name] = rv.Bool
			case collections.RowColString:
				m[col.Name] = rv.String
			case collections.RowColBytes:
				if rv.Bytes == nil {
					m[col.Name] = []byte{}
				} else {
					m[col.Name] = rv.Bytes
				}
			case collections.RowColJSON:
				m[col.Name] = json.RawMessage(rv.Bytes)
			case collections.RowColFloat32Vector:
				m[col.Name] = rv.Float32Vector
			default:
				return nil, nil, fmt.Errorf("treedb/sql: unsupported row_schema type %q for column %q", col.Type, col.Name)
			}
		}
		raw, err := encodeMapForFormat(m, format)
		if err != nil {
			return nil, nil, err
		}
		if format == collections.DocumentFormatTemplateV1 {
			rawJSONs[ri] = raw
			fields := make([]string, len(schema.Columns))
			vals := make([]any, len(schema.Columns))
			for ci, col := range schema.Columns {
				fields[ci] = col.Name
				vals[ci] = m[col.Name]
				if col.Type == collections.RowColJSON {
					if rawMsg, ok := vals[ci].(json.RawMessage); ok {
						var parsed any
						dec := json.NewDecoder(strings.NewReader(string(rawMsg)))
						dec.UseNumber()
						if decErr := dec.Decode(&parsed); decErr == nil {
							vals[ci] = parsed
						}
					}
				}
			}
			var enc collections.TemplateV1Encoder
			raw, err = enc.EncodeDocument(fields, vals)
			if err != nil {
				return nil, nil, err
			}
		}
		docs[ri] = raw
	}
	return docs, rawJSONs, nil
}

func execUpdateInTx(
	ctx context.Context,
	conn *sqlConn,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON *map[string]map[string][]byte,
	stmt *UpdateStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if partMeta, isPart, pErr := lookupPartitionedParent(mgr, stmt.Table); pErr != nil {
		return 0, pErr
	} else if isPart {
		return execPartitionedUpdateInTx(ctx, conn, mgr, tx, stagedTemplateJSON, partMeta, stmt, params, qOpts)
	}
	meta, err := tx.Meta(stmt.Table)
	if err != nil {
		return 0, err
	}
	col := openCollectionOptionalInTx(mgr, tx, stmt.Table)
	format := docFormatForTx(col, meta)
	hasConstraints := conn != nil && conn.tableHasConstraintsInTx(tx, stmt.Table, true)
	touchesPK := updateAssignmentsTouchPrimaryKey(meta.Options.RowSchema, stmt.Assignments)

	var (
		ids       [][]byte
		singleOps []compiledUpdateOp
		perRowOps [][]compiledUpdateOp
	)
	if stmt.From != nil {
		budget := newMemBudget(qOpts)
		txLoader := func(loadCtx context.Context, loadCol *collections.Collection, name, alias string, b *memBudget) (*memTable, error) {
			return loadCollectionToMemTableInTx(loadCtx, loadCol, tx, *stagedTemplateJSON, name, alias, qOpts, b)
		}
		joinRes, err := evalMultiDMLJoin(ctx, mgr, stmt.Table, stmt.Alias, stmt.From, stmt.FromJoins, stmt.Where, params, qOpts, budget, txLoader)
		if err != nil {
			return 0, err
		}
		perRowOps, err = evalMultiUpdateOps(joinRes, stmt.Assignments, params, meta.Options.RowSchema)
		if err != nil {
			return 0, err
		}
		for _, rowOps := range perRowOps {
			if err := validateUpdateOpsEnumColumns(ctx, mgr, stmt.Table, rowOps); err != nil {
				return 0, err
			}
		}
		ids = joinRes.matchedIDs
	} else {
		var err error
		singleOps, err = compileUpdateOpsWithMgr(ctx, stmt.Assignments, params, meta.Options.RowSchema, mgr, stmt.Table)
		if err != nil {
			return 0, err
		}

		// Fast path: WHERE _id = ? or WHERE <pk_col> = ?
		if !hasConstraints && !touchesPK {
			if pointID, ok, err := extractPointIDPredicateForSchema(stmt.Where, params, meta.Options.RowSchema, stmt.Table, dmlTargetAlias(stmt.Table, stmt.Alias)); err != nil {
				return 0, err
			} else if ok {
				var newRawJSON []byte
				stagedRaw, hasStagedRaw := lookupStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, pointID)
				matched, changed, err := tx.Update(stmt.Table, pointID, func(current []byte) ([]byte, bool, error) {
					repl, patchedJSON, chg, pErr := patchDocBytesWithGeneratedCols(ctx, mgr, col, meta.Options.RowSchema, stmt.Table, pointID, format, current, stagedRaw, hasStagedRaw, singleOps)
					if pErr == nil && chg {
						newRawJSON = patchedJSON
					}
					return repl, chg, pErr
				})
				if err != nil {
					return 0, err
				}
				if matched && changed && format == collections.DocumentFormatTemplateV1 {
					if len(newRawJSON) > 0 {
						setStagedTemplateJSON(stagedTemplateJSON, stmt.Table, pointID, newRawJSON)
					} else {
						deleteStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, pointID)
					}
				}
				if matched {
					return 1, nil
				}
				return 0, nil
			}
		}

		// General WHERE: resolve matching _ids from the transaction's RYOW view.
		ids, err = resolveMatchingIDsInTx(ctx, col, mgr, tx, *stagedTemplateJSON, stmt.Table, stmt.Alias, stmt.Where, params, qOpts)
		if err != nil {
			return 0, err
		}
	}
	// Precompute all patched documents before staging any mutation so a
	// mid-statement error never leaves earlier rows partially updated.
	type pendingTxUpdate struct {
		id          []byte
		newID       []byte
		original    []byte
		replacement []byte
		prevRawJSON []byte
		hadPrevRaw  bool
		newRawJSON  []byte
		changed     bool
	}
	pending := make([]pendingTxUpdate, 0, len(ids))
	for i, id := range ids {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		cur, found, err := tx.GetInto(stmt.Table, id, nil)
		if err != nil {
			return 0, err
		}
		if !found {
			continue
		}
		rowOps := singleOps
		if perRowOps != nil {
			rowOps = perRowOps[i]
		}
		stagedRaw, hasStagedRaw := lookupStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, id)
		repl, patchedJSON, changed, err := patchDocBytesWithGeneratedCols(ctx, mgr, col, meta.Options.RowSchema, stmt.Table, id, format, cur, stagedRaw, hasStagedRaw, rowOps)
		if err != nil {
			return 0, err
		}
		newID := id
		if touchesPK && changed && meta.Options.RowSchema != nil {
			schema := meta.Options.RowSchema
			nt, err := extractSchemaTupleFromTxDoc(col, format, repl, patchedJSON, len(patchedJSON) > 0, id, schema)
			if err != nil {
				return 0, err
			}
			pkCol, pkIdx, ok := rowSchemaPKColWithIndex(schema)
			if !ok {
				return 0, fmt.Errorf("%w: primary key column not found on %q", ErrUnsupportedSQL, stmt.Table)
			}
			if nt[pkIdx].IsNullOrMissing() {
				return 0, fmt.Errorf("treedb/sql: primary key column %q cannot be NULL", pkCol.Name)
			}
			rv, err := queryValueToRowValue(nt[pkIdx], pkCol.Type)
			if err != nil {
				return 0, err
			}
			newID, err = EncodeRowPrimaryKeyID(pkCol, rv)
			if err != nil {
				return 0, err
			}
		}
		pending = append(pending, pendingTxUpdate{
			id:          id,
			newID:       newID,
			original:    cur,
			replacement: repl,
			prevRawJSON: stagedRaw,
			hadPrevRaw:  hasStagedRaw,
			newRawJSON:  patchedJSON,
			changed:     changed,
		})
	}
	rollbackUpdates := func(limit int) {
		for j := limit - 1; j >= 0; j-- {
			if pending[j].changed {
				_, _ = tx.Replace(stmt.Table, pending[j].id, pending[j].original)
				if format == collections.DocumentFormatTemplateV1 {
					if pending[j].hadPrevRaw {
						setStagedTemplateJSON(stagedTemplateJSON, stmt.Table, pending[j].id, pending[j].prevRawJSON)
					} else {
						deleteStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, pending[j].id)
					}
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	var (
		oldTuples [][]query.Value
		newTuples [][]query.Value
	)
	if hasConstraints && meta.Options.RowSchema != nil {
		schema := meta.Options.RowSchema
		oldTuples = make([][]query.Value, len(pending))
		newTuples = make([][]query.Value, len(pending))
		for i, pu := range pending {
			ot, err := extractSchemaTupleFromTxDoc(col, format, pu.original, pu.prevRawJSON, pu.hadPrevRaw, pu.id, schema)
			if err != nil {
				return 0, err
			}
			oldTuples[i] = ot
			if pu.changed {
				nt, err := extractSchemaTupleFromTxDoc(col, format, pu.replacement, pu.newRawJSON, len(pu.newRawJSON) > 0, pu.newID, schema)
				if err != nil {
					return 0, err
				}
				if err := validateCheckConstraintsOnTuple(stmt.Table, schema, nt); err != nil {
					return 0, err
				}
				newTuples[i] = nt
			} else {
				if err := validateCheckConstraintsOnTuple(stmt.Table, schema, ot); err != nil {
					return 0, err
				}
				newTuples[i] = ot
			}
		}
	}
	var affected int64
	runUpdate := func() error {
		if touchesPK {
			for _, pu := range pending {
				if pu.changed && string(pu.newID) != string(pu.id) {
					if _, err := tx.Delete(stmt.Table, pu.id); err != nil {
						return err
					}
					if format == collections.DocumentFormatTemplateV1 {
						deleteStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, pu.id)
					}
				}
			}
		}
		for i, pu := range pending {
			if pu.changed {
				if touchesPK && string(pu.newID) != string(pu.id) {
					if _, err := tx.Insert(stmt.Table, pu.newID, pu.replacement); err != nil {
						return err
					}
					if format == collections.DocumentFormatTemplateV1 {
						if len(pu.newRawJSON) > 0 {
							setStagedTemplateJSON(stagedTemplateJSON, stmt.Table, pu.newID, pu.newRawJSON)
						} else {
							deleteStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, pu.newID)
						}
					}
				} else {
					if _, err := tx.Replace(stmt.Table, pu.id, pu.replacement); err != nil {
						rollbackUpdates(i)
						return err
					}
					if format == collections.DocumentFormatTemplateV1 {
						if len(pu.newRawJSON) > 0 {
							setStagedTemplateJSON(stagedTemplateJSON, stmt.Table, pu.id, pu.newRawJSON)
						} else {
							deleteStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, pu.id)
						}
					}
				}
			}
			affected++
		}
		if hasConstraints && meta.Options.RowSchema != nil {
			schema := meta.Options.RowSchema
			var parentChanges []parentRowChange
			for i := range pending {
				if err := conn.validateChildFKsOnTupleInTx(ctx, tx, stmt.Table, schema, newTuples[i]); err != nil {
					return err
				}
				if pending[i].changed {
					parentChanges = append(parentChanges, parentRowChange{oldTuple: oldTuples[i], newTuple: newTuples[i]})
				}
			}
			if len(parentChanges) > 0 {
				if err := conn.enforceParentUpdateFKsInTx(ctx, tx, stmt.Table, schema, parentChanges, nil); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if touchesPK && conn == nil {
		return 0, fmt.Errorf("%w: updating PRIMARY KEY column requires a transactional connection", ErrUnsupportedSQL)
	}
	if hasConstraints || touchesPK {
		if err := conn.withStmtSavepoint(runUpdate); err != nil {
			return 0, err
		}
	} else if err := runUpdate(); err != nil {
		return 0, err
	}
	return affected, nil
}

func patchDocBytesForTx(
	col *collections.Collection,
	format collections.DocumentFormat,
	current []byte,
	stagedRawJSON []byte,
	hasStagedRawJSON bool,
	ops []compiledUpdateOp,
) ([]byte, []byte, bool, error) {
	switch format {
	case collections.DocumentFormatBSON:
		b, chg, err := patchBSONDocument(current, ops)
		return b, nil, chg, err
	case collections.DocumentFormatTemplateV1:
		if col == nil && hasStagedRawJSON {
			patchedJSON, chg, err := patchJSONDocument(stagedRawJSON, ops)
			if err != nil || !chg {
				return nil, nil, false, err
			}
			var enc collections.TemplateV1Encoder
			reencoded, err := enc.EncodeDocumentJSON(patchedJSON)
			if err != nil {
				return nil, nil, false, err
			}
			return reencoded, patchedJSON, true, nil
		}
		activeOps := ops
		if hasIncOp(ops) {
			filtered, err := filterTemplateV1IncOpsForRawDoc(col, current, ops)
			if err != nil {
				return nil, nil, false, err
			}
			if len(filtered) == 0 {
				return nil, nil, false, nil
			}
			activeOps = filtered
		}
		patches, err := buildTemplateV1Patches(activeOps)
		if err != nil {
			return nil, nil, false, err
		}
		mat, err := col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, nil, false, err
		}
		defer func() { _ = mat.Close() }()
		reencoded, changed, err := mat.PatchTemplateV1Document(current, patches)
		if err != nil || !changed {
			return nil, nil, false, err
		}
		return reencoded, nil, true, nil
	default:
		b, chg, err := patchJSONDocument(current, ops)
		return b, nil, chg, err
	}
}

func execDeleteInTx(
	ctx context.Context,
	conn *sqlConn,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON *map[string]map[string][]byte,
	stmt *DeleteStmt,
	params []ParamValue,
	qOpts query.QueryOptions,
) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if partMeta, isPart, pErr := lookupPartitionedParent(mgr, stmt.Table); pErr != nil {
		return 0, pErr
	} else if isPart {
		return execPartitionedDeleteInTx(ctx, conn, mgr, tx, stagedTemplateJSON, partMeta, stmt, params, qOpts)
	}
	meta, err := tx.Meta(stmt.Table)
	if err != nil {
		return 0, err
	}
	col := openCollectionOptionalInTx(mgr, tx, stmt.Table)
	format := docFormatForTx(col, meta)
	hasConstraints := conn != nil && conn.tableHasConstraintsInTx(tx, stmt.Table, true)

	var ids [][]byte
	if stmt.Using != nil {
		budget := newMemBudget(qOpts)
		txLoader := func(loadCtx context.Context, loadCol *collections.Collection, name, alias string, b *memBudget) (*memTable, error) {
			return loadCollectionToMemTableInTx(loadCtx, loadCol, tx, *stagedTemplateJSON, name, alias, qOpts, b)
		}
		joinRes, err := evalMultiDMLJoin(ctx, mgr, stmt.Table, stmt.Alias, stmt.Using, stmt.UsingJoins, stmt.Where, params, qOpts, budget, txLoader)
		if err != nil {
			return 0, err
		}
		ids = joinRes.matchedIDs
	} else {
		// Fast path: WHERE _id = ? or WHERE <pk_col> = ?
		if !hasConstraints {
			if pointID, ok, err := extractPointIDPredicateForSchema(stmt.Where, params, meta.Options.RowSchema, stmt.Table, dmlTargetAlias(stmt.Table, stmt.Alias)); err != nil {
				return 0, err
			} else if ok {
				deleted, err := tx.Delete(stmt.Table, pointID)
				if err != nil {
					return 0, err
				}
				if deleted {
					deleteStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, pointID)
					return 1, nil
				}
				return 0, nil
			}
		}

		ids, err = resolveMatchingIDsInTx(ctx, col, mgr, tx, *stagedTemplateJSON, stmt.Table, stmt.Alias, stmt.Where, params, qOpts)
		if err != nil {
			return 0, err
		}
	}
	// Snapshot pre-statement docs before deleting so mid-statement cancellation
	// or error restores every already-deleted row atomically.
	type pendingTxDelete struct {
		id          []byte
		original    []byte
		prevRawJSON []byte
		hadPrevRaw  bool
		deleted     bool
	}
	pending := make([]pendingTxDelete, 0, len(ids))
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		cur, found, err := tx.GetInto(stmt.Table, id, nil)
		if err != nil {
			return 0, err
		}
		if !found {
			continue
		}
		prevRaw, hadPrev := lookupStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, id)
		pending = append(pending, pendingTxDelete{
			id:          id,
			original:    cur,
			prevRawJSON: prevRaw,
			hadPrevRaw:  hadPrev,
		})
	}
	rollbackDeletes := func(limit int) {
		for j := limit - 1; j >= 0; j-- {
			if pending[j].deleted {
				_, _ = tx.Insert(stmt.Table, pending[j].id, pending[j].original)
				if pending[j].hadPrevRaw {
					setStagedTemplateJSON(stagedTemplateJSON, stmt.Table, pending[j].id, pending[j].prevRawJSON)
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	var deletedTuples [][]query.Value
	if hasConstraints && meta.Options.RowSchema != nil && len(pending) > 0 {
		schema := meta.Options.RowSchema
		deletedTuples = make([][]query.Value, 0, len(pending))
		for _, pd := range pending {
			dt, err := extractSchemaTupleFromTxDoc(col, format, pd.original, pd.prevRawJSON, pd.hadPrevRaw, pd.id, schema)
			if err != nil {
				return 0, err
			}
			deletedTuples = append(deletedTuples, dt)
		}
	}
	var deletedCount int64
	runDelete := func() error {
		var actualDeleted [][]query.Value
		for i := range pending {
			deleted, err := tx.Delete(stmt.Table, pending[i].id)
			if err != nil {
				rollbackDeletes(i)
				return err
			}
			if deleted {
				pending[i].deleted = true
				deleteStagedTemplateJSON(*stagedTemplateJSON, stmt.Table, pending[i].id)
				if i < len(deletedTuples) {
					actualDeleted = append(actualDeleted, deletedTuples[i])
				}
				deletedCount++
			}
		}
		if hasConstraints && meta.Options.RowSchema != nil && len(actualDeleted) > 0 {
			if err := conn.enforceParentDeleteFKsInTx(ctx, tx, stmt.Table, meta.Options.RowSchema, actualDeleted, nil); err != nil {
				return err
			}
		}
		return nil
	}
	if hasConstraints {
		if err := conn.withStmtSavepoint(runDelete); err != nil {
			return 0, err
		}
	} else if err := runDelete(); err != nil {
		return 0, err
	}
	return deletedCount, nil
}

func resolveMatchingIDsInTx(
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
	table string,
	alias string,
	where Expr,
	params []ParamValue,
	qOpts query.QueryOptions,
) ([][]byte, error) {
	sel := &SelectStmt{
		Select: []SelectItem{{Expr: &IdentExpr{Parts: []string{"_id"}}}},
		From:   TableRef{Name: table, Alias: dmlTargetAlias(table, alias)},
		Where:  where,
	}
	_, res, err := executeSelectInTx(ctx, col, mgr, tx, stagedTemplateJSON, sel, params, qOpts)
	if err != nil {
		return nil, err
	}
	ids := make([][]byte, 0, len(res.Rows))
	for _, r := range res.Rows {
		var id []byte
		if len(r.ID) > 0 {
			id = append([]byte(nil), r.ID...)
		} else if len(r.Values) > 0 && (r.Values[0].Kind == query.KindString || r.Values[0].Kind == query.KindBytes) {
			id = append([]byte(nil), r.Values[0].Bytes...)
		}
		if len(id) > 0 {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

// --- Transactional SELECT (RYOW Point-Get & Scan) ---

func (c *sqlConn) execQueryASTInTx(ctx context.Context, stmt Stmt, args []driver.NamedValue) (driver.Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s, ok := stmt.(*ShowCreateTableStmt); ok {
		if len(args) != 0 {
			return nil, fmt.Errorf("%w: SHOW CREATE TABLE takes no arguments, got %d", ErrSyntax, len(args))
		}
		return execShowCreateTableInTx(ctx, c.connector.mgr, c.activeTx, s.Table)
	}
	if _, ok := stmt.(*ShowTablesStmt); ok {
		if len(args) != 0 {
			return nil, fmt.Errorf("%w: SHOW TABLES takes no arguments, got %d", ErrSyntax, len(args))
		}
		tables, err := listTablesInTx(ctx, c.connector.mgr, c.activeTx)
		if err != nil {
			return nil, err
		}
		return &showTablesRows{tables: tables}, nil
	}
	switch s := stmt.(type) {
	case *InsertStmt:
		if len(s.Returning) == 0 {
			return nil, fmt.Errorf("%w: Query requires a SELECT, EXPLAIN SELECT, SHOW TABLES, or DML RETURNING statement", ErrSyntax)
		}
		if c.inReadOnlyTx {
			return nil, ErrReadOnlyTransaction
		}
		if len(args) != s.NumParam {
			return nil, fmt.Errorf("%w: expected %d query arguments, got %d", ErrSyntax, s.NumParam, len(args))
		}
		params, err := convertNamedValues(args)
		if err != nil {
			return nil, err
		}
		if err := c.refreshReadCommittedSnapshot(); err != nil {
			return nil, err
		}
		s, err = rewriteInsertForView(ctx, c.connector.mgr, s)
		if err != nil {
			return nil, err
		}
		var rows driver.Rows
		err = c.withTriggerStmtSavepoint(s.Table, func() error {
			prevIns, prevUpd := c.lastOnConflictInserted, c.lastOnConflictUpdated
			defer func() {
				c.lastOnConflictInserted, c.lastOnConflictUpdated = prevIns, prevUpd
			}()
			insStmt, _, mErr := c.materializeInsertSelectForTriggersInTx(ctx, s, params)
			if mErr != nil {
				return mErr
			}
			if err := c.fireInsertBeforeTriggersInTx(ctx, insStmt, int64(len(insStmt.Rows))); err != nil {
				return err
			}
			var rErr error
			rows, rErr = c.execInsertReturningInTx(ctx, insStmt, params)
			if rErr != nil {
				return rErr
			}
			if err := c.fireInsertAfterTriggersInTx(ctx, insStmt, returningRowCount(rows), c.lastOnConflictInserted, c.lastOnConflictUpdated); err != nil {
				_ = rows.Close()
				rows = nil
				return err
			}
			return nil
		})
		return rows, err
	case *UpdateStmt:
		if len(s.Returning) == 0 {
			return nil, fmt.Errorf("%w: Query requires a SELECT, EXPLAIN SELECT, SHOW TABLES, or DML RETURNING statement", ErrSyntax)
		}
		if c.inReadOnlyTx {
			return nil, ErrReadOnlyTransaction
		}
		if len(args) != s.NumParam {
			return nil, fmt.Errorf("%w: expected %d query arguments, got %d", ErrSyntax, s.NumParam, len(args))
		}
		params, err := convertNamedValues(args)
		if err != nil {
			return nil, err
		}
		if err := c.refreshReadCommittedSnapshot(); err != nil {
			return nil, err
		}
		s, err = rewriteUpdateForView(ctx, c.connector.mgr, s)
		if err != nil {
			return nil, err
		}
		updCols := updateAssignmentColumns(s.Assignments)
		var rows driver.Rows
		err = c.withTriggerStmtSavepoint(s.Table, func() error {
			if err := c.fireBeforeMutationTriggersInTx(ctx, s.Table, s.Alias, triggerEventUpdate, updCols, s.From, s.FromJoins, s.Where, params, args, 0); err != nil {
				return err
			}
			var rErr error
			rows, rErr = c.execUpdateReturningInTx(ctx, s, params)
			if rErr != nil {
				return rErr
			}
			if err := c.fireTriggersInTx(ctx, s.Table, triggerTimingAfter, triggerEventUpdate, updCols, returningRowCount(rows)); err != nil {
				_ = rows.Close()
				rows = nil
				return err
			}
			return nil
		})
		return rows, err
	case *DeleteStmt:
		if len(s.Returning) == 0 {
			return nil, fmt.Errorf("%w: Query requires a SELECT, EXPLAIN SELECT, SHOW TABLES, or DML RETURNING statement", ErrSyntax)
		}
		if c.inReadOnlyTx {
			return nil, ErrReadOnlyTransaction
		}
		if len(args) != s.NumParam {
			return nil, fmt.Errorf("%w: expected %d query arguments, got %d", ErrSyntax, s.NumParam, len(args))
		}
		params, err := convertNamedValues(args)
		if err != nil {
			return nil, err
		}
		if err := c.refreshReadCommittedSnapshot(); err != nil {
			return nil, err
		}
		s, err = rewriteDeleteForView(ctx, c.connector.mgr, s)
		if err != nil {
			return nil, err
		}
		var rows driver.Rows
		err = c.withTriggerStmtSavepoint(s.Table, func() error {
			if err := c.fireBeforeMutationTriggersInTx(ctx, s.Table, s.Alias, triggerEventDelete, nil, s.Using, s.UsingJoins, s.Where, params, args, 0); err != nil {
				return err
			}
			var rErr error
			rows, rErr = c.execDeleteReturningInTx(ctx, s, params)
			if rErr != nil {
				return rErr
			}
			if err := c.fireTriggersInTx(ctx, s.Table, triggerTimingAfter, triggerEventDelete, nil, returningRowCount(rows)); err != nil {
				_ = rows.Close()
				rows = nil
				return err
			}
			return nil
		})
		return rows, err
	}
	sel, ok := stmt.(*SelectStmt)
	if !ok {
		return nil, fmt.Errorf("%w: Query requires a SELECT, EXPLAIN SELECT, SHOW TABLES, or DML RETURNING statement", ErrSyntax)
	}
	if sel.Locking != nil && sel.Locking.Mode != RowLockNone && c.inReadOnlyTx {
		return nil, ErrReadOnlyTransaction
	}
	if len(args) != sel.NumParam {
		return nil, fmt.Errorf("%w: expected %d query arguments, got %d", ErrSyntax, sel.NumParam, len(args))
	}
	params, err := convertNamedValues(args)
	if err != nil {
		return nil, err
	}
	if err := c.refreshReadCommittedSnapshot(); err != nil {
		return nil, err
	}
	selIsPart, pErr := selectInvolvesPartitionedParent(c.connector.mgr, sel)
	if pErr != nil {
		return nil, pErr
	}
	if selIsPart && sel.Locking != nil && sel.Locking.Mode != RowLockNone {
		return nil, fmt.Errorf("%w: SELECT ... FOR UPDATE/SHARE on partitioned table %q is not supported", ErrUnsupportedSQL, sel.From.Name)
	}
	if sel.HasExtended || selIsPart || sel.From.Name == "" || sel.Join != nil || len(sel.ExtraJoins) > 0 || sel.Unnest != nil ||
		resolvesToVirtualCatalog(ctx, c.connector.mgr, sel.From.Name) ||
		(sel.Join != nil && resolvesToVirtualCatalog(ctx, c.connector.mgr, sel.Join.Table)) {
		return c.execExtendedSelectInTx(ctx, sel, params)
	}
	if _, metaErr := c.activeTx.Meta(sel.From.Name); metaErr != nil {
		if errors.Is(metaErr, collections.ErrCollectionNotFound) {
			if _, isView, vErr := lookupView(ctx, c.connector.mgr, sel.From.Name); vErr == nil && isView {
				return c.execExtendedSelectInTx(ctx, sel, params)
			}
		}
		return nil, metaErr
	}
	col := openCollectionOptionalInTx(c.connector.mgr, c.activeTx, sel.From.Name)
	if sel.Explain {
		if err := validateExplainOptions(sel.ExplainOpts); err != nil {
			return nil, err
		}
		cs, err := compileSelectWithContext(ctx, col, c.connector.mgr, sel, params, c.effectiveQueryOptsWithCtx(ctx), DatabaseNameFromContext(ctx))
		if err != nil {
			return nil, err
		}
		plan := cs.Plan.Explain()
		if sel.ExplainOpts != nil && sel.ExplainOpts.Analyze {
			start := time.Now()
			txCS, res, err := executeSelectInTx(ctx, col, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, sel, params, c.effectiveQueryOptsWithCtx(ctx))
			if err != nil {
				return nil, err
			}
			rowCount, err := countDriverRows(newQueryRows(txCS, res))
			if err != nil {
				return nil, err
			}
			plan = appendExplainAnalyzeNotes(plan, sel.ExplainOpts, rowCount, time.Since(start))
		}
		return newExplainRows(cs.Collection, plan), nil
	}
	cs, res, err := executeSelectInTx(ctx, col, c.connector.mgr, c.activeTx, c.stagedTemplateJSON, sel, params, c.effectiveQueryOptsWithCtx(ctx))
	if err != nil {
		return nil, err
	}
	return newQueryRows(cs, res), nil
}

// execExtendedSelectInTx executes extended SELECTs (JOINs, CTEs, subqueries,
// derived tables, window functions, views, UNNEST, and tableless queries)
// against the active MVCC transaction's RYOW snapshot view.
func (c *sqlConn) execExtendedSelectInTx(
	ctx context.Context,
	sel *SelectStmt,
	params []ParamValue,
) (driver.Rows, error) {
	if sel.Explain {
		if err := validateExplainOptions(sel.ExplainOpts); err != nil {
			return nil, err
		}
	}
	opts := c.effectiveQueryOptsWithCtx(ctx)
	return execExtendedSelectWithLoader(ctx, c.connector.mgr, sel, params, opts, func(
		loadCtx context.Context,
		col *collections.Collection,
		name, alias string,
		budget *memBudget,
	) (*memTable, error) {
		return loadCollectionToMemTableInTx(loadCtx, col, c.activeTx, c.stagedTemplateJSON, name, alias, opts, budget)
	})
}

func loadCollectionToMemTableInTx(
	ctx context.Context,
	col *collections.Collection,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
	name, alias string,
	opts query.QueryOptions,
	budget *memBudget,
) (*memTable, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	meta, err := tx.Meta(name)
	if err != nil {
		return nil, err
	}
	if tx != nil && tx.IsStagedCreated(name) {
		col = nil
	}

	docFmt := docFormatForTx(col, meta)

	var mat *collections.StoredDocumentJSONMaterializer
	if docFmt == collections.DocumentFormatTemplateV1 && col != nil {
		var err error
		mat, err = col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, err
		}
		defer func() { _ = mat.Close() }()
	}
	var matBuf []byte

	scanLimit := math.MaxInt
	if opts.MaxScanDocs > 0 && opts.MaxScanDocs < int64(math.MaxInt) {
		scanLimit = int(opts.MaxScanDocs)
	}

	materializeDocVal := func(id, raw []byte) ([]byte, query.Value, bool, error) {
		if docFmt == collections.DocumentFormatTemplateV1 {
			if stagedRaw, ok := lookupStagedTemplateJSON(stagedTemplateJSON, name, id); ok {
				if len(stagedRaw) > 0 {
					return stagedRaw, query.BytesValue(append([]byte(nil), stagedRaw...)), true, nil
				}
				return stagedRaw, query.NullValue(), true, nil
			}
			if len(raw) > 0 && raw[0] != '{' && mat != nil {
				var mErr error
				matBuf, mErr = mat.MaterializeJSONInto(matBuf[:0], raw)
				if mErr != nil {
					return nil, query.Value{}, false, mErr
				}
				raw = matBuf
			}
			if len(raw) > 0 {
				return raw, query.BytesValue(append([]byte(nil), raw...)), false, nil
			}
			return raw, query.NullValue(), false, nil
		}
		if docFmt == collections.DocumentFormatBSON {
			if len(raw) > 0 {
				if extJSON, bErr := bson.MarshalExtJSON(bson.Raw(raw), false, false); bErr == nil {
					return raw, query.BytesValue(extJSON), false, nil
				}
			}
			return raw, query.NullValue(), false, nil
		}
		if len(raw) > 0 {
			return raw, query.BytesValue(append([]byte(nil), raw...)), false, nil
		}
		return raw, query.NullValue(), false, nil
	}

	if isExplicitZeroColumnTable(meta) {
		tbl := newMemTable(nil)
		var scanned int64
		truncated, err := tx.Scan(name, scanLimit, func(rec collections.DocumentRecord) (bool, error) {
			scanned++
			if scanned&255 == 0 {
				if err := ctx.Err(); err != nil {
					return false, err
				}
			}
			tbl.rows = append(tbl.rows, []query.Value{})
			return true, nil
		})
		if err != nil {
			return nil, err
		}
		if truncated && opts.MaxScanDocs > 0 {
			return nil, fmt.Errorf("treedb/sql: scan exceeded MaxScanDocs (%d) on table %q", opts.MaxScanDocs, name)
		}
		return tbl.cloneWithAlias(alias, name), nil
	}

	if schemaColNames := collectionDeclaredColumnNames(meta); len(schemaColNames) > 0 {
		hasID := false
		hasDoc := false
		for _, cn := range schemaColNames {
			if cn == "_id" {
				hasID = true
			} else if cn == "_doc" {
				hasDoc = true
			}
		}
		cols := make([]string, 0, len(schemaColNames)+2)
		if !hasID {
			cols = append(cols, "_id")
		}
		cols = append(cols, schemaColNames...)
		docColIdx := -1
		if !hasDoc {
			docColIdx = len(cols)
			cols = append(cols, "_doc")
		}

		projPaths := make([]string, 0, len(cols))
		colToProj := make([]int, len(cols))
		for i, cn := range cols {
			if cn == "_id" || cn == "_doc" {
				colToProj[i] = -1
				continue
			}
			colToProj[i] = len(projPaths)
			projPaths = append(projPaths, cn)
		}

		var proj *collections.RowFieldProjector
		if len(projPaths) > 0 && col != nil {
			var err error
			proj, err = col.NewRowFieldProjector(projPaths, collections.RowFieldProjectorOptions{})
			if err != nil {
				return nil, err
			}
			defer func() { _ = proj.Close() }()
		}
		scalars := make([]collections.ProjectedScalar, len(projPaths))
		tuple := make([]query.Value, len(projPaths))

		tbl := newMemTable(cols)
		if docColIdx >= 0 {
			tbl.hidden = make([]bool, len(cols))
			tbl.hidden[docColIdx] = true
		}
		markMemTablePGArrayCols(tbl, meta.Options.RowSchema)

		var scanned int64
		truncated, err := tx.Scan(name, scanLimit, func(rec collections.DocumentRecord) (bool, error) {
			scanned++
			if scanned&255 == 0 {
				if err := ctx.Err(); err != nil {
					return false, err
				}
			}
			rawJSON, docVal, isStaged, mErr := materializeDocVal(rec.ID, rec.Document)
			if mErr != nil {
				return false, mErr
			}
			if len(projPaths) > 0 {
				if isStaged {
					if err := extractJSONFieldsForTx(rawJSON, projPaths, meta.Options.RowSchema, tuple); err != nil {
						return false, err
					}
				} else if proj != nil {
					if _, err := proj.Extract(rec.Document, scalars); err != nil {
						return false, err
					}
					if err := fillTupleFromScalarsForTx(col, docFmt, rec.Document, projPaths, scalars, tuple); err != nil {
						return false, err
					}
					if meta.Options.RowSchema != nil {
						for pi, path := range projPaths {
							tuple[pi] = coerceRowSchemaQueryValue(meta.Options.RowSchema, path, tuple[pi])
						}
					}
				} else {
					if err := extractDocFieldsWithoutColForTx(docFmt, rec.Document, projPaths, meta.Options.RowSchema, tuple); err != nil {
						return false, err
					}
				}
			}
			row := make([]query.Value, len(cols))
			for i, cn := range cols {
				if cn == "_id" {
					row[i] = query.StringValue(string(rec.ID))
				} else if cn == "_doc" {
					row[i] = docVal
				} else {
					v := tuple[colToProj[i]]
					if v.Kind == query.KindMissing {
						row[i] = query.NullValue()
					} else {
						row[i] = query.CloneValueOwned(v)
					}
				}
			}
			if err := budget.addValues(row); err != nil {
				return false, err
			}
			tbl.rows = append(tbl.rows, row)
			return true, nil
		})
		if err != nil {
			return nil, err
		}
		if truncated {
			return nil, fmt.Errorf("%w: scan exceeded limit of %d documents", query.ErrScanLimitExceeded, scanLimit)
		}
		return tbl.cloneWithAlias(alias, name), nil
	}

	// Schemaless collection: scan tx RYOW snapshot and materialize top-level fields.
	colSet := make(map[string]int)
	cols := []string{"_id"}
	colSet["_id"] = 0
	var docFields []map[string]query.Value
	var docIDs []string
	var docPayloads []query.Value

	decodeJSONFields := func(raw []byte) map[string]query.Value {
		if len(raw) == 0 {
			return nil
		}
		dec := json.NewDecoder(strings.NewReader(string(raw)))
		dec.UseNumber()
		root, dErr := decodeOrderedJSONValue(dec)
		if dErr != nil || root.Kind != query.KindObject {
			return nil
		}
		fields := make(map[string]query.Value, len(root.Elems)/2)
		for i := 0; i+1 < len(root.Elems); i += 2 {
			fields[root.Elems[i].AsString()] = root.Elems[i+1]
		}
		return fields
	}

	var scanned int64
	truncated, err := tx.Scan(name, scanLimit, func(rec collections.DocumentRecord) (bool, error) {
		scanned++
		if scanned&255 == 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		raw, docVal, _, mErr := materializeDocVal(rec.ID, rec.Document)
		if mErr != nil {
			return false, mErr
		}
		var fields map[string]query.Value
		switch docFmt {
		case collections.DocumentFormatBSON:
			var doc bson.D
			if len(raw) > 0 && bson.Unmarshal(raw, &doc) == nil && len(doc) > 0 {
				fields = make(map[string]query.Value, len(doc))
				for _, elem := range doc {
					if qv, qErr := bsonAnyToQueryValue(elem.Value); qErr == nil {
						fields[elem.Key] = qv
					} else {
						fields[elem.Key] = query.ValueFromAny(elem.Value)
					}
				}
			}
		default:
			fields = decodeJSONFields(raw)
		}
		docBytes := int64(56) + int64(len(rec.ID)) + estimateValueBytes(docVal)
		for k, v := range fields {
			docBytes += 48 + int64(len(k)) + estimateValueBytes(v)
			if _, exists := colSet[k]; !exists {
				colSet[k] = len(cols)
				cols = append(cols, k)
			}
		}
		if err := budget.addBytes(docBytes); err != nil {
			return false, err
		}
		docIDs = append(docIDs, string(rec.ID))
		docFields = append(docFields, fields)
		docPayloads = append(docPayloads, docVal)
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	if truncated {
		return nil, fmt.Errorf("%w: scan exceeded limit of %d documents", query.ErrScanLimitExceeded, scanLimit)
	}
	if len(cols) > 1 {
		sort.Strings(cols[1:])
	}

	docColIdx := -1
	if _, hasDoc := colSet["_doc"]; !hasDoc {
		docColIdx = len(cols)
		cols = append(cols, "_doc")
	}
	tbl := newMemTable(cols)
	if docColIdx >= 0 {
		tbl.hidden = make([]bool, len(cols))
		tbl.hidden[docColIdx] = true
	}
	tbl.rows = make([][]query.Value, len(docFields))
	rowOverhead := int64(24) + int64(len(cols))*int64(unsafe.Sizeof(query.Value{}))
	for i, fields := range docFields {
		if err := budget.addBytes(rowOverhead); err != nil {
			return nil, err
		}
		row := make([]query.Value, len(cols))
		row[0] = query.StringValue(docIDs[i])
		for cIdx := 1; cIdx < len(cols); cIdx++ {
			if cIdx == docColIdx {
				row[cIdx] = docPayloads[i]
			} else if val, ok := fields[cols[cIdx]]; ok {
				row[cIdx] = val
			} else {
				row[cIdx] = query.NullValue()
			}
		}
		tbl.rows[i] = row
	}
	return tbl.cloneWithAlias(alias, name), nil
}

func executeSelectInTx(
	ctx context.Context,
	col *collections.Collection,
	mgr *collections.CollectionManager,
	tx *collections.Transaction,
	stagedTemplateJSON map[string]map[string][]byte,
	sel *SelectStmt,
	params []ParamValue,
	opts query.QueryOptions,
) (*CompiledSelect, *query.QueryResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	txMeta, err := tx.Meta(sel.From.Name)
	if err != nil {
		return nil, nil, err
	}

	qParams := make([]query.Value, len(params))
	for i, p := range params {
		if p.IsVec {
			qParams[i] = query.NullValue()
		} else {
			qParams[i] = p.Val
		}
	}

	sc := &selectCompiler{
		col:           col,
		databaseName:  DatabaseNameFromContext(ctx),
		sessionLookup: SessionParamLookupFromContext(ctx),
		meta:          txMeta,
		stmt:          sel,
		params:        params,
		primaryTable:  sel.From.Name,
		primaryAlias:  sel.From.Alias,
		aggIndex:      make(map[string]string),
		docColIdx:     -1,
	}
	if sel.Unnest != nil {
		sc.unnestAlias = sel.Unnest.Alias
	}
	if sel.Join != nil {
		sc.joinTable = sel.Join.Table
		sc.joinAlias = sel.Join.Alias
	}

	plan, err := sc.buildPlan()
	if err != nil {
		return nil, nil, err
	}

	if plan.TextSearch != nil || plan.VectorSearch != nil || plan.HybridSearch != nil {
		return nil, nil, fmt.Errorf("%w: ranked search (MATCH/VECTOR_DISTANCE) is not supported inside a transaction", ErrUnsupportedSQL)
	}
	if plan.Lookup != nil || plan.Unnest != nil {
		return nil, nil, fmt.Errorf("%w: JOIN and UNNEST are not supported inside a transaction", ErrUnsupportedSQL)
	}

	lockMode := collections.RowLockModeNone
	lockNoWait := false
	lockSkipLocked := false
	if sel.Locking != nil && sel.Locking.Mode != RowLockNone {
		if len(sel.Locking.Tables) > 0 {
			for _, tbl := range sel.Locking.Tables {
				if !strings.EqualFold(tbl, sel.From.Name) && (sel.From.Alias == "" || !strings.EqualFold(tbl, sel.From.Alias)) {
					return nil, nil, fmt.Errorf("%w: relation %q in FOR UPDATE/SHARE clause not found in FROM clause", ErrSyntax, tbl)
				}
			}
		}
		lockMode = sqlToCollectionsRowLockMode(sel.Locking.Mode)
		lockNoWait = sel.Locking.Wait == RowLockNoWait
		lockSkipLocked = sel.Locking.Wait == RowLockSkipLocked
	}

	docFmt := docFormatForTx(col, txMeta)
	cs := &CompiledSelect{
		Explain:       sel.Explain,
		LimitZero:     sc.limitZero,
		PostDistinct:  sc.postDistinct,
		PostLimit:     sc.postLimit,
		PostOffset:    sc.postOffset,
		Columns:       sc.outColumns,
		JoinExtracts:  sc.joinExtracts,
		AsTextCols:    sc.asTextCols,
		AsPGArrayCols: sc.asPGArrayCols,
		DocColIdx:     sc.docColIdx,
		DocFormat:     docFmt,
		Collection:    col,
	}
	if cs.LimitZero {
		return cs, &query.QueryResult{Columns: cs.Columns}, nil
	}

	// Collect all referenced document field paths for RowFieldProjector.
	pathToSlot := make(map[string]int)
	var paths []string
	needsDoc := cs.DocColIdx >= 0
	resolveDocSlot := func(path string) int {
		if path == "_id" {
			return -1
		}
		if path == "_doc" {
			needsDoc = true
			return -1
		}
		if idx, ok := pathToSlot[path]; ok {
			return idx
		}
		idx := len(paths)
		pathToSlot[path] = idx
		paths = append(paths, path)
		return idx
	}

	var compiledFilter *query.CompiledExpr
	if plan.Filter != nil {
		compiledFilter, err = query.CompileExpr(plan.Filter, resolveDocSlot, qParams)
		if err != nil {
			return nil, nil, err
		}
	}

	maxMem := opts.MaxMemoryBytes
	if maxMem <= 0 {
		maxMem = query.DefaultMaxMemoryBytes
	}

	// Grouped / Aggregate query path.
	if plan.GroupBy != nil {
		if lockMode != collections.RowLockModeNone {
			return nil, nil, fmt.Errorf("%w: FOR UPDATE/SHARE is not allowed with GROUP BY or aggregate functions", ErrUnsupportedSQL)
		}
		res, err := executeGroupedSelectInTx(ctx, col, tx, txMeta, stagedTemplateJSON, sel.From.Name, plan, qParams, resolveDocSlot, &paths, &needsDoc, compiledFilter, docFmt, opts, maxMem)
		if err != nil {
			return nil, nil, err
		}
		res.Columns = cs.Columns
		return cs, res, nil
	}
	if plan.Distinct && lockMode != collections.RowLockModeNone {
		return nil, nil, fmt.Errorf("%w: FOR UPDATE/SHARE is not allowed with DISTINCT", ErrUnsupportedSQL)
	}

	// Non-grouped query path: compile PostProject and OrderBy against doc slots.
	compiledProj := make([]*query.CompiledExpr, len(plan.PostProject))
	for i, ne := range plan.PostProject {
		compiledProj[i], err = query.CompileExpr(ne.Expr, resolveDocSlot, qParams)
		if err != nil {
			return nil, nil, err
		}
	}
	compiledOrder := make([]*query.CompiledExpr, len(plan.OrderBy))
	for i, ob := range plan.OrderBy {
		expr := ob.Expr
		if expr == nil && ob.Field != "" {
			expr = query.Field(ob.Field)
		}
		compiledOrder[i], err = query.CompileExpr(expr, resolveDocSlot, qParams)
		if err != nil {
			return nil, nil, err
		}
	}

	var proj *collections.RowFieldProjector
	if len(paths) > 0 && col != nil {
		proj, err = col.NewRowFieldProjector(paths, collections.RowFieldProjectorOptions{})
		if err != nil {
			return nil, nil, err
		}
		defer func() { _ = proj.Close() }()
	}

	var mat *collections.StoredDocumentJSONMaterializer
	defer func() {
		if mat != nil {
			_ = mat.Close()
		}
	}()
	if docFmt == collections.DocumentFormatTemplateV1 && needsDoc && col != nil {
		mat, err = col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, nil, err
		}
	}

	arena := query.NewByteArena(maxMem)
	defer arena.Release()

	scalars := make([]collections.ProjectedScalar, len(paths))
	tuple := make([]query.Value, len(paths))

	evalDoc := func(id, doc []byte) (query.Row, []query.Value, bool, error) {
		rowDoc := doc
		rowFmt := docFmt
		rowMat := mat
		if docFmt == collections.DocumentFormatTemplateV1 {
			if stagedRaw, ok := lookupStagedTemplateJSON(stagedTemplateJSON, sel.From.Name, id); ok {
				rowDoc = stagedRaw
				rowFmt = collections.DocumentFormatJSON
				rowMat = nil
				if len(paths) > 0 {
					if err := extractJSONFieldsForTx(stagedRaw, paths, txMeta.Options.RowSchema, tuple); err != nil {
						return query.Row{}, nil, false, err
					}
				}
			} else if proj != nil {
				if _, err := proj.Extract(doc, scalars); err != nil {
					return query.Row{}, nil, false, err
				}
				if err := fillTupleFromScalarsForTx(col, docFmt, doc, paths, scalars, tuple); err != nil {
					return query.Row{}, nil, false, err
				}
			} else if len(paths) > 0 {
				if err := extractDocFieldsWithoutColForTx(docFmt, doc, paths, txMeta.Options.RowSchema, tuple); err != nil {
					return query.Row{}, nil, false, err
				}
			}
		} else if proj != nil {
			if _, err := proj.Extract(doc, scalars); err != nil {
				return query.Row{}, nil, false, err
			}
			if err := fillTupleFromScalarsForTx(col, docFmt, doc, paths, scalars, tuple); err != nil {
				return query.Row{}, nil, false, err
			}
		} else if len(paths) > 0 {
			if err := extractDocFieldsWithoutColForTx(docFmt, doc, paths, txMeta.Options.RowSchema, tuple); err != nil {
				return query.Row{}, nil, false, err
			}
		}
		meta := query.RowMeta{
			ID:        id,
			Document:  rowDoc,
			DocFormat: rowFmt,
			Mat:       rowMat,
		}
		if compiledFilter != nil {
			ok, err := compiledFilter.EvalBool(tuple, meta, arena, query.NullSemanticsSQL)
			if err != nil {
				return query.Row{}, nil, false, err
			}
			if !ok {
				return query.Row{}, nil, false, nil
			}
		}
		vals := make([]query.Value, len(compiledProj))
		for i, ce := range compiledProj {
			v, err := ce.Eval(tuple, meta, arena, query.NullSemanticsSQL)
			if err != nil {
				return query.Row{}, nil, false, err
			}
			vals[i] = query.CloneValueOwned(v)
		}
		var orderVals []query.Value
		if len(compiledOrder) > 0 {
			orderVals = make([]query.Value, len(compiledOrder))
			for i, ce := range compiledOrder {
				v, err := ce.Eval(tuple, meta, arena, query.NullSemanticsSQL)
				if err != nil {
					return query.Row{}, nil, false, err
				}
				orderVals[i] = query.CloneValueOwned(v)
			}
		}
		return query.Row{
			ID:     append([]byte(nil), id...),
			Values: vals,
		}, orderVals, true, nil
	}

	type stagedRow struct {
		row       query.Row
		orderVals []query.Value
	}

	// Point-lookup fast path: WHERE _id = ? or WHERE <pk_col> = ? (uses tx.GetInto directly, zero full scan).
	if pointID, ok, err := extractPointIDPredicateForSchema(sel.Where, params, sc.meta.Options.RowSchema, sel.From.Name, sel.From.Alias); err != nil {
		return nil, nil, err
	} else if ok {
		rawDoc, found, err := tx.GetInto(sel.From.Name, pointID, nil)
		if err != nil {
			return nil, nil, err
		}
		if !found || plan.Offset >= 1 {
			return cs, &query.QueryResult{Columns: cs.Columns}, nil
		}
		row, _, matched, err := evalDoc(pointID, rawDoc)
		if err != nil {
			return nil, nil, err
		}
		if !matched {
			return cs, &query.QueryResult{Columns: cs.Columns}, nil
		}
		if lockMode != collections.RowLockModeNone {
			acquired, err := tx.LockKey(ctx, sel.From.Name, row.ID, lockMode, lockNoWait, lockSkipLocked)
			if err != nil {
				return nil, nil, err
			}
			if !acquired {
				return cs, &query.QueryResult{Columns: cs.Columns}, nil
			}
		}
		rowBytes := int64(len(row.ID)) + 64
		for _, v := range row.Values {
			rowBytes += query.ValueApproxBytes(v)
		}
		if maxMem > 0 && rowBytes > maxMem {
			return nil, nil, query.ErrMemoryLimitExceeded
		}
		outRows := []query.Row{row}
		if err := checkTxResultSize(outRows, opts.MaxResultBytes); err != nil {
			return nil, nil, err
		}
		return cs, &query.QueryResult{
			Columns: cs.Columns,
			Rows:    outRows,
		}, nil
	}

	// General scan path via tx.Scan (snapshot + staged RYOW merge).
	maxScan := math.MaxInt
	if opts.MaxScanDocs > 0 && opts.MaxScanDocs < int64(maxScan) {
		maxScan = int(opts.MaxScanDocs)
	}

	var staged []stagedRow
	var memUsed int64
	var scanned int64
	stopAfter := 0
	if !plan.Distinct && len(plan.OrderBy) == 0 && plan.Limit > 0 && !lockSkipLocked {
		off := plan.Offset
		if off < 0 {
			off = 0
		}
		stopAfter = off + plan.Limit
	}
	stoppedEarly := false
	truncated, err := tx.Scan(sel.From.Name, maxScan, func(rec collections.DocumentRecord) (bool, error) {
		scanned++
		if scanned&255 == 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		arena.Reset()
		row, orderVals, matched, err := evalDoc(rec.ID, rec.Document)
		if err != nil {
			return false, err
		}
		if !matched {
			return true, nil
		}
		rowBytes := int64(len(row.ID)) + 64
		for _, v := range row.Values {
			rowBytes += query.ValueApproxBytes(v)
		}
		for _, v := range orderVals {
			rowBytes += query.ValueApproxBytes(v)
		}
		memUsed += rowBytes
		if maxMem > 0 && memUsed > maxMem {
			return false, query.ErrMemoryLimitExceeded
		}
		staged = append(staged, stagedRow{row: row, orderVals: orderVals})
		if stopAfter > 0 && len(staged) >= stopAfter {
			stoppedEarly = true
			return false, nil
		}
		return true, nil
	})
	if err != nil {
		return nil, nil, err
	}
	if truncated && !stoppedEarly && opts.MaxScanDocs > 0 {
		return nil, nil, query.ErrScanLimitExceeded
	}

	// DISTINCT
	if plan.Distinct && len(staged) > 1 {
		seen := make(map[uint64][]int, len(staged))
		deduped := staged[:0]
		for _, sr := range staged {
			h := query.HashValueTuple(sr.row.Values)
			dup := false
			for _, prevIdx := range seen[h] {
				if valueTuplesEqual(deduped[prevIdx].row.Values, sr.row.Values) {
					dup = true
					break
				}
			}
			if !dup {
				seen[h] = append(seen[h], len(deduped))
				deduped = append(deduped, sr)
			}
		}
		staged = deduped
	}

	// ORDER BY
	if len(plan.OrderBy) > 0 && len(staged) > 1 {
		sort.SliceStable(staged, func(i, j int) bool {
			for k, ob := range plan.OrderBy {
				cmp := query.CompareForSort(staged[i].orderVals[k], staged[j].orderVals[k], query.NullSemanticsSQL, ob.Desc, ob.NullsLast)
				if cmp != 0 {
					return cmp < 0
				}
			}
			return false
		})
	}

	// OFFSET, LIMIT & Row Locking
	start := plan.Offset
	if start < 0 {
		start = 0
	}
	var outRows []query.Row
	if lockMode != collections.RowLockModeNone {
		outRows = make([]query.Row, 0, len(staged))
		skippedOffset := 0
		for _, sr := range staged {
			acquired, err := tx.LockKey(ctx, sel.From.Name, sr.row.ID, lockMode, lockNoWait, lockSkipLocked)
			if err != nil {
				return nil, nil, err
			}
			if !acquired {
				continue
			}
			if skippedOffset < start {
				skippedOffset++
				continue
			}
			outRows = append(outRows, sr.row)
			if plan.Limit > 0 && len(outRows) >= plan.Limit {
				break
			}
		}
	} else {
		if start > len(staged) {
			start = len(staged)
		}
		staged = staged[start:]
		if plan.Limit > 0 && len(staged) > plan.Limit {
			staged = staged[:plan.Limit]
		}
		outRows = make([]query.Row, len(staged))
		for i, sr := range staged {
			outRows[i] = sr.row
		}
	}
	if err := checkTxResultSize(outRows, opts.MaxResultBytes); err != nil {
		return nil, nil, err
	}

	return cs, &query.QueryResult{
		Columns: cs.Columns,
		Rows:    outRows,
	}, nil
}

func sqlToCollectionsRowLockMode(m RowLockMode) collections.RowLockMode {
	switch m {
	case RowLockUpdate:
		return collections.RowLockModeUpdate
	case RowLockNoKeyUpdate:
		return collections.RowLockModeNoKeyUpdate
	case RowLockShare:
		return collections.RowLockModeShare
	case RowLockKeyShare:
		return collections.RowLockModeKeyShare
	default:
		return collections.RowLockModeNone
	}
}

func checkTxResultSize(rows []query.Row, maxResultBytes int64) error {
	if maxResultBytes <= 0 {
		return nil
	}
	var resultBytes int64
	for _, r := range rows {
		resultBytes += int64(len(r.ID))
		for _, v := range r.Values {
			resultBytes += query.ValueApproxBytes(v)
		}
		if resultBytes > maxResultBytes {
			return query.ErrResultSizeExceeded
		}
	}
	return nil
}

type txAggAccum struct {
	op       query.AggOp
	count    int64
	sumInt   int64
	sumBig   *big.Int
	sumFloat float64
	hasFloat bool
	hasVal   bool
	best     query.Value
	distinct map[uint64][]query.Value
}

func (a *txAggAccum) add(v query.Value, memUsed *int64, maxMem int64) error {
	switch a.op {
	case query.AggCountStar:
		a.count++
	case query.AggCount:
		if !v.IsNullOrMissing() {
			a.count++
		}
	case query.AggCountDistinct:
		if v.IsNullOrMissing() {
			return nil
		}
		if a.distinct == nil {
			a.distinct = make(map[uint64][]query.Value, 8)
		}
		h := query.HashValue(v)
		for _, prev := range a.distinct[h] {
			if query.ValuesEqualForGroup(prev, v, query.NullSemanticsSQL) {
				return nil
			}
		}
		owned := query.CloneValueOwned(v)
		if memUsed != nil {
			*memUsed += query.ValueApproxBytes(owned) + 64
			if maxMem > 0 && *memUsed > maxMem {
				return query.ErrMemoryLimitExceeded
			}
		}
		a.distinct[h] = append(a.distinct[h], owned)
		a.count++
	case query.AggSum, query.AggAvg:
		if v.IsNullOrMissing() {
			return nil
		}
		switch v.Kind {
		case query.KindInt64, query.KindDateTime:
			a.count++
			a.hasVal = true
			if a.hasFloat {
				a.sumFloat += float64(v.I64)
			} else if a.sumBig != nil {
				a.sumBig.Add(a.sumBig, big.NewInt(v.I64))
			} else {
				sum, err := checkedAddInt64(a.sumInt, v.I64, "")
				if err != nil {
					a.sumBig = big.NewInt(a.sumInt)
					a.sumBig.Add(a.sumBig, big.NewInt(v.I64))
				} else {
					a.sumInt = sum
				}
			}
		case query.KindUint64:
			a.count++
			a.hasVal = true
			if a.hasFloat {
				a.sumFloat += float64(v.U64)
			} else if a.sumBig != nil {
				a.sumBig.Add(a.sumBig, new(big.Int).SetUint64(v.U64))
			} else if v.U64 <= math.MaxInt64 {
				sum, err := checkedAddInt64(a.sumInt, int64(v.U64), "")
				if err != nil {
					a.sumBig = big.NewInt(a.sumInt)
					a.sumBig.Add(a.sumBig, new(big.Int).SetUint64(v.U64))
				} else {
					a.sumInt = sum
				}
			} else {
				a.sumBig = big.NewInt(a.sumInt)
				a.sumBig.Add(a.sumBig, new(big.Int).SetUint64(v.U64))
			}
		case query.KindFloat64:
			if math.IsNaN(v.F64) {
				return nil
			}
			a.count++
			a.hasVal = true
			if !a.hasFloat {
				a.hasFloat = true
				if a.sumBig != nil {
					f, _ := new(big.Float).SetInt(a.sumBig).Float64()
					a.sumFloat = f
					a.sumBig = nil
				} else {
					a.sumFloat = float64(a.sumInt)
				}
			}
			a.sumFloat += v.F64
		}
	case query.AggMin:
		if v.IsNullOrMissing() || (v.Kind == query.KindFloat64 && math.IsNaN(v.F64)) {
			return nil
		}
		if !a.hasVal {
			owned := query.CloneValueOwned(v)
			if memUsed != nil {
				*memUsed += query.ValueApproxBytes(owned)
				if maxMem > 0 && *memUsed > maxMem {
					return query.ErrMemoryLimitExceeded
				}
			}
			a.hasVal = true
			a.best = owned
			return nil
		}
		if cmp, ok := query.CompareValues(v, a.best, query.NullSemanticsSQL); ok && cmp < 0 {
			owned := query.CloneValueOwned(v)
			if memUsed != nil {
				*memUsed += query.ValueApproxBytes(owned) - query.ValueApproxBytes(a.best)
				if maxMem > 0 && *memUsed > maxMem {
					return query.ErrMemoryLimitExceeded
				}
			}
			a.best = owned
		}
	case query.AggMax:
		if v.IsNullOrMissing() || (v.Kind == query.KindFloat64 && math.IsNaN(v.F64)) {
			return nil
		}
		if !a.hasVal {
			owned := query.CloneValueOwned(v)
			if memUsed != nil {
				*memUsed += query.ValueApproxBytes(owned)
				if maxMem > 0 && *memUsed > maxMem {
					return query.ErrMemoryLimitExceeded
				}
			}
			a.hasVal = true
			a.best = owned
			return nil
		}
		if cmp, ok := query.CompareValues(v, a.best, query.NullSemanticsSQL); ok && cmp > 0 {
			owned := query.CloneValueOwned(v)
			if memUsed != nil {
				*memUsed += query.ValueApproxBytes(owned) - query.ValueApproxBytes(a.best)
				if maxMem > 0 && *memUsed > maxMem {
					return query.ErrMemoryLimitExceeded
				}
			}
			a.best = owned
		}
	}
	return nil
}

func (a *txAggAccum) result() query.Value {
	switch a.op {
	case query.AggCountStar, query.AggCount, query.AggCountDistinct:
		return query.Int64Value(a.count)
	case query.AggSum:
		if !a.hasVal {
			return query.NullValue()
		}
		if a.hasFloat {
			return query.Float64Value(a.sumFloat)
		}
		if a.sumBig != nil {
			if a.sumBig.IsInt64() {
				return query.Int64Value(a.sumBig.Int64())
			}
			if a.sumBig.IsUint64() {
				return query.Uint64Value(a.sumBig.Uint64())
			}
			f, _ := new(big.Float).SetInt(a.sumBig).Float64()
			return query.Float64Value(f)
		}
		return query.Int64Value(a.sumInt)
	case query.AggAvg:
		if a.count == 0 {
			return query.NullValue()
		}
		if a.hasFloat {
			return query.Float64Value(a.sumFloat / float64(a.count))
		}
		if a.sumBig != nil {
			f, _ := new(big.Float).SetInt(a.sumBig).Float64()
			return query.Float64Value(f / float64(a.count))
		}
		return query.Float64Value(float64(a.sumInt) / float64(a.count))
	case query.AggMin, query.AggMax:
		if !a.hasVal {
			return query.NullValue()
		}
		return a.best
	default:
		return query.NullValue()
	}
}

func executeGroupedSelectInTx(
	ctx context.Context,
	col *collections.Collection,
	tx *collections.Transaction,
	txMeta collections.CollectionMeta,
	stagedTemplateJSON map[string]map[string][]byte,
	tableName string,
	plan query.QueryPlan,
	qParams []query.Value,
	resolveDocSlot func(string) int,
	pathsPtr *[]string,
	needsDocPtr *bool,
	compiledFilter *query.CompiledExpr,
	docFmt collections.DocumentFormat,
	opts query.QueryOptions,
	maxMem int64,
) (*query.QueryResult, error) {
	gb := plan.GroupBy
	compiledKeys := make([]*query.CompiledExpr, len(gb.Keys))
	for i, k := range gb.Keys {
		var err error
		compiledKeys[i], err = query.CompileExpr(k.Expr, resolveDocSlot, qParams)
		if err != nil {
			return nil, err
		}
	}
	compiledAggArgs := make([]*query.CompiledExpr, len(gb.Aggs))
	for i, ag := range gb.Aggs {
		if ag.Expr != nil {
			var err error
			compiledAggArgs[i], err = query.CompileExpr(ag.Expr, resolveDocSlot, qParams)
			if err != nil {
				return nil, err
			}
		}
	}

	// Build post-group slot map (keys followed by aggs).
	groupSlot := make(map[string]int, len(gb.Keys)+len(gb.Aggs))
	for i, k := range gb.Keys {
		groupSlot[k.Name] = i
	}
	for i, ag := range gb.Aggs {
		groupSlot[ag.Name] = len(gb.Keys) + i
	}
	resolveGroupSlot := func(name string) int {
		if idx, ok := groupSlot[name]; ok {
			return idx
		}
		return -1
	}

	var compiledHaving *query.CompiledExpr
	if plan.Having != nil {
		var err error
		compiledHaving, err = query.CompileExpr(plan.Having, resolveGroupSlot, qParams)
		if err != nil {
			return nil, err
		}
	}
	compiledProj := make([]*query.CompiledExpr, len(plan.PostProject))
	for i, ne := range plan.PostProject {
		var err error
		compiledProj[i], err = query.CompileExpr(ne.Expr, resolveGroupSlot, qParams)
		if err != nil {
			return nil, err
		}
	}
	compiledOrder := make([]*query.CompiledExpr, len(plan.OrderBy))
	for i, ob := range plan.OrderBy {
		expr := ob.Expr
		if expr == nil && ob.Field != "" {
			expr = query.Field(ob.Field)
		}
		var err error
		compiledOrder[i], err = query.CompileExpr(expr, resolveGroupSlot, qParams)
		if err != nil {
			return nil, err
		}
	}

	paths := *pathsPtr
	var proj *collections.RowFieldProjector
	if len(paths) > 0 && col != nil {
		var err error
		proj, err = col.NewRowFieldProjector(paths, collections.RowFieldProjectorOptions{})
		if err != nil {
			return nil, err
		}
		defer func() { _ = proj.Close() }()
	}

	var mat *collections.StoredDocumentJSONMaterializer
	defer func() {
		if mat != nil {
			_ = mat.Close()
		}
	}()
	if docFmt == collections.DocumentFormatTemplateV1 && needsDocPtr != nil && *needsDocPtr && col != nil {
		var matErr error
		mat, matErr = col.NewStoredDocumentJSONMaterializer()
		if matErr != nil {
			return nil, matErr
		}
	}

	arena := query.NewByteArena(maxMem)
	defer arena.Release()

	type groupState struct {
		keys []query.Value
		aggs []txAggAccum
	}
	var groups []*groupState
	buckets := make(map[uint64][]int)

	newGroup := func(keys []query.Value) *groupState {
		aggs := make([]txAggAccum, len(gb.Aggs))
		for i, ag := range gb.Aggs {
			aggs[i].op = ag.Op
		}
		ownedKeys := make([]query.Value, len(keys))
		for i, kv := range keys {
			ownedKeys[i] = query.CloneValueOwned(kv)
		}
		return &groupState{keys: ownedKeys, aggs: aggs}
	}

	scalars := make([]collections.ProjectedScalar, len(paths))
	tuple := make([]query.Value, len(paths))
	keyBuf := make([]query.Value, len(gb.Keys))

	maxScan := math.MaxInt
	if opts.MaxScanDocs > 0 && opts.MaxScanDocs < int64(maxScan) {
		maxScan = int(opts.MaxScanDocs)
	}

	var memUsed int64
	var scanned int64
	truncated, err := tx.Scan(tableName, maxScan, func(rec collections.DocumentRecord) (bool, error) {
		scanned++
		if scanned&255 == 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		arena.Reset()
		rowDoc := rec.Document
		rowFmt := docFmt
		rowMat := mat
		if docFmt == collections.DocumentFormatTemplateV1 {
			if stagedRaw, ok := lookupStagedTemplateJSON(stagedTemplateJSON, tableName, rec.ID); ok {
				rowDoc = stagedRaw
				rowFmt = collections.DocumentFormatJSON
				rowMat = nil
				if len(paths) > 0 {
					if err := extractJSONFieldsForTx(stagedRaw, paths, txMeta.Options.RowSchema, tuple); err != nil {
						return false, err
					}
				}
			} else if proj != nil {
				if _, err := proj.Extract(rec.Document, scalars); err != nil {
					return false, err
				}
				if err := fillTupleFromScalarsForTx(col, docFmt, rec.Document, paths, scalars, tuple); err != nil {
					return false, err
				}
			} else if len(paths) > 0 {
				if err := extractDocFieldsWithoutColForTx(docFmt, rec.Document, paths, txMeta.Options.RowSchema, tuple); err != nil {
					return false, err
				}
			}
		} else if proj != nil {
			if _, err := proj.Extract(rec.Document, scalars); err != nil {
				return false, err
			}
			if err := fillTupleFromScalarsForTx(col, docFmt, rec.Document, paths, scalars, tuple); err != nil {
				return false, err
			}
		} else if len(paths) > 0 {
			if err := extractDocFieldsWithoutColForTx(docFmt, rec.Document, paths, txMeta.Options.RowSchema, tuple); err != nil {
				return false, err
			}
		}
		meta := query.RowMeta{
			ID:        rec.ID,
			Document:  rowDoc,
			DocFormat: rowFmt,
			Mat:       rowMat,
		}
		if compiledFilter != nil {
			ok, err := compiledFilter.EvalBool(tuple, meta, arena, query.NullSemanticsSQL)
			if err != nil {
				return false, err
			}
			if !ok {
				return true, nil
			}
		}
		for i, ke := range compiledKeys {
			kv, err := ke.Eval(tuple, meta, arena, query.NullSemanticsSQL)
			if err != nil {
				return false, err
			}
			if kv.Kind == query.KindMissing {
				kv = query.NullValue()
			}
			keyBuf[i] = kv
		}

		h := query.HashValueTuple(keyBuf)
		var gs *groupState
		for _, idx := range buckets[h] {
			if valueTuplesEqual(groups[idx].keys, keyBuf) {
				gs = groups[idx]
				break
			}
		}
		if gs == nil {
			groupBytes := int64(128) + int64(len(gb.Keys))*32 + int64(len(gb.Aggs))*96
			for _, kv := range keyBuf {
				groupBytes += query.ValueApproxBytes(kv)
			}
			memUsed += groupBytes
			if maxMem > 0 && memUsed > maxMem {
				return false, query.ErrMemoryLimitExceeded
			}
			gs = newGroup(keyBuf)
			buckets[h] = append(buckets[h], len(groups))
			groups = append(groups, gs)
		}
		for i, ag := range gb.Aggs {
			if ag.Op == query.AggCountStar {
				if err := gs.aggs[i].add(query.NullValue(), &memUsed, maxMem); err != nil {
					return false, err
				}
				continue
			}
			av, err := compiledAggArgs[i].Eval(tuple, meta, arena, query.NullSemanticsSQL)
			if err != nil {
				return false, err
			}
			if err := gs.aggs[i].add(av, &memUsed, maxMem); err != nil {
				return false, err
			}
		}
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	if truncated && opts.MaxScanDocs > 0 {
		return nil, query.ErrScanLimitExceeded
	}

	// Ungrouped aggregate on empty input produces 1 row (SQL semantics: COUNT(*)=0, SUM=NULL).
	if len(groups) == 0 && len(gb.Keys) == 0 {
		groups = append(groups, newGroup(nil))
	}

	type stagedRow struct {
		row       query.Row
		orderVals []query.Value
	}
	staged := make([]stagedRow, 0, len(groups))
	grpTuple := make([]query.Value, len(gb.Keys)+len(gb.Aggs))
	var emptyMeta query.RowMeta

	for _, gs := range groups {
		arena.Reset()
		copy(grpTuple, gs.keys)
		for i := range gs.aggs {
			grpTuple[len(gb.Keys)+i] = gs.aggs[i].result()
		}
		if compiledHaving != nil {
			ok, err := compiledHaving.EvalBool(grpTuple, emptyMeta, arena, query.NullSemanticsSQL)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
		}
		vals := make([]query.Value, len(compiledProj))
		for i, ce := range compiledProj {
			v, err := ce.Eval(grpTuple, emptyMeta, arena, query.NullSemanticsSQL)
			if err != nil {
				return nil, err
			}
			vals[i] = query.CloneValueOwned(v)
		}
		var orderVals []query.Value
		if len(compiledOrder) > 0 {
			orderVals = make([]query.Value, len(compiledOrder))
			for i, ce := range compiledOrder {
				v, err := ce.Eval(grpTuple, emptyMeta, arena, query.NullSemanticsSQL)
				if err != nil {
					return nil, err
				}
				orderVals[i] = query.CloneValueOwned(v)
			}
		}
		outBytes := int64(64)
		for _, v := range vals {
			outBytes += query.ValueApproxBytes(v)
		}
		for _, v := range orderVals {
			outBytes += query.ValueApproxBytes(v)
		}
		memUsed += outBytes
		if maxMem > 0 && memUsed > maxMem {
			return nil, query.ErrMemoryLimitExceeded
		}
		staged = append(staged, stagedRow{
			row:       query.Row{Values: vals},
			orderVals: orderVals,
		})
	}

	if plan.Distinct && len(staged) > 1 {
		seen := make(map[uint64][]int, len(staged))
		deduped := staged[:0]
		for _, sr := range staged {
			h := query.HashValueTuple(sr.row.Values)
			dup := false
			for _, prevIdx := range seen[h] {
				if valueTuplesEqual(deduped[prevIdx].row.Values, sr.row.Values) {
					dup = true
					break
				}
			}
			if !dup {
				seen[h] = append(seen[h], len(deduped))
				deduped = append(deduped, sr)
			}
		}
		staged = deduped
	}

	if len(plan.OrderBy) > 0 && len(staged) > 1 {
		sort.SliceStable(staged, func(i, j int) bool {
			for k, ob := range plan.OrderBy {
				cmp := query.CompareForSort(staged[i].orderVals[k], staged[j].orderVals[k], query.NullSemanticsSQL, ob.Desc, ob.NullsLast)
				if cmp != 0 {
					return cmp < 0
				}
			}
			return false
		})
	}

	start := plan.Offset
	if start < 0 {
		start = 0
	}
	if start > len(staged) {
		start = len(staged)
	}
	staged = staged[start:]
	if plan.Limit > 0 && len(staged) > plan.Limit {
		staged = staged[:plan.Limit]
	}

	outRows := make([]query.Row, len(staged))
	for i, sr := range staged {
		outRows[i] = sr.row
	}
	if err := checkTxResultSize(outRows, opts.MaxResultBytes); err != nil {
		return nil, err
	}
	return &query.QueryResult{Rows: outRows}, nil
}

func valueTuplesEqual(a, b []query.Value) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !query.ValuesEqualForGroup(a[i], b[i], query.NullSemanticsSQL) {
			return false
		}
	}
	return true
}
