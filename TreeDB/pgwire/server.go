package pgwire

import (
	"context"
	"crypto/rand"
	stdsql "database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/query"
	tdbsql "github.com/snissn/gomap/TreeDB/sql"
)

// Config configures a PostgreSQL Wire Protocol v3 Server.
type Config struct {
	// DefaultEngine, when non-empty (e.g. "row", "column", "hybrid", "vector", "document"),
	// is automatically injected into CREATE TABLE statements that omit an explicit ENGINE clause.
	DefaultEngine string

	// DefaultFormat sets the default DocumentFormat for auto-created document collections.
	DefaultFormat collections.DocumentFormat

	// MaxFrameBytes bounds incoming PG wire message lengths (defaults to 64 MiB).
	MaxFrameBytes int

	// SQLOptions are forwarded to tdbsql.OpenDB when DB is nil.
	SQLOptions []tdbsql.Option

	// AllowCopyFromFile enables server-side `COPY <table> FROM '<path_or_glob>'`.
	// Disabled (fail-closed) by default for untrusted remote connections.
	AllowCopyFromFile bool

	// CopyFromRoots restricts `COPY <table> FROM '<path_or_glob>'` to files whose
	// symlink-resolved canonical paths reside within one of these directories.
	CopyFromRoots []string

	// DB optionally overrides the *sql.DB used by the server (e.g., for testing
	// custom drivers or mock transaction semantics). When set, Server.Close does
	// not close DB.
	DB *stdsql.DB
}

type backendKey struct {
	pid    int32
	secret int32
}

// Server implements a pure-Go PostgreSQL Wire Protocol v3 server backed by TreeDB/sql.
type Server struct {
	mgr       *collections.CollectionManager
	connector *tdbsql.Connector
	db        *stdsql.DB
	ownsDB    bool
	cfg       Config
	nextPID   atomic.Int32
	baseCtx   context.Context
	cancelFn  context.CancelFunc

	mu       sync.Mutex
	ln       net.Listener
	closed   bool
	conns    map[net.Conn]struct{}
	backends map[backendKey]*connHandler

	wg        sync.WaitGroup
	closeOnce sync.Once
}

// New creates a new PG wire v3 Server backed by mgr.
func New(mgr *collections.CollectionManager, cfg Config) *Server {
	if cfg.MaxFrameBytes <= 0 {
		cfg.MaxFrameBytes = DefaultMaxFrameBytes
	}
	cfg.DefaultEngine = strings.ToLower(strings.TrimSpace(cfg.DefaultEngine))

	var (
		db        *stdsql.DB
		connector *tdbsql.Connector
		ownsDB    bool
	)
	if cfg.DB != nil {
		db = cfg.DB
	} else if mgr != nil {
		opts := make([]tdbsql.Option, 0, len(cfg.SQLOptions)+3)
		if cfg.DefaultFormat != "" {
			opts = append(opts, tdbsql.WithDefaultFormat(cfg.DefaultFormat))
		}
		opts = append(opts, cfg.SQLOptions...)
		// Apply server-level COPY FROM security guardrails last so cfg.SQLOptions
		// cannot relax AllowCopyFromFile or CopyFromRoots.
		opts = append(opts, tdbsql.WithAllowCopyFromFile(cfg.AllowCopyFromFile))
		opts = append(opts, tdbsql.WithCopyFromRoots(cfg.CopyFromRoots))
		connector = tdbsql.NewConnector(mgr, opts...)
		db = stdsql.OpenDB(connector)
		ownsDB = true
	}

	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		mgr:       mgr,
		connector: connector,
		db:        db,
		ownsDB:    ownsDB,
		cfg:       cfg,
		baseCtx:   ctx,
		cancelFn:  cancel,
		conns:     make(map[net.Conn]struct{}),
		backends:  make(map[backendKey]*connHandler),
	}
	s.nextPID.Store(1000)
	return s
}

// Listen creates a TCP or Unix domain socket listener. For Unix sockets, any
// stale socket file at addr is safely removed only if it is actually a socket.
// A Server supports at most one active listener.
func (s *Server) Listen(network, addr string) (net.Listener, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, net.ErrClosed
	}
	if s.ln != nil {
		s.mu.Unlock()
		return nil, errors.New("pgwire: server is already listening")
	}
	s.mu.Unlock()

	switch network {
	case "tcp", "tcp4", "tcp6":
	case "unix":
		if addr == "" {
			return nil, errors.New("pgwire: unix socket address cannot be empty")
		}
		if fi, err := os.Lstat(addr); err == nil {
			if fi.Mode()&os.ModeSocket == 0 {
				return nil, fmt.Errorf("pgwire: refusing to remove non-socket path %q", addr)
			}
			probeConn, dialErr := net.DialTimeout("unix", addr, 200*time.Millisecond)
			if dialErr == nil {
				_ = probeConn.Close()
				return nil, fmt.Errorf("pgwire: unix socket %q is already in use", addr)
			}
			if isUnixSocketConnRefused(dialErr) {
				if err := os.Remove(addr); err != nil && !os.IsNotExist(err) {
					return nil, fmt.Errorf("pgwire: remove stale unix socket %q: %w", addr, err)
				}
			} else if !errors.Is(dialErr, os.ErrNotExist) {
				return nil, fmt.Errorf("pgwire: probe existing unix socket %q: %w", addr, dialErr)
			}
		} else if !os.IsNotExist(err) {
			return nil, fmt.Errorf("pgwire: stat unix socket %q: %w", addr, err)
		}
	default:
		return nil, fmt.Errorf("pgwire: unsupported network %q (expected tcp or unix)", network)
	}

	ln, err := net.Listen(network, addr)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = ln.Close()
		return nil, net.ErrClosed
	}
	if s.ln != nil {
		s.mu.Unlock()
		_ = ln.Close()
		return nil, errors.New("pgwire: server is already listening")
	}
	s.ln = ln
	s.mu.Unlock()
	return ln, nil
}

// isUnixSocketConnRefused reports whether dialing an existing unix socket path
// failed with connection refused, including Windows WSAECONNREFUSED (10061),
// which does not match syscall.ECONNREFUSED in Go's stdlib syscall package.
func isUnixSocketConnRefused(err error) bool {
	if errors.Is(err, syscall.ECONNREFUSED) {
		return true
	}
	const wsaeconnrefused = syscall.Errno(10061)
	return runtime.GOOS == "windows" && errors.Is(err, wsaeconnrefused)
}

// Addr returns the bound listener address, or nil if not listening.
func (s *Server) Addr() net.Addr {
	s.mu.Lock()
	ln := s.ln
	s.mu.Unlock()
	if ln == nil {
		return nil
	}
	return ln.Addr()
}

// ListenAndServe listens on network/addr and serves PG wire connections until Close.
func (s *Server) ListenAndServe(network, addr string) error {
	ln, err := s.Listen(network, addr)
	if err != nil {
		return err
	}
	return s.Serve(ln)
}

// Serve accepts connections on ln until Close is called or ln returns a fatal error.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	if s.ln == nil {
		s.ln = ln
	} else if s.ln != ln {
		s.mu.Unlock()
		return errors.New("pgwire: server is already serving a different listener")
	}
	s.mu.Unlock()

	for {
		conn, err := ln.Accept()
		if err != nil {
			s.mu.Lock()
			closed := s.closed
			s.mu.Unlock()
			if closed || errors.Is(err, net.ErrClosed) {
				return nil
			}
			return err
		}
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return nil
		}
		s.conns[conn] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()

		go s.serveConn(conn)
	}
}

// Close stops accepting new connections, cancels active queries, closes all
// active client connections, and waits for handler goroutines to drain.
func (s *Server) Close() error {
	var firstErr error
	s.closeOnce.Do(func() {
		s.cancelFn()

		s.mu.Lock()
		s.closed = true
		ln := s.ln
		conns := make([]net.Conn, 0, len(s.conns))
		for c := range s.conns {
			conns = append(conns, c)
		}
		backends := make([]*connHandler, 0, len(s.backends))
		for _, h := range s.backends {
			backends = append(backends, h)
		}
		s.mu.Unlock()

		if ln != nil {
			if err := ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				firstErr = err
			}
		}
		for _, h := range backends {
			h.cancelActiveQuery()
		}
		for _, c := range conns {
			_ = c.Close()
		}
		s.wg.Wait()

		if s.ownsDB && s.db != nil {
			if err := s.db.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	})
	return firstErr
}

func (s *Server) cancelBackend(pid, secret int32) {
	s.mu.Lock()
	h := s.backends[backendKey{pid: pid, secret: secret}]
	s.mu.Unlock()
	if h != nil {
		h.cancelActiveQuery()
	}
}

func (s *Server) serveConn(nc net.Conn) {
	defer s.wg.Done()
	defer func() {
		s.mu.Lock()
		delete(s.conns, nc)
		s.mu.Unlock()
		_ = nc.Close()
	}()

	wc := newWireConn(nc, s.cfg.MaxFrameBytes)

	// Startup handshake (handles SSLRequest, GSSENCRequest, CancelRequest, StartupMessage).
	var startup startupPacket
	for {
		pkt, err := wc.readStartupPacket()
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				pgErr := MapError(err)
				_ = wc.writeErrorResponse(pgErr.Code, pgErr.Message)
				_ = wc.flush()
			}
			return
		}
		switch pkt.code {
		case SSLRequestCode, GSSENCRequestCode:
			if err := wc.writeRawByte('N'); err != nil {
				return
			}
			if err := wc.flush(); err != nil {
				return
			}
			continue
		case CancelRequestCode:
			s.cancelBackend(pkt.pid, pkt.secret)
			return
		case ProtocolVersion30:
			startup = pkt
		default:
			_ = wc.writeErrorResponse(SQLStateProtocolViolation, "unsupported protocol version")
			_ = wc.flush()
			return
		}
		break
	}

	pid := s.nextPID.Add(1)
	secret := randomSecret()
	key := backendKey{pid: pid, secret: secret}

	var sqlConn *stdsql.Conn
	if s.db != nil {
		var err error
		sqlConn, err = s.db.Conn(s.baseCtx)
		if err != nil {
			pgErr := MapError(err)
			_ = wc.writeErrorResponse(pgErr.Code, pgErr.Message)
			_ = wc.flush()
			return
		}
	}

	h := &connHandler{
		srv:     s,
		nc:      nc,
		wc:      wc,
		sqlConn: sqlConn,
		pid:     pid,
		secret:  secret,
		txState: 'I',
		params:  startup.params,
		session: map[string]string{
			"server_version":              "17.0 (TreeDB)",
			"client_encoding":             "UTF8",
			"server_encoding":             "UTF8",
			"standard_conforming_strings": "on",
			"integer_datetimes":           "on",
			"DateStyle":                   "ISO, MDY",
			"TimeZone":                    "UTC",
			"bytea_output":                "hex",
			"transaction_isolation":       "repeatable read",
			"fsync":                       "on",
			"synchronous_commit":          "on",
			"full_page_writes":            "on",
		},
		stmts:   make(map[string]*preparedStmt),
		portals: make(map[string]*portal),
	}
	if app, ok := startup.params["application_name"]; ok && app != "" {
		h.session["application_name"] = app
	}
	h.dbName = h.databaseName()
	h.dbCtx = tdbsql.WithSessionParamLookup(tdbsql.WithDatabaseName(s.baseCtx, h.dbName), h.lookupSessionParam)

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		h.cleanup()
		return
	}
	s.backends[key] = h
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.backends, key)
		s.mu.Unlock()
		h.cleanup()
	}()

	// Send startup confirmation messages.
	if err := h.sendStartupResponse(); err != nil {
		return
	}

	h.runLoop()
}

func randomSecret() int32 {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 0x54444231
	}
	v := int32(binary.BigEndian.Uint32(b[:]))
	if v == 0 {
		v = 1
	}
	return v
}

type stmtKind uint8

const (
	stmtKindEmpty stmtKind = iota
	stmtKindQuery
	stmtKindExec
	stmtKindSession
	stmtKindTxn
	stmtKindCopy
)

type preparedStmt struct {
	name         string
	rawSQL       string
	rewrittenSQL string
	ast          tdbsql.Stmt
	stmt         *stdsql.Stmt
	paramOIDs    []uint32
	cols         []colDesc
	returnsRows  bool
	kind         stmtKind
	tag          string // fixed tag like "CREATE TABLE" or prefix like "SELECT "
	tagHasCount  bool

	// Precomputed StreamSelect eligibility and column projection metadata
	// populated once at Parse time; live RowSchema OIDs are still validated on
	// every Execute via validateStreamSelectCols.
	streamSel            *tdbsql.SelectStmt
	isSimpleStreamSelect bool
	isSimpleStreamStar   bool
	simpleStreamColNames []string
}

func initStreamSelectMeta(ps *preparedStmt) {
	if ps == nil || !ps.returnsRows || len(ps.cols) == 0 {
		return
	}
	sel, ok := ps.ast.(*tdbsql.SelectStmt)
	if !ok || sel == nil {
		return
	}
	if sel.Explain || sel.HasExtended || sel.Distinct || len(sel.With) > 0 ||
		sel.From.Name == "" || sel.From.Subquery != nil ||
		sel.Join != nil || len(sel.ExtraJoins) > 0 || sel.Unnest != nil {
		return
	}
	ps.streamSel = sel
	if len(sel.Select) == 1 && sel.Select[0].Star {
		ps.isSimpleStreamStar = true
		return
	}
	if len(sel.Select) != len(ps.cols) {
		return
	}
	colNames := make([]string, len(sel.Select))
	for i, item := range sel.Select {
		if item.Star {
			return
		}
		id, ok := item.Expr.(*tdbsql.IdentExpr)
		if !ok || len(id.Parts) == 0 {
			return
		}
		if len(id.Parts) == 1 {
			colNames[i] = id.Parts[0]
		} else if len(id.Parts) == 2 && (id.Parts[0] == sel.From.Name || (sel.From.Alias != "" && id.Parts[0] == sel.From.Alias)) {
			colNames[i] = id.Parts[1]
		} else {
			return
		}
	}
	ps.simpleStreamColNames = colNames
	ps.isSimpleStreamSelect = true
}

type portal struct {
	name             string
	ps               *preparedStmt
	args             []any
	streamParams     []tdbsql.ParamValue
	paramArena       []byte
	hasStreamParams  bool
	argsMaterialized bool
	cols             []colDesc
	rows             *stdsql.Rows
	rowsSent         int64
	completed        bool
	rowCancel        context.CancelFunc
	savepointDepth   int
}

func (p *portal) materializeArgs() {
	if !p.hasStreamParams || p.argsMaterialized {
		return
	}
	n := len(p.streamParams)
	if cap(p.args) < n {
		p.args = make([]any, n)
	} else {
		if n < len(p.args) {
			clear(p.args[n:])
		}
		p.args = p.args[:n]
	}
	for i, pv := range p.streamParams {
		v := pv.Val
		switch v.Kind {
		case query.KindMissing, query.KindNull:
			p.args[i] = nil
		case query.KindBool:
			p.args[i] = v.Bool
		case query.KindInt64:
			p.args[i] = v.I64
		case query.KindUint64:
			p.args[i] = int64(v.U64)
		case query.KindFloat64:
			p.args[i] = v.F64
		case query.KindString:
			if len(v.Bytes) == 0 {
				p.args[i] = ""
			} else {
				p.args[i] = string(v.Bytes)
			}
		case query.KindBytes:
			cp := make([]byte, len(v.Bytes))
			copy(cp, v.Bytes)
			p.args[i] = cp
		default:
			p.args[i] = nil
		}
	}
	p.argsMaterialized = true
}

func (p *portal) closeRows() {
	if p.rows != nil {
		_ = p.rows.Close()
		p.rows = nil
	}
	if p.rowCancel != nil {
		p.rowCancel()
		p.rowCancel = nil
	}
}

const (
	SQLStateActiveSQLTransaction = "25001"
)

type localSessionUndoEntry struct {
	savepointDepth int
	key            string
	prevVal        string
	hadPrev        bool
}

func cloneTxOptions(opts *stdsql.TxOptions) *stdsql.TxOptions {
	if opts == nil {
		return &stdsql.TxOptions{}
	}
	cp := *opts
	return &cp
}

type connHandler struct {
	srv        *Server
	nc         net.Conn
	wc         *wireConn
	sqlConn    *stdsql.Conn
	tx         *stdsql.Tx
	txOpts     *stdsql.TxOptions
	implicitTx *stdsql.Tx
	pid        int32
	secret     int32

	txState             byte // 'I' idle, 'T' in txn, 'E' failed txn
	txHasExecutedQuery  bool
	skipUntilSync       bool
	discardTrailingCopy bool

	params              map[string]string
	session             map[string]string
	hasCustomSearchPath bool
	localSessionUndo    []localSessionUndoEntry
	dbName              string
	dbCtx               context.Context

	stmts          map[string]*preparedStmt
	portals        map[string]*portal
	unnamedPortal  portal
	savepointNames []string

	// Reusable per-connection row scanning buffers to avoid per-row allocs.
	scanVals []any
	scanPtrs []any

	// Reusable StreamSelect callback state to avoid per-Execute closure allocs.
	streamPortal     *portal
	streamRows       int64
	streamWireErr    error
	streamValidateFn func(cols []string, schema *collections.RowSchema) bool
	streamEmitFn     func(vals []query.Value) error

	activeMu     sync.Mutex
	activeCancel context.CancelFunc
}

func (c *connHandler) databaseName() string {
	if c != nil {
		if c.dbName != "" {
			return c.dbName
		}
		if dbName := c.params["database"]; dbName != "" {
			return dbName
		}
	}
	return "treedb"
}

func (c *connHandler) baseDatabaseCtx() context.Context {
	if c != nil && c.dbCtx != nil {
		return c.dbCtx
	}
	var base context.Context
	if c != nil && c.srv != nil && c.srv.baseCtx != nil {
		base = c.srv.baseCtx
	} else {
		base = context.Background()
	}
	return tdbsql.WithSessionParamLookup(tdbsql.WithDatabaseName(base, c.databaseName()), c.lookupSessionParam)
}

func (c *connHandler) beginActiveCtx() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(c.baseDatabaseCtx())
	c.activeMu.Lock()
	c.activeCancel = cancel
	c.activeMu.Unlock()
	return ctx, cancel
}

func (c *connHandler) endActiveCtx(cancel context.CancelFunc) {
	c.activeMu.Lock()
	c.activeCancel = nil
	c.activeMu.Unlock()
	cancel()
}

func (c *connHandler) ensureStreamCallbacks() {
	if c.streamValidateFn != nil {
		return
	}
	c.streamValidateFn = func(cols []string, schema *collections.RowSchema) bool {
		p := c.streamPortal
		return c.validateStreamSelectCols(p.ps, cols, schema, p.cols)
	}
	c.streamEmitFn = func(vals []query.Value) error {
		if werr := c.wc.appendBatchedQueryValueDataRow(vals, c.streamPortal.cols); werr != nil {
			var encErr valueEncodeError
			if !errors.As(werr, &encErr) {
				c.streamWireErr = werr
			}
			return werr
		}
		c.streamRows++
		return nil
	}
}

func (c *connHandler) cancelActiveQuery() {
	c.activeMu.Lock()
	cancel := c.activeCancel
	c.activeMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (c *connHandler) closeAllPortals() {
	for name, p := range c.portals {
		p.closeRows()
		delete(c.portals, name)
	}
	c.unnamedPortal.closeRows()
	c.unnamedPortal.ps = nil
	c.unnamedPortal.rowsSent = 0
	c.unnamedPortal.completed = false
	c.unnamedPortal.savepointDepth = 0
	c.unnamedPortal.hasStreamParams = false
	c.unnamedPortal.argsMaterialized = false
	if len(c.unnamedPortal.args) > 0 {
		clear(c.unnamedPortal.args)
		c.unnamedPortal.args = c.unnamedPortal.args[:0]
	}
	if len(c.unnamedPortal.streamParams) > 0 {
		clear(c.unnamedPortal.streamParams)
		c.unnamedPortal.streamParams = c.unnamedPortal.streamParams[:0]
	}
	if cap(c.unnamedPortal.paramArena) > maxRetainedBufCap {
		c.unnamedPortal.paramArena = nil
	} else {
		c.unnamedPortal.paramArena = c.unnamedPortal.paramArena[:0]
	}
}

func (c *connHandler) closePortalsAfterSavepoint(targetDepth int) {
	for name, p := range c.portals {
		if p.savepointDepth > targetDepth {
			p.closeRows()
			delete(c.portals, name)
		}
	}
	if c.unnamedPortal.ps != nil && c.unnamedPortal.savepointDepth > targetDepth {
		c.unnamedPortal.closeRows()
		c.unnamedPortal.ps = nil
		c.unnamedPortal.rowsSent = 0
		c.unnamedPortal.completed = false
		c.unnamedPortal.savepointDepth = 0
		c.unnamedPortal.hasStreamParams = false
		c.unnamedPortal.argsMaterialized = false
		if len(c.unnamedPortal.args) > 0 {
			clear(c.unnamedPortal.args)
			c.unnamedPortal.args = c.unnamedPortal.args[:0]
		}
		if len(c.unnamedPortal.streamParams) > 0 {
			clear(c.unnamedPortal.streamParams)
			c.unnamedPortal.streamParams = c.unnamedPortal.streamParams[:0]
		}
	}
}

func (c *connHandler) promotePortalsForRelease(targetDepth int) {
	for _, p := range c.portals {
		if p.savepointDepth > targetDepth {
			p.savepointDepth = targetDepth
		}
	}
	if c.unnamedPortal.ps != nil && c.unnamedPortal.savepointDepth > targetDepth {
		c.unnamedPortal.savepointDepth = targetDepth
	}
}

func (c *connHandler) cleanup() {
	c.cancelActiveQuery()
	c.closeAllPortals()
	for _, ps := range c.stmts {
		if ps.stmt != nil {
			_ = ps.stmt.Close()
			ps.stmt = nil
		}
	}
	if c.tx != nil {
		_ = c.tx.Rollback()
		c.tx = nil
	}
	c.txOpts = nil
	c.txHasExecutedQuery = false
	c.localSessionUndo = nil
	c.rollbackImplicitTx()
	if c.sqlConn != nil {
		_ = c.sqlConn.Close()
		c.sqlConn = nil
	}
}

func (c *connHandler) sendStartupResponse() error {
	if err := c.wc.writeAuthOK(); err != nil {
		return err
	}
	startupParams := [][2]string{
		{"server_version", "17.0 (TreeDB)"},
		{"client_encoding", "UTF8"},
		{"server_encoding", "UTF8"},
		{"standard_conforming_strings", "on"},
		{"integer_datetimes", "on"},
		{"DateStyle", "ISO, MDY"},
		{"TimeZone", "UTC"},
		{"bytea_output", "hex"},
	}
	for _, kv := range startupParams {
		if err := c.wc.writeParamStatus(kv[0], kv[1]); err != nil {
			return err
		}
	}
	if err := c.wc.writeBackendKeyData(c.pid, c.secret); err != nil {
		return err
	}
	if err := c.wc.writeReadyForQuery(c.txState); err != nil {
		return err
	}
	return c.wc.flush()
}

func (c *connHandler) runLoop() {
	for {
		msgType, payload, err := c.wc.readMessage()
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				pgErr := MapError(err)
				_ = c.wc.writeErrorResponse(pgErr.Code, pgErr.Message)
				_ = c.wc.flush()
			}
			return
		}

		if msgType == msgTerminate {
			return
		}

		if c.skipUntilSync {
			switch msgType {
			case msgFlush:
				if err := c.wc.flush(); err != nil {
					return
				}
			case msgSync:
				c.skipUntilSync = false
				if c.tx == nil {
					c.closeAllPortals()
				}
				if err := c.wc.writeReadyForQuery(c.txState); err != nil {
					return
				}
				if err := c.wc.flush(); err != nil {
					return
				}
			default:
				// Ignore all messages (including Query and COPY frames) until Sync.
			}
			continue
		}

		if c.discardTrailingCopy {
			switch msgType {
			case msgCopyData:
				continue
			case msgCopyDone, msgCopyFail:
				c.discardTrailingCopy = false
				continue
			default:
				c.discardTrailingCopy = false
			}
		}

		switch msgType {
		case msgQuery:
			if err := c.handleSimpleQuery(payload); err != nil {
				return
			}
		case msgParse:
			if err := c.handleParse(payload); err != nil {
				return
			}
		case msgBind:
			if err := c.handleBind(payload); err != nil {
				return
			}
		case msgDescribe:
			if err := c.handleDescribe(payload); err != nil {
				return
			}
		case msgExecute:
			if err := c.handleExecute(payload); err != nil {
				return
			}
		case msgClose:
			if err := c.handleClose(payload); err != nil {
				return
			}
		case msgFlush:
			if err := c.wc.flush(); err != nil {
				return
			}
		case msgSync:
			if c.tx == nil {
				c.closeAllPortals()
			}
			if err := c.commitImplicitTx(); err != nil {
				pgErr := MapError(err)
				if werr := c.wc.writeErrorResponse(pgErr.Code, pgErr.Message); werr != nil {
					return
				}
			}
			if err := c.wc.writeReadyForQuery(c.txState); err != nil {
				return
			}
			if err := c.wc.flush(); err != nil {
				return
			}
		default:
			err := &PGError{Code: SQLStateProtocolViolation, Message: fmt.Sprintf("unsupported message type %q", msgType)}
			if c.implicitTx != nil {
				if werr := c.failExtended(err); werr != nil {
					return
				}
				continue
			}
			if werr := c.failSimple(err); werr != nil {
				return
			}
		}
	}
}

func (c *connHandler) failExtended(err error) error {
	if c.tx == nil {
		c.closeAllPortals()
	}
	c.rollbackImplicitTx()
	if c.txState == 'T' {
		c.txState = 'E'
	}
	c.skipUntilSync = true
	pgErr := MapError(err)
	if werr := c.wc.writeErrorResponse(pgErr.Code, pgErr.Message); werr != nil {
		return werr
	}
	return c.wc.flush()
}

func (c *connHandler) failSimple(err error) error {
	if c.txState == 'T' {
		c.txState = 'E'
	}
	pgErr := MapError(err)
	if werr := c.wc.writeErrorResponse(pgErr.Code, pgErr.Message); werr != nil {
		return werr
	}
	if werr := c.wc.writeReadyForQuery(c.txState); werr != nil {
		return werr
	}
	return c.wc.flush()
}

func (c *connHandler) handleSimpleQuery(payload []byte) error {
	queryStr, _, err := readCString(payload, 0)
	if err != nil {
		return c.failSimple(err)
	}
	first, rest, err := splitSQLStatements(queryStr)
	if err != nil {
		return c.failSimple(err)
	}
	if first == "" {
		if err := c.wc.writeEmptyQueryResponse(); err != nil {
			return err
		}
		if err := c.wc.writeReadyForQuery(c.txState); err != nil {
			return err
		}
		return c.wc.flush()
	}
	if c.implicitTx != nil {
		c.closeAllPortals()
		if err := c.commitImplicitTx(); err != nil {
			return c.failSimple(err)
		}
	}

	ctx, cancel := c.beginActiveCtx()
	defer c.endActiveCtx(cancel)

	if sqlErr, wireErr := c.execSimpleStatement(ctx, first); wireErr != nil {
		return wireErr
	} else if sqlErr != nil {
		return c.failSimple(sqlErr)
	}
	for _, stmt := range rest {
		if sqlErr, wireErr := c.execSimpleStatement(ctx, stmt); wireErr != nil {
			return wireErr
		} else if sqlErr != nil {
			return c.failSimple(sqlErr)
		}
	}

	if err := c.wc.writeReadyForQuery(c.txState); err != nil {
		return err
	}
	return c.wc.flush()
}

func (c *connHandler) execSimpleStatement(ctx context.Context, stmt string) (sqlErr error, wireErr error) {
	// Transaction control statements are handled first (including in 'E' state).
	if handled, err := c.tryHandleTxnControl(ctx, stmt); handled {
		return err, nil
	}

	// Reject all non-ROLLBACK/COMMIT commands while in failed transaction ('E').
	if c.txState == 'E' {
		return ErrInFailedTxn, nil
	}

	// COPY ... FROM STDIN / COPY ... FROM '<path_or_glob>'
	if isCopyStatement(stmt) {
		if c.tx != nil {
			c.txHasExecutedQuery = true
		}
		var (
			n   int64
			err error
		)
		if isCopyFromFileQuery(stmt) {
			n, err = c.handleCopyFromFile(ctx, stmt)
		} else {
			n, err = c.handleCopy(ctx, stmt, false)
		}
		if err != nil {
			return err, nil
		}
		if err := c.wc.writeCommandCompleteCount("COPY ", n); err != nil {
			return nil, err
		}
		return nil, nil
	}

	// Session compatibility commands (SET, SHOW <guc>, RESET, DISCARD, DEALLOCATE, SELECT pg_backend_pid(), etc.).
	if handled, err := c.tryHandleSession(stmt, true, FormatText); handled {
		return err, nil
	}

	// Regular SQL via TreeDB/sql.
	execSQL := c.rewriteCreateTableDefaultEngine(stmt)
	parsed, parseErr := tdbsql.Parse(execSQL)
	if parseErr != nil {
		// If a custom DB is wired (mock driver in tests), fall through on unknown SQL only if mgr == nil.
		if c.srv.mgr != nil {
			return parseErr, nil
		}
	}

	classifyAST := c.sqlPreparedTarget(parsed)
	isQuery, tag, hasCount := classifyStmt(classifyAST, execSQL)
	if isQuery {
		rows, err := c.queryDB(ctx, execSQL)
		if err != nil {
			return err, nil
		}
		defer rows.Close()

		cols, err := c.resolveRowsCols(rows, classifyAST, nil, nil)
		if err != nil {
			return err, nil
		}
		n, err := c.streamRowsSimple(rows, cols)
		if err != nil {
			return err, nil
		}
		if hasCount {
			if err := c.wc.writeCommandCompleteCount(tag, n); err != nil {
				return nil, err
			}
		} else {
			if err := c.wc.writeCommandComplete(tag); err != nil {
				return nil, err
			}
		}
		return nil, nil
	}

	res, err := c.execDB(ctx, execSQL)
	if err != nil {
		return err, nil
	}
	if hasCount {
		n, _ := res.RowsAffected()
		if err := c.wc.writeCommandCompleteCount(tag, n); err != nil {
			return nil, err
		}
	} else {
		if err := c.wc.writeCommandComplete(tag); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

func (c *connHandler) handleParse(payload []byte) error {
	stmtName, off, err := readCString(payload, 0)
	if err != nil {
		return c.failExtended(err)
	}
	queryStr, off, err := readCString(payload, off)
	if err != nil {
		return c.failExtended(err)
	}
	if off+2 > len(payload) {
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Parse parameter count"})
	}
	numParamOIDs := int(binary.BigEndian.Uint16(payload[off : off+2]))
	off += 2
	if off+numParamOIDs*4 > len(payload) {
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Parse parameter OIDs"})
	}
	clientOIDs := make([]uint32, numParamOIDs)
	for i := 0; i < numParamOIDs; i++ {
		clientOIDs[i] = binary.BigEndian.Uint32(payload[off : off+4])
		off += 4
	}

	trimmed, multi, err := splitSingleSQLStatement(queryStr)
	if err != nil {
		return c.failExtended(err)
	}
	if multi {
		return c.failExtended(errMultiStatement)
	}
	if c.txState == 'E' && !isTxnEndStatement(trimmed) {
		return c.failExtended(ErrInFailedTxn)
	}

	ps := &preparedStmt{
		name:   stmtName,
		rawSQL: trimmed,
	}

	switch {
	case trimmed == "":
		ps.kind = stmtKindEmpty
	case isTxnControlStatement(trimmed):
		ps.kind = stmtKindTxn
	case isCopyStatement(trimmed):
		ps.kind = stmtKindCopy
	case isSessionStatement(trimmed):
		ps.kind = stmtKindSession
		ps.cols, ps.returnsRows = describeSessionStatement(trimmed)
	default:
		execSQL := c.rewriteCreateTableDefaultEngine(trimmed)
		ps.rewrittenSQL = execSQL
		parsed, parseErr := tdbsql.Parse(execSQL)
		if parseErr != nil && c.srv.mgr != nil {
			return c.failExtended(parseErr)
		}
		ps.ast = parsed
		classifyAST := c.sqlPreparedTarget(parsed)
		isQuery, tag, hasCount := classifyStmt(classifyAST, execSQL)
		if isQuery {
			ps.kind = stmtKindQuery
			ps.returnsRows = true
		} else {
			ps.kind = stmtKindExec
		}
		ps.tag = tag
		ps.tagHasCount = hasCount

		// Infer parameter count & OIDs from AST + RowSchema, merged with client-supplied OIDs.
		nParams := astNumParams(parsed)
		if nParams < 0 || nParams > math.MaxUint16 {
			return c.failExtended(&PGError{
				Code:    SQLStateProgramLimitExceeded,
				Message: fmt.Sprintf("number of parameters (%d) exceeds wire protocol maximum (%d)", nParams, math.MaxUint16),
			})
		}
		inferredOIDs, err := c.inferParamOIDs(parsed)
		if err != nil {
			return c.failExtended(err)
		}
		maxParams := len(clientOIDs)
		if len(inferredOIDs) > maxParams {
			maxParams = len(inferredOIDs)
		}
		if nParams > maxParams {
			maxParams = nParams
		}
		if maxParams > math.MaxUint16 {
			return c.failExtended(&PGError{
				Code:    SQLStateProgramLimitExceeded,
				Message: fmt.Sprintf("number of parameters (%d) exceeds wire protocol maximum (%d)", maxParams, math.MaxUint16),
			})
		}
		if maxParams > 0 {
			ps.paramOIDs = make([]uint32, maxParams)
			for i := 0; i < maxParams; i++ {
				if i < len(clientOIDs) && clientOIDs[i] != 0 {
					ps.paramOIDs[i] = clientOIDs[i]
				} else if i < len(inferredOIDs) {
					ps.paramOIDs[i] = inferredOIDs[i]
				}
			}
		}

		if ps.returnsRows {
			ps.cols = c.describeSelectASTWithParams(classifyAST, ps.paramOIDs)
			initStreamSelectMeta(ps)
		}

		// Pre-prepare against sqlConn for fast repeated Bind+Execute.
		if c.sqlConn != nil {
			ctx, cancel := c.beginActiveCtx()
			st, err := c.sqlConn.PrepareContext(ctx, execSQL)
			c.endActiveCtx(cancel)
			if err != nil {
				return c.failExtended(err)
			}
			ps.stmt = st
		}
	}

	if old, exists := c.stmts[stmtName]; exists && old.stmt != nil {
		_ = old.stmt.Close()
	}
	c.stmts[stmtName] = ps
	return c.wc.writeParseComplete()
}

func (c *connHandler) handleBind(payload []byte) error {
	portalNameBytes, off, err := readCStringBytes(payload, 0)
	if err != nil {
		return c.failExtended(err)
	}
	stmtNameBytes, off, err := readCStringBytes(payload, off)
	if err != nil {
		return c.failExtended(err)
	}
	ps, ok := c.stmts[string(stmtNameBytes)]
	if !ok {
		return c.failExtended(&PGError{Code: SQLStateUndefinedObject, Message: fmt.Sprintf("prepared statement %q does not exist", string(stmtNameBytes))})
	}
	if c.txState == 'E' && !isTxnEndStatement(ps.rawSQL) {
		return c.failExtended(ErrInFailedTxn)
	}

	// Parameter format codes.
	if off+2 > len(payload) {
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Bind param format count"})
	}
	numParamFmts := int(binary.BigEndian.Uint16(payload[off : off+2]))
	off += 2
	if off+numParamFmts*2 > len(payload) {
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Bind param formats"})
	}
	paramFmtOff := off
	off += numParamFmts * 2

	// Parameter values.
	if off+2 > len(payload) {
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Bind param count"})
	}
	numParams := int(binary.BigEndian.Uint16(payload[off : off+2]))
	off += 2

	// Reuse unnamedPortal struct & slices for the common unnamed portal case.
	var p *portal
	if len(portalNameBytes) == 0 {
		c.unnamedPortal.closeRows()
		p = &c.unnamedPortal
		p.name = ""
		p.ps = ps
		p.rowsSent = 0
		p.completed = false
		p.savepointDepth = len(c.savepointNames)
	} else {
		portalName := string(portalNameBytes)
		if old, exists := c.portals[portalName]; exists {
			old.closeRows()
		}
		p = &portal{name: portalName, ps: ps, savepointDepth: len(c.savepointNames)}
		c.portals[portalName] = p
	}

	useStreamParams := ps.streamSel != nil
	if useStreamParams {
		p.hasStreamParams = true
		p.argsMaterialized = false
		if len(p.args) > 0 {
			clear(p.args)
			p.args = p.args[:0]
		}
		if cap(p.paramArena) > maxRetainedBufCap {
			p.paramArena = nil
		} else {
			p.paramArena = p.paramArena[:0]
		}
		if cap(p.streamParams) < numParams {
			p.streamParams = make([]tdbsql.ParamValue, numParams)
		} else {
			if numParams < len(p.streamParams) {
				clear(p.streamParams[numParams:])
			}
			p.streamParams = p.streamParams[:numParams]
		}
	} else {
		p.hasStreamParams = false
		p.argsMaterialized = true
		if len(p.streamParams) > 0 {
			clear(p.streamParams)
			p.streamParams = p.streamParams[:0]
		}
		if cap(p.args) < numParams {
			p.args = make([]any, numParams)
		} else {
			if numParams < len(p.args) {
				clear(p.args[numParams:])
			}
			p.args = p.args[:numParams]
		}
	}

	for i := 0; i < numParams; i++ {
		if off+4 > len(payload) {
			return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Bind param length"})
		}
		pLen := int(int32(binary.BigEndian.Uint32(payload[off : off+4])))
		off += 4
		var fmtCode int16 = FormatText
		if numParamFmts == 1 {
			fmtCode = int16(binary.BigEndian.Uint16(payload[paramFmtOff : paramFmtOff+2]))
		} else if i < numParamFmts {
			fmtCode = int16(binary.BigEndian.Uint16(payload[paramFmtOff+i*2 : paramFmtOff+i*2+2]))
		}
		var oid uint32
		if i < len(ps.paramOIDs) {
			oid = ps.paramOIDs[i]
		}
		if pLen == -1 {
			if useStreamParams {
				p.streamParams[i] = tdbsql.ParamValue{Val: query.NullValue()}
			} else {
				p.args[i] = nil
			}
			continue
		}
		if pLen < 0 || off+pLen > len(payload) {
			return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Bind param value"})
		}
		if useStreamParams {
			pv, arena, err := decodeParamValue(payload[off:off+pLen], false, oid, fmtCode, p.paramArena)
			if err != nil {
				return c.failExtended(err)
			}
			p.paramArena = arena
			p.streamParams[i] = pv
		} else {
			val, err := decodeParam(payload[off:off+pLen], false, oid, fmtCode)
			if err != nil {
				return c.failExtended(err)
			}
			p.args[i] = val
		}
		off += pLen
	}

	// Result format codes.
	if off+2 > len(payload) {
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Bind result format count"})
	}
	numResFmts := int(binary.BigEndian.Uint16(payload[off : off+2]))
	off += 2
	if off+numResFmts*2 > len(payload) {
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Bind result formats"})
	}
	resFmtOff := off

	if len(ps.cols) > 0 {
		if cap(p.cols) < len(ps.cols) {
			p.cols = make([]colDesc, len(ps.cols))
		} else {
			p.cols = p.cols[:len(ps.cols)]
		}
		copy(p.cols, ps.cols)
		for i := range p.cols {
			var f int16 = FormatText
			if numResFmts == 1 {
				f = int16(binary.BigEndian.Uint16(payload[resFmtOff : resFmtOff+2]))
			} else if i < numResFmts {
				f = int16(binary.BigEndian.Uint16(payload[resFmtOff+i*2 : resFmtOff+i*2+2]))
			}
			p.cols[i].Format = f
		}
	} else {
		p.cols = p.cols[:0]
	}

	return c.wc.writeBindComplete()
}

func (c *connHandler) handleDescribe(payload []byte) error {
	if len(payload) < 2 {
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Describe message"})
	}
	targetType := payload[0]
	nameBytes, _, err := readCStringBytes(payload, 1)
	if err != nil {
		return c.failExtended(err)
	}

	switch targetType {
	case 'S':
		ps, ok := c.stmts[string(nameBytes)]
		if !ok {
			return c.failExtended(&PGError{Code: SQLStateUndefinedObject, Message: fmt.Sprintf("prepared statement %q does not exist", string(nameBytes))})
		}
		if err := c.wc.writeParameterDescription(ps.paramOIDs); err != nil {
			return err
		}
		if ps.returnsRows && len(ps.cols) > 0 {
			return c.wc.writeRowDescription(ps.cols)
		}
		return c.wc.writeNoData()

	case 'P':
		p := c.getPortalBytes(nameBytes)
		if p == nil {
			return c.failExtended(&PGError{Code: SQLStateUndefinedObject, Message: fmt.Sprintf("portal %q does not exist", string(nameBytes))})
		}
		if p.ps.returnsRows && len(p.cols) > 0 {
			return c.wc.writeRowDescription(p.cols)
		}
		return c.wc.writeNoData()

	default:
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: fmt.Sprintf("invalid Describe target %q", targetType)})
	}
}

func (c *connHandler) handleExecute(payload []byte) error {
	portalNameBytes, off, err := readCStringBytes(payload, 0)
	if err != nil {
		return c.failExtended(err)
	}
	if off+4 > len(payload) {
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Execute maxRows"})
	}
	maxRows := int(int32(binary.BigEndian.Uint32(payload[off : off+4])))

	p := c.getPortalBytes(portalNameBytes)
	if p == nil {
		return c.failExtended(&PGError{Code: SQLStateUndefinedObject, Message: fmt.Sprintf("portal %q does not exist", string(portalNameBytes))})
	}
	ps := p.ps

	ctx, cancel := c.beginActiveCtx()
	defer c.endActiveCtx(cancel)

	switch ps.kind {
	case stmtKindEmpty:
		return c.wc.writeEmptyQueryResponse()

	case stmtKindTxn:
		_, err := c.tryHandleTxnControl(ctx, ps.rawSQL)
		if err != nil {
			return c.failExtended(err)
		}
		return nil

	case stmtKindCopy:
		if c.txState == 'E' {
			return c.failExtended(ErrInFailedTxn)
		}
		if p.completed {
			if err := c.wc.writeCommandCompleteCount("COPY ", 0); err != nil {
				return err
			}
			return c.wc.flush()
		}
		if c.tx != nil {
			c.txHasExecutedQuery = true
		}
		var (
			n   int64
			err error
		)
		if isCopyFromFileQuery(ps.rawSQL) {
			n, err = c.handleCopyFromFile(ctx, ps.rawSQL)
		} else {
			n, err = c.handleCopy(ctx, ps.rawSQL, true)
		}
		if err != nil {
			return c.failExtended(err)
		}
		p.completed = true
		if err := c.wc.writeCommandCompleteCount("COPY ", n); err != nil {
			return err
		}
		return c.wc.flush()

	case stmtKindSession:
		if c.txState == 'E' {
			return c.failExtended(ErrInFailedTxn)
		}
		var fmtCode int16 = FormatText
		if len(p.cols) > 0 {
			fmtCode = p.cols[0].Format
		}
		_, err := c.tryHandleSession(ps.rawSQL, false, fmtCode)
		if err != nil {
			return c.failExtended(err)
		}
		return nil

	case stmtKindQuery:
		if c.txState == 'E' {
			return c.failExtended(ErrInFailedTxn)
		}
		if p.completed {
			if ps.tagHasCount {
				return c.wc.writeCommandCompleteCount(ps.tag, 0)
			}
			return c.wc.writeCommandComplete(ps.tag)
		}
		// Direct streaming fast path for autocommit, non-suspended simple SELECTs:
		// bypasses database/sql.Stmt/Rows wrapper mutexes, context.WithCancel
		// goroutine registration, and driver.Value/Rows.Scan boxing.
		if p.rows == nil && c.tx == nil && c.implicitTx == nil && !c.hasCustomSearchPath && maxRows == 0 && c.srv.connector != nil && ps.streamSel != nil && len(p.cols) > 0 {
			c.ensureStreamCallbacks()
			c.streamPortal = p
			c.streamRows = 0
			c.streamWireErr = nil
			c.wc.beginDataRowBatch()
			_, handled, err := c.srv.connector.StreamSelectParams(ctx, ps.streamSel, p.streamParams, c.streamValidateFn, c.streamEmitFn)
			flushErr := c.wc.flushDataRowBatch()
			wireErr := c.streamWireErr
			if wireErr == nil && flushErr != nil {
				wireErr = flushErr
			}
			streamRows := c.streamRows
			c.streamPortal = nil
			c.streamWireErr = nil
			if handled {
				p.rowsSent += streamRows
				p.completed = true
				if wireErr != nil {
					return wireErr
				}
				if err != nil {
					return c.failExtended(err)
				}
				if ps.tagHasCount {
					return c.wc.writeCommandCompleteCount(ps.tag, p.rowsSent)
				}
				return c.wc.writeCommandComplete(ps.tag)
			}
		}
		if p.rows == nil {
			p.materializeArgs()
			// Use a portal-scoped context (not the per-Execute ctx) so rows remain
			// open across PortalSuspended -> Execute resume cycles.
			rowCtx, rowCancel := context.WithCancel(c.baseDatabaseCtx())
			c.activeMu.Lock()
			c.activeCancel = rowCancel
			c.activeMu.Unlock()
			rows, err := c.queryPrepared(rowCtx, ps, p.args)
			if err != nil {
				rowCancel()
				return c.failExtended(err)
			}
			p.rows = rows
			p.rowCancel = rowCancel
			liveCols, err := c.resolveRowsCols(rows, c.sqlPreparedTarget(ps.ast), nil, ps.paramOIDs)
			if err != nil {
				p.closeRows()
				return c.failExtended(err)
			}
			if len(p.cols) == 0 {
				p.cols = liveCols
			} else if !colsMatchSignature(p.cols, liveCols) {
				p.closeRows()
				return c.failExtended(&PGError{
					Code:    SQLStateFeatureNotSupported,
					Message: "cached plan must not change result type",
				})
			}
		} else {
			c.activeMu.Lock()
			c.activeCancel = p.rowCancel
			c.activeMu.Unlock()
		}

		c.prepareScanBuffers(len(p.cols))
		fetched := 0
		for p.rows.Next() {
			if err := p.rows.Scan(c.scanPtrs...); err != nil {
				p.closeRows()
				return c.failExtended(err)
			}
			if err := c.wc.writeDataRow(c.scanVals, p.cols); err != nil {
				p.closeRows()
				return err
			}
			fetched++
			p.rowsSent++
			if maxRows > 0 && fetched >= maxRows {
				return c.wc.writePortalSuspended()
			}
		}
		rowErr := p.rows.Err()
		p.closeRows()
		p.completed = true
		if rowErr != nil {
			return c.failExtended(rowErr)
		}
		if ps.tagHasCount {
			return c.wc.writeCommandCompleteCount(ps.tag, p.rowsSent)
		}
		return c.wc.writeCommandComplete(ps.tag)

	case stmtKindExec:
		if c.txState == 'E' {
			return c.failExtended(ErrInFailedTxn)
		}
		if p.completed {
			if ps.tagHasCount {
				return c.wc.writeCommandCompleteCount(ps.tag, 0)
			}
			return c.wc.writeCommandComplete(ps.tag)
		}
		startedImplicit := false
		execAST := c.sqlPreparedTarget(ps.ast)
		if c.tx == nil && isDMLAST(execAST) && c.implicitTx == nil && !(c.wc.nextMsgIsSync() && c.isSingleRowAtomicDML(execAST)) {
			if err := c.ensureImplicitTx(); err != nil {
				if !errors.Is(err, tdbsql.ErrTransactionsUnsupported) {
					return c.failExtended(err)
				}
			} else {
				startedImplicit = true
			}
		}
		res, err := c.execPrepared(ctx, ps, p.args)
		if err != nil && startedImplicit && (errors.Is(err, tdbsql.ErrTransactionsUnsupported) || errors.Is(err, collections.ErrTxnUnsupportedSchema)) {
			c.rollbackImplicitTx()
			res, err = c.execPrepared(ctx, ps, p.args)
		}
		if err != nil {
			return c.failExtended(err)
		}
		if key, val, _, ok := parseSetSessionCmd(ps.rawSQL); ok && key == "search_path" {
			c.hasCustomSearchPath = !strings.EqualFold(strings.TrimSpace(val), "default") && !strings.EqualFold(strings.TrimSpace(val), "public")
		}
		p.completed = true
		if ps.tagHasCount {
			n, _ := res.RowsAffected()
			return c.wc.writeCommandCompleteCount(ps.tag, n)
		}
		return c.wc.writeCommandComplete(ps.tag)

	default:
		return c.failExtended(&PGError{Code: SQLStateInternalError, Message: "unknown prepared statement kind"})
	}
}

func (c *connHandler) handleClose(payload []byte) error {
	if len(payload) < 2 {
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: "truncated Close message"})
	}
	targetType := payload[0]
	nameBytes, _, err := readCStringBytes(payload, 1)
	if err != nil {
		return c.failExtended(err)
	}
	switch targetType {
	case 'S':
		if ps, ok := c.stmts[string(nameBytes)]; ok {
			if ps.stmt != nil {
				_ = ps.stmt.Close()
			}
			delete(c.stmts, string(nameBytes))
		}
		return c.wc.writeCloseComplete()
	case 'P':
		if len(nameBytes) == 0 {
			c.unnamedPortal.closeRows()
			c.unnamedPortal.ps = nil
		} else if p, ok := c.portals[string(nameBytes)]; ok {
			p.closeRows()
			delete(c.portals, string(nameBytes))
		}
		return c.wc.writeCloseComplete()
	default:
		return c.failExtended(&PGError{Code: SQLStateProtocolViolation, Message: fmt.Sprintf("invalid Close target %q", targetType)})
	}
}

func (c *connHandler) getPortal(name string) *portal {
	if name == "" {
		if c.unnamedPortal.ps == nil {
			return nil
		}
		return &c.unnamedPortal
	}
	return c.portals[name]
}

func (c *connHandler) getPortalBytes(name []byte) *portal {
	if len(name) == 0 {
		if c.unnamedPortal.ps == nil {
			return nil
		}
		return &c.unnamedPortal
	}
	return c.portals[string(name)]
}

func (c *connHandler) prepareScanBuffers(n int) {
	if cap(c.scanVals) < n {
		c.scanVals = make([]any, n)
		c.scanPtrs = make([]any, n)
		for i := range c.scanVals {
			c.scanPtrs[i] = &c.scanVals[i]
		}
	} else {
		c.scanVals = c.scanVals[:n]
		c.scanPtrs = c.scanPtrs[:n]
		for i := range c.scanVals {
			c.scanVals[i] = nil
			c.scanPtrs[i] = &c.scanVals[i]
		}
	}
}

func (c *connHandler) streamRowsSimple(rows *stdsql.Rows, cols []colDesc) (int64, error) {
	c.prepareScanBuffers(len(cols))
	var count int64
	headerSent := false

	// If any column OID is still 0 (unknown from AST/RowSchema), peek the first row
	// to infer accurate PG OIDs before emitting RowDescription.
	needInfer := false
	for _, col := range cols {
		if col.OID == 0 {
			needInfer = true
			break
		}
	}

	if !needInfer {
		if err := c.wc.writeRowDescription(cols); err != nil {
			return 0, err
		}
		headerSent = true
	}

	for rows.Next() {
		if err := rows.Scan(c.scanPtrs...); err != nil {
			return count, err
		}
		if !headerSent {
			for i := range cols {
				if cols[i].OID == 0 {
					if c.scanVals[i] != nil {
						cols[i].OID = valueToOID(c.scanVals[i])
					} else {
						cols[i].OID = OIDText
					}
				}
			}
			if err := c.wc.writeRowDescription(cols); err != nil {
				return count, err
			}
			headerSent = true
		}
		if err := c.wc.writeDataRow(c.scanVals, cols); err != nil {
			return count, err
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return count, err
	}
	if !headerSent {
		for i := range cols {
			if cols[i].OID == 0 {
				cols[i].OID = OIDText
			}
		}
		if err := c.wc.writeRowDescription(cols); err != nil {
			return count, err
		}
	}
	return count, nil
}

func (c *connHandler) activeTx() *stdsql.Tx {
	if c.tx != nil {
		return c.tx
	}
	return c.implicitTx
}

func (c *connHandler) ensureImplicitTx() error {
	if c.tx != nil || c.implicitTx != nil || c.sqlConn == nil {
		return nil
	}
	tx, err := c.sqlConn.BeginTx(c.srv.baseCtx, &stdsql.TxOptions{})
	if err != nil {
		return err
	}
	c.implicitTx = tx
	return nil
}

func (c *connHandler) commitImplicitTx() error {
	if c.implicitTx == nil {
		return nil
	}
	tx := c.implicitTx
	c.implicitTx = nil
	return tx.Commit()
}

func (c *connHandler) rollbackImplicitTx() {
	if c.implicitTx == nil {
		return
	}
	tx := c.implicitTx
	c.implicitTx = nil
	_ = tx.Rollback()
}

func isDMLAST(ast tdbsql.Stmt) bool {
	switch ast.(type) {
	case *tdbsql.InsertStmt, *tdbsql.UpdateStmt, *tdbsql.DeleteStmt:
		return true
	default:
		return false
	}
}

// isSingleRowAtomicDML reports whether ast is guaranteed to mutate at most one
// document/row, so executing it directly outside an implicit MVCC transaction
// preserves full statement-level atomicity even without multi-chunk rollback.
// Multi-row or full-table UPDATE/DELETE (which execute in 512-row chunks in
// TreeDB/sql) and multi-row INSERT/INSERT..SELECT return false and keep
// implicit MVCC transaction wrapping.
func (c *connHandler) isSingleRowAtomicDML(ast tdbsql.Stmt) bool {
	switch s := ast.(type) {
	case *tdbsql.InsertStmt:
		return s.Select == nil && len(s.Rows) == 1
	case *tdbsql.UpdateStmt:
		pkCol := c.uniquePKCol(s.Table)
		for _, a := range s.Assignments {
			if a.Column == "_id" || (pkCol != "" && a.Column == pkCol) {
				return false
			}
			// Require blind scalar assignments (literal or bound parameter) so
			// read-dependent expressions (e.g. x = x + 1) retain MVCC transaction
			// protection against concurrent lost updates.
			switch a.Value.(type) {
			case *tdbsql.LiteralExpr, *tdbsql.ParamExpr:
			default:
				return false
			}
		}
		return c.whereMatchesBarePK(s.Table, pkCol, s.Where)
	case *tdbsql.DeleteStmt:
		return c.whereMatchesBarePK(s.Table, c.uniquePKCol(s.Table), s.Where)
	default:
		return false
	}
}

func (c *connHandler) uniquePKCol(table string) string {
	pkCol := "_id"
	if schema := c.lookupRowSchema(table); schema != nil && schema.OrderedPrimaryKeyIDs {
		for _, col := range schema.Columns {
			if col.PrimaryKey {
				return col.Name
			}
		}
	}
	return pkCol
}

// whereMatchesBarePK reports whether where is a bare primary-key equality
// predicate (pk = literal/param) with no conjunctive AND/OR clauses, matching
// TreeDB/sql's atomic single-row point-update/delete fast path.
func (c *connHandler) whereMatchesBarePK(table, pkCol string, where tdbsql.Expr) bool {
	if where == nil || table == "" {
		return false
	}
	bin, ok := where.(*tdbsql.BinaryExpr)
	if !ok || bin.Op != query.OpEq {
		return false
	}
	isPKCol := func(e tdbsql.Expr) bool {
		id, ok := e.(*tdbsql.IdentExpr)
		if !ok {
			return false
		}
		if len(id.Parts) == 1 {
			return id.Parts[0] == pkCol || id.Parts[0] == "_id"
		}
		if len(id.Parts) == 2 && id.Parts[0] == table {
			return id.Parts[1] == pkCol || id.Parts[1] == "_id"
		}
		return false
	}
	isScalarConst := func(e tdbsql.Expr) bool {
		switch e.(type) {
		case *tdbsql.LiteralExpr, *tdbsql.ParamExpr:
			return true
		default:
			return false
		}
	}
	return (isPKCol(bin.Left) && isScalarConst(bin.Right)) || (isPKCol(bin.Right) && isScalarConst(bin.Left))
}

func (c *connHandler) queryDB(ctx context.Context, query string, args ...any) (*stdsql.Rows, error) {
	ctx = c.queryContext(ctx)
	if c.tx != nil {
		c.txHasExecutedQuery = true
	}
	if tx := c.activeTx(); tx != nil {
		return tx.QueryContext(ctx, query, args...)
	}
	if c.sqlConn == nil {
		return nil, &PGError{Code: SQLStateInternalError, Message: "no SQL connection"}
	}
	return c.sqlConn.QueryContext(ctx, query, args...)
}

func (c *connHandler) execDB(ctx context.Context, query string, args ...any) (stdsql.Result, error) {
	ctx = c.queryContext(ctx)
	if c.tx != nil {
		c.txHasExecutedQuery = true
	}
	if tx := c.activeTx(); tx != nil {
		return tx.ExecContext(ctx, query, args...)
	}
	if c.sqlConn == nil {
		return nil, &PGError{Code: SQLStateInternalError, Message: "no SQL connection"}
	}
	return c.sqlConn.ExecContext(ctx, query, args...)
}

func (c *connHandler) queryPrepared(ctx context.Context, ps *preparedStmt, args []any) (*stdsql.Rows, error) {
	ctx = c.queryContext(ctx)
	if c.tx != nil {
		c.txHasExecutedQuery = true
	}
	if tx := c.activeTx(); tx != nil {
		return tx.QueryContext(ctx, ps.rewrittenSQL, args...)
	}
	if ps.stmt != nil {
		return ps.stmt.QueryContext(ctx, args...)
	}
	return c.queryDB(ctx, ps.rewrittenSQL, args...)
}

func (c *connHandler) execPrepared(ctx context.Context, ps *preparedStmt, args []any) (stdsql.Result, error) {
	ctx = c.queryContext(ctx)
	if c.tx != nil {
		c.txHasExecutedQuery = true
	}
	if tx := c.activeTx(); tx != nil {
		return tx.ExecContext(ctx, ps.rewrittenSQL, args...)
	}
	if ps.stmt != nil {
		return ps.stmt.ExecContext(ctx, args...)
	}
	return c.execDB(ctx, ps.rewrittenSQL, args...)
}

// --- Transaction Control ---

func isTxnControlStatement(s string) bool {
	kw := firstKeywordUpper(s)
	switch kw {
	case "BEGIN", "START", "COMMIT", "END", "ROLLBACK", "ABORT", "SAVEPOINT", "RELEASE":
		return true
	case "SET":
		return isSetTransactionStatement(s)
	default:
		return false
	}
}

func isSetTransactionStatement(s string) bool {
	lex := tdbsql.NewLexer(s)
	t1 := lex.Next()
	if t1.Kind == tdbsql.TokEOF || t1.Kind == tdbsql.TokError || !strings.EqualFold(t1.Raw, "SET") {
		return false
	}
	t2 := lex.Next()
	if t2.Kind == tdbsql.TokEOF || t2.Kind == tdbsql.TokError || t2.Kind == tdbsql.TokQuotedIdent {
		return false
	}
	return strings.EqualFold(t2.Raw, "TRANSACTION")
}

func isTxnEndStatement(s string) bool {
	kw := firstKeywordUpper(s)
	return kw == "ROLLBACK" || kw == "ABORT" || kw == "COMMIT" || kw == "END"
}

func tokenizeSQL(s string) ([]tdbsql.Token, error) {
	lex := tdbsql.NewLexer(s)
	var toks []tdbsql.Token
	for {
		tok := lex.Next()
		if tok.Kind == tdbsql.TokError {
			return nil, &PGError{Code: SQLStateSyntaxError, Message: fmt.Sprintf("syntax error near %q", tok.Raw)}
		}
		if tok.Kind == tdbsql.TokEOF || tok.Kind == tdbsql.TokSemicolon {
			break
		}
		toks = append(toks, tok)
	}
	return toks, nil
}

func parseBeginTxOptions(toks []tdbsql.Token) (*stdsql.TxOptions, error) {
	return parseTxOptionsInto(nil, toks)
}

func parseTxOptionsInto(base *stdsql.TxOptions, toks []tdbsql.Token) (*stdsql.TxOptions, error) {
	opts := cloneTxOptions(base)
	i := 0
	for i < len(toks) {
		if i > 0 && toks[i].Kind == tdbsql.TokComma {
			i++
			if i >= len(toks) || toks[i].Kind == tdbsql.TokComma {
				return nil, &PGError{Code: SQLStateSyntaxError, Message: "syntax error in transaction options"}
			}
		} else if i == 0 && toks[i].Kind == tdbsql.TokComma {
			return nil, &PGError{Code: SQLStateSyntaxError, Message: "syntax error in transaction options"}
		}

		kw := strings.ToUpper(toks[i].Raw)
		switch kw {
		case "READ":
			if i+1 >= len(toks) {
				return nil, &PGError{Code: SQLStateSyntaxError, Message: "incomplete READ transaction mode"}
			}
			next := strings.ToUpper(toks[i+1].Raw)
			switch next {
			case "ONLY":
				opts.ReadOnly = true
			case "WRITE":
				opts.ReadOnly = false
			default:
				return nil, &PGError{Code: SQLStateSyntaxError, Message: fmt.Sprintf("invalid READ transaction mode %q", toks[i+1].Raw)}
			}
			i += 2

		case "ISOLATION":
			if i+2 >= len(toks) || !strings.EqualFold(toks[i+1].Raw, "LEVEL") {
				return nil, &PGError{Code: SQLStateSyntaxError, Message: "expected ISOLATION LEVEL <level>"}
			}
			lvl1 := strings.ToUpper(toks[i+2].Raw)
			switch lvl1 {
			case "SERIALIZABLE":
				opts.Isolation = stdsql.LevelSerializable
				i += 3
			case "REPEATABLE":
				if i+3 >= len(toks) || !strings.EqualFold(toks[i+3].Raw, "READ") {
					return nil, &PGError{Code: SQLStateSyntaxError, Message: "expected REPEATABLE READ"}
				}
				opts.Isolation = stdsql.LevelSnapshot
				i += 4
			case "READ":
				if i+3 >= len(toks) {
					return nil, &PGError{Code: SQLStateSyntaxError, Message: "incomplete READ isolation level"}
				}
				lvl2 := strings.ToUpper(toks[i+3].Raw)
				switch lvl2 {
				case "COMMITTED":
					opts.Isolation = stdsql.LevelReadCommitted
				case "UNCOMMITTED":
					opts.Isolation = stdsql.LevelReadUncommitted
				default:
					return nil, &PGError{Code: SQLStateSyntaxError, Message: fmt.Sprintf("invalid isolation level READ %q", toks[i+3].Raw)}
				}
				i += 4
			default:
				return nil, fmt.Errorf("%w: unsupported isolation level %q", tdbsql.ErrTransactionsUnsupported, toks[i+2].Raw)
			}

		case "DEFERRABLE":
			return nil, fmt.Errorf("%w: DEFERRABLE transaction mode is not supported", tdbsql.ErrTransactionsUnsupported)

		case "NOT":
			if i+1 < len(toks) && strings.EqualFold(toks[i+1].Raw, "DEFERRABLE") {
				return nil, fmt.Errorf("%w: NOT DEFERRABLE transaction mode is not supported", tdbsql.ErrTransactionsUnsupported)
			}
			return nil, fmt.Errorf("%w: unsupported transaction mode %q", tdbsql.ErrTransactionsUnsupported, toks[i].Raw)

		default:
			return nil, fmt.Errorf("%w: unsupported transaction mode %q", tdbsql.ErrTransactionsUnsupported, toks[i].Raw)
		}
	}
	return opts, nil
}

func parseEndTxOptions(toks []tdbsql.Token) (chain bool, err error) {
	i := 0
	if i < len(toks) && toks[i].Kind != tdbsql.TokQuotedIdent && (strings.EqualFold(toks[i].Raw, "TRANSACTION") || strings.EqualFold(toks[i].Raw, "WORK")) {
		i++
	}
	if i == len(toks) {
		return false, nil
	}
	if toks[i].Kind != tdbsql.TokQuotedIdent && strings.EqualFold(toks[i].Raw, "AND") {
		if i+2 < len(toks) &&
			toks[i+1].Kind != tdbsql.TokQuotedIdent &&
			toks[i+2].Kind != tdbsql.TokQuotedIdent &&
			strings.EqualFold(toks[i+1].Raw, "NO") &&
			strings.EqualFold(toks[i+2].Raw, "CHAIN") &&
			i+3 == len(toks) {
			return false, nil
		}
		if i+1 < len(toks) &&
			toks[i+1].Kind != tdbsql.TokQuotedIdent &&
			strings.EqualFold(toks[i+1].Raw, "CHAIN") &&
			i+2 == len(toks) {
			return true, nil
		}
	}
	if toks[i].Kind != tdbsql.TokQuotedIdent && strings.EqualFold(toks[i].Raw, "TO") {
		return false, fmt.Errorf("%w: savepoints are not supported", tdbsql.ErrTransactionsUnsupported)
	}
	return false, fmt.Errorf("%w: unsupported transaction termination option %q", tdbsql.ErrTransactionsUnsupported, toks[i].Raw)
}

func parseRollbackToSavepoint(toks []tdbsql.Token) (name string, isRollbackTo bool, err error) {
	i := 0
	if i < len(toks) && toks[i].Kind != tdbsql.TokQuotedIdent && (strings.EqualFold(toks[i].Raw, "TRANSACTION") || strings.EqualFold(toks[i].Raw, "WORK")) {
		i++
	}
	if i >= len(toks) || toks[i].Kind == tdbsql.TokQuotedIdent || !strings.EqualFold(toks[i].Raw, "TO") {
		return "", false, nil
	}
	i++
	if i < len(toks) && toks[i].Kind != tdbsql.TokQuotedIdent && strings.EqualFold(toks[i].Raw, "SAVEPOINT") {
		i++
	}
	if i >= len(toks) || i+1 != len(toks) {
		return "", true, &PGError{Code: SQLStateSyntaxError, Message: "syntax error in ROLLBACK TO SAVEPOINT"}
	}
	name, err = tdbsql.ParseSavepointName(toks[i])
	if err != nil {
		return "", true, err
	}
	return name, true, nil
}

func (c *connHandler) tryHandleTxnControl(ctx context.Context, s string) (bool, error) {
	if hasMultipleStatements(s) {
		return true, errMultiStatement
	}
	toks, err := tokenizeSQL(s)
	if err != nil {
		return false, nil
	}
	if len(toks) == 0 {
		return false, nil
	}
	cmd := strings.ToUpper(toks[0].Raw)
	switch cmd {
	case "BEGIN", "START":
		optStart := 1
		if cmd == "START" {
			if len(toks) < 2 || !strings.EqualFold(toks[1].Raw, "TRANSACTION") {
				return false, nil
			}
			optStart = 2
		} else if len(toks) >= 2 && (strings.EqualFold(toks[1].Raw, "TRANSACTION") || strings.EqualFold(toks[1].Raw, "WORK")) {
			optStart = 2
		}
		if c.txState == 'E' {
			return true, ErrInFailedTxn
		}
		txOpts, err := parseBeginTxOptions(toks[optStart:])
		if err != nil {
			return true, err
		}
		if c.txState == 'T' {
			// PG allows nested BEGIN as a no-op warning.
			return true, c.wc.writeCommandComplete("BEGIN")
		}
		if c.implicitTx != nil {
			// Per PG extended-query pipeline semantics, BEGIN after a pipelined
			// statement before Sync promotes the existing implicit transaction into
			// an explicit transaction rather than committing it early.
			if txOpts != nil && (txOpts.ReadOnly || (txOpts.Isolation != stdsql.LevelDefault && txOpts.Isolation != stdsql.LevelSnapshot && txOpts.Isolation != stdsql.LevelRepeatableRead)) {
				return true, &PGError{
					Code:    SQLStateFeatureNotSupported,
					Message: "cannot promote active pipelined transaction with incompatible BEGIN options",
				}
			}
			c.tx = c.implicitTx
			c.implicitTx = nil
			c.txOpts = cloneTxOptions(txOpts)
			c.txHasExecutedQuery = true
			c.localSessionUndo = nil
			c.txState = 'T'
			return true, c.wc.writeCommandComplete("BEGIN")
		}
		if c.sqlConn == nil {
			return true, &PGError{Code: SQLStateInternalError, Message: "no SQL connection"}
		}
		// Pass the server/connection-lifetime context to BeginTx (not the per-query ctx,
		// because database/sql cancels the entire transaction if BeginTx's ctx is canceled).
		tx, err := c.sqlConn.BeginTx(c.srv.baseCtx, txOpts)
		if err != nil {
			return true, err
		}
		c.tx = tx
		c.txOpts = cloneTxOptions(txOpts)
		c.txHasExecutedQuery = false
		c.localSessionUndo = nil
		c.txState = 'T'
		return true, c.wc.writeCommandComplete("BEGIN")

	case "COMMIT", "END":
		chain, err := parseEndTxOptions(toks[1:])
		if err != nil {
			return true, err
		}
		if chain && c.txState == 'I' {
			return true, &PGError{
				Code:    SQLStateNoActiveSQLTransaction,
				Message: "COMMIT AND CHAIN can only be used in transaction blocks",
			}
		}
		chainOpts := cloneTxOptions(c.txOpts)
		c.closeAllPortals()
		c.savepointNames = nil
		c.restoreLocalSessionAll()
		c.txOpts = nil
		c.txHasExecutedQuery = false
		if c.txState == 'E' {
			// Per PG spec, COMMIT in a failed transaction rolls back and returns ROLLBACK tag.
			if c.tx != nil {
				_ = c.tx.Rollback()
				c.tx = nil
			}
			c.rollbackImplicitTx()
			if chain {
				if c.sqlConn == nil {
					c.txState = 'I'
					return true, &PGError{Code: SQLStateInternalError, Message: "no SQL connection"}
				}
				newTx, beginErr := c.sqlConn.BeginTx(c.srv.baseCtx, cloneTxOptions(chainOpts))
				if beginErr != nil {
					c.txState = 'I'
					return true, beginErr
				}
				c.tx = newTx
				c.txOpts = cloneTxOptions(chainOpts)
				c.txState = 'T'
				return true, c.wc.writeCommandComplete("ROLLBACK")
			}
			c.txState = 'I'
			return true, c.wc.writeCommandComplete("ROLLBACK")
		}
		if c.txState == 'I' || c.tx == nil {
			if err := c.commitImplicitTx(); err != nil {
				return true, err
			}
			return true, c.wc.writeCommandComplete("COMMIT")
		}
		commitErr := c.tx.Commit()
		c.tx = nil
		if commitErr != nil {
			c.txState = 'I'
			return true, commitErr
		}
		if chain {
			if c.sqlConn == nil {
				c.txState = 'I'
				return true, &PGError{Code: SQLStateInternalError, Message: "no SQL connection"}
			}
			newTx, beginErr := c.sqlConn.BeginTx(c.srv.baseCtx, cloneTxOptions(chainOpts))
			if beginErr != nil {
				c.txState = 'I'
				return true, beginErr
			}
			c.tx = newTx
			c.txOpts = cloneTxOptions(chainOpts)
			c.txState = 'T'
			return true, c.wc.writeCommandComplete("COMMIT")
		}
		c.txState = 'I'
		return true, c.wc.writeCommandComplete("COMMIT")

	case "ROLLBACK", "ABORT":
		if cmd == "ROLLBACK" {
			if spName, isRollbackTo, spErr := parseRollbackToSavepoint(toks[1:]); isRollbackTo {
				if spErr != nil {
					return true, spErr
				}
				if c.tx == nil {
					return true, &PGError{
						Code:    SQLStateNoActiveSQLTransaction,
						Message: "ROLLBACK TO SAVEPOINT can only be used in transaction blocks",
					}
				}
				if _, err := c.tx.ExecContext(ctx, s); err != nil {
					return true, err
				}
				// Close only portals created after the target savepoint; preserve
				// portals created before it, and restore SET LOCAL values after it.
				for i := len(c.savepointNames) - 1; i >= 0; i-- {
					if c.savepointNames[i] == spName {
						c.closePortalsAfterSavepoint(i)
						c.rollbackLocalSessionAfterSavepoint(i)
						c.savepointNames = c.savepointNames[:i+1]
						break
					}
				}
				// Per PostgreSQL semantics, a successful ROLLBACK TO SAVEPOINT
				// recovers the transaction from the failed ('E') state back to 'T'.
				c.txState = 'T'
				return true, c.wc.writeCommandComplete("ROLLBACK")
			}
		}
		chain, err := parseEndTxOptions(toks[1:])
		if err != nil {
			return true, err
		}
		if chain && c.txState == 'I' {
			return true, &PGError{
				Code:    SQLStateNoActiveSQLTransaction,
				Message: "ROLLBACK AND CHAIN can only be used in transaction blocks",
			}
		}
		chainOpts := cloneTxOptions(c.txOpts)
		c.closeAllPortals()
		c.savepointNames = nil
		c.restoreLocalSessionAll()
		c.txOpts = nil
		c.txHasExecutedQuery = false
		if c.tx != nil {
			_ = c.tx.Rollback()
			c.tx = nil
		}
		c.rollbackImplicitTx()
		if chain {
			if c.sqlConn == nil {
				c.txState = 'I'
				return true, &PGError{Code: SQLStateInternalError, Message: "no SQL connection"}
			}
			newTx, beginErr := c.sqlConn.BeginTx(c.srv.baseCtx, cloneTxOptions(chainOpts))
			if beginErr != nil {
				c.txState = 'I'
				return true, beginErr
			}
			c.tx = newTx
			c.txOpts = cloneTxOptions(chainOpts)
			c.txState = 'T'
			return true, c.wc.writeCommandComplete("ROLLBACK")
		}
		c.txState = 'I'
		return true, c.wc.writeCommandComplete("ROLLBACK")

	case "SET":
		if len(toks) < 2 || toks[1].Kind == tdbsql.TokQuotedIdent || !strings.EqualFold(toks[1].Raw, "TRANSACTION") {
			return false, nil
		}
		if c.txState == 'E' {
			return true, ErrInFailedTxn
		}
		if len(toks) == 2 {
			return true, &PGError{Code: SQLStateSyntaxError, Message: "syntax error at end of SET TRANSACTION"}
		}
		mergedOpts, err := parseTxOptionsInto(c.txOpts, toks[2:])
		if err != nil {
			return true, err
		}
		if c.tx == nil {
			return true, &PGError{
				Code:    SQLStateNoActiveSQLTransaction,
				Message: "SET TRANSACTION can only be used in transaction blocks",
			}
		}
		if c.txHasExecutedQuery {
			return true, &PGError{
				Code:    SQLStateActiveSQLTransaction,
				Message: "SET TRANSACTION ISOLATION LEVEL must be called before any query",
			}
		}
		if c.sqlConn == nil {
			return true, &PGError{Code: SQLStateInternalError, Message: "no SQL connection"}
		}
		_ = c.tx.Rollback()
		c.tx = nil
		newTx, beginErr := c.sqlConn.BeginTx(c.srv.baseCtx, cloneTxOptions(mergedOpts))
		if beginErr != nil {
			return true, beginErr
		}
		c.tx = newTx
		c.txOpts = cloneTxOptions(mergedOpts)
		return true, c.wc.writeCommandComplete("SET")

	case "SAVEPOINT":
		if c.txState == 'E' {
			return true, ErrInFailedTxn
		}
		if len(toks) != 2 {
			return true, &PGError{Code: SQLStateSyntaxError, Message: "syntax error in SAVEPOINT"}
		}
		spName, err := tdbsql.ParseSavepointName(toks[1])
		if err != nil {
			return true, err
		}
		if c.tx == nil {
			return true, &PGError{
				Code:    SQLStateNoActiveSQLTransaction,
				Message: "SAVEPOINT can only be used in transaction blocks",
			}
		}
		if _, err := c.tx.ExecContext(ctx, s); err != nil {
			return true, err
		}
		c.txHasExecutedQuery = true
		c.savepointNames = append(c.savepointNames, spName)
		return true, c.wc.writeCommandComplete("SAVEPOINT")

	case "RELEASE":
		if c.txState == 'E' {
			return true, ErrInFailedTxn
		}
		idx := 1
		if idx < len(toks) && toks[idx].Kind != tdbsql.TokQuotedIdent && strings.EqualFold(toks[idx].Raw, "SAVEPOINT") {
			idx++
		}
		if idx >= len(toks) || idx+1 != len(toks) {
			return true, &PGError{Code: SQLStateSyntaxError, Message: "syntax error in RELEASE SAVEPOINT"}
		}
		spName, err := tdbsql.ParseSavepointName(toks[idx])
		if err != nil {
			return true, err
		}
		if c.tx == nil {
			return true, &PGError{
				Code:    SQLStateNoActiveSQLTransaction,
				Message: "RELEASE SAVEPOINT can only be used in transaction blocks",
			}
		}
		if _, err := c.tx.ExecContext(ctx, s); err != nil {
			return true, err
		}
		for i := len(c.savepointNames) - 1; i >= 0; i-- {
			if c.savepointNames[i] == spName {
				c.promotePortalsForRelease(i)
				c.promoteLocalSessionForRelease(i)
				c.savepointNames = c.savepointNames[:i]
				break
			}
		}
		return true, c.wc.writeCommandComplete("RELEASE")

	default:
		return false, nil
	}
}

// --- Session Compatibility ---

func isSessionStatement(s string) bool {
	fields := strings.Fields(strings.ToUpper(s))
	if len(fields) == 0 {
		return false
	}
	switch fields[0] {
	case "SET":
		if len(fields) >= 2 && fields[1] == "CONSTRAINTS" {
			return false
		}
		if key, _, _, ok := parseSetSessionCmd(s); ok && key == "search_path" {
			return false
		}
		return true
	case "RESET", "DISCARD", "DEALLOCATE":
		return true
	case "SHOW":
		if len(fields) >= 2 && (fields[1] == "TABLES" || strings.EqualFold(normalizeShowParam(fields), "search_path")) {
			return false
		}
		return true
	case "SELECT":
		norm := normalizeNoSpaceLower(s)
		switch norm {
		case "selectpg_backend_pid()", "selectversion()", "selectcurrent_database()", "select1":
			return true
		}
	}
	return false
}

func normalizeShowParam(fields []string) string {
	if len(fields) == 4 && strings.EqualFold(fields[1], "TRANSACTION") && strings.EqualFold(fields[2], "ISOLATION") && strings.EqualFold(fields[3], "LEVEL") {
		return "transaction_isolation"
	}
	if len(fields) == 3 && strings.EqualFold(fields[1], "TIME") && strings.EqualFold(fields[2], "ZONE") {
		return "timezone"
	}
	return strings.ToLower(unquoteToken(fields[1]))
}

func describeSessionStatement(s string) ([]colDesc, bool) {
	fields := strings.Fields(s)
	if len(fields) == 0 {
		return nil, false
	}
	switch strings.ToUpper(fields[0]) {
	case "SHOW":
		if len(fields) >= 2 && !strings.EqualFold(fields[1], "TABLES") {
			return []colDesc{{Name: normalizeShowParam(fields), OID: OIDText}}, true
		}
	case "SELECT":
		switch normalizeNoSpaceLower(s) {
		case "selectpg_backend_pid()":
			return []colDesc{{Name: "pg_backend_pid", OID: OIDInt4}}, true
		case "selectversion()":
			return []colDesc{{Name: "version", OID: OIDText}}, true
		case "selectcurrent_database()":
			return []colDesc{{Name: "current_database", OID: OIDText}}, true
		case "select1":
			return []colDesc{{Name: "?column?", OID: OIDInt4}}, true
		}
	}
	return nil, false
}

func isUnsupportedSetTxnMode(s string) (string, bool) {
	var parts []string
	if toks, err := tokenizeSQL(s); err == nil && len(toks) > 0 {
		parts = make([]string, 0, len(toks))
		for _, tok := range toks {
			parts = append(parts, strings.ToLower(unquoteToken(tok.Raw)))
		}
	} else {
		for _, f := range strings.Fields(s) {
			if eq := strings.IndexByte(f, '='); eq > 0 {
				parts = append(parts, strings.ToLower(unquoteToken(f[:eq])))
				if eq+1 < len(f) {
					parts = append(parts, strings.ToLower(unquoteToken(f[eq+1:])))
				}
			} else {
				parts = append(parts, strings.ToLower(unquoteToken(f)))
			}
		}
	}
	if len(parts) < 2 || parts[0] != "set" {
		return "", false
	}
	idx := 1
	if parts[idx] == "session" && len(parts) >= 3 && parts[2] == "characteristics" {
		return "SET SESSION CHARACTERISTICS AS TRANSACTION", true
	}
	if parts[idx] == "session" || parts[idx] == "local" {
		idx++
	}
	if idx >= len(parts) {
		return "", false
	}
	switch parts[idx] {
	case "default_transaction_isolation",
		"default_transaction_read_only",
		"default_transaction_deferrable",
		"transaction_isolation",
		"transaction_read_only",
		"transaction_deferrable":
		return "SET " + parts[idx], true
	}
	return "", false
}

func (c *connHandler) tryHandleSession(s string, sendRowDesc bool, format int16) (bool, error) {
	fields := strings.Fields(s)
	if len(fields) == 0 {
		return false, nil
	}
	switch strings.ToUpper(fields[0]) {
	case "SET":
		if len(fields) >= 2 && strings.EqualFold(fields[1], "CONSTRAINTS") {
			return false, nil // Forward SET CONSTRAINTS to TreeDB/sql.
		}
		if mode, unsupported := isUnsupportedSetTxnMode(s); unsupported {
			return true, fmt.Errorf("%w: %s is not supported", tdbsql.ErrTransactionsUnsupported, mode)
		}
		// Record simple SET [SESSION|LOCAL] key = val / SET key TO val.
		if key, val, isLocal, ok := parseSetSessionCmd(s); ok {
			if key == "search_path" && c.srv.mgr != nil && c.sqlConn != nil {
				c.hasCustomSearchPath = !strings.EqualFold(strings.TrimSpace(val), "default") && !strings.EqualFold(strings.TrimSpace(val), "public")
				return false, nil // Forward SET search_path to TreeDB/sql.
			}
			if isLocal {
				if c.tx != nil && c.txState == 'T' {
					c.setLocalSessionParam(key, val)
				}
				// Outside an active transaction, SET LOCAL is a no-op per PG semantics.
			} else {
				actualKey, _, _ := c.findSessionKey(key)
				c.session[actualKey] = val
			}
		}
		return true, c.wc.writeCommandComplete("SET")

	case "SHOW":
		if len(fields) >= 2 && strings.EqualFold(fields[1], "TABLES") {
			return false, nil // Forward SHOW TABLES to TreeDB/sql.
		}
		if len(fields) >= 2 && strings.EqualFold(normalizeShowParam(fields), "search_path") && c.srv.mgr != nil && c.sqlConn != nil {
			return false, nil // Forward SHOW search_path to TreeDB/sql.
		}
		if len(fields) < 2 {
			return true, &PGError{Code: SQLStateSyntaxError, Message: "SHOW requires a parameter name"}
		}
		param := normalizeShowParam(fields)
		val, ok := c.lookupSessionParam(param)
		if !ok {
			return true, &PGError{Code: SQLStateUndefinedObject, Message: fmt.Sprintf("unrecognized configuration parameter %q", param)}
		}
		cols := []colDesc{{Name: param, OID: OIDText, Format: format}}
		if sendRowDesc {
			if err := c.wc.writeRowDescription(cols); err != nil {
				return true, err
			}
		}
		if err := c.wc.writeDataRow([]any{val}, cols); err != nil {
			return true, err
		}
		return true, c.wc.writeCommandComplete("SHOW")

	case "RESET":
		return true, c.wc.writeCommandComplete("RESET")

	case "DISCARD":
		for name, ps := range c.stmts {
			if ps.stmt != nil {
				_ = ps.stmt.Close()
			}
			delete(c.stmts, name)
		}
		for name, p := range c.portals {
			p.closeRows()
			delete(c.portals, name)
		}
		c.unnamedPortal.closeRows()
		c.unnamedPortal.ps = nil
		if c.srv.mgr != nil && c.sqlConn != nil {
			if err := c.execSessionSQL("DEALLOCATE ALL"); err != nil {
				return true, err
			}
		}
		return true, c.wc.writeCommandComplete("DISCARD ALL")

	case "DEALLOCATE":
		if len(fields) >= 2 && strings.EqualFold(fields[len(fields)-1], "ALL") {
			for name, ps := range c.stmts {
				if ps.stmt != nil {
					_ = ps.stmt.Close()
				}
				delete(c.stmts, name)
			}
			if c.srv.mgr != nil && c.sqlConn != nil {
				if err := c.execSessionSQL("DEALLOCATE ALL"); err != nil {
					return true, err
				}
			}
			return true, c.wc.writeCommandComplete("DEALLOCATE ALL")
		}
		if len(fields) >= 2 {
			target := unquoteToken(fields[len(fields)-1])
			if ps, ok := c.stmts[target]; ok {
				if ps.stmt != nil {
					_ = ps.stmt.Close()
				}
				delete(c.stmts, target)
			} else if c.srv.mgr != nil && c.sqlConn != nil {
				// Not a protocol statement: target the SQL-level PREPARE registry.
				if err := c.execSessionSQL(s); err != nil {
					return true, err
				}
			}
		}
		return true, c.wc.writeCommandComplete("DEALLOCATE")

	case "SELECT":
		switch normalizeNoSpaceLower(s) {
		case "selectpg_backend_pid()":
			if c.tx != nil {
				c.txHasExecutedQuery = true
			}
			cols := []colDesc{{Name: "pg_backend_pid", OID: OIDInt4, Format: format}}
			if sendRowDesc {
				if err := c.wc.writeRowDescription(cols); err != nil {
					return true, err
				}
			}
			if err := c.wc.writeDataRow([]any{int64(c.pid)}, cols); err != nil {
				return true, err
			}
			return true, c.wc.writeCommandComplete("SELECT 1")

		case "selectversion()":
			if c.tx != nil {
				c.txHasExecutedQuery = true
			}
			cols := []colDesc{{Name: "version", OID: OIDText, Format: format}}
			if sendRowDesc {
				if err := c.wc.writeRowDescription(cols); err != nil {
					return true, err
				}
			}
			if err := c.wc.writeDataRow([]any{"PostgreSQL 17.0 (TreeDB)"}, cols); err != nil {
				return true, err
			}
			return true, c.wc.writeCommandComplete("SELECT 1")

		case "selectcurrent_database()":
			if c.tx != nil {
				c.txHasExecutedQuery = true
			}
			dbName := c.params["database"]
			if dbName == "" {
				dbName = "treedb"
			}
			cols := []colDesc{{Name: "current_database", OID: OIDText, Format: format}}
			if sendRowDesc {
				if err := c.wc.writeRowDescription(cols); err != nil {
					return true, err
				}
			}
			if err := c.wc.writeDataRow([]any{dbName}, cols); err != nil {
				return true, err
			}
			return true, c.wc.writeCommandComplete("SELECT 1")

		case "select1":
			if c.tx != nil {
				c.txHasExecutedQuery = true
			}
			cols := []colDesc{{Name: "?column?", OID: OIDInt4, Format: format}}
			if sendRowDesc {
				if err := c.wc.writeRowDescription(cols); err != nil {
					return true, err
				}
			}
			if err := c.wc.writeDataRow([]any{int64(1)}, cols); err != nil {
				return true, err
			}
			return true, c.wc.writeCommandComplete("SELECT 1")
		}
	}
	return false, nil
}

// execSessionSQL forwards a session command (SQL-level DEALLOCATE) to TreeDB/sql.
func (c *connHandler) execSessionSQL(s string) error {
	_, err := c.execDB(c.baseDatabaseCtx(), s)
	return err
}

func (c *connHandler) queryContext(ctx context.Context) context.Context {
	return tdbsql.WithSessionParamLookup(tdbsql.WithDatabaseName(ctx, c.databaseName()), c.lookupSessionParam)
}

func (c *connHandler) lookupSessionParam(param string) (string, bool) {
	if strings.EqualFold(param, "transaction_isolation") {
		if c.tx != nil && c.txOpts != nil {
			switch c.txOpts.Isolation {
			case stdsql.LevelReadCommitted:
				return "read committed", true
			case stdsql.LevelSnapshot, stdsql.LevelRepeatableRead, stdsql.LevelDefault:
				return "repeatable read", true
			case stdsql.LevelSerializable:
				return "serializable", true
			case stdsql.LevelReadUncommitted:
				return "read uncommitted", true
			}
		}
		if v, ok := c.session["transaction_isolation"]; ok {
			return v, true
		}
		return "repeatable read", true
	}
	if strings.EqualFold(param, "transaction_read_only") {
		if c.tx != nil && c.txOpts != nil && c.txOpts.ReadOnly {
			return "on", true
		}
		return "off", true
	}
	if v, ok := c.session[param]; ok {
		return v, true
	}
	for k, v := range c.session {
		if strings.EqualFold(k, param) {
			return v, true
		}
	}
	return "", false
}

func (c *connHandler) findSessionKey(key string) (actualKey, val string, found bool) {
	if v, ok := c.session[key]; ok {
		return key, v, true
	}
	for k, v := range c.session {
		if strings.EqualFold(k, key) {
			return k, v, true
		}
	}
	return key, "", false
}

func (c *connHandler) setLocalSessionParam(key, val string) {
	actualKey, prevVal, hadPrev := c.findSessionKey(key)
	c.localSessionUndo = append(c.localSessionUndo, localSessionUndoEntry{
		savepointDepth: len(c.savepointNames),
		key:            actualKey,
		prevVal:        prevVal,
		hadPrev:        hadPrev,
	})
	c.session[actualKey] = val
}

func (c *connHandler) restoreLocalSessionAll() {
	for i := len(c.localSessionUndo) - 1; i >= 0; i-- {
		e := c.localSessionUndo[i]
		if e.hadPrev {
			c.session[e.key] = e.prevVal
		} else {
			delete(c.session, e.key)
		}
	}
	c.localSessionUndo = nil
}

func (c *connHandler) rollbackLocalSessionAfterSavepoint(targetDepth int) {
	i := len(c.localSessionUndo)
	for i > 0 && c.localSessionUndo[i-1].savepointDepth > targetDepth {
		i--
		e := c.localSessionUndo[i]
		if e.hadPrev {
			c.session[e.key] = e.prevVal
		} else {
			delete(c.session, e.key)
		}
	}
	c.localSessionUndo = c.localSessionUndo[:i]
}

func (c *connHandler) promoteLocalSessionForRelease(targetDepth int) {
	for i := range c.localSessionUndo {
		if c.localSessionUndo[i].savepointDepth > targetDepth {
			c.localSessionUndo[i].savepointDepth = targetDepth
		}
	}
}

// --- CREATE TABLE -default-engine auto-injection ---

func (c *connHandler) rewriteCreateTableDefaultEngine(sqlStr string) string {
	eng := c.srv.cfg.DefaultEngine
	if eng == "" || eng == "document" {
		return sqlStr
	}
	lex := tdbsql.NewLexer(sqlStr)
	t1 := lex.Next()
	if t1.Kind == tdbsql.TokError || !strings.EqualFold(t1.Raw, "CREATE") {
		return sqlStr
	}
	t2 := lex.Next()
	if t2.Kind != tdbsql.TokError && (strings.EqualFold(t2.Raw, "TEMP") || strings.EqualFold(t2.Raw, "TEMPORARY")) {
		t2 = lex.Next()
	}
	if t2.Kind == tdbsql.TokError || !strings.EqualFold(t2.Raw, "TABLE") {
		return sqlStr
	}

	depth := 0
	insertPos := len(sqlStr)
	for {
		tok := lex.Next()
		if tok.Kind == tdbsql.TokError || tok.Kind == tdbsql.TokEOF {
			break
		}
		switch tok.Kind {
		case tdbsql.TokLParen:
			depth++
		case tdbsql.TokRParen:
			if depth > 0 {
				depth--
			}
		case tdbsql.TokSemicolon:
			if depth == 0 && tok.Pos < insertPos {
				insertPos = tok.Pos
			}
		case tdbsql.TokWith:
			if depth == 0 && tok.Pos < insertPos {
				insertPos = tok.Pos
			}
		case tdbsql.TokAs:
			if depth == 0 && tok.Pos < insertPos {
				insertPos = tok.Pos
			}
			if depth == 0 {
				goto done
			}
		default:
			if depth == 0 && strings.EqualFold(tok.Raw, "ENGINE") {
				// Explicit ENGINE clause already present.
				return sqlStr
			}
		}
	}
done:
	// Prepend a newline before ENGINE so any trailing "-- ..." line comment
	// preceding insertPos is terminated instead of swallowing the injected clause.
	return sqlStr[:insertPos] + "\n ENGINE = " + eng + " " + sqlStr[insertPos:]
}

// --- AST & Schema Metadata Resolution ---

func classifyStmt(ast tdbsql.Stmt, rawSQL string) (isQuery bool, tag string, hasCount bool) {
	switch s := ast.(type) {
	case *tdbsql.ExplainDMLStmt:
		return true, "EXPLAIN", false
	case *tdbsql.SelectStmt:
		if s.Explain {
			return true, "EXPLAIN", false
		}
		return true, "SELECT ", true
	case *tdbsql.ShowTablesStmt:
		return true, "SHOW", false
	case *tdbsql.InsertStmt:
		return len(s.Returning) > 0, "INSERT 0 ", true
	case *tdbsql.UpdateStmt:
		return len(s.Returning) > 0, "UPDATE ", true
	case *tdbsql.DeleteStmt:
		return len(s.Returning) > 0, "DELETE ", true
	case *tdbsql.CreateTableStmt:
		return false, "CREATE TABLE", false
	case *tdbsql.DropTableStmt:
		return false, "DROP TABLE", false
	case *tdbsql.AlterTableStmt, *tdbsql.AlterTableAddColumnStmt:
		return false, "ALTER TABLE", false
	case *tdbsql.CreateIndexStmt:
		return false, "CREATE INDEX", false
	case *tdbsql.RoleStmt:
		return false, s.CommandTag(), false
	case *tdbsql.PrepareStmt:
		return false, "PREPARE", false
	case *tdbsql.DeallocateStmt:
		if s.All {
			return false, "DEALLOCATE ALL", false
		}
		return false, "DEALLOCATE", false
	case *tdbsql.MaintenanceStmt:
		return false, s.Kind.CommandTag(), false
	case *tdbsql.CommentStmt:
		return false, "COMMENT", false
	case *tdbsql.CreateTypeStmt:
		return false, "CREATE TYPE", false
	case *tdbsql.DropTypeStmt:
		return false, "DROP TYPE", false
	case *tdbsql.CreateDomainStmt:
		return false, "CREATE DOMAIN", false
	case *tdbsql.DropDomainStmt:
		return false, "DROP DOMAIN", false
	case *tdbsql.AlterTypeAddValueStmt:
		return false, "ALTER TYPE", false
	case *tdbsql.CreateFunctionStmt:
		return false, "CREATE FUNCTION", false
	case *tdbsql.DropFunctionStmt:
		return false, "DROP FUNCTION", false
	case *tdbsql.CreateSchemaStmt:
		return false, "CREATE SCHEMA", false
	case *tdbsql.DropSchemaStmt:
		return false, "DROP SCHEMA", false
	case *tdbsql.SetSearchPathStmt:
		return false, "SET", false
	case *tdbsql.ShowSearchPathStmt:
		return true, "SHOW", false
	case *tdbsql.CreateTriggerStmt:
		return false, "CREATE TRIGGER", false
	case *tdbsql.DropTriggerStmt:
		return false, "DROP TRIGGER", false
	case *tdbsql.CreateMaterializedViewStmt:
		return false, "SELECT ", true
	case *tdbsql.RefreshMaterializedViewStmt:
		return false, "REFRESH MATERIALIZED VIEW", false
	case *tdbsql.DropMaterializedViewStmt:
		return false, "DROP MATERIALIZED VIEW", false
	}
	switch firstKeywordUpper(rawSQL) {
	case "SELECT", "TABLE":
		return true, "SELECT ", true
	case "EXPLAIN":
		return true, "EXPLAIN", false
	case "SHOW":
		return true, "SHOW", false
	case "INSERT":
		return false, "INSERT 0 ", true
	case "UPDATE":
		return false, "UPDATE ", true
	case "DELETE":
		return false, "DELETE ", true
	case "CREATE":
		return false, "CREATE TABLE", false
	case "DROP":
		return false, "DROP TABLE", false
	case "GRANT", "REVOKE":
		return false, firstKeywordUpper(rawSQL), false
	case "REFRESH":
		return false, "REFRESH MATERIALIZED VIEW", false
	default:
		return false, "OK", false
	}
}

// sqlPreparedTarget resolves SQL-level EXECUTE to the session's prepared inner
// statement so it is classified (rows vs. command tag) like that statement.
// Any other statement (or an unknown name) is returned unchanged.
func (c *connHandler) sqlPreparedTarget(ast tdbsql.Stmt) tdbsql.Stmt {
	ex, ok := ast.(*tdbsql.ExecuteStmt)
	if !ok || c.sqlConn == nil {
		return ast
	}
	if inner, found := tdbsql.PreparedStatementQuery(c.sqlConn, ex.Name); found {
		return inner
	}
	return ast
}

func astNumParams(ast tdbsql.Stmt) int {
	switch s := ast.(type) {
	case *tdbsql.ExplainDMLStmt:
		return astNumParams(s.Target)
	case *tdbsql.SelectStmt:
		return s.NumParam
	case *tdbsql.InsertStmt:
		return s.NumParam
	case *tdbsql.UpdateStmt:
		return s.NumParam
	case *tdbsql.DeleteStmt:
		return s.NumParam
	case *tdbsql.CreateTableStmt:
		return s.NumParam
	default:
		return 0
	}
}

func (c *connHandler) lookupCollectionMeta(table string) (collections.CollectionMeta, bool) {
	if c.srv.mgr == nil || table == "" {
		return collections.CollectionMeta{}, false
	}
	col, err := c.srv.mgr.OpenCollection(table)
	if err != nil {
		return collections.CollectionMeta{}, false
	}
	return col.Meta(), true
}

func (c *connHandler) lookupRowSchema(table string) *collections.RowSchema {
	meta, ok := c.lookupCollectionMeta(table)
	if !ok {
		return nil
	}
	return meta.Options.RowSchema
}

func schemaOIDMap(schema *collections.RowSchema) map[string]uint32 {
	return schemaOIDMapWith(schema, rowColDefToOID)
}

func schemaParamOIDMap(schema *collections.RowSchema) map[string]uint32 {
	return schemaOIDMapWith(schema, rowColDefToParamOID)
}

func schemaOIDMapWith(schema *collections.RowSchema, mapCol func(collections.RowColumnDef) uint32) map[string]uint32 {
	if schema == nil || len(schema.Columns) == 0 {
		return nil
	}
	m := make(map[string]uint32, len(schema.Columns))
	for _, sc := range schema.Columns {
		m[sc.Name] = mapCol(sc)
	}
	return m
}

type joinScopeEntry struct {
	table string
	alias string
	oids  map[string]uint32
}

type selectSchemaScope struct {
	primaryTable string
	primaryAlias string
	primaryOIDs  map[string]uint32

	joinTable string
	joinAlias string
	joinOIDs  map[string]uint32

	extraJoins []joinScopeEntry

	unnestAlias string
	paramOIDs   []uint32
}

func colDescOIDMap(cols []colDesc) map[string]uint32 {
	if len(cols) == 0 {
		return nil
	}
	m := make(map[string]uint32, len(cols))
	for _, col := range cols {
		m[col.Name] = col.OID
	}
	return m
}

func describeTableFuncCols(tf *tdbsql.TableFunc, alias string, colAliases []string) []colDesc {
	if tf == nil {
		return nil
	}
	if strings.EqualFold(tf.Name, "PG_INPUT_ERROR_INFO") {
		names := []string{"message", "detail", "hint", "sql_error_code"}
		cols := make([]colDesc, len(names))
		for i, n := range names {
			if i < len(colAliases) && colAliases[i] != "" {
				n = colAliases[i]
			}
			cols[i] = colDesc{Name: n, OID: uint32(OIDText)}
		}
		return cols
	}
	colName := ""
	if len(colAliases) > 0 && colAliases[0] != "" {
		colName = colAliases[0]
	} else if alias != "" {
		colName = alias
	} else if tf.Name != "" {
		colName = strings.ToLower(tf.Name)
	} else {
		colName = "generate_series"
	}
	oid := uint32(OIDText)
	if strings.EqualFold(tf.Name, "GENERATE_SERIES") {
		oid = OIDInt8
	}
	cols := []colDesc{{Name: colName, OID: oid}}
	if tf.WithOrdinality {
		ordName := "ordinality"
		if len(colAliases) > 1 && colAliases[1] != "" {
			ordName = colAliases[1]
		}
		cols = append(cols, colDesc{Name: ordName, OID: OIDInt8})
	}
	return cols
}

func applyColumnAliases(cols []colDesc, colAliases []string) []colDesc {
	if len(colAliases) == 0 || len(cols) == 0 {
		return cols
	}
	renamed := make([]colDesc, len(cols))
	copy(renamed, cols)
	for i := 0; i < len(colAliases) && i < len(renamed); i++ {
		renamed[i].Name = colAliases[i]
	}
	return renamed
}

func (c *connHandler) buildSelectSchemaScope(s *tdbsql.SelectStmt) *selectSchemaScope {
	return c.buildSelectSchemaScopeWith(s, schemaOIDMap, nil, nil, nil)
}

func (c *connHandler) buildSelectParamSchemaScope(s *tdbsql.SelectStmt) *selectSchemaScope {
	return c.buildSelectSchemaScopeWith(s, schemaParamOIDMap, nil, nil, nil)
}

func (c *connHandler) buildSelectSchemaScopeWith(s *tdbsql.SelectStmt, mapSchema func(*collections.RowSchema) map[string]uint32, paramOIDs []uint32, ctes map[string][]colDesc, seenViews map[string]bool) *selectSchemaScope {
	lookupOIDs := func(name string) map[string]uint32 {
		if ctes != nil {
			if cols, ok := ctes[name]; ok {
				return colDescOIDMap(cols)
			}
		}
		if m := mapSchema(c.lookupRowSchema(name)); len(m) > 0 {
			return m
		}
		if vcols, ok := tdbsql.VirtualCatalogColumns(context.Background(), c.srv.mgr, name); ok {
			m := make(map[string]uint32, len(vcols))
			for _, vc := range vcols {
				m[vc.Name] = vc.OID
			}
			return m
		}
		return nil
	}
	scope := &selectSchemaScope{
		primaryTable: s.From.Name,
		primaryAlias: s.From.Alias,
		primaryOIDs:  lookupOIDs(s.From.Name),
	}
	if s.From.TableFunc != nil {
		if scope.primaryTable == "" && scope.primaryAlias == "" {
			scope.primaryTable = strings.ToLower(s.From.TableFunc.Name)
		}
		scope.primaryOIDs = colDescOIDMap(describeTableFuncCols(s.From.TableFunc, s.From.Alias, s.From.ColumnAliases))
	} else if s.From.Subquery != nil {
		subCols := applyColumnAliases(c.describeSelectASTWithContext(s.From.Subquery, paramOIDs, true, ctes, seenViews), s.From.ColumnAliases)
		scope.primaryOIDs = colDescOIDMap(subCols)
	}
	if s.Unnest != nil {
		scope.unnestAlias = s.Unnest.Alias
	}
	if s.Join != nil {
		scope.joinTable = s.Join.Table
		scope.joinAlias = s.Join.Alias
		if s.Join.TableFunc != nil {
			if scope.joinTable == "" && scope.joinAlias == "" {
				scope.joinTable = strings.ToLower(s.Join.TableFunc.Name)
			}
			scope.joinOIDs = colDescOIDMap(describeTableFuncCols(s.Join.TableFunc, s.Join.Alias, s.Join.ColumnAliases))
		} else if s.Join.Subquery != nil {
			subCols := applyColumnAliases(c.describeSelectASTWithContext(s.Join.Subquery, paramOIDs, true, ctes, seenViews), s.Join.ColumnAliases)
			scope.joinOIDs = colDescOIDMap(subCols)
		} else {
			scope.joinOIDs = lookupOIDs(s.Join.Table)
		}
	}
	for _, ej := range s.ExtraJoins {
		if ej == nil {
			continue
		}
		entry := joinScopeEntry{
			table: ej.Table,
			alias: ej.Alias,
		}
		if ej.TableFunc != nil {
			if entry.table == "" && entry.alias == "" {
				entry.table = strings.ToLower(ej.TableFunc.Name)
			}
			entry.oids = colDescOIDMap(describeTableFuncCols(ej.TableFunc, ej.Alias, ej.ColumnAliases))
		} else if ej.Subquery != nil {
			subCols := applyColumnAliases(c.describeSelectASTWithContext(ej.Subquery, paramOIDs, true, ctes, seenViews), ej.ColumnAliases)
			entry.oids = colDescOIDMap(subCols)
		} else {
			entry.oids = lookupOIDs(ej.Table)
		}
		if len(entry.oids) > 0 {
			scope.extraJoins = append(scope.extraJoins, entry)
		}
	}
	return scope
}

func (s *selectSchemaScope) isForeignPrefix(name string) bool {
	if s == nil || name == "" {
		return false
	}
	if s.joinAlias != "" && name == s.joinAlias {
		return true
	}
	if s.primaryAlias != "" && name == s.primaryAlias {
		return false
	}
	return s.joinTable != "" && name == s.joinTable
}

func (s *selectSchemaScope) lookupIdentOID(id *tdbsql.IdentExpr) uint32 {
	if s == nil || id == nil || len(id.Parts) == 0 {
		return 0
	}
	if len(id.Parts) == 1 {
		col := id.Parts[0]
		if s.unnestAlias != "" && col == s.unnestAlias {
			return 0
		}
		if s.joinAlias != "" && col == s.joinAlias {
			if oid, ok := s.joinOIDs[col]; ok {
				return oid
			}
		}
		if oid, ok := s.primaryOIDs[col]; ok {
			return oid
		}
		if oid, ok := s.joinOIDs[col]; ok {
			return oid
		}
		for _, ej := range s.extraJoins {
			if oid, ok := ej.oids[col]; ok {
				return oid
			}
		}
		return 0
	}
	prefix := id.Parts[0]
	rest := strings.Join(id.Parts[1:], ".")
	if s.isForeignPrefix(prefix) {
		if oid, ok := s.joinOIDs[rest]; ok {
			return oid
		}
		return 0
	}
	for _, ej := range s.extraJoins {
		if (ej.alias != "" && prefix == ej.alias) || (ej.table != "" && prefix == ej.table) {
			if oid, ok := ej.oids[rest]; ok {
				return oid
			}
			return 0
		}
	}
	if s.unnestAlias != "" && prefix == s.unnestAlias {
		return 0
	}
	if (s.primaryAlias != "" && prefix == s.primaryAlias) || (s.primaryTable != "" && prefix == s.primaryTable) {
		if oid, ok := s.primaryOIDs[rest]; ok {
			return oid
		}
		return 0
	}
	if oid, ok := s.primaryOIDs[id.Path()]; ok {
		return oid
	}
	return 0
}

func (c *connHandler) describeSelectAST(ast tdbsql.Stmt) []colDesc {
	return c.describeSelectASTWithParams(ast, nil)
}

func (c *connHandler) describeSelectASTWithParams(ast tdbsql.Stmt, paramOIDs []uint32) []colDesc {
	return c.describeSelectASTWithContext(ast, paramOIDs, false, nil, nil)
}

func (c *connHandler) describeExtendedStarCols(table string) ([]colDesc, bool) {
	if c.srv.mgr == nil || table == "" {
		return nil, false
	}
	col, err := c.srv.mgr.OpenCollection(table)
	if err != nil {
		return nil, false
	}
	meta := col.Meta()
	if rs := meta.Options.RowSchema; rs != nil && len(rs.Columns) > 0 {
		hasID := false
		for _, sc := range rs.Columns {
			if sc.Name == "_id" {
				hasID = true
				break
			}
		}
		out := make([]colDesc, 0, len(rs.Columns)+1)
		if !hasID {
			out = append(out, colDesc{Name: "_id", OID: OIDText})
		}
		for _, sc := range rs.Columns {
			oid := rowColDefToOID(sc)
			if oid == 0 {
				oid = OIDText
			}
			out = append(out, colDesc{Name: sc.Name, OID: oid})
		}
		return out, true
	}
	if layout, err := collections.ResolveTypedStorageLayout(meta); err == nil && layout.Enabled && len(layout.Fields) > 0 {
		hasID := false
		for _, f := range layout.Fields {
			if f.Name == "_id" {
				hasID = true
				break
			}
		}
		out := make([]colDesc, 0, len(layout.Fields)+1)
		if !hasID {
			out = append(out, colDesc{Name: "_id", OID: OIDText})
		}
		for _, f := range layout.Fields {
			out = append(out, colDesc{Name: f.Name, OID: OIDText})
		}
		return out, true
	}
	return nil, false
}

func (c *connHandler) describeNamedStarCols(name string, paramOIDs []uint32, ctes map[string][]colDesc, seenViews map[string]bool) ([]colDesc, bool) {
	if name == "" {
		return nil, false
	}
	if cteCols, ok := ctes[name]; ok {
		return cteCols, true
	}
	if starCols, ok := c.describeExtendedStarCols(name); ok {
		return starCols, true
	}
	if c.srv.mgr != nil && !seenViews[name] {
		if viewSel, ok, err := tdbsql.LookupViewSelect(context.Background(), c.srv.mgr, name); err == nil && ok && viewSel != nil {
			nextSeen := make(map[string]bool, len(seenViews)+1)
			for k, v := range seenViews {
				nextSeen[k] = v
			}
			nextSeen[name] = true
			return c.describeSelectASTWithContext(viewSel, nil, true, nil, nextSeen), true
		}
	}
	if vcols, ok := tdbsql.VirtualCatalogColumns(context.Background(), c.srv.mgr, name); ok {
		out := make([]colDesc, len(vcols))
		for i, vc := range vcols {
			out[i] = colDesc{Name: vc.Name, OID: vc.OID}
		}
		return out, true
	}
	return nil, false
}

func (c *connHandler) describeJoinStarCols(j *tdbsql.JoinClause, paramOIDs []uint32, ctes map[string][]colDesc, seenViews map[string]bool) []colDesc {
	if j == nil {
		return nil
	}
	if j.TableFunc != nil {
		return describeTableFuncCols(j.TableFunc, j.Alias, j.ColumnAliases)
	}
	if j.Subquery != nil {
		return applyColumnAliases(c.describeSelectASTWithContext(j.Subquery, paramOIDs, true, ctes, seenViews), j.ColumnAliases)
	}
	if jCols, ok := c.describeNamedStarCols(j.Table, paramOIDs, ctes, seenViews); ok {
		return jCols
	}
	if j.Table != "" {
		// loadCollectionToMemTable hides _doc from extended star expansion for
		// schemaless collections, exposing _id (plus any runtime document fields).
		return []colDesc{
			{Name: "_id", OID: OIDText},
		}
	}
	return nil
}

func describeUnnestStarCol(u *tdbsql.UnnestClause) colDesc {
	name := u.Alias
	if name == "" {
		name = u.Path
	}
	return colDesc{Name: name, OID: OIDText}
}

func (c *connHandler) appendExtendedJoinAndUnnestStarCols(cols []colDesc, s *tdbsql.SelectStmt, paramOIDs []uint32, ctes map[string][]colDesc, seenViews map[string]bool) []colDesc {
	if s.Unnest != nil && !s.Unnest.AfterJoin {
		cols = append(cols, describeUnnestStarCol(s.Unnest))
	}
	cols = append(cols, c.describeJoinStarCols(s.Join, paramOIDs, ctes, seenViews)...)
	for _, ej := range s.ExtraJoins {
		cols = append(cols, c.describeJoinStarCols(ej, paramOIDs, ctes, seenViews)...)
	}
	if s.Unnest != nil && s.Unnest.AfterJoin {
		cols = append(cols, describeUnnestStarCol(s.Unnest))
	}
	return cols
}

func (c *connHandler) describeSelectASTWithContext(ast tdbsql.Stmt, paramOIDs []uint32, inExtended bool, ctes map[string][]colDesc, seenViews map[string]bool) []colDesc {
	switch s := ast.(type) {
	case *tdbsql.ExplainDMLStmt:
		return []colDesc{{Name: "QUERY PLAN", OID: OIDText}}
	case *tdbsql.ShowTablesStmt:
		return []colDesc{
			{Name: "name", OID: OIDText},
			{Name: "engine", OID: OIDText},
			{Name: "primary_layout", OID: OIDText},
			{Name: "document_format", OID: OIDText},
			{Name: "has_column_sidecars", OID: OIDBool},
			{Name: "index_count", OID: OIDInt8},
		}
	case *tdbsql.SelectStmt:
		if s.Explain {
			return []colDesc{
				{Name: "engine", OID: OIDText},
				{Name: "route", OID: OIDText},
				{Name: "selected_indexes", OID: OIDText},
				{Name: "pushed_predicates", OID: OIDText},
				{Name: "notes", OID: OIDText},
			}
		}
		if len(s.With) > 0 {
			nextCTEs := make(map[string][]colDesc, len(ctes)+len(s.With))
			for k, v := range ctes {
				nextCTEs[k] = v
			}
			for _, cte := range s.With {
				if cte == nil || cte.Query == nil {
					continue
				}
				cteCols := c.describeSelectASTWithContext(cte.Query, paramOIDs, true, nextCTEs, seenViews)
				if len(cte.Columns) > 0 {
					renamed := make([]colDesc, len(cteCols))
					copy(renamed, cteCols)
					for i := 0; i < len(cte.Columns) && i < len(renamed); i++ {
						renamed[i].Name = cte.Columns[i]
					}
					cteCols = renamed
				}
				nextCTEs[cte.Name] = cteCols
			}
			ctes = nextCTEs
		}
		scope := c.buildSelectSchemaScopeWith(s, schemaOIDMap, paramOIDs, ctes, seenViews)
		scope.paramOIDs = paramOIDs
		extended := inExtended || s.HasExtended || len(s.With) > 0 || s.From.Subquery != nil || s.From.TableFunc != nil || (s.Join != nil && (s.Join.Subquery != nil || s.Join.TableFunc != nil))
		if !extended {
			if _, ok := tdbsql.VirtualCatalogColumns(context.Background(), c.srv.mgr, s.From.Name); ok {
				extended = true
			} else if s.Join != nil {
				if _, ok := tdbsql.VirtualCatalogColumns(context.Background(), c.srv.mgr, s.Join.Table); ok {
					extended = true
				}
			}
		}
		cols := make([]colDesc, 0, len(s.Select))
		for i, item := range s.Select {
			if item.Star {
				var qual string
				if id, ok := item.Expr.(*tdbsql.IdentExpr); ok && len(id.Parts) > 0 {
					qual = strings.ToLower(id.Parts[len(id.Parts)-1])
				}
				matchesQual := func(alias, name string) bool {
					if qual == "" {
						return true
					}
					if alias != "" {
						return strings.ToLower(alias) == qual
					}
					return name != "" && strings.ToLower(name) == qual
				}
				appendFilteredJoins := func() {
					if qual == "" {
						cols = c.appendExtendedJoinAndUnnestStarCols(cols, s, paramOIDs, ctes, seenViews)
						return
					}
					for _, j := range append([]*tdbsql.JoinClause{s.Join}, s.ExtraJoins...) {
						if j == nil {
							continue
						}
						jName := j.Table
						if jName == "" && j.TableFunc != nil {
							jName = strings.ToLower(j.TableFunc.Name)
						}
						if matchesQual(j.Alias, jName) {
							cols = append(cols, c.describeJoinStarCols(j, paramOIDs, ctes, seenViews)...)
						}
					}
				}
				if s.From.TableFunc != nil {
					tfName := strings.ToLower(s.From.TableFunc.Name)
					if matchesQual(s.From.Alias, tfName) {
						cols = append(cols, describeTableFuncCols(s.From.TableFunc, s.From.Alias, s.From.ColumnAliases)...)
					}
					appendFilteredJoins()
					continue
				}
				if s.From.Subquery != nil {
					if matchesQual(s.From.Alias, "") {
						cols = append(cols, applyColumnAliases(c.describeSelectASTWithContext(s.From.Subquery, paramOIDs, true, ctes, seenViews), s.From.ColumnAliases)...)
					}
					appendFilteredJoins()
					continue
				}
				if extended {
					if starCols, ok := c.describeNamedStarCols(s.From.Name, paramOIDs, ctes, seenViews); ok {
						if matchesQual(s.From.Alias, s.From.Name) {
							cols = append(cols, starCols...)
						}
						appendFilteredJoins()
						continue
					}
				}
				// TreeDB/sql expands native SELECT * into declared RowSchema columns
				// (or 0 columns for explicit zero-column tables), and (_id, _doc) for
				// schemaless collections.
				if meta, ok := c.lookupCollectionMeta(s.From.Name); ok {
					if meta.Options.RowSchema == nil && meta.Options.DeclaredColumns != nil && len(*meta.Options.DeclaredColumns) == 0 {
						continue
					}
					if meta.Options.RowSchema != nil && len(meta.Options.RowSchema.Columns) > 0 {
						for _, sc := range meta.Options.RowSchema.Columns {
							oid := rowColDefToOID(sc)
							if oid == 0 {
								oid = OIDText
							}
							cols = append(cols, colDesc{Name: sc.Name, OID: oid})
						}
						continue
					}
				}
				cols = append(cols,
					colDesc{Name: "_id", OID: OIDText},
					colDesc{Name: "_doc", OID: OIDJSON},
				)
				continue
			}
			name := item.Alias
			oid := inferExprOID(item.Expr, scope)
			if name == "" {
				name = inferExprName(item.Expr, i)
			}
			if oid == 0 {
				oid = OIDText
			}
			cols = append(cols, colDesc{Name: name, OID: oid})
		}
		return cols
	case *tdbsql.InsertStmt:
		return c.describeReturningAST(s.Table, s.Returning, paramOIDs)
	case *tdbsql.UpdateStmt:
		return c.describeReturningAST(s.Table, s.Returning, paramOIDs)
	case *tdbsql.DeleteStmt:
		return c.describeReturningAST(s.Table, s.Returning, paramOIDs)
	default:
		return nil
	}
}

func typedFieldValueTypeToOID(v string) uint32 {
	switch v {
	case "int8", "uint8", "int16", "uint16", "int32", "uint32", "int64", "uint64":
		return OIDInt8
	case "float32", "double":
		return OIDFloat8
	case "bool":
		return OIDBool
	case "bytes":
		return OIDBytea
	default:
		return OIDText
	}
}

func (c *connHandler) lookupTypedStorageLayout(table string) (collections.TypedStorageLayout, bool) {
	if c.srv == nil || c.srv.mgr == nil || table == "" {
		return collections.TypedStorageLayout{}, false
	}
	col, err := c.srv.mgr.OpenCollection(table)
	if err != nil {
		return collections.TypedStorageLayout{}, false
	}
	layout, err := collections.ResolveTypedStorageLayout(col.Meta())
	if err != nil || !layout.Enabled || len(layout.Fields) == 0 {
		return collections.TypedStorageLayout{}, false
	}
	return layout, true
}

func (c *connHandler) describeReturningAST(table string, items []tdbsql.SelectItem, paramOIDs []uint32) []colDesc {
	if len(items) == 0 {
		return nil
	}
	schema := c.lookupRowSchema(table)
	primaryOIDs := schemaOIDMap(schema)
	var typedLayout collections.TypedStorageLayout
	hasTypedLayout := false
	if schema == nil || len(schema.Columns) == 0 {
		if layout, ok := c.lookupTypedStorageLayout(table); ok {
			typedLayout = layout
			hasTypedLayout = true
			primaryOIDs = make(map[string]uint32, len(layout.Fields))
			for _, f := range layout.Fields {
				primaryOIDs[f.Name] = typedFieldValueTypeToOID(string(f.ValueType))
			}
		}
	}
	scope := &selectSchemaScope{
		primaryTable: table,
		primaryOIDs:  primaryOIDs,
		paramOIDs:    paramOIDs,
	}
	cols := make([]colDesc, 0, len(items))
	for i, item := range items {
		if item.Star {
			if schema != nil && len(schema.Columns) > 0 {
				for _, sc := range schema.Columns {
					oid := scope.primaryOIDs[sc.Name]
					if oid == 0 {
						oid = OIDText
					}
					cols = append(cols, colDesc{Name: sc.Name, OID: oid})
				}
			} else if hasTypedLayout {
				for _, f := range typedLayout.Fields {
					oid := scope.primaryOIDs[f.Name]
					if oid == 0 {
						oid = OIDText
					}
					cols = append(cols, colDesc{Name: f.Name, OID: oid})
				}
			} else {
				cols = append(cols,
					colDesc{Name: "_id", OID: OIDText},
					colDesc{Name: "_doc", OID: OIDJSON},
				)
			}
			continue
		}
		name := item.Alias
		oid := inferExprOID(item.Expr, scope)
		if name == "" {
			name = inferExprName(item.Expr, i)
		}
		if oid == 0 {
			oid = OIDText
		}
		cols = append(cols, colDesc{Name: name, OID: oid})
	}
	return cols
}

func colsMatchSignature(cached, live []colDesc) bool {
	if len(cached) != len(live) {
		return false
	}
	for i := range cached {
		if cached[i].OID != live[i].OID {
			return false
		}
	}
	return true
}

func (c *connHandler) resolveRowsCols(rows *stdsql.Rows, ast tdbsql.Stmt, formats []int16, paramOIDs []uint32) ([]colDesc, error) {
	names, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var astCols []colDesc
	if ast != nil {
		astCols = c.describeSelectASTWithParams(ast, paramOIDs)
	}
	cols := make([]colDesc, len(names))
	for i, name := range names {
		var oid uint32
		if i < len(astCols) {
			oid = astCols[i].OID
		}
		var fmtCode int16 = FormatText
		if len(formats) == 1 {
			fmtCode = formats[0]
		} else if i < len(formats) {
			fmtCode = formats[i]
		}
		cols[i] = colDesc{Name: name, OID: oid, Format: fmtCode}
	}
	return cols, nil
}

// validateStreamSelectCols verifies that the live query output names and
// expression OIDs still match the prepared/bound portal column descriptors
// before emitting any rows on the direct streaming fast path. On any mismatch,
// returning false falls back to the standard path, which surfaces
// "cached plan must not change result type".
func (c *connHandler) validateStreamSelectCols(ps *preparedStmt, cols []string, schema *collections.RowSchema, cached []colDesc) bool {
	if len(cols) != len(cached) {
		return false
	}
	for i, name := range cols {
		if cached[i].Name != name {
			return false
		}
	}
	// Fast zero-alloc check using precomputed Parse-time projection metadata
	// validated against live RowSchema column OIDs.
	if schema != nil && ps != nil {
		if ps.isSimpleStreamSelect && len(ps.simpleStreamColNames) == len(cached) {
			allFound := true
			for i, colName := range ps.simpleStreamColNames {
				found := false
				for _, sc := range schema.Columns {
					if sc.Name == colName {
						if rowColDefToOID(sc) != cached[i].OID {
							return false
						}
						found = true
						break
					}
				}
				if !found {
					allFound = false
					break
				}
			}
			if allFound {
				return true
			}
		} else if ps.isSimpleStreamStar && len(schema.Columns) == len(cached) {
			matched := true
			for i, sc := range schema.Columns {
				if sc.Name != cols[i] || rowColDefToOID(sc) != cached[i].OID {
					matched = false
					break
				}
			}
			if matched {
				return true
			}
		}
	}
	var sel *tdbsql.SelectStmt
	if ps != nil {
		sel = ps.streamSel
	}
	if sel == nil {
		return false
	}
	liveAST := c.describeSelectAST(sel)
	if len(liveAST) != len(cols) {
		return false
	}
	liveCols := make([]colDesc, len(cols))
	for i, name := range cols {
		liveCols[i] = colDesc{Name: name, OID: liveAST[i].OID}
	}
	return colsMatchSignature(cached, liveCols)
}

func inferExprName(e tdbsql.Expr, idx int) string {
	switch x := e.(type) {
	case *tdbsql.IdentExpr:
		if len(x.Parts) > 0 {
			return x.Parts[len(x.Parts)-1]
		}
	case *tdbsql.FuncExpr:
		return strings.ToLower(x.Name)
	}
	return "col" + strconv.Itoa(idx+1)
}

func inferExprOID(e tdbsql.Expr, scope *selectSchemaScope) uint32 {
	switch x := e.(type) {
	case *tdbsql.IdentExpr:
		return scope.lookupIdentOID(x)
	case *tdbsql.ParamExpr:
		if scope != nil && x.Index >= 0 && x.Index < len(scope.paramOIDs) {
			return scope.paramOIDs[x.Index]
		}
		return 0
	case *tdbsql.LiteralExpr:
		switch x.Val.Kind {
		case query.KindInt64:
			return OIDInt8
		case query.KindUint64:
			if x.Val.U64 <= math.MaxInt64 {
				return OIDInt8
			}
			return OIDText
		case query.KindFloat64:
			return OIDFloat8
		case query.KindBool:
			return OIDBool
		case query.KindString:
			return OIDText
		case query.KindBytes:
			return OIDBytea
		default:
			return 0
		}
	case *tdbsql.BinaryExpr:
		switch x.Op {
		case query.OpEq, query.OpNeq, query.OpLt, query.OpLte, query.OpGt, query.OpGte, query.OpIsDistinctFrom, query.OpIsNotDistinctFrom, query.OpAnd, query.OpOr,
			query.OpRegexMatch, query.OpRegexIMatch, query.OpRegexNotMatch, query.OpRegexNotIMatch, query.OpTextSearchMatch:
			return OIDBool
		case query.OpDiv, query.OpPow:
			return OIDFloat8
		case query.OpConcat:
			return OIDText
		case query.OpBitAnd, query.OpBitOr, query.OpBitXor, query.OpBitShiftLeft, query.OpBitShiftRight:
			l := inferExprOID(x.Left, scope)
			r := inferExprOID(x.Right, scope)
			if isIntOID(l) && isIntOID(r) {
				return OIDInt8
			}
			return 0
		case query.OpAdd, query.OpSub, query.OpMul:
			l := inferExprOID(x.Left, scope)
			r := inferExprOID(x.Right, scope)
			if isIntOID(l) && isIntOID(r) {
				// Integer +, -, * can overflow signed int64 and promote to
				// uint64/float64 (returned as ASCII decimal string by TreeDB/sql).
				// Advertise OIDText so both text and binary wire encodings always
				// match the advertised type.
				return OIDText
			}
			if (isFloatOID(l) && (isIntOID(r) || isFloatOID(r))) ||
				(isFloatOID(r) && (isIntOID(l) || isFloatOID(l))) {
				return OIDFloat8
			}
			return 0
		case query.OpMod:
			l := inferExprOID(x.Left, scope)
			r := inferExprOID(x.Right, scope)
			if isIntOID(l) && isIntOID(r) {
				return OIDInt8
			}
			if (isFloatOID(l) && (isIntOID(r) || isFloatOID(r))) ||
				(isFloatOID(r) && (isIntOID(l) || isFloatOID(l))) {
				return OIDFloat8
			}
			return 0
		default:
			return 0
		}
	case *tdbsql.UnaryExpr:
		switch x.Op {
		case query.OpNot, query.OpIsNull, query.OpIsNotNull:
			return OIDBool
		case query.OpNeg:
			if inner := inferExprOID(x.Child, scope); inner != 0 {
				// Unary negation of math.MinInt64 promotes to uint64
				// (9223372036854775808), which cannot fit in signed int64.
				// Advertise OIDText so both text and binary wire encodings
				// always match the advertised type.
				if isIntOID(inner) {
					return OIDText
				}
				return inner
			}
			return 0
		case query.OpBitNot:
			if inner := inferExprOID(x.Child, scope); isIntOID(inner) {
				return OIDInt8
			}
			return 0
		default:
			return 0
		}
	case *tdbsql.InExpr, *tdbsql.BetweenExpr, *tdbsql.LikeExpr:
		return OIDBool
	case *tdbsql.JSONPathExpr:
		if x.AsText {
			return OIDText
		}
		return 0
	case *tdbsql.CaseExpr:
		var out uint32
		merge := func(branch tdbsql.Expr) bool {
			if isNullLiteralExpr(branch) {
				return true
			}
			oid := inferExprOID(branch, scope)
			if oid == 0 {
				return false
			}
			if out == 0 {
				out = oid
				return true
			}
			if out == oid {
				return true
			}
			if (isIntOID(out) && isFloatOID(oid)) || (isFloatOID(out) && isIntOID(oid)) {
				out = OIDFloat8
				return true
			}
			return false
		}
		for _, w := range x.Whens {
			if !merge(w.Result) {
				return 0
			}
		}
		if x.Else != nil {
			if !merge(x.Else) {
				return 0
			}
		}
		return out
	case *tdbsql.FuncExpr:
		switch strings.ToUpper(x.Name) {
		case "PG_INPUT_IS_VALID", "PG_TABLE_IS_VISIBLE",
			"JSONB_PATH_EXISTS", "JSONB_PATH_EXISTS_TZ", "JSONB_PATH_MATCH", "JSONB_PATH_MATCH_TZ",
			"BOOLEQ", "BOOLNE", "BOOLLT", "BOOLGT", "BOOLLE", "BOOLGE":
			return OIDBool
		case "GETDATABASEENCODING", "QUOTE_LITERAL", "QUOTE_NULLABLE", "QUOTE_IDENT",
			"JSONB_PATH_QUERY", "JSONB_PATH_QUERY_TZ",
			"JSONB_PATH_QUERY_FIRST", "JSONB_PATH_QUERY_FIRST_TZ",
			"JSONB_PATH_QUERY_ARRAY", "JSONB_PATH_QUERY_ARRAY_TZ":
			return OIDText
		case "CURRENT_SCHEMAS":
			return OIDNameArray
		case "COUNT", "LENGTH", "WIDTH_BUCKET", "REGEXP_INSTR", "NEXTVAL", "CURRVAL", "LASTVAL", "SETVAL", "GCD", "LCM":
			return OIDInt8
		case "AVG", "BM25_SCORE", "VECTOR_DISTANCE", "ROUND", "RANDOM":
			return OIDFloat8
		case "SUM", "ABS":
			if len(x.Args) > 0 {
				if inner := inferExprOID(x.Args[0], scope); inner != 0 {
					// Integer SUM and ABS(math.MinInt64) can exceed signed int64 and
					// promote to uint64/float64 (returned as ASCII decimal string by
					// TreeDB/sql). Advertise OIDText so both text and binary wire
					// encodings always match the advertised type.
					if isIntOID(inner) {
						return OIDText
					}
					return inner
				}
			}
			return 0
		case "MIN", "MAX":
			if len(x.Args) > 0 {
				if inner := inferExprOID(x.Args[0], scope); inner != 0 {
					return inner
				}
			}
			return 0
		case "LOWER", "UPPER":
			return OIDText
		}
		return 0
	case *tdbsql.CastExpr:
		switch strings.ToUpper(x.TargetType) {
		case "INT", "INTEGER", "BIGINT", "INT8", "INT64":
			return OIDInt8
		case "INT4":
			return OIDInt4
		case "FLOAT", "DOUBLE", "FLOAT8", "FLOAT64":
			return OIDFloat8
		case "BOOL", "BOOLEAN":
			return OIDBool
		case "BYTEA", "BYTES":
			return OIDBytea
		case "TEXT", "STRING", "VARCHAR", "JSONPATH":
			return OIDText
		}
		return 0
	default:
		return 0
	}
}

func isNullLiteralExpr(e tdbsql.Expr) bool {
	lit, ok := e.(*tdbsql.LiteralExpr)
	return ok && lit.Val.Kind == query.KindNull
}

func isIntOID(oid uint32) bool {
	return oid == OIDInt8 || oid == OIDInt4 || oid == OIDInt2
}

func isFloatOID(oid uint32) bool {
	return oid == OIDFloat8 || oid == OIDFloat4
}

func (c *connHandler) inferParamOIDs(ast tdbsql.Stmt) ([]uint32, error) {
	if ast == nil || c.srv.mgr == nil {
		return nil, nil
	}
	if exp, ok := ast.(*tdbsql.ExplainDMLStmt); ok {
		return c.inferParamOIDs(exp.Target)
	}
	nParams := astNumParams(ast)
	if nParams == 0 {
		return nil, nil
	}
	if nParams < 0 || nParams > math.MaxUint16 {
		return nil, &PGError{
			Code:    SQLStateProgramLimitExceeded,
			Message: fmt.Sprintf("number of parameters (%d) exceeds wire protocol maximum (%d)", nParams, math.MaxUint16),
		}
	}
	oids := make([]uint32, nParams)

	switch s := ast.(type) {
	case *tdbsql.SelectStmt:
		c.collectSelectParamOIDs(s, oids)
	case *tdbsql.DeleteStmt:
		schemaOIDs := c.lookupTableParamOIDMap(s.Table)
		scope := &selectSchemaScope{primaryTable: s.Table, primaryOIDs: schemaOIDs}
		collectExprParamOIDs(s.Where, scope, oids)
		collectReturningParamOIDs(s.Returning, scope, oids)
	case *tdbsql.UpdateStmt:
		schemaOIDs := c.lookupTableParamOIDMap(s.Table)
		scope := &selectSchemaScope{primaryTable: s.Table, primaryOIDs: schemaOIDs}
		for _, a := range s.Assignments {
			if pe, ok := a.Value.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(oids) {
				if oid, found := schemaOIDs[a.Column]; found {
					oids[pe.Index] = oid
				}
			} else {
				collectExprParamOIDs(a.Value, scope, oids)
			}
		}
		collectExprParamOIDs(s.Where, scope, oids)
		collectReturningParamOIDs(s.Returning, scope, oids)
	case *tdbsql.InsertStmt:
		if s.Select != nil {
			c.collectSelectParamOIDs(s.Select, oids)
		}
		var schemaOIDs map[string]uint32
		if s.Table != "" {
			if col, err := c.srv.mgr.OpenCollection(s.Table); err == nil {
				meta := col.Meta()
				schemaOIDs = schemaParamOIDMap(meta.Options.RowSchema)
				if schemaOIDs == nil {
					schemaOIDs = c.lookupTableParamOIDMap(s.Table)
				}
				if schemaOIDs != nil {
					cols := s.Columns
					if len(cols) == 0 {
						cols = tdbsql.DeclaredSchemaColumns(meta)
					}
					for _, row := range s.Rows {
						for ci, expr := range row {
							if ci >= len(cols) {
								break
							}
							if pe, ok := expr.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(oids) {
								if oid, found := schemaOIDs[cols[ci]]; found {
									oids[pe.Index] = oid
								}
							}
						}
					}
				}
			}
		}
		scope := &selectSchemaScope{primaryTable: s.Table, primaryOIDs: schemaOIDs}
		collectReturningParamOIDs(s.Returning, scope, oids)
	}
	return oids, nil
}

// inferParamExprOID infers the expected PostgreSQL parameter OID for an
// expression compared against or combined with a $N placeholder. Unlike
// inferExprOID (which maps integer arithmetic results to OIDText for wire
// overflow safety), parameter inference preserves numeric OIDs (OIDInt8 /
// OIDFloat8) so text-encoded parameters like "43" in `WHERE n + 1 = $1`
// decode as numbers rather than strings.
func (c *connHandler) lookupTableParamOIDMap(table string) map[string]uint32 {
	if m := schemaParamOIDMap(c.lookupRowSchema(table)); m != nil {
		return m
	}
	if layout, ok := c.lookupTypedStorageLayout(table); ok {
		m := make(map[string]uint32, len(layout.Fields))
		for _, f := range layout.Fields {
			m[f.Name] = typedFieldValueTypeToOID(string(f.ValueType))
		}
		return m
	}
	return nil
}

func collectReturningParamOIDs(items []tdbsql.SelectItem, scope *selectSchemaScope, oids []uint32) {
	for _, item := range items {
		if !item.Star && item.Expr != nil {
			collectExprParamOIDs(item.Expr, scope, oids)
		}
	}
}

func (c *connHandler) collectSelectParamOIDs(s *tdbsql.SelectStmt, oids []uint32) {
	if s == nil {
		return
	}
	for _, cte := range s.With {
		if cte != nil && cte.Query != nil {
			c.collectSelectParamOIDs(cte.Query, oids)
		}
	}
	if s.From.Subquery != nil {
		c.collectSelectParamOIDs(s.From.Subquery, oids)
	}
	if s.Join != nil && s.Join.Subquery != nil {
		c.collectSelectParamOIDs(s.Join.Subquery, oids)
	}
	for _, ej := range s.ExtraJoins {
		if ej != nil && ej.Subquery != nil {
			c.collectSelectParamOIDs(ej.Subquery, oids)
		}
	}
	scope := c.buildSelectParamSchemaScope(s)
	collectTableFuncParamOIDs := func(tf *tdbsql.TableFunc) {
		if tf == nil {
			return
		}
		for _, arg := range tf.Args {
			if strings.EqualFold(tf.Name, "GENERATE_SERIES") {
				target := arg
				if ue, ok := target.(*tdbsql.UnaryExpr); ok && ue.Op == query.OpNeg {
					target = ue.Child
				}
				if pe, ok := target.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(oids) {
					oids[pe.Index] = OIDInt8
					continue
				}
			}
			collectExprParamOIDs(arg, scope, oids)
		}
	}
	collectTableFuncParamOIDs(s.From.TableFunc)
	if s.Join != nil {
		collectTableFuncParamOIDs(s.Join.TableFunc)
	}
	for _, ej := range s.ExtraJoins {
		if ej != nil {
			collectTableFuncParamOIDs(ej.TableFunc)
		}
	}
	for _, item := range s.Select {
		if !item.Star {
			collectExprParamOIDs(item.Expr, scope, oids)
		}
	}
	collectExprParamOIDs(s.Where, scope, oids)
	for _, ge := range s.GroupBy {
		collectExprParamOIDs(ge, scope, oids)
	}
	collectExprParamOIDs(s.Having, scope, oids)
	for _, ob := range s.OrderBy {
		collectExprParamOIDs(ob.Expr, scope, oids)
	}
	if pe, ok := s.Limit.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(oids) {
		oids[pe.Index] = OIDInt8
	}
	if pe, ok := s.Offset.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(oids) {
		oids[pe.Index] = OIDInt8
	}
}

func inferParamExprOID(e tdbsql.Expr, scope *selectSchemaScope) uint32 {
	if e == nil {
		return 0
	}
	switch x := e.(type) {
	case *tdbsql.IdentExpr:
		return scope.lookupIdentOID(x)
	case *tdbsql.LiteralExpr:
		switch x.Val.Kind {
		case query.KindInt64:
			return OIDInt8
		case query.KindFloat64:
			return OIDFloat8
		case query.KindBool:
			return OIDBool
		case query.KindString:
			return OIDText
		case query.KindBytes:
			return OIDBytea
		default:
			return 0
		}
	case *tdbsql.BinaryExpr:
		switch x.Op {
		case query.OpDiv, query.OpPow:
			return OIDFloat8
		case query.OpConcat:
			return OIDText
		case query.OpBitAnd, query.OpBitOr, query.OpBitXor, query.OpBitShiftLeft, query.OpBitShiftRight:
			return OIDInt8
		case query.OpAdd, query.OpSub, query.OpMul, query.OpMod:
			l := inferParamExprOID(x.Left, scope)
			r := inferParamExprOID(x.Right, scope)
			if isFloatOID(l) || isFloatOID(r) {
				return OIDFloat8
			}
			if isIntOID(l) || isIntOID(r) {
				return OIDInt8
			}
			return 0
		case query.OpEq, query.OpNeq, query.OpLt, query.OpLte, query.OpGt, query.OpGte, query.OpIsDistinctFrom, query.OpIsNotDistinctFrom, query.OpAnd, query.OpOr,
			query.OpRegexMatch, query.OpRegexIMatch, query.OpRegexNotMatch, query.OpRegexNotIMatch, query.OpTextSearchMatch:
			return OIDBool
		default:
			return 0
		}
	case *tdbsql.UnaryExpr:
		switch x.Op {
		case query.OpNeg:
			return inferParamExprOID(x.Child, scope)
		case query.OpBitNot:
			return OIDInt8
		case query.OpNot, query.OpIsNull, query.OpIsNotNull:
			return OIDBool
		default:
			return 0
		}
	case *tdbsql.FuncExpr:
		if strings.EqualFold(x.Name, "ABS") && len(x.Args) == 1 {
			return inferParamExprOID(x.Args[0], scope)
		}
		return inferExprOID(x, scope)
	default:
		return inferExprOID(e, scope)
	}
}

// fixedBinaryOperandOID returns the parameter OID dictated directly by an
// operator regardless of its sibling operand's type (e.g. || accepts text next
// to numeric, ^ accepts float8 next to integer, regex ops require text).
func fixedBinaryOperandOID(op query.BinaryOp) uint32 {
	switch op {
	case query.OpPow:
		return OIDFloat8
	case query.OpConcat, query.OpRegexMatch, query.OpRegexIMatch, query.OpRegexNotMatch, query.OpRegexNotIMatch, query.OpTextSearchMatch:
		return OIDText
	default:
		return 0
	}
}

func defaultBinaryOperandOID(op query.BinaryOp) uint32 {
	switch op {
	case query.OpDiv:
		return OIDFloat8
	case query.OpBitAnd, query.OpBitOr, query.OpBitXor, query.OpBitShiftLeft, query.OpBitShiftRight:
		return OIDInt8
	default:
		return 0
	}
}

func collectExprParamOIDs(e tdbsql.Expr, scope *selectSchemaScope, out []uint32) {
	if e == nil {
		return
	}
	switch x := e.(type) {
	case *tdbsql.BinaryExpr:
		fixedOID := fixedBinaryOperandOID(x.Op)
		if pe, ok := x.Right.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) {
			if fixedOID != 0 {
				out[pe.Index] = fixedOID
			} else if oid := inferParamExprOID(x.Left, scope); oid != 0 {
				out[pe.Index] = oid
			} else if def := defaultBinaryOperandOID(x.Op); def != 0 {
				out[pe.Index] = def
			}
		}
		if pe, ok := x.Left.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) {
			if fixedOID != 0 {
				out[pe.Index] = fixedOID
			} else if oid := inferParamExprOID(x.Right, scope); oid != 0 {
				out[pe.Index] = oid
			} else if def := defaultBinaryOperandOID(x.Op); def != 0 {
				out[pe.Index] = def
			}
		}
		collectExprParamOIDs(x.Left, scope, out)
		collectExprParamOIDs(x.Right, scope, out)
	case *tdbsql.UnaryExpr:
		if x.Op == query.OpBitNot {
			if pe, ok := x.Child.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) {
				out[pe.Index] = OIDInt8
			}
		}
		collectExprParamOIDs(x.Child, scope, out)
	case *tdbsql.BetweenExpr:
		colOID := inferParamExprOID(x.Child, scope)
		if colOID != 0 {
			if pe, ok := x.Low.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) {
				out[pe.Index] = colOID
			}
			if pe, ok := x.High.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) {
				out[pe.Index] = colOID
			}
		}
		collectExprParamOIDs(x.Child, scope, out)
		collectExprParamOIDs(x.Low, scope, out)
		collectExprParamOIDs(x.High, scope, out)
	case *tdbsql.InExpr:
		colOID := inferParamExprOID(x.Child, scope)
		if colOID != 0 {
			for _, item := range x.List {
				if pe, ok := item.(*tdbsql.ParamExpr); ok && pe.Index >= 0 && pe.Index < len(out) {
					out[pe.Index] = colOID
				}
			}
		}
		collectExprParamOIDs(x.Child, scope, out)
		for _, item := range x.List {
			collectExprParamOIDs(item, scope, out)
		}
	case *tdbsql.FuncExpr:
		for _, arg := range x.Args {
			collectExprParamOIDs(arg, scope, out)
		}
	case *tdbsql.CastExpr:
		collectExprParamOIDs(x.Expr, scope, out)
	case *tdbsql.CaseExpr:
		collectExprParamOIDs(x.Operand, scope, out)
		for _, w := range x.Whens {
			collectExprParamOIDs(w.Cond, scope, out)
			collectExprParamOIDs(w.Result, scope, out)
		}
		collectExprParamOIDs(x.Else, scope, out)
	}
}

var errMultiStatement = &PGError{
	Code:    SQLStateFeatureNotSupported,
	Message: "multi-statement SQL batches are not supported",
}

// hasMultipleStatements reports whether s contains more than one non-empty
// SQL statement separated by top-level semicolons.
func hasMultipleStatements(s string) bool {
	_, multi, _ := splitSingleSQLStatement(s)
	return multi
}

// splitSingleSQLStatement parses at most one statement from s and stops as
// soon as a second non-empty statement begins, avoiding slice allocations on
// large multi-statement Extended Query Parse payloads.
func splitSingleSQLStatement(s string) (stmt string, hasMultiple bool, err error) {
	first, _, multi, err := splitSQLStatementsLimit(s, true)
	return first, multi, err
}

// splitSQLStatements splits a SQL payload into non-empty statements separated
// by top-level semicolons. It respects PostgreSQL and TreeDB/sql lexical
// constructs so semicolons inside single-quoted strings ('...' with ” escapes,
// and E'...' with backslash escapes), double-quoted identifiers ("..." with ""
// escapes), backtick-quoted identifiers (`...` with “ escapes), line comments
// (-- ...\n or \r), nested block comments (/* ... /* ... */ ... */), and
// dollar-quoted strings ($$...$$ and $tag$...$tag$) do not split.
//
// Leading/trailing whitespace and comments around each statement are trimmed,
// inline comments are replaced with a single space so nested block comments
// execute cleanly downstream, empty/comment-only segments are skipped, and
// unterminated quotes/comments return a PostgreSQL syntax error (42601).
// The single-statement fast path without inline comments returns (first, nil, nil)
// with zero heap allocations.
func splitSQLStatements(s string) (first string, rest []string, err error) {
	first, rest, _, err = splitSQLStatementsLimit(s, false)
	return first, rest, err
}

func splitSQLStatementsLimit(s string, stopAfterTwo bool) (first string, rest []string, hasMore bool, err error) {
	n := len(s)
	i := 0
	codeStart := -1
	codeEnd := -1
	hasInlineComment := false
	pendingComment := false

	emit := func() bool {
		if codeStart < 0 || codeEnd <= codeStart {
			codeStart = -1
			codeEnd = -1
			hasInlineComment = false
			pendingComment = false
			return false
		}
		stmt := s[codeStart:codeEnd]
		if hasInlineComment {
			stmt = stripSQLComments(stmt)
		}
		codeStart = -1
		codeEnd = -1
		hasInlineComment = false
		pendingComment = false
		if first == "" {
			first = stmt
			return false
		}
		if stopAfterTwo {
			hasMore = true
			return true
		}
		rest = append(rest, stmt)
		return false
	}

	markCode := func(start, end int) bool {
		if stopAfterTwo && first != "" {
			hasMore = true
			return true
		}
		if codeStart < 0 {
			codeStart = start
		} else if pendingComment {
			hasInlineComment = true
		}
		pendingComment = false
		codeEnd = end
		return false
	}

	for i < n {
		c := s[i]

		// Whitespace
		if isSpaceByte(c) || c == '\f' || c == '\v' {
			i++
			continue
		}

		// Line comment: -- ... \n or \r
		if c == '-' && i+1 < n && s[i+1] == '-' {
			if codeStart >= 0 {
				pendingComment = true
			}
			i += 2
			for i < n && s[i] != '\n' && s[i] != '\r' {
				i++
			}
			continue
		}

		// Nested block comment: /* ... /* ... */ ... */
		if c == '/' && i+1 < n && s[i+1] == '*' {
			if codeStart >= 0 {
				pendingComment = true
			}
			i += 2
			depth := 1
			for i < n && depth > 0 {
				if s[i] == '/' && i+1 < n && s[i+1] == '*' {
					depth++
					i += 2
				} else if s[i] == '*' && i+1 < n && s[i+1] == '/' {
					depth--
					i += 2
				} else {
					i++
				}
			}
			if depth > 0 {
				return "", nil, false, &PGError{Code: SQLStateSyntaxError, Message: "unterminated /* comment"}
			}
			continue
		}

		// Top-level statement separator
		if c == ';' {
			if emit() {
				return first, nil, true, nil
			}
			i++
			continue
		}

		// PostgreSQL escape string literal: E'...' or e'...'
		if (c == 'E' || c == 'e') && i+1 < n && s[i+1] == '\'' && (i == 0 || !isSQLIdentContinue(s[i-1])) {
			start := i
			i += 2
			closed := false
			for i < n {
				if s[i] == '\\' {
					if i+1 < n {
						i += 2
					} else {
						i++
					}
					continue
				}
				if s[i] == '\'' {
					if i+1 < n && s[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				return "", nil, false, &PGError{Code: SQLStateSyntaxError, Message: "unterminated quoted string"}
			}
			if markCode(start, i) {
				return first, nil, true, nil
			}
			continue
		}

		// Standard single-quoted string literal: '...'
		if c == '\'' {
			start := i
			i++
			closed := false
			for i < n {
				if s[i] == '\'' {
					if i+1 < n && s[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				return "", nil, false, &PGError{Code: SQLStateSyntaxError, Message: "unterminated quoted string"}
			}
			if markCode(start, i) {
				return first, nil, true, nil
			}
			continue
		}

		// Double-quoted identifier ("...") or backtick-quoted identifier (`...`)
		if c == '"' || c == '`' {
			q := c
			start := i
			i++
			closed := false
			for i < n {
				if s[i] == q {
					if i+1 < n && s[i+1] == q {
						i += 2
						continue
					}
					i++
					closed = true
					break
				}
				i++
			}
			if !closed {
				return "", nil, false, &PGError{Code: SQLStateSyntaxError, Message: "unterminated quoted identifier"}
			}
			if markCode(start, i) {
				return first, nil, true, nil
			}
			continue
		}

		// Dollar-quoted string literal: $$...$$ or $tag$...$tag$
		// Do not open a dollar quote if '$' is immediately preceded by an
		// identifier character (e.g. unquoted identifier foo$bar$baz).
		if c == '$' && (i == 0 || !isSQLIdentContinue(s[i-1])) {
			if tagEnd := matchDollarQuoteTag(s, i); tagEnd > i {
				start := i
				tag := s[i:tagEnd]
				i = tagEnd
				closeIdx := strings.Index(s[i:], tag)
				if closeIdx < 0 {
					return "", nil, false, &PGError{Code: SQLStateSyntaxError, Message: "unterminated dollar-quoted string"}
				}
				i += closeIdx + len(tag)
				if markCode(start, i) {
					return first, nil, true, nil
				}
				continue
			}
		}

		// Any other code byte
		if markCode(i, i+1) {
			return first, nil, true, nil
		}
		i++
	}

	emit()
	return first, rest, hasMore, nil
}

// stripSQLComments replaces top-level line comments (-- ...\n|\r) and nested
// block comments (/* ... /* ... */ ... */) outside quoted literals/identifiers
// with a single space so token boundaries are preserved and nested comments
// execute cleanly even when downstream lexers only support flat /* ... */.
func stripSQLComments(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	n := len(s)
	i := 0
	for i < n {
		c := s[i]
		if c == '-' && i+1 < n && s[i+1] == '-' {
			i += 2
			for i < n && s[i] != '\n' && s[i] != '\r' {
				i++
			}
			b.WriteByte(' ')
			continue
		}
		if c == '/' && i+1 < n && s[i+1] == '*' {
			i += 2
			depth := 1
			for i < n && depth > 0 {
				if s[i] == '/' && i+1 < n && s[i+1] == '*' {
					depth++
					i += 2
				} else if s[i] == '*' && i+1 < n && s[i+1] == '/' {
					depth--
					i += 2
				} else {
					i++
				}
			}
			b.WriteByte(' ')
			continue
		}
		if (c == 'E' || c == 'e') && i+1 < n && s[i+1] == '\'' && (i == 0 || !isSQLIdentContinue(s[i-1])) {
			start := i
			i += 2
			for i < n {
				if s[i] == '\\' && i+1 < n {
					i += 2
					continue
				}
				if s[i] == '\'' {
					if i+1 < n && s[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			b.WriteString(s[start:i])
			continue
		}
		if c == '\'' || c == '"' || c == '`' {
			q := c
			start := i
			i++
			for i < n {
				if s[i] == q {
					if i+1 < n && s[i+1] == q {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			b.WriteString(s[start:i])
			continue
		}
		if c == '$' && (i == 0 || !isSQLIdentContinue(s[i-1])) {
			if tagEnd := matchDollarQuoteTag(s, i); tagEnd > i {
				start := i
				tag := s[i:tagEnd]
				i = tagEnd
				if closeIdx := strings.Index(s[i:], tag); closeIdx >= 0 {
					i += closeIdx + len(tag)
				} else {
					i = n
				}
				b.WriteString(s[start:i])
				continue
			}
		}
		b.WriteByte(c)
		i++
	}
	return strings.TrimSpace(b.String())
}

func parseSetSessionCmd(s string) (key, val string, isLocal, ok bool) {
	i := 0
	n := len(s)
	skipSpace := func() {
		for i < n && (isSpaceByte(s[i]) || s[i] == '\f' || s[i] == '\v') {
			i++
		}
	}
	readWord := func() string {
		skipSpace()
		start := i
		if i < n && (s[i] == '"' || s[i] == '`') {
			q := s[i]
			i++
			for i < n {
				if s[i] == q {
					if i+1 < n && s[i+1] == q {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			return s[start:i]
		}
		for i < n && !isSpaceByte(s[i]) && s[i] != '\f' && s[i] != '\v' && s[i] != '=' {
			i++
		}
		return s[start:i]
	}

	kw := readWord()
	if !strings.EqualFold(kw, "SET") {
		return "", "", false, false
	}
	w := readWord()
	if w == "" {
		return "", "", false, false
	}
	if w[0] != '"' && w[0] != '`' && (strings.EqualFold(w, "SESSION") || strings.EqualFold(w, "LOCAL")) {
		isLocal = strings.EqualFold(w, "LOCAL")
		w = readWord()
		if w == "" {
			return "", "", false, false
		}
	}
	key = strings.ToLower(unquoteToken(w))
	skipSpace()
	if i >= n {
		return "", "", false, false
	}
	if s[i] == '=' {
		i++
	} else {
		op := readWord()
		if !strings.EqualFold(op, "TO") {
			return "", "", false, false
		}
	}
	skipSpace()
	rawVal := strings.TrimSpace(s[i:])
	if rawVal == "" {
		return "", "", false, false
	}
	if len(rawVal) >= 2 && rawVal[0] == '\'' && rawVal[len(rawVal)-1] == '\'' {
		val = strings.ReplaceAll(rawVal[1:len(rawVal)-1], "''", "'")
	} else if len(rawVal) >= 2 && rawVal[0] == '"' && rawVal[len(rawVal)-1] == '"' {
		val = strings.ReplaceAll(rawVal[1:len(rawVal)-1], `""`, `"`)
	} else {
		val = rawVal
	}
	return key, val, isLocal, true
}

func isSQLIdentStart(b byte) bool {
	return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z') || b == '_' || b >= 0x80
}

func isSQLIdentContinue(b byte) bool {
	return isSQLIdentStart(b) || (b >= '0' && b <= '9') || b == '$'
}

// matchDollarQuoteTag checks whether s[pos:] begins with a valid PostgreSQL
// dollar-quote delimiter ($$ or $tag$ where tag starts with a letter,
// underscore, or non-ASCII byte and continues with letters, digits,
// underscores, or non-ASCII bytes). If valid, it returns the byte index
// immediately after the closing '$' of the opening tag; otherwise 0.
func matchDollarQuoteTag(s string, pos int) int {
	n := len(s)
	if pos >= n || s[pos] != '$' {
		return 0
	}
	j := pos + 1
	if j >= n {
		return 0
	}
	if s[j] == '$' {
		return j + 1
	}
	if !isSQLIdentStart(s[j]) {
		return 0
	}
	j++
	for j < n && s[j] != '$' {
		if !isSQLIdentStart(s[j]) && !(s[j] >= '0' && s[j] <= '9') {
			return 0
		}
		j++
	}
	if j < n && s[j] == '$' {
		return j + 1
	}
	return 0
}

func firstKeywordUpper(s string) string {
	lex := tdbsql.NewLexer(s)
	tok := lex.Next()
	if tok.Kind == tdbsql.TokEOF || tok.Kind == tdbsql.TokError {
		return ""
	}
	return strings.ToUpper(tok.Raw)
}

func isSpaceByte(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r'
}

func normalizeNoSpaceLower(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if !isSpaceByte(s[i]) {
			c := s[i]
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			b.WriteByte(c)
		}
	}
	return b.String()
}
