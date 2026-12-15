package nativewire

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/documentservice"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"github.com/snissn/gomap/TreeDB/internal/raftcluster"
	public "github.com/snissn/gomap/TreeDB/vectorpartition"
)

var debugLogger *log.Logger
var slowRequestThreshold time.Duration

func init() {
	if raw := os.Getenv("TREEDB_NATIVE_SLOW_REQUEST"); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil {
			slowRequestThreshold = d
		}
	}
	path := os.Getenv("TREEDB_NATIVE_DEBUG_LOG")
	if path == "" {
		return
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "DEBUG: Failed to open log file: %v\n", err)
	} else {
		debugLogger = log.New(f, "DEBUG: ", log.LstdFlags)
	}
}

func debugLoggingEnabled() bool {
	return debugLogger != nil
}

func logDebug(format string, v ...interface{}) {
	if debugLoggingEnabled() {
		debugLogger.Printf(format, v...)
	}
}

func logSlowRequest(command string, requestID uint64, dispatch, total time.Duration, err error) {
	if slowRequestThreshold <= 0 || total < slowRequestThreshold {
		return
	}
	log.Printf("nativewire slow request command=%s request_id=%d dispatch=%s total=%s err=%v", command, requestID, dispatch, total, err)
}

const (
	defaultMaxInFlight                   = 1024
	defaultMaxConnections                = 1024
	defaultMaxCollectionHandles          = 1024
	defaultMaxCachedCollections          = 1024
	defaultMaxOpenCursors                = 1024
	defaultMaxCursorRetainedBytes        = 64 << 20
	defaultMaxScanDocuments              = 10000
	defaultCursorBatchSize               = 101
	defaultCursorIdleTimeout             = 10 * time.Minute
	defaultMaxMetadataIdempotencyEntries = 1024
	defaultInsertBatchCombineMaxBatch    = 256
	defaultInsertBatchCombineDrainYields = 2
)

// ServerOptions configures a native-wire server.
type ServerOptions struct {
	PeerTransport                   *PeerTransportV1
	Limits                          iwire.Limits
	MaxFrameSize                    uint64
	MaxInFlight                     int
	MaxConnections                  int
	MaxCollectionHandles            int
	MaxCachedCollections            int
	MaxOpenCursors                  int
	MaxCursorRetainedBytes          int
	MaxScanDocuments                int
	DefaultCursorBatchSize          int
	CursorIdleTimeout               time.Duration
	DefaultAckPolicy                iwire.AckPolicy
	MaxMetadataIdempotencyEntries   int
	InsertBatchCombineMaxBatch      int
	InsertBatchCombineDrainYields   int
	Collections                     *collections.CollectionManager
	Backend                         *backenddb.DB
	ClusterSubmitter                ClusterSubmitter
	ClusterReadCoordinator          ClusterReadCoordinator
	VectorPartitionOperations       *public.OperationsV1
	VectorPartitionNodeConfigSHA256 string
	ConnectionIdleTimeout           time.Duration
	DocumentService                 *documentservice.Service
}

// Server serves native-wire control and command frames for TreeDB.
type Server struct {
	peerTransport                   *PeerTransportV1
	limits                          iwire.Limits
	maxInFlight                     int
	maxConnections                  int
	maxCollectionHandles            int
	maxCachedCollections            int
	maxOpenCursors                  int
	maxCursorRetainedBytes          int
	maxScanDocuments                int
	defaultCursorBatchSize          int
	cursorIdleTimeout               time.Duration
	defaultAckPolicy                iwire.AckPolicy
	maxMetadataIdempotencyEntries   int
	insertBatchCombineMaxBatch      int
	insertBatchCombineDrainYields   int
	registry                        *iwire.Registry
	collections                     *collections.CollectionManager
	backend                         *backenddb.DB
	clusterSubmitter                ClusterSubmitter
	clusterReadCoordinator          ClusterReadCoordinator
	vectorPartitionOperations       *public.OperationsV1
	vectorPartitionNodeConfigSHA256 string
	vectorPartitionDraining         func() bool
	connectionIdleTimeout           time.Duration
	documentService                 *documentservice.Service
	catalogVersion                  atomic.Uint64
	dropEpoch                       atomic.Uint64
	dropMu                          sync.RWMutex
	droppedEpochs                   map[string]uint64
	droppedEpochFloor               uint64
	retryCache                      nativeRetryWriteCache
	insertBatchCombiner             nativewireInsertBatchCombiner

	closed              atomic.Bool
	connMu              sync.Mutex
	connWG              sync.WaitGroup
	conns               map[net.Conn]context.CancelFunc
	listeners           map[net.Listener]struct{}
	locals              map[*localEndpoint]struct{}
	metadataMu          sync.RWMutex
	metadataIdempotency map[string]metadataIdempotencyEntry
	metadataIdemOrder   []string

	inFlight    atomic.Int64
	nextConn    atomic.Int64
	nextCursor  atomic.Uint64
	cursorCount atomic.Int64
	reapMu      sync.Mutex
	nextReap    time.Time
	cursorMu    sync.Mutex
	cursors     map[uint64]*serverCursor
	counters    counters

	cursorReaperOnce     sync.Once
	cursorReaperStopOnce sync.Once
	cursorReaperDone     chan struct{}
}

type serverCursor struct {
	owner      uint64
	collection string
	records    []collections.DocumentRecord
	pos        int
	lastUsed   time.Time
	bytes      int
	truncated  bool
	readMeta   ReadMetadata
}

type connState struct {
	id              uint64
	ctx             context.Context
	cancel          context.CancelFunc
	hello           bool
	compression     CompressionCodec
	syncedDropEpoch uint64
	mu              sync.Mutex
	nextHandle      uint64
	handles         map[CollectionHandle]string
	handleCols      map[CollectionHandle]*collections.Collection
	handleEpochs    map[CollectionHandle]uint64
	collections     map[string]*collections.Collection

	reader            *bufio.Reader
	headerBuf         [iwire.FrameHeaderLenV1]byte
	readBody          []byte
	allowOwnedBody    bool
	bodyConsumed      bool
	writeBody         []byte
	responseBody      []byte
	compressScratch   []byte
	decompressScratch []byte
	sections          []iwire.Section
	commandScratch    iwire.CommandScratch
	idsScratch        [][]byte
	docsScratch       [][]byte
	getManyLengths    []int
	getManyPresence   []byte
	getManyPayload    []byte
	updateNames       [][]byte
	updateValues      [][]byte
	updateFields      []collections.BSONSetField
	vectorQuery       []float32
	vectorPinned      *public.PinnedSearchSnapshotV1
	txnWatch          *connTxnWatchState
	denseFilter       documentservice.Filter
	denseFilters      []documentservice.Filter
	denseMeta         []byte
	denseRoute        []byte
	denseResults      []documentservice.RawDenseVectorResult
}

func (s *connState) cancelConn() {
	if s != nil && s.cancel != nil {
		s.cancel()
	}
}

func (s *connState) closeVectorPinned() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closeVectorPinnedLocked()
}

func (s *connState) closeVectorPinnedLocked() error {
	if s == nil || s.vectorPinned == nil {
		return nil
	}
	err := s.vectorPinned.Close()
	s.vectorPinned = nil
	return err
}

func (s *connState) addCollectionHandle(name string, collection *collections.Collection, handleLimit, cacheLimit int) (CollectionHandle, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.handles == nil {
		s.handles = make(map[CollectionHandle]string)
	}
	if handleLimit > 0 && len(s.handles) >= handleLimit {
		return 0, protocolError(iwire.ErrResourceExhausted, "collection handle limit %d reached", handleLimit)
	}
	s.nextHandle++
	if s.nextHandle == 0 {
		return 0, protocolError(iwire.ErrResourceExhausted, "collection handle space exhausted")
	}
	handle := CollectionHandle(s.nextHandle)
	s.handles[handle] = name
	if s.handleEpochs == nil {
		s.handleEpochs = make(map[CollectionHandle]uint64)
	}
	s.handleEpochs[handle] = s.syncedDropEpoch
	if collection != nil {
		if s.handleCols == nil {
			s.handleCols = make(map[CollectionHandle]*collections.Collection)
		}
		s.handleCols[handle] = collection
		if s.collections == nil {
			s.collections = make(map[string]*collections.Collection)
		}
		if cacheLimit <= 0 || len(s.collections) < cacheLimit {
			s.collections[name] = collection
		}
	}
	return handle, nil
}

func (s *connState) collectionForHandle(handle CollectionHandle) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	name, ok := s.handles[handle]
	return name, ok
}

func (s *connState) collectionForHandleRef(handle CollectionHandle) (string, *collections.Collection, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	name, ok := s.handles[handle]
	if !ok {
		return "", nil, false
	}
	var collection *collections.Collection
	if s.handleCols != nil {
		collection = s.handleCols[handle]
	}
	if collection == nil && s.collections != nil {
		collection = s.collections[name]
	}
	return name, collection, true
}

func (s *connState) closeCollectionHandle(handle CollectionHandle) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.handles[handle]; !ok {
		return false
	}
	delete(s.handles, handle)
	delete(s.handleCols, handle)
	delete(s.handleEpochs, handle)
	return true
}

func (s *connState) cachedCollection(name string) (*collections.Collection, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	collection, ok := s.collections[name]
	return collection, ok
}

func (s *connState) cacheCollection(name string, collection *collections.Collection, limit int) {
	if collection == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.collections == nil {
		s.collections = make(map[string]*collections.Collection)
	}
	if limit > 0 && len(s.collections) >= limit {
		if _, ok := s.collections[name]; !ok {
			return
		}
	}
	s.collections[name] = collection
}

func (s *connState) responseScratch() []byte {
	if s == nil {
		return nil
	}
	const hdrLen = int(iwire.FrameHeaderLenV1)
	if cap(s.responseBody) < hdrLen {
		s.responseBody = make([]byte, hdrLen, 512)
	} else {
		s.responseBody = s.responseBody[:hdrLen]
	}
	return s.responseBody[hdrLen:hdrLen:cap(s.responseBody)]
}

func (s *connState) evictCollections(names ...string) {
	if s == nil || len(names) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, name := range names {
		delete(s.collections, name)
		for h, hName := range s.handles {
			if hName == name {
				delete(s.handles, h)
				delete(s.handleCols, h)
				delete(s.handleEpochs, h)
			}
		}
	}
}

func (s *connState) syncDropEpoch(srv *Server) {
	if s == nil || srv == nil {
		return
	}
	epoch := srv.dropEpoch.Load()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.syncedDropEpoch == epoch {
		return
	}
	clear(s.collections)
	clear(s.handleCols)
	for h, hName := range s.handles {
		if droppedAt, floor, ok := srv.droppedEpochFor(hName); (ok && droppedAt > s.handleEpochs[h]) || floor > s.handleEpochs[h] {
			delete(s.handles, h)
			delete(s.handleEpochs, h)
			continue
		}
		if srv.collections != nil {
			if _, err := srv.collections.OpenCollection(hName); err != nil {
				delete(s.handles, h)
				delete(s.handleEpochs, h)
			}
		}
	}
	s.syncedDropEpoch = epoch
}

// NewServer creates a native-wire server with defaulted limits and policies.
func NewServer(opts ServerOptions) *Server {
	limits := opts.Limits
	if opts.MaxFrameSize != 0 {
		limits.MaxFrameSize = opts.MaxFrameSize
	}
	defaultLimits := iwire.DefaultLimits()
	if limits.MaxFrameSize == 0 {
		limits.MaxFrameSize = defaultLimits.MaxFrameSize
		if opts.PeerTransport != nil {
			limits.MaxFrameSize = peerNativeDefaultFrameV1
		}
	}
	if limits.MaxHeaderLen == 0 {
		limits.MaxHeaderLen = defaultLimits.MaxHeaderLen
	}
	if limits.MaxSections == 0 {
		limits.MaxSections = defaultLimits.MaxSections
	}
	if limits.MaxSectionLen == 0 {
		limits.MaxSectionLen = defaultLimits.MaxSectionLen
	}
	if limits.MaxByteVectorItems == 0 {
		limits.MaxByteVectorItems = defaultLimits.MaxByteVectorItems
	}
	if limits.MaxByteVectorBytes == 0 {
		limits.MaxByteVectorBytes = defaultLimits.MaxByteVectorBytes
	}
	if opts.PeerTransport != nil {
		limits.MaxByteVectorBytes = min(limits.MaxByteVectorBytes, limits.MaxFrameSize)
		limits.MaxSectionLen = min(limits.MaxSectionLen, limits.MaxFrameSize)
		limits.MaxByteVectorItems = min(limits.MaxByteVectorItems, int(max(1, min(uint64(defaultLimits.MaxByteVectorItems), limits.MaxFrameSize/32))))
	}
	maxInFlight := opts.MaxInFlight
	if maxInFlight <= 0 {
		maxInFlight = defaultMaxInFlight
	}
	maxConnections := opts.MaxConnections
	if maxConnections <= 0 {
		maxConnections = defaultMaxConnections
	}
	maxCollectionHandles := opts.MaxCollectionHandles
	if maxCollectionHandles == 0 {
		maxCollectionHandles = defaultMaxCollectionHandles
	}
	maxCachedCollections := opts.MaxCachedCollections
	if maxCachedCollections <= 0 {
		maxCachedCollections = defaultMaxCachedCollections
	}
	maxOpenCursors := opts.MaxOpenCursors
	if maxOpenCursors <= 0 {
		maxOpenCursors = defaultMaxOpenCursors
	}
	maxCursorRetainedBytes := opts.MaxCursorRetainedBytes
	if maxCursorRetainedBytes <= 0 {
		maxCursorRetainedBytes = defaultMaxCursorRetainedBytes
	}
	maxScanDocuments := opts.MaxScanDocuments
	if maxScanDocuments <= 0 {
		maxScanDocuments = defaultMaxScanDocuments
	}
	cursorBatchSize := opts.DefaultCursorBatchSize
	if cursorBatchSize <= 0 {
		cursorBatchSize = defaultCursorBatchSize
	}
	cursorIdleTimeout := opts.CursorIdleTimeout
	if cursorIdleTimeout == 0 {
		cursorIdleTimeout = defaultCursorIdleTimeout
	}
	if cursorIdleTimeout < 0 {
		cursorIdleTimeout = 0
	}
	defaultAck := opts.DefaultAckPolicy
	if defaultAck == 0 {
		defaultAck = iwire.AckVisible
	}
	maxMetadataIdempotencyEntries := opts.MaxMetadataIdempotencyEntries
	if maxMetadataIdempotencyEntries == 0 {
		maxMetadataIdempotencyEntries = defaultMaxMetadataIdempotencyEntries
	}
	insertBatchCombineMaxBatch := opts.InsertBatchCombineMaxBatch
	if insertBatchCombineMaxBatch <= 0 {
		insertBatchCombineMaxBatch = defaultInsertBatchCombineMaxBatch
	}
	insertBatchCombineDrainYields := opts.InsertBatchCombineDrainYields
	if insertBatchCombineDrainYields <= 0 {
		insertBatchCombineDrainYields = defaultInsertBatchCombineDrainYields
	}
	server := &Server{
		peerTransport:                   opts.PeerTransport,
		limits:                          limits,
		maxInFlight:                     maxInFlight,
		maxConnections:                  maxConnections,
		maxCollectionHandles:            maxCollectionHandles,
		maxCachedCollections:            maxCachedCollections,
		maxOpenCursors:                  maxOpenCursors,
		maxCursorRetainedBytes:          maxCursorRetainedBytes,
		maxScanDocuments:                maxScanDocuments,
		defaultCursorBatchSize:          cursorBatchSize,
		cursorIdleTimeout:               cursorIdleTimeout,
		defaultAckPolicy:                defaultAck,
		maxMetadataIdempotencyEntries:   maxMetadataIdempotencyEntries,
		insertBatchCombineMaxBatch:      insertBatchCombineMaxBatch,
		insertBatchCombineDrainYields:   insertBatchCombineDrainYields,
		registry:                        iwire.MustV1Registry(),
		collections:                     opts.Collections,
		backend:                         opts.Backend,
		clusterSubmitter:                opts.ClusterSubmitter,
		clusterReadCoordinator:          opts.ClusterReadCoordinator,
		vectorPartitionOperations:       opts.VectorPartitionOperations,
		vectorPartitionNodeConfigSHA256: opts.VectorPartitionNodeConfigSHA256,
		connectionIdleTimeout:           max(opts.ConnectionIdleTimeout, 0),
		documentService:                 opts.DocumentService,
		cursorReaperDone:                make(chan struct{}),
	}
	server.catalogVersion.Store(initialCatalogVersion(opts.Backend))
	return server
}

// Close closes all active server connections and rejects new ones.
func (s *Server) Close() error {
	if s == nil {
		return nil
	}
	s.closed.Store(true)
	s.stopCursorReaper()
	s.connMu.Lock()
	conns := make([]net.Conn, 0, len(s.conns))
	cancels := make([]context.CancelFunc, 0, len(s.conns))
	for conn, cancel := range s.conns {
		conns = append(conns, conn)
		if cancel != nil {
			cancels = append(cancels, cancel)
		}
	}
	listeners := make([]net.Listener, 0, len(s.listeners))
	for ln := range s.listeners {
		listeners = append(listeners, ln)
	}
	locals := make([]*localEndpoint, 0, len(s.locals))
	for local := range s.locals {
		locals = append(locals, local)
	}
	s.conns = nil
	s.listeners = nil
	s.locals = nil
	s.connMu.Unlock()
	for _, cancel := range cancels {
		cancel()
	}
	for _, ln := range listeners {
		_ = ln.Close()
	}
	for _, conn := range conns {
		_ = conn.Close()
	}
	for _, local := range locals {
		_ = local.close()
	}
	s.connWG.Wait()
	return nil
}

// ServeConn serves native-wire frames on conn until shutdown, goaway, or error.
func (s *Server) ServeConn(ctx context.Context, conn net.Conn) error {
	logDebug("New connection")
	if s == nil || conn == nil {
		return ErrServerClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if s.peerTransport != nil {
		var err error
		conn, err = s.peerTransport.admission.accept(conn, "native")
		if err != nil {
			return err
		}
	}
	if !s.registerConn(conn) {
		_ = conn.Close()
		return ErrServerClosed
	}
	return s.serveRegisteredConn(ctx, conn)
}

func (s *Server) serveRegisteredConn(ctx context.Context, conn net.Conn) error {
	logDebug("serveRegisteredConn")
	defer s.unregisterConn(conn)
	defer conn.Close()
	connCtx, connCancel := context.WithCancel(ctx)
	defer connCancel()
	if !s.setConnCancel(conn, connCancel) {
		return ErrServerClosed
	}
	if s.peerTransport != nil {
		var err error
		conn, err = s.peerTransport.accept(connCtx, conn, "")
		if err != nil {
			return err
		}
	}

	state := &connState{
		id:     uint64(s.nextConn.Add(1)),
		ctx:    connCtx,
		cancel: connCancel,
		reader: bufio.NewReaderSize(conn, 32<<10),
	}
	defer s.killCursorsForOwner(state.id)
	defer state.closeVectorPinned()
	defer state.closeTxnAndWatchState()
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-connCtx.Done():
			_ = conn.Close()
		case <-done:
		}
	}()
	s.startCursorReaper()

	for {
		if s.closed.Load() {
			return ErrServerClosed
		}
		if s.connectionIdleTimeout > 0 {
			if err := conn.SetReadDeadline(time.Now().Add(s.connectionIdleTimeout)); err != nil {
				return err
			}
		}
		var work peerWorkLeaseV1
		var admit func(uint64) error
		if s.peerTransport != nil {
			admit = func(uint64) error {
				if s.limits.MaxFrameSize > 64<<20 {
					return raftcluster.ErrAdmissionUnavailable
				}
				var err error
				work, err = s.peerTransport.admission.request(connCtx, "native", int64(s.limits.MaxFrameSize)*4, peerRequestIngressV1)
				return err
			}
		}
		header, body, err := readFrameIntoAdmissionWithHeaderV1(state.reader, s.limits, state.readBody, &state.headerBuf, admit)
		if err != nil {
			work.release()
			if errors.Is(err, raftcluster.ErrAdmissionUnavailable) {
				_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
				_ = s.writeError(conn, header, protocolError(iwire.ErrResourceExhausted, "node request/byte admission unavailable"))
				return err
			}
			if errors.Is(err, io.EOF) {
				return nil
			}
			if ctx.Err() != nil && (errors.Is(err, net.ErrClosed) || errors.Is(err, io.ErrClosedPipe)) {
				return ctx.Err()
			}
			if _, ok := iwire.ErrorCodeOf(err); ok {
				s.counters.inc("malformed_frames_total")
			} else {
				s.counters.inc("transport_errors_total")
			}
			return err
		}
		requestCtx := connCtx
		if work.ctx != nil {
			requestCtx = work.ctx
		}
		state.allowOwnedBody = true
		state.bodyConsumed = false
		err = s.handleFrame(requestCtx, conn, state, header, body)
		state.allowOwnedBody = false
		work.release()
		if err != nil {
			if state.bodyConsumed {
				state.readBody = nil
			}
			if errors.Is(err, errGoaway) {
				return nil
			}
			if ctx.Err() != nil && (errors.Is(err, net.ErrClosed) || errors.Is(err, io.ErrClosedPipe)) {
				return ctx.Err()
			}
			return err
		}
		if s.peerTransport != nil {
			state.readBody = nil
			state.writeBody = retainSmallPayloadScratch(state.writeBody)
			state.responseBody = retainSmallPayloadScratch(state.responseBody)
		} else if state.bodyConsumed {
			state.readBody = nil
		} else if body != nil {
			state.readBody = body[:0]
		}
	}
}

var errGoaway = errors.New("nativewire: goaway")

func (s *Server) registerConn(conn net.Conn) bool {
	if s == nil || conn == nil || s.closed.Load() {
		return false
	}
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.closed.Load() {
		return false
	}
	active := len(s.conns) + len(s.locals)
	if s.maxConnections > 0 && active >= s.maxConnections {
		s.counters.inc("connections.rejected_total")
		return false
	}
	if s.conns == nil {
		s.conns = make(map[net.Conn]context.CancelFunc)
	}
	s.conns[conn] = nil
	s.connWG.Add(1)
	s.counters.inc("connections.opened_total")
	return true
}

func (s *Server) setConnCancel(conn net.Conn, cancel context.CancelFunc) bool {
	if s == nil || conn == nil || s.closed.Load() {
		if cancel != nil {
			cancel()
		}
		return false
	}
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.closed.Load() || s.conns == nil {
		if cancel != nil {
			cancel()
		}
		return false
	}
	if _, ok := s.conns[conn]; !ok {
		if cancel != nil {
			cancel()
		}
		return false
	}
	s.conns[conn] = cancel
	return true
}

func (s *Server) unregisterConn(conn net.Conn) {
	if s == nil || conn == nil {
		return
	}
	s.connMu.Lock()
	delete(s.conns, conn)
	if len(s.conns) == 0 && len(s.locals) == 0 {
		s.reclaimDroppedEpochsLocked()
	}
	s.connMu.Unlock()
	s.connWG.Done()
	s.counters.inc("connections.closed_total")
}

func (s *Server) registerListener(ln net.Listener) bool {
	if s == nil || ln == nil || s.closed.Load() {
		return false
	}
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.closed.Load() {
		return false
	}
	if s.listeners == nil {
		s.listeners = make(map[net.Listener]struct{})
	}
	s.listeners[ln] = struct{}{}
	return true
}

func (s *Server) unregisterListener(ln net.Listener) {
	if s == nil || ln == nil {
		return
	}
	s.connMu.Lock()
	delete(s.listeners, ln)
	s.connMu.Unlock()
}

func (s *Server) registerLocalEndpoint(endpoint *localEndpoint) bool {
	if s == nil || endpoint == nil || s.closed.Load() {
		return false
	}
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if s.closed.Load() {
		return false
	}
	active := len(s.conns) + len(s.locals)
	if s.maxConnections > 0 && active >= s.maxConnections {
		s.counters.inc("connections.rejected_total")
		return false
	}
	if s.locals == nil {
		s.locals = make(map[*localEndpoint]struct{})
	}
	s.locals[endpoint] = struct{}{}
	s.counters.inc("connections.opened_total")
	return true
}

func (s *Server) unregisterLocalEndpoint(endpoint *localEndpoint) {
	if s == nil || endpoint == nil {
		return
	}
	s.connMu.Lock()
	delete(s.locals, endpoint)
	if len(s.conns) == 0 && len(s.locals) == 0 {
		s.reclaimDroppedEpochsLocked()
	}
	s.connMu.Unlock()
	s.counters.inc("connections.closed_total")
}

func (s *Server) handleFrame(ctx context.Context, w io.Writer, state *connState, header iwire.Header, body []byte) error {
	s.counters.incFramesIn()
	s.counters.addBytesIn(uint64(iwire.FrameHeaderLenV1) + uint64(len(body)))
	if err := iwire.ValidateHeaderVersion(header, iwire.Version{Major: iwire.ProtocolMajorV1, Minor: iwire.ProtocolMinorV1}); err != nil {
		if writeErr := s.writeError(w, header, err); writeErr != nil {
			return writeErr
		}
		return errGoaway
	}
	switch header.Type {
	case iwire.FrameHello:
		if header.Flags&iwire.FrameFlagCompressed != 0 {
			return s.writeError(w, header, protocolError(iwire.ErrUnsupportedFeature, "hello frame cannot be compressed"))
		}
		if err := s.validateHelloBody(body, state); err != nil {
			return s.writeError(w, header, err)
		}
		return s.writeHelloOK(w, header, state)
	case iwire.FramePing:
		return s.writeSimpleFrameBuffered(w, state, iwire.Header{Type: iwire.FramePong, StreamID: header.StreamID, RequestID: header.RequestID}, nil)
	case iwire.FrameGoaway:
		body, err := appendGoawayBody(nil, header.RequestID)
		if err != nil {
			return err
		}
		if err := s.writeSimpleFrame(w, iwire.Header{Type: iwire.FrameGoaway, StreamID: header.StreamID, RequestID: header.RequestID}, body); err != nil {
			return err
		}
		return errGoaway
	case iwire.FrameCancel:
		s.counters.incRequestsCanceled()
		return nil
	case iwire.FrameRequest:
		if state != nil && !state.hello {
			return s.writeError(w, header, protocolError(iwire.ErrInvalidCommand, "hello required before request"))
		}
		if header.Flags&iwire.FrameFlagCompressed != 0 {
			if state == nil || state.compression == CompressionNone {
				return s.writeError(w, header, protocolError(iwire.ErrUnsupportedFeature, "compressed frame received without negotiated compression"))
			}
			var decErr error
			body, decErr = decompressFrameBody(body, s.limits, state.decompressScratch)
			if decErr != nil {
				return s.writeError(w, header, decErr)
			}
			state.decompressScratch = body[:0]
		}
		return s.handleRequest(ctx, w, state, header, body)
	default:
		return s.writeError(w, header, protocolError(iwire.ErrInvalidCommand, "unexpected frame type %d", header.Type))
	}
}

func (s *Server) handleRequest(ctx context.Context, w io.Writer, state *connState, header iwire.Header, body []byte) error {
	if debugLoggingEnabled() {
		logDebug("handleRequest: bodyLen=%d", len(body))
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return s.writeError(w, header, ctx.Err())
	}
	s.reapExpiredCursors()
	if s.inFlight.Add(1) > int64(s.maxInFlight) {
		s.inFlight.Add(-1)
		return s.writeError(w, header, protocolError(iwire.ErrResourceExhausted, "too many in-flight requests"))
	}
	defer s.inFlight.Add(-1)

	s.counters.incRequestsStarted()
	start := time.Now()
	dispatchStart := start
	var dispatchDone time.Time
	commandName := "decode"
	var requestErr error
	defer func() {
		end := time.Now()
		if dispatchDone.IsZero() {
			dispatchDone = end
		}
		logSlowRequest(commandName, header.RequestID, dispatchDone.Sub(dispatchStart), end.Sub(start), requestErr)
	}()
	var sections []iwire.Section
	var err error
	if state != nil {
		sections, err = iwire.DecodeSectionsInto(state.sections, body, s.limits)
		state.sections = sections
	} else {
		sections, err = iwire.DecodeSections(body, s.limits)
	}
	if err != nil {
		s.counters.incRequestsFailed()
		if writeErr := s.writeError(w, header, err); writeErr != nil {
			return writeErr
		}
		if isMalformedProtocolError(err) {
			return errGoaway
		}
		return nil
	}
	if s.clusterSubmitter == nil {
		if req, ok, err := s.decodeInsertBatchFastRequest(state, sections); ok {
			commandName = "insert_batch_fast"
			s.counters.incCommandRequest(iwire.CommandInsertBatch, "insert_batch")
			if err != nil {
				s.counters.addDispatchNanos(uint64(time.Since(start).Nanoseconds()))
				s.counters.incRequestsFailed()
				s.counters.incCommandError(iwire.CommandInsertBatch, "insert_batch")
				return s.writeError(w, header, err)
			}
			allowOwned := state != nil && state.allowOwnedBody && s.peerTransport == nil && header.Flags&iwire.FrameFlagCompressed == 0
			var ownedCap uint64
			if allowOwned {
				ownedCap = uint64(cap(body))
			}
			var bodyConsumed bool
			responseBody, err := s.handleInsertBatchFastBodyOwned(req, state.responseScratch(), allowOwned, ownedCap, &bodyConsumed)
			if bodyConsumed {
				state.bodyConsumed = true
			}
			dispatchDone = time.Now()
			s.counters.addDispatchNanos(uint64(dispatchDone.Sub(start).Nanoseconds()))
			if err != nil {
				requestErr = err
				s.counters.incRequestsFailed()
				s.counters.incCommandError(iwire.CommandInsertBatch, "insert_batch")
				return s.writeError(w, header, err)
			}
			s.counters.incRequestsCompleted()
			requestErr = s.writeSimpleFrameBuffered(w, state, iwire.Header{Type: iwire.FrameResponse, StreamID: header.StreamID, RequestID: header.RequestID}, responseBody)
			return requestErr
		} else if err != nil {
			s.counters.incRequestsFailed()
			return s.writeError(w, header, err)
		}
	}
	var cmd iwire.ValidatedCommand
	if state != nil {
		cmd, err = s.registry.ValidateRequestSectionsInto(sections, &state.commandScratch)
	} else {
		cmd, err = s.registry.ValidateRequestSections(sections)
	}
	if err != nil {
		s.counters.incRequestsFailed()
		return s.writeError(w, header, err)
	}
	commandName = cmd.Schema.Name
	s.counters.incCommandRequest(cmd.Header.ID, cmd.Schema.Name)
	var responseSections []iwire.Section
	var responseBody []byte
	responseBodySet := false
	var (
		retryKey      RetryWriteKey
		hasRetryKey   bool
		retryRes      *retryReservation
		retryReplayed bool
	)
	if s.clusterSubmitter == nil && cmd.Schema.Kind == iwire.CommandKindMutation {
		retryKey, hasRetryKey, err = retryWriteKeySectionFromSections(cmd.Known)
		if err == nil && hasRetryKey {
			var (
				outcome     retryReserveOutcome
				cached      []byte
				achievedAck iwire.AckPolicy
				resErr      error
			)
			outcome, cached, achievedAck, retryRes, resErr = s.retryCache.Reserve(retryKey, cmd.Header.ID, cmd.Header.Flags, state.responseScratch())
			if resErr != nil {
				err = resErr
			} else if outcome == retryOutcomeReplay {
				ack, ackErr := s.admitMutationAckPolicy(cmd.Known)
				if ackErr != nil {
					err = ackErr
				} else if ack > achievedAck {
					if _, barrierErr := s.satisfyMutationAckPolicy(cmd.Known, nil); barrierErr != nil {
						err = barrierErr
					} else {
						s.retryCache.MarkAckLevel(retryKey, ack)
					}
				}
				if err == nil {
					responseBody = cached
					responseBodySet = true
					retryReplayed = true
				}
			}
		}
	}
	if err != nil || retryReplayed {
		// Handled by retry cache (either error or 0-alloc cached replay).
	} else if _, scoped, scopeErr := singletonSection(cmd.Known, iwire.SectionColocatedVectorMutationScopeV1); scopeErr != nil || scoped {
		err = protocolError(iwire.ErrUnsupportedFeature, "colocated scope requires the dedicated authenticated producer")
	} else if cmd.Header.ID == iwire.CommandSplitVectorInsertV1 {
		err = protocolError(iwire.ErrUnsupportedFeature, "split insert deterministic command requires the dedicated authenticated runtime producer")
	} else if err = s.rejectClusterRoutedLocalMetadataRead(cmd.Header.ID); err != nil {
		// The common error path below records command/request counters.
	} else if s.clusterSubmitter != nil && (cmd.Header.ID == iwire.CommandTypedDocumentUpsert ||
		cmd.Header.ID == iwire.CommandTypedSourceReplace ||
		cmd.Header.ID == iwire.CommandTypedMetadataUpdate ||
		cmd.Header.ID == iwire.CommandDropCollection ||
		cmd.Header.ID == iwire.CommandDropCollectionsByPrefix ||
		cmd.Header.ID == iwire.CommandRenameCollection ||
		cmd.Header.ID == iwire.CommandMutateDocuments ||
		cmd.Header.ID == iwire.CommandDeleteByFilter ||
		cmd.Header.ID == iwire.CommandFindAndModify ||
		cmd.Header.ID == iwire.CommandCoveringIndexQuery ||
		cmd.Header.ID == iwire.CommandCountDocuments ||
		cmd.Header.ID == iwire.CommandDistinct ||
		cmd.Header.ID == iwire.CommandEndRetrySessions ||
		(cmd.Header.ID == iwire.CommandGetMany && cmd.Header.Version == 2)) {
		err = protocolError(iwire.ErrUnsupportedFeature, "local-only command is unavailable through cluster submission")
	} else if s.clusterSubmitter != nil && cmd.Schema.Kind == iwire.CommandKindMutation && cmd.Header.ID != iwire.CommandVectorInsert && cmd.Header.ID != iwire.CommandVectorReplace && cmd.Header.ID != iwire.CommandVectorDelete {
		responseSections, err = s.handleClusterMutation(ctx, header, cmd)
	} else {
		if cmd.Schema.Kind == iwire.CommandKindRead && !coordinatedReadCommand(cmd.Header.ID) {
			if err := rejectUnsupportedReadConsistencyPolicy(cmd); err != nil {
				s.counters.incRequestsFailed()
				s.counters.incCommandError(cmd.Header.ID, cmd.Schema.Name)
				return s.writeError(w, header, err)
			}
		}
		switch cmd.Header.ID {
		case iwire.CommandCreateCollection:
			responseSections, err = s.handleCreateCollection(cmd.Known)
		case iwire.CommandListCollections:
			responseSections, err = s.handleListCollections()
		case iwire.CommandCreateIndex:
			responseSections, err = s.handleCreateIndex(state, cmd.Known)
		case iwire.CommandListIndexes:
			responseSections, err = s.handleListIndexes(state, cmd.Known)
		case iwire.CommandDropIndex:
			responseSections, err = s.handleDropIndex(state, cmd.Known)
		case iwire.CommandCreateVectorIndex:
			responseSections, err = s.handleCreateVectorIndex(state, cmd.Known)
		case iwire.CommandDropVectorIndex:
			responseSections, err = s.handleDropVectorIndex(state, cmd.Known)
		case iwire.CommandCreateTextIndex:
			responseSections, err = s.handleCreateTextIndex(state, cmd.Known)
		case iwire.CommandDropTextIndex:
			responseSections, err = s.handleDropTextIndex(state, cmd.Known)
		case iwire.CommandOpenCollection:
			responseSections, err = s.handleOpenCollection(state, cmd.Known)
		case iwire.CommandCloseCollection:
			responseSections, err = s.handleCloseCollection(state, cmd.Known)
		case iwire.CommandDropCollection:
			responseSections, err = s.handleDropCollection(state, cmd.Known)
		case iwire.CommandDropCollectionsByPrefix:
			responseSections, err = s.handleDropCollectionsByPrefix(state, cmd.Known)
		case iwire.CommandRenameCollection:
			responseSections, err = s.handleRenameCollection(state, cmd.Known)
		case iwire.CommandInsertBatch:
			includeResultIDs := cmd.Header.Flags&iwire.CommandFlagOmitResultIDs == 0
			includeMeta := cmd.Header.Flags&iwire.CommandFlagOmitResponseMeta == 0
			responseBody, err = s.handleInsertBatchBody(state, cmd.Known, state.responseScratch(), includeResultIDs, includeMeta)
			responseBodySet = true
		case iwire.CommandReplaceBatch:
			responseSections, err = s.handleReplaceBatch(state, cmd.Known)
		case iwire.CommandDeleteBatch:
			responseSections, err = s.handleDeleteBatch(state, cmd.Known)
		case iwire.CommandUpdateBSONSet:
			responseSections, err = s.handleUpdateBSONSet(state, cmd.Known)
		case iwire.CommandMutateDocuments:
			responseBody, err = s.handleMutateDocuments(ctx, state, cmd.Known)
			responseBodySet = true
		case iwire.CommandDeleteByFilter:
			responseBody, err = s.handleDeleteByFilter(ctx, state, cmd.Known)
			responseBodySet = true
		case iwire.CommandFindAndModify:
			responseBody, err = s.handleFindAndModify(ctx, state, cmd.Known)
			responseBodySet = true
		case iwire.CommandFlushCollection:
			responseSections, err = s.handleFlushCollection(state, cmd.Known)
		case iwire.CommandFlushAll:
			responseSections, err = s.handleFlushAll(cmd.Known)
		case iwire.CommandCheckpoint:
			responseSections, err = s.handleCheckpoint(cmd.Known)
		case iwire.CommandGetMany,
			iwire.CommandIndexLookup,
			iwire.CommandIndexRange,
			iwire.CommandOpenScan,
			iwire.CommandCursorNext,
			iwire.CommandCursorClose:
			responseSections, responseBody, responseBodySet, err = s.handleRead(ctx, header, state, cmd)
		case iwire.CommandCoveringIndexQuery:
			responseBody, err = s.handleCoveringIndexQuery(ctx, state, cmd.Known)
			responseBodySet = true
		case iwire.CommandCountDocuments:
			responseBody, err = s.handleCountDocuments(ctx, state, cmd.Known)
			responseBodySet = true
		case iwire.CommandDistinct:
			responseBody, err = s.handleDistinct(ctx, state, cmd.Known)
			responseBodySet = true
		case iwire.CommandEndRetrySessions:
			responseBody, err = s.handleEndRetrySessions(state, cmd.Known)
			responseBodySet = true
		case iwire.CommandBeginTxn,
			iwire.CommandTxnGet,
			iwire.CommandTxnPut,
			iwire.CommandTxnDelete,
			iwire.CommandTxnCommit,
			iwire.CommandTxnAbort,
			iwire.CommandWatchOpen,
			iwire.CommandWatchNext,
			iwire.CommandWatchClose:
			responseBody, err = s.handleTxnOrWatchCommand(ctx, state, cmd.Header.ID, cmd.Known)
			responseBodySet = true
		case iwire.CommandDenseVectorSearch:
			responseBody, err = s.handleVersionedDenseVectorSearch(ctx, state, cmd.Header.Version, cmd.Known, state.responseScratch())
			responseBodySet = true
		case iwire.CommandTypedDocumentUpsert:
			responseSections, err = s.handleTypedDocumentUpsert(ctx, cmd.Known)
		case iwire.CommandTypedSourceReplace:
			responseSections, err = s.handleTypedSourceReplace(ctx, cmd.Known)
		case iwire.CommandTypedMetadataUpdate:
			responseSections, err = s.handleTypedMetadataUpdate(ctx, cmd.Known)
		case iwire.CommandStats:
			responseSections = []iwire.Section{{ID: iwire.SectionResponseMeta, Bytes: appendStringMap(nil, s.Stats())}}
		case iwire.CommandVectorStatus,
			iwire.CommandVectorSearchStrict,
			iwire.CommandVectorSearchFast,
			iwire.CommandVectorPinSearchSnapshot,
			iwire.CommandVectorSearchPinned,
			iwire.CommandVectorClosePinnedSnapshot,
			iwire.CommandVectorInsert, iwire.CommandVectorReplace, iwire.CommandVectorDelete:
			responseBody, err = s.handleVectorPartitionCommandV1(ctx, state, cmd, state.responseScratch())
			responseBodySet = true
		default:
			err = protocolError(iwire.ErrUnsupportedFeature, "command %s is not implemented", cmd.Schema.Name)
		}
	}
	dispatchDone = time.Now()
	s.counters.addDispatchNanos(uint64(dispatchDone.Sub(start).Nanoseconds()))
	if err != nil {
		if retryRes != nil {
			s.retryCache.Complete(retryRes, nil, 0, err)
		}
		requestErr = err
		s.counters.incRequestsFailed()
		s.counters.incCommandError(cmd.Header.ID, cmd.Schema.Name)
		return s.writeError(w, header, err)
	}
	if !responseBodySet {
		responseBody = state.responseScratch()
		for _, section := range responseSections {
			responseBody, err = iwire.AppendSection(responseBody, section)
			if err != nil {
				if retryRes != nil {
					s.retryCache.Complete(retryRes, nil, 0, err)
				}
				return err
			}
		}
	}
	if retryRes != nil {
		ack, _ := s.requestedAckPolicy(cmd.Known)
		s.retryCache.Complete(retryRes, responseBody, ack, nil)
	}
	s.counters.incRequestsCompleted()
	requestErr = s.writeSimpleFrameBuffered(w, state, iwire.Header{Type: iwire.FrameResponse, StreamID: header.StreamID, RequestID: header.RequestID}, responseBody)
	return requestErr
}

func (s *Server) writeHelloOK(w io.Writer, header iwire.Header, state *connState) error {
	var connectionID uint64
	if state != nil {
		state.hello = true
		connectionID = state.id
	}
	caps := map[string]string{
		"protocol":           "treedb-native-wire",
		"protocol_major":     strconv.Itoa(int(iwire.ProtocolMajorV1)),
		"protocol_minor":     strconv.Itoa(int(iwire.ProtocolMinorV1)),
		"connection_id":      strconv.FormatUint(connectionID, 10),
		"default_ack_policy": strconv.FormatUint(uint64(s.defaultAckPolicy), 10),
	}
	caps["max_frame_size"] = strconv.FormatUint(s.limits.MaxFrameSize, 10)
	caps["compressions"] = supportedCompressionCapability
	if s.clusterSubmitter == nil && s.collections != nil {
		if _, ok := s.registry.LookupCommand(iwire.CommandGetMany, 1); ok {
			caps["get_many_versions"] = "1"
		}
	}
	if s.clusterSubmitter == nil && s.documentService != nil {
		if _, ok := s.registry.LookupCommand(iwire.CommandGetMany, 2); ok {
			if caps["get_many_versions"] != "" {
				caps["get_many_versions"] += ",2"
			} else {
				caps["get_many_versions"] = "2"
			}
		}
		if _, ok := s.registry.LookupCommand(iwire.CommandTypedDocumentUpsert, 1); ok {
			caps["typed_document_upsert_versions"] = "1"
		}
		if _, ok := s.registry.LookupCommand(iwire.CommandTypedSourceReplace, 1); ok {
			caps["typed_source_replace_versions"] = "1"
		}
		if _, ok := s.registry.LookupCommand(iwire.CommandTypedMetadataUpdate, 1); ok {
			caps["typed_metadata_update_versions"] = "1"
		}
		var versions []string
		for _, version := range []uint64{iwire.DenseVectorSearchTypedVersion, iwire.DenseVectorSearchTypedQuantizedVersion, iwire.DenseVectorSearchNormalizedVersion, iwire.DenseVectorSearchOrdinaryVersion} {
			if _, ok := s.registry.LookupCommand(iwire.CommandDenseVectorSearch, version); ok {
				versions = append(versions, strconv.FormatUint(version, 10))
			}
		}
		if len(versions) > 0 {
			caps["dense_vector_search_versions"] = strings.Join(versions, ",")
		}
	}
	body, err := iwire.AppendSection(nil, iwire.Section{ID: iwire.SectionCapabilitySet, Bytes: appendStringMap(nil, caps)})
	if err != nil {
		return err
	}
	if state != nil && state.compression != CompressionNone {
		body, err = iwire.AppendSection(body, iwire.Section{ID: iwire.SectionCompression, Bytes: []byte{byte(state.compression)}})
		if err != nil {
			return err
		}
	}
	return s.writeSimpleFrame(w, iwire.Header{Type: iwire.FrameHelloOK, StreamID: header.StreamID, RequestID: header.RequestID}, body)
}

func (s *Server) validateHelloBody(body []byte, state *connState) error {
	if state != nil {
		state.compression = CompressionNone
	}
	if len(body) == 0 {
		return nil
	}
	sections, err := iwire.DecodeSections(body, s.limits)
	if err != nil {
		return err
	}
	for _, section := range sections {
		switch section.ID {
		case iwire.SectionCapabilitySet,
			iwire.SectionTraceContext:
			continue
		case iwire.SectionCompression:
			if len(section.Bytes) != 1 {
				return protocolError(iwire.ErrMalformedFrame, "invalid hello compression section length %d", len(section.Bytes))
			}
			codec := CompressionCodec(section.Bytes[0])
			if !validCompressionCodec(codec) {
				return protocolError(iwire.ErrUnsupportedFeature, "unsupported hello compression codec %d", codec)
			}
			if state != nil {
				state.compression = codec
			}
			continue
		default:
			if section.Critical() {
				return protocolError(iwire.ErrUnsupportedFeature, "unknown critical hello section %d", section.ID)
			}
		}
	}
	return nil
}

func appendGoawayBody(dst []byte, lastAcceptedRequestID uint64) ([]byte, error) {
	return iwire.AppendSection(dst, iwire.Section{
		ID: iwire.SectionResponseMeta,
		Bytes: appendStringMap(nil, map[string]string{
			"last_accepted_request_id": strconv.FormatUint(lastAcceptedRequestID, 10),
		}),
	})
}

func (s *Server) writeError(w io.Writer, request iwire.Header, err error) error {
	code := errorCodeFor(err)
	logDebug("writeError: code=%d err=%v", code, err)
	if code == iwire.ErrDurabilityUnavailable && (isRecoveryRequiredError(err) || !hasProtocolErrorReason(err)) {
		log.Printf("nativewire durability_unavailable request_id=%d stream_id=%d err_type=%T err=%v", request.RequestID, request.StreamID, err, err)
	}
	if debugLoggingEnabled() {
		var ambiguous *collections.CommitAmbiguousError
		if errors.As(err, &ambiguous) && ambiguous != nil {
			logDebug("writeError: request_id=%d operation=%q inner=%T: %v", request.RequestID, ambiguous.Operation, ambiguous.Err, ambiguous.Err)
		}
	}
	if code == 0 {
		code = iwire.ErrInternal
	}
	message := wireErrorMessage(code, err)
	body, sectionErr := iwire.AppendSection(nil, iwire.Section{
		ID:    iwire.SectionError,
		Bytes: appendErrorPayload(nil, code, retryableError(err, code), message),
	})
	if sectionErr != nil {
		return sectionErr
	}
	var observed *denseWorkError
	if errors.As(err, &observed) {
		var scratch [380]byte
		proof, proofErr := appendDenseWork(scratch[:0], observed.work)
		if proofErr != nil {
			return proofErr
		}
		sectionCount := 2
		if (observed.version == iwire.DenseVectorSearchTypedQuantizedVersion || observed.version == iwire.DenseVectorSearchNormalizedVersion) && observed.scorePlane != nil {
			sectionCount++
		}
		if err := s.checkResponseSectionCount(sectionCount); err != nil {
			return err
		}
		if err := s.checkResponseSectionLen("dense work", len(proof)); err != nil {
			return err
		}
		body, proofErr = iwire.AppendSection(body, iwire.Section{ID: iwire.SectionDenseSearchWork, Flags: iwire.SectionFlagCritical, Bytes: proof})
		if proofErr != nil {
			return proofErr
		}
		if err := s.checkResponseBodyLen(uint64(len(body))); err != nil {
			return err
		}
		if (observed.version == iwire.DenseVectorSearchTypedQuantizedVersion || observed.version == iwire.DenseVectorSearchNormalizedVersion) && observed.scorePlane != nil {
			var proofScratch [2048]byte
			if observed.version == iwire.DenseVectorSearchNormalizedVersion {
				proof, proofErr = appendDenseScorePlaneV2(proofScratch[:0], *observed.scorePlane, s.limits)
			} else {
				proof, proofErr = appendDenseScorePlane(proofScratch[:0], *observed.scorePlane, s.limits)
			}
			if proofErr != nil {
				return proofErr
			}
			if err := s.checkResponseSectionLen("dense score-plane proof", len(proof)); err != nil {
				return err
			}
			body, proofErr = iwire.AppendSection(body, iwire.Section{ID: iwire.SectionDenseSearchScorePlaneProof, Flags: iwire.SectionFlagCritical, Bytes: proof})
			if proofErr != nil {
				return proofErr
			}
			if err := s.checkResponseBodyLen(uint64(len(body))); err != nil {
				return err
			}
		}
	}
	s.counters.incErrorsTotal()
	s.counters.incErrorCode(code)
	return s.writeSimpleFrame(w, iwire.Header{Type: iwire.FrameError, StreamID: request.StreamID, RequestID: request.RequestID}, body)
}

func wireErrorMessage(code iwire.ErrorCode, err error) string {
	var cachedErr *cachedRetryError
	if errors.As(err, &cachedErr) && cachedErr != nil && cachedErr.message != "" {
		return cachedErr.message
	}
	var protocolErr *iwire.ProtocolError
	if errors.As(err, &protocolErr) && protocolErr.Reason != "" {
		return protocolErr.Reason
	}
	switch code {
	case iwire.ErrMalformedFrame:
		return "malformed frame"
	case iwire.ErrUnsupportedVersion:
		return "unsupported version"
	case iwire.ErrUnsupportedFeature:
		return "unsupported feature"
	case iwire.ErrAuthRequired:
		return "auth required"
	case iwire.ErrPermissionDenied:
		return "permission denied"
	case iwire.ErrInvalidCommand:
		return "invalid command"
	case iwire.ErrCollectionNotFound:
		return "collection not found"
	case iwire.ErrIndexNotFound:
		return "index not found"
	case iwire.ErrDuplicateDocumentID:
		return "duplicate document id"
	case iwire.ErrDocumentExists:
		return "document exists"
	case iwire.ErrUniqueIndexConflict:
		return "unique index conflict"
	case iwire.ErrCatalogVersionMismatch:
		return "catalog version mismatch"
	case iwire.ErrReadOnly:
		return "read only"
	case iwire.ErrTimeout:
		return "timeout"
	case iwire.ErrCanceled:
		return "canceled"
	case iwire.ErrResourceExhausted:
		return "resource exhausted"
	case iwire.ErrDurabilityUnavailable:
		return "durability unavailable"
	case iwire.ErrConsistencyUnavailable:
		return "consistency unavailable"
	case iwire.ErrCursorNotFound:
		return "cursor not found"
	case iwire.ErrCatalogChanged:
		return "catalog changed"
	case iwire.ErrIdempotencyConflict:
		return "idempotency conflict"
	case iwire.ErrCommitAmbiguous:
		return "commit ambiguous"
	default:
		return "internal error"
	}
}

func (s *Server) writeSimpleFrame(w io.Writer, header iwire.Header, body []byte) error {
	if err := s.validateFrameSize(body); err != nil {
		return err
	}
	if s.connectionIdleTimeout > 0 {
		if conn, ok := w.(net.Conn); ok {
			if err := conn.SetWriteDeadline(time.Now().Add(s.connectionIdleTimeout)); err != nil {
				return err
			}
		}
	}
	header.Version = iwire.Version{Major: iwire.ProtocolMajorV1, Minor: iwire.ProtocolMinorV1}
	const maxStackCoalesceBody = 1024
	if len(body) <= maxStackCoalesceBody {
		header.BodyLen = uint64(len(body))
		var frameBuf [maxStackCoalesceBody + iwire.FrameHeaderLenV1]byte
		frame, err := iwire.AppendHeader(frameBuf[:0], header)
		if err != nil {
			return err
		}
		frame = append(frame, body...)
		if err := writeAll(w, frame); err != nil {
			return err
		}
	} else if err := writeFrame(w, header, body); err != nil {
		return err
	}
	s.counters.incFramesOut()
	s.counters.addBytesOut(uint64(iwire.FrameHeaderLenV1) + uint64(len(body)))
	return nil
}

func (s *Server) writeSimpleFrameBuffered(w io.Writer, state *connState, header iwire.Header, body []byte) error {
	wireBody := body
	if header.Type == iwire.FrameResponse && state != nil && state.compression != CompressionNone {
		compressed, ok, compErr := compressFrameBody(state.compression, body, state.compressScratch)
		if compErr != nil {
			return compErr
		}
		if ok {
			wireBody = compressed
			state.compressScratch = compressed[:0]
			header.Flags |= iwire.FrameFlagCompressed
		}
	}
	if err := s.validateFrameSize(wireBody); err != nil {
		return err
	}
	if s.connectionIdleTimeout > 0 {
		if conn, ok := w.(net.Conn); ok {
			if err := conn.SetWriteDeadline(time.Now().Add(s.connectionIdleTimeout)); err != nil {
				return err
			}
		}
	}
	var err error
	if state != nil {
		const hdrLen = int(iwire.FrameHeaderLenV1)
		inPlace := false
		if len(wireBody) == 0 {
			if header.Version.Major == 0 {
				header.Version.Major = iwire.ProtocolMajorV1
			}
			if header.Version.Minor == 0 {
				header.Version.Minor = iwire.ProtocolMinorV1
			}
			header.BodyLen = 0
			var frameHeader []byte
			frameHeader, err = iwire.AppendHeader(state.headerBuf[:0], header)
			if err == nil {
				err = writeAll(w, frameHeader)
			}
			inPlace = true
		} else if len(state.responseBody) == hdrLen &&
			cap(state.responseBody) >= hdrLen+len(wireBody) &&
			&wireBody[0] == &state.responseBody[:hdrLen+1][hdrLen] {
			// Fast path: response payload was built in-place in state.responseBody[hdrLen:].
			// Prepend the 24-byte frame header directly into the reserved headroom and emit
			// a single coalesced conn.Write with zero body copy.
			if header.Version.Major == 0 {
				header.Version.Major = iwire.ProtocolMajorV1
			}
			if header.Version.Minor == 0 {
				header.Version.Minor = iwire.ProtocolMinorV1
			}
			header.BodyLen = uint64(len(wireBody))
			_, err = iwire.AppendHeader(state.responseBody[:0], header)
			if err == nil {
				err = writeAll(w, state.responseBody[:hdrLen+len(wireBody)])
			}
			inPlace = true
		} else {
			state.writeBody, err = writeFrameBuffered(w, header, wireBody, state.writeBody)
		}
		if inPlace {
			state.responseBody = retainSmallPayloadScratch(state.responseBody)
		} else {
			state.responseBody = retainSmallPayloadScratch(body)
		}
		if cap(state.writeBody) > maxRetainedGetManyPayloadBytes+hdrLen {
			state.writeBody = nil
		}
	} else {
		err = writeFrame(w, header, wireBody)
	}
	if err != nil {
		return err
	}
	s.counters.incFramesOut()
	s.counters.addBytesOut(uint64(iwire.FrameHeaderLenV1) + uint64(len(wireBody)))
	return nil
}

func (s *Server) validateFrameSize(body []byte) error {
	frameSize := uint64(iwire.FrameHeaderLenV1) + uint64(len(body))
	if frameSize > s.limits.MaxFrameSize {
		return protocolError(iwire.ErrResourceExhausted, "frame length %d exceeds limit %d", frameSize, s.limits.MaxFrameSize)
	}
	return nil
}

// Stats returns the server's native-wire counters and backend stats.
func (s *Server) Stats() map[string]string {
	out := make(map[string]string)
	for _, key := range []string{
		"connections.opened_total",
		"connections.closed_total",
		"connections.rejected_total",
		"frames.in_total",
		"frames.out_total",
		"bytes.in_total",
		"bytes.out_total",
		"malformed_frames_total",
		"requests.started_total",
		"requests.completed_total",
		"requests.failed_total",
		"requests.canceled_total",
		"errors.total",
		"transport_errors_total",
		"dispatch_nanos_total",
		"cursors.opened_total",
		"cursors.closed_total",
		"cursors.timeouts_total",
		"insert_batch_combiner.batches_total",
		"insert_batch_combiner.requests_total",
		"insert_batch_combiner.single_requests_total",
		"insert_batch_combiner.fallback_requests_total",
		"cluster_submit.requests_total",
		"cluster_submit.success_total",
		"cluster_submit.errors_total",
		"cluster_submit.read_only_total",
		"cluster_submit.durability_unavailable_total",
		"cluster_submit.commit_ambiguous_total",
		"cluster_submit.ack_visible_total",
		"cluster_submit.ack_flushed_total",
		"cluster_submit.ack_synced_total",
		"cluster_submit.ack_raft_committed_total",
		"cluster_submit.nanos_total",
		"cluster_read_route.requests_total",
		"cluster_read_route.errors_total",
		"cluster_read_route.unsupported_total",
		"cluster_read_route.owner_store_unbound_total",
	} {
		out[nativeStatsPrefix+key] = "0"
	}
	if s.registry != nil {
		for _, schema := range s.registry.Schemas() {
			out[nativeStatsPrefix+"commands."+schema.Name+".requests_total"] = "0"
			out[nativeStatsPrefix+"commands."+schema.Name+".errors_total"] = "0"
		}
	}
	for code := iwire.ErrorCode(1); code <= iwire.MaxErrorCode; code++ {
		out[nativeStatsPrefix+"errors.code."+strconv.FormatUint(uint64(code), 10)] = "0"
	}
	for key, value := range s.counters.snapshot() {
		out[nativeStatsPrefix+key] = strconv.FormatUint(value, 10)
	}
	out[nativeStatsPrefix+"requests.in_flight"] = strconv.FormatInt(s.inFlight.Load(), 10)
	out[nativeStatsPrefix+"cursors.open"] = strconv.Itoa(s.openCursorCount())
	if version, err := s.currentCatalogVersion(); err == nil {
		out[nativeStatsPrefix+"catalog.version"] = strconv.FormatUint(version, 10)
	}
	if s.collections != nil {
		for key, value := range s.collections.Stats() {
			out[key] = value
		}
	}
	if s.backend != nil {
		for key, value := range s.backend.Stats() {
			out[key] = value
		}
	}
	return out
}
