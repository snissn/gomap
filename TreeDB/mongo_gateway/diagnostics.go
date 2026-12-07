package mongogateway

import (
	"errors"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

// Diagnostics deliberately reports only values that this standalone gateway can
// observe authoritatively. In particular, it never derives storage bytes from a
// document scan and it refuses routed reads before opening local metadata.

const mongoDiagnosticStatStripes = 64

type mongoDiagnosticCounterStripe struct {
	count        atomic.Int64
	errors       atomic.Int64
	latencyNanos atomic.Int64
	_            [40]byte // pad to 64-byte cache line
}

type mongoCommandDiagnostic struct {
	Count        int64
	Errors       int64
	LatencyNanos int64
}

type mongoCommandDiagnosticCounters struct {
	stripes [mongoDiagnosticStatStripes]mongoDiagnosticCounterStripe
}

func (c *mongoCommandDiagnosticCounters) add(stripe int, elapsedNanos int64, failed bool) {
	s := &c.stripes[stripe]
	s.count.Add(1)
	if elapsedNanos != 0 {
		s.latencyNanos.Add(elapsedNanos)
	}
	if failed {
		s.errors.Add(1)
	}
}

func (c *mongoCommandDiagnosticCounters) snapshot() mongoCommandDiagnostic {
	var out mongoCommandDiagnostic
	for i := range c.stripes {
		s := &c.stripes[i]
		out.Count += s.count.Load()
		out.Errors += s.errors.Load()
		out.LatencyNanos += s.latencyNanos.Load()
	}
	return out
}

type mongoNamespaceDiagnostic struct {
	Count        int64
	Errors       int64
	LatencyNanos int64
}

type mongoNamespaceDiagnosticCounters struct {
	stripes [mongoDiagnosticStatStripes]mongoDiagnosticCounterStripe
}

func (c *mongoNamespaceDiagnosticCounters) add(stripe int, elapsedNanos int64) {
	s := &c.stripes[stripe]
	s.count.Add(1)
	if elapsedNanos != 0 {
		s.latencyNanos.Add(elapsedNanos)
	}
}

func (c *mongoNamespaceDiagnosticCounters) snapshot() mongoNamespaceDiagnostic {
	var out mongoNamespaceDiagnostic
	for i := range c.stripes {
		s := &c.stripes[i]
		out.Count += s.count.Load()
		out.Errors += s.errors.Load()
		out.LatencyNanos += s.latencyNanos.Load()
	}
	return out
}

type mongoDiagnosticsSnapshot struct {
	commands       map[string]*mongoCommandDiagnosticCounters
	namespacesByDB map[string]map[string]*mongoNamespaceDiagnosticCounters
}

func (s *Server) publishDiagnosticsSnapshotLocked() {
	commands := make(map[string]*mongoCommandDiagnosticCounters, len(s.diagnosticsCommands))
	for k, v := range s.diagnosticsCommands {
		commands[k] = v
	}
	byDB := make(map[string]map[string]*mongoNamespaceDiagnosticCounters, len(s.diagnosticsNamespacesByDB))
	for dbName, byCol := range s.diagnosticsNamespacesByDB {
		colCopy := make(map[string]*mongoNamespaceDiagnosticCounters, len(byCol))
		for colName, v := range byCol {
			colCopy[colName] = v
		}
		byDB[dbName] = colCopy
	}
	s.diagnosticsSnap.Store(&mongoDiagnosticsSnapshot{
		commands:       commands,
		namespacesByDB: byDB,
	})
}

var errDiagnosticLiveDocumentCap = errors.New("Mongo gateway diagnostics live document count exceeds bounded scan limit")

// diagnosticPhysicalWorkBudget bounds iterator/source work separately from the
// public live-document budget. A single primary source needs one positioning
// inspection and, for a complete count, at most one advance per live document.
// Giving diagnostics twice the public document cap leaves that bounded EOF
// proof available while tombstones and shadowed entries still consume the same
// finite physical-work budget.
func diagnosticPhysicalWorkBudget(maxDocuments int) int {
	if maxDocuments <= 0 {
		return 0
	}
	maxInt := int(^uint(0) >> 1)
	if maxDocuments > maxInt/2 {
		return maxInt
	}
	return maxDocuments * 2
}

func commandResponseOK(response wire.Document) bool {
	if response == nil {
		return false
	}
	if contents, ok := rawBSONContainerContents(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: response}); ok {
		for len(contents) != 0 {
			elem, next, elemOK := bsoncore.ReadElement(contents)
			if !elemOK {
				break
			}
			if string(elem.KeyBytes()) == "ok" {
				v, valid := elem.Value().DoubleOK()
				return valid && v == 1
			}
			contents = next
		}
	}
	ok, valid := bson.Raw(response).Lookup("ok").DoubleOK()
	return valid && ok == 1
}

func (s *Server) noteDiagnosticCommand(name string, command wire.Document, elapsed time.Duration, failed bool) {
	s.noteDiagnosticCommandWithOwner(name, command, elapsed, failed, 0)
}

func (s *Server) noteDiagnosticCommandWithOwner(name string, command wire.Document, elapsed time.Duration, failed bool, cursorOwner int64) {
	if s == nil {
		return
	}
	admitted := diagnosticCommandAdmitted(name)
	var dbBytes, colBytes []byte
	if !failed && diagnosticCollectionScopedCommand(name) {
		dbBytes, colBytes = diagnosticCommandNamespaceBytes(name, command)
	}
	elapsedNanos := elapsed.Nanoseconds()
	stripe := int(uint64(cursorOwner) & (mongoDiagnosticStatStripes - 1))
	needNamespace := len(dbBytes) > 0 && len(colBytes) > 0

	// Fast path: lock-free snapshot lookup + per-connection striped atomic
	// increments (zero mutex acquisition, zero cache-line contention, zero
	// string allocation for steady-state commands and namespaces).
	if snap := s.diagnosticsSnap.Load(); snap != nil {
		var cmdCounters *mongoCommandDiagnosticCounters
		if admitted {
			cmdCounters = snap.commands[name]
		}
		var nsCounters *mongoNamespaceDiagnosticCounters
		if needNamespace {
			if byCol := snap.namespacesByDB[string(dbBytes)]; byCol != nil {
				nsCounters = byCol[string(colBytes)]
			}
		}
		if (!admitted || cmdCounters != nil) && (!needNamespace || nsCounters != nil) {
			if admitted {
				cmdCounters.add(stripe, elapsedNanos, failed)
			} else {
				s.diagnosticsDroppedCommands.Add(1)
			}
			if needNamespace {
				nsCounters.add(stripe, elapsedNanos)
			}
			return
		}
	}

	// Slow path: register first-seen command or namespace under write lock and
	// publish a new immutable snapshot for lock-free steady-state lookups.
	var dbName, colName string
	if needNamespace {
		dbName = string(dbBytes)
		colName = string(colBytes)
	}
	s.diagnosticsMu.Lock()
	if s.diagnosticsCommands == nil {
		s.diagnosticsCommands = make(map[string]*mongoCommandDiagnosticCounters)
	}
	if s.diagnosticsNamespaces == nil {
		s.diagnosticsNamespaces = make(map[string]*mongoNamespaceDiagnosticCounters)
	}
	if s.diagnosticsNamespacesByDB == nil {
		s.diagnosticsNamespacesByDB = make(map[string]map[string]*mongoNamespaceDiagnosticCounters)
	}
	changed := false
	if admitted {
		metric := s.diagnosticsCommands[name]
		if metric == nil {
			metric = &mongoCommandDiagnosticCounters{}
			s.diagnosticsCommands[name] = metric
			changed = true
		}
		metric.add(stripe, elapsedNanos, failed)
	} else {
		s.diagnosticsDroppedCommands.Add(1)
	}
	if needNamespace {
		byCol := s.diagnosticsNamespacesByDB[dbName]
		var ns *mongoNamespaceDiagnosticCounters
		if byCol != nil {
			ns = byCol[colName]
		}
		if ns == nil {
			if len(s.diagnosticsNamespaces) >= s.maxFindScanDocuments() {
				s.diagnosticsDroppedNamespaces.Add(1)
				if changed {
					s.publishDiagnosticsSnapshotLocked()
				}
				s.diagnosticsMu.Unlock()
				return
			}
			ns = &mongoNamespaceDiagnosticCounters{}
			if byCol == nil {
				byCol = make(map[string]*mongoNamespaceDiagnosticCounters)
				s.diagnosticsNamespacesByDB[dbName] = byCol
			}
			byCol[colName] = ns
			s.diagnosticsNamespaces[dbName+"."+colName] = ns
			changed = true
		}
		ns.add(stripe, elapsedNanos)
	}
	if changed || s.diagnosticsSnap.Load() == nil {
		s.publishDiagnosticsSnapshotLocked()
	}
	s.diagnosticsMu.Unlock()
}

func diagnosticCommandAdmitted(name string) bool {
	_, admitted := mongoGatewaySupportedCommands[name]
	return admitted
}

func diagnosticCommandNamespaceBytes(name string, command wire.Document) (db, collection []byte) {
	field := name
	if name == "getMore" {
		field = "collection"
	}
	if contents, ok := rawBSONContainerContents(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: command}); ok {
		var hasDB, hasCol bool
		for len(contents) != 0 {
			elem, next, ok := bsoncore.ReadElement(contents)
			if !ok {
				break
			}
			kb := elem.KeyBytes()
			if !hasDB && string(kb) == "$db" {
				if val := elem.Value(); val.Type == bsoncore.TypeString && len(val.Data) >= 5 {
					db = val.Data[4 : len(val.Data)-1]
					hasDB = true
				}
			} else if !hasCol && string(kb) == field {
				if val := elem.Value(); val.Type == bsoncore.TypeString && len(val.Data) >= 5 {
					collection = val.Data[4 : len(val.Data)-1]
					hasCol = true
				}
			}
			if hasDB && hasCol {
				return db, collection
			}
			contents = next
		}
		if hasDB && hasCol {
			return db, collection
		}
	}
	dbStr, colStr := diagnosticCommandNamespaceParts(name, command)
	if dbStr == "" || colStr == "" {
		return nil, nil
	}
	return []byte(dbStr), []byte(colStr)
}

func diagnosticCommandNamespaceParts(name string, command wire.Document) (db, collection string) {
	field := name
	if name == "getMore" {
		field = "collection"
	}
	if contents, ok := rawBSONContainerContents(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: command}); ok {
		var hasDB, hasCol bool
		for len(contents) != 0 {
			elem, next, ok := bsoncore.ReadElement(contents)
			if !ok {
				break
			}
			kb := elem.KeyBytes()
			if !hasDB && string(kb) == "$db" {
				if v, ok := elem.Value().StringValueOK(); ok {
					db = v
					hasDB = true
				}
			} else if !hasCol && string(kb) == field {
				if v, ok := elem.Value().StringValueOK(); ok {
					collection = v
					hasCol = true
				}
			}
			if hasDB && hasCol {
				return db, collection
			}
			contents = next
		}
		if hasDB && hasCol {
			return db, collection
		}
	}
	db, ok := bson.Raw(command).Lookup("$db").StringValueOK()
	if !ok || db == "" {
		return "", ""
	}
	collection, ok = bson.Raw(command).Lookup(field).StringValueOK()
	if !ok || collection == "" {
		return "", ""
	}
	return db, collection
}

func diagnosticCommandNamespace(name string, command wire.Document) string {
	// Only commands whose primary argument is a collection name contribute to
	// namespace totals. Several supported administrative commands use the
	// command-name field for a username or another non-namespace argument.
	if !diagnosticCollectionScopedCommand(name) {
		return ""
	}
	db, collection := diagnosticCommandNamespaceParts(name, command)
	if db == "" || collection == "" {
		return ""
	}
	return db + "." + collection
}

func diagnosticCollectionScopedCommand(name string) bool {
	switch name {
	case "aggregate", "collStats", "count", "create", "createIndexes", "delete", "distinct", "dropIndexes", "find", "findAndModify", "getMore", "insert", "killCursors", "listIndexes", "update":
		return true
	default:
		return false
	}
}

func (s *Server) diagnosticsSnapshot() (uptime int64, commands map[string]mongoCommandDiagnostic, namespaces map[string]mongoNamespaceDiagnostic, droppedCommands, droppedNamespaces int64) {
	if s == nil {
		return 0, nil, nil, 0, 0
	}
	if !s.diagnosticsStartedAt.IsZero() {
		uptime = int64(time.Since(s.diagnosticsStartedAt).Seconds())
	}
	s.diagnosticsMu.RLock()
	commands = make(map[string]mongoCommandDiagnostic, len(s.diagnosticsCommands))
	for name, metric := range s.diagnosticsCommands {
		commands[name] = metric.snapshot()
	}
	namespaces = make(map[string]mongoNamespaceDiagnostic, len(s.diagnosticsNamespaces))
	for name, metric := range s.diagnosticsNamespaces {
		namespaces[name] = metric.snapshot()
	}
	droppedCommands, droppedNamespaces = s.diagnosticsDroppedCommands.Load(), s.diagnosticsDroppedNamespaces.Load()
	s.diagnosticsMu.RUnlock()
	return uptime, commands, namespaces, droppedCommands, droppedNamespaces
}

func (s *Server) serverStatusResponse(command wire.Document) (wire.Document, error) {
	if err := validateDiagnosticsCommand(command, "serverStatus"); err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if doc, rejected, err := rejectUnsupportedReadConcern(command); rejected {
		return doc, err
	}
	var twoPCProvider ClusterTwoPCMetricsProvider
	if s != nil && s.ClusterSubmitter != nil {
		twoPCProvider, _ = s.ClusterSubmitter.(ClusterTwoPCMetricsProvider)
	}
	if twoPCProvider == nil {
		if doc, err, rejected := s.rejectClusterRoutedLocalMetadataRead("serverStatus"); rejected {
			return doc, err
		}
	}
	uptime, commands, _, droppedCommands, droppedNamespaces := s.diagnosticsSnapshot()
	var currentConns int64
	s.connMu.Lock()
	currentConns = int64(len(s.conns))
	s.connMu.Unlock()
	commandDoc := make(bson.D, 0, len(commands))
	opcounters := bson.D{
		{Key: "insert", Value: int64(0)},
		{Key: "query", Value: int64(0)},
		{Key: "update", Value: int64(0)},
		{Key: "delete", Value: int64(0)},
		{Key: "getmore", Value: int64(0)},
		{Key: "command", Value: int64(0)},
	}
	names := make([]string, 0, len(commands))
	for name := range commands {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		metric := commands[name]
		commandDoc = append(commandDoc, bson.E{Key: name, Value: bson.D{{Key: "total", Value: metric.Count}, {Key: "failed", Value: metric.Errors}, {Key: "latencyMicros", Value: metric.LatencyNanos / 1000}}})
		for i := range opcounters {
			if opcounters[i].Key == diagnosticOpCounter(name) {
				opcounters[i].Value = opcounters[i].Value.(int64) + metric.Count
				break
			}
		}
	}
	response := bson.D{
		{Key: "host", Value: "treedb-mongo-gateway"},
		{Key: "process", Value: "treedb-mongo-gateway"},
		{Key: "uptime", Value: uptime},
		{Key: "localTime", Value: time.Now().UTC()},
		{Key: "connections", Value: bson.D{{Key: "current", Value: currentConns}}},
		{Key: "cursors", Value: bson.D{{Key: "open", Value: s.cursorCount.Load()}}},
		{Key: "opcounters", Value: opcounters},
		{Key: "metrics", Value: bson.D{{Key: "treedb", Value: serverStatusTreeDBMetrics(commandDoc, droppedCommands, droppedNamespaces, twoPCProvider)}}},
	}
	if s.diagnosticCommandWALEnabled != nil {
		response = append(response, bson.E{Key: "storage", Value: bson.D{{Key: "treedb", Value: bson.D{{Key: "commandWAL", Value: s.diagnosticCommandWALEnabled()}}}}})
	}
	response = append(response, bson.E{Key: "ok", Value: 1.0})
	return marshalDocument(response)
}

func serverStatusTreeDBMetrics(commandDoc bson.D, droppedCommands, droppedNamespaces int64, twoPCProvider ClusterTwoPCMetricsProvider) bson.D {
	treedbMetrics := bson.D{
		{Key: "commands", Value: commandDoc},
		{Key: "droppedCommandMetrics", Value: droppedCommands},
		{Key: "droppedNamespaceMetrics", Value: droppedNamespaces},
	}
	if twoPCProvider != nil {
		treedbMetrics = append(treedbMetrics, bson.E{Key: "twoPC", Value: twoPCClusterMetricsToBSON(twoPCProvider.TwoPCMetricsSnapshot())})
	}
	return treedbMetrics
}

func twoPCClusterMetricsToBSON(snap TwoPCClusterMetrics) bson.D {
	coord := bson.D{
		{Key: "decisionsRecorded", Value: int64(snap.Coordinator.DecisionsRecorded)},
		{Key: "commitDecisions", Value: int64(snap.Coordinator.CommitDecisions)},
		{Key: "abortDecisions", Value: int64(snap.Coordinator.AbortDecisions)},
		{Key: "resolvedDecisions", Value: int64(snap.Coordinator.ResolvedDecisions)},
		{Key: "pendingRecoveries", Value: int64(snap.Coordinator.PendingRecoveries)},
		{Key: "pendingCommits", Value: int64(snap.Coordinator.PendingCommits)},
		{Key: "pendingAborts", Value: int64(snap.Coordinator.PendingAborts)},
		{Key: "syncPendingCount", Value: int64(snap.Coordinator.SyncPendingCount)},
		{Key: "fenced", Value: snap.Coordinator.Fenced},
	}
	if snap.Coordinator.FencedError != "" {
		coord = append(coord, bson.E{Key: "fencedError", Value: snap.Coordinator.FencedError})
	}

	reaper := bson.D{
		{Key: "running", Value: snap.Reaper.Running},
		{Key: "sweepsTotal", Value: int64(snap.Reaper.SweepsTotal)},
		{Key: "resolvedTotal", Value: int64(snap.Reaper.ResolvedTotal)},
		{Key: "orphanAbortedTotal", Value: int64(snap.Reaper.OrphanAbortedTotal)},
		{Key: "errorsTotal", Value: int64(snap.Reaper.ErrorsTotal)},
		{Key: "lastSweepUnixNano", Value: snap.Reaper.LastSweepUnixNano},
		{Key: "lastSweepDurationNanos", Value: snap.Reaper.LastSweepDurationNanos},
	}
	if snap.Reaper.LastError != "" {
		reaper = append(reaper, bson.E{Key: "lastError", Value: snap.Reaper.LastError})
	}

	participants := make(bson.A, 0, len(snap.Participants))
	for _, p := range snap.Participants {
		doc := bson.D{
			{Key: "groupId", Value: p.GroupID},
			{Key: "preparedCount", Value: int64(p.PreparedCount)},
			{Key: "lockedKeyCount", Value: int64(p.LockedKeyCount)},
			{Key: "committedCount", Value: int64(p.CommittedCount)},
			{Key: "abortedCount", Value: int64(p.AbortedCount)},
			{Key: "staleAbortedTotal", Value: int64(p.StaleAbortedTotal)},
			{Key: "fenced", Value: p.Fenced},
		}
		if p.FencedError != "" {
			doc = append(doc, bson.E{Key: "fencedError", Value: p.FencedError})
		}
		participants = append(participants, doc)
	}

	return bson.D{
		{Key: "reaperEnabled", Value: snap.ReaperEnabled},
		{Key: "coordinator", Value: coord},
		{Key: "reaper", Value: reaper},
		{Key: "participants", Value: participants},
	}
}

// diagnosticOpCounter is intentionally conservative: only operations whose
// gateway handler has the same operation class as MongoDB's counter are placed
// in the corresponding standard field. Everything else is an administrative
// command and is counted as command.
func diagnosticOpCounter(name string) string {
	switch name {
	case "insert":
		return "insert"
	case "find":
		return "query"
	case "update":
		return "update"
	case "delete":
		return "delete"
	case "getMore":
		return "getmore"
	default:
		return "command"
	}
}

func (s *Server) dbStatsResponse(command wire.Document, cursorOwner int64) (wire.Document, error) {
	if err := validateDiagnosticsCommand(command, "dbStats"); err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if doc, rejected, err := rejectUnsupportedReadConcern(command); rejected {
		return doc, err
	}
	if doc, err, rejected := s.rejectClusterRoutedLocalMetadataRead("dbStats"); rejected {
		return doc, err
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if err := validateMongoDatabaseName(db); err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	metas, err := s.diagnosticMetas(db, cursorOwner)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	remainingDocuments := s.maxFindScanDocuments()
	remainingPhysical := diagnosticPhysicalWorkBudget(remainingDocuments)
	var objects, indexes int64
	for _, meta := range metas {
		count, inspected, truncated, err := s.diagnosticCollectionCountWithin(meta.Name, remainingDocuments, remainingPhysical)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		if truncated {
			return commandError(commandCodeBadValue, "BadValue", "Mongo gateway diagnostics document count exceeds bounded scan limit")
		}
		objects += count
		remainingDocuments -= int(count)
		remainingPhysical -= inspected
		indexes += diagnosticIndexCount(meta)
	}
	return marshalDocument(bson.D{{Key: "db", Value: db}, {Key: "collections", Value: int64(len(metas))}, {Key: "objects", Value: objects}, {Key: "indexes", Value: indexes}, {Key: "ok", Value: 1.0}})
}

func (s *Server) collStatsResponse(command wire.Document, cursorOwner int64) (wire.Document, error) {
	if err := validateDiagnosticsCommand(command, "collStats"); err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if doc, rejected, err := rejectUnsupportedReadConcern(command); rejected {
		return doc, err
	}
	if doc, err, rejected := s.rejectClusterRoutedLocalMetadataRead("collStats"); rejected {
		return doc, err
	}
	collection, err := commandString(command, "collStats")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	db, err := commandString(command, "$db")
	if err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	name, err := gatewayCollectionName(db, collection)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	if s.authenticationRequired() && !s.authorizedResource(cursorOwner, db, collection, authorizationMetadataRead) {
		return commandError(13, "Unauthorized", "not authorized")
	}
	col, err := s.openCollectionCached(name)
	if errors.Is(err, collections.ErrCollectionNotFound) {
		return commandError(commandCodeNamespaceNotFound, "NamespaceNotFound", "collection not found: "+name)
	}
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	count, err := s.diagnosticCollectionCount(name)
	if err != nil {
		return commandError(commandCodeBadValue, "BadValue", err.Error())
	}
	meta := col.MetaView()
	return marshalDocument(bson.D{{Key: "ns", Value: name}, {Key: "count", Value: count}, {Key: "nindexes", Value: diagnosticIndexCount(meta)}, {Key: "ok", Value: 1.0}})
}

func (s *Server) topResponse(command wire.Document) (wire.Document, error) {
	if err := validateDiagnosticsCommand(command, "top"); err != nil {
		return commandError(commandCodeFailedToParse, "FailedToParse", err.Error())
	}
	if doc, rejected, err := rejectUnsupportedReadConcern(command); rejected {
		return doc, err
	}
	if doc, err, rejected := s.rejectClusterRoutedLocalMetadataRead("top"); rejected {
		return doc, err
	}
	_, _, namespaces, _, _ := s.diagnosticsSnapshot()
	totals := make(bson.D, 0, len(namespaces))
	names := make([]string, 0, len(namespaces))
	for namespace := range namespaces {
		names = append(names, namespace)
	}
	sort.Strings(names)
	for _, namespace := range names {
		metric := namespaces[namespace]
		// Match the Mongo top namespace/event envelope while reporting only the
		// aggregate event category that the gateway can classify truthfully.
		totals = append(totals, bson.E{Key: namespace, Value: bson.D{{Key: "total", Value: bson.D{{Key: "time", Value: metric.LatencyNanos / 1000}, {Key: "count", Value: metric.Count}}}}})
	}
	return marshalDocument(bson.D{{Key: "totals", Value: totals}, {Key: "ok", Value: 1.0}})
}

func validateDiagnosticsCommand(command wire.Document, commandName string) error {
	elements, err := bson.Raw(command).Elements()
	if err != nil {
		return err
	}
	allowed := map[string]struct{}{commandName: {}, "$db": {}, "lsid": {}, "$clusterTime": {}, "comment": {}, "readConcern": {}}
	for _, element := range elements {
		if _, ok := allowed[element.Key()]; !ok {
			return errors.New("unsupported Mongo gateway " + commandName + " option: " + element.Key())
		}
		switch element.Key() {
		case "lsid", "$clusterTime", "readConcern":
			if element.Value().Type != bson.TypeEmbeddedDocument {
				return errors.New("Mongo gateway " + commandName + " option " + element.Key() + " must be a document")
			}
		case "comment":
			if element.Value().Type != bson.TypeString {
				return errors.New("Mongo gateway " + commandName + " option comment must be a string")
			}
		}
	}
	if _, err := commandString(command, "$db"); err != nil {
		return err
	}
	value := bson.Raw(command).Lookup(commandName)
	if value.IsZero() {
		return errors.New("Mongo command missing " + commandName)
	}
	if commandName == "collStats" {
		collection, ok := value.StringValueOK()
		if !ok || collection == "" {
			return errors.New("Mongo command collStats must be a non-empty string")
		}
		return nil
	}
	if !diagnosticNumericOne(value) {
		return errors.New("Mongo command " + commandName + " must be numeric 1")
	}
	return nil
}

func diagnosticNumericOne(value bson.RawValue) bool {
	switch value.Type {
	case bson.TypeInt32:
		n, ok := value.Int32OK()
		return ok && n == 1
	case bson.TypeInt64:
		n, ok := value.Int64OK()
		return ok && n == 1
	case bson.TypeDouble:
		n, ok := value.DoubleOK()
		return ok && n == 1
	default:
		return false
	}
}

func (s *Server) diagnosticMetas(db string, cursorOwner int64) ([]collections.CollectionMeta, error) {
	if s == nil || s.Collections == nil {
		return nil, errors.New("Mongo gateway collection manager is not configured")
	}
	all, truncated, err := s.Collections.ListCollectionsBounded(s.maxFindScanDocuments())
	if err != nil {
		return nil, err
	}
	if truncated {
		return nil, errors.New("Mongo gateway diagnostics collection enumeration exceeds bounded limit")
	}
	prefix := db + "."
	metas := make([]collections.CollectionMeta, 0)
	for _, meta := range all {
		collection, ok := strings.CutPrefix(meta.Name, prefix)
		if !ok || (s.authenticationRequired() && !s.authorizedResource(cursorOwner, db, collection, authorizationMetadataRead)) {
			continue
		}
		metas = append(metas, meta)
	}
	sort.Slice(metas, func(i, j int) bool { return metas[i].Name < metas[j].Name })
	return metas, nil
}

func (s *Server) diagnosticCollectionCount(name string) (int64, error) {
	maxDocuments := s.maxFindScanDocuments()
	count, _, truncated, err := s.diagnosticCollectionCountWithin(name, maxDocuments, diagnosticPhysicalWorkBudget(maxDocuments))
	if err != nil {
		return 0, err
	}
	if truncated {
		return 0, errors.New("Mongo gateway diagnostics document count exceeds bounded scan limit")
	}
	return count, nil
}

// diagnosticIndexCount reports every authoritative collection index definition
// exposed by CollectionMeta, including the implicit primary index.
func diagnosticIndexCount(meta collections.CollectionMeta) int64 {
	return int64(1 + len(meta.Indexes) + len(meta.VectorIndexes) + len(meta.TextIndexes))
}

func (s *Server) diagnosticCollectionCountWithin(name string, maxDocuments, maxPhysical int) (count int64, inspected int, truncated bool, err error) {
	col, err := s.openCollectionCached(name)
	if err != nil {
		return 0, 0, false, err
	}
	inspected, truncated, err = col.ScanDocumentIDsPhysicalFunc(maxPhysical, func([]byte) (bool, error) {
		if count >= int64(maxDocuments) {
			return false, errDiagnosticLiveDocumentCap
		}
		count++
		return true, nil
	})
	if errors.Is(err, errDiagnosticLiveDocumentCap) {
		return count, inspected, true, nil
	}
	if err != nil {
		return 0, inspected, false, err
	}
	return count, inspected, truncated, nil
}
