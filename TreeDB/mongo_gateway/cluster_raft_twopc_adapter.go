package mongogateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"github.com/snissn/gomap/TreeDB/internal/raftcluster"
	"github.com/snissn/gomap/TreeDB/internal/raftentry"
	"github.com/snissn/gomap/TreeDB/internal/raftplacement"
	treenativewire "github.com/snissn/gomap/TreeDB/nativewire"
)

// Compile-time interface checks for RaftMultiShardClusterSubmitter.
var (
	_ treenativewire.ClusterSubmitter         = (*RaftMultiShardClusterSubmitter)(nil)
	_ treenativewire.ClusterAdmissionProvider = (*RaftMultiShardClusterSubmitter)(nil)
	_ ClusterMultiShardTxnProvider            = (*RaftMultiShardClusterSubmitter)(nil)
	_ ClusterMultiGroupChangeStreamProvider   = (*RaftMultiShardClusterSubmitter)(nil)
	_ raftcluster.TwoPCParticipantDriver      = (*RaftMultiShardClusterSubmitter)(nil)
	_ raftcluster.TwoPCPreparedLister         = (*RaftMultiShardClusterSubmitter)(nil)
	_ ClusterTwoPCMetricsProvider             = (*RaftMultiShardClusterSubmitter)(nil)
)

// TwoPCClusterMetrics aggregates live 2PC coordinator, per-shard participant,
// and recovery reaper telemetry for a multi-shard Raft cluster submitter.
type TwoPCClusterMetrics struct {
	Coordinator   raftcluster.TwoPCCoordinatorStats      `json:"coordinator"`
	Participants  []raftcluster.Shard2PCParticipantStats `json:"participants"`
	Reaper        raftcluster.TwoPCRecoveryReaperStats   `json:"reaper"`
	ReaperEnabled bool                                   `json:"reaper_enabled"`
}

// ClusterTwoPCMetricsProvider is implemented by multi-shard cluster submitters
// that expose live 2PC coordinator, participant, and recovery reaper telemetry.
type ClusterTwoPCMetricsProvider interface {
	TwoPCMetricsSnapshot() TwoPCClusterMetrics
}

// RaftShardReplica represents one replica node belonging to a Raft shard group.
type RaftShardReplica struct {
	NodeID                  raftcluster.NodeID
	Manager                 *collections.CollectionManager
	Provider                *raftcluster.HashicorpRaftProvider
	Submitter               *raftcluster.SingleGroupSubmitter
	CatalogVersion          func(ctx context.Context) (uint64, bool, error)
	AppliedIdempotencyGuard func(ctx context.Context, key []byte) (uint64, raftentry.CommandDigestV1, bool, error)
	ReadIndex               func(ctx context.Context, barrier raftcluster.ReadIndexBarrier) (raftcluster.ReadIndexProof, error)
}

// RaftShardGroup represents a single Raft shard group (one or more replicas)
// participating in multi-shard 2PC transactions and multi-group change streams.
type RaftShardGroup struct {
	GroupID     string
	Replicas    []*RaftShardReplica
	Participant *raftcluster.Shard2PCParticipant
	// PrepareLogPath optionally enables durable prepare WAL persistence for
	// auto-constructed Shard2PCParticipant instances (used when Participant is nil).
	PrepareLogPath string
	// LeaderResolver optionally overrides live leader discovery for GroupID.
	// When nil, RaftShardGroup inspects each replica's HashicorpRaftProvider
	// admission status and term.
	LeaderResolver func(ctx context.Context) (*RaftShardReplica, uint64, error)
}

// ResolveLeader returns the current writable leader replica and its Raft term.
func (g *RaftShardGroup) ResolveLeader(ctx context.Context) (*RaftShardReplica, uint64, error) {
	if g == nil {
		return nil, 0, ErrClusterTxnSteppedDown
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	if g.LeaderResolver != nil {
		return g.LeaderResolver(ctx)
	}
	for _, r := range g.Replicas {
		if r == nil || r.Provider == nil {
			continue
		}
		status, err := r.Provider.ClusterAdmissionStatus(ctx)
		if err != nil {
			continue
		}
		if status.Leader {
			term := r.Provider.CurrentTerm()
			if term == 0 {
				term = 1
			}
			return r, term, nil
		}
	}
	return nil, 0, fmt.Errorf("%w: no active leader for group %q", ErrClusterTxnSteppedDown, g.GroupID)
}

// RaftMultiShardClusterSubmitterOptions configures a
// RaftMultiShardClusterSubmitter backed by real Raft groups, a durable
// TwoPCCoordinatorStore, and an optional background TwoPCRecoveryReaper.
type RaftMultiShardClusterSubmitterOptions struct {
	Groups []*RaftShardGroup
	// Routes maps "db.collection" -> groupID.
	Routes map[string]string
	// RouteProvider optionally resolves collection routes dynamically (for
	// example via a live replicated CatalogMetaClusterRouteProvider). When set,
	// a valid group returned by RouteProvider takes precedence over static
	// Routes; ErrUnplacedCollection and ErrCatalogMetaUnavailable fall back to
	// static Routes if present.
	RouteProvider treenativewire.ClusterRouteProvider
	// DatabaseGroups optionally maps dbName -> []groupID for ListDatabaseGroups.
	// When a database is not present in DatabaseGroups, all configured groups
	// are returned in sorted order.
	DatabaseGroups map[string][]string
	// CoordinatorStore persists 2PC commit/abort decisions across restarts.
	CoordinatorStore *raftcluster.TwoPCCoordinatorStore
	// ReaperInterval controls the background recovery reaper sweep interval.
	// When StartReaper is true and ReaperInterval <= 0, the default interval is used.
	ReaperInterval time.Duration
	// OrphanAbortAge controls how long an undecided prepared transaction waits
	// before the reaper fences it with a durable DecisionAbort and aborts it.
	OrphanAbortAge time.Duration
	// StartReaper starts the background TwoPCRecoveryReaper automatically if
	// CoordinatorStore is non-nil.
	StartReaper bool
	// OnReaperError optionally observes transient errors during background recovery.
	OnReaperError func(txnID, groupID string, err error)
}

// RaftMultiShardClusterSubmitter is a concrete multi-group Raft implementation
// of ClusterSubmitter, ClusterAdmissionProvider, ClusterMultiShardTxnProvider,
// and ClusterMultiGroupChangeStreamProvider.
type RaftMultiShardClusterSubmitter struct {
	mu                sync.RWMutex
	groups            map[string]*RaftShardGroup
	groupOrder        []string
	ownedParticipants []*raftcluster.Shard2PCParticipant
	routes            map[string]string
	databaseGroups    map[string][]string
	routeProvider     treenativewire.ClusterRouteProvider
	routeEpoch        uint64

	store  *raftcluster.TwoPCCoordinatorStore
	reaper *raftcluster.TwoPCRecoveryReaper

	// Track per-txn confirmed participant convergence so normal Phase-2
	// completion marks the durable coordinator record resolved immediately.
	convMu          sync.Mutex
	confirmed       map[string]map[string]bool
	idemCatVerCache map[string]uint64

	// Track in-flight ordinary Raft submissions whose mutation guards must
	// remain held until the underlying Raft proposal settles (even if the
	// caller's context expires early). Drained cleanly in Close().
	inFlightMu sync.Mutex
	closed     bool
	inFlightWG sync.WaitGroup

	// Optional package-internal test hook invoked before each Phase-2 write
	// submission on a shard (used for deterministic partial-failure retry tests).
	beforeShardWriteHook func(groupID, txnID string, writeIdx int) error
	// Optional package-internal test hook overriding ordinary Raft submission
	// (used to deterministically test caller-cancel guard retention).
	submitEntryFn func(ctx context.Context, submitter *raftcluster.SingleGroupSubmitter, entry []byte, metadata treenativewire.ClusterRequestMetadata) (raftcluster.SubmitResultV1, error)
}

// NewRaftMultiShardClusterSubmitter constructs a concrete multi-group Raft 2PC
// and multi-group change stream submitter.
func NewRaftMultiShardClusterSubmitter(opts RaftMultiShardClusterSubmitterOptions) (*RaftMultiShardClusterSubmitter, error) {
	if len(opts.Groups) == 0 {
		return nil, errors.New("mongogateway: RaftMultiShardClusterSubmitter requires at least one RaftShardGroup")
	}
	s := &RaftMultiShardClusterSubmitter{
		groups:          make(map[string]*RaftShardGroup, len(opts.Groups)),
		groupOrder:      make([]string, 0, len(opts.Groups)),
		routes:          make(map[string]string, len(opts.Routes)),
		databaseGroups:  make(map[string][]string, len(opts.DatabaseGroups)),
		routeProvider:   opts.RouteProvider,
		store:           opts.CoordinatorStore,
		confirmed:       make(map[string]map[string]bool),
		idemCatVerCache: make(map[string]uint64),
	}

	cleanupOwned := func() {
		for _, p := range s.ownedParticipants {
			_ = p.Close()
		}
		s.ownedParticipants = nil
	}

	for _, g := range opts.Groups {
		if g == nil || strings.TrimSpace(g.GroupID) == "" {
			cleanupOwned()
			return nil, errors.New("mongogateway: RaftShardGroup requires a non-empty GroupID")
		}
		if _, dup := s.groups[g.GroupID]; dup {
			cleanupOwned()
			return nil, fmt.Errorf("mongogateway: duplicate RaftShardGroup %q", g.GroupID)
		}
		for _, replica := range g.Replicas {
			if replica != nil && replica.Submitter != nil && replica.AppliedIdempotencyGuard == nil {
				cleanupOwned()
				return nil, fmt.Errorf("mongogateway: RaftShardGroup %q replica %q requires AppliedIdempotencyGuard for durable Phase-2 recovery", g.GroupID, replica.NodeID)
			}
		}
		if g.Participant == nil {
			groupRef := g
			partOpts := raftcluster.Shard2PCParticipantOptions{
				GroupID:        groupRef.GroupID,
				PrepareLogPath: groupRef.PrepareLogPath,
				ManagerFn: func() *collections.CollectionManager {
					leader, _, err := groupRef.ResolveLeader(context.Background())
					if err != nil || leader == nil {
						return nil
					}
					return leader.Manager
				},
				TermFn: func() uint64 {
					_, term, err := groupRef.ResolveLeader(context.Background())
					if err != nil {
						return 0
					}
					return term
				},
				IsLeaderFn: func() bool {
					leader, _, err := groupRef.ResolveLeader(context.Background())
					return err == nil && leader != nil
				},
				CommitFn: func(ctx context.Context, writes []raftcluster.Shard2PCWrite) error {
					return s.replicateShard2PCWrites(ctx, groupRef, writes)
				},
			}
			part, err := raftcluster.OpenShard2PCParticipant(partOpts)
			if err != nil {
				cleanupOwned()
				return nil, fmt.Errorf("mongogateway: open participant %q: %w", groupRef.GroupID, err)
			}
			g.Participant = part
			s.ownedParticipants = append(s.ownedParticipants, part)
		}
		s.groups[g.GroupID] = g
		s.groupOrder = append(s.groupOrder, g.GroupID)
	}
	sort.Strings(s.groupOrder)

	for k, v := range opts.Routes {
		s.routes[k] = v
	}
	for db, gs := range opts.DatabaseGroups {
		cp := make([]string, len(gs))
		copy(cp, gs)
		sort.Strings(cp)
		s.databaseGroups[db] = cp
	}

	if s.store != nil {
		reaper, err := raftcluster.NewTwoPCRecoveryReaper(raftcluster.TwoPCRecoveryReaperOptions{
			Store:          s.store,
			Driver:         s,
			PreparedLister: s,
			Interval:       opts.ReaperInterval,
			OrphanAbortAge: opts.OrphanAbortAge,
			OnError:        opts.OnReaperError,
		})
		if err != nil {
			cleanupOwned()
			return nil, err
		}
		s.reaper = reaper
		if opts.StartReaper {
			s.reaper.Start(context.Background())
		}
	}

	return s, nil
}

// TwoPCMetricsSnapshot returns a thread-safe point-in-time snapshot of live 2PC
// coordinator, per-shard participant (sorted by GroupID), and recovery reaper
// telemetry for s.
func (s *RaftMultiShardClusterSubmitter) TwoPCMetricsSnapshot() TwoPCClusterMetrics {
	if s == nil {
		return TwoPCClusterMetrics{}
	}
	type groupPart struct {
		groupID string
		part    *raftcluster.Shard2PCParticipant
	}
	s.mu.RLock()
	store := s.store
	reaper := s.reaper
	parts := make([]groupPart, 0, len(s.groupOrder))
	for _, gid := range s.groupOrder {
		var p *raftcluster.Shard2PCParticipant
		if g := s.groups[gid]; g != nil {
			p = g.Participant
		}
		parts = append(parts, groupPart{groupID: gid, part: p})
	}
	s.mu.RUnlock()

	partStats := make([]raftcluster.Shard2PCParticipantStats, 0, len(parts))
	for _, gp := range parts {
		if gp.part != nil {
			st := gp.part.Stats()
			if st.GroupID == "" {
				st.GroupID = gp.groupID
			}
			partStats = append(partStats, st)
		} else {
			partStats = append(partStats, raftcluster.Shard2PCParticipantStats{GroupID: gp.groupID})
		}
	}
	sort.Slice(partStats, func(i, j int) bool {
		return partStats[i].GroupID < partStats[j].GroupID
	})

	return TwoPCClusterMetrics{
		Coordinator:   store.Stats(),
		Participants:  partStats,
		Reaper:        reaper.Stats(),
		ReaperEnabled: reaper != nil,
	}
}

// StartReaper starts the background TwoPCRecoveryReaper if configured.
func (s *RaftMultiShardClusterSubmitter) StartReaper(ctx context.Context) {
	if s == nil || s.reaper == nil {
		return
	}
	s.reaper.Start(ctx)
}

// Reaper returns the underlying TwoPCRecoveryReaper, if configured.
func (s *RaftMultiShardClusterSubmitter) Reaper() *raftcluster.TwoPCRecoveryReaper {
	if s == nil {
		return nil
	}
	return s.reaper
}

// CoordinatorStore returns the durable TwoPCCoordinatorStore, if configured.
func (s *RaftMultiShardClusterSubmitter) CoordinatorStore() *raftcluster.TwoPCCoordinatorStore {
	if s == nil {
		return nil
	}
	return s.store
}

// Close stops the background recovery reaper and closes any participant prepare
// logs owned by this submitter. It does not close the caller-owned
// CoordinatorStore or Raft groups.
func (s *RaftMultiShardClusterSubmitter) Close() error {
	if s == nil {
		return nil
	}
	s.inFlightMu.Lock()
	s.closed = true
	s.inFlightMu.Unlock()
	s.inFlightWG.Wait()

	var errs []error
	if s.reaper != nil {
		if err := s.reaper.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	s.mu.Lock()
	owned := s.ownedParticipants
	s.ownedParticipants = nil
	s.mu.Unlock()
	for _, p := range owned {
		if err := p.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// SetRoute updates or adds a "db.collection" -> groupID routing entry.
func (s *RaftMultiShardClusterSubmitter) SetRoute(dbName, collection, groupID string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.routes[dbName+"."+collection] = groupID
	s.routeEpoch++
	s.mu.Unlock()
}

// RemoveRoute removes a static "db.collection" routing entry if present.
func (s *RaftMultiShardClusterSubmitter) RemoveRoute(dbName, collection string) {
	if s == nil {
		return
	}
	key := dbName + "." + collection
	s.mu.Lock()
	if _, ok := s.routes[key]; ok {
		delete(s.routes, key)
		s.routeEpoch++
	}
	s.mu.Unlock()
}

// SetRouteProvider installs or clears the live dynamic ClusterRouteProvider.
func (s *RaftMultiShardClusterSubmitter) SetRouteProvider(p treenativewire.ClusterRouteProvider) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.routeProvider = p
	s.routeEpoch++
	s.mu.Unlock()
}

// ReloadRoutes atomically replaces the static route table (and optionally
// databaseGroups when non-nil). Every route key must be non-empty and every
// referenced groupID must exist in the submitter's configured Raft shard
// groups; on any validation error, ReloadRoutes fails closed without mutating
// live routes or advancing RouteEpoch.
//
// In-flight prepared 2PC transactions are unaffected because CommitShardTransaction
// and AbortShardTransaction target their prepared groupID directly.
func (s *RaftMultiShardClusterSubmitter) ReloadRoutes(routes map[string]string, databaseGroups map[string][]string) error {
	if s == nil {
		return errors.New("mongogateway: RaftMultiShardClusterSubmitter is nil")
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	nextRoutes := make(map[string]string, len(routes))
	for k, rawGID := range routes {
		if strings.TrimSpace(k) == "" {
			return errors.New("mongogateway: reload route key must be non-empty")
		}
		gid := strings.TrimSpace(rawGID)
		if gid == "" {
			return fmt.Errorf("mongogateway: reload route %q requires a non-empty groupID", k)
		}
		if g, ok := s.groups[gid]; !ok || g == nil {
			return fmt.Errorf("mongogateway: reload route %q references unknown Raft shard group %q", k, gid)
		}
		nextRoutes[k] = gid
	}

	var nextDBGroups map[string][]string
	if databaseGroups != nil {
		nextDBGroups = make(map[string][]string, len(databaseGroups))
		for db, gs := range databaseGroups {
			if strings.TrimSpace(db) == "" {
				return errors.New("mongogateway: reload databaseGroups key must be non-empty")
			}
			seen := make(map[string]struct{}, len(gs))
			cp := make([]string, 0, len(gs))
			for _, rawGID := range gs {
				gid := strings.TrimSpace(rawGID)
				if gid == "" {
					return fmt.Errorf("mongogateway: reload databaseGroups[%q] contains empty groupID", db)
				}
				if g, ok := s.groups[gid]; !ok || g == nil {
					return fmt.Errorf("mongogateway: reload databaseGroups[%q] references unknown Raft shard group %q", db, gid)
				}
				if _, dup := seen[gid]; dup {
					continue
				}
				seen[gid] = struct{}{}
				cp = append(cp, gid)
			}
			sort.Strings(cp)
			nextDBGroups[db] = cp
		}
	}

	s.routes = nextRoutes
	if nextDBGroups != nil {
		s.databaseGroups = nextDBGroups
	}
	s.routeEpoch++
	return nil
}

// SnapshotRoutes returns a defensive copy of the current static route table.
func (s *RaftMultiShardClusterSubmitter) SnapshotRoutes() map[string]string {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]string, len(s.routes))
	for k, v := range s.routes {
		out[k] = v
	}
	return out
}

// RouteEpoch returns the monotonic route configuration epoch, incremented on
// every SetRoute, RemoveRoute, ReloadRoutes, or SetRouteProvider mutation.
func (s *RaftMultiShardClusterSubmitter) RouteEpoch() uint64 {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	epoch := s.routeEpoch
	s.mu.RUnlock()
	return epoch
}

func (s *RaftMultiShardClusterSubmitter) group(groupID string) (*RaftShardGroup, error) {
	s.mu.RLock()
	g, ok := s.groups[groupID]
	s.mu.RUnlock()
	if !ok || g == nil {
		return nil, fmt.Errorf("mongogateway: unknown Raft shard group %q", groupID)
	}
	return g, nil
}

// --- treenativewire.ClusterSubmitter & ClusterAdmissionProvider ---

// ClusterAdmissionStatus reports writable leader status when at least one
// configured shard group currently has an active Raft leader.
func (s *RaftMultiShardClusterSubmitter) ClusterAdmissionStatus(ctx context.Context) (treenativewire.ClusterAdmissionStatus, error) {
	if s == nil {
		return treenativewire.ClusterUnavailableAdmission("submitter is nil"), nil
	}
	s.mu.RLock()
	order := append([]string(nil), s.groupOrder...)
	s.mu.RUnlock()

	for _, gid := range order {
		g, err := s.group(gid)
		if err != nil {
			continue
		}
		if leader, _, err := g.ResolveLeader(ctx); err == nil && leader != nil {
			return treenativewire.ClusterLeaderAdmission(), nil
		}
	}
	return treenativewire.ClusterUnavailableAdmission("no active Raft shard leaders"), nil
}

// SubmitCommandEntryV1 routes a deterministic nativewire command entry to its
// owning Raft shard group (derived from metadata.ClusterRouteGroupID,
// metadata.ClusterRouteDatabase/Collection, or the command entry's collection
// section), submits it to that group's Raft leader SingleGroupSubmitter, and
// populates ResponseSections from the Raft apply result.
func (s *RaftMultiShardClusterSubmitter) SubmitCommandEntryV1(ctx context.Context, entry []byte, metadata treenativewire.ClusterRequestMetadata) (treenativewire.ClusterSubmitResult, error) {
	if s == nil {
		return treenativewire.ClusterSubmitResult{}, errors.New("mongogateway: RaftMultiShardClusterSubmitter is nil")
	}

	groupID, colName, docIDs, err := s.resolveCommandTargetGroupAndKeys(ctx, entry, metadata)
	if err != nil {
		return treenativewire.ClusterSubmitResult{}, err
	}
	g, err := s.group(groupID)
	if err != nil {
		return treenativewire.ClusterSubmitResult{}, err
	}
	leader, _, err := g.ResolveLeader(ctx)
	if err != nil || leader == nil || leader.Submitter == nil {
		return treenativewire.ClusterSubmitResult{}, ErrClusterTxnSteppedDown
	}

	var release func()
	if g.Participant != nil && colName != "" {
		var guardErr error
		release, guardErr = g.Participant.AcquireOrdinaryMutationGuard(colName, docIDs)
		if guardErr != nil {
			return treenativewire.ClusterSubmitResult{}, guardErr
		}
	}

	s.inFlightMu.Lock()
	if s.closed {
		s.inFlightMu.Unlock()
		if release != nil {
			release()
		}
		return treenativewire.ClusterSubmitResult{}, ErrClusterTxnSteppedDown
	}
	s.inFlightWG.Add(1)
	s.inFlightMu.Unlock()

	type submitOutcome struct {
		res raftcluster.SubmitResultV1
		err error
	}
	done := make(chan submitOutcome, 1)
	submitCtx := context.WithoutCancel(ctx)
	submitFn := s.submitEntryFn
	go func() {
		defer s.inFlightWG.Done()
		if release != nil {
			defer release()
		}
		var (
			r raftcluster.SubmitResultV1
			e error
		)
		if submitFn != nil {
			r, e = submitFn(submitCtx, leader.Submitter, entry, metadata)
		} else {
			r, e = leader.Submitter.SubmitCommandEntryV1(submitCtx, entry, metadata)
		}
		done <- submitOutcome{res: r, err: e}
	}()

	var res raftcluster.SubmitResultV1
	select {
	case out := <-done:
		if out.err != nil {
			return treenativewire.ClusterSubmitResult{}, out.err
		}
		res = out.res
	case <-ctx.Done():
		// Return ctx.Err() immediately to the caller while the background
		// goroutine retains the ordinary mutation guard until the Raft
		// proposal settles.
		return treenativewire.ClusterSubmitResult{}, ctx.Err()
	}

	respSections, err := buildRaftSubmitResponseSections(res.DecodedEntry, metadata, res)
	if err != nil {
		return treenativewire.ClusterSubmitResult{}, err
	}
	return treenativewire.ClusterSubmitResult{
		ActualAck:            res.ActualAck,
		CommittedRecoverable: res.CommittedRecoverable,
		CommittedApplied:     res.CommittedApplied,
		ResponseSections:     respSections,
		CatalogVersion:       res.CatalogVersion,
		HasCatalogVersion:    res.HasCatalogVersion,
	}, nil
}

func (s *RaftMultiShardClusterSubmitter) resolveCommandTargetGroupAndKeys(ctx context.Context, entry []byte, metadata treenativewire.ClusterRequestMetadata) (string, string, [][]byte, error) {
	colName, docIDs, err := extractCollectionAndDocIDsFromCommandEntryV1(entry)
	if err != nil {
		return "", "", nil, err
	}
	if colName == "" && metadata.ClusterRouteDatabase != "" && metadata.ClusterRouteCollection != "" {
		colName = metadata.ClusterRouteDatabase + "." + metadata.ClusterRouteCollection
	}
	if gid := strings.TrimSpace(metadata.ClusterRouteGroupID); gid != "" {
		return gid, colName, docIDs, nil
	}
	if colName == "" {
		return "", "", nil, errors.New("mongogateway: cannot route command entry without target collection or group")
	}
	dbName := metadata.ClusterRouteDatabase
	collection := metadata.ClusterRouteCollection
	if dbName == "" || collection == "" {
		if db, col, ok := strings.Cut(colName, "."); ok {
			dbName = db
			collection = col
		} else {
			collection = colName
		}
	}
	gid, err := s.resolveShardGroupForCollection(ctx, dbName, collection, colName)
	if err != nil {
		return "", "", nil, err
	}
	return gid, colName, docIDs, nil
}

// resolveShardGroupForCollection resolves a collection to its target Raft shard
// group ID. When a live RouteProvider is configured, it is consulted first and
// overrides static routes whenever it resolves a known group. If RouteProvider
// returns ErrUnplacedCollection or ErrCatalogMetaUnavailable, resolution falls
// back to static routes when present; all other provider errors and unknown
// group targets fail closed.
func (s *RaftMultiShardClusterSubmitter) resolveShardGroupForCollection(ctx context.Context, dbName, collection, routeKey string) (string, error) {
	if s == nil {
		return "", errors.New("mongogateway: RaftMultiShardClusterSubmitter is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.RLock()
	provider := s.routeProvider
	s.mu.RUnlock()

	if provider != nil {
		req := treenativewire.ClusterRouteRequest{
			Database:   dbName,
			Catalog:    "default",
			Collection: collection,
			Shape:      treenativewire.ClusterRouteShapeCollection,
		}
		target, err := provider.ClusterRoute(ctx, req)
		if err == nil {
			gid := strings.TrimSpace(target.GroupID)
			if gid == "" {
				return "", fmt.Errorf("mongogateway: route provider returned empty shard group for %q", routeKey)
			}
			if _, grpErr := s.group(gid); grpErr != nil {
				return "", fmt.Errorf("mongogateway: route provider returned unknown Raft shard group %q for %q", gid, routeKey)
			}
			return gid, nil
		}
		if !errors.Is(err, raftplacement.ErrUnplacedCollection) && !errors.Is(err, raftplacement.ErrCatalogMetaUnavailable) {
			return "", err
		}
		s.mu.RLock()
		gid, ok := s.routes[routeKey]
		s.mu.RUnlock()
		if ok && strings.TrimSpace(gid) != "" {
			return gid, nil
		}
		return "", err
	}

	s.mu.RLock()
	gid, ok := s.routes[routeKey]
	s.mu.RUnlock()
	if !ok || strings.TrimSpace(gid) == "" {
		return "", fmt.Errorf("mongogateway: no route for %s", routeKey)
	}
	return gid, nil
}

func extractCollectionAndDocIDsFromCommandEntryV1(entry []byte) (string, [][]byte, error) {
	limits := iwire.DefaultLimits()
	decoded, err := iwire.DecodeDeterministicEntry(entry, limits)
	if err != nil {
		return "", nil, fmt.Errorf("mongogateway: decode command entry for routing: %w", err)
	}
	var colName string
	var docIDs [][]byte
	for _, sec := range decoded.Sections {
		switch sec.ID {
		case iwire.SectionCollectionRef:
			if len(sec.Bytes) >= 2 && sec.Bytes[0] == clusterCollectionRefNameTag {
				colName = string(sec.Bytes[1:])
			}
		case iwire.SectionCollectionMeta:
			// CollectionMeta wire format: uvarint(version) + uvarint(nameLen) + nameBytes + ...
			_, off, err := clusterReadUvarint(sec.Bytes)
			if err != nil {
				return "", nil, fmt.Errorf("mongogateway: decode collection_meta version for routing: %w", err)
			}
			name, err := clusterReadString(sec.Bytes, &off)
			if err != nil {
				return "", nil, fmt.Errorf("mongogateway: decode collection_meta name for routing: %w", err)
			}
			colName = name
		case iwire.SectionDocumentIDs:
			items, err := iwire.DecodeByteVectorItems(sec.Bytes, limits)
			if err != nil {
				return "", nil, fmt.Errorf("mongogateway: decode document_ids for prepare-lock check: %w", err)
			}
			docIDs = items
		}
	}
	return colName, docIDs, nil
}

func buildRaftSubmitResponseSections(entry raftentry.CommandEntryV1, metadata treenativewire.ClusterRequestMetadata, result raftcluster.SubmitResultV1) ([]iwire.Section, error) {
	if result.ApplyResult.AffectedCount < 0 {
		return nil, fmt.Errorf("mongogateway: negative raft apply affected count %d", result.ApplyResult.AffectedCount)
	}
	if result.ApplyResult.MatchedCount < 0 {
		return nil, fmt.Errorf("mongogateway: negative raft apply matched count %d", result.ApplyResult.MatchedCount)
	}
	switch entry.Decoded.CommandID {
	case iwire.CommandCreateCollection:
		if metadata.OmitResponseMeta {
			return nil, nil
		}
		return []iwire.Section{encodeClusterResponseMetaSection(result.ActualAck, result.CatalogVersion, result.HasCatalogVersion)}, nil
	case iwire.CommandInsertBatch:
		var sections []iwire.Section
		if !metadata.OmitResultIDs {
			for _, sec := range entry.Decoded.Sections {
				if sec.ID == iwire.SectionDocumentIDs {
					sections = append(sections, iwire.Section{ID: iwire.SectionDocumentIDs, Bytes: bytes.Clone(sec.Bytes)})
					break
				}
			}
		}
		if !metadata.OmitResponseMeta {
			sections = append(sections, encodeClusterResponseMetaSection(
				result.ActualAck, result.CatalogVersion, result.HasCatalogVersion,
				"inserted_count", strconv.FormatInt(result.ApplyResult.AffectedCount, 10),
			))
		}
		return sections, nil
	case iwire.CommandReplaceBatch, iwire.CommandUpdateBSONSet:
		if metadata.OmitResponseMeta {
			return nil, nil
		}
		return []iwire.Section{encodeClusterResponseMetaSection(
			result.ActualAck, result.CatalogVersion, result.HasCatalogVersion,
			"matched_count", strconv.FormatInt(result.ApplyResult.MatchedCount, 10),
			"modified_count", strconv.FormatInt(result.ApplyResult.AffectedCount, 10),
		)}, nil
	case iwire.CommandDeleteBatch:
		if metadata.OmitResponseMeta {
			return nil, nil
		}
		return []iwire.Section{encodeClusterResponseMetaSection(
			result.ActualAck, result.CatalogVersion, result.HasCatalogVersion,
			"deleted_count", strconv.FormatInt(result.ApplyResult.AffectedCount, 10),
		)}, nil
	default:
		if metadata.OmitResponseMeta {
			return nil, nil
		}
		return []iwire.Section{encodeClusterResponseMetaSection(result.ActualAck, result.CatalogVersion, result.HasCatalogVersion)}, nil
	}
}

func encodeClusterResponseMetaSection(ack iwire.AckPolicy, catalogVersion uint64, hasCatalogVersion bool, kvPairs ...string) iwire.Section {
	entries := make([][2]string, 0, 2+len(kvPairs)/2)
	if ack != 0 {
		entries = append(entries, [2]string{"actual_ack_policy", strconv.FormatUint(uint64(ack), 10)})
	}
	if hasCatalogVersion {
		entries = append(entries, [2]string{"catalog_version", strconv.FormatUint(catalogVersion, 10)})
	}
	for i := 0; i+1 < len(kvPairs); i += 2 {
		entries = append(entries, [2]string{kvPairs[i], kvPairs[i+1]})
	}
	dst := binary.AppendUvarint(nil, uint64(len(entries)))
	for _, kv := range entries {
		dst = clusterAppendString(dst, kv[0])
		dst = clusterAppendString(dst, kv[1])
	}
	return iwire.Section{ID: iwire.SectionResponseMeta, Bytes: dst}
}

// --- ClusterMultiShardTxnProvider ---

// ResolveRouteGroup resolves (dbName, collection) to its owning Raft groupID
// and live leadership term.
func (s *RaftMultiShardClusterSubmitter) ResolveRouteGroup(ctx context.Context, dbName, collection string) (string, uint64, error) {
	if s == nil {
		return "", 0, errors.New("mongogateway: RaftMultiShardClusterSubmitter is nil")
	}
	routeKey := collection
	if dbName != "" {
		routeKey = dbName + "." + collection
	}
	gid, err := s.resolveShardGroupForCollection(ctx, dbName, collection, routeKey)
	if err != nil {
		return "", 0, err
	}
	g, err := s.group(gid)
	if err != nil {
		return "", 0, err
	}
	_, term, err := g.ResolveLeader(ctx)
	if err != nil {
		return "", 0, err
	}
	return gid, term, nil
}

// GetShardDocument reads the current committed document from the owning Raft
// group's current leader CollectionManager.
func waitLeaderReadIndex(ctx context.Context, groupID string, leader *RaftShardReplica, expectedTerm uint64) error {
	if leader == nil {
		return ErrClusterTxnSteppedDown
	}
	readIndexFn := leader.ReadIndex
	if readIndexFn == nil && leader.Provider != nil {
		readIndexFn = leader.Provider.ReadIndex
	}
	if readIndexFn == nil {
		return nil
	}
	proof, err := readIndexFn(ctx, raftcluster.ReadIndexBarrier{
		NodeID:  leader.NodeID,
		GroupID: raftcluster.GroupID(groupID),
	})
	if err != nil {
		// On a brand-new Raft group with zero TreeDB commands committed yet,
		// HashicorpRaftProvider.ReadIndex verifies quorum leadership and an
		// empty command gap before returning "no applied TreeDB command index".
		if errors.Is(err, raftcluster.ErrReadBarrierNotSatisfied) && strings.Contains(err.Error(), "no applied TreeDB command index") {
			if expectedTerm != 0 && leader.Provider != nil {
				if curTerm := leader.Provider.CurrentTerm(); curTerm != 0 && curTerm != expectedTerm {
					return fmt.Errorf("%w: expected term %d, current term %d", ErrClusterTxnSteppedDown, expectedTerm, curTerm)
				}
			}
			return nil
		}
		if errors.Is(err, raftcluster.ErrNotLeader) || errors.Is(err, raftcluster.ErrAdmissionUnavailable) || errors.Is(err, raftcluster.ErrReadBarrierNotSatisfied) {
			return fmt.Errorf("%w: %v", ErrClusterTxnSteppedDown, err)
		}
		return err
	}
	if expectedTerm != 0 && proof.Term != 0 && proof.Term != expectedTerm {
		return fmt.Errorf("%w: read-index term %d != expected term %d", ErrClusterTxnSteppedDown, proof.Term, expectedTerm)
	}
	return nil
}

func (s *RaftMultiShardClusterSubmitter) GetShardDocument(ctx context.Context, groupID, collection string, docID []byte) ([]byte, bool, error) {
	g, err := s.group(groupID)
	if err != nil {
		return nil, false, err
	}
	leader, _, err := g.ResolveLeader(ctx)
	if err != nil {
		return nil, false, err
	}
	if err := waitLeaderReadIndex(ctx, groupID, leader, 0); err != nil {
		return nil, false, err
	}
	if leader.Manager == nil {
		return nil, false, fmt.Errorf("mongogateway: group %q leader has nil CollectionManager", groupID)
	}
	col, err := leader.Manager.OpenCollection(collection)
	if err != nil {
		if errors.Is(err, collections.ErrCollectionNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	doc, found, err := col.GetInto(docID, nil)
	if err != nil {
		return nil, false, err
	}
	if !found {
		return nil, false, nil
	}
	return doc, true, nil
}

// PrepareShardTransaction executes Phase-1 prepare on groupID's
// Shard2PCParticipant after verifying live leadership and term.
func (s *RaftMultiShardClusterSubmitter) PrepareShardTransaction(ctx context.Context, txnID, groupID string, expectedTerm uint64, writes []ClusterTxnWrite) (ShardPrepareReceipt, error) {
	g, err := s.group(groupID)
	if err != nil {
		return ShardPrepareReceipt{}, err
	}
	leader, _, err := g.ResolveLeader(ctx)
	if err != nil {
		return ShardPrepareReceipt{}, ErrClusterTxnSteppedDown
	}
	if err := waitLeaderReadIndex(ctx, groupID, leader, expectedTerm); err != nil {
		return ShardPrepareReceipt{}, err
	}

	// Phase-2 Raft replication encodes insert/replace entries as
	// DocumentFormatBSON; reject writes targeting existing non-BSON collections
	// at Phase 1 so Phase 2 cannot fail deterministically after commit decision.
	if leader.Manager != nil {
		checkedCols := make(map[string]struct{}, len(writes))
		for _, w := range writes {
			if w.Op == ClusterTxnWriteDelete {
				continue
			}
			if _, seen := checkedCols[w.Collection]; seen {
				continue
			}
			checkedCols[w.Collection] = struct{}{}
			col, openErr := leader.Manager.OpenCollection(w.Collection)
			if openErr != nil {
				if errors.Is(openErr, collections.ErrCollectionNotFound) {
					continue
				}
				return ShardPrepareReceipt{}, openErr
			}
			fmtKind := col.Meta().Options.DocumentFormat
			if fmtKind == "" {
				fmtKind = collections.DocumentFormatJSON
			}
			if fmtKind != collections.DocumentFormatBSON {
				return ShardPrepareReceipt{}, fmt.Errorf("mongogateway: 2pc prepare does not support non-BSON collection %q (format %q)", w.Collection, fmtKind)
			}
		}
	}

	prepCatVer, err := leaderCatalogVersion(ctx, leader)
	if err != nil {
		return ShardPrepareReceipt{}, err
	}
	converted := make([]raftcluster.Shard2PCWrite, len(writes))
	for i, w := range writes {
		converted[i] = raftcluster.Shard2PCWrite{
			Collection:                w.Collection,
			DocumentID:                w.DocumentID,
			Document:                  w.Document,
			Op:                        toRaftShard2PCWriteOp(w.Op),
			HasExpectedPrev:           w.HasExpectedPrev,
			ExpectedPrevFound:         w.ExpectedPrevFound,
			ExpectedPrevDocument:      w.ExpectedPrevDocument,
			ExpectedCatalogVersion:    prepCatVer,
			HasExpectedCatalogVersion: true,
		}
	}

	rcpt, err := g.Participant.Prepare(ctx, txnID, expectedTerm, converted)
	if err != nil {
		if errors.Is(err, raftcluster.ErrNotLeader) || errors.Is(err, raftcluster.ErrTwoPCStaleTerm) {
			return ShardPrepareReceipt{}, fmt.Errorf("%w: %v", ErrClusterTxnSteppedDown, err)
		}
		return ShardPrepareReceipt{}, err
	}
	return ShardPrepareReceipt{
		GroupID:     rcpt.GroupID,
		Term:        rcpt.Term,
		PrepareLSN:  rcpt.PrepareLSN,
		CommitToken: rcpt.CommitToken,
	}, nil
}

func toRaftShard2PCWriteOp(op ClusterTxnWriteOp) raftcluster.Shard2PCWriteOp {
	switch op {
	case ClusterTxnWritePut:
		return raftcluster.Shard2PCWritePut
	case ClusterTxnWriteDelete:
		return raftcluster.Shard2PCWriteDelete
	case ClusterTxnWriteUpdate:
		return raftcluster.Shard2PCWriteUpdate
	case ClusterTxnWriteInsert:
		return raftcluster.Shard2PCWriteInsert
	default:
		return raftcluster.Shard2PCWritePut
	}
}

// RecordCoordinatorDecision durably records the 2PC decision in
// TwoPCCoordinatorStore before Phase-2 commit/abort executes.
func (s *RaftMultiShardClusterSubmitter) RecordCoordinatorDecision(ctx context.Context, txnID string, decision CoordinatorTxnDecision, participants []ShardParticipant) error {
	if s.store == nil {
		return nil
	}
	var raftDec raftcluster.TwoPCDecision
	switch decision {
	case DecisionAbort:
		raftDec = raftcluster.DecisionAbort
	case DecisionCommit:
		raftDec = raftcluster.DecisionCommit
	default:
		return raftcluster.ErrTwoPCInvalidDecision
	}
	parts := make([]raftcluster.TwoPCParticipant, len(participants))
	for i, p := range participants {
		parts[i] = raftcluster.TwoPCParticipant{
			GroupID:     p.GroupID,
			Term:        p.Term,
			PrepareLSN:  p.PrepareLSN,
			CommitToken: p.CommitToken,
		}
	}
	return s.store.RecordDecision(ctx, txnID, raftDec, parts)
}

// CommitShardTransaction executes Phase-2 commit on groupID's participant,
// replicating writes through the shard's Raft SingleGroupSubmitter.
func (s *RaftMultiShardClusterSubmitter) CommitShardTransaction(ctx context.Context, txnID, groupID string, commitToken uint64) error {
	g, err := s.group(groupID)
	if err != nil {
		return err
	}
	if err := g.Participant.Commit(ctx, txnID, commitToken); err != nil {
		if errors.Is(err, raftcluster.ErrNotLeader) || errors.Is(err, raftcluster.ErrAdmissionUnavailable) {
			return fmt.Errorf("%w: %v", ErrClusterTxnSteppedDown, err)
		}
		return err
	}
	s.noteParticipantConverged(ctx, txnID, groupID)
	return nil
}

// AbortShardTransaction executes Phase-2 abort on groupID's participant.
func (s *RaftMultiShardClusterSubmitter) AbortShardTransaction(ctx context.Context, txnID, groupID string) error {
	g, err := s.group(groupID)
	if err != nil {
		return err
	}
	if err := g.Participant.Abort(ctx, txnID); err != nil {
		return err
	}
	s.noteParticipantConverged(ctx, txnID, groupID)
	return nil
}

// CommitShard implements raftcluster.TwoPCParticipantDriver.
func (s *RaftMultiShardClusterSubmitter) CommitShard(ctx context.Context, txnID, groupID string, commitToken uint64) error {
	return s.CommitShardTransaction(ctx, txnID, groupID, commitToken)
}

// AbortShard implements raftcluster.TwoPCParticipantDriver.
func (s *RaftMultiShardClusterSubmitter) AbortShard(ctx context.Context, txnID, groupID string) error {
	return s.AbortShardTransaction(ctx, txnID, groupID)
}

// ListPreparedShards implements raftcluster.TwoPCPreparedLister for
// decision-aware orphan-prepare recovery.
func (s *RaftMultiShardClusterSubmitter) ListPreparedShards() []raftcluster.TwoPCPreparedMeta {
	s.mu.RLock()
	order := append([]string(nil), s.groupOrder...)
	groups := make([]*RaftShardGroup, 0, len(order))
	for _, gid := range order {
		if g := s.groups[gid]; g != nil {
			groups = append(groups, g)
		}
	}
	s.mu.RUnlock()

	var out []raftcluster.TwoPCPreparedMeta
	for _, g := range groups {
		if g.Participant != nil {
			out = append(out, g.Participant.ListPrepared()...)
		}
	}
	return out
}

func (s *RaftMultiShardClusterSubmitter) noteParticipantConverged(ctx context.Context, txnID, groupID string) {
	if s.store == nil {
		return
	}
	rec, ok := s.store.Get(txnID)
	if !ok || rec.Resolved {
		return
	}
	s.convMu.Lock()
	doneMap, exists := s.confirmed[txnID]
	if !exists {
		doneMap = make(map[string]bool, len(rec.Participants))
		s.confirmed[txnID] = doneMap
	}
	doneMap[groupID] = true
	allDone := true
	for _, p := range rec.Participants {
		if !doneMap[p.GroupID] {
			allDone = false
			break
		}
	}
	if allDone {
		delete(s.confirmed, txnID)
	}
	s.convMu.Unlock()

	if allDone {
		_ = s.store.MarkResolved(context.WithoutCancel(ctx), txnID)
	}
}

// replicateShard2PCWrites encodes and submits each prepared write through the
// shard's active Raft leader SingleGroupSubmitter so every mutation is
// replicated via Raft consensus and applied deterministically on all replicas.
func (s *RaftMultiShardClusterSubmitter) replicateShard2PCWrites(ctx context.Context, g *RaftShardGroup, writes []raftcluster.Shard2PCWrite) error {
	if len(writes) == 0 {
		return nil
	}
	leader, _, err := g.ResolveLeader(ctx)
	if err != nil {
		return err
	}
	if leader.Submitter == nil {
		return fmt.Errorf("mongogateway: group %q leader has nil SingleGroupSubmitter", g.GroupID)
	}

	txnID := raftcluster.TwoPCTxnIDFromContext(ctx)
	txnDigest := sha256.Sum256([]byte(txnID))

	// Ensure every target collection exists on the Raft group.
	ensuredCols := make(map[string]struct{}, len(writes))
	for _, w := range writes {
		if _, ok := ensuredCols[w.Collection]; ok {
			continue
		}
		ensuredCols[w.Collection] = struct{}{}
		if leader.Manager != nil {
			if _, openErr := leader.Manager.OpenCollection(w.Collection); openErr == nil {
				continue
			} else if !errors.Is(openErr, collections.ErrCollectionNotFound) {
				return openErr
			}
		}
		idemKey := []byte(fmt.Sprintf("twopc/create/%s/%x/%s", g.GroupID, txnDigest[:8], w.Collection))
		if len(idemKey) > raftentry.MaxIdempotencyKeyBytesV1 {
			colDigest := sha256.Sum256([]byte(w.Collection))
			idemKey = []byte(fmt.Sprintf("twopc/create/%s/%x/%x", g.GroupID, txnDigest[:8], colDigest[:8]))
		}
		if err := submitRaftCreateCollection(ctx, leader, w.Collection, idemKey); err != nil {
			if !errors.Is(err, collections.ErrCollectionExists) && !strings.Contains(err.Error(), "already exists") {
				return err
			}
		}
	}

	for idx, w := range writes {
		if s.beforeShardWriteHook != nil {
			if hookErr := s.beforeShardWriteHook(g.GroupID, txnID, idx); hookErr != nil {
				return hookErr
			}
		}
		idemKey := []byte(fmt.Sprintf("twopc/op/%s/%x/%d", g.GroupID, txnDigest[:12], idx))
		if err := s.submitRaftShard2PCWrite(ctx, leader, w, idemKey); err != nil {
			return err
		}
	}
	return nil
}

func leaderCatalogVersion(ctx context.Context, leader *RaftShardReplica) (uint64, error) {
	if leader.CatalogVersion != nil {
		v, ok, err := leader.CatalogVersion(ctx)
		if err != nil {
			return 0, err
		}
		if ok {
			return v, nil
		}
	}
	return 0, nil
}

func submitRaftCreateCollection(ctx context.Context, leader *RaftShardReplica, colName string, idemKey []byte) error {
	meta := collections.CollectionMeta{
		Name: colName,
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatBSON,
		},
	}
	for attempt := 0; attempt < 4; attempt++ {
		catVer, err := leaderCatalogVersion(ctx, leader)
		if err != nil {
			return err
		}
		sections := []iwire.Section{
			{ID: iwire.SectionCommandHeader, Bytes: iwire.AppendCommandHeader(nil, iwire.CommandHeader{ID: iwire.CommandCreateCollection, Version: 1})},
			{ID: iwire.SectionIdempotencyKey, Bytes: idemKey},
			{ID: iwire.SectionExpectedCatalogVersion, Bytes: binary.AppendUvarint(nil, catVer)},
			clusterCollectionMetaSection(meta),
		}
		validated, err := iwire.MustV1Registry().ValidateRequestSections(sections)
		if err != nil {
			return err
		}
		entry, err := iwire.AppendDeterministicEntry(nil, validated)
		if err != nil {
			return err
		}
		_, err = leader.Submitter.SubmitCommandEntryV1(ctx, entry, raftentry.RequestMetadataV1{
			AckPolicy: iwire.AckRaftCommitted,
		})
		if err == nil {
			return nil
		}
		if errors.Is(err, raftcluster.ErrCatalogVersionMismatch) {
			continue
		}
		return err
	}
	return raftcluster.ErrCatalogVersionMismatch
}

func (s *RaftMultiShardClusterSubmitter) resolveIdempotentCatalogVersion(ctx context.Context, leader *RaftShardReplica, idemKey []byte, w raftcluster.Shard2PCWrite, attempt int) (uint64, raftentry.CommandDigestV1, bool, error) {
	if leader.AppliedIdempotencyGuard != nil {
		origVer, origDigest, applied, err := leader.AppliedIdempotencyGuard(ctx, idemKey)
		if err != nil {
			return 0, raftentry.CommandDigestV1{}, false, err
		}
		if applied {
			return origVer, origDigest, true, nil
		}
	}
	if attempt == 0 {
		s.convMu.Lock()
		cachedVer, cached := s.idemCatVerCache[string(idemKey)]
		s.convMu.Unlock()
		if cached {
			return cachedVer, raftentry.CommandDigestV1{}, false, nil
		}
		if w.HasExpectedCatalogVersion {
			return w.ExpectedCatalogVersion, raftentry.CommandDigestV1{}, false, nil
		}
	}
	v, err := leaderCatalogVersion(ctx, leader)
	return v, raftentry.CommandDigestV1{}, false, err
}

func (s *RaftMultiShardClusterSubmitter) rememberIdempotentCatalogVersion(idemKey []byte, catVer uint64) {
	s.convMu.Lock()
	s.idemCatVerCache[string(idemKey)] = catVer
	s.convMu.Unlock()
}

func (s *RaftMultiShardClusterSubmitter) submitRaftShard2PCWrite(ctx context.Context, leader *RaftShardReplica, w raftcluster.Shard2PCWrite, idemKey []byte) error {
	// Always use the deterministic op resolved once at Prepare time so retries
	// after partial Phase-2 failure produce byte-identical command entries and
	// identical Raft idempotency digests.
	effectiveOp := w.ResolvedOp
	if effectiveOp == 0 {
		effectiveOp = w.Op
	}

	for attempt := 0; attempt < 4; attempt++ {
		catVer, origDigest, alreadyApplied, err := s.resolveIdempotentCatalogVersion(ctx, leader, idemKey, w, attempt)
		if err != nil {
			return err
		}

		var cmdID iwire.CommandID
		var payload []iwire.Section
		switch effectiveOp {
		case raftcluster.Shard2PCWriteInsert:
			cmdID = iwire.CommandInsertBatch
			payload = []iwire.Section{
				clusterDocumentFormatSection(collections.DocumentFormatBSON),
				{ID: iwire.SectionDocumentIDs, Bytes: iwire.AppendByteVector(nil, w.DocumentID)},
				{ID: iwire.SectionDocuments, Bytes: iwire.AppendByteVector(nil, w.Document)},
			}
		case raftcluster.Shard2PCWriteDelete:
			cmdID = iwire.CommandDeleteBatch
			payload = []iwire.Section{
				{ID: iwire.SectionDocumentIDs, Bytes: iwire.AppendByteVector(nil, w.DocumentID)},
			}
		case raftcluster.Shard2PCWriteUpdate:
			cmdID = iwire.CommandReplaceBatch
			payload = []iwire.Section{
				clusterDocumentFormatSection(collections.DocumentFormatBSON),
				{ID: iwire.SectionDocumentIDs, Bytes: iwire.AppendByteVector(nil, w.DocumentID)},
				{ID: iwire.SectionDocuments, Bytes: iwire.AppendByteVector(nil, w.Document)},
				{ID: iwire.SectionReplacementMode, Bytes: binary.AppendUvarint(nil, 1)},
			}
		case raftcluster.Shard2PCWritePut:
			// Fallback only if caller bypassed Shard2PCParticipant.Prepare.
			exists := false
			if leader.Manager != nil {
				if col, openErr := leader.Manager.OpenCollection(w.Collection); openErr == nil && col != nil {
					if _, found, getErr := col.GetInto(w.DocumentID, nil); getErr == nil && found {
						exists = true
					}
				}
			}
			if exists {
				cmdID = iwire.CommandReplaceBatch
				payload = []iwire.Section{
					clusterDocumentFormatSection(collections.DocumentFormatBSON),
					{ID: iwire.SectionDocumentIDs, Bytes: iwire.AppendByteVector(nil, w.DocumentID)},
					{ID: iwire.SectionDocuments, Bytes: iwire.AppendByteVector(nil, w.Document)},
					{ID: iwire.SectionReplacementMode, Bytes: binary.AppendUvarint(nil, 1)},
				}
			} else {
				cmdID = iwire.CommandInsertBatch
				payload = []iwire.Section{
					clusterDocumentFormatSection(collections.DocumentFormatBSON),
					{ID: iwire.SectionDocumentIDs, Bytes: iwire.AppendByteVector(nil, w.DocumentID)},
					{ID: iwire.SectionDocuments, Bytes: iwire.AppendByteVector(nil, w.Document)},
				}
			}
		default:
			return fmt.Errorf("mongogateway: unsupported 2pc write op %d", effectiveOp)
		}

		sections := make([]iwire.Section, 0, 4+len(payload))
		sections = append(sections,
			iwire.Section{ID: iwire.SectionCommandHeader, Bytes: iwire.AppendCommandHeader(nil, iwire.CommandHeader{ID: cmdID, Version: 1})},
			iwire.Section{ID: iwire.SectionIdempotencyKey, Bytes: idemKey},
			iwire.Section{ID: iwire.SectionExpectedCatalogVersion, Bytes: binary.AppendUvarint(nil, catVer)},
			clusterCollectionNameRefSection(w.Collection),
		)
		sections = append(sections, payload...)

		validated, err := iwire.MustV1Registry().ValidateRequestSections(sections)
		if err != nil {
			return err
		}
		entry, err := iwire.AppendDeterministicEntry(nil, validated)
		if err != nil {
			return err
		}
		if alreadyApplied {
			decoded, decErr := raftentry.DecodeCommandEntryV1(entry, raftentry.DecodeOptions{Limits: iwire.DefaultLimits()})
			if decErr != nil {
				return decErr
			}
			if decoded.Digest != origDigest {
				return fmt.Errorf("%w: idempotency key %q command digest mismatch on retry", raftcluster.ErrTwoPCConflictingDecision, string(idemKey))
			}
			return nil
		}
		_, err = leader.Submitter.SubmitCommandEntryV1(ctx, entry, raftentry.RequestMetadataV1{
			AckPolicy: iwire.AckRaftCommitted,
		})
		if err == nil {
			s.rememberIdempotentCatalogVersion(idemKey, catVer)
			return nil
		}
		if errors.Is(err, raftcluster.ErrCatalogVersionMismatch) {
			continue
		}
		return err
	}
	return raftcluster.ErrCatalogVersionMismatch
}

// --- ClusterMultiGroupChangeStreamProvider ---

// ListDatabaseGroups returns the sorted list of Raft shard group IDs owning
// collections in dbName.
func (s *RaftMultiShardClusterSubmitter) ListDatabaseGroups(_ context.Context, dbName string) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	// When a live RouteProvider is configured, dynamically placed or rebalanced
	// collections in dbName may reside on any configured shard group outside
	// static databaseGroups/routes; return all groups so multi-group change
	// stream discovery never misses dynamic route owners.
	if s.routeProvider != nil {
		out := make([]string, len(s.groupOrder))
		copy(out, s.groupOrder)
		return out, nil
	}
	if gs, ok := s.databaseGroups[dbName]; ok && len(gs) > 0 {
		seen := make(map[string]struct{}, len(gs))
		out := make([]string, 0, len(gs))
		for _, gid := range gs {
			if _, dup := seen[gid]; dup {
				continue
			}
			seen[gid] = struct{}{}
			out = append(out, gid)
		}
		prefix := dbName + "."
		for routeKey, gid := range s.routes {
			if strings.HasPrefix(routeKey, prefix) {
				if _, exists := s.groups[gid]; exists {
					if _, dup := seen[gid]; !dup {
						seen[gid] = struct{}{}
						out = append(out, gid)
					}
				}
			}
		}
		sort.Strings(out)
		return out, nil
	}
	out := make([]string, len(s.groupOrder))
	copy(out, s.groupOrder)
	return out, nil
}

// OpenGroupChangeStream opens a real *collections.ChangeStream on groupID's
// current Raft leader CollectionManager and wraps it so any leader step-down
// fails closed with ErrClusterTxnSteppedDown (triggering seamless reconnect
// onto the new leader using the v2 composite resume token).
func (s *RaftMultiShardClusterSubmitter) OpenGroupChangeStream(ctx context.Context, groupID, dbName, collection string, resumeAfter []byte, fullDocument string) (GroupChangeStreamSource, error) {
	g, err := s.group(groupID)
	if err != nil {
		return nil, err
	}
	leader, term, err := g.ResolveLeader(ctx)
	if err != nil {
		return nil, ErrClusterTxnSteppedDown
	}
	if err := waitLeaderReadIndex(ctx, groupID, leader, term); err != nil {
		return nil, err
	}
	if leader.Manager == nil {
		return nil, fmt.Errorf("mongogateway: group %q leader has nil CollectionManager", groupID)
	}

	watchOpts := collections.WatchOptions{
		FullDocument: fullDocument,
	}
	if collection != "" {
		colName, err := gatewayCollectionName(dbName, collection)
		if err != nil {
			return nil, err
		}
		watchOpts.Collection = colName
	} else if dbName != "" {
		watchOpts.CollectionPrefix = dbName + "."
	}
	if len(resumeAfter) > 0 {
		tok, err := collections.ParseChangeResumeTokenBytes(resumeAfter)
		if err != nil {
			return nil, err
		}
		watchOpts.ResumeAfter = &tok
	}

	cs, err := leader.Manager.Watch(ctx, watchOpts)
	if err != nil {
		return nil, err
	}
	return &raftLeaderChangeStreamSource{
		groupID:     groupID,
		leader:      leader,
		initialTerm: term,
		stream:      cs,
	}, nil
}

type raftLeaderChangeStreamSource struct {
	groupID     string
	leader      *RaftShardReplica
	initialTerm uint64
	stream      *collections.ChangeStream

	mu     sync.Mutex
	closed bool
}

func (r *raftLeaderChangeStreamSource) checkLeader(ctx context.Context) error {
	r.mu.Lock()
	closed := r.closed
	r.mu.Unlock()
	if closed {
		return collections.ErrChangeStreamClosed
	}
	if r.leader == nil || r.leader.Provider == nil {
		return nil
	}
	status, err := r.leader.Provider.ClusterAdmissionStatus(ctx)
	if err != nil || !status.Leader {
		_ = r.Close()
		return ErrClusterTxnSteppedDown
	}
	if curTerm := r.leader.Provider.CurrentTerm(); r.initialTerm != 0 && curTerm != 0 && curTerm != r.initialTerm {
		_ = r.Close()
		return ErrClusterTxnSteppedDown
	}
	return nil
}

func (r *raftLeaderChangeStreamSource) TryNext() (collections.ChangeEvent, bool, error) {
	if err := r.checkLeader(context.Background()); err != nil {
		return collections.ChangeEvent{}, false, err
	}
	ev, ok, err := r.stream.TryNext()
	if err != nil {
		return collections.ChangeEvent{}, false, err
	}
	if !ok {
		return collections.ChangeEvent{}, false, nil
	}
	return r.materializeEvent(ev)
}

func (r *raftLeaderChangeStreamSource) Next(ctx context.Context) (collections.ChangeEvent, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := r.checkLeader(ctx); err != nil {
			return collections.ChangeEvent{}, err
		}
		ev, ok, err := r.stream.TryNext()
		if err != nil {
			return collections.ChangeEvent{}, err
		}
		if ok {
			ev, _, matErr := r.materializeEvent(ev)
			return ev, matErr
		}
		stepCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		ev, err = r.stream.Next(stepCtx)
		cancel()
		if err == nil {
			ev, _, matErr := r.materializeEvent(ev)
			return ev, matErr
		}
		if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
			continue
		}
		if ctx.Err() != nil {
			return collections.ChangeEvent{}, ctx.Err()
		}
		return collections.ChangeEvent{}, err
	}
}

func (r *raftLeaderChangeStreamSource) materializeEvent(ev collections.ChangeEvent) (collections.ChangeEvent, bool, error) {
	if len(ev.FullDocument) > 0 && ev.DocumentFormat == collections.DocumentFormatTemplateV1 && r.leader != nil && r.leader.Manager != nil {
		col, err := r.leader.Manager.OpenCollection(ev.Collection)
		if err != nil {
			return collections.ChangeEvent{}, false, err
		}
		mat, err := col.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return collections.ChangeEvent{}, false, err
		}
		defer func() { _ = mat.Close() }()
		// Decode the event TemplateV1 payload bytes directly into JSON rather
		// than re-reading col.Get, which returns raw TemplateV1 bytes and could
		// observe a newer document version.
		decoded, err := mat.MaterializeJSONInto(nil, ev.FullDocument)
		if err != nil {
			return collections.ChangeEvent{}, false, err
		}
		ev.FullDocument = decoded
		ev.DocumentFormat = collections.DocumentFormatJSON
	}
	return ev, true, nil
}

func (r *raftLeaderChangeStreamSource) ResumeToken() collections.ChangeResumeToken {
	return r.stream.ResumeToken()
}

func (r *raftLeaderChangeStreamSource) LatestScannedToken() collections.ChangeResumeToken {
	return r.stream.LatestScannedToken()
}

func (r *raftLeaderChangeStreamSource) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	r.mu.Unlock()
	if r.stream != nil {
		return r.stream.Close()
	}
	return nil
}
