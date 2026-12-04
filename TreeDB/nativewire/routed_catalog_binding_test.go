package nativewire

import (
	"context"
	"encoding/binary"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
	iwire "github.com/snissn/gomap/TreeDB/internal/nativewire"
	"github.com/snissn/gomap/TreeDB/internal/raftcluster"
	"github.com/snissn/gomap/TreeDB/internal/raftentry"
	"github.com/snissn/gomap/TreeDB/internal/raftplacement"
)

type stubCatalogReadIndexProvider struct {
	calls atomic.Int64
	proof raftcluster.ReadIndexProof
	err   error
}

func (p *stubCatalogReadIndexProvider) ReadIndex(_ context.Context, _ raftcluster.ReadIndexBarrier) (raftcluster.ReadIndexProof, error) {
	p.calls.Add(1)
	if p.err != nil {
		return raftcluster.ReadIndexProof{}, p.err
	}
	return p.proof, nil
}

type stubCatalogAppliedWaiter struct {
	calls    atomic.Int64
	progress raftcluster.AppliedProgress
	err      error
}

func (w *stubCatalogAppliedWaiter) WaitAppliedIndex(_ context.Context, _ raftcluster.AppliedIndexReadBarrier) (raftcluster.AppliedProgress, error) {
	w.calls.Add(1)
	if w.err != nil {
		return raftcluster.AppliedProgress{}, w.err
	}
	return w.progress, nil
}

type stubCatalogMetaLinearizableFence struct {
	index uint64
}

func (f stubCatalogMetaLinearizableFence) LinearizableCatalogMetaAppliedIndexV1(context.Context) (uint64, error) {
	return f.index, nil
}

type stubGroupSubmitter struct {
	groupID        raftcluster.GroupID
	catalogVersion uint64
	calls          atomic.Int64
}

func (s *stubGroupSubmitter) Config() raftcluster.ResolvedConfig {
	return raftcluster.ResolvedConfig{GroupID: s.groupID}
}

func (s *stubGroupSubmitter) CurrentCatalogVersion(context.Context) (uint64, bool, error) {
	return s.catalogVersion, true, nil
}

func (s *stubGroupSubmitter) SubmitCommandEntryV1(_ context.Context, _ []byte, _ raftentry.RequestMetadataV1) (raftcluster.SubmitResultV1, error) {
	s.calls.Add(1)
	return raftcluster.SubmitResultV1{
		ActualAck:         iwire.AckRaftCommitted,
		CommittedApplied:  true,
		CatalogVersion:    s.catalogVersion,
		HasCatalogVersion: true,
		DecodedEntry: raftentry.CommandEntryV1{
			Decoded: iwire.DeterministicEntry{CommandID: iwire.CommandDeleteBatch},
		},
	}, nil
}

func buildTestCatalogMetaAuthority(t testing.TB, epoch uint64) (*raftplacement.CatalogMetaAuthorityV1, raftplacement.CatalogProofV1) {
	t.Helper()
	catalog := raftplacement.CatalogV1{
		Groups: []raftplacement.GroupV1{
			{
				ID:         "group-a",
				Members:    []raftcluster.NodeID{"node-a", "node-b", "node-c"},
				LeaderHint: "node-a",
			},
		},
		Placements: []raftplacement.CollectionPlacementV1{
			{
				Collection: raftplacement.CollectionRefV1{
					Database:   "default",
					Catalog:    "default",
					Collection: "items",
				},
				Mode:    raftplacement.PlacementModeCollectionV1,
				GroupID: "group-a",
			},
		},
	}
	authority := raftplacement.NewCatalogMetaAuthorityV1()
	_, transport := hraft.NewInmemTransport("meta-test")
	t.Cleanup(func() { _ = transport.Close() })
	features := raftcluster.FeatureSet{
		ConfigVersion: raftcluster.SupportedConfigVersion,
		Required: []raftcluster.RequiredFeature{
			{Name: raftcluster.FeatureSingleGroupProvider, Version: raftcluster.SupportedFeatureFloors[raftcluster.FeatureSingleGroupProvider]},
			{Name: raftcluster.FeatureCatalogMetaAuthority, Version: raftcluster.SupportedFeatureFloors[raftcluster.FeatureCatalogMetaAuthority]},
		},
	}
	metaProvider, err := raftcluster.OpenCatalogMetaRaftProviderV1(raftcluster.CatalogMetaRaftProviderOptionsV1{
		Cluster: raftcluster.Config{
			Dir: t.TempDir(), NodeID: "meta-test", GroupID: "meta",
			Features: features,
			Peers:    []raftcluster.Peer{{ID: "meta-test", Address: "meta-test", Capabilities: features}},
		},
		State: authority, Transport: transport, Bootstrap: true,
	})
	if err != nil {
		t.Fatalf("OpenCatalogMetaRaftProviderV1: %v", err)
	}
	t.Cleanup(func() { _ = metaProvider.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	fixedPeerWaitV1(t, ctx, func() bool {
		status, err := metaProvider.ClusterAdmissionStatus(ctx)
		return err == nil && status.Leader
	})
	for e := uint64(1); e <= epoch; e++ {
		record, err := raftplacement.NewCatalogMetaRecordV1(e, catalog)
		if err != nil {
			t.Fatalf("NewCatalogMetaRecordV1(%d): %v", e, err)
		}
		cmd, err := raftplacement.EncodeCatalogMetaCommandV1(raftplacement.CatalogMetaCommandV1{
			Format:        raftplacement.CatalogMetaFormatV1,
			ExpectedEpoch: e - 1,
			Record:        record,
		})
		if err != nil {
			t.Fatalf("EncodeCatalogMetaCommandV1(%d): %v", e, err)
		}
		if _, _, err := metaProvider.SubmitCatalogMetaCommandV1(ctx, cmd); err != nil {
			t.Fatalf("SubmitCatalogMetaCommandV1(%d): %v", e, err)
		}
	}
	proof, err := authority.CurrentCatalogProof(ctx)
	if err != nil {
		t.Fatalf("CurrentCatalogProof: %v", err)
	}
	return authority, proof
}

func buildValidRouteMetadata(proof raftplacement.CatalogProofV1, expectedCatalogVersion uint64, hasExpected bool) raftentry.RequestMetadataV1 {
	return raftentry.RequestMetadataV1{
		RequestID:                 101,
		AckPolicy:                 iwire.AckRaftCommitted,
		ClusterRouteKnown:         true,
		ClusterRouteDatabase:      "default",
		ClusterRouteCatalog:       "default",
		ClusterRouteCollection:    "items",
		ClusterRouteShape:         "collection",
		ClusterRouteGroupID:       "group-a",
		ClusterRouteMembers:       []string{"node-a", "node-b", "node-c"},
		ClusterRouteLeaderHint:    "node-a",
		ClusterRoutePlacementMode: "collection",
		CatalogMetaEpoch:          proof.Epoch,
		CatalogMetaDigest:         proof.Digest,
		ExpectedCatalogVersion:    expectedCatalogVersion,
		HasExpectedCatalogVersion: hasExpected,
	}
}

func TestRoutedCatalogBindingRejectsStaleCatalogVersionAndEpochDigest(t *testing.T) {
	ctx := context.Background()

	t.Run("RoutedSubmitterRejectsStaleEpochDigestAndCatalogVersion", func(t *testing.T) {
		authority, proof := buildTestCatalogMetaAuthority(t, 3)
		provider, err := NewCatalogMetaClusterRouteProvider(authority, authority.CurrentCatalogProof, stubCatalogMetaLinearizableFence{index: 1})
		if err != nil {
			t.Fatalf("NewCatalogMetaClusterRouteProvider: %v", err)
		}
		groupSub := &stubGroupSubmitter{groupID: "group-a", catalogVersion: 7}
		registry, err := raftcluster.NewGroupSubmitterRegistryV1([]raftcluster.GroupSubmitterV1{
			{GroupID: "group-a", Submitter: groupSub},
		})
		if err != nil {
			t.Fatalf("NewGroupSubmitterRegistryV1: %v", err)
		}
		dispatcher, err := raftcluster.NewCatalogMetaGroupRoutedSubmitter(registry, authority)
		if err != nil {
			t.Fatalf("NewCatalogMetaGroupRoutedSubmitter: %v", err)
		}
		routed := NewRoutedRaftClusterSubmitter(dispatcher, provider)

		validMeta := buildValidRouteMetadata(proof, 7, true)
		if err := routed.ValidateRoutedCatalogBindingV1(ctx, validMeta); err != nil {
			t.Fatalf("ValidateRoutedCatalogBindingV1(valid): %v", err)
		}
		if _, err := dispatcher.SubmitCommandEntryV1(ctx, []byte("entry"), validMeta); err != nil {
			t.Fatalf("dispatcher valid submit: %v", err)
		}
		if got := groupSub.calls.Load(); got != 1 {
			t.Fatalf("groupSub calls=%d want 1", got)
		}

		cases := []struct {
			name    string
			mutate  func(*raftentry.RequestMetadataV1)
			wantErr error
		}{
			{
				name: "stale_epoch",
				mutate: func(m *raftentry.RequestMetadataV1) {
					m.CatalogMetaEpoch = proof.Epoch - 1
				},
				wantErr: raftplacement.ErrCatalogMetaStaleEpoch,
			},
			{
				name: "mismatched_digest",
				mutate: func(m *raftentry.RequestMetadataV1) {
					m.CatalogMetaDigest = "sha256:0000000000000000000000000000000000000000000000000000000000000000"
				},
				wantErr: raftplacement.ErrCatalogMetaDigestMismatch,
			},
			{
				name: "missing_proof",
				mutate: func(m *raftentry.RequestMetadataV1) {
					m.CatalogMetaEpoch = 0
					m.CatalogMetaDigest = ""
				},
				wantErr: raftplacement.ErrCatalogMetaProofMissing,
			},
			{
				name: "stale_catalog_version",
				mutate: func(m *raftentry.RequestMetadataV1) {
					m.ExpectedCatalogVersion = 6
					m.HasExpectedCatalogVersion = true
				},
				wantErr: raftcluster.ErrCatalogVersionMismatch,
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				before := groupSub.calls.Load()
				meta := buildValidRouteMetadata(proof, 7, true)
				tc.mutate(&meta)
				_, err := dispatcher.SubmitCommandEntryV1(ctx, []byte("entry"), meta)
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("SubmitCommandEntryV1(%s) err=%v want %v", tc.name, err, tc.wantErr)
				}
				if got := groupSub.calls.Load(); got != before {
					t.Fatalf("groupSub was invoked on rejected %s request (before=%d after=%d)", tc.name, before, got)
				}
			})
		}
	})

	t.Run("RoutedReadCoordinatorRejectsStaleCatalogVersionAndEpochDigest", func(t *testing.T) {
		authority, proof := buildTestCatalogMetaAuthority(t, 4)
		readProvider := &stubCatalogReadIndexProvider{
			proof: raftcluster.ReadIndexProof{
				NodeID:       "node-a",
				GroupID:      "group-a",
				Term:         2,
				Index:        10,
				HasQuorum:    true,
				EvidenceKind: raftcluster.ReadIndexEvidenceProduction,
			},
		}
		waiter := &stubCatalogAppliedWaiter{
			progress: raftcluster.AppliedProgress{
				NodeID:     "node-a",
				GroupID:    "group-a",
				Term:       2,
				Index:      10,
				HasApplied: true,
			},
		}
		var currentVer atomic.Uint64
		currentVer.Store(11)
		coordinator, err := raftcluster.NewCatalogMetaGroupRoutedReadIndexCoordinator(
			[]raftcluster.GroupReadIndexCoordinatorV1{
				{
					GroupID:            "group-a",
					NodeID:             "node-a",
					ReadIndexProvider:  readProvider,
					AppliedIndexWaiter: waiter,
					CatalogVersionProvider: raftcluster.CatalogVersionProviderFunc(func(context.Context) (uint64, bool, error) {
						return currentVer.Load(), true, nil
					}),
				},
			},
			authority,
		)
		if err != nil {
			t.Fatalf("NewCatalogMetaGroupRoutedReadIndexCoordinator: %v", err)
		}

		req := raftcluster.RoutedReadCatalogRequestV1{
			Target:                    raftcluster.ReadIndexBarrier{NodeID: "node-a", GroupID: "group-a"},
			RouteMetadata:             buildValidRouteMetadata(proof, 11, true),
			ExpectedCatalogVersion:    11,
			HasExpectedCatalogVersion: true,
		}
		gotProof, gotProgress, gotVer, err := coordinator.CoordinateRoutedReadIndexWithCatalogV1(ctx, req)
		if err != nil {
			t.Fatalf("CoordinateRoutedReadIndexWithCatalogV1(valid): %v", err)
		}
		if gotProof.Index != 10 || gotProgress.Index != 10 || gotVer != 11 {
			t.Fatalf("got proof=%+v progress=%+v ver=%d", gotProof, gotProgress, gotVer)
		}

		rejectCases := []struct {
			name    string
			mutate  func(*raftcluster.RoutedReadCatalogRequestV1)
			wantErr error
		}{
			{
				name: "stale_epoch",
				mutate: func(r *raftcluster.RoutedReadCatalogRequestV1) {
					r.RouteMetadata.CatalogMetaEpoch = proof.Epoch - 1
				},
				wantErr: raftplacement.ErrCatalogMetaStaleEpoch,
			},
			{
				name: "mismatched_digest",
				mutate: func(r *raftcluster.RoutedReadCatalogRequestV1) {
					r.RouteMetadata.CatalogMetaDigest = "sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
				},
				wantErr: raftplacement.ErrCatalogMetaDigestMismatch,
			},
			{
				name: "stale_catalog_version",
				mutate: func(r *raftcluster.RoutedReadCatalogRequestV1) {
					r.ExpectedCatalogVersion = 10
					r.HasExpectedCatalogVersion = true
				},
				wantErr: raftcluster.ErrCatalogVersionMismatch,
			},
			{
				name: "group_mismatch",
				mutate: func(r *raftcluster.RoutedReadCatalogRequestV1) {
					r.RouteMetadata.ClusterRouteGroupID = "group-b"
				},
				wantErr: raftplacement.ErrCatalogMetaRouteMismatch,
			},
		}
		for _, tc := range rejectCases {
			t.Run(tc.name, func(t *testing.T) {
				beforeReads := readProvider.calls.Load()
				cand := req
				cand.RouteMetadata = buildValidRouteMetadata(proof, 11, true)
				tc.mutate(&cand)
				_, _, _, err := coordinator.CoordinateRoutedReadIndexWithCatalogV1(ctx, cand)
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("CoordinateRoutedReadIndexWithCatalogV1(%s) err=%v want %v", tc.name, err, tc.wantErr)
				}
				if got := readProvider.calls.Load(); got != beforeReads {
					t.Fatalf("ReadIndex invoked on rejected %s read (before=%d after=%d)", tc.name, beforeReads, got)
				}
			})
		}
	})

	t.Run("FixedPeerGroupReadProofEnforcesCatalogBinding", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		configs := fixedPeerTestConfigsV1(t)
		var runtimes []*FixedPeerTCPRuntimeV1
		for _, c := range configs {
			rt, err := fixedPeerOpenTestRuntimeV1(t, c)
			if err != nil {
				t.Fatalf("open runtime %s: %v", c.NodeID, err)
			}
			runtimes = append(runtimes, rt)
			defer rt.Close()
		}
		client, err := NewFixedPeerTCPClientV1(configs[0])
		if err != nil {
			t.Fatalf("NewFixedPeerTCPClientV1: %v", err)
		}
		defer client.Close()

		catalog := raftplacement.CatalogV1{
			Groups: []raftplacement.GroupV1{
				{ID: "group-a", Members: []raftcluster.NodeID{"ingress"}, LeaderHint: "ingress"},
				{ID: "group-b", Members: []raftcluster.NodeID{"owner-1", "owner-2"}, LeaderHint: "owner-1"},
			},
			Placements: []raftplacement.CollectionPlacementV1{
				{
					Collection: raftplacement.CollectionRefV1{Database: "default", Catalog: "default", Collection: "items"},
					Mode:       raftplacement.PlacementModeCollectionV1,
					GroupID:    "group-a",
				},
			},
		}
		rec, err := raftplacement.NewCatalogMetaRecordV1(1, catalog)
		if err != nil {
			t.Fatalf("NewCatalogMetaRecordV1: %v", err)
		}
		pubCmd, err := raftplacement.EncodeCatalogMetaCommandV1(raftplacement.CatalogMetaCommandV1{
			Format:        raftplacement.CatalogMetaFormatV1,
			ExpectedEpoch: 0,
			Record:        rec,
		})
		if err != nil {
			t.Fatalf("EncodeCatalogMetaCommandV1: %v", err)
		}
		fixedPeerWaitV1(t, ctx, func() bool {
			for _, rt := range runtimes {
				if _, err := client.PublishCatalog(ctx, rt.config.NodeID, pubCmd); err == nil {
					return true
				}
			}
			return false
		})

		route, err := client.Route(ctx, configs[0].NodeID, ClusterRouteRequest{
			Database:   "default",
			Catalog:    "default",
			Collection: "items",
			Shape:      ClusterRouteShapeCollection,
		})
		if err != nil {
			t.Fatalf("ClusterRoute: %v", err)
		}

		// Find group-a leader runtime and its authoritative catalog version.
		var leaderRT *FixedPeerTCPRuntimeV1
		fixedPeerWaitV1(t, ctx, func() bool {
			for _, rt := range runtimes {
				local := rt.localDataV1("group-a")
				if local == nil {
					continue
				}
				status, err := local.provider.ClusterAdmissionStatus(ctx)
				if err == nil && status.Leader {
					leaderRT = rt
					return true
				}
			}
			return false
		})
		local := leaderRT.localDataV1("group-a")
		curVer, ok, err := local.fsm.CurrentCatalogVersion(ctx)
		if err != nil || !ok {
			t.Fatalf("CurrentCatalogVersion: ver=%d ok=%v err=%v", curVer, ok, err)
		}

		baseMeta := raftentry.RequestMetadataV1{
			ClusterRouteKnown:         true,
			ClusterRouteDatabase:      "default",
			ClusterRouteCatalog:       "default",
			ClusterRouteCollection:    "items",
			ClusterRouteShape:         "collection",
			ClusterRouteGroupID:       route.GroupID,
			ClusterRouteMembers:       route.Members,
			ClusterRouteLeaderHint:    route.LeaderHint,
			ClusterRoutePlacementMode: route.PlacementMode,
			CatalogMetaEpoch:          route.CatalogMetaEpoch,
			CatalogMetaDigest:         route.CatalogMetaDigest,
			ExpectedCatalogVersion:    curVer,
			HasExpectedCatalogVersion: true,
		}

		// Apply one committed collection creation so group-a has an applied Raft index and advances CatalogVersion.
		createEntry := fixedPeerCreateEntryV1(t, "items", curVer)
		createRes, err := client.Submit(ctx, leaderRT.config.NodeID, createEntry, baseMeta)
		if err != nil {
			t.Fatalf("Submit create_collection: %v", err)
		}
		if !createRes.HasCatalogVersion {
			t.Fatalf("create_collection did not return CatalogVersion: %+v", createRes)
		}
		curVer = createRes.CatalogVersion
		baseMeta.ExpectedCatalogVersion = curVer

		// Valid /v1/group-read-proof succeeds.
		reply, err := client.call(ctx, leaderRT.config.NodeID, "group-read-proof", fixedPeerRequestV1{Metadata: baseMeta}, false)
		if err != nil || reply.ReadProof == nil {
			t.Fatalf("valid /v1/group-read-proof: reply=%+v err=%v", reply, err)
		}

		// Stale epoch fails closed.
		staleEpoch := baseMeta
		staleEpoch.CatalogMetaEpoch = 99
		if _, err := client.call(ctx, leaderRT.config.NodeID, "group-read-proof", fixedPeerRequestV1{Metadata: staleEpoch}, false); !errors.Is(err, raftplacement.ErrCatalogMetaStaleEpoch) {
			t.Fatalf("stale epoch /v1/group-read-proof err=%v want ErrCatalogMetaStaleEpoch", err)
		}

		// Mismatched digest fails closed.
		badDigest := baseMeta
		badDigest.CatalogMetaDigest = "sha256:0000000000000000000000000000000000000000000000000000000000000000"
		if _, err := client.call(ctx, leaderRT.config.NodeID, "group-read-proof", fixedPeerRequestV1{Metadata: badDigest}, false); !errors.Is(err, raftplacement.ErrCatalogMetaDigestMismatch) {
			t.Fatalf("bad digest /v1/group-read-proof err=%v want ErrCatalogMetaDigestMismatch", err)
		}

		// Stale catalog version fails closed.
		staleVer := baseMeta
		staleVer.ExpectedCatalogVersion = curVer + 42
		staleVer.HasExpectedCatalogVersion = true
		if _, err := client.call(ctx, leaderRT.config.NodeID, "group-read-proof", fixedPeerRequestV1{Metadata: staleVer}, false); !errors.Is(err, raftcluster.ErrCatalogVersionMismatch) {
			t.Fatalf("stale catalog version /v1/group-read-proof err=%v want ErrCatalogVersionMismatch", err)
		}

		// Also verify /v1/submit rejects stale ExpectedCatalogVersion in entry before apply.
		badEntry := fixedPeerCreateEntryV1(t, "items", curVer+42)
		if _, err := client.Submit(ctx, leaderRT.config.NodeID, badEntry, baseMeta); !errors.Is(err, raftcluster.ErrCatalogVersionMismatch) {
			t.Fatalf("stale entry catalog version /v1/submit err=%v want ErrCatalogVersionMismatch", err)
		}
		_ = binary.AppendUvarint
	})
}

func BenchmarkRoutedCatalogBindingValidation(b *testing.B) {
	ctx := context.Background()
	authority, proof := buildTestCatalogMetaAuthority(b, 5)
	provider, err := NewCatalogMetaClusterRouteProvider(authority, authority.CurrentCatalogProof, stubCatalogMetaLinearizableFence{index: 1})
	if err != nil {
		b.Fatalf("NewCatalogMetaClusterRouteProvider: %v", err)
	}
	groupSub := &stubGroupSubmitter{groupID: "group-a", catalogVersion: 9}
	registry, err := raftcluster.NewGroupSubmitterRegistryV1([]raftcluster.GroupSubmitterV1{
		{GroupID: "group-a", Submitter: groupSub},
	})
	if err != nil {
		b.Fatalf("NewGroupSubmitterRegistryV1: %v", err)
	}
	dispatcher, err := raftcluster.NewCatalogMetaGroupRoutedSubmitter(registry, authority)
	if err != nil {
		b.Fatalf("NewCatalogMetaGroupRoutedSubmitter: %v", err)
	}
	routed := NewRoutedRaftClusterSubmitter(dispatcher, provider)
	meta := buildValidRouteMetadata(proof, 9, true)

	readProvider := &stubCatalogReadIndexProvider{
		proof: raftcluster.ReadIndexProof{
			NodeID:       "node-a",
			GroupID:      "group-a",
			Term:         2,
			Index:        10,
			HasQuorum:    true,
			EvidenceKind: raftcluster.ReadIndexEvidenceProduction,
		},
	}
	waiter := &stubCatalogAppliedWaiter{
		progress: raftcluster.AppliedProgress{
			NodeID:     "node-a",
			GroupID:    "group-a",
			Term:       2,
			Index:      10,
			HasApplied: true,
		},
	}
	coordinator, err := raftcluster.NewCatalogMetaGroupRoutedReadIndexCoordinator(
		[]raftcluster.GroupReadIndexCoordinatorV1{
			{
				GroupID:            "group-a",
				NodeID:             "node-a",
				ReadIndexProvider:  readProvider,
				AppliedIndexWaiter: waiter,
				CatalogVersionProvider: raftcluster.CatalogVersionProviderFunc(func(context.Context) (uint64, bool, error) {
					return 9, true, nil
				}),
			},
		},
		authority,
	)
	if err != nil {
		b.Fatalf("NewCatalogMetaGroupRoutedReadIndexCoordinator: %v", err)
	}
	readReq := raftcluster.RoutedReadCatalogRequestV1{
		Target:                    raftcluster.ReadIndexBarrier{NodeID: "node-a", GroupID: "group-a"},
		RouteMetadata:             meta,
		ExpectedCatalogVersion:    9,
		HasExpectedCatalogVersion: true,
	}

	b.Run("ValidateRoutedCatalogBindingV1", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := routed.ValidateRoutedCatalogBindingV1(ctx, meta); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("CoordinateRoutedReadIndexWithCatalogV1", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, _, _, err := coordinator.CoordinateRoutedReadIndexWithCatalogV1(ctx, readReq); err != nil {
				b.Fatal(err)
			}
		}
	})
}
