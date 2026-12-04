package collections

import (
	"errors"
	"strings"
	"testing"

	backenddb "github.com/snissn/gomap/TreeDB/db"
	"github.com/snissn/gomap/TreeDB/freelist"
	"github.com/snissn/gomap/TreeDB/internal/valuelog"
)

func acceptedPreparedPublicationBaseProfile() backenddb.PreparedRootPublicationBaseProfile {
	return backenddb.PreparedRootPublicationBaseProfile{
		FreelistCOW:  freelist.COWPrepareProfileV1{Valid: true, HighWater: 1},
		ValueLogRead: valuelog.PreparedReadProfile{MaxRecordBytes: 1},
	}
}

func TestPreparedInsertPublicationBaseAllowsInstalledDictionaryLookup(t *testing.T) {
	profile := acceptedPreparedPublicationBaseProfile()
	profile.ValueLogRead.HasDictionaryLookup = true
	if err := checkPreparedInsertPublicationBase(profile); err != nil {
		t.Fatalf("installed dictionary callback with guarded prepared reads: %v", err)
	}
	profile.ValueLogRead.HasTemplateLookup = true
	if err := checkPreparedInsertPublicationBase(profile); !errors.Is(err, ErrPreparedInsertResourceLimit) {
		t.Fatalf("unguarded template callback error=%v, want prepared resource limit", err)
	}
}

func TestPreparedInsertPublicationBaseAcceptsSemanticGroupedFrameCache(t *testing.T) {
	profile := acceptedPreparedPublicationBaseProfile()
	profile.ValueLogRead.GroupedFrameCacheEntries = 8192
	profile.ValueLogRead.GroupedFrameCacheMaxBytes = 128 << 20
	if err := checkPreparedInsertPublicationBase(profile); err != nil {
		t.Fatalf("semantic grouped-frame cache defaults rejected: %v", err)
	}
	overEntries := profile
	overEntries.ValueLogRead.GroupedFrameCacheEntries = 8193
	if err := checkPreparedInsertPublicationBase(overEntries); !errors.Is(err, ErrPreparedInsertResourceLimit) {
		t.Fatalf("over-cap grouped-frame cache entries error=%v, want prepared resource limit", err)
	}
	overBytes := profile
	overBytes.ValueLogRead.GroupedFrameCacheMaxBytes = (128 << 20) + 1
	if err := checkPreparedInsertPublicationBase(overBytes); !errors.Is(err, ErrPreparedInsertResourceLimit) {
		t.Fatalf("over-cap grouped-frame cache bytes error=%v, want prepared resource limit", err)
	}
}

func TestPreparedInsertPublicationBaseRejectsHistoricalLeafCounts(t *testing.T) {
	for name, mutate := range map[string]func(*backenddb.PreparedRootPublicationBaseProfile){
		"generations": func(p *backenddb.PreparedRootPublicationBaseProfile) {
			p.LeafGenerations = preparedInsertPublisherMaxLeafGenerations + 1
		},
		"file IDs": func(p *backenddb.PreparedRootPublicationBaseProfile) {
			p.LeafGenerationFileIDs = preparedInsertPublisherMaxLeafFileIDs + 1
		},
	} {
		t.Run(name, func(t *testing.T) {
			profile := acceptedPreparedPublicationBaseProfile()
			mutate(&profile)
			if err := checkPreparedInsertPublicationBase(profile); !errors.Is(err, ErrPreparedInsertResourceLimit) {
				t.Fatalf("profile=%+v error=%v, want prepared resource limit", profile, err)
			}
		})
	}
}

func TestPreparedInsertPublicationBaseRejectsEveryCOWCount(t *testing.T) {
	over := preparedInsertPublisherMaxBasePages + 1
	for name, mutate := range map[string]func(*freelist.COWPrepareProfileV1){
		"high water":                  func(p *freelist.COWPrepareProfileV1) { p.HighWater = over },
		"retired pages":               func(p *freelist.COWPrepareProfileV1) { p.RetiredPages = over },
		"allocated pages":             func(p *freelist.COWPrepareProfileV1) { p.AllocatedPages = over },
		"abandoned append extents":    func(p *freelist.COWPrepareProfileV1) { p.AbandonedAppendExtents = over },
		"changed chunks":              func(p *freelist.COWPrepareProfileV1) { p.ChangedChunks = over },
		"replaced metadata pages":     func(p *freelist.COWPrepareProfileV1) { p.ReplacedMetadataPages = over },
		"base reservation extents":    func(p *freelist.COWPrepareProfileV1) { p.BaseReservationExtents = over },
		"base metadata pages":         func(p *freelist.COWPrepareProfileV1) { p.BaseMetadataPages = over },
		"ledger owners":               func(p *freelist.COWPrepareProfileV1) { p.LedgerOwners = over },
		"ledger candidates":           func(p *freelist.COWPrepareProfileV1) { p.LedgerCandidates = over },
		"ledger burned tail ranges":   func(p *freelist.COWPrepareProfileV1) { p.LedgerBurnedTailRanges = over },
		"ledger highest reserved end": func(p *freelist.COWPrepareProfileV1) { p.LedgerHighestReservedEnd = over },
	} {
		t.Run(name, func(t *testing.T) {
			profile := acceptedPreparedPublicationBaseProfile()
			mutate(&profile.FreelistCOW)
			if err := checkPreparedInsertPublicationBase(profile); !errors.Is(err, ErrPreparedInsertResourceLimit) {
				t.Fatalf("profile=%+v error=%v, want prepared resource limit", profile, err)
			}
		})
	}
}

func TestPreparedInsertPublicationBaseAcceptsMultiGiBValueLogFilesAndRejectsAboveCap(t *testing.T) {
	profile := acceptedPreparedPublicationBaseProfile()
	profile.RegisteredValueLogFiles = 128
	profile.PendingLeafFileIDs = 128
	profile.VisibleResources = 256
	profile.VisibleMembers = 256
	profile.ValueLogRead.RegisteredFiles = 128
	if err := checkPreparedInsertPublicationBase(profile); err != nil {
		t.Fatalf("10M-scale 128 value-log files rejected: %v", err)
	}
	overFiles := profile
	overFiles.RegisteredValueLogFiles = preparedInsertPublisherMaxValueLogFiles + 1
	if err := checkPreparedInsertPublicationBase(overFiles); !errors.Is(err, ErrPreparedInsertResourceLimit) {
		t.Fatalf("over-cap RegisteredValueLogFiles error=%v, want prepared resource limit", err)
	}
	overVisible := profile
	overVisible.VisibleResources = preparedInsertPublisherMaxVisibleObjects + 1
	if err := checkPreparedInsertPublicationBase(overVisible); !errors.Is(err, ErrPreparedInsertResourceLimit) {
		t.Fatalf("over-cap VisibleResources error=%v, want prepared resource limit", err)
	}
}

func TestPreparedInsertPublicationBaseReportsExactTrippingField(t *testing.T) {
	cases := []struct {
		name         string
		mutate       func(*backenddb.PreparedRootPublicationBaseProfile)
		wantContains []string
	}{
		{
			name: "pager_pages",
			mutate: func(p *backenddb.PreparedRootPublicationBaseProfile) {
				p.PagerPages = preparedInsertPublisherMaxBasePages + 1
			},
			wantContains: []string{"ordered publisher base exceeds prepared admission", "pager_pages=16385 limit=16384"},
		},
		{
			name: "registered_value_log_files",
			mutate: func(p *backenddb.PreparedRootPublicationBaseProfile) {
				p.RegisteredValueLogFiles = preparedInsertPublisherMaxValueLogFiles + 1
			},
			wantContains: []string{"ordered publisher base exceeds prepared admission", "registered_value_log_files=2049 limit=2048"},
		},
		{
			name: "leaf_generations",
			mutate: func(p *backenddb.PreparedRootPublicationBaseProfile) {
				p.LeafGenerations = preparedInsertPublisherMaxLeafGenerations + 1
			},
			wantContains: []string{"ordered publisher base exceeds prepared admission", "leaf_generations=8193 limit=8192"},
		},
		{
			name: "leaf_generation_file_ids",
			mutate: func(p *backenddb.PreparedRootPublicationBaseProfile) {
				p.LeafGenerationFileIDs = preparedInsertPublisherMaxLeafFileIDs + 1
			},
			wantContains: []string{"ordered publisher base exceeds prepared admission", "leaf_generation_file_ids=8193 limit=8192"},
		},
		{
			name: "pending_leaf_file_ids",
			mutate: func(p *backenddb.PreparedRootPublicationBaseProfile) {
				p.PendingLeafFileIDs = preparedInsertPublisherMaxValueLogFiles + 1
			},
			wantContains: []string{"ordered publisher base exceeds prepared admission", "pending_leaf_file_ids=2049 limit=2048"},
		},
		{
			name: "visible_resources",
			mutate: func(p *backenddb.PreparedRootPublicationBaseProfile) {
				p.VisibleResources = preparedInsertPublisherMaxVisibleObjects + 1
			},
			wantContains: []string{"ordered publisher base exceeds prepared admission", "visible_resources=4097 limit=4096"},
		},
		{
			name: "visible_members",
			mutate: func(p *backenddb.PreparedRootPublicationBaseProfile) {
				p.VisibleMembers = preparedInsertPublisherMaxVisibleObjects
			},
			wantContains: []string{"ordered publisher base exceeds prepared admission", "visible_members=4096 limit=4095"},
		},
		{
			name: "allocator_debt",
			mutate: func(p *backenddb.PreparedRootPublicationBaseProfile) {
				p.AllocatorDebt = preparedInsertPublisherMaxVisibleObjects - 1
			},
			wantContains: []string{"ordered publisher base exceeds prepared admission", "allocator_debt=4095 limit=4094"},
		},
		{
			name: "seals",
			mutate: func(p *backenddb.PreparedRootPublicationBaseProfile) {
				p.Seals = preparedInsertPublisherMaxVisibleObjects
			},
			wantContains: []string{"ordered publisher base exceeds prepared admission", "seals=4096 limit=4095"},
		},
		{
			name: "seal_prefix_entries",
			mutate: func(p *backenddb.PreparedRootPublicationBaseProfile) {
				p.SealPrefixEntries = preparedInsertPublisherMaxBasePages + 1
			},
			wantContains: []string{"ordered publisher base exceeds prepared admission", "seal_prefix_entries=16385 limit=16384"},
		},
		{
			name: "freelist_cow_high_water",
			mutate: func(p *backenddb.PreparedRootPublicationBaseProfile) {
				p.FreelistCOW.HighWater = preparedInsertPublisherMaxBasePages + 1
			},
			wantContains: []string{"ordered publisher base exceeds prepared admission", "freelist_cow:", "high_water=16385 limit=16384"},
		},
		{
			name:         "freelist_cow_invalid",
			mutate:       func(p *backenddb.PreparedRootPublicationBaseProfile) { p.FreelistCOW.Valid = false },
			wantContains: []string{"ordered publisher base exceeds prepared admission", "freelist_cow:", "invalid profile"},
		},
		{
			name:         "value_log_max_record_bytes",
			mutate:       func(p *backenddb.PreparedRootPublicationBaseProfile) { p.ValueLogRead.MaxRecordBytes = 0 },
			wantContains: []string{"ordered publisher base exceeds prepared admission", "value_log_max_record_bytes=0 limit="},
		},
		{
			name: "value_log_registered_files",
			mutate: func(p *backenddb.PreparedRootPublicationBaseProfile) {
				p.ValueLogRead.RegisteredFiles = preparedInsertPublisherMaxValueLogFiles + 1
			},
			wantContains: []string{"ordered publisher base exceeds prepared admission", "value_log_registered_files=2049 limit=2048"},
		},
		{
			name: "value_log_grouped_frame_cache_max_bytes",
			mutate: func(p *backenddb.PreparedRootPublicationBaseProfile) {
				p.ValueLogRead.GroupedFrameCacheMaxBytes = preparedInsertPublisherMaxCacheBytes + 1
			},
			wantContains: []string{"ordered publisher base exceeds prepared admission", "value_log_grouped_frame_cache_max_bytes="},
		},
		{
			name:         "value_log_grouped_frame_cache_entries",
			mutate:       func(p *backenddb.PreparedRootPublicationBaseProfile) { p.ValueLogRead.GroupedFrameCacheEntries = 8193 },
			wantContains: []string{"ordered publisher base exceeds prepared admission", "value_log_grouped_frame_cache_entries=8193 limit=8192"},
		},
		{
			name: "value_log_grouped_frame_cache_max_raw_bytes",
			mutate: func(p *backenddb.PreparedRootPublicationBaseProfile) {
				p.ValueLogRead.GroupedFrameCacheMaxRawBytes = (1 << 20) + 1
			},
			wantContains: []string{"ordered publisher base exceeds prepared admission", "value_log_grouped_frame_cache_max_raw_bytes="},
		},
		{
			name:         "value_log_has_template_lookup",
			mutate:       func(p *backenddb.PreparedRootPublicationBaseProfile) { p.ValueLogRead.HasTemplateLookup = true },
			wantContains: []string{"ordered publisher base exceeds prepared admission", "value_log_has_template_lookup=true"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			profile := acceptedPreparedPublicationBaseProfile()
			tc.mutate(&profile)
			err := checkPreparedInsertPublicationBase(profile)
			if !errors.Is(err, ErrPreparedInsertResourceLimit) {
				t.Fatalf("error=%v, want ErrPreparedInsertResourceLimit", err)
			}
			msg := err.Error()
			for _, want := range tc.wantContains {
				if !strings.Contains(msg, want) {
					t.Fatalf("error=%q missing %q", msg, want)
				}
			}
		})
	}
}
