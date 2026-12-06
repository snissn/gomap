package nativewire

import (
	"fmt"
	"sort"
)

type CommandKind uint8

const (
	CommandKindControl CommandKind = iota + 1
	CommandKindMutation
	CommandKindRead
)

type SectionRule struct {
	ID            SectionID
	Name          string
	Required      bool
	Repeatable    bool
	Ordered       bool
	Deterministic bool
}

type CommandSchema struct {
	ID                   CommandID
	Version              uint64
	Name                 string
	Kind                 CommandKind
	AllowedCommandFlags  uint64
	Replicated           bool
	LocalOnly            bool
	RequiresIdempotency  bool
	RequiresCatalogGuard bool
	BenchmarkRequired    bool
	Sections             []SectionRule

	rules    map[SectionID]SectionRule
	required []SectionID
}

type Registry struct {
	commands map[commandKey]*CommandSchema
	schemas  []CommandSchema
}

type commandKey struct {
	id      CommandID
	version uint64
}

type ValidatedCommand struct {
	Header  CommandHeader
	Schema  *CommandSchema
	Known   []Section
	Ignored []Section
}

// CommandScratch carries reusable buffers for command-schema validation.
type CommandScratch struct {
	Known          []Section
	Ignored        []Section
	seenOverflow   map[SectionID]sectionSeenEntry
	seenGeneration uint64
}

func NewRegistry(commands ...CommandSchema) (*Registry, error) {
	r := &Registry{
		commands: make(map[commandKey]*CommandSchema, len(commands)),
		schemas:  append([]CommandSchema(nil), commands...),
	}
	for i := range r.schemas {
		c := &r.schemas[i]
		if c.Version == 0 {
			return nil, fmt.Errorf("nativewire: command %s has zero version", c.Name)
		}
		key := commandKey{id: c.ID, version: c.Version}
		if _, exists := r.commands[key]; exists {
			return nil, fmt.Errorf("nativewire: duplicate command %d version %d", c.ID, c.Version)
		}
		ruleSeen := make(map[SectionID]struct{}, len(c.Sections))
		for _, rule := range c.Sections {
			if !validSchemaSectionID(rule.ID) {
				return nil, fmt.Errorf("nativewire: command %s uses invalid section %d", c.Name, rule.ID)
			}
			if _, exists := ruleSeen[rule.ID]; exists {
				return nil, fmt.Errorf("nativewire: command %s duplicates section rule %d", c.Name, rule.ID)
			}
			ruleSeen[rule.ID] = struct{}{}
		}
		c.rules, c.required = compileCommandRules(*c)
		r.commands[key] = c
	}
	return r, nil
}

func MustV1Registry() *Registry {
	r, err := NewRegistry(v1CommandSchemas()...)
	if err != nil {
		panic(err)
	}
	return r
}

func (r *Registry) LookupCommand(id CommandID, version uint64) (*CommandSchema, bool) {
	if r == nil {
		return nil, false
	}
	c, ok := r.commands[commandKey{id: id, version: version}]
	return c, ok
}

func (r *Registry) Schemas() []CommandSchema {
	if r == nil || len(r.schemas) == 0 {
		return nil
	}
	return append([]CommandSchema(nil), r.schemas...)
}

func (r *Registry) ValidateRequestSections(sections []Section) (ValidatedCommand, error) {
	return r.ValidateRequestSectionsInto(sections, nil)
}

// ValidateRequestSectionsInto validates sections using scratch when provided.
//
// The returned command borrows section slices from sections and scratch. Callers
// may reuse scratch after they are done with the validated command view.
func (r *Registry) ValidateRequestSectionsInto(sections []Section, scratch *CommandScratch) (ValidatedCommand, error) {
	if r == nil {
		return ValidatedCommand{}, protocolError(ErrUnsupportedVersion, "nil command registry")
	}
	header, err := findCommandHeader(sections)
	if err != nil {
		return ValidatedCommand{}, err
	}
	schema, ok := r.LookupCommand(header.ID, header.Version)
	if !ok {
		return ValidatedCommand{}, protocolError(ErrUnsupportedVersion, "unsupported command %d version %d", header.ID, header.Version)
	}
	if unsupported := header.Flags &^ schema.AllowedCommandFlags; unsupported != 0 {
		return ValidatedCommand{}, protocolError(ErrUnsupportedFeature, "unsupported command flags 0x%x", unsupported)
	}
	known, ignored, err := schema.validateSections(sections, scratch)
	if err != nil {
		return ValidatedCommand{}, err
	}
	return ValidatedCommand{
		Header:  header,
		Schema:  schema,
		Known:   known,
		Ignored: ignored,
	}, nil
}

func findCommandHeader(sections []Section) (CommandHeader, error) {
	found := false
	var header CommandHeader
	for _, section := range sections {
		if section.ID != SectionCommandHeader {
			continue
		}
		if found {
			return CommandHeader{}, protocolError(ErrInvalidCommand, "duplicate command_header section")
		}
		var err error
		header, err = DecodeCommandHeader(section.Bytes)
		if err != nil {
			return CommandHeader{}, err
		}
		found = true
	}
	if !found {
		return CommandHeader{}, protocolError(ErrInvalidCommand, "missing command_header section")
	}
	return header, nil
}

func (c *CommandSchema) validateSections(sections []Section, scratch *CommandScratch) ([]Section, []Section, error) {
	rules := c.ruleMap()
	var seen sectionSeenSet
	if scratch != nil && len(sections) > sectionSeenInlineCapacity {
		scratch.seenGeneration++
		if scratch.seenGeneration == 0 {
			clear(scratch.seenOverflow)
			scratch.seenGeneration = 1
		}
		seen.reuseOverflow(scratch.seenOverflow, scratch.seenGeneration)
	}
	var known []Section
	var ignored []Section
	if scratch == nil {
		known = make([]Section, 0, len(sections))
		ignored = make([]Section, 0)
	} else {
		known = scratch.Known[:0]
		ignored = scratch.Ignored[:0]
	}

	for _, section := range sections {
		if section.Flags&^knownSectionFlags != 0 {
			return nil, nil, protocolError(ErrUnsupportedFeature, "unknown section flags 0x%x", section.Flags&^knownSectionFlags)
		}
		rule, ok := rules[section.ID]
		if !ok {
			if section.Critical() {
				return nil, nil, protocolError(ErrUnsupportedFeature, "unknown critical section %d", section.ID)
			}
			ignored = append(ignored, section)
			continue
		}
		count := seen.add(section.ID)
		if !rule.Repeatable && count > 1 {
			return nil, nil, protocolError(ErrInvalidCommand, "command %s duplicate singleton section %s (%d)", c.Name, rule.Name, section.ID)
		}
		known = append(known, section)
	}

	for _, id := range c.requiredSections() {
		if seen.get(id) == 0 {
			rule := rules[id]
			return nil, nil, protocolError(ErrInvalidCommand, "command %s missing required section %s (%d)", c.Name, rule.Name, id)
		}
	}
	if c.RequiresIdempotency && seen.get(SectionIdempotencyKey) == 0 {
		return nil, nil, protocolError(ErrInvalidCommand, "command %s missing idempotency key", c.Name)
	}
	if c.RequiresCatalogGuard && seen.get(SectionExpectedCatalogVersion) == 0 {
		return nil, nil, protocolError(ErrInvalidCommand, "command %s missing catalog guard", c.Name)
	}
	if scratch != nil {
		scratch.Known = known
		scratch.Ignored = ignored
		if seen.overflow != nil {
			scratch.seenOverflow = seen.overflow
		}
	}
	return known, ignored, nil
}

func (c *CommandSchema) ruleMap() map[SectionID]SectionRule {
	if c.rules != nil {
		return c.rules
	}
	rules, _ := compileCommandRules(*c)
	return rules
}

func (c *CommandSchema) requiredSections() []SectionID {
	if c.required != nil {
		return c.required
	}
	_, required := compileCommandRules(*c)
	return required
}

func compileCommandRules(c CommandSchema) (map[SectionID]SectionRule, []SectionID) {
	rules := map[SectionID]SectionRule{
		SectionCommandHeader:     {ID: SectionCommandHeader, Name: "command_header", Required: true},
		SectionDeadline:          {ID: SectionDeadline, Name: "deadline"},
		SectionTraceContext:      {ID: SectionTraceContext, Name: "trace_context"},
		SectionAckPolicy:         {ID: SectionAckPolicy, Name: "ack_policy"},
		SectionConsistencyPolicy: {ID: SectionConsistencyPolicy, Name: "consistency_policy"},
		SectionIdempotencyKey:    {ID: SectionIdempotencyKey, Name: "idempotency_key", Deterministic: true},
		SectionChecksum:          {ID: SectionChecksum, Name: "checksum"},
		SectionCompression:       {ID: SectionCompression, Name: "compression"},
	}
	for _, rule := range c.Sections {
		rules[rule.ID] = rule
	}
	required := make([]SectionID, 0, len(rules))
	for _, rule := range rules {
		if rule.Required {
			required = append(required, rule.ID)
		}
	}
	sort.Slice(required, func(i, j int) bool { return required[i] < required[j] })
	return rules, required
}

const sectionSeenInlineCapacity = 64

type sectionSeenSet struct {
	ids        [sectionSeenInlineCapacity]SectionID
	counts     [sectionSeenInlineCapacity]int
	n          int
	overflow   map[SectionID]sectionSeenEntry
	generation uint64
}

type sectionSeenEntry struct {
	generation uint64
	count      int
}

func (s *sectionSeenSet) reuseOverflow(overflow map[SectionID]sectionSeenEntry, generation uint64) {
	if overflow == nil {
		return
	}
	s.overflow = overflow
	s.generation = generation
}

func (s *sectionSeenSet) add(id SectionID) int {
	if s.overflow != nil {
		entry := s.overflow[id]
		if entry.generation != s.generation {
			entry = sectionSeenEntry{generation: s.generation}
		}
		entry.count++
		s.overflow[id] = entry
		return entry.count
	}
	for i := 0; i < s.n; i++ {
		if s.ids[i] == id {
			s.counts[i]++
			return s.counts[i]
		}
	}
	if s.n < len(s.ids) {
		s.ids[s.n] = id
		s.counts[s.n] = 1
		s.n++
		return 1
	}
	s.overflow = make(map[SectionID]sectionSeenEntry, s.n+1)
	for i := 0; i < s.n; i++ {
		s.overflow[s.ids[i]] = sectionSeenEntry{generation: s.generation, count: s.counts[i]}
	}
	s.overflow[id] = sectionSeenEntry{generation: s.generation, count: 1}
	return 1
}

func (s *sectionSeenSet) get(id SectionID) int {
	if s.overflow != nil {
		entry := s.overflow[id]
		if entry.generation == s.generation {
			return entry.count
		}
		return 0
	}
	for i := 0; i < s.n; i++ {
		if s.ids[i] == id {
			return s.counts[i]
		}
	}
	return 0
}

func validSchemaSectionID(id SectionID) bool {
	if id >= CommandSpecificSectionStart {
		return true
	}
	switch id {
	case SectionDeadline,
		SectionTraceContext,
		SectionAckPolicy,
		SectionConsistencyPolicy,
		SectionIdempotencyKey,
		SectionChecksum,
		SectionCompression:
		return true
	default:
		return false
	}
}

func v1CommandSchemas() []CommandSchema {
	return []CommandSchema{
		{
			ID: CommandVectorPrepareV1, Version: 1, Name: "vector_prepare_v1",
			Kind: CommandKindMutation, Replicated: true, RequiresIdempotency: true, RequiresCatalogGuard: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true, Deterministic: true},
				{ID: SectionExpectedCatalogVersion, Name: "expected_catalog_version", Deterministic: true},
				{ID: SectionVectorPrepareV1, Name: "vector_prepare", Required: true, Deterministic: true},
			},
		},
		{
			ID: CommandSplitVectorInsertV1, Version: 1, Name: "split_vector_insert_v1",
			Kind: CommandKindMutation, Replicated: true, RequiresIdempotency: true, RequiresCatalogGuard: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true, Deterministic: true},
				{ID: SectionExpectedCatalogVersion, Name: "expected_catalog_version", Deterministic: true},
				{ID: SectionSplitVectorInsertV1, Name: "split_vector_insert", Required: true, Deterministic: true},
			},
		},
		{
			ID:                   CommandCreateCollection,
			Version:              1,
			Name:                 "create_collection",
			Kind:                 CommandKindMutation,
			AllowedCommandFlags:  CommandFlagOmitResponseMeta,
			Replicated:           true,
			RequiresIdempotency:  true,
			RequiresCatalogGuard: true,
			LocalOnly:            false,
			Sections: []SectionRule{
				{ID: SectionCollectionMeta, Name: "collection_meta", Required: true, Deterministic: true},
				{ID: SectionExpectedCatalogVersion, Name: "expected_catalog_version", Deterministic: true},
			},
		},
		{
			ID:        CommandListCollections,
			Version:   1,
			Name:      "list_collections",
			Kind:      CommandKindRead,
			LocalOnly: true,
		},
		{
			ID:                   CommandCreateIndex,
			Version:              1,
			Name:                 "create_index",
			Kind:                 CommandKindMutation,
			Replicated:           true,
			RequiresIdempotency:  true,
			RequiresCatalogGuard: true,
			LocalOnly:            false,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true, Deterministic: true},
				{ID: SectionIndexDefinition, Name: "index_definition", Required: true, Deterministic: true},
				{ID: SectionExpectedCatalogVersion, Name: "expected_catalog_version", Deterministic: true},
			},
		},
		{
			ID:      CommandListIndexes,
			Version: 1,
			Name:    "list_indexes",
			Kind:    CommandKindRead,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
			},
		},
		{
			ID:                   CommandDropIndex,
			Version:              1,
			Name:                 "drop_index",
			Kind:                 CommandKindMutation,
			Replicated:           true,
			RequiresIdempotency:  true,
			RequiresCatalogGuard: true,
			LocalOnly:            false,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true, Deterministic: true},
				{ID: SectionIndexName, Name: "index_name", Required: true, Deterministic: true},
				{ID: SectionExpectedCatalogVersion, Name: "expected_catalog_version", Deterministic: true},
			},
		},
		{
			ID:        CommandCreateVectorIndex,
			Version:   1,
			Name:      "create_vector_index",
			Kind:      CommandKindMutation,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
				{ID: SectionVectorIndexDefinition, Name: "vector_index_definition", Required: true},
				{ID: SectionExpectedCatalogVersion, Name: "expected_catalog_version"},
			},
		},
		{
			ID:        CommandDropVectorIndex,
			Version:   1,
			Name:      "drop_vector_index",
			Kind:      CommandKindMutation,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
				{ID: SectionIndexName, Name: "index_name", Required: true},
				{ID: SectionExpectedCatalogVersion, Name: "expected_catalog_version"},
			},
		},
		{
			ID:        CommandCreateTextIndex,
			Version:   1,
			Name:      "create_text_index",
			Kind:      CommandKindMutation,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
				{ID: SectionTextIndexDefinition, Name: "text_index_definition", Required: true},
				{ID: SectionExpectedCatalogVersion, Name: "expected_catalog_version"},
			},
		},
		{
			ID:        CommandDropTextIndex,
			Version:   1,
			Name:      "drop_text_index",
			Kind:      CommandKindMutation,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
				{ID: SectionIndexName, Name: "index_name", Required: true},
				{ID: SectionExpectedCatalogVersion, Name: "expected_catalog_version"},
			},
		},
		{
			ID:        CommandOpenCollection,
			Version:   1,
			Name:      "open_collection",
			Kind:      CommandKindRead,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
			},
		},
		{
			ID:        CommandCloseCollection,
			Version:   1,
			Name:      "close_collection",
			Kind:      CommandKindRead,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
			},
		},
		{
			ID:        CommandDropCollection,
			Version:   1,
			Name:      "drop_collection",
			Kind:      CommandKindMutation,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
				{ID: SectionAckPolicy, Name: "ack_policy"},
				{ID: SectionRetryWriteKey, Name: "retry_write_key"},
			},
		},
		{
			ID:        CommandDropCollectionsByPrefix,
			Version:   1,
			Name:      "drop_collections_by_prefix",
			Kind:      CommandKindMutation,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
				{ID: SectionAckPolicy, Name: "ack_policy"},
				{ID: SectionRetryWriteKey, Name: "retry_write_key"},
			},
		},
		{
			ID:                   CommandInsertBatch,
			Version:              1,
			Name:                 "insert_batch",
			Kind:                 CommandKindMutation,
			AllowedCommandFlags:  commandResponseShapingFlagsMask,
			Replicated:           true,
			RequiresIdempotency:  true,
			RequiresCatalogGuard: true,
			BenchmarkRequired:    true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true, Deterministic: true},
				{ID: SectionDocumentFormat, Name: "document_format", Required: true, Deterministic: true},
				{ID: SectionDocumentIDs, Name: "document_ids", Required: true, Deterministic: true},
				{ID: SectionDocuments, Name: "documents", Required: true, Deterministic: true},
				{ID: SectionTemplateRecords, Name: "template_records", Deterministic: true},
				{ID: SectionExpectedCatalogVersion, Name: "expected_catalog_version", Deterministic: true},
				{ID: SectionAckPolicy, Name: "ack_policy"},
				{ID: SectionRetryWriteKey, Name: "retry_write_key"},
			},
		},
		{
			ID:                   CommandReplaceBatch,
			Version:              1,
			Name:                 "replace_batch",
			Kind:                 CommandKindMutation,
			Replicated:           true,
			RequiresIdempotency:  true,
			RequiresCatalogGuard: true,
			BenchmarkRequired:    true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true, Deterministic: true},
				{ID: SectionDocumentFormat, Name: "document_format", Required: true, Deterministic: true},
				{ID: SectionDocumentIDs, Name: "document_ids", Required: true, Deterministic: true},
				{ID: SectionDocuments, Name: "documents", Required: true, Deterministic: true},
				{ID: SectionTemplateRecords, Name: "template_records", Deterministic: true},
				{ID: SectionExpectedCatalogVersion, Name: "expected_catalog_version", Deterministic: true},
				{ID: SectionReplacementMode, Name: "replacement_mode", Required: true, Deterministic: true},
				{ID: SectionColocatedVectorMutationScopeV1, Name: "colocated_vector_mutation_scope", Deterministic: true},
				{ID: SectionAckPolicy, Name: "ack_policy"},
				{ID: SectionRetryWriteKey, Name: "retry_write_key"},
			},
		},
		{
			ID:                   CommandDeleteBatch,
			Version:              1,
			Name:                 "delete_batch",
			Kind:                 CommandKindMutation,
			Replicated:           true,
			RequiresIdempotency:  true,
			RequiresCatalogGuard: true,
			BenchmarkRequired:    true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true, Deterministic: true},
				{ID: SectionDocumentIDs, Name: "document_ids", Required: true, Deterministic: true},
				{ID: SectionExpectedCatalogVersion, Name: "expected_catalog_version", Deterministic: true},
				{ID: SectionColocatedVectorMutationScopeV1, Name: "colocated_vector_mutation_scope", Deterministic: true},
				{ID: SectionAckPolicy, Name: "ack_policy"},
				{ID: SectionRetryWriteKey, Name: "retry_write_key"},
			},
		},
		{
			ID:                   CommandUpdateBSONSet,
			Version:              1,
			Name:                 "update_bson_set",
			Kind:                 CommandKindMutation,
			Replicated:           true,
			RequiresIdempotency:  true,
			RequiresCatalogGuard: true,
			BenchmarkRequired:    true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true, Deterministic: true},
				{ID: SectionDocumentIDs, Name: "document_ids", Required: true, Deterministic: true},
				{ID: SectionUpdateFieldNames, Name: "update_field_names", Required: true, Deterministic: true},
				{ID: SectionUpdateFieldValues, Name: "update_field_values", Required: true, Deterministic: true},
				{ID: SectionExpectedCatalogVersion, Name: "expected_catalog_version", Deterministic: true},
				{ID: SectionAckPolicy, Name: "ack_policy"},
				{ID: SectionRetryWriteKey, Name: "retry_write_key"},
			},
		},
		{
			ID:        CommandMutateDocuments,
			Version:   1,
			Name:      "mutate_documents",
			Kind:      CommandKindMutation,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
				{ID: SectionTier1Payload, Name: "tier1_payload", Required: true},
				{ID: SectionAckPolicy, Name: "ack_policy"},
				{ID: SectionRetryWriteKey, Name: "retry_write_key"},
			},
		},
		{
			ID:        CommandDeleteByFilter,
			Version:   1,
			Name:      "delete_by_filter",
			Kind:      CommandKindMutation,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
				{ID: SectionTier1Payload, Name: "tier1_payload", Required: true},
				{ID: SectionAckPolicy, Name: "ack_policy"},
				{ID: SectionRetryWriteKey, Name: "retry_write_key"},
			},
		},
		{
			ID:        CommandFindAndModify,
			Version:   1,
			Name:      "find_and_modify",
			Kind:      CommandKindMutation,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
				{ID: SectionTier1Payload, Name: "tier1_payload", Required: true},
				{ID: SectionAckPolicy, Name: "ack_policy"},
				{ID: SectionRetryWriteKey, Name: "retry_write_key"},
			},
		},
		{
			ID:        CommandFlushCollection,
			Version:   1,
			Name:      "flush_collection",
			Kind:      CommandKindMutation,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
				{ID: SectionAckPolicy, Name: "ack_policy"},
			},
		},
		{
			ID:        CommandFlushAll,
			Version:   1,
			Name:      "flush_all",
			Kind:      CommandKindMutation,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionAckPolicy, Name: "ack_policy"},
			},
		},
		{
			ID:        CommandCheckpoint,
			Version:   1,
			Name:      "checkpoint",
			Kind:      CommandKindMutation,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionAckPolicy, Name: "ack_policy"},
			},
		},
		{
			ID:                CommandGetMany,
			Version:           1,
			Name:              "get_many",
			Kind:              CommandKindRead,
			BenchmarkRequired: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
				{ID: SectionDocumentIDs, Name: "document_ids", Required: true},
			},
		},
		{
			ID: CommandGetMany, Version: 2, Name: "get_many", Kind: CommandKindRead, LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
				{ID: SectionDocumentIDs, Name: "document_ids", Required: true},
				{ID: SectionExpectedGeneration, Name: "expected_generation", Required: true},
				{ID: SectionDeadline, Name: "deadline", Required: true},
			},
		},
		{
			ID:                  CommandIndexLookup,
			Version:             1,
			Name:                "index_lookup",
			Kind:                CommandKindRead,
			AllowedCommandFlags: CommandFlagIncludeDocuments,
			BenchmarkRequired:   true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
				{ID: SectionIndexName, Name: "index_name", Required: true},
				{ID: SectionIndexValue, Name: "index_value", Required: true},
				{ID: SectionCursorLimits, Name: "cursor_limits"},
			},
		},
		{
			ID:                  CommandIndexRange,
			Version:             1,
			Name:                "index_range",
			Kind:                CommandKindRead,
			AllowedCommandFlags: CommandFlagIncludeDocuments,
			BenchmarkRequired:   true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
				{ID: SectionIndexName, Name: "index_name", Required: true},
				{ID: SectionIndexLowerBound, Name: "index_lower_bound"},
				{ID: SectionIndexUpperBound, Name: "index_upper_bound"},
				{ID: SectionCursorLimits, Name: "cursor_limits"},
			},
		},
		{
			ID:                CommandOpenScan,
			Version:           1,
			Name:              "open_scan",
			Kind:              CommandKindRead,
			BenchmarkRequired: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
				{ID: SectionCursorLimits, Name: "cursor_limits"},
				{ID: SectionTier1Payload, Name: "tier1_payload"},
			},
		},
		{
			ID:      CommandCursorNext,
			Version: 1,
			Name:    "cursor_next",
			Kind:    CommandKindRead,
			Sections: []SectionRule{
				{ID: SectionCursorRef, Name: "cursor_ref", Required: true},
				{ID: SectionCursorLimits, Name: "cursor_limits", Required: true},
			},
		},
		{
			ID:      CommandCursorClose,
			Version: 1,
			Name:    "cursor_close",
			Kind:    CommandKindRead,
			Sections: []SectionRule{
				{ID: SectionCursorRef, Name: "cursor_ref", Required: true},
			},
		},
		{
			ID:      CommandStats,
			Version: 1,
			Name:    "stats",
			Kind:    CommandKindRead,
		},
		{
			ID:        CommandDenseVectorSearch,
			Version:   DenseVectorSearchTypedVersion,
			Name:      "dense_vector_search",
			Kind:      CommandKindRead,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionDeadline, Name: "deadline", Required: true},
				{ID: SectionDenseSearchRequest, Name: "dense_search_request", Required: true},
			},
		},
		{
			ID:        CommandDenseVectorSearch,
			Version:   DenseVectorSearchTypedQuantizedVersion,
			Name:      "dense_vector_search",
			Kind:      CommandKindRead,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionDeadline, Name: "deadline", Required: true},
				{ID: SectionDenseSearchRequest, Name: "dense_search_request", Required: true},
				{ID: SectionDenseSearchQuantizedOptions, Name: "dense_search_quantized_options", Required: true},
			},
		},
		{
			ID:        CommandDenseVectorSearch,
			Version:   DenseVectorSearchNormalizedVersion,
			Name:      "dense_vector_search",
			Kind:      CommandKindRead,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionDeadline, Name: "deadline", Required: true},
				{ID: SectionDenseSearchRequest, Name: "dense_search_request", Required: true},
				{ID: SectionDenseSearchNormalizedOptions, Name: "dense_search_normalized_options", Required: true},
				{ID: SectionDenseSearchDiagnostics, Name: "dense_search_diagnostics"},
			},
		},
		{
			ID: CommandDenseVectorSearch, Version: DenseVectorSearchOrdinaryVersion,
			Name: "dense_vector_search", Kind: CommandKindRead, LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionDeadline, Name: "deadline", Required: true},
				{ID: SectionDenseSearchRequest, Name: "dense_search_request", Required: true},
			},
		},
		{
			ID: CommandTypedDocumentUpsert, Version: 1, Name: "typed_document_upsert", Kind: CommandKindMutation, LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionDeadline, Name: "deadline", Required: true},
				{ID: SectionDocumentIDs, Name: "document_ids", Required: true},
				{ID: SectionDocuments, Name: "documents", Required: true},
				{ID: SectionTypedUpsertRequest, Name: "typed_upsert_request", Required: true},
			},
		},
		{
			ID: CommandTypedSourceReplace, Version: 1, Name: "typed_source_replace", Kind: CommandKindMutation, LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionDeadline, Name: "deadline", Required: true},
				{ID: SectionDocumentIDs, Name: "document_ids", Required: true},
				{ID: SectionDocuments, Name: "documents", Required: true},
				{ID: SectionTypedUpsertRequest, Name: "typed_upsert_request", Required: true},
				{ID: SectionSourceDeleteIDs, Name: "source_delete_ids", Required: true},
			},
		},
		{
			ID: CommandTypedMetadataUpdate, Version: 1, Name: "typed_metadata_update", Kind: CommandKindMutation, LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionDeadline, Name: "deadline", Required: true},
				{ID: SectionTypedMetadataUpdateRequest, Name: "typed_metadata_update_request", Required: true},
			},
		},
		{
			ID:        CommandVectorStatus,
			Version:   1,
			Name:      "vector_status",
			Kind:      CommandKindRead,
			LocalOnly: true,
			Sections:  []SectionRule{{ID: SectionDeadline, Name: "deadline", Required: true}},
		},
		{
			ID:        CommandVectorSearchStrict,
			Version:   1,
			Name:      "vector_search_strict",
			Kind:      CommandKindRead,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionDeadline, Name: "deadline", Required: true},
				{ID: SectionVectorSearchRequest, Name: "vector_search_request", Required: true},
			},
		},
		{
			ID:        CommandVectorSearchFast,
			Version:   1,
			Name:      "vector_search_fast",
			Kind:      CommandKindRead,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionDeadline, Name: "deadline", Required: true},
				{ID: SectionVectorSearchRequest, Name: "vector_search_request", Required: true},
				{ID: SectionVectorFastOptions, Name: "vector_fast_options", Required: true},
			},
		},
		{
			ID:        CommandVectorPinSearchSnapshot,
			Version:   1,
			Name:      "vector_pin_search_snapshot",
			Kind:      CommandKindRead,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionDeadline, Name: "deadline", Required: true},
				{ID: SectionVectorPinOptions, Name: "vector_pin_options", Required: true},
			},
		},
		{
			ID:        CommandVectorSearchPinned,
			Version:   1,
			Name:      "vector_search_pinned",
			Kind:      CommandKindRead,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionDeadline, Name: "deadline", Required: true},
				{ID: SectionVectorSearchRequest, Name: "vector_search_request", Required: true},
			},
		},
		{
			ID:        CommandVectorClosePinnedSnapshot,
			Version:   1,
			Name:      "vector_close_pinned_snapshot",
			Kind:      CommandKindRead,
			LocalOnly: true,
			Sections:  []SectionRule{{ID: SectionDeadline, Name: "deadline", Required: true}},
		},
		{ID: CommandVectorReplace, Version: 1, Name: "vector_replace", Kind: CommandKindMutation, LocalOnly: true, Sections: []SectionRule{{ID: SectionVectorReplaceRequest, Name: "vector_replace_request", Required: true}, {ID: SectionDeadline, Name: "deadline", Required: true}}},
		{ID: CommandVectorDelete, Version: 1, Name: "vector_delete", Kind: CommandKindMutation, LocalOnly: true, Sections: []SectionRule{{ID: SectionVectorDeleteRequest, Name: "vector_delete_request", Required: true}, {ID: SectionDeadline, Name: "deadline", Required: true}}},

		{
			ID: CommandVectorInsert, Version: 1, Name: "vector_insert", Kind: CommandKindMutation, LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionDeadline, Name: "deadline", Required: true},
				{ID: SectionVectorInsertRequest, Name: "vector_insert_request", Required: true},
			},
		},
		{
			ID:        CommandCoveringIndexQuery,
			Version:   1,
			Name:      "covering_index_query",
			Kind:      CommandKindRead,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
				{ID: SectionTier1Payload, Name: "tier1_payload", Required: true},
			},
		},
		{
			ID:        CommandCountDocuments,
			Version:   1,
			Name:      "count_documents",
			Kind:      CommandKindRead,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
				{ID: SectionTier1Payload, Name: "tier1_payload", Required: true},
			},
		},
		{
			ID:        CommandDistinct,
			Version:   1,
			Name:      "distinct",
			Kind:      CommandKindRead,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
				{ID: SectionTier1Payload, Name: "tier1_payload", Required: true},
			},
		},
		{
			ID:        CommandEndRetrySessions,
			Version:   1,
			Name:      "end_retry_sessions",
			Kind:      CommandKindRead,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionTier1Payload, Name: "tier1_payload", Required: true},
			},
		},
		{
			ID:        CommandRenameCollection,
			Version:   1,
			Name:      "rename_collection",
			Kind:      CommandKindMutation,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionCollectionRef, Name: "collection_ref", Required: true},
				{ID: SectionTier1Payload, Name: "tier1_payload", Required: true},
				{ID: SectionAckPolicy, Name: "ack_policy"},
				{ID: SectionRetryWriteKey, Name: "retry_write_key"},
			},
		},
		{
			ID:        CommandBeginTxn,
			Version:   1,
			Name:      "begin_txn",
			Kind:      CommandKindControl,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionTxnPayload, Name: "txn_payload", Required: true},
			},
		},
		{
			ID:        CommandTxnGet,
			Version:   1,
			Name:      "txn_get",
			Kind:      CommandKindRead,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionTxnPayload, Name: "txn_payload", Required: true},
			},
		},
		{
			ID:        CommandTxnPut,
			Version:   1,
			Name:      "txn_put",
			Kind:      CommandKindControl,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionTxnPayload, Name: "txn_payload", Required: true},
			},
		},
		{
			ID:        CommandTxnDelete,
			Version:   1,
			Name:      "txn_delete",
			Kind:      CommandKindControl,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionTxnPayload, Name: "txn_payload", Required: true},
			},
		},
		{
			ID:        CommandTxnCommit,
			Version:   1,
			Name:      "txn_commit",
			Kind:      CommandKindControl,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionTxnPayload, Name: "txn_payload", Required: true},
			},
		},
		{
			ID:        CommandTxnAbort,
			Version:   1,
			Name:      "txn_abort",
			Kind:      CommandKindControl,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionTxnPayload, Name: "txn_payload", Required: true},
			},
		},
		{
			ID:        CommandWatchOpen,
			Version:   1,
			Name:      "watch_open",
			Kind:      CommandKindRead,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionWatchPayload, Name: "watch_payload", Required: true},
			},
		},
		{
			ID:        CommandWatchNext,
			Version:   1,
			Name:      "watch_next",
			Kind:      CommandKindRead,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionWatchPayload, Name: "watch_payload", Required: true},
			},
		},
		{
			ID:        CommandWatchClose,
			Version:   1,
			Name:      "watch_close",
			Kind:      CommandKindRead,
			LocalOnly: true,
			Sections: []SectionRule{
				{ID: SectionWatchPayload, Name: "watch_payload", Required: true},
			},
		},
	}
}
