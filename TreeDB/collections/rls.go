package collections

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync/atomic"

	"github.com/buger/jsonparser"
	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	// DefaultRLSTenantField is the default JSON/BSON document field used to
	// bind document ownership when RLSPolicy.TenantField is empty.
	DefaultRLSTenantField = "tenant_id"
)

var (
	// ErrNotFound is returned when a point lookup or targeted mutation cannot
	// locate a visible document (including when a document exists for another
	// tenant under RLS, so existence is not leaked).
	ErrNotFound = errors.New("collections: document not found")

	// ErrRLSDenied is returned when a write or mutation violates the
	// collection's Row-Level Security policy.
	ErrRLSDenied = errors.New("collections: row-level security denied")

	// ErrRLSMissingPrincipal is returned fail-closed when RLS is enabled on a
	// collection and the caller context lacks a valid Principal (or has an
	// empty TenantID without AllowBypass).
	ErrRLSMissingPrincipal = errors.New("collections: row-level security missing principal")

	errRLSHiddenTarget = errors.New("collections: rls hidden target")
)

// Principal identifies the authenticated caller bound to a request context for
// engine-level Row-Level Security enforcement.
type Principal struct {
	TenantID    string
	SubjectID   string
	Roles       []string
	AllowBypass bool
}

type rlsPrincipalContextKey struct{}

// WithPrincipal returns a derived context carrying p for RLS enforcement.
func WithPrincipal(ctx context.Context, p Principal) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, rlsPrincipalContextKey{}, p)
}

// PrincipalFromContext extracts the RLS Principal bound to ctx, if any.
func PrincipalFromContext(ctx context.Context) (Principal, bool) {
	if ctx == nil {
		return Principal{}, false
	}
	p, ok := ctx.Value(rlsPrincipalContextKey{}).(Principal)
	return p, ok
}

// RLSPolicy configures engine-level Row-Level Security on a Collection.
type RLSPolicy struct {
	Enabled       bool
	TenantField   string
	ReadPredicate func(ctx context.Context, p Principal, doc []byte) (bool, error)
	WriteCheck    func(ctx context.Context, p Principal, doc []byte) error
	FailClosed    bool
}

// EffectiveTenantField returns TenantField or DefaultRLSTenantField when unset.
func (p RLSPolicy) EffectiveTenantField() string {
	if p.TenantField != "" {
		return p.TenantField
	}
	return DefaultRLSTenantField
}

func normalizeRLSPolicy(policy RLSPolicy) RLSPolicy {
	if !policy.Enabled {
		return RLSPolicy{}
	}
	if policy.TenantField == "" {
		policy.TenantField = DefaultRLSTenantField
	}
	// FailClosed is always enforced when Enabled is true.
	policy.FailClosed = true
	return policy
}

type rlsPolicySlot struct {
	enabled atomic.Bool
	policy  atomic.Pointer[RLSPolicy]
}

func (s *rlsPolicySlot) store(policy RLSPolicy) {
	norm := normalizeRLSPolicy(policy)
	s.policy.Store(&norm)
	s.enabled.Store(norm.Enabled)
}

func (s *rlsPolicySlot) load() RLSPolicy {
	if !s.enabled.Load() {
		return RLSPolicy{}
	}
	p := s.policy.Load()
	if p == nil {
		return RLSPolicy{}
	}
	return *p
}

// SetCollectionRLSPolicy sets the RLS policy for a named collection on this
// manager. All existing and future Collection handles for that name observe
// the updated policy immediately.
func (m *CollectionManager) SetCollectionRLSPolicy(name string, policy RLSPolicy) {
	if m == nil || name == "" {
		return
	}
	norm := normalizeRLSPolicy(policy)
	m.rlsMu.Lock()
	if m.rlsPolicies == nil {
		m.rlsPolicies = make(map[string]*rlsPolicySlot)
	}
	slot, ok := m.rlsPolicies[name]
	if !ok {
		slot = &rlsPolicySlot{}
		m.rlsPolicies[name] = slot
	}
	slot.store(norm)
	anyEnabled := false
	for _, s := range m.rlsPolicies {
		if s.enabled.Load() {
			anyEnabled = true
			break
		}
	}
	m.rlsAnyEnabled.Store(anyEnabled)
	m.rlsMu.Unlock()
}

// CollectionRLSPolicy returns the effective RLS policy for a named collection.
func (m *CollectionManager) CollectionRLSPolicy(name string) RLSPolicy {
	if m == nil || name == "" || !m.rlsAnyEnabled.Load() {
		return RLSPolicy{}
	}
	m.rlsMu.RLock()
	slot := m.rlsPolicies[name]
	m.rlsMu.RUnlock()
	if slot == nil {
		return RLSPolicy{}
	}
	return slot.load()
}

func (m *CollectionManager) rlsEnabledForCollection(name string) bool {
	if m == nil || name == "" || !m.rlsAnyEnabled.Load() {
		return false
	}
	m.rlsMu.RLock()
	slot := m.rlsPolicies[name]
	m.rlsMu.RUnlock()
	return slot != nil && slot.enabled.Load()
}

func (m *CollectionManager) rlsEnabledForScope(exact, prefix string) bool {
	if m == nil || !m.rlsAnyEnabled.Load() {
		return false
	}
	m.rlsMu.RLock()
	defer m.rlsMu.RUnlock()
	if exact != "" {
		slot := m.rlsPolicies[exact]
		return slot != nil && slot.enabled.Load()
	}
	for name, slot := range m.rlsPolicies {
		if !slot.enabled.Load() {
			continue
		}
		if prefix == "" || strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

// SetRLSPolicy configures engine-level Row-Level Security for this collection.
// It is safe for concurrent use.
func (c *Collection) SetRLSPolicy(policy RLSPolicy) {
	if c == nil {
		return
	}
	if c.manager != nil && c.name != "" {
		c.manager.SetCollectionRLSPolicy(c.name, policy)
		return
	}
	c.rlsLocal.store(policy)
}

// RLSPolicy returns the current RLSPolicy configured on this collection.
func (c *Collection) RLSPolicy() RLSPolicy {
	if c == nil {
		return RLSPolicy{}
	}
	if c.manager != nil && c.name != "" {
		return c.manager.CollectionRLSPolicy(c.name)
	}
	return c.rlsLocal.load()
}

// RLSEnabled reports whether Row-Level Security is currently enabled on this
// collection. When false, callers incur only a single atomic load with zero
// allocations.
func (c *Collection) RLSEnabled() bool {
	if c == nil {
		return false
	}
	if c.manager != nil && c.name != "" {
		if !c.manager.rlsAnyEnabled.Load() {
			return false
		}
		return c.manager.rlsEnabledForCollection(c.name)
	}
	return c.rlsLocal.enabled.Load()
}

// ResolveRLSPrincipal validates the caller's RLS Principal from ctx.
// When RLS is disabled or p.AllowBypass is true, bypass is true and err is nil.
// When RLS is enabled and the principal is missing or has an empty TenantID
// without AllowBypass, ErrRLSMissingPrincipal is returned fail-closed.
func (c *Collection) ResolveRLSPrincipal(ctx context.Context) (p Principal, policy RLSPolicy, bypass bool, err error) {
	if !c.RLSEnabled() {
		return Principal{}, RLSPolicy{}, true, nil
	}
	policy = c.RLSPolicy()
	if !policy.Enabled {
		return Principal{}, RLSPolicy{}, true, nil
	}
	p, ok := PrincipalFromContext(ctx)
	if !ok {
		return Principal{}, policy, false, ErrRLSMissingPrincipal
	}
	if p.AllowBypass {
		return p, policy, true, nil
	}
	if p.TenantID == "" {
		return Principal{}, policy, false, ErrRLSMissingPrincipal
	}
	return p, policy, false, nil
}

func (c *Collection) rlsDocFormat() DocumentFormat {
	if c == nil {
		return ""
	}
	if meta := c.meta.Load(); meta != nil {
		return normalizedDocumentFormat(meta.Options.DocumentFormat)
	}
	return ""
}

// CheckRLSRead evaluates the RLS read policy against doc for principal p.
func (c *Collection) CheckRLSRead(ctx context.Context, p Principal, policy RLSPolicy, doc []byte) (bool, error) {
	return c.checkRLSReadWithMaterializer(ctx, p, policy, c.rlsDocFormat(), doc, nil, nil)
}

func (c *Collection) checkRLSReadWithMaterializer(
	ctx context.Context,
	p Principal,
	policy RLSPolicy,
	format DocumentFormat,
	doc []byte,
	mat *StoredDocumentJSONMaterializer,
	jsonScratch *[]byte,
) (bool, error) {
	if !policy.Enabled || p.AllowBypass {
		return true, nil
	}
	evalDoc, evalFormat, err := c.materializeRLSDoc(doc, format, mat, jsonScratch)
	if err != nil {
		return false, err
	}
	return checkRLSDocRead(ctx, p, policy, evalFormat, evalDoc)
}

func checkRLSDocRead(ctx context.Context, p Principal, policy RLSPolicy, format DocumentFormat, doc []byte) (bool, error) {
	if !policy.Enabled || p.AllowBypass {
		return true, nil
	}
	if hasTemplateV1Magic(doc, templateV1InputMagic) {
		jsonDoc, err := materializeTemplateV1InputEnvelopeJSON(doc)
		if err != nil {
			return false, err
		}
		doc = jsonDoc
		format = DocumentFormatJSON
	}
	if policy.ReadPredicate != nil {
		return policy.ReadPredicate(ctx, p, doc)
	}
	tenantVal, ok := extractRLSTenantValue(doc, format, policy.EffectiveTenantField())
	return ok && tenantVal == p.TenantID, nil
}

// CheckRLSWrite evaluates the RLS write policy against doc for principal p.
func (c *Collection) CheckRLSWrite(ctx context.Context, p Principal, policy RLSPolicy, doc []byte) error {
	return c.checkRLSWriteWithMaterializer(ctx, p, policy, c.rlsDocFormat(), doc, nil, nil)
}

func (c *Collection) checkRLSWriteWithMaterializer(
	ctx context.Context,
	p Principal,
	policy RLSPolicy,
	format DocumentFormat,
	doc []byte,
	mat *StoredDocumentJSONMaterializer,
	jsonScratch *[]byte,
) error {
	if !policy.Enabled || p.AllowBypass {
		return nil
	}
	evalDoc, evalFormat, err := c.materializeRLSDoc(doc, format, mat, jsonScratch)
	if err != nil {
		return err
	}
	if policy.WriteCheck != nil {
		return policy.WriteCheck(ctx, p, evalDoc)
	}
	tenantVal, ok := extractRLSTenantValue(evalDoc, evalFormat, policy.EffectiveTenantField())
	if !ok || tenantVal != p.TenantID {
		return ErrRLSDenied
	}
	return nil
}

func (c *Collection) materializeRLSDoc(
	doc []byte,
	format DocumentFormat,
	mat *StoredDocumentJSONMaterializer,
	jsonScratch *[]byte,
) ([]byte, DocumentFormat, error) {
	if len(doc) == 0 {
		return doc, format, nil
	}
	if hasTemplateV1Magic(doc, templateV1InputMagic) {
		jsonDoc, err := materializeTemplateV1InputEnvelopeJSON(doc)
		if err != nil {
			return nil, "", err
		}
		return jsonDoc, DocumentFormatJSON, nil
	}
	if format == DocumentFormatTemplateV1 || hasTemplateV1Magic(doc, templateV1StoredMagic) {
		if !hasTemplateV1Magic(doc, templateV1StoredMagic) {
			return doc, DocumentFormatJSON, nil
		}
		if mat != nil {
			var dst []byte
			if jsonScratch != nil {
				dst = (*jsonScratch)[:0]
			}
			raw, err := mat.MaterializeJSONInto(dst, doc)
			if err != nil {
				return nil, "", err
			}
			if jsonScratch != nil {
				*jsonScratch = raw
			}
			return raw, DocumentFormatJSON, nil
		}
		if c == nil {
			return nil, "", errCollectionNil
		}
		oneShot, err := c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return nil, "", err
		}
		defer func() { _ = oneShot.Close() }()
		raw, err := oneShot.MaterializeJSONInto(nil, doc)
		if err != nil {
			return nil, "", err
		}
		return raw, DocumentFormatJSON, nil
	}
	return doc, format, nil
}

func materializeTemplateV1InputEnvelopeJSON(doc []byte) ([]byte, error) {
	parsed, err := parseTemplateV1InsertEnvelope(doc)
	if err != nil {
		return nil, err
	}
	mem := &templateV1MemoryResolver{
		templatesByID:   make(map[uint64]*templateV1Template, len(parsed.records)),
		templatesByHash: make(map[[32]byte]*templateV1Template, len(parsed.records)),
	}
	for i, rec := range parsed.records {
		if rec.tpl == nil {
			return nil, errors.New("collections: malformed template-v1 template record")
		}
		tpl := &templateV1Template{
			id:     uint64(i + 1),
			hash:   rec.hash,
			fields: rec.tpl.fields,
		}
		if err := mem.addTemplate(tpl); err != nil {
			return nil, err
		}
	}
	stored, err := convertTemplateV1InsertDocumentToStored(doc[parsed.hashDocumentOffset:], mem)
	if err != nil {
		return nil, err
	}
	return appendTemplateV1StoredDocumentJSON(nil, stored, mem)
}

func looksLikeBSONDoc(doc []byte) bool {
	if len(doc) < 5 {
		return false
	}
	// JSON objects begin with '{' (possibly preceded by ASCII whitespace).
	for _, b := range doc {
		switch b {
		case ' ', '\t', '\n', '\r':
			continue
		case '{':
			return false
		default:
			// Check BSON 4-byte little-endian document length + trailing NUL.
			size := int(uint32(doc[0]) | uint32(doc[1])<<8 | uint32(doc[2])<<16 | uint32(doc[3])<<24)
			return size == len(doc) && doc[len(doc)-1] == 0
		}
	}
	return false
}

func extractRLSTenantValue(doc []byte, format DocumentFormat, field string) (string, bool) {
	if len(doc) == 0 || field == "" {
		return "", false
	}
	isBSON := format == DocumentFormatBSON || (format == "" && looksLikeBSONDoc(doc))
	if isBSON {
		return extractRLSTenantValueBSON(doc, field)
	}
	if v, ok := extractRLSTenantValueJSON(doc, field); ok {
		return v, true
	}
	// Fallback: if format was not explicitly BSON (e.g. mixed/uninitialized handle)
	// and payload is BSON, try BSON lookup.
	if format != DocumentFormatJSON && looksLikeBSONDoc(doc) {
		return extractRLSTenantValueBSON(doc, field)
	}
	return "", false
}

func extractRLSTenantValueBSON(doc []byte, field string) (string, bool) {
	var (
		rv  bson.RawValue
		err error
	)
	if strings.IndexByte(field, '.') < 0 {
		rv, err = bson.Raw(doc).LookupErr(field)
	} else {
		rv, err = bson.Raw(doc).LookupErr(strings.Split(field, ".")...)
	}
	if err != nil || rv.Type != bson.TypeString {
		return "", false
	}
	return rv.StringValue(), true
}

func extractRLSTenantValueJSON(doc []byte, field string) (string, bool) {
	var (
		val      []byte
		dataType jsonparser.ValueType
		err      error
	)
	if strings.IndexByte(field, '.') < 0 {
		val, dataType, _, err = jsonparser.Get(doc, field)
	} else {
		val, dataType, _, err = jsonparser.Get(doc, strings.Split(field, ".")...)
	}
	if err != nil || dataType != jsonparser.String {
		return "", false
	}
	if bytes.IndexByte(val, '\\') >= 0 {
		unescaped, err := jsonparser.Unescape(val, nil)
		if err != nil {
			return "", false
		}
		return string(unescaped), true
	}
	return string(val), true
}

func (c *Collection) getUnchecked(documentID []byte) ([]byte, error) {
	out, found, err := c.getIntoUnchecked(documentID, nil)
	if err != nil || !found {
		return nil, err
	}
	if len(out) == 0 {
		return []byte{}, nil
	}
	if cap(out) == len(out) {
		return out, nil
	}
	owned := make([]byte, len(out))
	copy(owned, out)
	return owned, nil
}

// GetIntoWithFormatContext reads one document by primary ID into dst while
// enforcing Row-Level Security using the Principal in ctx. When RLS is
// disabled, this delegates directly to GetIntoWithFormat with zero overhead.
// When RLS is enabled, missing principals return ErrRLSMissingPrincipal, and
// cross-tenant documents return (dst[:0], "", false, nil) so callers treat them
// identically to missing rows.
func (c *Collection) GetIntoWithFormatContext(ctx context.Context, documentID []byte, dst []byte) ([]byte, DocumentFormat, bool, error) {
	if !c.RLSEnabled() {
		return c.GetIntoWithFormat(documentID, dst)
	}
	p, policy, bypass, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return dst[:0], "", false, err
	}
	var (
		val   []byte
		fmtID DocumentFormat
		found bool
	)
	// Read into a private buffer for non-bypass callers so unauthorized document
	// bytes are never written into caller-owned dst backing arrays.
	readDst := dst
	if !bypass {
		readDst = nil
	}
	if c != nil && c.nativeJSON != nil {
		val, fmtID, found, err = c.nativeGetIntoWithFormat(documentID, readDst)
	} else {
		val, found, err = c.getIntoUnchecked(documentID, readDst)
		if err == nil {
			fmtID = c.currentMeta().Options.DocumentFormat
		}
	}
	if err != nil || !found {
		if !bypass {
			return dst[:0], fmtID, found, err
		}
		return val, fmtID, found, err
	}
	if !bypass {
		allowed, checkErr := c.checkRLSReadWithMaterializer(ctx, p, policy, normalizedDocumentFormat(fmtID), val, nil, nil)
		if checkErr != nil {
			return dst[:0], "", false, checkErr
		}
		if !allowed {
			return dst[:0], "", false, nil
		}
		val = append(dst[:0], val...)
	}
	return val, fmtID, true, nil
}

// GetContext reads a document by ID while enforcing Row-Level Security using
// the Principal in ctx. When RLS is disabled, this delegates directly to Get
// with zero extra overhead. When RLS is enabled, missing principals return
// ErrRLSMissingPrincipal, and missing or cross-tenant documents return
// ErrNotFound so document existence is never leaked.
func (c *Collection) GetContext(ctx context.Context, documentID []byte) ([]byte, error) {
	if !c.RLSEnabled() {
		return c.Get(documentID)
	}
	p, policy, bypass, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return nil, err
	}
	out, found, err := c.getIntoUnchecked(documentID, nil)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, ErrNotFound
	}
	if !bypass {
		allowed, err := c.CheckRLSRead(ctx, p, policy, out)
		if err != nil {
			return nil, err
		}
		if !allowed {
			return nil, ErrNotFound
		}
	}
	if len(out) == 0 {
		return []byte{}, nil
	}
	if cap(out) == len(out) {
		return out, nil
	}
	owned := make([]byte, len(out))
	copy(owned, out)
	return owned, nil
}

// InsertContext inserts a document while enforcing Row-Level Security using
// the Principal in ctx.
func (c *Collection) InsertContext(ctx context.Context, id, document []byte) ([]byte, error) {
	if !c.RLSEnabled() {
		return c.Insert(id, document)
	}
	p, policy, bypass, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return nil, err
	}
	if !bypass {
		if err := c.CheckRLSWrite(ctx, p, policy, document); err != nil {
			return nil, err
		}
	}
	return c.insertUnchecked(id, document)
}

// InsertBatchContext inserts a batch of documents while enforcing Row-Level
// Security. Every document is validated before mutating storage so a single
// unauthorized document rejects the entire batch atomically.
func (c *Collection) InsertBatchContext(ctx context.Context, ids, documents [][]byte) ([][]byte, error) {
	if !c.RLSEnabled() {
		return c.InsertBatch(ids, documents)
	}
	p, policy, bypass, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return nil, err
	}
	if !bypass {
		for _, doc := range documents {
			if err := c.CheckRLSWrite(ctx, p, policy, doc); err != nil {
				return nil, err
			}
		}
	}
	return c.insertBatchUnchecked(ids, documents)
}

// ReplaceContext replaces an existing document by ID while enforcing RLS on
// both the existing stored document (ReadPredicate) and the replacement
// document (WriteCheck).
func (c *Collection) ReplaceContext(ctx context.Context, documentID, document []byte) (bool, error) {
	if !c.RLSEnabled() {
		return c.Replace(documentID, document)
	}
	p, policy, bypass, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return false, err
	}
	if bypass {
		matched, _, err := c.updateWithChangeOpUnchecked(documentID, func(current []byte) ([]byte, bool, error) {
			if bytes.Equal(current, document) {
				return current, false, nil
			}
			return document, true, nil
		}, ChangeOpReplace, document)
		return matched, err
	}
	if err := c.CheckRLSWrite(ctx, p, policy, document); err != nil {
		return false, err
	}
	format := c.rlsDocFormat()
	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return false, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	matched, _, err := c.updateWithChangeOpUnchecked(documentID, func(current []byte) ([]byte, bool, error) {
		allowed, err := c.checkRLSReadWithMaterializer(ctx, p, policy, format, current, mat, &jsonScratch)
		if err != nil {
			return nil, false, err
		}
		if !allowed {
			return nil, false, errRLSHiddenTarget
		}
		if bytes.Equal(current, document) {
			return current, false, nil
		}
		return document, true, nil
	}, ChangeOpReplace, document)
	if errors.Is(err, errRLSHiddenTarget) {
		return false, nil
	}
	return matched, err
}

// UpdateContext updates an existing document by ID while enforcing RLS: the
// existing stored document must satisfy ReadPredicate before update is invoked,
// and any modified replacement must satisfy WriteCheck before commit.
func (c *Collection) UpdateContext(ctx context.Context, documentID []byte, update func(current []byte) (replacement []byte, changed bool, err error)) (bool, bool, error) {
	if !c.RLSEnabled() {
		return c.Update(documentID, update)
	}
	p, policy, bypass, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return false, false, err
	}
	if bypass {
		return c.updateWithChangeOpUnchecked(documentID, update, ChangeOpUpdate, nil)
	}
	if update == nil {
		return false, false, errors.New("collections: update callback is nil")
	}
	format := c.rlsDocFormat()
	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return false, false, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	matched, modified, err := c.updateWithChangeOpUnchecked(documentID, func(current []byte) ([]byte, bool, error) {
		allowed, err := c.checkRLSReadWithMaterializer(ctx, p, policy, format, current, mat, &jsonScratch)
		if err != nil {
			return nil, false, err
		}
		if !allowed {
			return nil, false, errRLSHiddenTarget
		}
		replacement, changed, err := update(current)
		if err != nil || !changed {
			return replacement, changed, err
		}
		if err := c.checkRLSWriteWithMaterializer(ctx, p, policy, format, replacement, mat, &jsonScratch); err != nil {
			return nil, false, err
		}
		return replacement, true, nil
	}, ChangeOpUpdate, nil)
	if errors.Is(err, errRLSHiddenTarget) {
		return false, false, nil
	}
	return matched, modified, err
}

// DeleteContext deletes a document by ID while enforcing RLS ReadPredicate
// against the existing stored document.
func (c *Collection) DeleteContext(ctx context.Context, documentID []byte) error {
	if !c.RLSEnabled() {
		return c.Delete(documentID)
	}
	_, err := c.DeleteDocumentContext(ctx, documentID)
	return err
}

// DeleteDocumentContext removes a document by ID while enforcing RLS
// ReadPredicate against the existing stored document before deletion.
func (c *Collection) DeleteDocumentContext(ctx context.Context, documentID []byte) (bool, error) {
	if !c.RLSEnabled() {
		return c.DeleteDocument(documentID)
	}
	p, policy, bypass, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return false, err
	}
	if bypass {
		return c.deleteDocumentIfUnchecked(documentID, nil)
	}
	format := c.rlsDocFormat()
	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return false, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	deleted, err := c.deleteDocumentIfUnchecked(documentID, func(current []byte) (bool, error) {
		allowed, err := c.checkRLSReadWithMaterializer(ctx, p, policy, format, current, mat, &jsonScratch)
		if err != nil {
			return false, err
		}
		if !allowed {
			return false, errRLSHiddenTarget
		}
		return true, nil
	})
	if errors.Is(err, errRLSHiddenTarget) {
		return false, nil
	}
	return deleted, err
}

// DeleteBatchContext deletes a batch of documents while enforcing RLS
// ReadPredicate on every existing document before removing it.
func (c *Collection) DeleteBatchContext(ctx context.Context, documentIDs [][]byte) (int, error) {
	if !c.RLSEnabled() {
		return c.DeleteBatch(documentIDs)
	}
	p, policy, bypass, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return 0, err
	}
	if bypass {
		// Use the predicate batch-delete path so preimages are captured for
		// authorized tenant ChangeStream subscribers even on bypass deletes.
		return c.deleteBatchUncheckedWithPredicate(documentIDs, func([]byte) (bool, error) {
			return true, nil
		})
	}
	format := c.rlsDocFormat()
	var mat *StoredDocumentJSONMaterializer
	if format == DocumentFormatTemplateV1 {
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return 0, err
		}
		defer func() { _ = mat.Close() }()
	}
	var jsonScratch []byte
	return c.deleteBatchUncheckedWithPredicate(documentIDs, func(current []byte) (bool, error) {
		allowed, err := c.checkRLSReadWithMaterializer(ctx, p, policy, format, current, mat, &jsonScratch)
		if err != nil {
			return false, err
		}
		if !allowed {
			return false, ErrNotFound
		}
		return true, nil
	})
}

// SearchVectorIndexContext runs SearchVectorIndex with ctx bound for RLS.
func (c *Collection) SearchVectorIndexContext(ctx context.Context, opts VectorIndexSearchOptions) (VectorIndexSearchResponse, error) {
	opts.Context = ctx
	return c.SearchVectorIndex(opts)
}

// SearchVectorsExactContext runs SearchVectorsExact while enforcing RLS from ctx.
func (c *Collection) SearchVectorsExactContext(ctx context.Context, query []float32, opts VectorSearchOptions) ([]VectorSearchResult, error) {
	if !c.RLSEnabled() {
		return c.SearchVectorsExact(query, opts)
	}
	p, policy, bypass, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return nil, err
	}
	if !bypass {
		userFilter := opts.Filter
		opts.Filter = func(rec DocumentRecord) (bool, error) {
			allowed, err := c.CheckRLSRead(ctx, p, policy, rec.Document)
			if err != nil || !allowed {
				return false, err
			}
			if userFilter != nil {
				return userFilter(rec)
			}
			return true, nil
		}
	}
	return c.searchVectorsExactWithRead(query, opts, nil)
}

// SearchTextContext runs SearchText while enforcing RLS from ctx.
func (c *Collection) SearchTextContext(ctx context.Context, opts TextSearchOptions) (TextSearchResponse, error) {
	if !c.RLSEnabled() {
		return c.SearchText(opts)
	}
	p, policy, bypass, err := c.ResolveRLSPrincipal(ctx)
	if err != nil {
		return TextSearchResponse{}, err
	}
	if bypass {
		return c.searchTextUnchecked(opts)
	}
	// Build the RLS-visible document ID set and apply it inside text search
	// before TopK truncation so foreign documents never crowd out owned hits.
	allowedSet, err := c.buildRLSAllowedDocIDSet(ctx, p, policy, nil)
	if err != nil {
		return TextSearchResponse{}, err
	}
	wantDocs := opts.IncludeDocuments
	fetchOpts := opts
	fetchOpts.IncludeDocuments = true
	rlsIDs := sortedScalarIDs(&allowedSet)
	fetchOpts.textV2AllowedIDs = rlsIDs
	fetchOpts.rlsAllowedIDs = rlsIDs
	resp, err := c.searchTextUnchecked(fetchOpts)
	if err != nil {
		return resp, err
	}
	filtered := make([]TextSearchResult, 0, len(resp.Results))
	projected := len(opts.DocumentFetchOptions.IncludePaths) > 0 || len(opts.DocumentFetchOptions.ExcludePaths) > 0
	var scratch []byte
	for _, r := range resp.Results {
		doc := r.Document
		if projected || len(doc) == 0 {
			fetched, found, getErr := c.getIntoUnchecked(r.DocumentID, scratch[:0])
			if getErr != nil {
				return TextSearchResponse{}, getErr
			}
			scratch = fetched
			if !found {
				continue
			}
			doc = fetched
		}
		allowed, checkErr := c.CheckRLSRead(ctx, p, policy, doc)
		if checkErr != nil {
			return TextSearchResponse{}, checkErr
		}
		if !allowed {
			continue
		}
		if !wantDocs {
			r.Document = nil
		}
		r.Rank = len(filtered) + 1
		filtered = append(filtered, r)
	}
	resp.Results = filtered
	return resp, nil
}

// buildRLSAllowedDocIDSet computes the sorted set of document IDs visible to
// principal p under policy. If candidateSet != nil, only IDs in candidateSet
// are evaluated (returning the intersection of candidateSet and RLS-visible IDs).
func (c *Collection) buildRLSAllowedDocIDSet(ctx context.Context, p Principal, policy RLSPolicy, candidateSet *SortedDocIDSet) (SortedDocIDSet, error) {
	if candidateSet != nil {
		if len(candidateSet.IDs) == 0 {
			return SortedDocIDSet{}, nil
		}
		allowedIDs := make([][]byte, 0, len(candidateSet.IDs))
		var scratch []byte
		for _, id := range candidateSet.IDs {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return SortedDocIDSet{}, err
				}
			}
			doc, found, err := c.getIntoUnchecked(id, scratch[:0])
			if err != nil {
				return SortedDocIDSet{}, err
			}
			scratch = doc
			if !found {
				continue
			}
			ok, err := c.CheckRLSRead(ctx, p, policy, doc)
			if err != nil {
				return SortedDocIDSet{}, err
			}
			if ok {
				allowedIDs = append(allowedIDs, bytes.Clone(id))
			}
		}
		return NewSortedDocIDSet(allowedIDs), nil
	}

	// Fast path: when using default equality on TenantField and a complete
	// single-field string secondary index covers TenantField, use
	// EvaluateIndexPredicate directly.
	if policy.ReadPredicate == nil {
		tenantField := policy.EffectiveTenantField()
		meta := c.MetaView()
		for _, idx := range meta.Indexes {
			if idx.PartialFilter != nil || idx.Sparse || shouldDedupeIndexDocumentIDs(idx, meta.Options) || len(idx.Components) > 1 {
				continue
			}
			firstField := idx.Field
			if len(idx.Components) == 1 {
				firstField = idx.Components[0].Field
			}
			if firstField == tenantField && idx.ValueType == IndexValueString {
				set, err := c.evaluateIndexPredicateUnchecked(ctx, IndexedScalarPredicate{
					IndexName: idx.Name,
					Op:        IndexedPredicateEq,
					Value:     p.TenantID,
				})
				if err == nil {
					return set, nil
				}
			}
		}
	}

	// General fallback: scan live documents and collect RLS-eligible IDs.
	var allowedIDs [][]byte
	var mat *StoredDocumentJSONMaterializer
	var err error
	if c.rlsDocFormat() == DocumentFormatTemplateV1 {
		mat, err = c.NewStoredDocumentJSONMaterializer()
		if err != nil {
			return SortedDocIDSet{}, err
		}
		defer mat.Close()
	}
	var matBuf []byte
	_, scanErr := c.scanBorrowedDocumentsFunc(nil, maxCollectionInt, func(rec BorrowedDocumentRecord) (bool, error) {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		doc := rec.Document
		if mat != nil {
			var matErr error
			matBuf, matErr = mat.MaterializeJSONInto(matBuf[:0], doc)
			if matErr != nil {
				return false, matErr
			}
			doc = matBuf
		}
		ok, err := c.CheckRLSRead(ctx, p, policy, doc)
		if err != nil {
			return false, err
		}
		if ok {
			allowedIDs = append(allowedIDs, bytes.Clone(rec.ID))
		}
		return true, nil
	})
	if scanErr != nil {
		return SortedDocIDSet{}, scanErr
	}
	return NewSortedDocIDSet(allowedIDs), nil
}
