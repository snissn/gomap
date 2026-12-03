package mongogateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/snissn/gomap/TreeDB/collections"
	"github.com/snissn/gomap/TreeDB/mongo_gateway/wire"
	"github.com/snissn/gomap/TreeDB/query"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/x/bsonx/bsoncore"
)

var (
	errAggregateUnauthorized = errors.New("not authorized for $lookup foreign collection")
)

type aggregateUnauthorizedError struct {
	db         string
	collection string
}

func (e aggregateUnauthorizedError) Error() string {
	return fmt.Sprintf("not authorized on %s.%s to execute $lookup", e.db, e.collection)
}

func (e aggregateUnauthorizedError) Is(target error) bool {
	return target == errAggregateUnauthorized
}

// aggregateBSONScratchPool pools raw BSON encoding buffers for zero-bson.M row encoding.
var aggregateBSONScratchPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 512)
		return &b
	},
}

func acquireAggregateBSONScratch() *[]byte {
	p := aggregateBSONScratchPool.Get().(*[]byte)
	*p = (*p)[:0]
	return p
}

func releaseAggregateBSONScratch(p *[]byte) {
	if p == nil {
		return
	}
	if cap(*p) > 256*1024 {
		return
	}
	*p = (*p)[:0]
	aggregateBSONScratchPool.Put(p)
}

type mongoAggregateGroupIDKind uint8

const (
	groupIDNone mongoAggregateGroupIDKind = iota
	groupIDNull
	groupIDSingle
	groupIDComposite
	groupIDConst
)

type mongoAggregateOutputMode uint8

const (
	aggOutputFullDoc mongoAggregateOutputMode = iota
	aggOutputProjection
	aggOutputGroup
	aggOutputCount
)

type compiledMongoAggregate struct {
	plan              query.QueryPlan
	outputMode        mongoAggregateOutputMode
	groupIDKind       mongoAggregateGroupIDKind
	groupIDConstVal   bson.RawValue
	groupCompositeIDs []string
	countField        string
	includeID         bool
	excludedFields    map[string]struct{}
	overlayCols       []string // columns in PostProject to overlay onto full doc (for $addFields/$set/$unwind/$lookup)
	unnestField       string
	unnestIndexAlias  string
	lookupAs          string
	lookupFrom        string
	postGroupProject  bool
	hasGroup          bool
	projectCols       []string
	sizeFields        map[string]string // output col -> field path for $size fallback on raw BSON/JSON arrays
}

type mongoDBCollectionResolver struct {
	server *Server
	db     string
}

func (r mongoDBCollectionResolver) OpenCollection(name string) (*collections.Collection, error) {
	return r.server.openCollectionCached(name)
}

// compileMongoAggregatePipeline compiles a MongoDB aggregate pipeline into a TreeDB/query QueryPlan.
func (s *Server) compileMongoAggregatePipeline(
	db, collection, gwCollection string,
	pipeline []wire.Document,
	cursorOwner int64,
) (*compiledMongoAggregate, error) {
	compiled := &compiledMongoAggregate{
		plan: query.QueryPlan{
			CollectionName: gwCollection,
		},
		outputMode: aggOutputFullDoc,
		includeID:  true,
	}

	var (
		hasUnwind      bool
		hasLookup      bool
		hasGroup       bool
		hasFinalProj   bool
		overlayExprs   []query.NamedExpr
		overlaySeen    = make(map[string]int)
		postGroupProjs []query.NamedExpr
	)

	addOverlay := func(name string, expr *query.Expr) {
		if idx, ok := overlaySeen[name]; ok {
			overlayExprs[idx].Expr = expr
			return
		}
		overlaySeen[name] = len(overlayExprs)
		overlayExprs = append(overlayExprs, query.NamedExpr{Name: name, Expr: expr})
	}

	for stageIdx, stageDoc := range pipeline {
		elements, err := bson.Raw(stageDoc).Elements()
		if err != nil {
			return nil, fmt.Errorf("Mongo gateway aggregate stage[%d] is malformed: %w", stageIdx, err)
		}
		if len(elements) != 1 {
			return nil, fmt.Errorf("Mongo gateway aggregate stage[%d] must have exactly one operator", stageIdx)
		}
		stageName := elements[0].Key()
		stageVal := elements[0].Value()

		switch stageName {
		case "$vectorSearch":
			if stageIdx != 0 {
				return nil, errors.New("Mongo gateway aggregate $vectorSearch must be the first stage in the pipeline")
			}
			specDoc, ok := stageVal.DocumentOK()
			if !ok {
				return nil, errors.New("Mongo gateway aggregate $vectorSearch value must be a document")
			}
			vecSpec, filterExpr, err := parseVectorSearchStage(wire.Document(specDoc))
			if err != nil {
				return nil, err
			}
			compiled.plan.VectorSearch = vecSpec
			if filterExpr != nil {
				compiled.plan.Filter = combineAndExpr(compiled.plan.Filter, filterExpr)
			}

		case "$search":
			if stageIdx != 0 {
				return nil, errors.New("Mongo gateway aggregate $search must be the first stage in the pipeline")
			}
			specDoc, ok := stageVal.DocumentOK()
			if !ok {
				return nil, errors.New("Mongo gateway aggregate $search value must be a document")
			}
			txtSpec, filterExpr, err := parseTextSearchStage(wire.Document(specDoc))
			if err != nil {
				return nil, err
			}
			compiled.plan.TextSearch = txtSpec
			if filterExpr != nil {
				compiled.plan.Filter = combineAndExpr(compiled.plan.Filter, filterExpr)
			}

		case "$match":
			matchDoc, ok := stageVal.DocumentOK()
			if !ok {
				return nil, errors.New("Mongo gateway aggregate $match value must be a document")
			}
			expr, err := compileMongoMatchFilter(wire.Document(matchDoc))
			if err != nil {
				return nil, err
			}
			if expr != nil {
				if hasGroup {
					compiled.plan.Having = combineAndExpr(compiled.plan.Having, expr)
				} else {
					compiled.plan.Filter = combineAndExpr(compiled.plan.Filter, expr)
				}
			}

		case "$unwind":
			if hasGroup {
				return nil, errors.New("Mongo gateway aggregate does not support $unwind after $group")
			}
			if hasUnwind {
				return nil, errors.New("Mongo gateway aggregate supports at most one $unwind stage")
			}
			unnestSpec, err := parseUnwindStage(stageVal)
			if err != nil {
				return nil, err
			}
			compiled.plan.Unnest = unnestSpec
			compiled.unnestField = unnestSpec.Alias
			compiled.unnestIndexAlias = unnestSpec.IndexAlias
			hasUnwind = true
			addOverlay(unnestSpec.Alias, query.Field(unnestSpec.Alias))
			if unnestSpec.IndexAlias != "" {
				addOverlay(unnestSpec.IndexAlias, query.Field(unnestSpec.IndexAlias))
			}

		case "$lookup":
			if hasGroup {
				return nil, errors.New("Mongo gateway aggregate does not support $lookup after $group")
			}
			if hasLookup {
				return nil, errors.New("Mongo gateway aggregate supports at most one $lookup stage")
			}
			lookupDoc, ok := stageVal.DocumentOK()
			if !ok {
				return nil, errors.New("Mongo gateway aggregate $lookup value must be a document")
			}
			lookupSpec, fromCol, err := parseLookupStage(db, wire.Document(lookupDoc))
			if err != nil {
				return nil, err
			}
			if !s.authorizedResource(cursorOwner, db, fromCol, authorizationRead) {
				s.authorizationDenied.Add(1)
				return nil, aggregateUnauthorizedError{db: db, collection: fromCol}
			}
			compiled.plan.Lookup = lookupSpec
			compiled.lookupAs = lookupSpec.As
			compiled.lookupFrom = fromCol
			hasLookup = true
			addOverlay(lookupSpec.As, query.Field(lookupSpec.As))

		case "$addFields", "$set":
			addDoc, ok := stageVal.DocumentOK()
			if !ok {
				return nil, fmt.Errorf("Mongo gateway aggregate %s value must be a document", stageName)
			}
			elems, err := addDoc.Elements()
			if err != nil {
				return nil, err
			}
			for _, elem := range elems {
				k := elem.Key()
				if k == "" || strings.HasPrefix(k, "$") {
					return nil, fmt.Errorf("Mongo gateway aggregate %s invalid field name %q", stageName, k)
				}
				expr, err := compileMongoAggExpr(elem.Value())
				if err != nil {
					return nil, err
				}
				if hasGroup {
					postGroupProjs = append(postGroupProjs, query.NamedExpr{Name: k, Expr: expr})
				} else {
					compiled.plan.PreProject = append(compiled.plan.PreProject, query.NamedExpr{Name: k, Expr: expr})
					addOverlay(k, query.Field(k))
				}
			}

		case "$project":
			projDoc, ok := stageVal.DocumentOK()
			if !ok {
				return nil, errors.New("Mongo gateway aggregate $project value must be a document")
			}
			parsedProj, err := parseComputedProjectStage(wire.Document(projDoc))
			if err != nil {
				return nil, err
			}
			if hasGroup {
				compiled.postGroupProject = true
				if parsedProj.isExclusion {
					if compiled.excludedFields == nil {
						compiled.excludedFields = make(map[string]struct{})
					}
					for f := range parsedProj.excluded {
						compiled.excludedFields[f] = struct{}{}
					}
				} else {
					postGroupProjs = parsedProj.namedExprs
					compiled.includeID = parsedProj.includeID
					compiled.projectCols = nil
					for _, ne := range parsedProj.namedExprs {
						compiled.projectCols = append(compiled.projectCols, ne.Name)
					}
				}
			} else if parsedProj.isExclusion {
				if compiled.excludedFields == nil {
					compiled.excludedFields = make(map[string]struct{})
				}
				for f := range parsedProj.excluded {
					compiled.excludedFields[f] = struct{}{}
				}
			} else {
				hasFinalProj = true
				compiled.outputMode = aggOutputProjection
				compiled.includeID = parsedProj.includeID
				compiled.projectCols = nil
				compiled.plan.PostProject = nil
				if parsedProj.includeID {
					hasExplicitID := false
					for _, ne := range parsedProj.namedExprs {
						if ne.Name == "_id" {
							hasExplicitID = true
							break
						}
					}
					if !hasExplicitID {
						compiled.plan.PostProject = append(compiled.plan.PostProject, query.NamedExpr{
							Name: "_id",
							Expr: query.Field("_id"),
						})
						compiled.projectCols = append(compiled.projectCols, "_id")
					}
				}
				for _, ne := range parsedProj.namedExprs {
					compiled.plan.PostProject = append(compiled.plan.PostProject, ne)
					compiled.projectCols = append(compiled.projectCols, ne.Name)
					if ne.Expr != nil && ne.Expr.Kind == query.ExprFunc && ne.Expr.FuncName == "ARRAY_LENGTH" &&
						len(ne.Expr.Args) == 1 && ne.Expr.Args[0].Kind == query.ExprFieldRef {
						if compiled.sizeFields == nil {
							compiled.sizeFields = make(map[string]string)
						}
						compiled.sizeFields[ne.Name] = ne.Expr.Args[0].Path
					}
				}
				if len(compiled.sizeFields) > 0 {
					compiled.plan.PostProject = append(compiled.plan.PostProject, query.NamedExpr{
						Name: "__treedb_doc",
						Expr: query.Field("_doc"),
					})
				}
			}

		case "$group":
			if hasGroup {
				return nil, errors.New("Mongo gateway aggregate supports at most one $group stage")
			}
			groupDoc, ok := stageVal.DocumentOK()
			if !ok {
				return nil, errors.New("Mongo gateway aggregate $group value must be a document")
			}
			groupSpec, idKind, constVal, compositeKeys, err := parseGroupStage(wire.Document(groupDoc))
			if err != nil {
				return nil, err
			}
			compiled.plan.GroupBy = groupSpec
			compiled.groupIDKind = idKind
			compiled.groupIDConstVal = constVal
			compiled.groupCompositeIDs = compositeKeys
			compiled.outputMode = aggOutputGroup
			compiled.hasGroup = true
			hasGroup = true

		case "$count":
			if hasGroup {
				return nil, errors.New("Mongo gateway aggregate does not support $count after $group")
			}
			field, ok := stageVal.StringValueOK()
			if !ok || field == "" || strings.HasPrefix(field, "$") || strings.Contains(field, ".") {
				return nil, errors.New("Mongo gateway aggregate $count requires a non-empty top-level field name")
			}
			compiled.plan.GroupBy = &query.GroupBySpec{
				Aggs: []query.AggSpec{{Name: field, Op: query.AggCountStar}},
			}
			compiled.outputMode = aggOutputCount
			compiled.countField = field
			compiled.hasGroup = true
			hasGroup = true

		case "$sort":
			sortDoc, ok := stageVal.DocumentOK()
			if !ok {
				return nil, errors.New("Mongo gateway aggregate $sort value must be a document")
			}
			orderBy, err := parseSortStageToOrderBy(wire.Document(sortDoc), compiled)
			if err != nil {
				return nil, err
			}
			compiled.plan.OrderBy = orderBy

		case "$skip":
			amount, ok := strictBSONInt64(stageVal)
			if !ok || amount < 0 || amount > math.MaxInt32 {
				return nil, errors.New("Mongo gateway aggregate $skip must be a non-negative integer")
			}
			compiled.plan.Offset = int(amount)

		case "$limit":
			amount, ok := strictBSONInt64(stageVal)
			if !ok || amount <= 0 || amount > math.MaxInt32 {
				return nil, errors.New("Mongo gateway aggregate $limit must be a positive integer")
			}
			compiled.plan.Limit = int(amount)

		case "$facet", "$merge", "$out", "$graphLookup":
			return nil, fmt.Errorf("Mongo gateway aggregate does not support stage %q", stageName)

		default:
			return nil, fmt.Errorf("Mongo gateway aggregate does not support stage %q", stageName)
		}
	}

	// Finalize PostProject for full-document mode vs post-group projection.
	if hasGroup {
		if len(postGroupProjs) > 0 {
			compiled.plan.PostProject = postGroupProjs
		}
	} else if !hasFinalProj {
		// Full-document output mode: request _doc plus any overlay columns ($addFields/$set/$unwind/$lookup).
		if len(overlayExprs) > 0 {
			compiled.plan.PostProject = make([]query.NamedExpr, 0, 1+len(overlayExprs))
			compiled.plan.PostProject = append(compiled.plan.PostProject, query.NamedExpr{
				Name: "_doc",
				Expr: query.Field("_doc"),
			})
			for _, ov := range overlayExprs {
				compiled.plan.PostProject = append(compiled.plan.PostProject, ov)
				compiled.overlayCols = append(compiled.overlayCols, ov.Name)
			}
		} else {
			compiled.plan.PostProject = []query.NamedExpr{
				{Name: "_doc", Expr: query.Field("_doc")},
			}
		}
	}

	return compiled, nil
}

func combineAndExpr(existing, next *query.Expr) *query.Expr {
	if existing == nil {
		return next
	}
	if next == nil {
		return existing
	}
	return query.And(existing, next)
}

func parseVectorSearchStage(doc wire.Document) (*query.VectorSearchSpec, *query.Expr, error) {
	elems, err := bson.Raw(doc).Elements()
	if err != nil {
		return nil, nil, err
	}
	spec := &query.VectorSearchSpec{}
	var (
		hasQueryVec bool
		hasLimit    bool
		exact       bool
		filterExpr  *query.Expr
	)
	for _, elem := range elems {
		switch elem.Key() {
		case "index":
			v, ok := elem.Value().StringValueOK()
			if !ok {
				return nil, nil, errors.New("Mongo gateway $vectorSearch index must be a string")
			}
			spec.IndexName = v
		case "path":
			v, ok := elem.Value().StringValueOK()
			if !ok || v == "" {
				return nil, nil, errors.New("Mongo gateway $vectorSearch path must be a non-empty string")
			}
		case "queryVector":
			arr, ok := elem.Value().ArrayOK()
			if !ok {
				return nil, nil, errors.New("Mongo gateway $vectorSearch queryVector must be an array")
			}
			vals, err := arr.Values()
			if err != nil || len(vals) == 0 {
				return nil, nil, errors.New("Mongo gateway $vectorSearch queryVector must be a non-empty numeric array")
			}
			vec := make([]float32, len(vals))
			for i, v := range vals {
				f, ok := bsonNumericToFloat64(v)
				if !ok {
					return nil, nil, errors.New("Mongo gateway $vectorSearch queryVector elements must be numeric")
				}
				vec[i] = float32(f)
			}
			spec.Query = vec
			hasQueryVec = true
		case "numCandidates":
			n, ok := strictBSONInt64(elem.Value())
			if !ok || n <= 0 || n > math.MaxInt32 {
				return nil, nil, errors.New("Mongo gateway $vectorSearch numCandidates must be a positive integer")
			}
			spec.EfSearch = int(n)
		case "limit":
			n, ok := strictBSONInt64(elem.Value())
			if !ok || n <= 0 || n > math.MaxInt32 {
				return nil, nil, errors.New("Mongo gateway $vectorSearch limit must be a positive integer")
			}
			spec.TopK = int(n)
			hasLimit = true
		case "exact":
			b, ok := elem.Value().BooleanOK()
			if !ok {
				return nil, nil, errors.New("Mongo gateway $vectorSearch exact must be a boolean")
			}
			exact = b
		case "filter":
			fdoc, ok := elem.Value().DocumentOK()
			if !ok {
				return nil, nil, errors.New("Mongo gateway $vectorSearch filter must be a document")
			}
			fe, err := compileMongoMatchFilter(wire.Document(fdoc))
			if err != nil {
				return nil, nil, err
			}
			filterExpr = fe
		default:
			return nil, nil, fmt.Errorf("Mongo gateway $vectorSearch does not support option %q", elem.Key())
		}
	}
	if !hasQueryVec {
		return nil, nil, errors.New("Mongo gateway $vectorSearch requires queryVector")
	}
	if !hasLimit {
		return nil, nil, errors.New("Mongo gateway $vectorSearch requires limit")
	}
	if exact && spec.EfSearch == 0 {
		ef := spec.TopK * 8
		if ef < 256 {
			ef = 256
		}
		spec.EfSearch = ef
	}
	return spec, filterExpr, nil
}

func parseTextSearchStage(doc wire.Document) (*query.TextSearchSpec, *query.Expr, error) {
	elems, err := bson.Raw(doc).Elements()
	if err != nil {
		return nil, nil, err
	}
	spec := &query.TextSearchSpec{}
	var (
		hasClause  bool
		filterExpr *query.Expr
	)
	parseTextClause := func(v bson.RawValue) error {
		tdoc, ok := v.DocumentOK()
		if !ok {
			return errors.New("Mongo gateway $search text must be a document")
		}
		telems, err := tdoc.Elements()
		if err != nil {
			return err
		}
		for _, te := range telems {
			switch te.Key() {
			case "query":
				q, ok := te.Value().StringValueOK()
				if !ok || strings.TrimSpace(q) == "" {
					return errors.New("Mongo gateway $search text.query must be a non-empty string")
				}
				spec.Query = q
				hasClause = true
			case "path":
				// Accept string or array of strings; TreeDB text index fields are defined on the index.
				if _, ok := te.Value().StringValueOK(); !ok {
					if _, ok := te.Value().ArrayOK(); !ok {
						return errors.New("Mongo gateway $search text.path must be a string or array")
					}
				}
			default:
				return fmt.Errorf("Mongo gateway $search text does not support option %q", te.Key())
			}
		}
		return nil
	}
	parsePhraseClause := func(v bson.RawValue) error {
		pdoc, ok := v.DocumentOK()
		if !ok {
			return errors.New("Mongo gateway $search phrase must be a document")
		}
		pelems, err := pdoc.Elements()
		if err != nil {
			return err
		}
		pq := &collections.TextSearchPhraseQuery{}
		for _, pe := range pelems {
			switch pe.Key() {
			case "query":
				q, ok := pe.Value().StringValueOK()
				if !ok || strings.TrimSpace(q) == "" {
					return errors.New("Mongo gateway $search phrase.query must be a non-empty string")
				}
				pq.Query = q
				hasClause = true
			case "slop":
				n, ok := strictBSONInt64(pe.Value())
				if !ok || n < 0 || n > math.MaxInt32 {
					return errors.New("Mongo gateway $search phrase.slop must be a non-negative integer")
				}
				pq.Slop = int(n)
			case "path":
				if _, ok := pe.Value().StringValueOK(); !ok {
					if _, ok := pe.Value().ArrayOK(); !ok {
						return errors.New("Mongo gateway $search phrase.path must be a string or array")
					}
				}
			default:
				return fmt.Errorf("Mongo gateway $search phrase does not support option %q", pe.Key())
			}
		}
		spec.Phrase = pq
		return nil
	}

	for _, elem := range elems {
		switch elem.Key() {
		case "index":
			v, ok := elem.Value().StringValueOK()
			if !ok {
				return nil, nil, errors.New("Mongo gateway $search index must be a string")
			}
			spec.IndexName = v
		case "text":
			if err := parseTextClause(elem.Value()); err != nil {
				return nil, nil, err
			}
		case "phrase":
			if err := parsePhraseClause(elem.Value()); err != nil {
				return nil, nil, err
			}
		case "filter":
			fdoc, ok := elem.Value().DocumentOK()
			if !ok {
				return nil, nil, errors.New("Mongo gateway $search filter must be a document")
			}
			fe, err := compileMongoMatchFilter(wire.Document(fdoc))
			if err != nil {
				return nil, nil, err
			}
			filterExpr = combineAndExpr(filterExpr, fe)
		case "compound":
			cdoc, ok := elem.Value().DocumentOK()
			if !ok {
				return nil, nil, errors.New("Mongo gateway $search compound must be a document")
			}
			celems, err := cdoc.Elements()
			if err != nil {
				return nil, nil, err
			}
			for _, ce := range celems {
				switch ce.Key() {
				case "must", "filter":
					arr, ok := ce.Value().ArrayOK()
					if !ok {
						return nil, nil, fmt.Errorf("Mongo gateway $search compound.%s must be an array", ce.Key())
					}
					vals, err := arr.Values()
					if err != nil {
						return nil, nil, err
					}
					for _, cv := range vals {
						subdoc, ok := cv.DocumentOK()
						if !ok {
							return nil, nil, errors.New("Mongo gateway $search compound clause must be a document")
						}
						subElems, err := subdoc.Elements()
						if err != nil {
							return nil, nil, err
						}
						for _, se := range subElems {
							switch se.Key() {
							case "text":
								if err := parseTextClause(se.Value()); err != nil {
									return nil, nil, err
								}
							case "phrase":
								if err := parsePhraseClause(se.Value()); err != nil {
									return nil, nil, err
								}
							default:
								fe, err := compileMongoMatchFilter(wire.Document(subdoc))
								if err != nil {
									return nil, nil, err
								}
								filterExpr = combineAndExpr(filterExpr, fe)
							}
						}
					}
				default:
					return nil, nil, fmt.Errorf("Mongo gateway $search compound does not support %q", ce.Key())
				}
			}
		default:
			return nil, nil, fmt.Errorf("Mongo gateway $search does not support option %q", elem.Key())
		}
	}
	if !hasClause {
		return nil, nil, errors.New("Mongo gateway $search requires text or phrase clause")
	}
	return spec, filterExpr, nil
}

func parseUnwindStage(val bson.RawValue) (*query.UnnestSpec, error) {
	if s, ok := val.StringValueOK(); ok {
		if !strings.HasPrefix(s, "$") || len(s) < 2 {
			return nil, errors.New("Mongo gateway aggregate $unwind path must start with ")
		}
		path := s[1:]
		return &query.UnnestSpec{Path: path, Alias: path}, nil
	}
	doc, ok := val.DocumentOK()
	if !ok {
		return nil, errors.New("Mongo gateway aggregate $unwind must be a field path string or document")
	}
	elems, err := doc.Elements()
	if err != nil {
		return nil, err
	}
	spec := &query.UnnestSpec{}
	for _, elem := range elems {
		switch elem.Key() {
		case "path":
			s, ok := elem.Value().StringValueOK()
			if !ok || !strings.HasPrefix(s, "$") || len(s) < 2 {
				return nil, errors.New("Mongo gateway aggregate $unwind.path must start with ")
			}
			spec.Path = s[1:]
			spec.Alias = spec.Path
		case "preserveNullAndEmptyArrays":
			b, ok := elem.Value().BooleanOK()
			if !ok {
				return nil, errors.New("Mongo gateway aggregate $unwind.preserveNullAndEmptyArrays must be a boolean")
			}
			spec.PreserveEmpty = b
		case "includeArrayIndex":
			s, ok := elem.Value().StringValueOK()
			if !ok || s == "" || strings.HasPrefix(s, "$") {
				return nil, errors.New("Mongo gateway aggregate $unwind.includeArrayIndex must be a non-empty field name")
			}
			spec.IndexAlias = s
		default:
			return nil, fmt.Errorf("Mongo gateway aggregate $unwind does not support option %q", elem.Key())
		}
	}
	if spec.Path == "" {
		return nil, errors.New("Mongo gateway aggregate $unwind requires path")
	}
	return spec, nil
}

func parseLookupStage(db string, doc wire.Document) (*query.LookupSpec, string, error) {
	elems, err := bson.Raw(doc).Elements()
	if err != nil {
		return nil, "", err
	}
	var from, localField, foreignField, as string
	for _, elem := range elems {
		switch elem.Key() {
		case "from":
			v, ok := elem.Value().StringValueOK()
			if !ok || v == "" {
				return nil, "", errors.New("Mongo gateway aggregate $lookup.from must be a non-empty string")
			}
			if strings.Contains(v, ".") || strings.Contains(v, "$") {
				return nil, "", errors.New("Mongo gateway aggregate $lookup only supports collections within the same database")
			}
			from = v
		case "localField":
			v, ok := elem.Value().StringValueOK()
			if !ok || v == "" {
				return nil, "", errors.New("Mongo gateway aggregate $lookup.localField must be a non-empty string")
			}
			localField = v
		case "foreignField":
			v, ok := elem.Value().StringValueOK()
			if !ok || v == "" {
				return nil, "", errors.New("Mongo gateway aggregate $lookup.foreignField must be a non-empty string")
			}
			foreignField = v
		case "as":
			v, ok := elem.Value().StringValueOK()
			if !ok || v == "" || strings.HasPrefix(v, "$") {
				return nil, "", errors.New("Mongo gateway aggregate $lookup.as must be a non-empty field name")
			}
			as = v
		default:
			return nil, "", fmt.Errorf("Mongo gateway aggregate $lookup does not support option %q", elem.Key())
		}
	}
	if from == "" || localField == "" || foreignField == "" || as == "" {
		return nil, "", errors.New("Mongo gateway aggregate $lookup requires from, localField, foreignField, and as")
	}
	gwFrom, err := gatewayCollectionName(db, from)
	if err != nil {
		return nil, "", err
	}
	return &query.LookupSpec{
		ForeignCollection: gwFrom,
		LocalField:        localField,
		ForeignField:      foreignField,
		As:                as,
		JoinKind:          query.JoinLeftArray,
	}, from, nil
}

func parseGroupStage(doc wire.Document) (*query.GroupBySpec, mongoAggregateGroupIDKind, bson.RawValue, []string, error) {
	elems, err := bson.Raw(doc).Elements()
	if err != nil {
		return nil, groupIDNone, bson.RawValue{}, nil, err
	}
	spec := &query.GroupBySpec{}
	var (
		hasID         bool
		idKind        mongoAggregateGroupIDKind
		constVal      bson.RawValue
		compositeKeys []string
	)
	for _, elem := range elems {
		key := elem.Key()
		val := elem.Value()
		if key == "_id" {
			hasID = true
			switch val.Type {
			case bson.TypeNull:
				idKind = groupIDNull
			case bson.TypeString:
				s := val.StringValue()
				if strings.HasPrefix(s, "$") && len(s) > 1 {
					idKind = groupIDSingle
					spec.Keys = []query.NamedExpr{{Name: "_id", Expr: query.Field(s[1:])}}
				} else {
					idKind = groupIDConst
					constVal = cloneBSONRawValue(val)
				}
			case bson.TypeEmbeddedDocument:
				idDoc := val.Document()
				idElems, err := idDoc.Elements()
				if err != nil {
					return nil, groupIDNone, bson.RawValue{}, nil, err
				}
				if len(idElems) == 1 && strings.HasPrefix(idElems[0].Key(), "$") {
					// Computed expression for _id
					expr, err := compileMongoAggExpr(val)
					if err != nil {
						return nil, groupIDNone, bson.RawValue{}, nil, err
					}
					idKind = groupIDSingle
					spec.Keys = []query.NamedExpr{{Name: "_id", Expr: expr}}
				} else {
					idKind = groupIDComposite
					for _, ie := range idElems {
						expr, err := compileMongoAggExpr(ie.Value())
						if err != nil {
							return nil, groupIDNone, bson.RawValue{}, nil, err
						}
						spec.Keys = append(spec.Keys, query.NamedExpr{Name: ie.Key(), Expr: expr})
						compositeKeys = append(compositeKeys, ie.Key())
					}
				}
			default:
				idKind = groupIDConst
				constVal = cloneBSONRawValue(val)
			}
			continue
		}

		// Accumulator field
		accDoc, ok := val.DocumentOK()
		if !ok {
			return nil, groupIDNone, bson.RawValue{}, nil, fmt.Errorf("Mongo gateway aggregate $group field %q must be an accumulator document", key)
		}
		accElems, err := accDoc.Elements()
		if err != nil || len(accElems) != 1 {
			return nil, groupIDNone, bson.RawValue{}, nil, fmt.Errorf("Mongo gateway aggregate $group field %q must have exactly one accumulator", key)
		}
		accOp := accElems[0].Key()
		accArg := accElems[0].Value()
		switch accOp {
		case "$sum":
			if n, ok := strictBSONInt64(accArg); ok && n == 1 {
				spec.Aggs = append(spec.Aggs, query.AggSpec{Name: key, Op: query.AggCountStar})
			} else {
				expr, err := compileMongoAggExpr(accArg)
				if err != nil {
					return nil, groupIDNone, bson.RawValue{}, nil, err
				}
				spec.Aggs = append(spec.Aggs, query.AggSpec{Name: key, Op: query.AggSum, Expr: expr})
			}
		case "$count":
			if sub, ok := accArg.DocumentOK(); !ok {
				return nil, groupIDNone, bson.RawValue{}, nil, errors.New("Mongo gateway aggregate $count accumulator requires an empty document {}")
			} else if subElems, err := sub.Elements(); err != nil || len(subElems) != 0 {
				return nil, groupIDNone, bson.RawValue{}, nil, errors.New("Mongo gateway aggregate $count accumulator requires an empty document {}")
			}
			spec.Aggs = append(spec.Aggs, query.AggSpec{Name: key, Op: query.AggCountStar})
		case "$avg":
			expr, err := compileMongoAggExpr(accArg)
			if err != nil {
				return nil, groupIDNone, bson.RawValue{}, nil, err
			}
			spec.Aggs = append(spec.Aggs, query.AggSpec{Name: key, Op: query.AggAvg, Expr: expr})
		case "$min":
			expr, err := compileMongoAggExpr(accArg)
			if err != nil {
				return nil, groupIDNone, bson.RawValue{}, nil, err
			}
			spec.Aggs = append(spec.Aggs, query.AggSpec{Name: key, Op: query.AggMin, Expr: expr})
		case "$max":
			expr, err := compileMongoAggExpr(accArg)
			if err != nil {
				return nil, groupIDNone, bson.RawValue{}, nil, err
			}
			spec.Aggs = append(spec.Aggs, query.AggSpec{Name: key, Op: query.AggMax, Expr: expr})
		case "$first":
			expr, err := compileMongoAggExpr(accArg)
			if err != nil {
				return nil, groupIDNone, bson.RawValue{}, nil, err
			}
			spec.Aggs = append(spec.Aggs, query.AggSpec{Name: key, Op: query.AggFirst, Expr: expr})
		case "$last":
			expr, err := compileMongoAggExpr(accArg)
			if err != nil {
				return nil, groupIDNone, bson.RawValue{}, nil, err
			}
			spec.Aggs = append(spec.Aggs, query.AggSpec{Name: key, Op: query.AggLast, Expr: expr})
		case "$push":
			expr, err := compileMongoAggExpr(accArg)
			if err != nil {
				return nil, groupIDNone, bson.RawValue{}, nil, err
			}
			spec.Aggs = append(spec.Aggs, query.AggSpec{Name: key, Op: query.AggPush, Expr: expr})
		case "$addToSet":
			expr, err := compileMongoAggExpr(accArg)
			if err != nil {
				return nil, groupIDNone, bson.RawValue{}, nil, err
			}
			spec.Aggs = append(spec.Aggs, query.AggSpec{Name: key, Op: query.AggAddToSet, Expr: expr})
		default:
			return nil, groupIDNone, bson.RawValue{}, nil, fmt.Errorf("Mongo gateway aggregate $group does not support accumulator %q", accOp)
		}
	}
	if !hasID {
		return nil, groupIDNone, bson.RawValue{}, nil, errors.New("Mongo gateway aggregate $group requires _id")
	}
	return spec, idKind, constVal, compositeKeys, nil
}

type parsedComputedProject struct {
	isExclusion bool
	includeID   bool
	excluded    map[string]struct{}
	namedExprs  []query.NamedExpr
}

func parseComputedProjectStage(doc wire.Document) (parsedComputedProject, error) {
	elems, err := bson.Raw(doc).Elements()
	if err != nil {
		return parsedComputedProject{}, err
	}
	if len(elems) == 0 {
		return parsedComputedProject{}, errors.New("Mongo gateway aggregate $project requires at least one field")
	}
	out := parsedComputedProject{
		includeID: true,
		excluded:  make(map[string]struct{}),
	}
	hasInclusion := false
	hasExclusion := false
	for _, elem := range elems {
		k := elem.Key()
		v := elem.Value()
		if k == "" || strings.HasPrefix(k, "$") {
			return parsedComputedProject{}, fmt.Errorf("Mongo gateway aggregate $project invalid field %q", k)
		}
		if flag, isBoolFlag := bsonProjectBoolFlag(v); isBoolFlag {
			if k == "_id" {
				out.includeID = flag
				if flag {
					out.namedExprs = append(out.namedExprs, query.NamedExpr{Name: "_id", Expr: query.Field("_id")})
				} else {
					out.excluded["_id"] = struct{}{}
				}
				continue
			}
			if flag {
				hasInclusion = true
				out.namedExprs = append(out.namedExprs, query.NamedExpr{Name: k, Expr: query.Field(k)})
			} else {
				hasExclusion = true
				out.excluded[k] = struct{}{}
			}
			continue
		}
		// Computed expression
		hasInclusion = true
		expr, err := compileMongoAggExpr(v)
		if err != nil {
			return parsedComputedProject{}, err
		}
		out.namedExprs = append(out.namedExprs, query.NamedExpr{Name: k, Expr: expr})
	}
	if hasInclusion && hasExclusion {
		return parsedComputedProject{}, errors.New("Mongo gateway aggregate $project cannot mix inclusion and exclusion")
	}
	out.isExclusion = hasExclusion || (!hasInclusion && !out.includeID)
	return out, nil
}

func bsonProjectBoolFlag(v bson.RawValue) (bool, bool) {
	switch v.Type {
	case bson.TypeBoolean:
		return v.Boolean(), true
	case bson.TypeInt32:
		n := v.Int32()
		if n == 0 {
			return false, true
		}
		if n == 1 {
			return true, true
		}
	case bson.TypeInt64:
		n := v.Int64()
		if n == 0 {
			return false, true
		}
		if n == 1 {
			return true, true
		}
	case bson.TypeDouble:
		f := v.Double()
		if f == 0 {
			return false, true
		}
		if f == 1 {
			return true, true
		}
	}
	return false, false
}

func parseSortStageToOrderBy(doc wire.Document, compiled *compiledMongoAggregate) ([]query.OrderBySpec, error) {
	elems, err := bson.Raw(doc).Elements()
	if err != nil {
		return nil, err
	}
	if len(elems) == 0 {
		return nil, errors.New("Mongo gateway aggregate $sort requires at least one field")
	}
	orderBy := make([]query.OrderBySpec, 0, len(elems))
	for _, elem := range elems {
		dir, ok := strictBSONInt64(elem.Value())
		if !ok || (dir != 1 && dir != -1) {
			return nil, fmt.Errorf("Mongo gateway aggregate $sort direction for %q must be 1 or -1", elem.Key())
		}
		desc := dir == -1
		field := elem.Key()
		if compiled.hasGroup && compiled.groupIDKind == groupIDComposite && field == "_id" {
			for _, ck := range compiled.groupCompositeIDs {
				orderBy = append(orderBy, query.OrderBySpec{Field: ck, Desc: desc})
			}
			continue
		}
		orderBy = append(orderBy, query.OrderBySpec{Field: field, Desc: desc})
	}
	return orderBy, nil
}

// compileMongoMatchFilter compiles a MongoDB $match filter document into a TreeDB/query Expr.
func compileMongoMatchFilter(doc wire.Document) (*query.Expr, error) {
	elems, err := bson.Raw(doc).Elements()
	if err != nil {
		return nil, err
	}
	var root *query.Expr
	for _, elem := range elems {
		key := elem.Key()
		val := elem.Value()
		var sub *query.Expr
		switch key {
		case "$and":
			arr, ok := val.ArrayOK()
			if !ok {
				return nil, errors.New("Mongo gateway $match $and must be an array")
			}
			vals, err := arr.Values()
			if err != nil {
				return nil, err
			}
			for _, v := range vals {
				d, ok := v.DocumentOK()
				if !ok {
					return nil, errors.New("Mongo gateway $match $and elements must be documents")
				}
				e, err := compileMongoMatchFilter(wire.Document(d))
				if err != nil {
					return nil, err
				}
				sub = combineAndExpr(sub, e)
			}
		case "$or":
			arr, ok := val.ArrayOK()
			if !ok {
				return nil, errors.New("Mongo gateway $match $or must be an array")
			}
			vals, err := arr.Values()
			if err != nil {
				return nil, err
			}
			for _, v := range vals {
				d, ok := v.DocumentOK()
				if !ok {
					return nil, errors.New("Mongo gateway $match $or elements must be documents")
				}
				e, err := compileMongoMatchFilter(wire.Document(d))
				if err != nil {
					return nil, err
				}
				if sub == nil {
					sub = e
				} else {
					sub = query.Or(sub, e)
				}
			}
		case "$nor":
			arr, ok := val.ArrayOK()
			if !ok {
				return nil, errors.New("Mongo gateway $match $nor must be an array")
			}
			vals, err := arr.Values()
			if err != nil {
				return nil, err
			}
			var orExpr *query.Expr
			for _, v := range vals {
				d, ok := v.DocumentOK()
				if !ok {
					return nil, errors.New("Mongo gateway $match $nor elements must be documents")
				}
				e, err := compileMongoMatchFilter(wire.Document(d))
				if err != nil {
					return nil, err
				}
				if orExpr == nil {
					orExpr = e
				} else {
					orExpr = query.Or(orExpr, e)
				}
			}
			if orExpr != nil {
				sub = query.Not(orExpr)
			}
		default:
			if strings.HasPrefix(key, "$") {
				return nil, fmt.Errorf("Mongo gateway $match does not support operator %q", key)
			}
			e, err := compileMongoFieldPredicate(key, val)
			if err != nil {
				return nil, err
			}
			sub = e
		}
		root = combineAndExpr(root, sub)
	}
	return root, nil
}

func bsonPredicateValueToQueryValue(field string, v bson.RawValue) query.Value {
	if field == "_id" {
		if enc, err := encodePrimaryKey(v); err == nil {
			return query.StringBytesValue(enc)
		}
	}
	return bsonRawToQueryValue(v)
}

func bsonPredicateArrayToQueryValues(field string, v bson.RawValue) ([]query.Value, error) {
	arr, ok := v.ArrayOK()
	if !ok {
		return nil, errors.New("value must be an array")
	}
	vals, err := arr.Values()
	if err != nil {
		return nil, err
	}
	out := make([]query.Value, len(vals))
	for i, elem := range vals {
		out[i] = bsonPredicateValueToQueryValue(field, elem)
	}
	return out, nil
}

func compileMongoFieldPredicate(field string, val bson.RawValue) (*query.Expr, error) {
	fieldExpr := query.Field(field)
	if val.Type == bson.TypeEmbeddedDocument {
		subDoc := val.Document()
		elems, err := subDoc.Elements()
		if err != nil {
			return nil, err
		}
		if len(elems) > 0 && strings.HasPrefix(elems[0].Key(), "$") {
			var (
				root         *query.Expr
				regexPattern string
				hasRegex     bool
				regexCI      bool
			)
			for _, elem := range elems {
				op := elem.Key()
				ov := elem.Value()
				var pred *query.Expr
				switch op {
				case "$eq":
					pred = query.Eq(fieldExpr, query.Lit(bsonPredicateValueToQueryValue(field, ov)))
				case "$ne":
					pred = query.Neq(fieldExpr, query.Lit(bsonPredicateValueToQueryValue(field, ov)))
				case "$gt":
					pred = query.Gt(fieldExpr, query.Lit(bsonPredicateValueToQueryValue(field, ov)))
				case "$gte":
					pred = query.Gte(fieldExpr, query.Lit(bsonPredicateValueToQueryValue(field, ov)))
				case "$lt":
					pred = query.Lt(fieldExpr, query.Lit(bsonPredicateValueToQueryValue(field, ov)))
				case "$lte":
					pred = query.Lte(fieldExpr, query.Lit(bsonPredicateValueToQueryValue(field, ov)))
				case "$in":
					list, err := bsonPredicateArrayToQueryValues(field, ov)
					if err != nil {
						return nil, fmt.Errorf("Mongo gateway $in on %q: %w", field, err)
					}
					pred = query.In(fieldExpr, list...)
				case "$nin":
					list, err := bsonPredicateArrayToQueryValues(field, ov)
					if err != nil {
						return nil, fmt.Errorf("Mongo gateway $nin on %q: %w", field, err)
					}
					pred = query.NotIn(fieldExpr, list...)
				case "$exists":
					b, ok := ov.BooleanOK()
					if !ok {
						return nil, fmt.Errorf("Mongo gateway $exists on %q must be boolean", field)
					}
					if b {
						pred = query.Exists(fieldExpr)
					} else {
						pred = query.Not(query.Exists(fieldExpr))
					}
				case "$regex":
					switch ov.Type {
					case bson.TypeString:
						regexPattern = ov.StringValue()
						hasRegex = true
					case bson.TypeRegex:
						p, opts := ov.Regex()
						regexPattern = p
						regexCI = strings.Contains(opts, "i")
						hasRegex = true
					default:
						return nil, fmt.Errorf("Mongo gateway $regex on %q must be a string or regex", field)
					}
				case "$options":
					opts, ok := ov.StringValueOK()
					if !ok {
						return nil, fmt.Errorf("Mongo gateway $options on %q must be a string", field)
					}
					regexCI = strings.Contains(opts, "i")
				case "$size":
					n, ok := strictBSONInt64(ov)
					if !ok || n < 0 {
						return nil, fmt.Errorf("Mongo gateway $size on %q must be a non-negative integer", field)
					}
					pred = query.Eq(query.Call("ARRAY_LENGTH", fieldExpr), query.Lit(query.Int64Value(n)))
				case "$not":
					inner, err := compileMongoFieldPredicate(field, ov)
					if err != nil {
						return nil, err
					}
					pred = query.Not(inner)
				default:
					return nil, fmt.Errorf("Mongo gateway $match does not support operator %q on field %q", op, field)
				}
				root = combineAndExpr(root, pred)
			}
			if hasRegex {
				root = combineAndExpr(root, query.Regex(fieldExpr, regexPattern, regexCI))
			}
			return root, nil
		}
	}
	if val.Type == bson.TypeRegex {
		p, opts := val.Regex()
		return query.Regex(fieldExpr, p, strings.Contains(opts, "i")), nil
	}
	return query.Eq(fieldExpr, query.Lit(bsonPredicateValueToQueryValue(field, val))), nil
}

// compileMongoAggExpr compiles a MongoDB aggregation expression into a TreeDB/query Expr.
func compileMongoAggExpr(val bson.RawValue) (*query.Expr, error) {
	switch val.Type {
	case bson.TypeString:
		s := val.StringValue()
		if strings.HasPrefix(s, "$$") {
			return nil, fmt.Errorf("Mongo gateway aggregate does not support system variable %q", s)
		}
		if strings.HasPrefix(s, "$") {
			if len(s) < 2 {
				return nil, errors.New("Mongo gateway aggregate field reference cannot be empty")
			}
			return query.Field(s[1:]), nil
		}
		return query.Lit(query.StringValue(s)), nil

	case bson.TypeEmbeddedDocument:
		doc := val.Document()
		elems, err := doc.Elements()
		if err != nil {
			return nil, err
		}
		if len(elems) == 0 {
			return nil, errors.New("Mongo gateway aggregate expression document cannot be empty")
		}
		if len(elems) != 1 || !strings.HasPrefix(elems[0].Key(), "$") {
			return nil, errors.New("Mongo gateway aggregate expression document must contain a single operator")
		}
		op := elems[0].Key()
		arg := elems[0].Value()
		switch op {
		case "$literal":
			return query.Lit(bsonRawToQueryValue(arg)), nil
		case "$meta":
			metaName, ok := arg.StringValueOK()
			if !ok {
				return nil, errors.New("Mongo gateway aggregate $meta argument must be a string")
			}
			switch metaName {
			case "vectorSearchScore", "searchScore", "textScore":
				return query.Call("META", query.Lit(query.StringValue("score"))), nil
			default:
				return nil, fmt.Errorf("Mongo gateway aggregate does not support $meta %q", metaName)
			}
		case "$add":
			return compileFoldBinaryExpr(query.OpAdd, arg, op)
		case "$multiply":
			return compileFoldBinaryExpr(query.OpMul, arg, op)
		case "$subtract":
			return compileBinaryPairExpr(query.OpSub, arg, op)
		case "$divide":
			return compileBinaryPairExpr(query.OpDiv, arg, op)
		case "$mod":
			return compileBinaryPairExpr(query.OpMod, arg, op)
		case "$eq":
			return compileBinaryPairExpr(query.OpEq, arg, op)
		case "$ne":
			return compileBinaryPairExpr(query.OpNeq, arg, op)
		case "$gt":
			return compileBinaryPairExpr(query.OpGt, arg, op)
		case "$gte":
			return compileBinaryPairExpr(query.OpGte, arg, op)
		case "$lt":
			return compileBinaryPairExpr(query.OpLt, arg, op)
		case "$lte":
			return compileBinaryPairExpr(query.OpLte, arg, op)
		case "$and":
			return compileFoldBinaryExpr(query.OpAnd, arg, op)
		case "$or":
			return compileFoldBinaryExpr(query.OpOr, arg, op)
		case "$not":
			args, err := compileExprArgsList(arg, op)
			if err != nil {
				return nil, err
			}
			if len(args) != 1 {
				return nil, errors.New("Mongo gateway aggregate $not requires 1 argument")
			}
			return query.Not(args[0]), nil
		case "$cond":
			if arg.Type == bson.TypeArray {
				args, err := compileExprArgsList(arg, op)
				if err != nil {
					return nil, err
				}
				if len(args) != 3 {
					return nil, errors.New("Mongo gateway aggregate $cond array requires 3 elements")
				}
				return query.Call("COND", args[0], args[1], args[2]), nil
			}
			cdoc, ok := arg.DocumentOK()
			if !ok {
				return nil, errors.New("Mongo gateway aggregate $cond requires an array or {if, then, else} document")
			}
			var ifE, thenE, elseE *query.Expr
			celems, err := cdoc.Elements()
			if err != nil {
				return nil, err
			}
			for _, ce := range celems {
				compiled, err := compileMongoAggExpr(ce.Value())
				if err != nil {
					return nil, err
				}
				switch ce.Key() {
				case "if":
					ifE = compiled
				case "then":
					thenE = compiled
				case "else":
					elseE = compiled
				default:
					return nil, fmt.Errorf("Mongo gateway aggregate $cond unexpected field %q", ce.Key())
				}
			}
			if ifE == nil || thenE == nil || elseE == nil {
				return nil, errors.New("Mongo gateway aggregate $cond requires if, then, and else")
			}
			return query.Call("COND", ifE, thenE, elseE), nil
		case "$ifNull":
			args, err := compileExprArgsList(arg, op)
			if err != nil {
				return nil, err
			}
			if len(args) < 2 {
				return nil, errors.New("Mongo gateway aggregate $ifNull requires at least 2 arguments")
			}
			return query.Call("COALESCE", args...), nil
		case "$toLower":
			inner, err := compileMongoAggExpr(arg)
			if err != nil {
				return nil, err
			}
			return query.Call("LOWER", inner), nil
		case "$toUpper":
			inner, err := compileMongoAggExpr(arg)
			if err != nil {
				return nil, err
			}
			return query.Call("UPPER", inner), nil
		case "$concat":
			args, err := compileExprArgsList(arg, op)
			if err != nil {
				return nil, err
			}
			return query.Call("CONCAT", args...), nil
		case "$size":
			inner, err := compileMongoAggExpr(arg)
			if err != nil {
				return nil, err
			}
			return query.Call("ARRAY_LENGTH", inner), nil
		default:
			return nil, fmt.Errorf("Mongo gateway aggregate does not support expression operator %q", op)
		}

	default:
		return query.Lit(bsonRawToQueryValue(val)), nil
	}
}

func compileExprArgsList(val bson.RawValue, op string) ([]*query.Expr, error) {
	arr, ok := val.ArrayOK()
	if !ok {
		single, err := compileMongoAggExpr(val)
		if err != nil {
			return nil, err
		}
		return []*query.Expr{single}, nil
	}
	vals, err := arr.Values()
	if err != nil {
		return nil, err
	}
	out := make([]*query.Expr, len(vals))
	for i, v := range vals {
		e, err := compileMongoAggExpr(v)
		if err != nil {
			return nil, err
		}
		out[i] = e
	}
	return out, nil
}

func compileFoldBinaryExpr(binOp query.BinaryOp, val bson.RawValue, opName string) (*query.Expr, error) {
	args, err := compileExprArgsList(val, opName)
	if err != nil {
		return nil, err
	}
	if len(args) == 0 {
		return nil, fmt.Errorf("Mongo gateway aggregate %s requires at least 1 argument", opName)
	}
	acc := args[0]
	for i := 1; i < len(args); i++ {
		acc = query.Bin(binOp, acc, args[i])
	}
	return acc, nil
}

func compileBinaryPairExpr(binOp query.BinaryOp, val bson.RawValue, opName string) (*query.Expr, error) {
	args, err := compileExprArgsList(val, opName)
	if err != nil {
		return nil, err
	}
	if len(args) != 2 {
		return nil, fmt.Errorf("Mongo gateway aggregate %s requires exactly 2 arguments", opName)
	}
	return query.Bin(binOp, args[0], args[1]), nil
}

func bsonNumericToFloat64(v bson.RawValue) (float64, bool) {
	switch v.Type {
	case bson.TypeInt32:
		return float64(v.Int32()), true
	case bson.TypeInt64:
		return float64(v.Int64()), true
	case bson.TypeDouble:
		return v.Double(), true
	default:
		return 0, false
	}
}

func bsonArrayToQueryValues(v bson.RawValue) ([]query.Value, error) {
	arr, ok := v.ArrayOK()
	if !ok {
		return nil, errors.New("value must be an array")
	}
	vals, err := arr.Values()
	if err != nil {
		return nil, err
	}
	out := make([]query.Value, len(vals))
	for i, elem := range vals {
		out[i] = bsonRawToQueryValue(elem)
	}
	return out, nil
}

func bsonRawToQueryValue(v bson.RawValue) query.Value {
	switch v.Type {
	case bson.TypeNull, bson.TypeUndefined:
		return query.NullValue()
	case bson.TypeBoolean:
		return query.BoolValue(v.Boolean())
	case bson.TypeInt32:
		return query.Int64Value(int64(v.Int32()))
	case bson.TypeInt64:
		return query.Int64Value(v.Int64())
	case bson.TypeDouble:
		return query.Float64Value(v.Double())
	case bson.TypeString:
		return query.StringValue(v.StringValue())
	case bson.TypeBinary:
		_, data := v.Binary()
		return query.BytesValue(bytes.Clone(data))
	case bson.TypeObjectID:
		oid := v.ObjectID()
		return query.StringValue(oid.Hex())
	case bson.TypeDateTime:
		return query.Int64Value(int64(v.DateTime()))
	case bson.TypeArray:
		arr, ok := v.ArrayOK()
		if !ok {
			return query.NullValue()
		}
		vals, err := arr.Values()
		if err != nil {
			return query.NullValue()
		}
		elems := make([]query.Value, len(vals))
		for i, e := range vals {
			elems[i] = bsonRawToQueryValue(e)
		}
		return query.ArrayValue(elems)
	case bson.TypeEmbeddedDocument:
		doc, ok := v.DocumentOK()
		if !ok {
			return query.NullValue()
		}
		elems, err := doc.Elements()
		if err != nil {
			return query.NullValue()
		}
		kv := make([]query.Value, 0, len(elems)*2)
		for _, e := range elems {
			kv = append(kv, query.StringValue(e.Key()), bsonRawToQueryValue(e.Value()))
		}
		return query.ObjectValue(kv)
	default:
		return query.NullValue()
	}
}

// compileQueryPlanForAggregate compiles compiled.plan against col while honoring MaxFindScanDocuments
// without disabling RouteColumnSidecar, RouteCoveringIndex, or RouteLateMaterializedTopN.
func (s *Server) compileQueryPlanForAggregate(
	col *collections.Collection,
	db string,
	compiled *compiledMongoAggregate,
) (*query.CompiledPlan, int64, error) {
	resolver := mongoDBCollectionResolver{server: s, db: db}
	var maxScan int64
	if s.MaxFindScanDocuments < maxInt {
		maxScan = int64(s.maxFindScanDocuments())
	}
	baseOpts := query.QueryOptions{
		NullSemantics:  query.NullSemanticsMongo,
		MaxScanDocs:    0,
		MaxResultBytes: int64(s.maxFindBatchBytes()),
		MaxMemoryBytes: query.DefaultMaxMemoryBytes,
	}
	cp, err := query.Compile(col, resolver, compiled.plan, baseOpts)
	if err != nil {
		return nil, 0, err
	}
	route := cp.Explain().Route
	if maxScan > 0 && route != query.RouteColumnSidecar && route != query.RouteCoveringIndex && route != query.RouteLateMaterializedTopN {
		baseOpts.MaxScanDocs = maxScan
		cp, err = query.Compile(col, resolver, compiled.plan, baseOpts)
		if err != nil {
			return nil, 0, err
		}
	}
	return cp, maxScan, nil
}

func (s *Server) executeCompiledMongoAggregate(
	ctx context.Context,
	col *collections.Collection,
	db string,
	compiled *compiledMongoAggregate,
) ([]wire.Document, query.ExplainPlan, query.ExecutionStats, error) {
	cp, maxScan, err := s.compileQueryPlanForAggregate(col, db, compiled)
	if err != nil {
		return nil, query.ExplainPlan{}, query.ExecutionStats{}, err
	}
	explainPlan := cp.Explain()
	res, err := cp.Execute(ctx)
	if err != nil {
		return nil, explainPlan, query.ExecutionStats{}, err
	}
	if maxScan > 0 && res.Stats.RowsExamined > maxScan {
		return nil, explainPlan, res.Stats, query.ErrScanLimitExceeded
	}
	docs, err := encodeQueryResultToBSONDocs(col, compiled, res)
	if err != nil {
		return nil, explainPlan, res.Stats, err
	}
	return docs, explainPlan, res.Stats, nil
}

// encodeQueryResultToBSONDocs encodes query.QueryResult rows directly into raw BSON wire.Document
// bytes using bsoncore + pooled scratch buffers (zero bson.M allocations per row).
func encodeQueryResultToBSONDocs(
	col *collections.Collection,
	compiled *compiledMongoAggregate,
	res *query.QueryResult,
) ([]wire.Document, error) {
	if res == nil || len(res.Rows) == 0 {
		return nil, nil
	}

	// MongoDB empty-input semantics for global $group / $count: emit 0 documents when no rows matched.
	if compiled.outputMode == aggOutputCount {
		if len(res.Rows) == 1 && len(res.Rows[0].Values) == 1 &&
			res.Rows[0].Values[0].Kind == query.KindInt64 && res.Rows[0].Values[0].I64 == 0 {
			return nil, nil
		}
	} else if compiled.outputMode == aggOutputGroup && len(compiled.plan.GroupBy.Keys) == 0 {
		if res.Stats.GroupsCreated == 0 || (res.Stats.RowsExamined == 0 && res.Stats.IndexCandidates == 0) {
			return nil, nil
		}
	}

	var materializer *collections.StoredDocumentJSONMaterializer
	if compiled.outputMode == aggOutputFullDoc && col != nil && col.MetaView().Options.DocumentFormat == collections.DocumentFormatTemplateV1 {
		var err error
		materializer, err = storedDocumentMaterializerForCollection(col)
		if err != nil {
			return nil, err
		}
		defer materializer.Close()
	}

	scratchPtr := acquireAggregateBSONScratch()
	defer releaseAggregateBSONScratch(scratchPtr)

	docs := make([]wire.Document, 0, len(res.Rows))
	for i := range res.Rows {
		row := &res.Rows[i]
		buf := (*scratchPtr)[:0]
		var err error
		switch compiled.outputMode {
		case aggOutputCount:
			idx, b := bsoncore.AppendDocumentStart(buf)
			b = appendQueryValueBSONElement(b, compiled.countField, row.Values[0])
			b, err = bsoncore.AppendDocumentEnd(b, idx)
			buf = b
		case aggOutputGroup:
			buf, err = encodeGroupRowToRawBSON(buf, compiled, row)
		case aggOutputProjection:
			buf, err = encodeProjectionRowToRawBSON(buf, col, materializer, compiled, row)
		case aggOutputFullDoc:
			buf, err = encodeFullDocRowToRawBSON(buf, col, materializer, compiled, row)
		}
		if err != nil {
			return nil, err
		}
		*scratchPtr = buf
		owned := make([]byte, len(buf))
		copy(owned, buf)
		docs = append(docs, wire.Document(owned))
	}
	return docs, nil
}

func encodeGroupRowToRawBSON(dst []byte, compiled *compiledMongoAggregate, row *query.Row) ([]byte, error) {
	idx, b := bsoncore.AppendDocumentStart(dst)
	if compiled.postGroupProject {
		for ci, colName := range row.Columns {
			if _, excl := compiled.excludedFields[colName]; excl {
				continue
			}
			if ci < len(row.Values) {
				b = appendQueryValueBSONElement(b, colName, row.Values[ci])
			}
		}
		return bsoncore.AppendDocumentEnd(b, idx)
	}

	aggStart := 0
	switch compiled.groupIDKind {
	case groupIDNull:
		if _, excl := compiled.excludedFields["_id"]; !excl {
			b = bsoncore.AppendNullElement(b, "_id")
		}
	case groupIDConst:
		if _, excl := compiled.excludedFields["_id"]; !excl {
			b = bsoncore.AppendValueElement(b, "_id", bsoncore.Value{
				Type: bsoncore.Type(compiled.groupIDConstVal.Type),
				Data: compiled.groupIDConstVal.Value,
			})
		}
	case groupIDSingle:
		if _, excl := compiled.excludedFields["_id"]; !excl && len(row.Values) > 0 {
			b = appendQueryValueBSONElement(b, "_id", row.Values[0])
		}
		aggStart = 1
	case groupIDComposite:
		nKeys := len(compiled.groupCompositeIDs)
		if _, excl := compiled.excludedFields["_id"]; !excl {
			subIdx, sb := bsoncore.AppendDocumentElementStart(b, "_id")
			for ki, kName := range compiled.groupCompositeIDs {
				if ki < len(row.Values) {
					sb = appendQueryValueBSONElement(sb, kName, row.Values[ki])
				}
			}
			var err error
			b, err = bsoncore.AppendDocumentEnd(sb, subIdx)
			if err != nil {
				return nil, err
			}
		}
		aggStart = nKeys
	}

	for ai := aggStart; ai < len(row.Columns) && ai < len(row.Values); ai++ {
		colName := row.Columns[ai]
		if _, excl := compiled.excludedFields[colName]; excl {
			continue
		}
		b = appendQueryValueBSONElement(b, colName, row.Values[ai])
	}
	return bsoncore.AppendDocumentEnd(b, idx)
}

func encodeProjectionRowToRawBSON(dst []byte, col *collections.Collection, materializer *collections.StoredDocumentJSONMaterializer, compiled *compiledMongoAggregate, row *query.Row) ([]byte, error) {
	var rawDocBytes []byte
	if len(compiled.sizeFields) > 0 {
		rawDocBytes = row.Document
		if len(rawDocBytes) == 0 {
			for ci, cn := range row.Columns {
				if cn == "__treedb_doc" && ci < len(row.Values) && row.Values[ci].Kind == query.KindBytes {
					rawDocBytes = row.Values[ci].Bytes
					break
				}
			}
		}
	}
	idx, b := bsoncore.AppendDocumentStart(dst)
	for ci, colName := range row.Columns {
		if colName == "__treedb_doc" {
			continue
		}
		if ci >= len(row.Values) {
			break
		}
		v := row.Values[ci]
		if path, isSize := compiled.sizeFields[colName]; isSize && (v.Kind == query.KindNull || v.Kind == query.KindMissing) && len(rawDocBytes) > 0 {
			if n, ok := rawDocArrayLength(col, materializer, rawDocBytes, path); ok {
				v = query.Int64Value(n)
			}
		}
		if colName == "_id" && (v.Kind == query.KindMissing || v.Kind == query.KindNull) && len(row.ID) > 0 {
			if rawID, err := decodePrimaryKeyRawValue(row.ID); err == nil {
				b = bsoncore.AppendValueElement(b, "_id", bsoncore.Value{
					Type: bsoncore.Type(rawID.Type),
					Data: rawID.Value,
				})
				continue
			}
			b = bsoncore.AppendStringElement(b, "_id", string(row.ID))
			continue
		}
		if colName == "_id" && v.Kind == query.KindString && len(row.ID) > 0 {
			// If stored _id was encoded via gateway primary key encoding, decode exact BSON type if possible.
			if rawID, err := decodePrimaryKeyRawValue(row.ID); err == nil {
				b = bsoncore.AppendValueElement(b, "_id", bsoncore.Value{
					Type: bsoncore.Type(rawID.Type),
					Data: rawID.Value,
				})
				continue
			}
		}
		if v.Kind == query.KindMissing {
			continue
		}
		b = appendQueryValueBSONElement(b, colName, v)
	}
	return bsoncore.AppendDocumentEnd(b, idx)
}

func encodeFullDocRowToRawBSON(
	dst []byte,
	col *collections.Collection,
	materializer *collections.StoredDocumentJSONMaterializer,
	compiled *compiledMongoAggregate,
	row *query.Row,
) ([]byte, error) {
	rawDocBytes := row.Document
	if len(rawDocBytes) == 0 && len(row.Values) > 0 && row.Values[0].Kind == query.KindBytes {
		rawDocBytes = row.Values[0].Bytes
	}
	if len(rawDocBytes) == 0 {
		idx, b := bsoncore.AppendDocumentStart(dst)
		return bsoncore.AppendDocumentEnd(b, idx)
	}
	var baseBSON wire.Document
	if col != nil {
		var err error
		baseBSON, err = storedDocumentToBSONWithFormat(col, col.MetaView().Options.DocumentFormat, materializer, rawDocBytes)
		if err != nil {
			return nil, err
		}
	} else {
		baseBSON = wire.Document(rawDocBytes)
	}

	hasOverlays := len(compiled.overlayCols) > 0
	hasExcludes := len(compiled.excludedFields) > 0
	if !hasOverlays && !hasExcludes {
		return append(dst, baseBSON...), nil
	}

	// Build map of overlay values from row.Columns / row.Values (skipping column 0 "_doc").
	overlays := make(map[string]query.Value, len(compiled.overlayCols))
	for ci := 1; ci < len(row.Columns) && ci < len(row.Values); ci++ {
		overlays[row.Columns[ci]] = row.Values[ci]
	}

	contents, ok := rawBSONContainerContents(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: baseBSON})
	if !ok {
		return nil, errors.New("Mongo gateway aggregate encountered malformed base BSON document")
	}

	idx, b := bsoncore.AppendDocumentStart(dst)
	emitted := make(map[string]struct{}, len(overlays))
	for len(contents) > 0 {
		elem, remaining, ok := bsoncore.ReadElement(contents)
		if !ok {
			return nil, errors.New("Mongo gateway aggregate encountered malformed BSON element")
		}
		key := elem.Key()
		if _, excl := compiled.excludedFields[key]; excl {
			contents = remaining
			continue
		}
		if ov, hasOv := overlays[key]; hasOv {
			emitted[key] = struct{}{}
			if ov.Kind != query.KindMissing {
				b = appendQueryValueBSONElement(b, key, ov)
			}
		} else {
			b = append(b, elem...)
		}
		contents = remaining
	}
	for _, ovName := range compiled.overlayCols {
		if _, done := emitted[ovName]; done {
			continue
		}
		if _, excl := compiled.excludedFields[ovName]; excl {
			continue
		}
		if ov, ok := overlays[ovName]; ok && ov.Kind != query.KindMissing {
			b = appendQueryValueBSONElement(b, ovName, ov)
		}
	}
	return bsoncore.AppendDocumentEnd(b, idx)
}

func appendQueryValueBSONElement(dst []byte, key string, v query.Value) []byte {
	switch v.Kind {
	case query.KindMissing:
		return dst
	case query.KindNull:
		return bsoncore.AppendNullElement(dst, key)
	case query.KindBool:
		return bsoncore.AppendBooleanElement(dst, key, v.Bool)
	case query.KindInt64:
		return bsoncore.AppendInt64Element(dst, key, v.I64)
	case query.KindFloat64:
		return bsoncore.AppendDoubleElement(dst, key, v.F64)
	case query.KindString:
		return bsoncore.AppendStringElement(dst, key, v.AsStringUnsafe())
	case query.KindBytes:
		return bsoncore.AppendBinaryElement(dst, key, 0x00, v.Bytes)
	case query.KindArray:
		idx, b := bsoncore.AppendArrayElementStart(dst, key)
		for i, elem := range v.Elems {
			b = appendQueryValueBSONElement(b, bsonArrayIndexKey(i), elem)
		}
		b, _ = bsoncore.AppendArrayEnd(b, idx)
		return b
	case query.KindObject:
		idx, b := bsoncore.AppendDocumentElementStart(dst, key)
		for i := 0; i+1 < len(v.Elems); i += 2 {
			k := v.Elems[i].AsStringUnsafe()
			b = appendQueryValueBSONElement(b, k, v.Elems[i+1])
		}
		b, _ = bsoncore.AppendDocumentEnd(b, idx)
		return b
	default:
		return bsoncore.AppendNullElement(dst, key)
	}
}

func cloneBSONRawValue(v bson.RawValue) bson.RawValue {
	return bson.RawValue{Type: v.Type, Value: bytes.Clone(v.Value)}
}

func decodePrimaryKeyRawValue(encoded []byte) (bson.RawValue, error) {
	if len(encoded) >= 2 && encoded[0] == primaryKeyPrefixBSONValue {
		return bson.RawValue{Type: bson.Type(encoded[1]), Value: encoded[2:]}, nil
	}
	return bson.RawValue{}, errors.New("unsupported primary key encoding")
}

// buildExplainQueryIRResponse builds the explain response for a TreeDB/query-backed aggregate.
func (s *Server) buildExplainQueryIRResponse(
	ctx context.Context,
	db, collection string,
	col *collections.Collection,
	missing bool,
	compiled *compiledMongoAggregate,
	verbosity string,
) (wire.Document, error) {
	var (
		explainPlan query.ExplainPlan
		stats       query.ExecutionStats
		returned    int64
		elapsedMS   int64
	)
	if missing {
		explainPlan = query.ExplainPlan{Route: query.RouteParallelProjectedScan}
	} else {
		cp, maxScan, err := s.compileQueryPlanForAggregate(col, db, compiled)
		if err != nil {
			return commandError(commandCodeBadValue, "BadValue", err.Error())
		}
		explainPlan = cp.Explain()
		if verbosity == "executionStats" {
			start := time.Now()
			res, err := cp.Execute(ctx)
			elapsedMS = time.Since(start).Milliseconds()
			if err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			if maxScan > 0 && res.Stats.RowsExamined > maxScan {
				return commandError(commandCodeBadValue, "BadValue", query.ErrScanLimitExceeded.Error())
			}
			stats = res.Stats
			docs, err := encodeQueryResultToBSONDocs(col, compiled, res)
			if err != nil {
				return commandError(commandCodeBadValue, "BadValue", err.Error())
			}
			returned = int64(len(docs))
		}
	}

	selIdxs := make(bson.A, 0, len(explainPlan.SelectedIndexes))
	for _, idx := range explainPlan.SelectedIndexes {
		selIdxs = append(selIdxs, idx)
	}
	pushed := make(bson.A, 0, len(explainPlan.PushedPredicates))
	for _, p := range explainPlan.PushedPredicates {
		pushed = append(pushed, p)
	}
	notes := make(bson.A, 0, len(explainPlan.Notes))
	for _, n := range explainPlan.Notes {
		notes = append(notes, n)
	}

	planner := bson.D{
		{Key: "namespace", Value: db + "." + collection},
		{Key: "treedbQueryRoute", Value: string(explainPlan.Route)},
		{Key: "winningPlan", Value: bson.D{
			{Key: "stage", Value: string(explainPlan.Route)},
			{Key: "treedbQueryRoute", Value: string(explainPlan.Route)},
			{Key: "selectedIndexes", Value: selIdxs},
			{Key: "pushedPredicates", Value: pushed},
		}},
		{Key: "notes", Value: notes},
		{Key: "maxScanDocuments", Value: int64(s.maxFindScanDocuments())},
	}
	resp := bson.D{{Key: "queryPlanner", Value: planner}}
	if verbosity == "executionStats" {
		resp = append(resp, bson.E{
			Key: "executionStats",
			Value: bson.D{
				{Key: "executionSuccess", Value: true},
				{Key: "nReturned", Value: returned},
				{Key: "documentsReturned", Value: returned},
				{Key: "executionTimeMillis", Value: elapsedMS},
				{Key: "treedbQueryRoute", Value: string(explainPlan.Route)},
				{Key: "rowsExamined", Value: stats.RowsExamined},
				{Key: "primaryDocsRead", Value: stats.PrimaryDocsRead},
				{Key: "fullDocsMaterialized", Value: stats.FullDocsMaterialized},
				{Key: "indexCandidates", Value: stats.IndexCandidates},
				{Key: "groupsCreated", Value: stats.GroupsCreated},
				{Key: "memoryBytesUsed", Value: stats.MemoryBytesUsed},
			},
		})
	}
	resp = append(resp, bson.E{Key: "ok", Value: 1.0})
	return marshalDocument(resp)
}

// aggregatePipelineNeedsQueryIR returns true when a MongoDB aggregate pipeline
// should be compiled and executed on the shared TreeDB/query IR engine.
func aggregatePipelineNeedsQueryIR(pipeline []wire.Document) bool {
	hasSort := false
	hasLimit := false
	for _, stageDoc := range pipeline {
		elems, err := bson.Raw(stageDoc).Elements()
		if err != nil || len(elems) != 1 {
			return true
		}
		name := elems[0].Key()
		val := elems[0].Value()
		switch name {
		case "$vectorSearch", "$search", "$unwind", "$lookup", "$addFields", "$set":
			return true
		case "$group":
			if err := validateCountDocumentsGroup(val); err != nil {
				return true
			}
		case "$project":
			projDoc, ok := val.DocumentOK()
			if !ok {
				return true
			}
			pelems, err := projDoc.Elements()
			if err != nil {
				return true
			}
			for _, pe := range pelems {
				if _, isFlag := bsonProjectBoolFlag(pe.Value()); !isFlag {
					return true
				}
			}
		case "$match":
			matchDoc, ok := val.DocumentOK()
			if !ok {
				return true
			}
			if _, _, _, err := parseFindFilter(wire.Document(matchDoc)); err != nil {
				return true
			}
		case "$sort":
			hasSort = true
		case "$limit":
			hasLimit = true
		case "$skip", "$count":
			// Handled by legacy or IR; check sort+limit below.
		default:
			// Unknown/unsupported stage: route through IR fail-closed BadValue.
			return true
		}
	}
	return hasSort && hasLimit
}

func rawDocArrayLength(col *collections.Collection, materializer *collections.StoredDocumentJSONMaterializer, stored []byte, path string) (int64, bool) {
	var raw wire.Document
	if col != nil {
		var err error
		raw, err = storedDocumentToBSONWithFormat(col, col.MetaView().Options.DocumentFormat, materializer, stored)
		if err != nil {
			return 0, false
		}
	} else {
		raw = wire.Document(stored)
	}
	v, ok := lookupRawBSONPath(raw, strings.Split(path, "."))
	if !ok || v.Type != bson.TypeArray {
		return 0, false
	}
	contents, ok := rawBSONContainerContents(v)
	if !ok {
		return 0, false
	}
	var count int64
	for len(contents) > 0 {
		_, next, ok := bsoncore.ReadElement(contents)
		if !ok {
			return 0, false
		}
		count++
		contents = next
	}
	return count, true
}
