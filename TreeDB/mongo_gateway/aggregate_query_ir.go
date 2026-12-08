package mongogateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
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
	plan                query.QueryPlan
	outputMode          mongoAggregateOutputMode
	groupIDKind         mongoAggregateGroupIDKind
	groupIDConstVal     bson.RawValue
	groupCompositeIDs   []string
	countField          string
	includeID           bool
	excludedFields      map[string]struct{}
	overlayCols         []string // columns in PostProject to overlay onto full doc (for $addFields/$set/$unwind/$lookup)
	unnestField         string
	unnestIndexAlias    string
	lookupAs            string
	lookupFrom          string
	postGroupProject    bool
	postGroupComputedID bool
	hasGroup            bool
	projectCols         []string
	sizeFields          map[string]string
	hasDocScratchCol    bool // output col -> field path for $size fallback on raw BSON/JSON arrays
	vectorSearchPath    string
	vectorSearchFilter  *query.Expr
	textSearchPaths     []string
	idIsIdentity        bool
	projectedComputed   map[string]struct{}
	sortKeys            map[string]struct{}
	projectIsInclusion  bool
	projectedVisible    map[string]struct{}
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
		outputMode:   aggOutputFullDoc,
		includeID:    true,
		idIsIdentity: true,
	}

	var (
		hasUnwind      bool
		hasLookup      bool
		hasAddFields   bool
		hasGroup       bool
		hasProject     bool
		hasSort        bool
		hasSkip        bool
		hasLimit       bool
		hasFinalProj   bool
		overlayExprs   []query.NamedExpr
		overlaySeen    = make(map[string]int)
		stageOverrides = make(map[string]*query.Expr)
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
			vecSpec, filterExpr, vecPath, err := parseVectorSearchStage(wire.Document(specDoc))
			if err != nil {
				return nil, err
			}
			compiled.plan.VectorSearch = vecSpec
			compiled.vectorSearchPath = vecPath
			if filterExpr != nil {
				compiled.vectorSearchFilter = filterExpr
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
			txtSpec, filterExpr, textPaths, err := parseTextSearchStage(wire.Document(specDoc))
			if err != nil {
				return nil, err
			}
			compiled.plan.TextSearch = txtSpec
			compiled.textSearchPaths = textPaths
			if filterExpr != nil {
				compiled.plan.Filter = combineAndExpr(compiled.plan.Filter, filterExpr)
			}

		case "$match":
			if hasProject || hasSort || hasSkip || hasLimit {
				return nil, errors.New("Mongo gateway aggregate does not support $match after $project, $sort, $skip, or $limit")
			}
			if !hasGroup && compiled.plan.VectorSearch != nil {
				return nil, errors.New("Mongo gateway aggregate does not support $match after $vectorSearch")
			}
			if !hasGroup && (hasUnwind || hasLookup || hasAddFields) {
				return nil, errors.New("Mongo gateway aggregate does not support $match after $unwind, $lookup, or $addFields/$set")
			}
			if hasGroup && compiled.outputMode == aggOutputCount {
				return nil, errors.New("Mongo gateway aggregate does not support $match after $count")
			}
			matchDoc, ok := stageVal.DocumentOK()
			if !ok {
				return nil, errors.New("Mongo gateway aggregate $match value must be a document")
			}
			expr, err := compileMongoMatchFilter(wire.Document(matchDoc), hasGroup)
			if err != nil {
				return nil, err
			}
			if expr != nil {
				if hasGroup {
					if compiled.groupIDKind != groupIDSingle && exprReferencesField(expr, "_id") {
						return nil, errors.New("Mongo gateway post-group $match on _id requires a single-field group _id")
					}
					if compiled.groupIDKind == groupIDSingle {
						expr = rewriteExprFieldRef(expr, "_id", "__treedb_group_id")
					}
					compiled.plan.Having = combineAndExpr(compiled.plan.Having, expr)
				} else {
					compiled.plan.Filter = combineAndExpr(compiled.plan.Filter, expr)
				}
			}

		case "$unwind":
			if hasGroup || hasProject || hasSort || hasSkip || hasLimit || hasAddFields || hasLookup {
				return nil, errors.New("Mongo gateway aggregate does not support $unwind after $group, $project, $sort, $skip, $limit, $addFields, $set, or $lookup")
			}
			if hasUnwind {
				return nil, errors.New("Mongo gateway aggregate supports at most one $unwind stage")
			}
			unnestSpec, err := parseUnwindStage(stageVal)
			if err != nil {
				return nil, err
			}
			if unnestSpec.Alias == "_doc" || unnestSpec.IndexAlias == "_doc" {
				return nil, errors.New("Mongo gateway aggregate $unwind does not support reserved field name _doc")
			}
			compiled.plan.Unnest = unnestSpec
			compiled.unnestField = unnestSpec.Alias
			compiled.unnestIndexAlias = unnestSpec.IndexAlias
			hasUnwind = true
			addOverlay(unnestSpec.Alias, query.Field(unnestSpec.Alias))
			stageOverrides[unnestSpec.Alias] = query.Field(unnestSpec.Alias)
			if unnestSpec.Alias == "_id" || unnestSpec.IndexAlias == "_id" {
				compiled.idIsIdentity = false
			}
			if unnestSpec.IndexAlias != "" {
				addOverlay(unnestSpec.IndexAlias, query.Field(unnestSpec.IndexAlias))
				stageOverrides[unnestSpec.IndexAlias] = query.Field(unnestSpec.IndexAlias)
			}

		case "$lookup":
			if hasGroup || hasProject || hasSort || hasSkip || hasLimit {
				return nil, errors.New("Mongo gateway aggregate does not support $lookup after $group, $project, $sort, $skip, or $limit")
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
			if lookupSpec.As == "_doc" {
				return nil, errors.New("Mongo gateway aggregate $lookup does not support reserved field name _doc")
			}
			if ov, ok := stageOverrides[lookupSpec.LocalField]; ok && ov != nil && ov.Kind == query.ExprFieldRef {
				lookupSpec.LocalField = ov.Path
			}
			compiled.plan.Lookup = lookupSpec
			compiled.lookupAs = lookupSpec.As
			compiled.lookupFrom = fromCol
			hasLookup = true
			if lookupSpec.As == "_id" {
				compiled.idIsIdentity = false
			}
			addOverlay(lookupSpec.As, query.Field(lookupSpec.As))
			stageOverrides[lookupSpec.As] = query.Field(lookupSpec.As)

		case "$addFields", "$set":
			if hasGroup || hasProject || hasSort || hasSkip || hasLimit || hasLookup {
				return nil, fmt.Errorf("Mongo gateway aggregate does not support %s after $group, $project, $sort, $skip, $limit, or $lookup", stageName)
			}
			addDoc, ok := stageVal.DocumentOK()
			if !ok {
				return nil, fmt.Errorf("Mongo gateway aggregate %s value must be a document", stageName)
			}
			elems, err := addDoc.Elements()
			if err != nil {
				return nil, err
			}
			stageExprs := make([]query.NamedExpr, 0, len(elems))
			stageOutNames := make([]string, 0, len(elems))
			for _, elem := range elems {
				k := elem.Key()
				if k == "" || strings.HasPrefix(k, "$") || strings.Contains(k, ".") || strings.HasPrefix(k, "__tdb_") || strings.HasPrefix(k, "__treedb_") {
					return nil, fmt.Errorf("Mongo gateway aggregate %s does not support dotted or invalid field name %q", stageName, k)
				}
				expr, err := compileMongoAggExprWithOverrides(elem.Value(), stageOverrides)
				if err != nil {
					return nil, err
				}
				stageExprs = append(stageExprs, query.NamedExpr{Name: aggPreProjectSlotName(k), Expr: expr})
				stageOutNames = append(stageOutNames, k)
			}
			for i := 0; i < len(stageExprs); i++ {
				slotName := stageExprs[i].Name
				referencedLater := false
				for j := i + 1; j < len(stageExprs); j++ {
					if exprReferencesField(stageExprs[j].Expr, slotName) {
						referencedLater = true
						break
					}
				}
				if referencedLater {
					snap := fmt.Sprintf("__tdb_stage%d_in_%s", stageIdx, slotName)
					compiled.plan.PreProject = append(compiled.plan.PreProject, query.NamedExpr{Name: snap, Expr: query.Field(slotName)})
					for j := i + 1; j < len(stageExprs); j++ {
						stageExprs[j].Expr = rewriteExprFieldRef(stageExprs[j].Expr, slotName, snap)
					}
				}
			}
			for i, ne := range stageExprs {
				outName := stageOutNames[i]
				if outName == "_id" {
					compiled.idIsIdentity = false
				}
				compiled.plan.PreProject = append(compiled.plan.PreProject, ne)
				addOverlay(outName, query.Field(ne.Name))
				stageOverrides[outName] = query.Field(ne.Name)
			}
			hasAddFields = true

		case "$project":
			if hasProject {
				return nil, errors.New("Mongo gateway aggregate supports at most one $project stage")
			}
			if hasGroup && compiled.outputMode == aggOutputCount {
				return nil, errors.New("Mongo gateway aggregate $project after $count is not supported")
			}
			hasProject = true
			projDoc, ok := stageVal.DocumentOK()
			if !ok {
				return nil, errors.New("Mongo gateway aggregate $project value must be a document")
			}
			parsedProj, err := parseComputedProjectStageWithOverrides(wire.Document(projDoc), stageOverrides)
			if err != nil {
				return nil, err
			}
			if hasGroup {
				if parsedProj.isExclusion {
					if compiled.excludedFields == nil {
						compiled.excludedFields = make(map[string]struct{})
					}
					for f := range parsedProj.excluded {
						compiled.excludedFields[f] = struct{}{}
					}
				} else if !parsedProj.includeID && len(parsedProj.namedExprs) == 0 {
					// {$project: {_id: 0}} excludes _id while preserving all other group fields.
					compiled.postGroupProject = false
				} else {
					if hasSort && len(compiled.plan.OrderBy) > 0 {
						sortFields := make(map[string]struct{}, len(compiled.plan.OrderBy))
						for _, ob := range compiled.plan.OrderBy {
							sortFields[ob.Field] = struct{}{}
						}
						for _, ne := range parsedProj.namedExprs {
							if _, isSortField := sortFields[ne.Name]; isSortField {
								isIdentity := ne.Expr != nil && ne.Expr.Kind == query.ExprFieldRef && ne.Expr.Path == ne.Name
								if !isIdentity {
									return nil, fmt.Errorf("Mongo gateway aggregate post-group $project cannot overwrite preceding $sort key %q", ne.Name)
								}
							}
						}
					}
					compiled.postGroupProject = true
					compiled.includeID = parsedProj.includeID
					compiled.projectCols = nil
					postGroupProjs = nil
					switch compiled.groupIDKind {
					case groupIDSingle:
						if parsedProj.includeID {
							hasExplicitID := false
							for _, ne := range parsedProj.namedExprs {
								if ne.Name == "_id" {
									hasExplicitID = true
									break
								}
							}
							if !hasExplicitID {
								postGroupProjs = append(postGroupProjs, query.NamedExpr{
									Name: "_id",
									Expr: query.Field("__treedb_group_id"),
								})
								compiled.projectCols = append(compiled.projectCols, "_id")
							}
						}
						for _, ne := range parsedProj.namedExprs {
							if ne.Name == "_id" && !(ne.Expr != nil && ne.Expr.Kind == query.ExprFieldRef && ne.Expr.Path == "_id") {
								compiled.postGroupComputedID = true
							}
							ne.Expr = rewriteExprFieldRef(ne.Expr, "_id", "__treedb_group_id")
							postGroupProjs = append(postGroupProjs, ne)
							compiled.projectCols = append(compiled.projectCols, ne.Name)
						}
					default:
						// For groupIDNull, groupIDConst, groupIDComposite, _id is synthesized
						// during row encoding when includeID is true, unless a computed _id
						// expression replaces it. Fail closed if a computed expression
						// references $_id directly.
						hasComputedID := false
						for _, ne := range parsedProj.namedExprs {
							if ne.Name == "_id" && !(ne.Expr != nil && ne.Expr.Kind == query.ExprFieldRef && ne.Expr.Path == "_id") {
								hasComputedID = true
								break
							}
						}
						if hasComputedID {
							compiled.includeID = false
							compiled.postGroupComputedID = true
						} else if compiled.groupIDKind == groupIDComposite && parsedProj.includeID {
							postGroupProjs = append(postGroupProjs, query.NamedExpr{
								Name: "__treedb_gid_obj",
								Expr: query.Field("__treedb_gid_obj"),
							})
						}
						for _, ne := range parsedProj.namedExprs {
							if ne.Name == "_id" && ne.Expr != nil && ne.Expr.Kind == query.ExprFieldRef && ne.Expr.Path == "_id" {
								// Plain {_id: 1} inclusion handled via synthesized _id in encodeGroupRowToRawBSON.
								continue
							}
							if exprReferencesField(ne.Expr, "_id") {
								return nil, errors.New("Mongo gateway aggregate post-group $project cannot reference $_id on null, constant, or composite group _id")
							}
							postGroupProjs = append(postGroupProjs, ne)
							compiled.projectCols = append(compiled.projectCols, ne.Name)
						}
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
				compiled.projectIsInclusion = true
				compiled.projectedVisible = make(map[string]struct{}, len(parsedProj.namedExprs)+1)
				for _, ne := range parsedProj.namedExprs {
					compiled.projectedVisible[ne.Name] = struct{}{}
				}
				compiled.idIsIdentity = compiled.idIsIdentity && parsedProj.includeID
				for _, ne := range parsedProj.namedExprs {
					isIdent := ne.Expr != nil && ne.Expr.Kind == query.ExprFieldRef && ne.Expr.Path == ne.Name
					if !isIdent {
						if compiled.projectedComputed == nil {
							compiled.projectedComputed = make(map[string]struct{})
						}
						if hasSort {
							if _, usedInSort := compiled.sortKeys[ne.Name]; usedInSort {
								return nil, fmt.Errorf("Mongo gateway aggregate does not support $project overwriting preceding $sort field %q", ne.Name)
							}
						}
						compiled.projectedComputed[ne.Name] = struct{}{}
						if ne.Name == "_id" {
							compiled.idIsIdentity = false
						}
					}
				}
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
					compiled.hasDocScratchCol = true
				}
			}

		case "$group":
			if hasGroup {
				return nil, errors.New("Mongo gateway aggregate supports at most one $group/$count stage")
			}
			if hasProject || hasSort || hasSkip || hasLimit {
				return nil, errors.New("Mongo gateway aggregate does not support $group after $project, $sort, $skip, or $limit")
			}
			groupDoc, ok := stageVal.DocumentOK()
			if !ok {
				return nil, errors.New("Mongo gateway aggregate $group value must be a document")
			}
			groupSpec, idKind, constVal, compositeKeys, err := parseGroupStageWithOverrides(wire.Document(groupDoc), stageOverrides)
			if err != nil {
				return nil, err
			}
			compiled.plan.GroupBy = groupSpec
			compiled.groupIDKind = idKind
			compiled.groupIDConstVal = constVal
			compiled.groupCompositeIDs = compositeKeys
			compiled.outputMode = aggOutputGroup
			compiled.hasGroup = true
			compiled.idIsIdentity = false
			hasGroup = true
			stageOverrides = make(map[string]*query.Expr, len(groupSpec.Aggs))
			for _, agg := range groupSpec.Aggs {
				stageOverrides[agg.Name] = query.Field(agg.Name)
			}

		case "$count":
			if hasGroup {
				return nil, errors.New("Mongo gateway aggregate supports at most one $group/$count stage")
			}
			if hasProject || hasSort || hasSkip || hasLimit {
				return nil, errors.New("Mongo gateway aggregate does not support $count after $project, $sort, $skip, or $limit")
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
			compiled.idIsIdentity = false
			hasGroup = true

		case "$sort":
			if hasSort {
				return nil, errors.New("Mongo gateway aggregate supports at most one $sort stage")
			}
			if hasSkip || hasLimit {
				return nil, errors.New("Mongo gateway aggregate does not support $sort after $skip or $limit")
			}
			sortDoc, ok := stageVal.DocumentOK()
			if !ok {
				return nil, errors.New("Mongo gateway aggregate $sort value must be a document")
			}
			orderBy, err := parseSortStageToOrderBy(wire.Document(sortDoc), compiled, stageOverrides)
			if err != nil {
				return nil, err
			}
			if hasProject && !hasGroup {
				if sortElems, sErr := sortDoc.Elements(); sErr == nil {
					for _, se := range sortElems {
						k := se.Key()
						if _, computed := compiled.projectedComputed[k]; computed {
							return nil, fmt.Errorf("Mongo gateway aggregate does not support $sort on computed $project field %q", k)
						}
						if compiled.projectIsInclusion {
							if _, vis := compiled.projectedVisible[k]; !vis && !(k == "_id" && compiled.includeID) {
								return nil, fmt.Errorf("Mongo gateway aggregate does not support $sort on field %q removed by preceding $project", k)
							}
						} else if _, excl := compiled.excludedFields[k]; excl {
							return nil, fmt.Errorf("Mongo gateway aggregate does not support $sort on field %q excluded by preceding $project", k)
						}
					}
				}
			}
			if hasProject && hasGroup {
				if sortElems, sErr := sortDoc.Elements(); sErr == nil {
					var vis map[string]struct{}
					if compiled.postGroupProject {
						vis = make(map[string]struct{}, len(compiled.projectCols)+1)
						for _, c := range compiled.projectCols {
							vis[c] = struct{}{}
						}
						if compiled.includeID {
							vis["_id"] = struct{}{}
						}
					}
					for _, se := range sortElems {
						k := se.Key()
						if compiled.postGroupProject {
							if _, ok := vis[k]; !ok {
								return nil, fmt.Errorf("Mongo gateway aggregate does not support $sort on field %q removed by preceding post-group $project", k)
							}
						} else if _, excl := compiled.excludedFields[k]; excl {
							return nil, fmt.Errorf("Mongo gateway aggregate does not support $sort on field %q excluded by preceding post-group $project", k)
						}
					}
				}
			}
			if sortElems, sErr := sortDoc.Elements(); sErr == nil {
				if compiled.sortKeys == nil {
					compiled.sortKeys = make(map[string]struct{}, len(sortElems))
				}
				for _, se := range sortElems {
					compiled.sortKeys[se.Key()] = struct{}{}
				}
			}
			compiled.plan.OrderBy = orderBy
			hasSort = true

		case "$skip":
			if hasSkip {
				return nil, errors.New("Mongo gateway aggregate supports at most one $skip stage")
			}
			if hasLimit {
				return nil, errors.New("Mongo gateway aggregate does not support $skip after $limit")
			}
			amount, ok := strictBSONInt64(stageVal)
			if !ok || amount < 0 || amount > math.MaxInt32 {
				return nil, errors.New("Mongo gateway aggregate $skip must be a non-negative integer")
			}
			compiled.plan.Offset = int(amount)
			hasSkip = true

		case "$limit":
			if hasLimit {
				return nil, errors.New("Mongo gateway aggregate supports at most one $limit stage")
			}
			amount, ok := strictBSONInt64(stageVal)
			if !ok || amount <= 0 || amount > math.MaxInt32 {
				return nil, errors.New("Mongo gateway aggregate $limit must be a positive integer")
			}
			compiled.plan.Limit = int(amount)
			hasLimit = true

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

func parseVectorSearchStage(doc wire.Document) (*query.VectorSearchSpec, *query.Expr, string, error) {
	elems, err := bson.Raw(doc).Elements()
	if err != nil {
		return nil, nil, "", err
	}
	spec := &query.VectorSearchSpec{}
	var (
		hasQueryVec bool
		hasLimit    bool
		path        string
		filterExpr  *query.Expr
	)
	for _, elem := range elems {
		switch elem.Key() {
		case "index":
			v, ok := elem.Value().StringValueOK()
			if !ok {
				return nil, nil, "", errors.New("Mongo gateway $vectorSearch index must be a string")
			}
			spec.IndexName = v
		case "path":
			v, ok := elem.Value().StringValueOK()
			if !ok || v == "" {
				return nil, nil, "", errors.New("Mongo gateway $vectorSearch path must be a non-empty string")
			}
			path = v
		case "queryVector":
			arr, ok := elem.Value().ArrayOK()
			if !ok {
				return nil, nil, "", errors.New("Mongo gateway $vectorSearch queryVector must be an array")
			}
			vals, err := arr.Values()
			if err != nil || len(vals) == 0 {
				return nil, nil, "", errors.New("Mongo gateway $vectorSearch queryVector must be a non-empty numeric array")
			}
			vec := make([]float32, len(vals))
			for i, v := range vals {
				f, ok := bsonNumericToFloat64(v)
				if !ok {
					return nil, nil, "", errors.New("Mongo gateway $vectorSearch queryVector elements must be numeric")
				}
				vec[i] = float32(f)
			}
			spec.Query = vec
			hasQueryVec = true
		case "numCandidates":
			n, ok := strictBSONInt64(elem.Value())
			if !ok || n <= 0 || n > math.MaxInt32 {
				return nil, nil, "", errors.New("Mongo gateway $vectorSearch numCandidates must be a positive integer")
			}
			spec.EfSearch = int(n)
		case "limit":
			n, ok := strictBSONInt64(elem.Value())
			if !ok || n <= 0 || n > math.MaxInt32 {
				return nil, nil, "", errors.New("Mongo gateway $vectorSearch limit must be a positive integer")
			}
			spec.TopK = int(n)
			hasLimit = true
		case "exact":
			b, ok := elem.Value().BooleanOK()
			if !ok {
				return nil, nil, "", errors.New("Mongo gateway $vectorSearch exact must be a boolean")
			}
			if b {
				return nil, nil, "", errors.New("Mongo gateway $vectorSearch does not support exact: true")
			}
		case "filter":
			fdoc, ok := elem.Value().DocumentOK()
			if !ok {
				return nil, nil, "", errors.New("Mongo gateway $vectorSearch filter must be a document")
			}
			fe, err := compileMongoMatchFilter(wire.Document(fdoc), false)
			if err != nil {
				return nil, nil, "", err
			}
			filterExpr = fe
		default:
			return nil, nil, "", fmt.Errorf("Mongo gateway $vectorSearch does not support option %q", elem.Key())
		}
	}
	if !hasQueryVec {
		return nil, nil, "", errors.New("Mongo gateway $vectorSearch requires queryVector")
	}
	if !hasLimit {
		return nil, nil, "", errors.New("Mongo gateway $vectorSearch requires limit")
	}
	return spec, filterExpr, path, nil
}

func parseTextSearchStage(doc wire.Document) (*query.TextSearchSpec, *query.Expr, []string, error) {
	elems, err := bson.Raw(doc).Elements()
	if err != nil {
		return nil, nil, nil, err
	}
	var textPaths []string
	collectSearchPath := func(v bson.RawValue) error {
		if s, ok := v.StringValueOK(); ok {
			if strings.TrimSpace(s) == "" {
				return errors.New("Mongo gateway $search path must be non-empty")
			}
			textPaths = append(textPaths, s)
			return nil
		}
		arr, ok := v.ArrayOK()
		if !ok {
			return errors.New("Mongo gateway $search path must be a string or array")
		}
		vals, err := arr.Values()
		if err != nil || len(vals) == 0 {
			return errors.New("Mongo gateway $search path array must be non-empty")
		}
		for _, item := range vals {
			s, ok := item.StringValueOK()
			if !ok || strings.TrimSpace(s) == "" {
				return errors.New("Mongo gateway $search path array elements must be non-empty strings")
			}
			textPaths = append(textPaths, s)
		}
		return nil
	}
	spec := &query.TextSearchSpec{}
	var (
		hasClause       bool
		hasTextClause   bool
		hasPhraseClause bool
		filterExpr      *query.Expr
	)
	parseTextClause := func(v bson.RawValue) error {
		if hasTextClause {
			return errors.New("Mongo gateway $search supports at most one text clause")
		}
		hasTextClause = true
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
				if err := collectSearchPath(te.Value()); err != nil {
					return err
				}
			default:
				return fmt.Errorf("Mongo gateway $search text does not support option %q", te.Key())
			}
		}
		if len(textPaths) == 0 {
			return errors.New("Mongo gateway $search text clause requires path")
		}
		return nil
	}
	parsePhraseClause := func(v bson.RawValue) error {
		if hasPhraseClause {
			return errors.New("Mongo gateway $search supports at most one phrase clause")
		}
		hasPhraseClause = true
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
				if err := collectSearchPath(pe.Value()); err != nil {
					return err
				}
			default:
				return fmt.Errorf("Mongo gateway $search phrase does not support option %q", pe.Key())
			}
		}
		if len(textPaths) == 0 {
			return errors.New("Mongo gateway $search phrase clause requires path")
		}
		spec.Phrase = pq
		return nil
	}

	for _, elem := range elems {
		switch elem.Key() {
		case "index":
			v, ok := elem.Value().StringValueOK()
			if !ok {
				return nil, nil, nil, errors.New("Mongo gateway $search index must be a string")
			}
			spec.IndexName = v
		case "text":
			if err := parseTextClause(elem.Value()); err != nil {
				return nil, nil, nil, err
			}
		case "phrase":
			if err := parsePhraseClause(elem.Value()); err != nil {
				return nil, nil, nil, err
			}
		case "filter":
			fdoc, ok := elem.Value().DocumentOK()
			if !ok {
				return nil, nil, nil, errors.New("Mongo gateway $search filter must be a document")
			}
			fe, err := compileMongoMatchFilter(wire.Document(fdoc), false)
			if err != nil {
				return nil, nil, nil, err
			}
			filterExpr = combineAndExpr(filterExpr, fe)
		case "compound":
			cdoc, ok := elem.Value().DocumentOK()
			if !ok {
				return nil, nil, nil, errors.New("Mongo gateway $search compound must be a document")
			}
			celems, err := cdoc.Elements()
			if err != nil {
				return nil, nil, nil, err
			}
			for _, ce := range celems {
				switch ce.Key() {
				case "must", "filter":
					arr, ok := ce.Value().ArrayOK()
					if !ok {
						return nil, nil, nil, fmt.Errorf("Mongo gateway $search compound.%s must be an array", ce.Key())
					}
					vals, err := arr.Values()
					if err != nil {
						return nil, nil, nil, err
					}
					for _, cv := range vals {
						subdoc, ok := cv.DocumentOK()
						if !ok {
							return nil, nil, nil, errors.New("Mongo gateway $search compound clause must be a document")
						}
						subElems, err := subdoc.Elements()
						if err != nil {
							return nil, nil, nil, err
						}
						hasSearchOp := false
						hasFilterField := false
						for _, se := range subElems {
							if se.Key() == "text" || se.Key() == "phrase" {
								hasSearchOp = true
							} else {
								hasFilterField = true
							}
						}
						if hasSearchOp && hasFilterField {
							return nil, nil, nil, errors.New("Mongo gateway $search compound clause cannot mix search operators with filter fields")
						}
						if hasSearchOp {
							if ce.Key() == "filter" {
								return nil, nil, nil, errors.New("Mongo gateway $search compound.filter does not support scoring text or phrase clauses")
							}
							for _, se := range subElems {
								switch se.Key() {
								case "text":
									if err := parseTextClause(se.Value()); err != nil {
										return nil, nil, nil, err
									}
								case "phrase":
									if err := parsePhraseClause(se.Value()); err != nil {
										return nil, nil, nil, err
									}
								}
							}
						} else if len(subElems) > 0 {
							fe, err := compileMongoMatchFilter(wire.Document(subdoc), false)
							if err != nil {
								return nil, nil, nil, err
							}
							filterExpr = combineAndExpr(filterExpr, fe)
						}
					}
				default:
					return nil, nil, nil, fmt.Errorf("Mongo gateway $search compound does not support %q", ce.Key())
				}
			}
		default:
			return nil, nil, nil, fmt.Errorf("Mongo gateway $search does not support option %q", elem.Key())
		}
	}
	if !hasClause {
		return nil, nil, nil, errors.New("Mongo gateway $search requires text or phrase clause")
	}
	if hasTextClause && hasPhraseClause {
		return nil, nil, nil, errors.New("Mongo gateway $search does not support combining text and phrase clauses")
	}
	return spec, filterExpr, textPaths, nil
}

func parseUnwindStage(val bson.RawValue) (*query.UnnestSpec, error) {
	if s, ok := val.StringValueOK(); ok {
		if !strings.HasPrefix(s, "$") || len(s) < 2 {
			return nil, errors.New("Mongo gateway aggregate $unwind path must start with '$'")
		}
		path := s[1:]
		if strings.Contains(path, ".") {
			return nil, fmt.Errorf("Mongo gateway aggregate $unwind does not support dotted nested path %q", path)
		}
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
				return nil, errors.New("Mongo gateway aggregate $unwind.path must start with '$'")
			}
			if strings.Contains(s[1:], ".") {
				return nil, fmt.Errorf("Mongo gateway aggregate $unwind does not support dotted nested path %q", s[1:])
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
			if strings.Contains(s, ".") {
				return nil, fmt.Errorf("Mongo gateway aggregate $unwind does not support dotted includeArrayIndex %q", s)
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
			if !ok || v == "" || strings.HasPrefix(v, "$") || strings.Contains(v, ".") {
				return nil, "", errors.New("Mongo gateway aggregate $lookup.as must be a non-empty top-level field name")
			}
			as = v
		default:
			return nil, "", fmt.Errorf("Mongo gateway aggregate $lookup does not support option %q", elem.Key())
		}
	}
	if from == "" || localField == "" || foreignField == "" || as == "" {
		return nil, "", errors.New("Mongo gateway aggregate $lookup requires from, localField, foreignField, and as")
	}
	if strings.Contains(localField, ".") || strings.Contains(foreignField, ".") {
		return nil, "", errors.New("Mongo gateway aggregate $lookup does not support dotted localField or foreignField")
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

func parseGroupStageWithOverrides(doc wire.Document, overrides map[string]*query.Expr) (*query.GroupBySpec, mongoAggregateGroupIDKind, bson.RawValue, []string, error) {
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
					expr, err := compileMongoAggExprWithOverrides(val, overrides)
					if err != nil {
						return nil, groupIDNone, bson.RawValue{}, nil, err
					}
					idKind = groupIDSingle
					spec.Keys = []query.NamedExpr{{Name: "__treedb_group_id", Expr: expr}}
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
					expr, err := compileMongoAggExprWithOverrides(val, overrides)
					if err != nil {
						return nil, groupIDNone, bson.RawValue{}, nil, err
					}
					idKind = groupIDSingle
					spec.Keys = []query.NamedExpr{{Name: "__treedb_group_id", Expr: expr}}
				} else {
					idKind = groupIDComposite
					objArgs := make([]*query.Expr, 0, len(idElems)*2)
					for _, ie := range idElems {
						expr, err := compileMongoAggExprWithOverrides(ie.Value(), overrides)
						if err != nil {
							return nil, groupIDNone, bson.RawValue{}, nil, err
						}
						objArgs = append(objArgs, query.Lit(query.StringValue(ie.Key())), expr)
						compositeKeys = append(compositeKeys, ie.Key())
					}
					spec.Keys = []query.NamedExpr{{Name: "__treedb_gid_obj", Expr: query.Call("MAKE_OBJECT", objArgs...)}}
				}
			case bson.TypeArray:
				idExpr, err := compileMongoAggExprWithOverrides(val, overrides)
				if err != nil {
					return nil, groupIDNone, bson.RawValue{}, nil, err
				}
				idKind = groupIDSingle
				spec.Keys = []query.NamedExpr{{Name: "__treedb_group_id", Expr: idExpr}}
			default:
				idKind = groupIDConst
				constVal = cloneBSONRawValue(val)
			}
			continue
		}

		// Accumulator field
		if key == "__treedb_group_id" || key == "__treedb_gid_obj" {
			return nil, groupIDNone, bson.RawValue{}, nil, fmt.Errorf("Mongo gateway aggregate $group invalid accumulator field %q", key)
		}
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
				expr, err := compileMongoAggExprWithOverrides(accArg, overrides)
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
			expr, err := compileMongoAggExprWithOverrides(accArg, overrides)
			if err != nil {
				return nil, groupIDNone, bson.RawValue{}, nil, err
			}
			spec.Aggs = append(spec.Aggs, query.AggSpec{Name: key, Op: query.AggAvg, Expr: expr})
		case "$min":
			expr, err := compileMongoAggExprWithOverrides(accArg, overrides)
			if err != nil {
				return nil, groupIDNone, bson.RawValue{}, nil, err
			}
			spec.Aggs = append(spec.Aggs, query.AggSpec{Name: key, Op: query.AggMin, Expr: expr})
		case "$max":
			expr, err := compileMongoAggExprWithOverrides(accArg, overrides)
			if err != nil {
				return nil, groupIDNone, bson.RawValue{}, nil, err
			}
			spec.Aggs = append(spec.Aggs, query.AggSpec{Name: key, Op: query.AggMax, Expr: expr})
		case "$first":
			expr, err := compileMongoAggExprWithOverrides(accArg, overrides)
			if err != nil {
				return nil, groupIDNone, bson.RawValue{}, nil, err
			}
			spec.Aggs = append(spec.Aggs, query.AggSpec{Name: key, Op: query.AggFirst, Expr: expr})
		case "$last":
			expr, err := compileMongoAggExprWithOverrides(accArg, overrides)
			if err != nil {
				return nil, groupIDNone, bson.RawValue{}, nil, err
			}
			spec.Aggs = append(spec.Aggs, query.AggSpec{Name: key, Op: query.AggLast, Expr: expr})
		case "$push":
			expr, err := compileMongoAggExprWithOverrides(accArg, overrides)
			if err != nil {
				return nil, groupIDNone, bson.RawValue{}, nil, err
			}
			spec.Aggs = append(spec.Aggs, query.AggSpec{Name: key, Op: query.AggPush, Expr: expr})
		case "$addToSet":
			expr, err := compileMongoAggExprWithOverrides(accArg, overrides)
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

func parseComputedProjectStageWithOverrides(doc wire.Document, overrides map[string]*query.Expr) (parsedComputedProject, error) {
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
		if k == "" || strings.HasPrefix(k, "$") || strings.Contains(k, ".") {
			return parsedComputedProject{}, fmt.Errorf("Mongo gateway aggregate $project does not support dotted or invalid field %q", k)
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
				var incExpr *query.Expr
				if ov, ok := overrides[k]; ok {
					incExpr = ov
				} else if k == "_score" || k == "_doc" {
					incExpr = query.Call("MONGO_AGG_PATH", query.Field("_doc"), query.Lit(query.StringValue(k)))
				} else {
					incExpr = query.Field(k)
				}
				out.namedExprs = append(out.namedExprs, query.NamedExpr{Name: k, Expr: incExpr})
			} else {
				hasExclusion = true
				out.excluded[k] = struct{}{}
			}
			continue
		}
		// Computed expression
		hasInclusion = true
		expr, err := compileMongoAggExprWithOverrides(v, overrides)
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
		return v.Int32() != 0, true
	case bson.TypeInt64:
		return v.Int64() != 0, true
	case bson.TypeDouble:
		f := v.Double()
		if math.IsNaN(f) {
			return true, true
		}
		return f != 0, true
	}
	return false, false
}

func parseSortStageToOrderBy(doc wire.Document, compiled *compiledMongoAggregate, overrides map[string]*query.Expr) ([]query.OrderBySpec, error) {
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
		if strings.Contains(field, ".") {
			return nil, fmt.Errorf("Mongo gateway aggregate does not support dotted $sort key %q", field)
		}
		if !compiled.hasGroup && (field == "_score" || field == "_doc") {
			if ov, ok := overrides[field]; ok && ov != nil && ov.Kind == query.ExprFieldRef {
				field = ov.Path
			} else {
				return nil, fmt.Errorf("Mongo gateway aggregate does not support $sort on reserved metadata field %q", field)
			}
		}
		if compiled.hasGroup && !compiled.postGroupComputedID && compiled.groupIDKind == groupIDSingle && field == "_id" {
			field = "__treedb_group_id"
		}
		if compiled.hasGroup && !compiled.postGroupComputedID && compiled.groupIDKind == groupIDComposite && field == "_id" {
			orderBy = append(orderBy, query.OrderBySpec{Field: "__treedb_gid_obj", Desc: desc, NullsLast: desc})
			continue
		}
		orderBy = append(orderBy, query.OrderBySpec{Field: field, Desc: desc, NullsLast: desc})
	}
	return orderBy, nil
}

// compileMongoMatchFilter compiles a MongoDB $match filter document into a TreeDB/query Expr.
func compileMongoMatchFilter(doc wire.Document, postGroup bool) (*query.Expr, error) {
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
				e, err := compileMongoMatchFilter(wire.Document(d), postGroup)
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
				e, err := compileMongoMatchFilter(wire.Document(d), postGroup)
				if err != nil {
					return nil, err
				}
				if e == nil {
					e = query.Lit(query.BoolValue(true))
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
				e, err := compileMongoMatchFilter(wire.Document(d), postGroup)
				if err != nil {
					return nil, err
				}
				if e == nil {
					e = query.Lit(query.BoolValue(true))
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
			e, err := compileMongoFieldPredicate(key, val, postGroup)
			if err != nil {
				return nil, err
			}
			sub = e
		}
		root = combineAndExpr(root, sub)
	}
	markMatchArrayElem(root)
	return root, nil
}

func markMatchArrayElem(e *query.Expr) {
	if e == nil {
		return
	}
	if e.Kind == query.ExprFunc && strings.EqualFold(e.FuncName, "MONGO_ELEM_MATCH") {
		if len(e.Args) > 0 {
			markMatchArrayElem(e.Args[0])
		}
		// Document-mode $elemMatch allows array-element matching on embedded document fields;
		// scalar-mode $elemMatch evaluates operators directly on each array element while
		// preserving MongoDB range type bracketing.
		docMode := len(e.Args) >= 3 && e.Args[2].Kind == query.ExprLiteral && e.Args[2].Lit.Kind == query.KindBool && e.Args[2].Lit.Bool
		if len(e.Args) > 1 {
			if docMode {
				markMatchArrayElem(e.Args[1])
			} else {
				markMongoScalarElemPredicate(e.Args[1])
			}
		}
		return
	}
	if e.Kind == query.ExprBinary || e.Kind == query.ExprInList || e.Kind == query.ExprRegex {
		e.MatchArrayElem = true
	}
	markMatchArrayElem(e.Left)
	markMatchArrayElem(e.Right)
	markMatchArrayElem(e.Child)
	for _, a := range e.Args {
		markMatchArrayElem(a)
	}
}

func markMongoScalarElemPredicate(e *query.Expr) {
	if e == nil {
		return
	}
	if e.Kind == query.ExprFunc && strings.EqualFold(e.FuncName, "MONGO_ELEM_MATCH") {
		if len(e.Args) > 0 {
			markMongoScalarElemPredicate(e.Args[0])
		}
		docMode := len(e.Args) >= 3 && e.Args[2].Kind == query.ExprLiteral && e.Args[2].Lit.Kind == query.KindBool && e.Args[2].Lit.Bool
		if len(e.Args) > 1 {
			if docMode {
				markMatchArrayElem(e.Args[1])
			} else {
				markMongoScalarElemPredicate(e.Args[1])
			}
		}
		return
	}
	if e.Kind == query.ExprBinary {
		e.MongoTypeBracket = true
	}
	markMongoScalarElemPredicate(e.Left)
	markMongoScalarElemPredicate(e.Right)
	markMongoScalarElemPredicate(e.Child)
	for _, a := range e.Args {
		markMongoScalarElemPredicate(a)
	}
}

func bsonPredicateValueToQueryValue(field string, v bson.RawValue, postGroup bool) (query.Value, error) {
	return bsonRawToQueryValue(v)
}

func bsonPredicateArrayToQueryValues(field string, v bson.RawValue, postGroup bool) ([]query.Value, error) {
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
		qv, err := bsonPredicateValueToQueryValue(field, elem, postGroup)
		if err != nil {
			return nil, err
		}
		out[i] = qv
	}
	return out, nil
}

func compileMongoFieldPredicate(field string, val bson.RawValue, postGroup bool) (*query.Expr, error) {
	fieldExpr := query.Field(field)
	isDottedRaw := strings.Contains(field, ".")
	if isDottedRaw {
		if val.Type == bson.TypeArray {
			return nil, fmt.Errorf("Mongo gateway $match does not support array operand on dotted path %q", field)
		}
		if !postGroup {
			fieldExpr = query.Call("MONGO_PATH", query.Field("_doc"), query.Lit(query.StringValue(field)))
		} else {
			dot := strings.IndexByte(field, '.')
			fieldExpr = query.Call("MONGO_PATH", query.Field(field[:dot]), query.Lit(query.StringValue(field[dot+1:])))
		}
	} else if !postGroup && (field == "_score" || field == "_doc") {
		fieldExpr = query.Call("MONGO_PATH", query.Field("_doc"), query.Lit(query.StringValue(field)))
	}
	return compileMongoFieldPredicateForExpr(field, fieldExpr, val, postGroup, isDottedRaw, 0)
}

func compileMongoFieldPredicateForExpr(field string, fieldExpr *query.Expr, val bson.RawValue, postGroup bool, isDottedRaw bool, depth int) (*query.Expr, error) {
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
					if isDottedRaw && ov.Type == bson.TypeArray {
						return nil, fmt.Errorf("Mongo gateway $match does not support array operand on dotted path %q", field)
					}
					qv, err := bsonPredicateValueToQueryValue(field, ov, postGroup)
					if err != nil {
						return nil, err
					}
					pred = query.Eq(fieldExpr, query.Lit(qv))
				case "$ne":
					if isDottedRaw && ov.Type == bson.TypeArray {
						return nil, fmt.Errorf("Mongo gateway $match does not support array operand on dotted path %q", field)
					}
					qv, err := bsonPredicateValueToQueryValue(field, ov, postGroup)
					if err != nil {
						return nil, err
					}
					pred = query.Neq(fieldExpr, query.Lit(qv))
				case "$gt":
					if field == "_id" && !postGroup {
						return nil, errors.New("Mongo gateway aggregate $match does not support range predicate $gt on _id")
					}
					qv, err := bsonRawToQueryValue(ov)
					if err != nil {
						return nil, err
					}
					pred = query.Gt(fieldExpr, query.Lit(qv))
				case "$gte":
					if field == "_id" && !postGroup {
						return nil, errors.New("Mongo gateway aggregate $match does not support range predicate $gte on _id")
					}
					qv, err := bsonRawToQueryValue(ov)
					if err != nil {
						return nil, err
					}
					pred = query.Gte(fieldExpr, query.Lit(qv))
				case "$lt":
					if field == "_id" && !postGroup {
						return nil, errors.New("Mongo gateway aggregate $match does not support range predicate $lt on _id")
					}
					qv, err := bsonRawToQueryValue(ov)
					if err != nil {
						return nil, err
					}
					pred = query.Lt(fieldExpr, query.Lit(qv))
				case "$lte":
					if field == "_id" && !postGroup {
						return nil, errors.New("Mongo gateway aggregate $match does not support range predicate $lte on _id")
					}
					qv, err := bsonRawToQueryValue(ov)
					if err != nil {
						return nil, err
					}
					pred = query.Lte(fieldExpr, query.Lit(qv))
				case "$in":
					list, err := bsonPredicateArrayToQueryValues(field, ov, postGroup)
					if err != nil {
						return nil, fmt.Errorf("Mongo gateway $in on %q: %w", field, err)
					}
					if isDottedRaw {
						for _, item := range list {
							if item.Kind == query.KindArray {
								return nil, fmt.Errorf("Mongo gateway $match does not support array operand in $in on dotted path %q", field)
							}
						}
					}
					pred = query.In(fieldExpr, list...)
				case "$nin":
					list, err := bsonPredicateArrayToQueryValues(field, ov, postGroup)
					if err != nil {
						return nil, fmt.Errorf("Mongo gateway $nin on %q: %w", field, err)
					}
					if isDottedRaw {
						for _, item := range list {
							if item.Kind == query.KindArray {
								return nil, fmt.Errorf("Mongo gateway $match does not support array operand in $nin on dotted path %q", field)
							}
						}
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
						for _, ch := range opts {
							if ch != 'i' {
								return nil, fmt.Errorf("Mongo gateway $regex on %q does not support option %q", field, string(ch))
							}
						}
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
					for _, ch := range opts {
						if ch != 'i' {
							return nil, fmt.Errorf("Mongo gateway $regex on %q does not support option %q", field, string(ch))
						}
					}
					regexCI = strings.Contains(opts, "i")
				case "$size":
					if isDottedRaw {
						return nil, fmt.Errorf("Mongo gateway $match does not support dotted $size predicate on %q", field)
					}
					n, ok := strictBSONInt64(ov)
					if !ok || n < 0 {
						return nil, fmt.Errorf("Mongo gateway $size on %q must be a non-negative integer", field)
					}
					pred = query.Eq(query.Call("ARRAY_LENGTH", fieldExpr), query.Lit(query.Int64Value(n)))
				case "$not":
					switch ov.Type {
					case bson.TypeRegex:
					case bson.TypeEmbeddedDocument:
						notElems, nerr := ov.Document().Elements()
						if nerr != nil || len(notElems) == 0 || !strings.HasPrefix(notElems[0].Key(), "$") {
							return nil, fmt.Errorf("Mongo gateway $not on %q requires an operator document or regex", field)
						}
					default:
						return nil, fmt.Errorf("Mongo gateway $not on %q requires an operator document or regex", field)
					}
					inner, err := compileMongoFieldPredicateForExpr(field, fieldExpr, ov, postGroup, isDottedRaw, depth)
					if err != nil {
						return nil, err
					}
					pred = query.Not(inner)
				case "$type":
					if depth > 0 {
						return nil, fmt.Errorf("Mongo gateway $match does not support nested $type inside $elemMatch on %q", field)
					}
					if _, err := parseTypeOperand(ov); err != nil {
						return nil, err
					}
					qv, err := bsonRawToQueryValue(ov)
					if err != nil {
						return nil, err
					}
					pred = query.Call("MONGO_TYPE", fieldExpr, query.Lit(qv))
				case "$mod":
					divisor, remainder, err := parseModOperand(ov)
					if err != nil {
						return nil, err
					}
					if field == "$elem" {
						pred = query.Call("MONGO_MOD", fieldExpr, query.Lit(query.Int64Value(divisor)), query.Lit(query.Int64Value(remainder)), query.Lit(query.BoolValue(true)))
					} else {
						pred = query.Call("MONGO_MOD", fieldExpr, query.Lit(query.Int64Value(divisor)), query.Lit(query.Int64Value(remainder)))
					}
				case "$all":
					if isDottedRaw {
						return nil, fmt.Errorf("Mongo gateway $match does not support dotted $all predicate on %q", field)
					}
					arr, ok := ov.ArrayOK()
					if !ok {
						return nil, fmt.Errorf("Mongo gateway $all on %q must be an array", field)
					}
					vals, err := arr.Values()
					if err != nil {
						return nil, err
					}
					if len(vals) == 0 {
						pred = query.Call("MONGO_ALL", fieldExpr, query.Lit(query.ArrayValue(nil)))
					} else {
						var plainVals []query.Value
						sawElemMatch := false
						sawNonElemMatch := false
						for _, item := range vals {
							if item.Type == bson.TypeEmbeddedDocument {
								itemElems, ierr := item.Document().Elements()
								if ierr != nil {
									return nil, ierr
								}
								if len(itemElems) == 1 && itemElems[0].Key() == "$elemMatch" {
									if sawNonElemMatch {
										return nil, fmt.Errorf("Mongo gateway $all on %q cannot mix $elemMatch with non-$elemMatch elements", field)
									}
									sawElemMatch = true
									if isDottedRaw {
										return nil, fmt.Errorf("Mongo gateway $match does not support dotted $all/$elemMatch predicate on %q", field)
									}
									emExpr, emErr := compileMongoElemMatchPredicate(fieldExpr, itemElems[0].Value(), depth+1)
									if emErr != nil {
										return nil, emErr
									}
									pred = combineAndExpr(pred, emExpr)
									continue
								}
							}
							if sawElemMatch {
								return nil, fmt.Errorf("Mongo gateway $all on %q cannot mix $elemMatch with non-$elemMatch elements", field)
							}
							sawNonElemMatch = true
							if item.Type == bson.TypeRegex {
								p, opts := item.Regex()
								for _, ch := range opts {
									if ch != 'i' {
										return nil, fmt.Errorf("Mongo gateway $all regex on %q does not support option %q", field, string(ch))
									}
								}
								rxExpr := query.Regex(fieldExpr, p, strings.Contains(opts, "i"))
								rxExpr.MatchArrayElem = true
								pred = combineAndExpr(pred, rxExpr)
								continue
							}
							qv, qerr := bsonPredicateValueToQueryValue(field, item, postGroup)
							if qerr != nil {
								return nil, qerr
							}
							plainVals = append(plainVals, qv)
						}
						if len(plainVals) > 0 {
							pred = combineAndExpr(pred, query.Call("MONGO_ALL", fieldExpr, query.Lit(query.ArrayValue(plainVals))))
						}
					}
				case "$elemMatch":
					if isDottedRaw {
						return nil, fmt.Errorf("Mongo gateway $match does not support dotted $elemMatch predicate on %q", field)
					}
					emExpr, err := compileMongoElemMatchPredicate(fieldExpr, ov, depth+1)
					if err != nil {
						return nil, err
					}
					pred = emExpr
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
		for _, ch := range opts {
			if ch != 'i' {
				return nil, fmt.Errorf("Mongo gateway $match does not support regex option %q on field %q", string(ch), field)
			}
		}
		return query.Regex(fieldExpr, p, strings.Contains(opts, "i")), nil
	}
	qv, err := bsonPredicateValueToQueryValue(field, val, postGroup)
	if err != nil {
		return nil, err
	}
	return query.Eq(fieldExpr, query.Lit(qv)), nil
}

func compileMongoElemMatchPredicate(fieldExpr *query.Expr, ov bson.RawValue, depth int) (*query.Expr, error) {
	if depth > mongoQueryMaxElemMatchDepth {
		return nil, fmt.Errorf("Mongo gateway $elemMatch nesting exceeds %d levels", mongoQueryMaxElemMatchDepth)
	}
	doc, ok := ov.DocumentOK()
	if !ok {
		return nil, errors.New("Mongo gateway $elemMatch operand must be a document")
	}
	elems, err := doc.Elements()
	if err != nil {
		return nil, err
	}
	if len(elems) == 0 {
		return nil, errors.New("Mongo gateway $elemMatch operand must not be empty")
	}
	sawFieldOp := false
	sawBoolOp := false
	sawNonOp := false
	for _, el := range elems {
		k := el.Key()
		if strings.HasPrefix(k, "$") {
			switch k {
			case "$and", "$or", "$nor":
				sawBoolOp = true
			default:
				sawFieldOp = true
			}
		} else {
			sawNonOp = true
		}
		if sawFieldOp && (sawNonOp || sawBoolOp) {
			return nil, errors.New("Mongo gateway $elemMatch cannot mix element operators and document predicates")
		}
	}
	if sawFieldOp {
		sub, err := compileMongoFieldPredicateForExpr("$elem", query.Field("$elem"), ov, true, false, depth)
		if err != nil {
			return nil, err
		}
		return query.Call("MONGO_ELEM_MATCH", fieldExpr, sub, query.Lit(query.BoolValue(false))), nil
	}
	sub, err := compileMongoElemMatchDocFilter(wire.Document(doc), depth)
	if err != nil {
		return nil, err
	}
	return query.Call("MONGO_ELEM_MATCH", fieldExpr, sub, query.Lit(query.BoolValue(true))), nil
}

func compileMongoElemMatchDocFilter(doc wire.Document, depth int) (*query.Expr, error) {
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
				return nil, errors.New("Mongo gateway $elemMatch $and must be an array")
			}
			vals, err := arr.Values()
			if err != nil {
				return nil, err
			}
			if len(vals) == 0 {
				return nil, errors.New("Mongo gateway $elemMatch $and must be a non-empty array")
			}
			for _, v := range vals {
				d, ok := v.DocumentOK()
				if !ok {
					return nil, errors.New("Mongo gateway $elemMatch $and elements must be documents")
				}
				e, err := compileMongoElemMatchDocFilter(wire.Document(d), depth)
				if err != nil {
					return nil, err
				}
				if e == nil {
					e = query.Lit(query.BoolValue(true))
				}
				sub = combineAndExpr(sub, e)
			}
		case "$or":
			arr, ok := val.ArrayOK()
			if !ok {
				return nil, errors.New("Mongo gateway $elemMatch $or must be an array")
			}
			vals, err := arr.Values()
			if err != nil {
				return nil, err
			}
			if len(vals) == 0 {
				return nil, errors.New("Mongo gateway $elemMatch $or must be a non-empty array")
			}
			for _, v := range vals {
				d, ok := v.DocumentOK()
				if !ok {
					return nil, errors.New("Mongo gateway $elemMatch $or elements must be documents")
				}
				e, err := compileMongoElemMatchDocFilter(wire.Document(d), depth)
				if err != nil {
					return nil, err
				}
				if e == nil {
					e = query.Lit(query.BoolValue(true))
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
				return nil, errors.New("Mongo gateway $elemMatch $nor must be an array")
			}
			vals, err := arr.Values()
			if err != nil {
				return nil, err
			}
			if len(vals) == 0 {
				return nil, errors.New("Mongo gateway $elemMatch $nor must be a non-empty array")
			}
			var orExpr *query.Expr
			for _, v := range vals {
				d, ok := v.DocumentOK()
				if !ok {
					return nil, errors.New("Mongo gateway $elemMatch $nor elements must be documents")
				}
				e, err := compileMongoElemMatchDocFilter(wire.Document(d), depth)
				if err != nil {
					return nil, err
				}
				if e == nil {
					e = query.Lit(query.BoolValue(true))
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
				return nil, fmt.Errorf("Mongo gateway $elemMatch does not support operator %q", key)
			}
			isDotted := strings.Contains(key, ".")
			var elemFieldExpr *query.Expr
			if isDotted {
				elemFieldExpr = query.Call("MONGO_PATH", query.Field("$elem"), query.Lit(query.StringValue(key)))
			} else {
				elemFieldExpr = query.Field("$elem." + key)
			}
			e, err := compileMongoFieldPredicateForExpr(key, elemFieldExpr, val, true, isDotted, depth)
			if err != nil {
				return nil, err
			}
			sub = e
		}
		root = combineAndExpr(root, sub)
	}
	if root == nil {
		return query.Lit(query.BoolValue(true)), nil
	}
	return root, nil
}

func aggPreProjectSlotName(field string) string {
	if field == "_doc" || field == "_score" {
		return "__tdb_field_" + field
	}
	return field
}

// compileMongoAggExpr compiles a MongoDB aggregation expression into a TreeDB/query Expr.
func compileMongoAggExpr(val bson.RawValue) (*query.Expr, error) {
	return compileMongoAggExprWithOverrides(val, nil)
}

func compileMongoAggExprWithOverrides(val bson.RawValue, overrides map[string]*query.Expr) (*query.Expr, error) {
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
			path := s[1:]
			if ov, ok := overrides[path]; ok {
				return ov, nil
			}
			if path == "_score" || path == "_doc" {
				return query.Call("MONGO_AGG_PATH", query.Field("_doc"), query.Lit(query.StringValue(path))), nil
			}
			if dot := strings.IndexByte(path, '.'); dot > 0 && !strings.HasPrefix(path, "__treedb_") {
				root := path[:dot]
				if ov, ok := overrides[root]; ok {
					return query.Call("MONGO_AGG_PATH", ov, query.Lit(query.StringValue(path[dot+1:]))), nil
				}
				if root == "_score" || root == "_doc" {
					return query.Call("MONGO_AGG_PATH", query.Field("_doc"), query.Lit(query.StringValue(path))), nil
				}
				return query.Call("MONGO_AGG_PATH", query.Field(root), query.Lit(query.StringValue(path[dot+1:]))), nil
			}
			return query.Field(path), nil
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
			if err := validateLiteralBSONRoundTrip(arg); err != nil {
				return nil, err
			}
			qv, err := bsonRawToQueryValue(arg)
			if err != nil {
				return nil, err
			}
			return query.Lit(qv), nil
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
			return compileFoldBinaryExprWithOverrides(query.OpAdd, arg, op, overrides)
		case "$multiply":
			return compileFoldBinaryExprWithOverrides(query.OpMul, arg, op, overrides)
		case "$subtract":
			return compileBinaryPairExprWithOverrides(query.OpSub, arg, op, overrides)
		case "$divide":
			return compileBinaryPairExprWithOverrides(query.OpDiv, arg, op, overrides)
		case "$mod":
			return compileBinaryPairExprWithOverrides(query.OpMod, arg, op, overrides)
		case "$eq":
			return compileMongoAggCmpExpr(query.OpEq, arg, op, overrides)
		case "$ne":
			return compileMongoAggCmpExpr(query.OpNeq, arg, op, overrides)
		case "$gt":
			return compileMongoAggCmpExpr(query.OpGt, arg, op, overrides)
		case "$gte":
			return compileMongoAggCmpExpr(query.OpGte, arg, op, overrides)
		case "$lt":
			return compileMongoAggCmpExpr(query.OpLt, arg, op, overrides)
		case "$lte":
			return compileMongoAggCmpExpr(query.OpLte, arg, op, overrides)
		case "$and":
			return compileFoldBinaryExprWithOverrides(query.OpAnd, arg, op, overrides)
		case "$or":
			return compileFoldBinaryExprWithOverrides(query.OpOr, arg, op, overrides)
		case "$not":
			args, err := compileExprArgsListWithOverrides(arg, op, overrides)
			if err != nil {
				return nil, err
			}
			if len(args) != 1 {
				return nil, errors.New("Mongo gateway aggregate $not requires 1 argument")
			}
			return query.Not(args[0]), nil
		case "$cond":
			if arg.Type == bson.TypeArray {
				args, err := compileExprArgsListWithOverrides(arg, op, overrides)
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
				compiled, err := compileMongoAggExprWithOverrides(ce.Value(), overrides)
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
			args, err := compileExprArgsListWithOverrides(arg, op, overrides)
			if err != nil {
				return nil, err
			}
			if len(args) < 2 {
				return nil, errors.New("Mongo gateway aggregate $ifNull requires at least 2 arguments")
			}
			return query.Call("COALESCE", args...), nil
		case "$toLower":
			args, err := compileExprArgsListWithOverrides(arg, op, overrides)
			if err != nil {
				return nil, err
			}
			if len(args) != 1 {
				return nil, errors.New("Mongo gateway aggregate $toLower requires exactly 1 argument")
			}
			return query.Call("LOWER", args[0]), nil
		case "$toUpper":
			args, err := compileExprArgsListWithOverrides(arg, op, overrides)
			if err != nil {
				return nil, err
			}
			if len(args) != 1 {
				return nil, errors.New("Mongo gateway aggregate $toUpper requires exactly 1 argument")
			}
			return query.Call("UPPER", args[0]), nil
		case "$concat":
			args, err := compileExprArgsListWithOverrides(arg, op, overrides)
			if err != nil {
				return nil, err
			}
			return query.Call("MONGO_CONCAT", args...), nil
		case "$size":
			args, err := compileExprArgsListWithOverrides(arg, op, overrides)
			if err != nil {
				return nil, err
			}
			if len(args) != 1 {
				return nil, errors.New("Mongo gateway aggregate $size requires exactly 1 argument")
			}
			return query.Call("MONGO_SIZE", args[0]), nil
		default:
			return nil, fmt.Errorf("Mongo gateway aggregate does not support expression operator %q", op)
		}

	case bson.TypeArray:
		vals, err := val.Array().Values()
		if err != nil {
			return nil, err
		}
		args := make([]*query.Expr, len(vals))
		for i, item := range vals {
			ce, err := compileMongoAggExprWithOverrides(item, overrides)
			if err != nil {
				return nil, err
			}
			args[i] = ce
		}
		return query.Call("MAKE_ARRAY", args...), nil
	default:
		qv, err := bsonRawToQueryValue(val)
		if err != nil {
			return nil, err
		}
		return query.Lit(qv), nil
	}
}

func compileExprArgsListWithOverrides(val bson.RawValue, op string, overrides map[string]*query.Expr) ([]*query.Expr, error) {
	arr, ok := val.ArrayOK()
	if !ok {
		single, err := compileMongoAggExprWithOverrides(val, overrides)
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
		e, err := compileMongoAggExprWithOverrides(v, overrides)
		if err != nil {
			return nil, err
		}
		out[i] = e
	}
	return out, nil
}

func compileFoldBinaryExprWithOverrides(binOp query.BinaryOp, val bson.RawValue, opName string, overrides map[string]*query.Expr) (*query.Expr, error) {
	args, err := compileExprArgsListWithOverrides(val, opName, overrides)
	if err != nil {
		return nil, err
	}
	if len(args) == 0 {
		return nil, fmt.Errorf("Mongo gateway aggregate %s requires at least 1 argument", opName)
	}
	acc := args[0]
	if len(args) == 1 {
		switch binOp {
		case query.OpAnd, query.OpOr:
			return query.And(acc, query.Lit(query.BoolValue(true))), nil
		case query.OpAdd:
			return query.Bin(query.OpAdd, acc, query.Lit(query.Int64Value(0))), nil
		case query.OpMul:
			return query.Bin(query.OpMul, acc, query.Lit(query.Int64Value(1))), nil
		}
	}
	for i := 1; i < len(args); i++ {
		acc = query.Bin(binOp, acc, args[i])
	}
	return acc, nil
}

func compileBinaryPairExprWithOverrides(binOp query.BinaryOp, val bson.RawValue, opName string, overrides map[string]*query.Expr) (*query.Expr, error) {
	args, err := compileExprArgsListWithOverrides(val, opName, overrides)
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
		i, ok := v.Int32OK()
		return float64(i), ok
	case bson.TypeInt64:
		i, ok := v.Int64OK()
		return float64(i), ok
	case bson.TypeDouble:
		return v.DoubleOK()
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
		qv, err := bsonRawToQueryValue(elem)
		if err != nil {
			return nil, err
		}
		out[i] = qv
	}
	return out, nil
}

func validateLiteralBSONRoundTrip(v bson.RawValue) error {
	switch v.Type {
	case bson.TypeNull, bson.TypeUndefined, bson.TypeBoolean, bson.TypeInt32, bson.TypeInt64, bson.TypeDouble, bson.TypeString:
		return nil
	case bson.TypeBinary:
		subtype, _, ok := v.BinaryOK()
		if !ok || subtype != 0 {
			return fmt.Errorf("Mongo gateway aggregate $literal does not support BSON binary subtype %d", subtype)
		}
		return nil
	case bson.TypeArray:
		vals, err := v.Array().Values()
		if err != nil {
			return err
		}
		for _, item := range vals {
			if err := validateLiteralBSONRoundTrip(item); err != nil {
				return err
			}
		}
		return nil
	case bson.TypeEmbeddedDocument:
		elems, err := v.Document().Elements()
		if err != nil {
			return err
		}
		for _, e := range elems {
			if err := validateLiteralBSONRoundTrip(e.Value()); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("Mongo gateway aggregate $literal does not support BSON type %s", v.Type.String())
	}
}

func bsonRawToQueryValue(v bson.RawValue) (query.Value, error) {
	switch v.Type {
	case bson.TypeNull, bson.TypeUndefined:
		return query.NullValue(), nil
	case bson.TypeBoolean:
		b, ok := v.BooleanOK()
		if !ok {
			return query.NullValue(), errors.New("Mongo gateway aggregate malformed BSON boolean")
		}
		return query.BoolValue(b), nil
	case bson.TypeInt32:
		i, ok := v.Int32OK()
		if !ok {
			return query.NullValue(), errors.New("Mongo gateway aggregate malformed BSON int32")
		}
		return query.Int64Value(int64(i)), nil
	case bson.TypeInt64:
		i, ok := v.Int64OK()
		if !ok {
			return query.NullValue(), errors.New("Mongo gateway aggregate malformed BSON int64")
		}
		return query.Int64Value(i), nil
	case bson.TypeDouble:
		f, ok := v.DoubleOK()
		if !ok {
			return query.NullValue(), errors.New("Mongo gateway aggregate malformed BSON double")
		}
		return query.Float64Value(f), nil
	case bson.TypeString:
		s, ok := v.StringValueOK()
		if !ok {
			return query.NullValue(), errors.New("Mongo gateway aggregate malformed BSON string")
		}
		return query.StringValue(s), nil
	case bson.TypeBinary:
		subtype, data, ok := v.BinaryOK()
		if !ok {
			return query.NullValue(), errors.New("Mongo gateway aggregate malformed BSON binary")
		}
		return query.BytesWithSubtypeValue(bytes.Clone(data), subtype), nil
	case bson.TypeObjectID:
		oid, ok := v.ObjectIDOK()
		if !ok {
			return query.NullValue(), errors.New("Mongo gateway aggregate malformed BSON ObjectID")
		}
		return query.ObjectIDValue(oid), nil
	case bson.TypeDateTime:
		dt, ok := v.DateTimeOK()
		if !ok {
			return query.NullValue(), errors.New("Mongo gateway aggregate malformed BSON DateTime")
		}
		return query.DateTimeValue(int64(dt)), nil
	case bson.TypeArray:
		arr, ok := v.ArrayOK()
		if !ok {
			return query.NullValue(), errors.New("Mongo gateway aggregate malformed BSON array")
		}
		vals, err := arr.Values()
		if err != nil {
			return query.NullValue(), err
		}
		elems := make([]query.Value, len(vals))
		for i, e := range vals {
			qv, err := bsonRawToQueryValue(e)
			if err != nil {
				return query.NullValue(), err
			}
			elems[i] = qv
		}
		return query.ArrayValue(elems), nil
	case bson.TypeEmbeddedDocument:
		doc, ok := v.DocumentOK()
		if !ok {
			return query.NullValue(), errors.New("Mongo gateway aggregate malformed BSON embedded document")
		}
		elems, err := doc.Elements()
		if err != nil {
			return query.NullValue(), err
		}
		kv := make([]query.Value, 0, len(elems)*2)
		for _, e := range elems {
			qv, err := bsonRawToQueryValue(e.Value())
			if err != nil {
				return query.NullValue(), err
			}
			kv = append(kv, query.StringValue(e.Key()), qv)
		}
		return query.ObjectValue(kv), nil
	default:
		return query.NullValue(), fmt.Errorf("Mongo gateway aggregate does not support BSON type %s", v.Type.String())
	}
}

func rewriteExprFieldRef(e *query.Expr, from, to string) *query.Expr {
	if e == nil {
		return nil
	}
	cp := *e
	if cp.Kind == query.ExprFieldRef {
		if cp.Path == from {
			cp.Path = to
		} else if strings.HasPrefix(cp.Path, from+".") {
			cp.Path = to + cp.Path[len(from):]
		}
	}
	cp.Left = rewriteExprFieldRef(cp.Left, from, to)
	cp.Right = rewriteExprFieldRef(cp.Right, from, to)
	cp.Child = rewriteExprFieldRef(cp.Child, from, to)
	if len(cp.Args) > 0 {
		cp.Args = make([]*query.Expr, len(e.Args))
		for i, a := range e.Args {
			cp.Args[i] = rewriteExprFieldRef(a, from, to)
		}
	}
	return &cp
}

func exprReferencesField(e *query.Expr, name string) bool {
	if e == nil {
		return false
	}
	if e.Kind == query.ExprFieldRef && (e.Path == name || strings.HasPrefix(e.Path, name+".")) {
		return true
	}
	if exprReferencesField(e.Left, name) || exprReferencesField(e.Right, name) || exprReferencesField(e.Child, name) {
		return true
	}
	for _, a := range e.Args {
		if exprReferencesField(a, name) {
			return true
		}
	}
	return false
}

// compileQueryPlanForAggregate compiles compiled.plan against col while honoring MaxFindScanDocuments
// without disabling RouteColumnSidecar, RouteCoveringIndex, or RouteLateMaterializedTopN.
func (s *Server) compileQueryPlanForAggregate(
	col *collections.Collection,
	db string,
	compiled *compiledMongoAggregate,
) (*query.CompiledPlan, int64, error) {
	return s.compileQueryPlanForAggregateWithResolver(col, db, compiled, nil)
}

func (s *Server) compileQueryPlanForAggregateWithResolver(
	col *collections.Collection,
	db string,
	compiled *compiledMongoAggregate,
	resolver query.CollectionResolver,
) (*query.CompiledPlan, int64, error) {
	if col != nil && compiled.plan.VectorSearch != nil && compiled.vectorSearchPath != "" {
		meta := col.MetaView()
		var matchedIdx *collections.VectorIndexDefinition
		if compiled.plan.VectorSearch.IndexName != "" {
			for i := range meta.VectorIndexes {
				if meta.VectorIndexes[i].Name == compiled.plan.VectorSearch.IndexName {
					matchedIdx = &meta.VectorIndexes[i]
					break
				}
			}
		} else if len(meta.VectorIndexes) == 1 {
			matchedIdx = &meta.VectorIndexes[0]
		}
		if matchedIdx != nil && matchedIdx.Field != compiled.vectorSearchPath {
			return nil, 0, fmt.Errorf("Mongo gateway $vectorSearch path %q does not match vector index %q field %q", compiled.vectorSearchPath, matchedIdx.Name, matchedIdx.Field)
		}
	}
	if resolver == nil {
		resolver = mongoDBCollectionResolver{server: s, db: db}
	}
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
	if compiled.plan.TextSearch != nil && compiled.plan.TextSearch.TopK <= 0 {
		if compiled.plan.Limit <= 0 || compiled.hasGroup || compiled.plan.Filter != nil || compiled.plan.Unnest != nil || compiled.plan.Lookup != nil || len(compiled.plan.OrderBy) > 0 {
			limitCap := maxScan
			if limitCap <= 0 {
				limitCap = 10000
				baseOpts.MaxScanDocs = limitCap
			}
			compiled.plan.TextSearch.TopK = int(limitCap) + 1
		}
	}
	cp, err := query.Compile(col, resolver, compiled.plan, baseOpts)
	if err != nil {
		return nil, 0, err
	}
	if col != nil && compiled.plan.TextSearch != nil && len(compiled.textSearchPaths) > 0 {
		meta := col.MetaView()
		var matchedIdx *collections.TextIndexDefinition
		if compiled.plan.TextSearch.IndexName != "" {
			for i := range meta.TextIndexes {
				if meta.TextIndexes[i].Name == compiled.plan.TextSearch.IndexName {
					matchedIdx = &meta.TextIndexes[i]
					break
				}
			}
		} else if len(meta.TextIndexes) == 1 {
			matchedIdx = &meta.TextIndexes[0]
		}
		if matchedIdx != nil {
			indexed := make(map[string]struct{}, len(matchedIdx.Fields))
			for _, f := range matchedIdx.Fields {
				indexed[f.Field] = struct{}{}
			}
			reqSet := make(map[string]struct{}, len(compiled.textSearchPaths))
			for _, reqPath := range compiled.textSearchPaths {
				if _, ok := indexed[reqPath]; !ok {
					return nil, 0, fmt.Errorf("Mongo gateway $search path %q is not indexed by text index %q", reqPath, matchedIdx.Name)
				}
				reqSet[reqPath] = struct{}{}
			}
			if len(reqSet) != len(indexed) {
				return nil, 0, fmt.Errorf("Mongo gateway $search paths %v must cover all fields of text index %q", compiled.textSearchPaths, matchedIdx.Name)
			}
		}
	}
	exp := cp.Explain()
	if compiled.vectorSearchFilter != nil && len(exp.PushedPredicates) == 0 {
		return nil, 0, errors.New("Mongo gateway $vectorSearch filter requires an indexed predicate")
	}
	route := exp.Route
	if maxScan > 0 && route != query.RouteColumnSidecar && route != query.RouteCoveringIndex {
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
	return s.executeCompiledMongoAggregateWithResolver(ctx, col, db, compiled, nil)
}

func (s *Server) executeCompiledMongoAggregateWithResolver(
	ctx context.Context,
	col *collections.Collection,
	db string,
	compiled *compiledMongoAggregate,
	resolver query.CollectionResolver,
) ([]wire.Document, query.ExplainPlan, query.ExecutionStats, error) {
	cp, maxScan, err := s.compileQueryPlanForAggregateWithResolver(col, db, compiled, resolver)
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
		if res.Stats.GroupsCreated == 0 {
			return nil, nil
		}
		if res.Explain.Route == query.RouteCoveringIndex && len(res.Rows) == 1 && len(res.Rows[0].Values) == 1 &&
			len(compiled.plan.GroupBy.Aggs) == 1 && compiled.plan.GroupBy.Aggs[0].Op == query.AggCountStar &&
			res.Rows[0].Values[0].Kind == query.KindInt64 && res.Rows[0].Values[0].I64 == 0 {
			return nil, nil
		}
	}

	var materializer *collections.StoredDocumentJSONMaterializer
	needsMaterializer := compiled.outputMode == aggOutputFullDoc ||
		(compiled.outputMode == aggOutputProjection && len(compiled.sizeFields) > 0)
	if needsMaterializer && col != nil && col.MetaView().Options.DocumentFormat == collections.DocumentFormatTemplateV1 {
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
		if compiled.includeID {
			switch compiled.groupIDKind {
			case groupIDNull:
				b = bsoncore.AppendNullElement(b, "_id")
			case groupIDConst:
				b = bsoncore.AppendValueElement(b, "_id", bsoncore.Value{
					Type: bsoncore.Type(compiled.groupIDConstVal.Type),
					Data: compiled.groupIDConstVal.Value,
				})
			case groupIDComposite:
				if len(row.Values) > 0 {
					b = appendQueryValueBSONElement(b, "_id", row.Values[0])
				}
			}
		}
		if !compiled.postGroupProject || len(compiled.projectCols) > 0 {
			for ci, colName := range row.Columns {
				if ci == 0 && compiled.groupIDKind == groupIDComposite && compiled.includeID && !compiled.postGroupComputedID && colName == "__treedb_gid_obj" {
					continue
				}
				if _, excl := compiled.excludedFields[colName]; excl {
					continue
				}
				if ci < len(row.Values) {
					b = appendQueryValueBSONElement(b, colName, row.Values[ci])
				}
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
		if _, excl := compiled.excludedFields["_id"]; !excl && len(row.Values) > 0 {
			b = appendQueryValueBSONElement(b, "_id", row.Values[0])
		}
		aggStart = 1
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
	scratchIdx := -1
	if compiled.hasDocScratchCol && len(row.Columns) > 0 && row.Columns[len(row.Columns)-1] == "__treedb_doc" {
		scratchIdx = len(row.Columns) - 1
	}
	if len(compiled.sizeFields) > 0 {
		rawDocBytes = row.Document
		if len(rawDocBytes) == 0 && scratchIdx >= 0 && scratchIdx < len(row.Values) && row.Values[scratchIdx].Kind == query.KindBytes {
			rawDocBytes = row.Values[scratchIdx].Bytes
		}
	}
	idx, b := bsoncore.AppendDocumentStart(dst)
	for ci, colName := range row.Columns {
		if ci == scratchIdx {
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
		if colName == "_id" && compiled.idIsIdentity && (v.Kind == query.KindMissing || v.Kind == query.KindNull) && len(row.ID) > 0 {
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
		if colName == "_id" && compiled.idIsIdentity && v.Kind == query.KindString && len(row.ID) > 0 {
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

	nOverlays := len(row.Columns) - 1
	if len(row.Values)-1 < nOverlays {
		nOverlays = len(row.Values) - 1
	}
	if nOverlays < 0 {
		nOverlays = 0
	}
	var emittedStack [16]bool
	var emitted []bool
	if nOverlays <= len(emittedStack) {
		emitted = emittedStack[:nOverlays]
	} else {
		emitted = make([]bool, nOverlays)
	}

	contents, ok := rawBSONContainerContents(bson.RawValue{Type: bson.TypeEmbeddedDocument, Value: baseBSON})
	if !ok {
		return nil, errors.New("Mongo gateway aggregate encountered malformed base BSON document")
	}

	idx, b := bsoncore.AppendDocumentStart(dst)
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
		foundIdx := -1
		for oi := 0; oi < nOverlays; oi++ {
			if row.Columns[1+oi] == key {
				foundIdx = oi
				break
			}
		}
		if foundIdx >= 0 {
			emitted[foundIdx] = true
			ov := row.Values[1+foundIdx]
			if ov.Kind != query.KindMissing {
				b = appendQueryValueBSONElement(b, key, ov)
			}
		} else {
			b = append(b, elem...)
		}
		contents = remaining
	}
	for oi := 0; oi < nOverlays; oi++ {
		if emitted[oi] {
			continue
		}
		ovName := row.Columns[1+oi]
		if _, excl := compiled.excludedFields[ovName]; excl {
			continue
		}
		ov := row.Values[1+oi]
		if ov.Kind != query.KindMissing {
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
	case query.KindUint64:
		if v.U64 <= math.MaxInt64 {
			return bsoncore.AppendInt64Element(dst, key, int64(v.U64))
		}
		if d, err := bson.ParseDecimal128(strconv.FormatUint(v.U64, 10)); err == nil {
			h, l := d.GetBytes()
			return bsoncore.AppendDecimal128Element(dst, key, h, l)
		}
		return bsoncore.AppendDoubleElement(dst, key, float64(v.U64))
	case query.KindDateTime:
		return bsoncore.AppendDateTimeElement(dst, key, v.I64)
	case query.KindObjectID:
		var oid [12]byte
		copy(oid[:], v.Bytes)
		return bsoncore.AppendObjectIDElement(dst, key, oid)
	case query.KindFloat64:
		return bsoncore.AppendDoubleElement(dst, key, v.F64)
	case query.KindString:
		return bsoncore.AppendStringElement(dst, key, v.AsStringUnsafe())
	case query.KindBytes:
		return bsoncore.AppendBinaryElement(dst, key, byte(v.I64), v.Bytes)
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
	hasCount := false
	hasLegacyOnlyMatch := false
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
			if _, err := compileMongoMatchFilter(wire.Document(matchDoc), false); err != nil {
				hasLegacyOnlyMatch = true
			}
		case "$sort":
			if hasLimit {
				return false
			}
			hasSort = true
		case "$limit":
			hasLimit = true
		case "$skip":
			// Handled by legacy or IR; check sort+limit below.
		case "$count":
			hasCount = true
		default:
			// Unknown/unsupported stage: route through IR fail-closed BadValue.
			return true
		}
	}
	return hasSort && hasLimit && !hasCount && !hasLegacyOnlyMatch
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

func compileMongoAggCmpExpr(binOp query.BinaryOp, val bson.RawValue, opName string, overrides map[string]*query.Expr) (*query.Expr, error) {
	args, err := compileExprArgsListWithOverrides(val, opName, overrides)
	if err != nil {
		return nil, err
	}
	if len(args) != 2 {
		return nil, fmt.Errorf("Mongo gateway aggregate %s requires exactly 2 arguments", opName)
	}
	return &query.Expr{
		Kind:  query.ExprBinary,
		BinOp: binOp,
		Left:  query.Call("MONGO_AGG_CMP", args[0], args[1]),
		Right: query.Lit(query.Int64Value(0)),
	}, nil
}
