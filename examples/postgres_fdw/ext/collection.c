#include "postgres.h"
#include "access/htup_details.h"
#include "access/table.h"
#include "access/xact.h"
#include "catalog/pg_aggregate.h"
#include "catalog/pg_class_d.h"
#include "catalog/pg_collation_d.h"
#include "catalog/pg_language_d.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type_d.h"
#include "commands/defrem.h"
#include "commands/explain.h"
#include "common/int.h"
#include "executor/executor.h"
#include "foreign/foreign.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/appendinfo.h"
#include "optimizer/optimizer.h"
#include "optimizer/pathnode.h"
#include "optimizer/planmain.h"
#include "optimizer/restrictinfo.h"
#include "optimizer/tlist.h"
#include "parser/parsetree.h"
#include "utils/acl.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/jsonb.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/numeric.h"
#include "utils/pg_locale.h"
#include "utils/rel.h"
#include "utils/syscache.h"
#include "pgfdw.h"
#include <ctype.h>
#include <math.h>
#include <stdlib.h>
#include <string.h>

#define COLL_BASE_PLAN_TAG 0x434F4C42
#define COLL_MAX_COLS 256
#define COLL_MAX_FLOAT4_ELEMS 65536
#define COLL_MAX_HANDLES 64
#define COLL_MUT_BATCH_LIMIT_BYTES (2 << 20)
#define COLL_MUT_BATCH_LIMIT_ROWS 256

PG_FUNCTION_INFO_V1(treedb_vector_distance);
PG_FUNCTION_INFO_V1(treedb_rebuild_vector_index);

/* --- Exact SQL fallback & distance function --- */

static int parse_metric_code(const char *s) {
  if (!s || pg_strcasecmp(s, "cosine") == 0)
    return 0;
  if (pg_strcasecmp(s, "l2") == 0 || pg_strcasecmp(s, "euclidean") == 0)
    return 1;
  if (pg_strcasecmp(s, "ip") == 0 || pg_strcasecmp(s, "dot") == 0 ||
      pg_strcasecmp(s, "inner_product") == 0)
    return 2;
  return -1;
}

static const char *canonical_metric_name(int code) {
  switch (code) {
  case 0:
    return "cosine";
  case 1:
    return "l2";
  case 2:
    return "inner_product";
  default:
    return "";
  }
}

Datum treedb_vector_distance(PG_FUNCTION_ARGS) {
  ArrayType *a = PG_GETARG_ARRAYTYPE_P(0);
  ArrayType *b = PG_GETARG_ARRAYTYPE_P(1);
  text *metric_txt = PG_GETARG_TEXT_PP(2);
  char *metric_str = text_to_cstring(metric_txt);
  int mcode = parse_metric_code(metric_str);
  pfree(metric_str);

  if (mcode < 0)
    ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                    errmsg("treedb_vector_distance: unsupported metric "
                           "(expected cosine, l2, or ip)")));

  if (ARR_ELEMTYPE(a) != FLOAT4OID || ARR_ELEMTYPE(b) != FLOAT4OID)
    ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION),
                    errmsg("treedb_vector_distance requires float4[] inputs")));
  if (ARR_NDIM(a) != 1 || ARR_NDIM(b) != 1)
    ereport(ERROR,
            (errcode(ERRCODE_DATA_EXCEPTION),
             errmsg("treedb_vector_distance requires 1-D float4[] arrays")));
  if (ARR_HASNULL(a) || ARR_HASNULL(b))
    ereport(ERROR,
            (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
             errmsg("treedb_vector_distance vectors cannot contain NULL")));

  int n = ARR_DIMS(a)[0];
  int nb = ARR_DIMS(b)[0];
  if (n <= 0 || n != nb)
    ereport(ERROR,
            (errcode(ERRCODE_DATA_EXCEPTION),
             errmsg("treedb_vector_distance dimension mismatch: %d vs %d", n,
                    nb)));

  const float *va = (const float *)ARR_DATA_PTR(a);
  const float *vb = (const float *)ARR_DATA_PTR(b);
  double dist = 0.0;

  if (mcode == 0) {
    /* Cosine distance: 1 - dot / (|a|*|b|), matching TreeDB vectorops */
    double norm_a = 0.0, norm_b = 0.0;
    for (int i = 0; i < n; i++) {
      double fa = (double)va[i];
      double fb = (double)vb[i];
      if (!isfinite(fa) || !isfinite(fb))
        ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION),
                        errmsg("treedb_vector_distance: vector elements must "
                               "be finite")));
      norm_a += fa * fa;
      norm_b += fb * fb;
    }
    if (norm_a == 0.0 || norm_b == 0.0)
      ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION),
                      errmsg("treedb_vector_distance: cosine vectors cannot "
                             "have zero magnitude")));
    double inv_a = 1.0 / sqrt(norm_a);
    double inv_b = 1.0 / sqrt(norm_b);
    double sq = 0.0;
    for (int i = 0; i < n; i++) {
      double d = ((double)va[i] * inv_a) - ((double)vb[i] * inv_b);
      sq += d * d;
    }
    dist = 0.5 * sq;
  } else if (mcode == 1) {
    /* Squared L2 distance matching TreeDB VectorMetricL2 */
    double sum = 0.0;
    for (int i = 0; i < n; i++) {
      double d = (double)va[i] - (double)vb[i];
      sum += d * d;
    }
    dist = sum;
  } else {
    /* Negative inner product matching TreeDB VectorMetricInnerProduct */
    double dot = 0.0;
    for (int i = 0; i < n; i++)
      dot += (double)va[i] * (double)vb[i];
    dist = -dot;
  }

  PG_FREE_IF_COPY(a, 0);
  PG_FREE_IF_COPY(b, 1);
  PG_FREE_IF_COPY(metric_txt, 2);
  PG_RETURN_FLOAT8(dist);
}

/* --- Little-Endian Binary Buffer Helpers --- */

typedef struct WireBuf {
  unsigned char *data;
  size_t len;
  size_t cap;
} WireBuf;

static void wb_init(WireBuf *wb, size_t init_cap) {
  wb->cap = init_cap > 64 ? init_cap : 64;
  wb->data = (unsigned char *)palloc(wb->cap);
  wb->len = 0;
}

static void wb_free(WireBuf *wb) {
  if (wb->data) {
    pfree(wb->data);
    wb->data = NULL;
  }
  wb->len = 0;
  wb->cap = 0;
}

static void wb_reserve(WireBuf *wb, size_t extra) {
  if (extra > MaxAllocSize || wb->len > MaxAllocSize - extra)
    ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                    errmsg("TreeDB wire buffer exceeds MaxAllocSize")));
  size_t need = wb->len + extra;
  if (need <= wb->cap)
    return;
  size_t ncap = wb->cap ? wb->cap : 64;
  while (ncap < need) {
    if (ncap > MaxAllocSize / 2) {
      ncap = MaxAllocSize;
      break;
    }
    ncap *= 2;
  }
  wb->data = (unsigned char *)repalloc(wb->data, ncap);
  wb->cap = ncap;
}

static void wb_u8(WireBuf *wb, uint8_t v) {
  wb_reserve(wb, 1);
  wb->data[wb->len++] = v;
}

static void wb_u16(WireBuf *wb, uint16_t v) {
  wb_reserve(wb, 2);
  wb->data[wb->len++] = (unsigned char)(v & 0xff);
  wb->data[wb->len++] = (unsigned char)((v >> 8) & 0xff);
}

static void wb_u32(WireBuf *wb, uint32_t v) {
  wb_reserve(wb, 4);
  wb->data[wb->len++] = (unsigned char)(v & 0xff);
  wb->data[wb->len++] = (unsigned char)((v >> 8) & 0xff);
  wb->data[wb->len++] = (unsigned char)((v >> 16) & 0xff);
  wb->data[wb->len++] = (unsigned char)((v >> 24) & 0xff);
}

static void wb_u64(WireBuf *wb, uint64_t v) {
  wb_u32(wb, (uint32_t)(v & 0xffffffffULL));
  wb_u32(wb, (uint32_t)(v >> 32));
}

static void wb_bytes(WireBuf *wb, const void *src, size_t n) {
  if (n == 0)
    return;
  wb_reserve(wb, n);
  memcpy(wb->data + wb->len, src, n);
  wb->len += n;
}

static void wb_u16str(WireBuf *wb, const char *s) {
  size_t n = s ? strlen(s) : 0;
  if (n > 65535)
    elog(ERROR, "TreeDB wire string exceeds uint16 length");
  wb_u16(wb, (uint16_t)n);
  wb_bytes(wb, s, n);
}

static void wb_u32bytes(WireBuf *wb, const void *src, size_t n) {
  if (n > 0x7fffffffU)
    elog(ERROR, "TreeDB wire bytes exceed limit");
  wb_u32(wb, (uint32_t)n);
  wb_bytes(wb, src, n);
}

static uint16_t rd_u16(const unsigned char **pp, const unsigned char *end) {
  if ((size_t)(end - *pp) < 2)
    elog(ERROR, "TreeDB: truncated uint16 in response");
  const unsigned char *p = *pp;
  *pp += 2;
  return (uint16_t)p[0] | ((uint16_t)p[1] << 8);
}

static uint32_t rd_u32(const unsigned char **pp, const unsigned char *end) {
  if ((size_t)(end - *pp) < 4)
    elog(ERROR, "TreeDB: truncated uint32 in response");
  const unsigned char *p = *pp;
  *pp += 4;
  return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) |
         ((uint32_t)p[3] << 24);
}

static uint64_t rd_u64(const unsigned char **pp, const unsigned char *end) {
  uint64_t lo = rd_u32(pp, end);
  uint64_t hi = rd_u32(pp, end);
  return lo | (hi << 32);
}

/* --- Table Schema Metadata --- */

typedef struct ColTableMeta {
  Oid relid;
  TreeEngineKind engine;
  char store[49];
  char pk_opt[64];
  char indexes_opt[512];
  char columns_opt[1024];
  char sort_key_opt[256];
  char vector_col[64];
  uint32_t vector_dim;
  char vector_metric[32];
  char vector_quant[64];
  uint32_t vector_rerank_candidates;
  uint32_t vector_m;
  uint32_t vector_ef_construction;
  char vector_representation[64];
  char doc_format[32];

  int ncols;
  AttrNumber attnos[COLL_MAX_COLS];
  char col_names[COLL_MAX_COLS][64];
  uint8_t col_types[COLL_MAX_COLS];
  bool col_notnull[COLL_MAX_COLS];
  Oid col_oids[COLL_MAX_COLS];
  int pk_idx;
  int vec_col_idx;
} ColTableMeta;

static uint8_t oid_to_col_type(Oid typid, const char *colname) {
  switch (typid) {
  case INT8OID:
    return COL_TYPE_INT8;
  case INT4OID:
    return COL_TYPE_INT4;
  case FLOAT8OID:
    return COL_TYPE_FLOAT8;
  case BOOLOID:
    return COL_TYPE_BOOL;
  case TEXTOID:
    return COL_TYPE_TEXT;
  case BYTEAOID:
    return COL_TYPE_BYTEA;
  case JSONBOID:
    return COL_TYPE_JSONB;
  case FLOAT4ARRAYOID:
    return COL_TYPE_FLOAT4ARRAY;
  default:
    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("TreeDB collection table column \"%s\" has unsupported "
                    "PostgreSQL type OID %u",
                    colname, typid)));
    return 0;
  }
}

static uint8_t oid_to_agg_wire_type(Oid typid, bool *ok) {
  *ok = true;
  switch (typid) {
  case INT8OID:
    return COL_TYPE_INT8;
  case INT4OID:
    return COL_TYPE_INT4;
  case FLOAT8OID:
    return COL_TYPE_FLOAT8;
  case BOOLOID:
    return COL_TYPE_BOOL;
  case TEXTOID:
    return COL_TYPE_TEXT;
  default:
    *ok = false;
    return 0;
  }
}

static void copy_opt_checked(char *dst, size_t cap, const char *opt_name,
                             const char *val) {
  if (strlen(val) >= cap)
    ereport(ERROR,
            (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
             errmsg("TreeDB option \"%s\" exceeds maximum length %zu", opt_name,
                    cap - 1)));
  strlcpy(dst, val, cap);
}

static void col_load_meta(Relation rel, ColTableMeta *m) {
  Oid relid = RelationGetRelid(rel);
  ForeignTable *ft = GetForeignTable(relid);
  TupleDesc desc = RelationGetDescr(rel);
  ListCell *lc;

  memset(m, 0, sizeof(*m));
  m->relid = relid;
  m->engine = t_rel_engine_oid(relid);
  m->pk_idx = -1;
  m->vec_col_idx = -1;

  foreach (lc, ft->options) {
    DefElem *d = lfirst(lc);
    const char *k = d->defname;
    const char *v = defGetString(d);
    if (strcmp(k, "store") == 0)
      copy_opt_checked(m->store, sizeof(m->store), k, v);
    else if (strcmp(k, "pk") == 0)
      copy_opt_checked(m->pk_opt, sizeof(m->pk_opt), k, v);
    else if (strcmp(k, "indexes") == 0)
      copy_opt_checked(m->indexes_opt, sizeof(m->indexes_opt), k, v);
    else if (strcmp(k, "columns") == 0)
      copy_opt_checked(m->columns_opt, sizeof(m->columns_opt), k, v);
    else if (strcmp(k, "sort_key") == 0)
      copy_opt_checked(m->sort_key_opt, sizeof(m->sort_key_opt), k, v);
    else if (strcmp(k, "vector_col") == 0)
      copy_opt_checked(m->vector_col, sizeof(m->vector_col), k, v);
    else if (strcmp(k, "vector_dim") == 0)
      m->vector_dim = (uint32_t)strtoul(v, NULL, 10);
    else if (strcmp(k, "metric") == 0) {
      int mc = parse_metric_code(v);
      copy_opt_checked(m->vector_metric, sizeof(m->vector_metric), k,
                       mc >= 0 ? canonical_metric_name(mc) : v);
    } else if (strcmp(k, "vector_quant") == 0)
      copy_opt_checked(m->vector_quant, sizeof(m->vector_quant), k, v);
    else if (strcmp(k, "vector_rerank_candidates") == 0)
      m->vector_rerank_candidates = (uint32_t)strtoul(v, NULL, 10);
    else if (strcmp(k, "vector_m") == 0)
      m->vector_m = (uint32_t)strtoul(v, NULL, 10);
    else if (strcmp(k, "vector_ef_construction") == 0)
      m->vector_ef_construction = (uint32_t)strtoul(v, NULL, 10);
    else if (strcmp(k, "vector_representation") == 0)
      copy_opt_checked(m->vector_representation, sizeof(m->vector_representation), k, v);
    else if (strcmp(k, "document_format") == 0)
      copy_opt_checked(m->doc_format, sizeof(m->doc_format), k, v);
  }
  if (m->vector_col[0] && !m->vector_metric[0])
    strlcpy(m->vector_metric, "cosine", sizeof(m->vector_metric));
  if (pg_strcasecmp(m->doc_format, "bson") == 0)
    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("document_format 'bson' is not supported by "
                    "postgres_fdw; use 'template_v1' or 'json'")));

  for (int i = 0; i < desc->natts; i++) {
    Form_pg_attribute attr = TupleDescAttr(desc, i);
    if (attr->attisdropped)
      continue;
    const char *cname = NameStr(attr->attname);
    if (strcmp(cname, "_id") == 0 || strcmp(cname, "_score") == 0 ||
        strcmp(cname, "_doc") == 0 || strchr(cname, '.') != NULL)
      ereport(ERROR,
              (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
               errmsg("TreeDB collection column name \"%s\" is unsupported "
                      "(reserved virtual names _id/_score/_doc and dotted "
                      "names are forbidden)",
                      cname)));
    if (m->ncols >= COLL_MAX_COLS)
      ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                      errmsg("TreeDB table exceeds maximum %d columns",
                             COLL_MAX_COLS)));
    int idx = m->ncols++;
    m->attnos[idx] = attr->attnum;
    strlcpy(m->col_names[idx], cname, sizeof(m->col_names[idx]));
    m->col_oids[idx] = attr->atttypid;
    m->col_types[idx] = oid_to_col_type(attr->atttypid, m->col_names[idx]);
    m->col_notnull[idx] = attr->attnotnull;
  }
  if (m->ncols == 0)
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("TreeDB foreign table must have at least one column")));

  if (m->pk_opt[0]) {
    for (int i = 0; i < m->ncols; i++) {
      if (strcmp(m->col_names[i], m->pk_opt) == 0) {
        m->pk_idx = i;
        break;
      }
    }
    if (m->pk_idx < 0)
      ereport(ERROR,
              (errcode(ERRCODE_UNDEFINED_COLUMN),
               errmsg("TreeDB pk column \"%s\" does not exist in foreign table",
                      m->pk_opt)));
  } else {
    m->pk_idx = 0;
  }

  uint8_t pk_t = m->col_types[m->pk_idx];
  if (pk_t != COL_TYPE_INT8 && pk_t != COL_TYPE_INT4 && pk_t != COL_TYPE_TEXT)
    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("TreeDB primary key column \"%s\" must be int8, int4, or "
                    "text",
                    m->col_names[m->pk_idx])));

  if (m->vector_col[0]) {
    for (int i = 0; i < m->ncols; i++) {
      if (strcmp(m->col_names[i], m->vector_col) == 0) {
        if (m->col_types[i] != COL_TYPE_FLOAT4ARRAY)
          ereport(ERROR,
                  (errcode(ERRCODE_DATATYPE_MISMATCH),
                   errmsg("TreeDB vector_col \"%s\" must have type float4[]",
                          m->vector_col)));
        m->vec_col_idx = i;
        break;
      }
    }
    if (m->vec_col_idx < 0)
      ereport(ERROR,
              (errcode(ERRCODE_UNDEFINED_COLUMN),
               errmsg("TreeDB vector_col \"%s\" does not exist in foreign table",
                      m->vector_col)));
  }
}

static void col_load_meta_oid(Oid relid, ColTableMeta *m) {
  Relation rel = table_open(relid, NoLock);
  PG_TRY();
  { col_load_meta(rel, m); }
  PG_FINALLY();
  { table_close(rel, NoLock); }
  PG_END_TRY();
}

static int col_idx_by_attno(const ColTableMeta *m, AttrNumber attno) {
  for (int i = 0; i < m->ncols; i++) {
    if (m->attnos[i] == attno)
      return i;
  }
  return -1;
}

/* --- Session & Transaction State for Collection Engines --- */

typedef struct CollHandleCache {
  Oid relid;
  uint64_t conn_gen;
  uint64_t opened_xact_seq;
  uint64_t spec_hash;
  uint32_t handle;
  bool opened_write;
} CollHandleCache;

static uint64_t fnv1a_bytes(uint64_t h, const void *data, size_t n) {
  const unsigned char *b = (const unsigned char *)data;
  for (size_t i = 0; i < n; i++) {
    h ^= (uint64_t)b[i];
    h *= UINT64_C(1099511628211);
  }
  return h;
}

static uint64_t fnv1a_str(uint64_t h, const char *str) {
  static const unsigned char sep = 0xff;
  h = fnv1a_bytes(h, str, strlen(str));
  return fnv1a_bytes(h, &sep, 1);
}

static uint64_t col_meta_spec_hash(const ColTableMeta *m) {
  uint64_t h = UINT64_C(14695981039346656037);
  h = fnv1a_str(h, m->store);
  h = fnv1a_bytes(h, &m->engine, sizeof(m->engine));
  h = fnv1a_bytes(h, &m->pk_idx, sizeof(m->pk_idx));
  h = fnv1a_str(h, m->doc_format);
  h = fnv1a_str(h, m->indexes_opt);
  h = fnv1a_str(h, m->columns_opt);
  h = fnv1a_str(h, m->sort_key_opt);
  h = fnv1a_str(h, m->vector_col);
  h = fnv1a_bytes(h, &m->vector_dim, sizeof(m->vector_dim));
  h = fnv1a_str(h, m->vector_metric);
  h = fnv1a_str(h, m->vector_quant);
  h = fnv1a_bytes(h, &m->vector_rerank_candidates, sizeof(m->vector_rerank_candidates));
  h = fnv1a_bytes(h, &m->vector_m, sizeof(m->vector_m));
  h = fnv1a_bytes(h, &m->vector_ef_construction, sizeof(m->vector_ef_construction));
  h = fnv1a_str(h, m->vector_representation);
  h = fnv1a_bytes(h, &m->ncols, sizeof(m->ncols));
  for (int i = 0; i < m->ncols; i++) {
    h = fnv1a_str(h, m->col_names[i]);
    h = fnv1a_bytes(h, &m->col_types[i], sizeof(m->col_types[i]));
    h = fnv1a_bytes(h, &m->col_notnull[i], sizeof(m->col_notnull[i]));
  }
  return h;
}

static CollHandleCache coll_cache[COLL_MAX_HANDLES];
static int coll_cache_len = 0;
static bool coll_xact_active = false;
static bool coll_xact_writes = false;
static uint64_t coll_write_conn_gen = 0;
static char coll_write_store[49];
static uint64_t coll_xact_seq = 1;

bool col_xact_has_writes(void) { return coll_xact_writes; }
bool col_xact_is_active(void) { return coll_xact_active; }

static uint32_t col_ensure_open_ex(const ColTableMeta *m, bool write,
                                   bool explain_only, bool autocommit_ro) {
  if (!explain_only) {
    if (GetCurrentTransactionNestLevel() != 1)
      ereport(ERROR,
              (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
               errmsg("TreeDB access within a savepoint/subtransaction is "
                      "unsupported")));
    if (IsolationUsesXactSnapshot())
      ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                      errmsg("TreeDB FDW currently requires READ COMMITTED")));
    if (write && XactReadOnly)
      ereport(ERROR, (errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),
                      errmsg("read-only transaction")));
    if (write) {
      if (coll_xact_writes &&
          (!ipc_is_connected() ||
           ipc_conn_generation() != coll_write_conn_gen))
        ereport(ERROR,
                (errcode(ERRCODE_FDW_ERROR),
                 errmsg("TreeDB IPC connection lost before commit")));
      if (t_has_writer())
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("cannot modify multiple TreeDB stores in one "
                        "transaction")));
      if (coll_write_store[0] != '\0' &&
          strcmp(coll_write_store, m->store) != 0)
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("cannot modify multiple TreeDB stores in one "
                        "transaction")));
    }
  }

  if (!coll_xact_active)
    ipc_drop_if_peer_closed();

  bool explicit_txn = !explain_only && IsTransactionBlock();
  bool autocommit_read = !explain_only && !write && !explicit_txn;
  uint64_t gen = ipc_conn_generation();
  uint64_t shash = col_meta_spec_hash(m);

  for (int i = 0; i < coll_cache_len; i++) {
    if (ipc_is_connected() && coll_cache[i].relid == m->relid &&
        coll_cache[i].conn_gen == gen && coll_cache[i].spec_hash == shash &&
        (autocommit_read ||
         (coll_cache[i].opened_xact_seq == coll_xact_seq &&
          (!write || coll_cache[i].opened_write)))) {
      if (!explain_only) {
        if (!autocommit_ro || write || coll_xact_active || coll_xact_writes)
          coll_xact_active = true;
        if (write) {
          if (!coll_xact_writes) {
            coll_xact_writes = true;
            coll_write_conn_gen = gen;
          }
          strlcpy(coll_write_store, m->store, sizeof(coll_write_store));
        }
      }
      return coll_cache[i].handle;
    }
  }

  WireBuf wb;
  wb_init(&wb, 256);
  wb_u8(&wb, COLL_OP_PREFIX);
  wb_u8(&wb, COLL_SUB_OPEN);
  uint8_t flags = 0;
  if (write)
    flags |= COLL_FLAG_WRITE;
  if (explicit_txn)
    flags |= COLL_FLAG_EXPLICIT_TXN;
  if (explain_only)
    flags |= COLL_FLAG_NO_CREATE;
  wb_u8(&wb, flags);
  wb_u16str(&wb, m->store);
  wb_u8(&wb, (uint8_t)m->engine);
  wb_u16(&wb, (uint16_t)m->pk_idx);
  wb_u16str(&wb, m->doc_format);
  wb_u16str(&wb, m->indexes_opt);
  wb_u16str(&wb, m->columns_opt);
  wb_u16str(&wb, m->sort_key_opt);
  wb_u16str(&wb, m->vector_col);
  wb_u32(&wb, m->vector_dim);
  wb_u16str(&wb, m->vector_metric);
  wb_u16(&wb, (uint16_t)m->ncols);
  for (int i = 0; i < m->ncols; i++) {
    wb_u16str(&wb, m->col_names[i]);
    wb_u8(&wb, m->col_types[i]);
    wb_u8(&wb, m->col_notnull[i] ? 1 : 0);
  }
  if (m->vector_quant[0] || m->vector_rerank_candidates > 0 ||
      m->vector_m > 0 || m->vector_ef_construction > 0 ||
      m->vector_representation[0]) {
    wb_u16str(&wb, m->vector_quant);
    wb_u32(&wb, m->vector_rerank_candidates);
    if (m->vector_m > 0 || m->vector_ef_construction > 0 ||
        m->vector_representation[0]) {
      wb_u32(&wb, m->vector_m);
      wb_u32(&wb, m->vector_ef_construction);
      if (m->vector_representation[0]) {
        wb_u16str(&wb, m->vector_representation);
      }
    }
  }

  const unsigned char *resp = NULL;
  size_t resp_len = 0;
  char *err = ipc_raw_call(wb.data, wb.len, &resp, &resp_len);
  wb_free(&wb);
  t_check_coll_err(err);
  if (resp_len != 4)
    elog(ERROR, "TreeDB: malformed COLL_OPEN response");
  const unsigned char *p = resp;
  uint32_t handle = rd_u32(&p, resp + resp_len);
  gen = ipc_conn_generation();

  if (!explain_only) {
    int slot = -1;
    for (int i = 0; i < coll_cache_len; i++) {
      if (coll_cache[i].relid == m->relid) {
        slot = i;
        break;
      }
    }
    if (slot < 0) {
      if (coll_cache_len < COLL_MAX_HANDLES)
        slot = coll_cache_len++;
      else
        slot = 0;
    }
    coll_cache[slot].relid = m->relid;
    coll_cache[slot].conn_gen = gen;
    coll_cache[slot].opened_xact_seq = coll_xact_seq;
    coll_cache[slot].spec_hash = shash;
    coll_cache[slot].handle = handle;
    coll_cache[slot].opened_write = write;

    coll_xact_active = true;
    if (write) {
      if (!coll_xact_writes) {
        coll_xact_writes = true;
        coll_write_conn_gen = gen;
      }
      strlcpy(coll_write_store, m->store, sizeof(coll_write_store));
    }
  }
  return handle;
}

static uint32_t col_ensure_open(const ColTableMeta *m, bool write,
                                bool explain_only) {
  return col_ensure_open_ex(m, write, explain_only, false);
}

void col_xact_callback(XactEvent event) {
  if (!coll_xact_active)
    return;

  if (event == XACT_EVENT_PRE_COMMIT) {
    if (coll_xact_writes &&
        (!ipc_is_connected() || ipc_conn_generation() != coll_write_conn_gen)) {
      coll_xact_active = false;
      coll_xact_writes = false;
      coll_write_conn_gen = 0;
      coll_write_store[0] = '\0';
      coll_xact_seq++;
      ereport(ERROR, (errcode(ERRCODE_FDW_ERROR),
                      errmsg("TreeDB IPC connection lost before commit")));
    }
    if (!coll_xact_writes && !ipc_is_connected()) {
      coll_xact_active = false;
      coll_write_conn_gen = 0;
      coll_write_store[0] = '\0';
      coll_xact_seq++;
      return;
    }
    if (coll_xact_writes && TransactionIdIsValid(GetTopTransactionIdIfAny())) {
      if (ipc_is_connected()) {
        unsigned char abort_req[3] = {COLL_OP_PREFIX, COLL_SUB_TXN_END, 0};
        char *aerr = ipc_raw_call(abort_req, sizeof(abort_req), NULL, NULL);
        if (aerr)
          free(aerr);
      }
      coll_xact_active = false;
      coll_xact_writes = false;
      coll_write_conn_gen = 0;
      coll_write_store[0] = '\0';
      coll_xact_seq++;
      ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                      errmsg("cannot commit TreeDB writes in a transaction "
                             "with a PostgreSQL XID"),
                      errhint("Commit TreeDB and ordinary PostgreSQL writes in "
                              "separate transactions.")));
    }
    unsigned char req[3] = {COLL_OP_PREFIX, COLL_SUB_TXN_END, 1};
    char *err = ipc_raw_call(req, sizeof(req), NULL, NULL);
    coll_xact_active = false;
    coll_xact_writes = false;
    coll_write_conn_gen = 0;
    coll_write_store[0] = '\0';
    coll_xact_seq++;
    t_check_coll_err(err);
  } else if (event == XACT_EVENT_ABORT || event == XACT_EVENT_PARALLEL_ABORT) {
    char *err = NULL;
    if (ipc_is_connected()) {
      unsigned char req[3] = {COLL_OP_PREFIX, COLL_SUB_TXN_END, 0};
      err = ipc_raw_call(req, sizeof(req), NULL, NULL);
    }
    coll_xact_active = false;
    coll_xact_writes = false;
    coll_write_conn_gen = 0;
    coll_write_store[0] = '\0';
    coll_xact_seq++;
    if (err) {
      elog(WARNING, "TreeDB collection abort cleanup: %s", err);
      free(err);
    }
  }
}

/* --- Wire Encoding / Decoding of PG Datums --- */

static void encode_pk_datum(WireBuf *wb, uint8_t pk_type, Datum d, bool isnull) {
  if (isnull)
    ereport(ERROR, (errcode(ERRCODE_NOT_NULL_VIOLATION),
                    errmsg("TreeDB primary key column cannot be NULL")));
  switch (pk_type) {
  case COL_TYPE_INT8:
    wb_u64(wb, (uint64_t)DatumGetInt64(d));
    break;
  case COL_TYPE_INT4:
    wb_u64(wb, (uint64_t)(int64_t)DatumGetInt32(d));
    break;
  case COL_TYPE_TEXT: {
    text *t = DatumGetTextPP(d);
    wb_u32bytes(wb, VARDATA_ANY(t), VARSIZE_ANY_EXHDR(t));
    break;
  }
  default:
    elog(ERROR, "unsupported TreeDB PK type %u", pk_type);
  }
}

static void encode_slot_row(WireBuf *wb, const ColTableMeta *m,
                            TupleTableSlot *slot) {
  slot_getallattrs(slot);
  int bm_len = (m->ncols + 7) / 8;
  size_t bm_off = wb->len;
  wb_reserve(wb, (size_t)bm_len);
  memset(wb->data + bm_off, 0, (size_t)bm_len);
  wb->len += (size_t)bm_len;

  for (int i = 0; i < m->ncols; i++) {
    int attidx = m->attnos[i] - 1;
    bool isnull = slot->tts_isnull[attidx];
    if (isnull) {
      if (m->col_notnull[i] || i == m->pk_idx)
        ereport(ERROR, (errcode(ERRCODE_NOT_NULL_VIOLATION),
                        errmsg("TreeDB column \"%s\" cannot be NULL",
                               m->col_names[i])));
      wb->data[bm_off + (size_t)(i / 8)] |= (unsigned char)(1U << (i % 8));
      continue;
    }
    Datum d = slot->tts_values[attidx];
    switch (m->col_types[i]) {
    case COL_TYPE_INT8:
      wb_u64(wb, (uint64_t)DatumGetInt64(d));
      break;
    case COL_TYPE_INT4:
      wb_u32(wb, (uint32_t)DatumGetInt32(d));
      break;
    case COL_TYPE_FLOAT8: {
      double f = DatumGetFloat8(d);
      uint64_t bits;
      memcpy(&bits, &f, 8);
      wb_u64(wb, bits);
      break;
    }
    case COL_TYPE_BOOL:
      wb_u8(wb, DatumGetBool(d) ? 1 : 0);
      break;
    case COL_TYPE_TEXT: {
      text *t = DatumGetTextPP(d);
      wb_u32bytes(wb, VARDATA_ANY(t), VARSIZE_ANY_EXHDR(t));
      break;
    }
    case COL_TYPE_BYTEA: {
      bytea *b = DatumGetByteaPP(d);
      wb_u32bytes(wb, VARDATA_ANY(b), VARSIZE_ANY_EXHDR(b));
      break;
    }
    case COL_TYPE_JSONB: {
      Jsonb *jb = DatumGetJsonbP(d);
      char *js = JsonbToCString(NULL, &jb->root, VARSIZE(jb));
      wb_u32bytes(wb, js, strlen(js));
      pfree(js);
      break;
    }
    case COL_TYPE_FLOAT4ARRAY: {
      ArrayType *arr = DatumGetArrayTypeP(d);
      if (ARR_ELEMTYPE(arr) != FLOAT4OID || ARR_NDIM(arr) != 1) {
        if ((Pointer)arr != DatumGetPointer(d))
          pfree(arr);
        ereport(ERROR,
                (errcode(ERRCODE_DATA_EXCEPTION),
                 errmsg("TreeDB float4[] column \"%s\" requires 1-D float4[]",
                        m->col_names[i])));
      }
      if (ARR_HASNULL(arr)) {
        if ((Pointer)arr != DatumGetPointer(d))
          pfree(arr);
        ereport(ERROR,
                (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),
                 errmsg("TreeDB float4[] column \"%s\" cannot contain NULL",
                        m->col_names[i])));
      }
      int lb = ARR_LBOUND(arr)[0];
      if (lb != 1) {
        if ((Pointer)arr != DatumGetPointer(d))
          pfree(arr);
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("TreeDB float4[] column \"%s\" requires 1-based lower bound (got %d)",
                        m->col_names[i], lb)));
      }
      int dim = ARR_DIMS(arr)[0];
      if (dim < 0 || dim > COLL_MAX_FLOAT4_ELEMS) {
        if ((Pointer)arr != DatumGetPointer(d))
          pfree(arr);
        ereport(ERROR,
                (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                 errmsg("TreeDB float4[] column \"%s\" exceeds maximum length %d (got %d)",
                        m->col_names[i], COLL_MAX_FLOAT4_ELEMS, dim)));
      }
      const float *vals = (const float *)ARR_DATA_PTR(arr);
      wb_u32(wb, (uint32_t)dim);
#if defined(__BYTE_ORDER__) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
      if (dim > 0)
        wb_bytes(wb, (const unsigned char *)vals, (size_t)dim * 4);
#else
      for (int k = 0; k < dim; k++) {
        uint32_t fbits;
        memcpy(&fbits, &vals[k], 4);
        wb_u32(wb, fbits);
      }
#endif
      if ((Pointer)arr != DatumGetPointer(d))
        pfree(arr);
      break;
    }
    default:
      elog(ERROR, "unsupported TreeDB column type %u", m->col_types[i]);
    }
  }
}

static void decode_wire_row_into_slot(const unsigned char **pp,
                                      const unsigned char *end, int ncols,
                                      const uint8_t *col_types,
                                      const int *slot_attidx,
                                      TupleTableSlot *slot) {
  int bm_len = (ncols + 7) / 8;
  if ((size_t)(end - *pp) < (size_t)bm_len)
    elog(ERROR, "TreeDB: truncated row null bitmap");
  const unsigned char *bm = *pp;
  *pp += bm_len;

  int natts = slot->tts_tupleDescriptor->natts;
  for (int i = 0; i < natts; i++) {
    slot->tts_values[i] = (Datum)0;
    slot->tts_isnull[i] = true;
  }

  for (int i = 0; i < ncols; i++) {
    int attidx = slot_attidx ? slot_attidx[i] : i;
    if ((bm[i / 8] >> (i % 8)) & 1) {
      if (attidx >= 0 && attidx < natts)
        slot->tts_isnull[attidx] = true;
      continue;
    }
    Datum val = (Datum)0;
    switch (col_types[i]) {
    case COL_TYPE_INT8:
      val = Int64GetDatum((int64_t)rd_u64(pp, end));
      break;
    case COL_TYPE_INT4:
      val = Int32GetDatum((int32_t)rd_u32(pp, end));
      break;
    case COL_TYPE_FLOAT8: {
      uint64_t bits = rd_u64(pp, end);
      double f;
      memcpy(&f, &bits, 8);
      val = Float8GetDatum(f);
      break;
    }
    case COL_TYPE_BOOL: {
      if ((size_t)(end - *pp) < 1)
        elog(ERROR, "TreeDB: truncated bool");
      val = BoolGetDatum((*(*pp)++) != 0);
      break;
    }
    case COL_TYPE_TEXT: {
      uint32_t n = rd_u32(pp, end);
      if ((size_t)(end - *pp) < n)
        elog(ERROR, "TreeDB: truncated text");
      val = PointerGetDatum(cstring_to_text_with_len((const char *)*pp, (int)n));
      *pp += n;
      break;
    }
    case COL_TYPE_BYTEA: {
      uint32_t n = rd_u32(pp, end);
      if ((size_t)(end - *pp) < n)
        elog(ERROR, "TreeDB: truncated bytea");
      bytea *b = (bytea *)palloc(VARHDRSZ + n);
      SET_VARSIZE(b, VARHDRSZ + n);
      if (n > 0)
        memcpy(VARDATA(b), *pp, n);
      *pp += n;
      val = PointerGetDatum(b);
      break;
    }
    case COL_TYPE_JSONB: {
      uint32_t n = rd_u32(pp, end);
      if ((size_t)(end - *pp) < n)
        elog(ERROR, "TreeDB: truncated jsonb");
      char *cstr = (char *)palloc(n + 1);
      if (n > 0)
        memcpy(cstr, *pp, n);
      cstr[n] = '\0';
      *pp += n;
      val = DirectFunctionCall1(jsonb_in, CStringGetDatum(cstr));
      pfree(cstr);
      break;
    }
    case COL_TYPE_NUMERIC_TEXT: {
      uint32_t n = rd_u32(pp, end);
      if ((size_t)(end - *pp) < n)
        elog(ERROR, "TreeDB: truncated numeric");
      char *cstr = (char *)palloc(n + 1);
      if (n > 0)
        memcpy(cstr, *pp, n);
      cstr[n] = '\0';
      *pp += n;
      val = DirectFunctionCall3(numeric_in, CStringGetDatum(cstr),
                                ObjectIdGetDatum(InvalidOid), Int32GetDatum(-1));
      pfree(cstr);
      break;
    }
    case COL_TYPE_FLOAT4ARRAY: {
      uint32_t dim = rd_u32(pp, end);
      if (dim > (uint32_t)COLL_MAX_FLOAT4_ELEMS || (uint64_t)dim * 4ULL > (uint64_t)(end - *pp))
        elog(ERROR, "TreeDB: truncated or oversized float4[]");
      Datum *elems = (Datum *)palloc((size_t)dim * sizeof(Datum));
      for (uint32_t k = 0; k < dim; k++) {
        uint32_t fbits = rd_u32(pp, end);
        float f;
        memcpy(&f, &fbits, 4);
        elems[k] = Float4GetDatum(f);
      }
      ArrayType *arr = construct_array(elems, (int)dim, FLOAT4OID,
                                       sizeof(float4), true, TYPALIGN_INT);
      pfree(elems);
      val = PointerGetDatum(arr);
      break;
    }
    default:
      elog(ERROR, "TreeDB: unknown wire type %u", col_types[i]);
    }
    if (attidx >= 0 && attidx < natts) {
      slot->tts_values[attidx] = val;
      slot->tts_isnull[attidx] = false;
    }
  }
}

/* --- Expression & Predicate Extraction --- */

static bool collation_is_c_or_posix(Oid collid) {
  if (!OidIsValid(collid))
    return false;
  if (collid == C_COLLATION_OID || collid == POSIX_COLLATION_OID)
    return true;
  return lc_collate_is_c(collid);
}

static bool collation_is_deterministic(Oid collid) {
  if (!OidIsValid(collid) || collid == C_COLLATION_OID ||
      collid == POSIX_COLLATION_OID)
    return true;
  pg_locale_t loc = pg_newlocale_from_collation(collid);
  return pg_locale_deterministic(loc);
}

static bool col_is_declared_string_field(const ColTableMeta *m,
                                         const char *col_name,
                                         const char *jpath) {
  if (!m->columns_opt[0] || !col_name || !jpath || !jpath[0])
    return false;
  char target[256];
  int tlen = snprintf(target, sizeof(target), "%s.%s", col_name, jpath);
  if (tlen <= 0 || (size_t)tlen >= sizeof(target))
    return false;

  const char *cur = m->columns_opt;
  while (*cur) {
    const char *comma = strchr(cur, ',');
    size_t len = comma ? (size_t)(comma - cur) : strlen(cur);
    const char *s = cur;
    const char *e = cur + len;
    while (s < e && isspace((unsigned char)*s))
      s++;
    while (e > s && isspace((unsigned char)e[-1]))
      e--;

    const char *colon = memchr(s, ':', (size_t)(e - s));
    if (colon) {
      const char *lhs_s = s;
      const char *lhs_e = colon;
      while (lhs_e > lhs_s && isspace((unsigned char)lhs_e[-1]))
        lhs_e--;
      const char *eq = memchr(lhs_s, '=', (size_t)(lhs_e - lhs_s));
      if (eq) {
        lhs_s = eq + 1;
        while (lhs_s < lhs_e && isspace((unsigned char)*lhs_s))
          lhs_s++;
      }

      const char *rhs_s = colon + 1;
      const char *rhs_e = e;
      while (rhs_s < rhs_e && isspace((unsigned char)*rhs_s))
        rhs_s++;
      if (rhs_e > rhs_s && rhs_e[-1] == '!')
        rhs_e--;
      const char *sub_colon = memchr(rhs_s, ':', (size_t)(rhs_e - rhs_s));
      if (sub_colon)
        rhs_e = sub_colon;
      while (rhs_e > rhs_s && isspace((unsigned char)rhs_e[-1]))
        rhs_e--;

      size_t path_len = (size_t)(lhs_e - lhs_s);
      size_t type_len = (size_t)(rhs_e - rhs_s);
      if (path_len == (size_t)tlen && memcmp(lhs_s, target, path_len) == 0) {
        if ((type_len == 6 && pg_strncasecmp(rhs_s, "string", 6) == 0) ||
            (type_len == 4 && pg_strncasecmp(rhs_s, "text", 4) == 0) ||
            (type_len == 7 && pg_strncasecmp(rhs_s, "varchar", 7) == 0))
          return true;
        return false;
      }
    }
    if (!comma)
      break;
    cur = comma + 1;
  }
  return false;
}

/* Returns true iff rhs is a non-null TEXT Const whose value can ONLY ever be
 * produced by a JSON string under PostgreSQL jsonb ->> text (cannot match a
 * JSON number, boolean, object, or array). */
static bool const_text_is_unambiguous_json_string(const Expr *rhs) {
  if (!rhs)
    return false;
  if (IsA(rhs, RelabelType))
    rhs = ((const RelabelType *)rhs)->arg;
  if (!IsA(rhs, Const))
    return false;
  const Const *c = (const Const *)rhs;
  if (c->constisnull || c->consttype != TEXTOID)
    return false;
  char *s = TextDatumGetCString(c->constvalue);
  bool safe = true;
  if (strcmp(s, "true") == 0 || strcmp(s, "false") == 0)
    safe = false;
  else if (s[0] != '\0' &&
           ((s[0] >= '0' && s[0] <= '9') || s[0] == '-' || s[0] == '{' ||
            s[0] == '['))
    safe = false;
  pfree(s);
  return safe;
}

static bool match_col_or_jsonb_field(const Expr *expr, Index relid,
                                     const ColTableMeta *m,
                                     bool allow_untyped_jsonb, int *out_col_idx,
                                     char *out_jpath, size_t jpath_cap,
                                     Oid *out_type) {
  if (!expr)
    return false;
  if (IsA(expr, RelabelType))
    expr = ((const RelabelType *)expr)->arg;

  /* Plain column Var */
  if (IsA(expr, Var)) {
    const Var *v = (const Var *)expr;
    if ((Index)v->varno != relid || v->varlevelsup != 0 ||
        !bms_is_empty(v->varnullingrels))
      return false;
    int ci = col_idx_by_attno(m, v->varattno);
    if (ci < 0)
      return false;
    *out_col_idx = ci;
    if (out_jpath && jpath_cap > 0)
      out_jpath[0] = '\0';
    if (out_type)
      *out_type = v->vartype;
    return true;
  }

  /* JSONB field text extraction: col ->> 'field' (exact built-in operator) */
  if (IsA(expr, OpExpr)) {
    const OpExpr *op = (const OpExpr *)expr;
    if (list_length(op->args) != 2)
      return false;
    if (get_opcode(op->opno) != F_JSONB_OBJECT_FIELD_TEXT)
      return false;
    Node *lhs = (Node *)linitial(op->args);
    Node *rhs = (Node *)lsecond(op->args);
    if (!IsA(lhs, Var) || !IsA(rhs, Const))
      return false;
    const Var *v = (const Var *)lhs;
    const Const *c = (const Const *)rhs;
    if ((Index)v->varno != relid || v->varlevelsup != 0 ||
        v->vartype != JSONBOID || !bms_is_empty(v->varnullingrels))
      return false;
    if (c->constisnull || c->consttype != TEXTOID)
      return false;
    int ci = col_idx_by_attno(m, v->varattno);
    if (ci < 0)
      return false;
    char *key = TextDatumGetCString(c->constvalue);
    size_t klen = strlen(key);
    if (klen == 0 || (out_jpath && klen >= jpath_cap) ||
        strchr(key, '.') != NULL || strchr(key, '\\') != NULL) {
      pfree(key);
      return false;
    }
    if (!allow_untyped_jsonb &&
        !col_is_declared_string_field(m, m->col_names[ci], key)) {
      pfree(key);
      return false;
    }
    *out_col_idx = ci;
    if (out_jpath && jpath_cap > 0)
      strlcpy(out_jpath, key, jpath_cap);
    pfree(key);
    if (out_type)
      *out_type = TEXTOID;
    return true;
  }

  return false;
}

static bool is_eval_safe_rhs(const Node *node) {
  if (!node)
    return false;
  if (IsA(node, RelabelType))
    node = (const Node *)((const RelabelType *)node)->arg;
  if (IsA(node, Const))
    return true;
  if (IsA(node, Param)) {
    const Param *p = (const Param *)node;
    return p->paramkind == PARAM_EXTERN || p->paramkind == PARAM_EXEC;
  }
  return false;
}

static uint8_t parse_cmp_opcode(Oid opno, bool commuted, bool *out_is_text,
                                bool *out_is_float8) {
  Oid funcid = get_opcode(opno);
  if (out_is_text)
    *out_is_text = false;
  if (out_is_float8)
    *out_is_float8 = false;
  switch (funcid) {
  case F_INT8EQ:
  case F_INT4EQ:
  case F_INT84EQ:
  case F_INT48EQ:
  case F_BOOLEQ:
    return COLL_PRED_EQ;
  case F_INT8NE:
  case F_INT4NE:
  case F_INT84NE:
  case F_INT48NE:
  case F_BOOLNE:
    return COLL_PRED_NEQ;
  case F_INT8LT:
  case F_INT4LT:
  case F_INT84LT:
  case F_INT48LT:
  case F_BOOLLT:
    return commuted ? COLL_PRED_GT : COLL_PRED_LT;
  case F_INT8LE:
  case F_INT4LE:
  case F_INT84LE:
  case F_INT48LE:
  case F_BOOLLE:
    return commuted ? COLL_PRED_GTE : COLL_PRED_LTE;
  case F_INT8GT:
  case F_INT4GT:
  case F_INT84GT:
  case F_INT48GT:
  case F_BOOLGT:
    return commuted ? COLL_PRED_LT : COLL_PRED_GT;
  case F_INT8GE:
  case F_INT4GE:
  case F_INT84GE:
  case F_INT48GE:
  case F_BOOLGE:
    return commuted ? COLL_PRED_LTE : COLL_PRED_GTE;
  case F_FLOAT8EQ:
    if (out_is_float8)
      *out_is_float8 = true;
    return COLL_PRED_EQ;
  case F_FLOAT8NE:
    if (out_is_float8)
      *out_is_float8 = true;
    return COLL_PRED_NEQ;
  case F_FLOAT8LT:
    if (out_is_float8)
      *out_is_float8 = true;
    return commuted ? COLL_PRED_GT : COLL_PRED_LT;
  case F_FLOAT8LE:
    if (out_is_float8)
      *out_is_float8 = true;
    return commuted ? COLL_PRED_GTE : COLL_PRED_LTE;
  case F_FLOAT8GT:
    if (out_is_float8)
      *out_is_float8 = true;
    return commuted ? COLL_PRED_LT : COLL_PRED_GT;
  case F_FLOAT8GE:
    if (out_is_float8)
      *out_is_float8 = true;
    return commuted ? COLL_PRED_LTE : COLL_PRED_GTE;
  case F_TEXTEQ:
    if (out_is_text)
      *out_is_text = true;
    return COLL_PRED_EQ;
  case F_TEXTNE:
    if (out_is_text)
      *out_is_text = true;
    return COLL_PRED_NEQ;
  case F_TEXT_LT:
    if (out_is_text)
      *out_is_text = true;
    return commuted ? COLL_PRED_GT : COLL_PRED_LT;
  case F_TEXT_LE:
    if (out_is_text)
      *out_is_text = true;
    return commuted ? COLL_PRED_GTE : COLL_PRED_LTE;
  case F_TEXT_GT:
    if (out_is_text)
      *out_is_text = true;
    return commuted ? COLL_PRED_LT : COLL_PRED_GT;
  case F_TEXT_GE:
    if (out_is_text)
      *out_is_text = true;
    return commuted ? COLL_PRED_LTE : COLL_PRED_GTE;
  default:
    return 0;
  }
}

static bool rhs_type_supported(Oid t) {
  return t == INT8OID || t == INT4OID || t == FLOAT8OID || t == BOOLOID ||
         t == TEXTOID;
}

/* Extract pushable predicates from RestrictInfo list into serializable Lists.
 * Returns true if ALL clauses in scan_clauses were pushed (zero residual). */
static bool extract_pushable_preds_ex(List *clauses, Index relid,
                                      const ColTableMeta *m, bool is_base_scan,
                                      List **out_cols, List **out_jpaths,
                                      List **out_ops, List **out_rhs_types,
                                      List **out_exprs, Expr **out_pk_eq_expr,
                                      Expr **out_pk_any_expr,
                                      Oid *out_pk_any_elem_oid) {
  bool all_pushed = true;
  int pushed = list_length(*out_cols);
  ListCell *lc;
  if (out_pk_eq_expr)
    *out_pk_eq_expr = NULL;
  if (out_pk_any_expr)
    *out_pk_any_expr = NULL;
  if (out_pk_any_elem_oid)
    *out_pk_any_elem_oid = InvalidOid;

  foreach (lc, clauses) {
    RestrictInfo *ri = lfirst_node(RestrictInfo, lc);
    Expr *cl = ri->clause;
    if (pushed >= 256) {
      all_pushed = false;
      continue;
    }
    if (IsA(cl, NullTest)) {
      NullTest *nt = (NullTest *)cl;
      int ci = -1;
      char jpath[128];
      if (!nt->argisrow &&
          match_col_or_jsonb_field(nt->arg, relid, m, false, &ci, jpath,
                                   sizeof(jpath), NULL)) {
        /* Decline IS NULL / IS NOT NULL pushdown on direct jsonb columns:
         * TreeDB/query treats JSON null (KindNull) as NULL, whereas in PG
         * 'null'::jsonb IS NULL is FALSE. */
        if (m->col_types[ci] == COL_TYPE_JSONB && jpath[0] == '\0') {
          all_pushed = false;
          continue;
        }
        *out_cols = lappend_int(*out_cols, ci);
        *out_jpaths = lappend(*out_jpaths, makeString(pstrdup(jpath)));
        *out_ops = lappend_int(*out_ops, nt->nulltesttype == IS_NULL
                                             ? COLL_PRED_IS_NULL
                                             : COLL_PRED_IS_NOT_NULL);
        *out_rhs_types = lappend_int(*out_rhs_types, 0);
        pushed++;
        continue;
      }
      all_pushed = false;
      continue;
    }

    /* Bare boolean column Var (e.g. WHERE flag or WHERE flag = true,
     * which PostgreSQL simplifies to a bare Var) and NOT Var (WHERE NOT flag /
     * WHERE flag = false). In SQL both match only TRUE / FALSE respectively
     * (NULL evaluates to false), identical to flag = true / flag = false. */
    {
      Expr *bexpr = cl;
      bool want_val = true;
      bool is_bool_clause = false;
      if (IsA(bexpr, BoolExpr)) {
        BoolExpr *be = (BoolExpr *)bexpr;
        if (be->boolop == NOT_EXPR && list_length(be->args) == 1) {
          bexpr = (Expr *)linitial(be->args);
          want_val = false;
          is_bool_clause = true;
        }
      } else {
        is_bool_clause = true;
      }
      if (is_bool_clause) {
        if (IsA(bexpr, RelabelType))
          bexpr = ((RelabelType *)bexpr)->arg;
        if (IsA(bexpr, Var) && exprType((Node *)bexpr) == BOOLOID) {
          int ci = -1;
          char jpath[128];
          Oid col_oid = InvalidOid;
          if (match_col_or_jsonb_field(bexpr, relid, m, false, &ci, jpath,
                                       sizeof(jpath), &col_oid) &&
              jpath[0] == '\0' && m->col_types[ci] == COL_TYPE_BOOL) {
            Expr *bconst = (Expr *)makeBoolConst(want_val, false);
            *out_cols = lappend_int(*out_cols, ci);
            *out_jpaths = lappend(*out_jpaths, makeString(pstrdup("")));
            *out_ops = lappend_int(*out_ops, (int)COLL_PRED_EQ);
            *out_rhs_types = lappend_int(*out_rhs_types, (int)BOOLOID);
            *out_exprs = lappend(*out_exprs, bconst);
            pushed++;
            continue;
          }
        }
      }
    }

    if (IsA(cl, OpExpr)) {
      OpExpr *op = (OpExpr *)cl;
      if (list_length(op->args) == 2) {
        Expr *a0 = (Expr *)linitial(op->args);
        Expr *a1 = (Expr *)lsecond(op->args);
        int ci = -1;
        char jpath[128];
        Oid col_oid = InvalidOid;
        Expr *rhs = NULL;
        bool commuted = false;

        if (match_col_or_jsonb_field(a0, relid, m, is_base_scan, &ci, jpath,
                                     sizeof(jpath), &col_oid) &&
            is_eval_safe_rhs((Node *)a1)) {
          rhs = a1;
        } else if (match_col_or_jsonb_field(a1, relid, m, is_base_scan, &ci,
                                            jpath, sizeof(jpath), &col_oid) &&
                   is_eval_safe_rhs((Node *)a0)) {
          rhs = a0;
          commuted = true;
        }

        if (rhs != NULL) {
          bool is_text_op = false;
          bool is_float8_op = false;
          uint8_t pcode =
              parse_cmp_opcode(op->opno, commuted, &is_text_op, &is_float8_op);
          Oid rtype = exprType((Node *)rhs);
          bool safe = (pcode != 0 && rhs_type_supported(rtype) &&
                       m->col_types[ci] != COL_TYPE_BYTEA &&
                       m->col_types[ci] != COL_TYPE_FLOAT4ARRAY);

          /* Untyped JSONB ->> predicate: only push '=' with an unambiguous
           * string-only literal on a base scan (with PG local recheck). */
          if (safe && jpath[0] != '\0' &&
              !col_is_declared_string_field(m, m->col_names[ci], jpath)) {
            if (!is_base_scan || pcode != COLL_PRED_EQ || !is_text_op ||
                !const_text_is_unambiguous_json_string(rhs))
              safe = false;
          }

          /* Text collation safety: deterministic for =/<>, strictly C/POSIX for
           * ordering comparisons (<, <=, >, >=). */
          if (safe && is_text_op) {
            if (pcode == COLL_PRED_EQ || pcode == COLL_PRED_NEQ) {
              if (!collation_is_deterministic(op->inputcollid))
                safe = false;
            } else {
              if (!collation_is_c_or_posix(op->inputcollid))
                safe = false;
            }
          }

          /* Float8 NaN safety: PG sorts NaN > +Inf while TreeDB/query sorts
           * NaN < -Inf; reject range comparisons, NaN literals, and Param RHS. */
          if (safe && is_float8_op) {
            if (pcode != COLL_PRED_EQ && pcode != COLL_PRED_NEQ) {
              safe = false;
            } else {
              const Expr *urhs =
                  IsA(rhs, RelabelType) ? ((const RelabelType *)rhs)->arg : rhs;
              if (!IsA(urhs, Const)) {
                safe = false;
              } else {
                const Const *fc = (const Const *)urhs;
                if (!fc->constisnull && isnan(DatumGetFloat8(fc->constvalue)))
                  safe = false;
              }
            }
          }

          if (safe) {
            if (pcode == COLL_PRED_EQ && ci == m->pk_idx && jpath[0] == '\0' &&
                out_pk_eq_expr && *out_pk_eq_expr == NULL &&
                (rtype == m->col_oids[ci] ||
                 (m->col_types[ci] == COL_TYPE_INT8 && rtype == INT4OID) ||
                 (m->col_types[ci] == COL_TYPE_INT4 && rtype == INT8OID))) {
              *out_pk_eq_expr = rhs;
            }
            *out_cols = lappend_int(*out_cols, ci);
            *out_jpaths = lappend(*out_jpaths, makeString(pstrdup(jpath)));
            *out_ops = lappend_int(*out_ops, (int)pcode);
            *out_rhs_types = lappend_int(*out_rhs_types, (int)rtype);
            *out_exprs = lappend(*out_exprs, rhs);
            pushed++;
            continue;
          }
        }
      }
    }

    if (is_base_scan && out_pk_any_expr && *out_pk_any_expr == NULL &&
        IsA(cl, ScalarArrayOpExpr)) {
      ScalarArrayOpExpr *sao = (ScalarArrayOpExpr *)cl;
      if (sao->useOr && list_length(sao->args) == 2 && m->pk_idx >= 0) {
        Expr *a0 = (Expr *)linitial(sao->args);
        Expr *a1 = (Expr *)lsecond(sao->args);
        int ci = -1;
        char jpath[128];
        Oid col_oid = InvalidOid;
        if (match_col_or_jsonb_field(a0, relid, m, false, &ci, jpath,
                                     sizeof(jpath), &col_oid) &&
            ci == m->pk_idx && jpath[0] == '\0' &&
            is_eval_safe_rhs((Node *)a1)) {
          Oid funcid = get_opcode(sao->opno);
          Oid elem_oid = get_element_type(exprType((Node *)a1));
          uint8_t pk_t = m->col_types[ci];
          bool ok_op = false;
          if ((pk_t == COL_TYPE_INT8 || pk_t == COL_TYPE_INT4) &&
              (elem_oid == INT8OID || elem_oid == INT4OID) &&
              (funcid == F_INT8EQ || funcid == F_INT4EQ ||
               funcid == F_INT84EQ || funcid == F_INT48EQ)) {
            ok_op = true;
          } else if (pk_t == COL_TYPE_TEXT && elem_oid == TEXTOID &&
                     funcid == F_TEXTEQ &&
                     collation_is_deterministic(sao->inputcollid)) {
            ok_op = true;
          }
          if (ok_op) {
            *out_pk_any_expr = a1;
            if (out_pk_any_elem_oid)
              *out_pk_any_elem_oid = elem_oid;
          }
        }
      }
    }

    all_pushed = false;
  }
  return all_pushed;
}

static bool extract_pushable_preds(List *clauses, Index relid,
                                   const ColTableMeta *m, bool is_base_scan,
                                   List **out_cols, List **out_jpaths,
                                   List **out_ops, List **out_rhs_types,
                                   List **out_exprs, Expr **out_pk_eq_expr) {
  return extract_pushable_preds_ex(clauses, relid, m, is_base_scan, out_cols,
                                   out_jpaths, out_ops, out_rhs_types,
                                   out_exprs, out_pk_eq_expr, NULL, NULL);
}

static bool is_treedb_vector_distance_fn(Oid funcid) {
  HeapTuple tp = SearchSysCache1(PROCOID, ObjectIdGetDatum(funcid));
  if (!HeapTupleIsValid(tp))
    return false;
  Form_pg_proc proc = (Form_pg_proc)GETSTRUCT(tp);
  bool ok = false;
  if (proc->prolang == ClanguageId && proc->prorettype == FLOAT8OID &&
      proc->pronargs == 3 && proc->proargtypes.values[0] == FLOAT4ARRAYOID &&
      proc->proargtypes.values[1] == FLOAT4ARRAYOID &&
      proc->proargtypes.values[2] == TEXTOID) {
    bool isnull = false;
    Datum src_d = SysCacheGetAttr(PROCOID, tp, Anum_pg_proc_prosrc, &isnull);
    if (!isnull) {
      char *src = TextDatumGetCString(src_d);
      if (strcmp(src, "treedb_vector_distance") == 0) {
        Datum bin_d =
            SysCacheGetAttr(PROCOID, tp, Anum_pg_proc_probin, &isnull);
        if (!isnull) {
          char *bin = TextDatumGetCString(bin_d);
          if (strstr(bin, "treedb_ipc") != NULL)
            ok = true;
          pfree(bin);
        }
      }
      pfree(src);
    }
  }
  ReleaseSysCache(tp);
  return ok;
}

/* Match treedb_vector_distance(vec_col, query_vec_const, metric_const) */
static bool match_vector_distance_expr(const Expr *expr, Index relid,
                                       const ColTableMeta *m,
                                       Expr **out_query_vec,
                                       char *out_metric, size_t metric_cap) {
  if (!expr || !IsA(expr, FuncExpr) || m->vec_col_idx < 0)
    return false;
  const FuncExpr *fe = (const FuncExpr *)expr;
  if (list_length(fe->args) != 3)
    return false;
  if (!is_treedb_vector_distance_fn(fe->funcid))
    return false;

  Node *a0 = (Node *)linitial(fe->args);
  Node *a1 = (Node *)lsecond(fe->args);
  Node *a2 = (Node *)lthird(fe->args);
  if (IsA(a1, RelabelType))
    a1 = (Node *)((const RelabelType *)a1)->arg;
  if (!IsA(a0, Var) || !IsA(a1, Const) || !IsA(a2, Const))
    return false;
  const Var *v = (const Var *)a0;
  if ((Index)v->varno != relid || v->varlevelsup != 0 ||
      !bms_is_empty(v->varnullingrels))
    return false;
  if (col_idx_by_attno(m, v->varattno) != m->vec_col_idx)
    return false;

  const Const *qc = (const Const *)a1;
  if (qc->constisnull || qc->consttype != FLOAT4ARRAYOID)
    return false;
  ArrayType *qarr = DatumGetArrayTypeP(qc->constvalue);
  bool qok = (ARR_ELEMTYPE(qarr) == FLOAT4OID && ARR_NDIM(qarr) == 1 &&
              !ARR_HASNULL(qarr) &&
              (uint32_t)ARR_DIMS(qarr)[0] == m->vector_dim);
  if (qok) {
    const float *vals = (const float *)ARR_DATA_PTR(qarr);
    for (uint32_t i = 0; i < m->vector_dim; i++) {
      if (!isfinite(vals[i])) {
        qok = false;
        break;
      }
    }
  }
  if ((Pointer)qarr != DatumGetPointer(qc->constvalue))
    pfree(qarr);
  if (!qok)
    return false;

  const Const *mc = (const Const *)a2;
  if (mc->constisnull || mc->consttype != TEXTOID)
    return false;
  char *mstr = TextDatumGetCString(mc->constvalue);
  int mcode = parse_metric_code(mstr);
  pfree(mstr);
  if (mcode < 0)
    return false;
  const char *canon = canonical_metric_name(mcode);
  if (strcmp(canon, m->vector_metric) != 0)
    return false;

  if (out_query_vec)
    *out_query_vec = (Expr *)a1;
  if (out_metric && metric_cap > 0)
    strlcpy(out_metric, canon, metric_cap);
  return true;
}

/* --- Plan Tag Checks --- */

bool col_is_upper_plan(const List *fdw_private) {
  return fdw_private != NIL && IsA(linitial(fdw_private), Integer) &&
         intVal(linitial(fdw_private)) == COLL_UPPER_PLAN_TAG;
}

bool col_is_base_plan(const List *fdw_private) {
  return fdw_private != NIL && IsA(linitial(fdw_private), Integer) &&
         intVal(linitial(fdw_private)) == COLL_BASE_PLAN_TAG;
}

/* --- Base Relation Planning --- */

void col_get_rel_size(PlannerInfo *root, RelOptInfo *baserel,
                      Oid foreigntableid) {
  ColTableMeta m;
  (void)root;
  col_load_meta_oid(foreigntableid, &m);
  List *p_cols = NIL, *p_jp = NIL, *p_ops = NIL, *p_rt = NIL, *p_ex = NIL;
  Expr *pk_eq = NULL;
  Expr *pk_any = NULL;
  Oid pk_any_elem = InvalidOid;
  extract_pushable_preds_ex(baserel->baserestrictinfo, baserel->relid, &m, true,
                            &p_cols, &p_jp, &p_ops, &p_rt, &p_ex, &pk_eq,
                            &pk_any, &pk_any_elem);
  if (pk_eq != NULL)
    baserel->rows = 1;
  else if (pk_any != NULL)
    baserel->rows = 16;
  else if (p_cols != NIL)
    baserel->rows = 100;
  else
    baserel->rows = 10000;
}

void col_get_paths(PlannerInfo *root, RelOptInfo *baserel, Oid foreigntableid) {
  (void)foreigntableid;
  add_path(baserel,
           (Path *)create_foreignscan_path(
               root, baserel, NULL, baserel->rows, 10.0,
               10.0 + baserel->rows, NIL, baserel->lateral_relids, NULL, NIL,
               list_make1(makeInteger(COLL_BASE_PLAN_TAG))));
}

ForeignScan *col_get_plan(PlannerInfo *root, RelOptInfo *baserel,
                          Oid foreigntableid, ForeignPath *best_path,
                          List *tlist, List *scan_clauses, Plan *outer_plan) {
  ColTableMeta m;
  (void)best_path;
  col_load_meta_oid(foreigntableid, &m);

  List *p_cols = NIL, *p_jp = NIL, *p_ops = NIL, *p_rt = NIL, *p_ex = NIL;
  Expr *pk_eq = NULL;
  Expr *pk_any = NULL;
  Oid pk_any_elem = InvalidOid;
  bool all_pushed = extract_pushable_preds_ex(
      scan_clauses, baserel->relid, &m, true, &p_cols, &p_jp, &p_ops, &p_rt,
      &p_ex, &pk_eq, &pk_any, &pk_any_elem);

  int point_mode = 0;
  if (root->parse->commandType == CMD_SELECT && !root->parse->hasModifyingCTE) {
    if (pk_eq != NULL)
      point_mode = 1;
    else if (pk_any != NULL)
      point_mode = 2;
  }
  List *fdw_exprs = NIL;
  Oid pk_rhs_oid = InvalidOid;
  if (point_mode == 1) {
    fdw_exprs = list_make1(pk_eq);
    pk_rhs_oid = exprType((Node *)pk_eq);
  } else if (point_mode == 2) {
    fdw_exprs = list_make1(pk_any);
    pk_rhs_oid = pk_any_elem;
  } else {
    fdw_exprs = p_ex;
  }

  List *proj_cols = NIL;
  for (int i = 0; i < m.ncols; i++)
    proj_cols = lappend_int(proj_cols, i);

  List *quals = extract_actual_clauses(scan_clauses, false);
  List *priv = list_make5(makeInteger(COLL_BASE_PLAN_TAG),
                          makeInteger((int)foreigntableid),
                          makeInteger(point_mode),
                          makeInteger((int)pk_rhs_oid), p_cols);
  priv = lappend(priv, p_jp);
  priv = lappend(priv, p_ops);
  priv = lappend(priv, p_rt);
  priv = lappend(priv, proj_cols);
  priv = lappend(priv, makeInteger(all_pushed ? 1 : 0));

  return make_foreignscan(tlist, quals, baserel->relid, fdw_exprs, priv, NIL,
                          NIL, outer_plan);
}

/* --- Upper-Rel Pushdown: UPPERREL_GROUP_AGG & UPPERREL_ORDERED --- */

static bool eval_const_int64_expr(Node *node, int64_t *out) {
  if (!node || !IsA(node, Const))
    return false;
  Const *c = (Const *)node;
  if (c->constisnull)
    return false;
  if (c->consttype == INT8OID) {
    *out = DatumGetInt64(c->constvalue);
    return true;
  }
  if (c->consttype == INT4OID) {
    *out = (int64_t)DatumGetInt32(c->constvalue);
    return true;
  }
  return false;
}

void col_add_upper_paths(PlannerInfo *root, UpperRelationKind stage,
                         RelOptInfo *input_rel, RelOptInfo *output_rel,
                         void *extra, Oid foreigntableid) {
  Query *parse = root->parse;
  ColTableMeta m;

  if (input_rel->reloptkind != RELOPT_BASEREL || input_rel->relid == 0)
    return;
  if (parse->commandType != CMD_SELECT || parse->hasModifyingCTE ||
      parse->rowMarks != NIL || parse->hasWindowFuncs)
    return;
  RangeTblEntry *rte = planner_rt_fetch(input_rel->relid, root);
  if (rte->tablesample != NULL)
    return;

  if (stage == UPPERREL_GROUP_AGG) {
    GroupPathExtraData *gpextra = (GroupPathExtraData *)extra;
    if (parse->groupingSets != NIL || parse->groupDistinct ||
        parse->havingQual != NULL || (gpextra && gpextra->havingQual != NULL))
      return;

    PathTarget *agg_target = output_rel->reltarget;
    if (!agg_target || agg_target->exprs == NIL)
      agg_target = root->upper_targets[UPPERREL_GROUP_AGG];
    if (!agg_target || agg_target->exprs == NIL)
      return;
    if (list_length(agg_target->exprs) > 64)
      return;

    int ngroup = list_length(parse->groupClause);
    if (ngroup > 64)
      return;

    col_load_meta_oid(foreigntableid, &m);
    List *p_cols = NIL, *p_jp = NIL, *p_ops = NIL, *p_rt = NIL, *p_ex = NIL;
    if (!extract_pushable_preds(input_rel->baserestrictinfo, input_rel->relid,
                                &m, false, &p_cols, &p_jp, &p_ops, &p_rt, &p_ex,
                                NULL))
      return;

    Expr *group_exprs[64];
    bool group_matched[64];
    int gidx = 0;
    ListCell *lc;
    foreach (lc, parse->groupClause) {
      SortGroupClause *sgc = lfirst_node(SortGroupClause, lc);
      TargetEntry *tle = get_sortgroupclause_tle(sgc, parse->targetList);
      int ci = -1;
      char jpath[128];
      Oid gtype = InvalidOid;
      if (!match_col_or_jsonb_field(tle->expr, input_rel->relid, &m, false, &ci,
                                    jpath, sizeof(jpath), &gtype))
        return;
      if (gtype == FLOAT8OID)
        return;
      if (gtype == TEXTOID &&
          !collation_is_deterministic(exprCollation((Node *)tle->expr)))
        return;
      group_exprs[gidx] = tle->expr;
      group_matched[gidx] = false;
      gidx++;
    }

    int emitted_group_keys = 0;
    List *out_ops = NIL, *out_cols = NIL, *out_types = NIL, *out_jps = NIL;
    foreach (lc, agg_target->exprs) {
      Expr *ex = (Expr *)lfirst(lc);
      int ci = -1;
      char jpath[128];
      Oid etype = exprType((Node *)ex);
      bool tok = false;
      uint8_t wtype = oid_to_agg_wire_type(etype, &tok);
      if (!tok) {
        if (IsA(ex, Aggref) && ((Aggref *)ex)->aggfnoid == F_SUM_INT8 &&
            etype == NUMERICOID) {
          wtype = COL_TYPE_NUMERIC_TEXT;
          tok = true;
        } else {
          return;
        }
      }

      if (IsA(ex, Aggref)) {
        Aggref *agg = (Aggref *)ex;
        if (agg->aggkind != AGGKIND_NORMAL || agg->aggdirectargs != NIL ||
            agg->aggfilter != NULL || agg->aggdistinct != NIL ||
            agg->aggorder != NIL || agg->aggvariadic ||
            agg->agglevelsup != 0 || agg->aggsplit != AGGSPLIT_SIMPLE)
          return;
        uint8_t aop = 0;
        switch (agg->aggfnoid) {
        case F_COUNT_:
          if (!agg->aggstar)
            return;
          aop = COLL_AGG_COUNT_STAR;
          ci = COLL_COL_STAR;
          jpath[0] = '\0';
          break;
        case F_COUNT_ANY:
          if (agg->aggstar)
            return;
          aop = COLL_AGG_COUNT;
          break;
        case F_SUM_INT4:
        case F_SUM_INT8:
          aop = COLL_AGG_SUM;
          break;
        case F_SUM_FLOAT8:
          aop = COLL_AGG_SUM;
          break;
        case F_MIN_INT8:
        case F_MIN_INT4:
          aop = COLL_AGG_MIN;
          break;
        case F_MIN_FLOAT8:
          aop = COLL_AGG_MIN;
          break;
        case F_MIN_TEXT:
          if (!collation_is_c_or_posix(agg->inputcollid))
            return;
          aop = COLL_AGG_MIN;
          break;
        case F_MAX_INT8:
        case F_MAX_INT4:
          aop = COLL_AGG_MAX;
          break;
        case F_MAX_FLOAT8:
          aop = COLL_AGG_MAX;
          break;
        case F_MAX_TEXT:
          if (!collation_is_c_or_posix(agg->inputcollid))
            return;
          aop = COLL_AGG_MAX;
          break;
        default:
          return;
        }
        if (aop != COLL_AGG_COUNT_STAR) {
          if (list_length(agg->args) != 1)
            return;
          TargetEntry *arg_tle = linitial_node(TargetEntry, agg->args);
          if (arg_tle->resjunk)
            return;
          if (!match_col_or_jsonb_field(arg_tle->expr, input_rel->relid, &m,
                                        false, &ci, jpath, sizeof(jpath), NULL))
            return;
          if (aop == COLL_AGG_COUNT && m.col_types[ci] == COL_TYPE_JSONB &&
              jpath[0] == '\0')
            return;
        }
        out_ops = lappend_int(out_ops, (int)aop);
        out_cols = lappend_int(out_cols, ci);
        out_types = lappend_int(out_types, (int)wtype);
        out_jps = lappend(out_jps, makeString(pstrdup(jpath)));
      } else if (match_col_or_jsonb_field(ex, input_rel->relid, &m, false, &ci,
                                          jpath, sizeof(jpath), NULL)) {
        int match_g = -1;
        for (int g = 0; g < ngroup; g++) {
          if (!group_matched[g] && equal(ex, group_exprs[g])) {
            match_g = g;
            break;
          }
        }
        if (match_g < 0)
          return;
        group_matched[match_g] = true;
        emitted_group_keys++;
        out_ops = lappend_int(out_ops, COLL_AGG_GROUP_KEY);
        out_cols = lappend_int(out_cols, ci);
        out_types = lappend_int(out_types, (int)wtype);
        out_jps = lappend(out_jps, makeString(pstrdup(jpath)));
      } else {
        return;
      }
    }

    if (emitted_group_keys != ngroup)
      return;
    for (int g = 0; g < ngroup; g++) {
      if (!group_matched[g])
        return;
    }

    List *lim_info = list_make5(makeInteger(0), makeInteger(0), makeInteger(0),
                                makeInteger(-1), makeString(pstrdup("")));
    List *priv = list_make5(makeInteger(COLL_UPPER_PLAN_TAG),
                            makeInteger((int)foreigntableid), makeInteger(1),
                            p_cols, p_jp);
    priv = lappend(priv, p_ops);
    priv = lappend(priv, p_rt);
    priv = lappend(priv, out_ops);
    priv = lappend(priv, out_cols);
    priv = lappend(priv, out_types);
    priv = lappend(priv, out_jps);
    priv = lappend(priv, NIL);
    priv = lappend(priv, NIL);
    priv = lappend(priv, NIL);
    priv = lappend(priv, lim_info);
    priv = lappend(priv, p_ex);
    priv = lappend(priv, makeInteger((int)input_rel->relid));

    double rows = parse->groupClause == NIL ? 1.0 : 64.0;
    add_path(output_rel,
             (Path *)create_foreign_upper_path(
                 root, output_rel, agg_target, rows, 5.0,
                 5.0 + rows, NIL, NULL, NIL, priv));
    return;
  }

  if (stage == UPPERREL_ORDERED) {
    if (parse->groupClause != NIL || parse->groupingSets != NIL ||
        parse->distinctClause != NIL || parse->havingQual != NULL ||
        parse->sortClause == NIL)
      return;
    PathTarget *ord_target = output_rel->reltarget;
    if (!ord_target || ord_target->exprs == NIL)
      ord_target = root->upper_targets[UPPERREL_ORDERED];
    if (!ord_target || ord_target->exprs == NIL)
      ord_target = root->upper_targets[UPPERREL_FINAL];
    if (!ord_target || ord_target->exprs == NIL)
      return;
    if (list_length(ord_target->exprs) > COLL_MAX_COLS)
      return;

    col_load_meta_oid(foreigntableid, &m);
    List *p_cols = NIL, *p_jp = NIL, *p_ops = NIL, *p_rt = NIL, *p_ex = NIL;
    if (!extract_pushable_preds(input_rel->baserestrictinfo, input_rel->relid,
                                &m, false, &p_cols, &p_jp, &p_ops, &p_rt, &p_ex,
                                NULL))
      return;

    int64_t lim_count = -1;
    int64_t lim_offset = 0;
    bool has_limit = false;
    if (!parse->hasTargetSRFs &&
        parse->limitOption == LIMIT_OPTION_COUNT && parse->limitCount != NULL) {
      if (eval_const_int64_expr(parse->limitCount, &lim_count) && lim_count > 0)
        has_limit = true;
    }
    if (has_limit && parse->limitOffset != NULL) {
      if (!eval_const_int64_expr(parse->limitOffset, &lim_offset) ||
          lim_offset < 0)
        has_limit = false;
    }
    int64 topk = -1;
    if (has_limit) {
      if (pg_add_s64_overflow((int64)lim_count, (int64)lim_offset, &topk) ||
          topk <= 0 || topk > INT32_MAX) {
        has_limit = false;
        topk = -1;
      }
    }

    /* Case A: Vector top-K ANN pushdown! */
    if (parse->limitOption == LIMIT_OPTION_COUNT && m.vec_col_idx >= 0 &&
        m.col_notnull[m.vec_col_idx] && has_limit &&
        list_length(parse->sortClause) == 1) {
      SortGroupClause *sc = linitial_node(SortGroupClause, parse->sortClause);
      TargetEntry *tle = get_sortgroupclause_tle(sc, parse->targetList);
      bool is_asc = (!sc->nulls_first && get_opcode(sc->sortop) == F_FLOAT8LT);

      Expr *qvec_expr = NULL;
      char metric_str[32];
      if (is_asc && match_vector_distance_expr(tle->expr, input_rel->relid, &m,
                                               &qvec_expr, metric_str,
                                               sizeof(metric_str))) {
        List *out_cols = NIL, *out_types = NIL;
        bool ok = true;
        ListCell *lc;
        foreach (lc, ord_target->exprs) {
          Expr *ex = (Expr *)lfirst(lc);
          if (equal(ex, tle->expr)) {
            out_cols = lappend_int(out_cols, COLL_COL_SCORE);
            out_types = lappend_int(out_types, COL_TYPE_FLOAT8);
          } else if (IsA(ex, Var)) {
            Var *v = (Var *)ex;
            int ci = col_idx_by_attno(&m, v->varattno);
            if ((Index)v->varno != input_rel->relid || v->varlevelsup != 0 ||
                ci < 0) {
              ok = false;
              break;
            }
            out_cols = lappend_int(out_cols, ci);
            out_types = lappend_int(out_types, (int)m.col_types[ci]);
          } else {
            ok = false;
            break;
          }
        }
        if (ok) {
          List *all_ex = list_concat_copy(p_ex, list_make1(qvec_expr));
          uint64_t utopk = (uint64_t)topk;
          List *lim_info = list_make5(
              makeInteger((int)(utopk >> 32)),
              makeInteger((int)(utopk & 0xffffffffULL)), makeInteger(1),
              makeInteger(m.vec_col_idx), makeString(pstrdup(metric_str)));
          List *priv = list_make5(makeInteger(COLL_UPPER_PLAN_TAG),
                                  makeInteger((int)foreigntableid),
                                  makeInteger(2), p_cols, p_jp);
          priv = lappend(priv, p_ops);
          priv = lappend(priv, p_rt);
          priv = lappend(priv, out_cols);
          priv = lappend(priv, NIL);
          priv = lappend(priv, out_types);
          priv = lappend(priv, NIL);
          priv = lappend(priv, NIL);
          priv = lappend(priv, NIL);
          priv = lappend(priv, NIL);
          priv = lappend(priv, lim_info);
          priv = lappend(priv, all_ex);
          priv = lappend(priv, makeInteger((int)input_rel->relid));

          double rows = (double)topk;
          add_path(output_rel,
                   (Path *)create_foreign_upper_path(
                       root, output_rel, ord_target, rows, 1.0,
                       2.0 + rows * 0.1, root->sort_pathkeys, NULL, NIL, priv));
          return;
        }
      }
    }

    /* Case B: Regular ORDER BY (+ optional LIMIT) pushdown */
    if (list_length(parse->sortClause) > 64)
      return;
    List *ord_cols = NIL, *ord_jps = NIL, *ord_flags = NIL;
    ListCell *lc;
    foreach (lc, parse->sortClause) {
      SortGroupClause *sc = lfirst_node(SortGroupClause, lc);
      TargetEntry *tle = get_sortgroupclause_tle(sc, parse->targetList);
      int ci = -1;
      char jpath[128];
      if (!match_col_or_jsonb_field(tle->expr, input_rel->relid, &m, false, &ci,
                                    jpath, sizeof(jpath), NULL))
        return;
      if (m.col_types[ci] == COL_TYPE_BYTEA ||
          m.col_types[ci] == COL_TYPE_FLOAT4ARRAY ||
          m.col_types[ci] == COL_TYPE_FLOAT8 ||
          (m.col_types[ci] == COL_TYPE_JSONB && jpath[0] == '\0'))
        return;
      int oflags = 0;
      Oid sort_fn = get_opcode(sc->sortop);
      switch (sort_fn) {
      case F_INT8LT:
      case F_INT4LT:
      case F_BOOLLT:
        break;
      case F_INT8GT:
      case F_INT4GT:
      case F_BOOLGT:
        oflags |= 0x01;
        break;
      case F_TEXT_LT:
        if (!collation_is_c_or_posix(exprCollation((Node *)tle->expr)))
          return;
        break;
      case F_TEXT_GT:
        if (!collation_is_c_or_posix(exprCollation((Node *)tle->expr)))
          return;
        oflags |= 0x01;
        break;
      default:
        return;
      }
      if (!sc->nulls_first)
        oflags |= 0x02;
      ord_cols = lappend_int(ord_cols, ci);
      ord_jps = lappend(ord_jps, makeString(pstrdup(jpath)));
      ord_flags = lappend_int(ord_flags, oflags);
    }

    List *out_cols = NIL, *out_types = NIL;
    foreach (lc, ord_target->exprs) {
      Expr *ex = (Expr *)lfirst(lc);
      if (!IsA(ex, Var))
        return;
      Var *v = (Var *)ex;
      int ci = col_idx_by_attno(&m, v->varattno);
      if ((Index)v->varno != input_rel->relid || v->varlevelsup != 0 || ci < 0)
        return;
      out_cols = lappend_int(out_cols, ci);
      out_types = lappend_int(out_types, (int)m.col_types[ci]);
    }

    uint64_t utopk = has_limit ? (uint64_t)topk : 0;
    List *lim_info = list_make5(
        makeInteger((int)(utopk >> 32)),
        makeInteger((int)(utopk & 0xffffffffULL)),
        makeInteger(has_limit ? 1 : 0), makeInteger(-1),
        makeString(pstrdup("")));
    List *priv = list_make5(makeInteger(COLL_UPPER_PLAN_TAG),
                            makeInteger((int)foreigntableid), makeInteger(3),
                            p_cols, p_jp);
    priv = lappend(priv, p_ops);
    priv = lappend(priv, p_rt);
    priv = lappend(priv, out_cols);
    priv = lappend(priv, NIL);
    priv = lappend(priv, out_types);
    priv = lappend(priv, NIL);
    priv = lappend(priv, ord_cols);
    priv = lappend(priv, ord_jps);
    priv = lappend(priv, ord_flags);
    priv = lappend(priv, lim_info);
    priv = lappend(priv, p_ex);
    priv = lappend(priv, makeInteger((int)input_rel->relid));

    double rows = has_limit ? (double)topk : input_rel->rows;
    add_path(output_rel,
             (Path *)create_foreign_upper_path(
                 root, output_rel, ord_target, rows, 5.0,
                 5.0 + rows * 0.5, root->sort_pathkeys, NULL, NIL, priv));
  }
}

ForeignScan *col_get_upper_plan(PlannerInfo *root, RelOptInfo *output_rel,
                                ForeignPath *best_path, List *tlist,
                                Plan *outer_plan) {
  List *priv = best_path->fdw_private;
  List *fdw_exprs = (List *)list_nth(priv, 15);
  Index base_rtindex = (Index)intVal(list_nth(priv, 16));
  List *scan_tlist = NIL;
  ListCell *lc;
  AttrNumber resno = 1;
  ForeignScan *fs;
  (void)root;
  (void)output_rel;

  foreach (lc, best_path->path.pathtarget->exprs) {
    scan_tlist = lappend(scan_tlist,
                         makeTargetEntry((Expr *)lfirst(lc), resno++, NULL,
                                         false));
  }
  fs = make_foreignscan(tlist, NIL, 0, fdw_exprs, priv, scan_tlist, NIL,
                        outer_plan);
  fs->fs_relids = bms_make_singleton(base_rtindex);
  fs->fs_base_relids = bms_make_singleton(base_rtindex);
  return fs;
}

/* --- Runtime Scan Execution --- */

typedef struct CollScanState {
  ColTableMeta meta;
  uint32_t handle;
  bool is_upper;
  int mode; /* 0=base scan, 1=AGG, 2=VECTOR_ANN, 3=ORDERED_SCAN */
  int point_mode; /* 0=scan, 1=single pk get, 2=multi pk get */
  Oid pk_rhs_oid;
  List *expr_states;

  bool started;
  bool empty;
  bool point_done;
  int64_t *mg_i64;
  char **mg_str;
  size_t *mg_slen;
  int mg_total;
  int mg_pos;
  bool autocommit_ro;
  bool is_grouped;
  bool synth_empty_agg;
  bool synth_empty_agg_done;
  uint8_t agg_ops[64];
  uint64_t cursor_id;
  bool terminal;
  unsigned char *page_buf;
  size_t page_cap;
  size_t page_len;
  size_t page_off;
  uint32_t page_left;

  int out_ncols;
  uint8_t out_types[COLL_MAX_COLS];
  int out_slot_map[COLL_MAX_COLS];

  char route_name[64];
  uint64_t rows_fetched;
  MemoryContext row_ctx;
} CollScanState;

static void append_eval_pred_lit(WireBuf *wb, Oid rtype, Datum d, bool isnull,
                                 bool *out_always_false) {
  if (isnull) {
    *out_always_false = true;
    wb_u8(wb, COLL_LIT_NONE);
    return;
  }
  switch (rtype) {
  case INT8OID:
    wb_u8(wb, COLL_LIT_INT64);
    wb_u64(wb, (uint64_t)DatumGetInt64(d));
    break;
  case INT4OID:
    wb_u8(wb, COLL_LIT_INT64);
    wb_u64(wb, (uint64_t)(int64_t)DatumGetInt32(d));
    break;
  case FLOAT8OID: {
    double f = DatumGetFloat8(d);
    uint64_t bits;
    memcpy(&bits, &f, 8);
    wb_u8(wb, COLL_LIT_FLOAT64);
    wb_u64(wb, bits);
    break;
  }
  case BOOLOID:
    wb_u8(wb, COLL_LIT_BOOL);
    wb_u8(wb, DatumGetBool(d) ? 1 : 0);
    break;
  case TEXTOID: {
    text *t = DatumGetTextPP(d);
    wb_u8(wb, COLL_LIT_TEXT);
    wb_u32bytes(wb, VARDATA_ANY(t), VARSIZE_ANY_EXHDR(t));
    break;
  }
  default:
    elog(ERROR, "unsupported predicate literal OID %u", rtype);
  }
}

static void build_and_send_query_open(ForeignScanState *node, CollScanState *s,
                                      bool explain_only) {
  ForeignScan *fs = (ForeignScan *)node->ss.ps.plan;
  List *priv = fs->fdw_private;
  ExprContext *ec = node->ss.ps.ps_ExprContext;
  bool always_false = false;

  WireBuf wb;
  wb_init(&wb, 256);
  wb_u8(&wb, COLL_OP_PREFIX);
  wb_u8(&wb, COLL_SUB_QUERY_OPEN);
  wb_u32(&wb, s->handle);

  uint8_t qflags = 0;
  if (!explain_only && IsTransactionBlock())
    qflags |= COLL_QFLAG_EXPLICIT_TXN;
  if (explain_only)
    qflags |= COLL_QFLAG_EXPLAIN_ONLY;
  if (s->mode == 1)
    qflags |= COLL_QFLAG_IS_AGG;
  if (s->mode == 2)
    qflags |= COLL_QFLAG_IS_VECTOR;
  wb_u8(&wb, qflags);

  List *p_cols, *p_jp, *p_ops, *p_rt;
  List *ord_cols = NIL, *ord_jps = NIL, *ord_flags = NIL;
  int64_t limit_val = -1;
  int vec_col_idx = -1;
  const char *vec_metric = "";

  if (!s->is_upper) {
    p_cols = (List *)list_nth(priv, 4);
    p_jp = (List *)list_nth(priv, 5);
    p_ops = (List *)list_nth(priv, 6);
    p_rt = (List *)list_nth(priv, 7);
    List *proj_cols = (List *)list_nth(priv, 8);

    wb_u16(&wb, (uint16_t)list_length(proj_cols));
    ListCell *lc;
    foreach (lc, proj_cols)
      wb_u16(&wb, (uint16_t)lfirst_int(lc));
  } else {
    p_cols = (List *)list_nth(priv, 3);
    p_jp = (List *)list_nth(priv, 4);
    p_ops = (List *)list_nth(priv, 5);
    p_rt = (List *)list_nth(priv, 6);
    List *spec7 = (List *)list_nth(priv, 7);
    List *spec8 = (List *)list_nth(priv, 8);
    List *spec9 = (List *)list_nth(priv, 9);
    List *spec10 = (List *)list_nth(priv, 10);
    ord_cols = (List *)list_nth(priv, 11);
    ord_jps = (List *)list_nth(priv, 12);
    ord_flags = (List *)list_nth(priv, 13);
    List *lim_info = (List *)list_nth(priv, 14);

    if (intVal(list_nth(lim_info, 2)) != 0) {
      uint64_t hi = (uint32_t)intVal(list_nth(lim_info, 0));
      uint64_t lo = (uint32_t)intVal(list_nth(lim_info, 1));
      limit_val = (int64_t)((hi << 32) | lo);
    }
    vec_col_idx = intVal(list_nth(lim_info, 3));
    vec_metric = strVal(list_nth(lim_info, 4));

    if (s->mode == 1) {
      int n = list_length(spec7);
      wb_u16(&wb, (uint16_t)n);
      for (int i = 0; i < n; i++) {
        wb_u8(&wb, (uint8_t)list_nth_int(spec7, i));
        wb_u16(&wb, (uint16_t)list_nth_int(spec8, i));
        wb_u8(&wb, (uint8_t)list_nth_int(spec9, i));
        wb_u16str(&wb, strVal(list_nth(spec10, i)));
      }
    } else {
      int n = list_length(spec7);
      wb_u16(&wb, (uint16_t)n);
      for (int i = 0; i < n; i++)
        wb_u16(&wb, (uint16_t)list_nth_int(spec7, i));
    }
  }

  /* Predicates */
  int npreds = list_length(p_cols);
  wb_u16(&wb, (uint16_t)npreds);
  int expr_idx = 0;
  for (int i = 0; i < npreds; i++) {
    int ci = list_nth_int(p_cols, i);
    const char *jp = strVal(list_nth(p_jp, i));
    uint8_t pop = (uint8_t)list_nth_int(p_ops, i);
    Oid rtype = (Oid)list_nth_int(p_rt, i);
    wb_u16(&wb, (uint16_t)ci);
    wb_u16str(&wb, jp);
    wb_u8(&wb, pop);
    if (pop == COLL_PRED_IS_NULL || pop == COLL_PRED_IS_NOT_NULL) {
      wb_u8(&wb, COLL_LIT_NONE);
    } else if (explain_only) {
      switch (rtype) {
      case INT8OID:
      case INT4OID:
        wb_u8(&wb, COLL_LIT_INT64);
        wb_u64(&wb, 0);
        break;
      case FLOAT8OID:
        wb_u8(&wb, COLL_LIT_FLOAT64);
        wb_u64(&wb, 0);
        break;
      case BOOLOID:
        wb_u8(&wb, COLL_LIT_BOOL);
        wb_u8(&wb, 0);
        break;
      default:
        wb_u8(&wb, COLL_LIT_TEXT);
        wb_u32bytes(&wb, "", 0);
        break;
      }
      expr_idx++;
    } else {
      ExprState *es = (ExprState *)list_nth(s->expr_states, expr_idx++);
      bool isnull = false;
      Datum d = ExecEvalExprSwitchContext(es, ec, &isnull);
      append_eval_pred_lit(&wb, rtype, d, isnull, &always_false);
    }
  }

  /* ORDER BY */
  int nords = list_length(ord_cols);
  wb_u16(&wb, (uint16_t)nords);
  for (int i = 0; i < nords; i++) {
    wb_u16(&wb, (uint16_t)list_nth_int(ord_cols, i));
    wb_u16str(&wb, strVal(list_nth(ord_jps, i)));
    wb_u8(&wb, (uint8_t)list_nth_int(ord_flags, i));
  }

  /* LIMIT / OFFSET */
  wb_u64(&wb, (uint64_t)limit_val);
  wb_u64(&wb, 0);

  /* Optional Vector spec */
  if (s->mode == 2) {
    wb_u16(&wb, (uint16_t)vec_col_idx);
    wb_u16str(&wb, vec_metric);
    wb_u32(&wb, (uint32_t)(limit_val > 0 ? limit_val : 10));
    if (explain_only) {
      wb_u32(&wb, s->meta.vector_dim);
      for (uint32_t k = 0; k < s->meta.vector_dim; k++) {
        float f = (k == 0) ? 1.0f : 0.0f;
        uint32_t bits;
        memcpy(&bits, &f, 4);
        wb_u32(&wb, bits);
      }
    } else {
      ExprState *ves = (ExprState *)list_nth(s->expr_states, expr_idx++);
      bool isnull = false;
      Datum vd = ExecEvalExprSwitchContext(ves, ec, &isnull);
      if (isnull) {
        wb_free(&wb);
        s->empty = true;
        return;
      }
      ArrayType *arr = DatumGetArrayTypeP(vd);
      if (ARR_ELEMTYPE(arr) != FLOAT4OID || ARR_NDIM(arr) != 1 ||
          ARR_HASNULL(arr)) {
        wb_free(&wb);
        ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION),
                        errmsg("TreeDB vector query requires non-null 1-D "
                               "float4[]")));
      }
      int dim = ARR_DIMS(arr)[0];
      if ((uint32_t)dim != s->meta.vector_dim) {
        wb_free(&wb);
        ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION),
                        errmsg("TreeDB vector query dimension %d != table "
                               "vector_dim %u",
                               dim, s->meta.vector_dim)));
      }
      const float *vals = (const float *)ARR_DATA_PTR(arr);
      wb_u32(&wb, (uint32_t)dim);
      for (int k = 0; k < dim; k++) {
        uint32_t bits;
        memcpy(&bits, &vals[k], 4);
        wb_u32(&wb, bits);
      }
    }
    wb_u16str(&wb, treedb_ipc_vector_query_mode ? treedb_ipc_vector_query_mode : "");
    wb_u16str(&wb, treedb_ipc_vector_quant_index ? treedb_ipc_vector_quant_index : "");
    wb_u32(&wb, (uint32_t)(treedb_ipc_vector_rerank_candidates > 0 ? treedb_ipc_vector_rerank_candidates : 0));
  }

  if (always_false && !explain_only) {
    wb_free(&wb);
    if (s->mode == 1 && !s->is_grouped) {
      s->synth_empty_agg = true;
      s->synth_empty_agg_done = false;
      strlcpy(s->route_name, "collection_agg_empty", sizeof(s->route_name));
      return;
    }
    s->empty = true;
    return;
  }

  const unsigned char *resp = NULL;
  size_t resp_len = 0;
  char *err = ipc_raw_call(wb.data, wb.len, &resp, &resp_len);
  wb_free(&wb);
  t_check_coll_err(err);

  const unsigned char *p = resp;
  const unsigned char *end = resp + resp_len;
  uint16_t rlen = rd_u16(&p, end);
  if ((size_t)(end - p) < rlen)
    elog(ERROR, "TreeDB: truncated route name");
  size_t copy_len =
      rlen < sizeof(s->route_name) - 1 ? rlen : sizeof(s->route_name) - 1;
  memcpy(s->route_name, p, copy_len);
  s->route_name[copy_len] = '\0';
  p += rlen;

  if (explain_only)
    return;

  s->cursor_id = rd_u64(&p, end);
  uint32_t rflags = rd_u32(&p, end);
  s->terminal = (rflags & (1U << 31)) != 0;
  s->page_left = rflags & 0x7fffffffU;

  size_t rem = (size_t)(end - p);
  if (rem > 0) {
    if (rem > s->page_cap) {
      MemoryContext old = MemoryContextSwitchTo(node->ss.ps.state->es_query_cxt);
      if (s->page_buf) {
        pfree(s->page_buf);
        s->page_buf = NULL;
        s->page_cap = 0;
      }
      s->page_buf = (unsigned char *)palloc(rem);
      s->page_cap = rem;
      MemoryContextSwitchTo(old);
    }
    memcpy(s->page_buf, p, rem);
  }
  s->page_len = rem;
  s->page_off = 0;
}

void col_begin_scan(ForeignScanState *node, int eflags) {
  ForeignScan *fs = (ForeignScan *)node->ss.ps.plan;
  List *priv = fs->fdw_private;
  CollScanState *s = (CollScanState *)palloc0(sizeof(*s));
  node->fdw_state = s;

  s->is_upper = col_is_upper_plan(priv);
  Oid ft_oid = (Oid)intVal(list_nth(priv, 1));
  col_load_meta_oid(ft_oid, &s->meta);

  if (!s->is_upper) {
    s->mode = 0;
    s->point_mode = intVal(list_nth(priv, 2));
    s->pk_rhs_oid = (Oid)intVal(list_nth(priv, 3));
    List *proj = (List *)list_nth(priv, 8);
    s->out_ncols = list_length(proj);
    if (s->out_ncols < 0 || s->out_ncols > COLL_MAX_COLS)
      elog(ERROR, "TreeDB: output column count %d exceeds limit %d",
           s->out_ncols, COLL_MAX_COLS);
    for (int i = 0; i < s->out_ncols; i++) {
      int ci = list_nth_int(proj, i);
      if (ci < 0 || ci >= s->meta.ncols)
        elog(ERROR, "TreeDB: invalid projected column index %d", ci);
      s->out_types[i] = s->meta.col_types[ci];
      s->out_slot_map[i] = s->meta.attnos[ci] - 1;
    }
    if (s->point_mode == 1)
      strlcpy(s->route_name, "collection_point", sizeof(s->route_name));
    else if (s->point_mode == 2)
      strlcpy(s->route_name, "collection_multi_point", sizeof(s->route_name));
  } else {
    s->mode = intVal(list_nth(priv, 2));
    List *types = (List *)list_nth(priv, 9);
    s->out_ncols = list_length(types);
    if (s->out_ncols < 0 || s->out_ncols > COLL_MAX_COLS)
      elog(ERROR, "TreeDB: output column count %d exceeds limit %d",
           s->out_ncols, COLL_MAX_COLS);
    for (int i = 0; i < s->out_ncols; i++) {
      s->out_types[i] = (uint8_t)list_nth_int(types, i);
      s->out_slot_map[i] = i;
    }
    if (s->mode == 1) {
      List *ops = (List *)list_nth(priv, 7);
      if (s->out_ncols > 64 || list_length(ops) != s->out_ncols)
        elog(ERROR, "TreeDB: invalid aggregate spec count %d", s->out_ncols);
      for (int i = 0; i < s->out_ncols; i++) {
        s->agg_ops[i] = (uint8_t)list_nth_int(ops, i);
        if (s->agg_ops[i] == COLL_AGG_GROUP_KEY)
          s->is_grouped = true;
      }
    }
  }

  if (eflags & EXEC_FLAG_EXPLAIN_ONLY)
    return;

  t_check_estate(node->ss.ps.state);
  {
    EState *es = node->ss.ps.state;
    s->autocommit_ro = (s->point_mode == 1 || s->point_mode == 2) && !IsTransactionBlock() &&
                       !coll_xact_active && !coll_xact_writes &&
                       GetCurrentTransactionNestLevel() == 1 &&
                       es != NULL && es->es_plannedstmt != NULL &&
                       es->es_plannedstmt->commandType == CMD_SELECT &&
                       !es->es_plannedstmt->hasModifyingCTE &&
                       list_length(es->es_plannedstmt->rtable) == 1;
  }
  s->handle = col_ensure_open_ex(&s->meta, false, false, s->autocommit_ro);
  s->expr_states = ExecInitExprList(fs->fdw_exprs, &node->ss.ps);
  s->row_ctx = AllocSetContextCreate(node->ss.ps.state->es_query_cxt,
                                     "TreeDB coll row", ALLOCSET_SMALL_SIZES);
}

static bool col_fetch_next_page(ForeignScanState *node, CollScanState *s) {
  if (s->terminal || s->cursor_id == 0)
    return false;
  WireBuf wb;
  wb_init(&wb, 16);
  wb_u8(&wb, COLL_OP_PREFIX);
  wb_u8(&wb, COLL_SUB_QUERY_NEXT);
  wb_u64(&wb, s->cursor_id);
  const unsigned char *resp = NULL;
  size_t resp_len = 0;
  char *err = ipc_raw_call(wb.data, wb.len, &resp, &resp_len);
  wb_free(&wb);
  t_check_coll_err(err);

  const unsigned char *p = resp;
  const unsigned char *end = resp + resp_len;
  uint32_t rflags = rd_u32(&p, end);
  s->terminal = (rflags & (1U << 31)) != 0;
  s->page_left = rflags & 0x7fffffffU;
  if (s->terminal)
    s->cursor_id = 0;

  size_t rem = (size_t)(end - p);
  if (rem > 0) {
    if (rem > s->page_cap) {
      MemoryContext old = MemoryContextSwitchTo(node->ss.ps.state->es_query_cxt);
      if (s->page_buf) {
        pfree(s->page_buf);
        s->page_buf = NULL;
        s->page_cap = 0;
      }
      s->page_buf = (unsigned char *)palloc(rem);
      s->page_cap = rem;
      MemoryContextSwitchTo(old);
    }
    memcpy(s->page_buf, p, rem);
  }
  s->page_len = rem;
  s->page_off = 0;
  return s->page_left > 0;
}


static int cmp_i64_asc(const void *a, const void *b) {
  int64_t va = *(const int64_t *)a;
  int64_t vb = *(const int64_t *)b;
  return (va > vb) - (va < vb);
}

typedef struct {
  char *s;
  size_t len;
} MgStrSlice;

static int cmp_str_slice_asc(const void *a, const void *b) {
  const MgStrSlice *sa = (const MgStrSlice *)a;
  const MgStrSlice *sb = (const MgStrSlice *)b;
  size_t m = sa->len < sb->len ? sa->len : sb->len;
  int c = m > 0 ? memcmp(sa->s, sb->s, m) : 0;
  if (c != 0)
    return c;
  return (sa->len > sb->len) - (sa->len < sb->len);
}

static void col_free_multiget(CollScanState *s) {
  if (s->mg_i64) {
    pfree(s->mg_i64);
    s->mg_i64 = NULL;
  }
  if (s->mg_str) {
    for (int i = 0; i < s->mg_total; i++) {
      if (s->mg_str[i])
        pfree(s->mg_str[i]);
    }
    pfree(s->mg_str);
    s->mg_str = NULL;
  }
  if (s->mg_slen) {
    pfree(s->mg_slen);
    s->mg_slen = NULL;
  }
  s->mg_total = 0;
  s->mg_pos = 0;
}

static void col_init_multiget_keys(ForeignScanState *node, CollScanState *s) {
  ExprState *es = (ExprState *)linitial(s->expr_states);
  bool isnull = false;
  Datum d = ExecEvalExprSwitchContext(es, node->ss.ps.ps_ExprContext, &isnull);
  if (isnull) {
    s->empty = true;
    return;
  }
  ArrayType *arr = DatumGetArrayTypeP(d);
  Oid elem_oid = ARR_ELEMTYPE(arr);
  int16 elmlen;
  bool elmbyval;
  char elmalign;
  get_typlenbyvalalign(elem_oid, &elmlen, &elmbyval, &elmalign);
  Datum *elems = NULL;
  bool *nulls = NULL;
  int nelems = 0;
  deconstruct_array(arr, elem_oid, elmlen, elmbyval, elmalign, &elems, &nulls,
                    &nelems);
  if (nelems <= 0) {
    if (elems)
      pfree(elems);
    if (nulls)
      pfree(nulls);
    if ((Pointer)arr != DatumGetPointer(d))
      pfree(arr);
    s->empty = true;
    return;
  }

  MemoryContext old = MemoryContextSwitchTo(node->ss.ps.state->es_query_cxt);
  uint8_t pk_t = s->meta.col_types[s->meta.pk_idx];
  if (pk_t == COL_TYPE_INT8 || pk_t == COL_TYPE_INT4) {
    int64_t *vals = (int64_t *)palloc(sizeof(int64_t) * (size_t)nelems);
    int n = 0;
    for (int i = 0; i < nelems; i++) {
      if (nulls[i])
        continue;
      int64_t v = (elem_oid == INT4OID) ? (int64_t)DatumGetInt32(elems[i])
                                        : (int64_t)DatumGetInt64(elems[i]);
      if (pk_t == COL_TYPE_INT4 && (v < PG_INT32_MIN || v > PG_INT32_MAX))
        continue;
      vals[n++] = v;
    }
    if (n > 1)
      qsort(vals, (size_t)n, sizeof(int64_t), cmp_i64_asc);
    int u = 0;
    for (int i = 0; i < n; i++) {
      if (u == 0 || vals[i] != vals[u - 1])
        vals[u++] = vals[i];
    }
    if (u == 0) {
      pfree(vals);
      s->empty = true;
    } else {
      s->mg_i64 = vals;
      s->mg_total = u;
      s->mg_pos = 0;
    }
  } else if (pk_t == COL_TYPE_TEXT) {
    MgStrSlice *slices = (MgStrSlice *)palloc(sizeof(MgStrSlice) * (size_t)nelems);
    int n = 0;
    for (int i = 0; i < nelems; i++) {
      if (nulls[i])
        continue;
      text *tx = DatumGetTextPP(elems[i]);
      size_t slen = (size_t)VARSIZE_ANY_EXHDR(tx);
      if (slen == 0)
        continue;
      char *cp = (char *)palloc(slen);
      memcpy(cp, VARDATA_ANY(tx), slen);
      slices[n].s = cp;
      slices[n].len = slen;
      n++;
    }
    if (n > 1)
      qsort(slices, (size_t)n, sizeof(MgStrSlice), cmp_str_slice_asc);
    if (n == 0) {
      pfree(slices);
      s->empty = true;
    } else {
      s->mg_str = (char **)palloc(sizeof(char *) * (size_t)n);
      s->mg_slen = (size_t *)palloc(sizeof(size_t) * (size_t)n);
      int u = 0;
      for (int i = 0; i < n; i++) {
        if (u > 0 && slices[i].len == s->mg_slen[u - 1] &&
            memcmp(slices[i].s, s->mg_str[u - 1], slices[i].len) == 0) {
          pfree(slices[i].s);
          continue;
        }
        s->mg_str[u] = slices[i].s;
        s->mg_slen[u] = slices[i].len;
        u++;
      }
      pfree(slices);
      s->mg_total = u;
      s->mg_pos = 0;
    }
  } else {
    s->empty = true;
  }
  MemoryContextSwitchTo(old);

  pfree(elems);
  pfree(nulls);
  if ((Pointer)arr != DatumGetPointer(d))
    pfree(arr);

  /* If multi-get spans more than one IPC chunk (either >4096 keys or >2 MiB of
   * encoded text keys), disable autocommit_ro and pin a statement-wide read
   * version so all chunks observe a single consistent database snapshot. */
  if (!s->empty && s->autocommit_ro) {
    bool multi_chunk = (s->mg_total > 4096);
    if (!multi_chunk && pk_t != COL_TYPE_INT8 && pk_t != COL_TYPE_INT4) {
      size_t total_bytes = 32;
      for (int i = 0; i < s->mg_total; i++) {
        size_t kl = s->mg_slen[i];
        if (kl > (size_t)(2 * 1024 * 1024) ||
            total_bytes + 4 + kl > (size_t)(2 * 1024 * 1024)) {
          multi_chunk = true;
          break;
        }
        total_bytes += 4 + kl;
      }
    }
    if (multi_chunk) {
      s->autocommit_ro = false;
      s->handle = col_ensure_open_ex(&s->meta, false, false, false);
    }
  }
}

static bool col_fetch_next_multiget_chunk(ForeignScanState *node,
                                          CollScanState *s) {
  const size_t max_chunk_bytes = 2 * 1024 * 1024;
  const size_t max_single_key_bytes = 3 * 1024 * 1024;
  uint8_t pk_t = s->meta.col_types[s->meta.pk_idx];

  /* Skip any impossible text key exceeding the IPC frame budget (cannot exist
   * in TreeDB because inserts are bounded by the same 4 MiB IPC frame limit). */
  if (pk_t != COL_TYPE_INT8 && pk_t != COL_TYPE_INT4) {
    while (s->mg_pos < s->mg_total && s->mg_slen[s->mg_pos] > max_single_key_bytes)
      s->mg_pos++;
  }
  if (s->mg_pos >= s->mg_total)
    return false;

  int chunk = 0;
  size_t est_bytes = 32;
  if (pk_t == COL_TYPE_INT8 || pk_t == COL_TYPE_INT4) {
    chunk = s->mg_total - s->mg_pos;
    if (chunk > 4096)
      chunk = 4096;
    est_bytes += (size_t)chunk * 8;
  } else {
    while (s->mg_pos + chunk < s->mg_total && chunk < 4096) {
      size_t kl = s->mg_slen[s->mg_pos + chunk];
      if (kl > max_single_key_bytes)
        break;
      if (chunk > 0 && est_bytes + 4 + kl > max_chunk_bytes)
        break;
      est_bytes += 4 + kl;
      chunk++;
    }
  }

  WireBuf wb;
  wb_init(&wb, est_bytes + 32);
  wb_u8(&wb, COLL_OP_PREFIX);
  wb_u8(&wb, COLL_SUB_MULTI_GET);
  wb_u32(&wb, s->handle);
  wb_u8(&wb, s->autocommit_ro
                 ? COLL_FLAG_AUTOCOMMIT_RO
                 : (IsTransactionBlock() ? COLL_FLAG_EXPLICIT_TXN : 0));
  wb_u32(&wb, (uint32_t)chunk);
  for (int i = 0; i < chunk; i++) {
    int idx = s->mg_pos + i;
    if (pk_t == COL_TYPE_INT8 || pk_t == COL_TYPE_INT4) {
      wb_u64(&wb, (uint64_t)s->mg_i64[idx]);
    } else {
      wb_u32bytes(&wb, s->mg_str[idx], s->mg_slen[idx]);
    }
  }
  wb_u64(&wb, 0);
  s->mg_pos += chunk;

  const unsigned char *resp = NULL;
  size_t resp_len = 0;
  char *err = ipc_raw_call(wb.data, wb.len, &resp, &resp_len);
  wb_free(&wb);
  t_check_coll_err(err);

  const unsigned char *p = resp;
  const unsigned char *end = resp + resp_len;
  s->cursor_id = rd_u64(&p, end);
  uint32_t rflags = rd_u32(&p, end);
  s->terminal = (rflags & (1U << 31)) != 0;
  s->page_left = rflags & 0x7fffffffU;
  if (s->terminal)
    s->cursor_id = 0;

  size_t rem = (size_t)(end - p);
  if (rem > 0) {
    if (rem > s->page_cap) {
      MemoryContext old = MemoryContextSwitchTo(node->ss.ps.state->es_query_cxt);
      if (s->page_buf) {
        pfree(s->page_buf);
        s->page_buf = NULL;
        s->page_cap = 0;
      }
      s->page_buf = (unsigned char *)palloc(rem);
      s->page_cap = rem;
      MemoryContextSwitchTo(old);
    }
    memcpy(s->page_buf, p, rem);
  }
  s->page_len = rem;
  s->page_off = 0;
  return true;
}

TupleTableSlot *col_iterate_scan(ForeignScanState *node) {
  CollScanState *s = (CollScanState *)node->fdw_state;
  TupleTableSlot *out = node->ss.ss_ScanTupleSlot;
  t_check_estate(node->ss.ps.state);
  ExecClearTuple(out);

  if (s->point_mode == 1) {
    if (s->point_done)
      return out;
    s->point_done = true;

    ExprState *es = (ExprState *)linitial(s->expr_states);
    bool isnull = false;
    Datum d = ExecEvalExprSwitchContext(es, node->ss.ps.ps_ExprContext, &isnull);
    if (isnull)
      return out;

    WireBuf wb;
    wb_init(&wb, 64);
    wb_u8(&wb, COLL_OP_PREFIX);
    wb_u8(&wb, COLL_SUB_GET);
    wb_u32(&wb, s->handle);
    wb_u8(&wb, s->autocommit_ro ? COLL_FLAG_AUTOCOMMIT_RO : (IsTransactionBlock() ? COLL_FLAG_EXPLICIT_TXN : 0));
    uint8_t pk_t = s->meta.col_types[s->meta.pk_idx];
    if (pk_t == COL_TYPE_INT8 && s->pk_rhs_oid == INT4OID)
      wb_u64(&wb, (uint64_t)(int64_t)DatumGetInt32(d));
    else if (pk_t == COL_TYPE_INT4 && s->pk_rhs_oid == INT8OID)
      wb_u64(&wb, (uint64_t)DatumGetInt64(d));
    else
      encode_pk_datum(&wb, pk_t, d, false);
    wb_u64(&wb, 0);

    const unsigned char *resp = NULL;
    size_t resp_len = 0;
    char *err = ipc_raw_call(wb.data, wb.len, &resp, &resp_len);
    wb_free(&wb);
    t_check_coll_err(err);
    if (resp_len < 1 || resp[0] == 0)
      return out;

    MemoryContextReset(s->row_ctx);
    MemoryContext old = MemoryContextSwitchTo(s->row_ctx);
    const unsigned char *p = resp + 1;
    decode_wire_row_into_slot(&p, resp + resp_len, s->out_ncols, s->out_types,
                              s->out_slot_map, out);
    MemoryContextSwitchTo(old);
    ExecStoreVirtualTuple(out);
    s->rows_fetched++;
    return out;
  }

  if (s->point_mode == 2) {
    if (!s->started) {
      s->started = true;
      col_init_multiget_keys(node, s);
    }
    if (s->empty)
      return out;
    while (s->page_left == 0) {
      if (s->cursor_id != 0 && !s->terminal) {
        if (col_fetch_next_page(node, s))
          break;
      }
      if (!col_fetch_next_multiget_chunk(node, s))
        return out;
    }
    MemoryContextReset(s->row_ctx);
    MemoryContext old = MemoryContextSwitchTo(s->row_ctx);
    const unsigned char *p = s->page_buf + s->page_off;
    decode_wire_row_into_slot(&p, s->page_buf + s->page_len, s->out_ncols,
                              s->out_types, s->out_slot_map, out);
    MemoryContextSwitchTo(old);
    s->page_off = (size_t)(p - s->page_buf);
    s->page_left--;
    ExecStoreVirtualTuple(out);
    s->rows_fetched++;
    return out;
  }

  if (!s->started) {
    s->started = true;
    build_and_send_query_open(node, s, false);
  }
  if (s->synth_empty_agg) {
    if (s->synth_empty_agg_done)
      return out;
    s->synth_empty_agg_done = true;
    int natts = out->tts_tupleDescriptor->natts;
    for (int i = 0; i < natts; i++) {
      out->tts_values[i] = (Datum)0;
      out->tts_isnull[i] = true;
    }
    for (int i = 0; i < s->out_ncols; i++) {
      int attidx = s->out_slot_map[i];
      if (attidx >= 0 && attidx < natts &&
          (s->agg_ops[i] == COLL_AGG_COUNT_STAR ||
           s->agg_ops[i] == COLL_AGG_COUNT)) {
        out->tts_values[attidx] = Int64GetDatum(0);
        out->tts_isnull[attidx] = false;
      }
    }
    ExecStoreVirtualTuple(out);
    s->rows_fetched++;
    return out;
  }
  if (s->empty)
    return out;

  while (s->page_left == 0) {
    if (!col_fetch_next_page(node, s))
      return out;
  }

  MemoryContextReset(s->row_ctx);
  MemoryContext old = MemoryContextSwitchTo(s->row_ctx);
  const unsigned char *p = s->page_buf + s->page_off;
  decode_wire_row_into_slot(&p, s->page_buf + s->page_len, s->out_ncols,
                            s->out_types, s->out_slot_map, out);
  MemoryContextSwitchTo(old);
  s->page_off = (size_t)(p - s->page_buf);
  s->page_left--;
  ExecStoreVirtualTuple(out);
  s->rows_fetched++;
  return out;
}

static void col_close_cursor(CollScanState *s) {
  if (s->cursor_id != 0) {
    if (ipc_is_connected()) {
      WireBuf wb;
      wb_init(&wb, 16);
      wb_u8(&wb, COLL_OP_PREFIX);
      wb_u8(&wb, COLL_SUB_QUERY_CLOSE);
      wb_u64(&wb, s->cursor_id);
      char *err = ipc_raw_call(wb.data, wb.len, NULL, NULL);
      wb_free(&wb);
      if (err)
        free(err);
    }
    s->cursor_id = 0;
  }
  if (s->page_buf) {
    pfree(s->page_buf);
    s->page_buf = NULL;
  }
  s->page_cap = 0;
  s->page_len = 0;
  s->page_off = 0;
  s->page_left = 0;
  s->terminal = false;
}

void col_rescan(ForeignScanState *node) {
  CollScanState *s = (CollScanState *)node->fdw_state;
  if (!s)
    return;
  col_close_cursor(s);
  col_free_multiget(s);
  s->started = false;
  s->empty = false;
  s->point_done = false;
  s->synth_empty_agg = false;
  s->synth_empty_agg_done = false;
}

void col_end_scan(ForeignScanState *node) {
  CollScanState *s = (CollScanState *)node->fdw_state;
  if (!s)
    return;
  col_close_cursor(s);
  col_free_multiget(s);
  if (s->row_ctx) {
    MemoryContextDelete(s->row_ctx);
    s->row_ctx = NULL;
  }
}

void col_explain_scan(ForeignScanState *node, ExplainState *es) {
  CollScanState *s = (CollScanState *)node->fdw_state;
  if (!s)
    return;

  if (!s->route_name[0]) {
    if (s->point_mode == 1) {
      strlcpy(s->route_name, "collection_point", sizeof(s->route_name));
    } else if (s->point_mode == 2) {
      strlcpy(s->route_name, "collection_multi_point", sizeof(s->route_name));
    } else {
      s->handle = col_ensure_open(&s->meta, false, true);
      if (s->handle != 0) {
        build_and_send_query_open(node, s, true);
      } else {
        const char *fallback =
            s->mode == 1 ? "plan_only_agg (collection not yet initialized)"
            : s->mode == 2
                ? "plan_only_vector_ann (collection not yet initialized)"
                : "plan_only (collection not yet initialized)";
        strlcpy(s->route_name, fallback, sizeof(s->route_name));
      }
    }
  }

  ExplainPropertyText("TreeDB engine", t_engine_name(s->meta.engine), es);
  ExplainPropertyText("TreeDB route",
                      s->route_name[0] ? s->route_name : "collection_scan", es);
  if (es->analyze)
    ExplainPropertyUInteger("TreeDB rows fetched", NULL, s->rows_fetched, es);
}

/* --- DML (INSERT / COPY / UPDATE / DELETE) --- */

typedef struct CollModifyState {
  TreeEngineKind engine;
  ColTableMeta meta;
  uint32_t handle;
  AttrNumber pk_junk_attr;
  bool batch_writes;
  uint64_t updated_mask;
  WireBuf batch_buf;
  uint32_t batch_count;
} CollModifyState;

static void col_flush_mod_batch(CollModifyState *ms) {
  if (ms->batch_count == 0)
    return;
  uint32_t n = ms->batch_count;
  ms->batch_buf.data[7] = (unsigned char)(n & 0xff);
  ms->batch_buf.data[8] = (unsigned char)((n >> 8) & 0xff);
  ms->batch_buf.data[9] = (unsigned char)((n >> 16) & 0xff);
  ms->batch_buf.data[10] = (unsigned char)((n >> 24) & 0xff);

  char *err = ipc_raw_call(ms->batch_buf.data, ms->batch_buf.len, NULL, NULL);
  ms->batch_count = 0;
  ms->batch_buf.len = 11;
  t_check_coll_err(err);
}

static void col_init_mod_batch(CollModifyState *ms) {
  wb_init(&ms->batch_buf, 4096);
  wb_u8(&ms->batch_buf, COLL_OP_PREFIX);
  wb_u8(&ms->batch_buf, COLL_SUB_MUT_BATCH);
  wb_u32(&ms->batch_buf, ms->handle);
  wb_u8(&ms->batch_buf, IsTransactionBlock() ? COLL_FLAG_EXPLICIT_TXN : 0);
  wb_u32(&ms->batch_buf, 0);
  ms->batch_count = 0;
}

void col_add_update_targets(PlannerInfo *root, Index rtindex,
                            RangeTblEntry *target_rte,
                            Relation target_relation) {
  ColTableMeta m;
  (void)target_rte;
  col_load_meta(target_relation, &m);
  Var *pk = makeVar(rtindex, m.attnos[m.pk_idx], m.col_oids[m.pk_idx], -1,
                    InvalidOid, 0);
  add_row_identity_var(root, pk, rtindex, "treedb_coll_pk");
}

List *col_plan_modify(PlannerInfo *root, ModifyTable *plan,
                      Index resultRelation, int subplan_index) {
  (void)resultRelation;
  (void)subplan_index;
  if ((plan->operation == CMD_UPDATE || plan->operation == CMD_DELETE) &&
      list_length(root->parse->jointree->fromlist) > 1)
    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("TreeDB UPDATE FROM and DELETE USING are unsupported")));
  if (plan->onConflictAction != ONCONFLICT_NONE)
    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("ON CONFLICT is unsupported on TreeDB foreign tables")));
  return NIL;
}

void col_begin_modify(ModifyTableState *mtstate, ResultRelInfo *rinfo,
                      List *fdw_private, int subplan_index, int eflags) {
  ListCell *lc;
  int foreign_refs = 0;
  (void)fdw_private;
  (void)subplan_index;

  foreach (lc, mtstate->ps.state->es_plannedstmt->rtable) {
    RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
    if (rte->rtekind == RTE_RELATION && rte->relkind == RELKIND_FOREIGN_TABLE)
      foreign_refs++;
  }
  if (foreign_refs > 1)
    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("additional foreign-table references in a TreeDB modifying "
                    "statement are unsupported")));

  CollModifyState *ms = (CollModifyState *)palloc0(sizeof(*ms));
  col_load_meta(rinfo->ri_RelationDesc, &ms->meta);
  ms->engine = ms->meta.engine;
  rinfo->ri_FdwState = ms;

  if (eflags & EXEC_FLAG_EXPLAIN_ONLY)
    return;

  if (mtstate->operation == CMD_DELETE && IsTransactionBlock() &&
      (((ModifyTable *)mtstate->ps.plan)->returningLists != NIL ||
       rinfo->ri_projectReturning != NULL))
    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("TreeDB DELETE ... RETURNING is unsupported inside an "
                    "explicit transaction block")));

  t_check_nested_writer(mtstate->ps.state);
  ms->handle = col_ensure_open(&ms->meta, true, false);
  t_enter_writer(mtstate->ps.state);

  if (mtstate->operation == CMD_UPDATE || mtstate->operation == CMD_DELETE) {
    ms->pk_junk_attr = ExecFindJunkAttributeInTlist(
        outerPlanState(mtstate)->plan->targetlist, "treedb_coll_pk");
    if (!AttributeNumberIsValid(ms->pk_junk_attr))
      elog(ERROR, "TreeDB collection row identity is missing");
    ms->batch_writes =
        (((ModifyTable *)mtstate->ps.plan)->returningLists == NIL) &&
        (rinfo->ri_projectReturning == NULL) &&
        (rinfo->ri_RelationDesc->trigdesc == NULL ||
         rinfo->ri_RelationDesc->trigdesc->numtriggers == 0);
    if (mtstate->operation == CMD_UPDATE && ms->meta.ncols <= 64 &&
        (rinfo->ri_RelationDesc->trigdesc == NULL ||
         rinfo->ri_RelationDesc->trigdesc->numtriggers == 0)) {
      Bitmapset *ucols = ExecGetUpdatedCols(rinfo, mtstate->ps.state);
      Bitmapset *ecols = ExecGetExtraUpdatedCols(rinfo, mtstate->ps.state);
      if (ucols != NULL || ecols != NULL) {
        uint64_t umask = 0;
        for (int i = 0; i < ms->meta.ncols; i++) {
          int bit = ms->meta.attnos[i] - FirstLowInvalidHeapAttributeNumber;
          if (bms_is_member(bit, ucols) || bms_is_member(bit, ecols))
            umask |= (1ULL << i);
        }
        ms->updated_mask = umask;
      }
    }
    if (ms->batch_writes)
      col_init_mod_batch(ms);
  }
}

void col_begin_direct_insert(ModifyTableState *mtstate, ResultRelInfo *rinfo) {
  if (rinfo->ri_RootResultRelInfo)
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("TreeDB foreign partition routing is unsupported")));
  t_check_nested_writer(mtstate->ps.state);
  CollModifyState *ms = (CollModifyState *)palloc0(sizeof(*ms));
  col_load_meta(rinfo->ri_RelationDesc, &ms->meta);
  ms->engine = ms->meta.engine;
  ms->handle = col_ensure_open(&ms->meta, true, false);
  t_enter_writer(mtstate->ps.state);
  rinfo->ri_FdwState = ms;
}

TupleTableSlot *col_exec_insert(EState *estate, ResultRelInfo *rinfo,
                                TupleTableSlot *slot,
                                TupleTableSlot *planSlot) {
  CollModifyState *ms = (CollModifyState *)rinfo->ri_FdwState;
  (void)estate;
  (void)planSlot;
  WireBuf wb;
  wb_init(&wb, 256);
  wb_u8(&wb, COLL_OP_PREFIX);
  wb_u8(&wb, COLL_SUB_MUT_BATCH);
  wb_u32(&wb, ms->handle);
  wb_u8(&wb, IsTransactionBlock() ? COLL_FLAG_EXPLICIT_TXN : 0);
  wb_u32(&wb, 1);
  wb_u8(&wb, COLL_MUT_INSERT);
  encode_slot_row(&wb, &ms->meta, slot);
  char *err = ipc_raw_call(wb.data, wb.len, NULL, NULL);
  wb_free(&wb);
  t_check_coll_err(err);
  return slot;
}

int col_batch_size(ResultRelInfo *rinfo) {
  (void)rinfo;
  return COLL_MUT_BATCH_LIMIT_ROWS;
}

TupleTableSlot **col_exec_batch_insert(EState *estate, ResultRelInfo *rinfo,
                                       TupleTableSlot **slots,
                                       TupleTableSlot **planSlots,
                                       int *numSlots) {
  CollModifyState *ms = (CollModifyState *)rinfo->ri_FdwState;
  int total = *numSlots;
  (void)estate;
  (void)planSlots;
  if (total <= 0)
    return slots;

  WireBuf wb;
  wb_init(&wb, 4096);
  int idx = 0;
  while (idx < total) {
    wb.len = 0;
    wb_u8(&wb, COLL_OP_PREFIX);
    wb_u8(&wb, COLL_SUB_MUT_BATCH);
    wb_u32(&wb, ms->handle);
    wb_u8(&wb, IsTransactionBlock() ? COLL_FLAG_EXPLICIT_TXN : 0);
    wb_u32(&wb, 0);
    uint32_t count = 0;
    while (idx < total) {
      size_t before = wb.len;
      wb_u8(&wb, COLL_MUT_INSERT);
      encode_slot_row(&wb, &ms->meta, slots[idx]);
      if (count > 0 && wb.len > COLL_MUT_BATCH_LIMIT_BYTES) {
        wb.len = before;
        break;
      }
      count++;
      idx++;
    }
    wb.data[7] = (unsigned char)(count & 0xff);
    wb.data[8] = (unsigned char)((count >> 8) & 0xff);
    wb.data[9] = (unsigned char)((count >> 16) & 0xff);
    wb.data[10] = (unsigned char)((count >> 24) & 0xff);
    char *err = ipc_raw_call(wb.data, wb.len, NULL, NULL);
    if (err) {
      wb_free(&wb);
      t_check_coll_err(err);
    }
  }
  wb_free(&wb);
  return slots;
}

TupleTableSlot *col_exec_update(EState *estate, ResultRelInfo *rinfo,
                                TupleTableSlot *slot,
                                TupleTableSlot *planSlot) {
  CollModifyState *ms = (CollModifyState *)rinfo->ri_FdwState;
  (void)estate;
  bool isnull = false;
  Datum old_pk = ExecGetJunkAttribute(planSlot, ms->pk_junk_attr, &isnull);
  uint8_t pk_t = ms->meta.col_types[ms->meta.pk_idx];

  slot_getallattrs(slot);
  int pk_attidx = ms->meta.attnos[ms->meta.pk_idx] - 1;
  if (isnull || slot->tts_isnull[pk_attidx])
    ereport(ERROR, (errcode(ERRCODE_NOT_NULL_VIOLATION),
                    errmsg("TreeDB primary key column cannot be NULL")));
  bool pk_same = false;
  if (pk_t == COL_TYPE_INT8)
    pk_same = (DatumGetInt64(old_pk) == DatumGetInt64(slot->tts_values[pk_attidx]));
  else if (pk_t == COL_TYPE_INT4)
    pk_same = (DatumGetInt32(old_pk) == DatumGetInt32(slot->tts_values[pk_attidx]));
  else if (pk_t == COL_TYPE_TEXT) {
    Datum new_pk = slot->tts_values[pk_attidx];
    text *ot = DatumGetTextPP(old_pk);
    text *nt = DatumGetTextPP(new_pk);
    size_t ol = VARSIZE_ANY_EXHDR(ot);
    size_t nl = VARSIZE_ANY_EXHDR(nt);
    pk_same = (ol == nl && memcmp(VARDATA_ANY(ot), VARDATA_ANY(nt), ol) == 0);
    if ((Pointer)ot != DatumGetPointer(old_pk))
      pfree(ot);
    if ((Pointer)nt != DatumGetPointer(new_pk))
      pfree(nt);
  }
  if (!pk_same)
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("TreeDB primary key updates are unsupported")));

  if (ms->batch_writes) {
    size_t before = ms->batch_buf.len;
    wb_u8(&ms->batch_buf, COLL_MUT_UPDATE);
    encode_pk_datum(&ms->batch_buf, pk_t, old_pk, isnull);
    wb_u64(&ms->batch_buf, ms->updated_mask);
    encode_slot_row(&ms->batch_buf, &ms->meta, slot);
    if (ms->batch_count > 0 &&
        ms->batch_buf.len > COLL_MUT_BATCH_LIMIT_BYTES) {
      ms->batch_buf.len = before;
      col_flush_mod_batch(ms);
      wb_u8(&ms->batch_buf, COLL_MUT_UPDATE);
      encode_pk_datum(&ms->batch_buf, pk_t, old_pk, isnull);
      wb_u64(&ms->batch_buf, ms->updated_mask);
      encode_slot_row(&ms->batch_buf, &ms->meta, slot);
    }
    ms->batch_count++;
    if (ms->batch_count >= COLL_MUT_BATCH_LIMIT_ROWS ||
        ms->batch_buf.len >= COLL_MUT_BATCH_LIMIT_BYTES)
      col_flush_mod_batch(ms);
    return slot;
  }

  WireBuf wb;
  wb_init(&wb, 256);
  wb_u8(&wb, COLL_OP_PREFIX);
  wb_u8(&wb, COLL_SUB_MUT_BATCH);
  wb_u32(&wb, ms->handle);
  wb_u8(&wb, IsTransactionBlock() ? COLL_FLAG_EXPLICIT_TXN : 0);
  wb_u32(&wb, 1);
  wb_u8(&wb, COLL_MUT_UPDATE);
  encode_pk_datum(&wb, pk_t, old_pk, isnull);
  wb_u64(&wb, ms->updated_mask);
  encode_slot_row(&wb, &ms->meta, slot);
  char *err = ipc_raw_call(wb.data, wb.len, NULL, NULL);
  wb_free(&wb);
  t_check_coll_err(err);
  return slot;
}

TupleTableSlot *col_exec_delete(EState *estate, ResultRelInfo *rinfo,
                                TupleTableSlot *slot,
                                TupleTableSlot *planSlot) {
  CollModifyState *ms = (CollModifyState *)rinfo->ri_FdwState;
  bool isnull = false;
  Datum old_pk = ExecGetJunkAttribute(planSlot, ms->pk_junk_attr, &isnull);
  uint8_t pk_t = ms->meta.col_types[ms->meta.pk_idx];

  if (rinfo->ri_projectReturning) {
    WireBuf gb;
    wb_init(&gb, 64);
    wb_u8(&gb, COLL_OP_PREFIX);
    wb_u8(&gb, COLL_SUB_GET);
    wb_u32(&gb, ms->handle);
    wb_u8(&gb, (IsTransactionBlock() ? COLL_FLAG_EXPLICIT_TXN : 0) |
                   COLL_FLAG_DELETE_RETURNING);
    encode_pk_datum(&gb, pk_t, old_pk, isnull);
    wb_u64(&gb, 0);
    const unsigned char *resp = NULL;
    size_t resp_len = 0;
    char *gerr = ipc_raw_call(gb.data, gb.len, &resp, &resp_len);
    wb_free(&gb);
    t_check_coll_err(gerr);
    if (resp_len < 1 || resp[0] == 0)
      elog(ERROR, "TreeDB delete target disappeared");
    int slot_map[COLL_MAX_COLS];
    for (int i = 0; i < ms->meta.ncols; i++)
      slot_map[i] = ms->meta.attnos[i] - 1;
    MemoryContext old = MemoryContextSwitchTo(GetPerTupleMemoryContext(estate));
    const unsigned char *p = resp + 1;
    decode_wire_row_into_slot(&p, resp + resp_len, ms->meta.ncols,
                              ms->meta.col_types, slot_map, slot);
    MemoryContextSwitchTo(old);
    ExecStoreVirtualTuple(slot);
  }

  if (ms->batch_writes) {
    size_t before = ms->batch_buf.len;
    wb_u8(&ms->batch_buf, COLL_MUT_DELETE);
    encode_pk_datum(&ms->batch_buf, pk_t, old_pk, isnull);
    if (ms->batch_count > 0 &&
        ms->batch_buf.len > COLL_MUT_BATCH_LIMIT_BYTES) {
      ms->batch_buf.len = before;
      col_flush_mod_batch(ms);
      wb_u8(&ms->batch_buf, COLL_MUT_DELETE);
      encode_pk_datum(&ms->batch_buf, pk_t, old_pk, isnull);
    }
    ms->batch_count++;
    if (ms->batch_count >= COLL_MUT_BATCH_LIMIT_ROWS ||
        ms->batch_buf.len >= COLL_MUT_BATCH_LIMIT_BYTES)
      col_flush_mod_batch(ms);
    return slot;
  }

  WireBuf wb;
  wb_init(&wb, 64);
  wb_u8(&wb, COLL_OP_PREFIX);
  wb_u8(&wb, COLL_SUB_MUT_BATCH);
  wb_u32(&wb, ms->handle);
  wb_u8(&wb, IsTransactionBlock() ? COLL_FLAG_EXPLICIT_TXN : 0);
  wb_u32(&wb, 1);
  wb_u8(&wb, COLL_MUT_DELETE);
  encode_pk_datum(&wb, pk_t, old_pk, isnull);
  char *err = ipc_raw_call(wb.data, wb.len, NULL, NULL);
  wb_free(&wb);
  t_check_coll_err(err);
  return slot;
}

void col_end_modify(EState *estate, ResultRelInfo *rinfo) {
  CollModifyState *ms = (CollModifyState *)rinfo->ri_FdwState;
  if (ms && ms->batch_writes) {
    col_flush_mod_batch(ms);
    wb_free(&ms->batch_buf);
    ms->batch_writes = false;
  }
  t_leave_writer(estate);
}

void col_end_direct_insert(EState *estate, ResultRelInfo *rinfo) {
  (void)rinfo;
  t_leave_writer(estate);
}

void col_explain_modify(ModifyTableState *mtstate, ResultRelInfo *rinfo,
                        List *fdw_private, int subplan_index,
                        ExplainState *es) {
  CollModifyState *ms = (CollModifyState *)rinfo->ri_FdwState;
  (void)mtstate;
  (void)fdw_private;
  (void)subplan_index;
  if (ms)
    ExplainPropertyText("TreeDB engine", t_engine_name(ms->meta.engine), es);
}

Datum treedb_rebuild_vector_index(PG_FUNCTION_ARGS) {
  Oid relid = PG_GETARG_OID(0);
  if (XactReadOnly)
    ereport(ERROR, (errcode(ERRCODE_READ_ONLY_SQL_TRANSACTION),
                    errmsg("cannot rebuild TreeDB vector index in a read-only transaction")));

  Relation rel = table_open(relid, AccessShareLock);
  if (rel->rd_rel->relkind != RELKIND_FOREIGN_TABLE) {
    table_close(rel, AccessShareLock);
    ereport(ERROR, (errcode(ERRCODE_WRONG_OBJECT_TYPE),
                    errmsg("treedb_rebuild_vector_index requires a TreeDB foreign table")));
  }
  if (!object_ownercheck(RelationRelationId, relid, GetUserId()) &&
      pg_class_aclcheck(relid, GetUserId(), ACL_UPDATE) != ACLCHECK_OK) {
    table_close(rel, AccessShareLock);
    aclcheck_error(ACLCHECK_NO_PRIV, OBJECT_FOREIGN_TABLE, get_rel_name(relid));
  }
  ForeignTable *ft = GetForeignTable(relid);
  ForeignServer *fs = GetForeignServer(ft->serverid);
  ForeignDataWrapper *fdw = GetForeignDataWrapper(fs->fdwid);
  if (strcmp(fdw->fdwname, "treedb_ipc") != 0) {
    table_close(rel, AccessShareLock);
    ereport(ERROR, (errcode(ERRCODE_WRONG_OBJECT_TYPE),
                    errmsg("treedb_rebuild_vector_index requires a treedb_ipc foreign table")));
  }

  ColTableMeta m;
  col_load_meta(rel, &m);
  table_close(rel, AccessShareLock);

  if (m.engine == TREE_ENGINE_KV || m.vec_col_idx < 0)
    ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("table has no TreeDB vector index")));

  uint32_t handle = col_ensure_open(&m, false, false);
  WireBuf wb;
  wb_init(&wb, 16);
  wb_u8(&wb, COLL_OP_PREFIX);
  wb_u8(&wb, COLL_SUB_REBUILD_VECTOR);
  wb_u32(&wb, handle);
  const unsigned char *resp = NULL;
  size_t resp_len = 0;
  char *err = ipc_raw_call(wb.data, wb.len, &resp, &resp_len);
  wb_free(&wb);
  t_check_coll_err(err);
  PG_RETURN_VOID();
}
