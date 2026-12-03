#include "postgres.h"
#include "miscadmin.h"
#include "storage/latch.h"
#include "utils/wait_event.h"
#include "utils/rel.h"
#include "utils/builtins.h"
#include "pgfdw.h"
#include <unistd.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/un.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <errno.h>
#include <stdlib.h>
#include <limits.h>
#include <time.h>
static bool timing = false;
static uint64_t sends, recvs, waits, send_ns, recv_ns, wait_ns;
static uint64_t now_ns(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (uint64_t)ts.tv_sec * 1000000000ULL + ts.tv_nsec;
}
#define MAXFRAME (2 << 20)
static int fd = -1;
static uint64_t seq;
bool ipc_oneshot_hint;
static bool active = false, busy = false, oneshot = false, is_echo = false,
            point_retry = false;
static int64_t retry_key;
static unsigned char *buf, *packed;
static size_t capbuf, cappacked, bodylen;
typedef struct IpcPage {
  uint64_t id;
  unsigned char *b;
  size_t n, off, allocation;
  uint32_t left;
  bool terminal;
  struct IpcPage *next;
} IpcPage;
static IpcPage *pages;
static uint32_t u32(const unsigned char *p) {
  return ((uint32_t)p[0]) | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) |
         ((uint32_t)p[3] << 24);
}
static uint64_t u64(const unsigned char *p) {
  return u32(p) | ((uint64_t)u32(p + 4) << 32);
}
static void w32(unsigned char *p, uint32_t n) {
  for (int i = 0; i < 4; i++)
    p[i] = n >> (8 * i);
}
static void w64(unsigned char *p, uint64_t n) {
  w32(p, n);
  w32(p + 4, n >> 32);
}
static void pages_free(void) {
  while (pages) {
    IpcPage *p = pages;
    pages = p->next;
    free(p->b);
    free(p);
  }
}
static void drop(void) {
  if (fd >= 0)
    close(fd);
  fd = -1;
  active = false;
  busy = false;
  oneshot = false;
  point_retry = false;
  seq = 0;
  pages_free();
}
static bool grow(unsigned char **b, size_t *cap, size_t n) {
  if (n <= *cap)
    return true;
  size_t sz = Max(n, 256);
  void *q = realloc(*b, sz);
  if (!q)
    return false;
  *b = q;
  *cap = sz;
  return true;
}
static bool ioall(unsigned char *p, size_t n, bool wr) {
  while (n) {
    uint64_t tick = timing ? now_ns() : 0;
    ssize_t z = wr ? send(fd, p, n, MSG_NOSIGNAL) : recv(fd, p, n, 0);
    if (timing) {
      if (wr) {
        sends++;
        send_ns += now_ns() - tick;
      } else {
        recvs++;
        recv_ns += now_ns() - tick;
      }
    }
    if (z > 0) {
      p += z;
      n -= z;
      continue;
    }
    if (z < 0 && errno == EINTR) {
      CHECK_FOR_INTERRUPTS();
      continue;
    }
    if (z < 0 && (errno == EWOULDBLOCK || errno == EAGAIN)) {
      uint64_t tick2 = timing ? now_ns() : 0;
      int r = WaitLatchOrSocket(
          MyLatch,
          WL_LATCH_SET | (wr ? WL_SOCKET_WRITEABLE : WL_SOCKET_READABLE) |
              WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
          fd, 5000, PG_WAIT_EXTENSION);
      if (timing) {
        waits++;
        wait_ns += now_ns() - tick2;
      }
      if (r & WL_LATCH_SET) {
        ResetLatch(MyLatch);
        CHECK_FOR_INTERRUPTS();
      }
      if (r & WL_TIMEOUT)
        return false;
      continue;
    }
    return false;
  }
  return true;
}
static char *frame(int typ, const void *data, size_t n) {
  unsigned char h[40] = {0};
  char *fail = NULL;
  if (fd < 0 || n > MAXFRAME - 40)
    return strdup("IPC not connected or oversized frame");
  uint64_t q = ++seq;
  memcpy(h, "TDB1", 4);
  h[4] = 40;
  h[6] = 1;
  h[8] = 1;
  h[10] = typ;
  w64(h + 16, 1);
  w64(h + 24, q);
  w64(h + 32, n);
  busy = true;
  PG_TRY();
  {
    /* One write for a full header+small payload; larger batches use a single
     * gathered write when possible. */
    struct iovec v[2] = {{h, 40}, {(void *)data, n}};
    struct msghdr m = {0};
    m.msg_iov = v;
    m.msg_iovlen = 2;
    uint64_t tick = timing ? now_ns() : 0;
    ssize_t z = sendmsg(fd, &m, MSG_NOSIGNAL);
    if (timing) {
      sends++;
      send_ns += now_ns() - tick;
    }
    if (z < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK))
      z = 0;
    if (z < 0 || (z < 40 && !ioall(h + Max(z, 0), 40 - Max(z, 0), true)) ||
        ((size_t)Max(z - 40, 0) < n &&
         !ioall((unsigned char *)data + Max(z - 40, 0), n - Max(z - 40, 0),
                true)) ||
        !ioall(h, 40, false)) {
      fail = strdup("IPC connection lost (commit outcome unknown if commit was "
                    "in flight)");
    } else if (memcmp(h, "TDB1", 4) || h[4] != 40 || h[5] || h[6] != 1 ||
               h[7] || h[8] != 1 || h[9] || h[11] || u32(h + 12) ||
               u64(h + 16) != 1 || u64(h + 24) != q ||
               u64(h + 32) > MAXFRAME - 40) {
      fail = strdup("invalid response header");
    } else {
      bodylen = u64(h + 32);
      if (!grow(&buf, &capbuf, bodylen + 1) || !ioall(buf, bodylen, false))
        fail = strdup("truncated or oversized response");
      else if (h[10] == 6) {
        buf[bodylen] = 0;
        fail = strdup((char *)buf);
      } else if (h[10] != (typ == 1 ? 2 : typ == 8 ? 9 : 4))
        fail = strdup("wrong response type");
    }
  }
  PG_CATCH();
  {
    drop();
    PG_RE_THROW();
  }
  PG_END_TRY();
  busy = false;
  if (fail)
    drop();
  return fail;
}
static char *dial(void) {
  const char *a = getenv("FDWIPC_ADDR"), *token = getenv("FDWIPC_SECRET");
  if (!a || !token || strlen(token) != 64)
    return strdup("private IPC endpoint is not configured");
  int rc;
  if (a[0] == '/') {
    struct sockaddr_un un = {.sun_family = AF_UNIX};
    if (strlen(a) >= sizeof(un.sun_path))
      return strdup("socket path too long");
    strcpy(un.sun_path, a);
    fd = socket(AF_UNIX, SOCK_STREAM, 0);
    rc = fd < 0 ? -1 : connect(fd, (void *)&un, sizeof(un));
  } else {
    char *end;
    long port = strtol(a, &end, 10);
    if (*end || port <= 0 || port > 65535)
      return strdup("invalid loopback port");
    struct sockaddr_in t = {.sin_family = AF_INET,
                            .sin_addr = {htonl(INADDR_LOOPBACK)},
                            .sin_port = htons(port)};
    fd = socket(AF_INET, SOCK_STREAM, 0);
    rc = fd < 0 ? -1 : connect(fd, (void *)&t, sizeof(t));
    if (fd >= 0) {
      int on = 1;
      if (setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on)) < 0) {
        drop();
        return strdup("TCP_NODELAY unavailable");
      }
    }
  }
  if (rc < 0 || fcntl(fd, F_SETFL, O_NONBLOCK) < 0) {
    drop();
    return strdup("could not connect to private owner");
  }
  fcntl(fd, F_SETFD, FD_CLOEXEC);
  seq = 0;
  unsigned char auth[72];
  memcpy(auth, "FDWTXN01", 8);
  memcpy(auth + 8, token, 64);
  char *e = frame(1, auth, 72);
  if (!e && (bodylen != 8 || memcmp(buf, "FDWTXN01", 8))) {
    drop();
    return strdup("private capability not negotiated");
  }
  return e;
}
char *fdw_open(char *path, int w, int *locked) {
  *locked = 0;
  if (active)
    return strdup("duplicate OPEN");
  if (fd < 0) {
    char *e = dial();
    if (e)
      return e;
  }
  oneshot = !w && ipc_oneshot_hint;
  is_echo = !strcmp(path, "echo");
  point_retry = false;
  if (oneshot) {
    active = true;
    return NULL;
  }
  unsigned char d[64] = {'B'};
  size_t n = strlen(path);
  if (n > 48)
    return strdup("invalid store");
  memcpy(d + 1, path, n);
  char *e = frame(3, d, n + 1);
  if (!e)
    active = true;
  return e;
}
char *fdw_begin_write(void) {
  return oneshot ? strdup("one-shot point cannot be upgraded") : NULL;
}
char *fdw_end(int commit, int retain) {
  if (!active || busy) {
    if (busy)
      drop();
    return NULL;
  }
  if (oneshot) {
    active = false;
    oneshot = false;
    point_retry = false;
    return NULL;
  }
  unsigned char op = commit ? 'C' : 'A';
  char *e = frame(3, &op, 1);
  active = false;
  pages_free();
  return e;
}
void fdw_timing(int64_t *o, int64_t *b, int64_t *t, int64_t *e, int64_t *c) {
  *o = *b = *t = *e = *c = 0;
}
static char *unpack(const unsigned char *s, size_t len, int *present,
                    int64_t *id, int64_t *b, void *dst, size_t cap, size_t *n,
                    size_t *consume) {
  *present = 0;
  *consume = 0;
  if (!len)
    return NULL;
  if (len < 20 || u32(s + 16) > len - 20)
    return strdup("bad packed row");
  *id = u64(s);
  *b = u64(s + 8);
  *n = u32(s + 16);
  if (*n <= cap) {
    memcpy(dst, s + 20, *n);
    *consume = 20 + *n;
  }
  *present = 1;
  return NULL;
}
char *fdw_point(int64_t id, int committed, int *present, int64_t *b, void *p,
                size_t c, size_t *n) {
  unsigned char q[9] = {oneshot ? (is_echo ? 'H' : 'G') : 'P'};
  w64(q + 1, id);
  char *e = NULL;
  if (!point_retry || retry_key != id) {
    e = frame(3, q, 9);
    if (e)
      return e;
  }
  int64_t got = 0;
  size_t consume;
  e = unpack(buf, bodylen, present, &got, b, p, c, n, &consume);
  point_retry = !e && *present && *n > c;
  retry_key = id;
  if (!e && *present && got != id)
    return strdup("point key mismatch");
  return e;
}
static char *take_page(IpcPage *p, size_t off) {
  if (bodylen < off + 4)
    return strdup("bad row page");
  unsigned char *old = p->b;
  p->b = buf;
  buf = old;
  size_t oldcap = p->allocation;
  p->allocation = capbuf;
  capbuf = oldcap;
  p->n = bodylen;
  uint32_t flags = u32(p->b + off);
  p->left = flags & 0x7fffffff;
  p->terminal = (flags >> 31) != 0;
  p->off = off + 4;
  if (p->left > 128)
    return strdup("oversized row count");
  return NULL;
}
char *fdw_scan_open(int kind, int empty, int committed, int64_t lo, int64_t hi,
                    uint64_t *out) {
  unsigned char q[18] = {'R', kind};
  w64(q + 2, lo);
  w64(q + 10, hi);
  char *e = frame(3, q, 18);
  if (e)
    return e;
  if (bodylen < 12)
    return strdup("bad first cursor page");
  IpcPage *x = calloc(1, sizeof(*x));
  if (!x)
    return strdup("insufficient page memory");
  *out = x->id = u64(buf);
  x->next = pages;
  pages = x;
  return take_page(x, 8);
}
char *ipc_composite(int64_t bucket, int64_t lo, int64_t hi, uint64_t *out) {
  unsigned char q[25] = {'D'};
  w64(q + 1, bucket);
  w64(q + 9, lo);
  w64(q + 17, hi);
  char *e = frame(3, q, 25);
  if (e)
    return e;
  if (bodylen < 12)
    return strdup("bad first cursor page");
  IpcPage *x = calloc(1, sizeof(*x));
  if (!x)
    return strdup("insufficient page memory");
  *out = x->id = u64(buf);
  x->next = pages;
  pages = x;
  return take_page(x, 8);
}
void fdw_scan_close(uint64_t id) {
  IpcPage **pp = &pages;
  while (*pp && (*pp)->id != id)
    pp = &(*pp)->next;
  if (!*pp)
    return;
  IpcPage *p = *pp;
  *pp = p->next;
  bool done = p->terminal;
  free(p->b);
  free(p);
  if (done)
    return;
  unsigned char q[9] = {'X'};
  w64(q + 1, id);
  char *e = frame(3, q, 9);
  if (e)
    t_check(e, ERRCODE_FDW_ERROR);
}
char *fdw_next(uint64_t id, int *present, int64_t *rid, int64_t *b, void *dst,
               size_t cap, size_t *n) {
  IpcPage *p = pages;
  while (p && p->id != id)
    p = p->next;
  if (!p)
    return strdup("no live cursor");
  if (!p->left) {
    if (p->terminal) {
      *present = 0;
      return NULL;
    }
    unsigned char q[9] = {'N'};
    w64(q + 1, id);
    char *e = frame(3, q, 9);
    if (e)
      return e;
    e = take_page(p, 0);
    if (e)
      return e;
    if (!p->left) {
      *present = 0;
      return NULL;
    }
  }
  size_t used;
  char *e =
      unpack(p->b + p->off, p->n - p->off, present, rid, b, dst, cap, n, &used);
  if (!e && !*present)
    return strdup("truncated row");
  if (!e && used) {
    p->off += used;
    p->left--;
  }
  return e;
}
static size_t addrow(unsigned char *q, int op, int64_t id, int64_t bucket,
                     void *p, int n) {
  q[0] = op;
  w64(q + 1, id);
  w64(q + 9, bucket);
  w32(q + 17, n);
  if (n)
    memcpy(q + 21, p, n);
  return 21 + n;
}
char *fdw_mutate(int op, int64_t id, int64_t bucket, void *p, int n, int *dup) {
  *dup = 0;
  if (n < 0 || n > (1 << 20) || !grow(&packed, &cappacked, 26 + n))
    return strdup("write buffer too large");
  packed[0] = 'M';
  w32(packed + 1, 1);
  size_t z = addrow(packed + 5, op, id, bucket, p, n);
  char *e = frame(3, packed, 5 + z);
  if (e)
    *dup = !strcmp(e, "duplicate TreeDB id");
  return e;
}
static void flushrows(int count, size_t bytes) {
  packed[0] = 'M';
  w32(packed + 1, count);
  char *e = frame(3, packed, bytes);
  t_check(e, e && !strcmp(e, "duplicate TreeDB id") ? ERRCODE_UNIQUE_VIOLATION
                                                    : ERRCODE_FDW_ERROR);
}
void ipc_batch_insert(TupleTableSlot **slots, int n) {
  size_t used = 5;
  int count = 0;
  for (int i = 0; i < n; i++) {
    TupleTableSlot *s = slots[i];
    slot_getallattrs(s);
    if (s->tts_isnull[0] || s->tts_isnull[1] || s->tts_isnull[2])
      elog(ERROR, "NULL in IPC row");
    bytea *v = DatumGetByteaPP(s->tts_values[2]);
    size_t len = VARSIZE_ANY_EXHDR(v);
    if (len > (1 << 20))
      elog(ERROR, "payload > 1 MiB");
    if (count && (used + 21 + len > (256 << 10) || count >= 128)) {
      flushrows(count, used);
      used = 5;
      count = 0;
    }
    if (!grow(&packed, &cappacked, used + 21 + len))
      elog(ERROR, "IPC batch allocation failed");
    used += addrow(packed + used, 1, DatumGetInt64(s->tts_values[0]),
                   DatumGetInt64(s->tts_values[1]), VARDATA_ANY(v), len);
    count++;
  }
  if (count)
    flushrows(count, used);
}
/* Exact-shape C-only microbenchmark; not part of the proposed FDW public API.
 */
PG_FUNCTION_INFO_V1(treedb_ipc_probe);
Datum treedb_ipc_probe(PG_FUNCTION_ARGS) {
  int n = PG_GETARG_INT32(0), trips = PG_GETARG_INT32(1);
  if (n < 1 || n > 10000 || (trips != 1 && trips != 3) || active)
    elog(ERROR, "invalid probe");
  if (fd < 0)
    t_check(dial(), ERRCODE_FDW_ERROR);
  int nd = -1;
  socklen_t ndlen = sizeof(nd);
  getsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nd, &ndlen);
  unsigned char b[] = {'B', 'e', 'c', 'h', 'o'}, p[9] = {'H'}, a[] = {'A'};
  uint64_t start = now_ns();
  sends = recvs = waits = send_ns = recv_ns = wait_ns = 0;
  PG_TRY();
  {
    timing = true;
    for (int i = 0; i < n; i++) {
      if (trips == 3)
        t_check(frame(3, b, 5), ERRCODE_FDW_ERROR);
      p[0] = (trips == 3 ? 'P' : 'H');
      w64(p + 1, i);
      t_check(frame(3, p, 9), ERRCODE_FDW_ERROR);
      if (bodylen != 148 || u64(buf) != (uint64_t)i)
        elog(ERROR, "wrong calibration response");
      if (trips == 3)
        t_check(frame(3, a, 1), ERRCODE_FDW_ERROR);
    }
  }
  PG_FINALLY();
  { timing = false; }
  PG_END_TRY();
  uint64_t elapsed = now_ns() - start;
  PG_RETURN_TEXT_P(cstring_to_text(
      psprintf("{\"ops\":%d,\"trips\":%d,\"nodelay\":%d,\"elapsed_ns\":%llu,"
               "\"send_calls\":%llu,\"recv_calls\":%llu,\"wait_calls\":%llu,"
               "\"send_ns\":%llu,\"recv_ns\":%llu,\"wait_ns\":%llu}",
               n, trips, nd, (unsigned long long)elapsed,
               (unsigned long long)sends, (unsigned long long)recvs,
               (unsigned long long)waits, (unsigned long long)send_ns,
               (unsigned long long)recv_ns, (unsigned long long)wait_ns)));
}
