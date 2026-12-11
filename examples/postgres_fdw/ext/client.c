#include "postgres.h"
#include "miscadmin.h"
#include "storage/latch.h"
#include "utils/memutils.h"
#include "utils/builtins.h"
#include "utils/rel.h"
#include "utils/wait_event.h"
#include "pgfdw.h"
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <stdlib.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <time.h>
#include <unistd.h>

#define MAXFRAME (4 << 20)
#define RXBUF_INIT (64 << 10)
#define MAX_CACHED_PAGES 4
#define MAX_RETAIN_PAGE_BUF (1536 << 10)
#define MUT_BATCH_MAX_ROWS 256
#define MUT_BATCH_MAX_BYTES (512 << 10)

static bool timing = false;
static uint64_t sends, recvs, waits, send_ns, recv_ns, wait_ns;

static uint64_t now_ns(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (uint64_t)ts.tv_sec * 1000000000ULL + ts.tv_nsec;
}

int treedb_ipc_rpc_timeout_ms = 60000;
static int rpc_timeout_override_ms = 0;

static inline int current_rpc_timeout_ms(void) {
  return rpc_timeout_override_ms > 0 ? rpc_timeout_override_ms
                                     : treedb_ipc_rpc_timeout_ms;
}

static int fd = -1;
static WaitEventSet *rd_wes;
static uint64_t seq;
static uint64_t conn_gen = 1;
static uint64_t next_local_cursor;
static bool active = false, busy = false, oneshot = false, is_echo = false,
            pending_begin = false, has_mutated = false, point_retry = false;
static int64_t retry_key;
static bool retry_omit_payload;

/* Persistent read-ahead buffer so TDB1 header + body arrive in 1 recv() syscall. */
static unsigned char *rxbuf;
static size_t rxcap, rxpos, rxlen;

/* Reusable response body and write-pack buffers. */
static unsigned char *buf, *packed;
static size_t capbuf, cappacked, bodylen;

/* Bounded mutation write buffer for UPDATE/DELETE batching. */
static bool mut_buf_enabled = false;
static int mut_buf_count = 0;
static size_t mut_buf_bytes = 5;

typedef struct IpcPage {
  uint64_t local_id;
  uint64_t server_id;
  unsigned char *b;
  size_t n, off, allocation;
  uint32_t left;
  bool terminal;
  bool omit_payload;
  struct IpcPage *next;
} IpcPage;

static IpcPage *pages;
static IpcPage *free_pages;
static int free_pages_count;

/* Track open server-side paginated aggregate cursors so aborting a one-shot
 * query mid-scan closes them cleanly via 'X' and never leaks a Snapshot. */
static uint64_t open_agg_cursors[16];
static int open_agg_cursor_count = 0;

static void track_agg_cursor(uint64_t cid) {
  if (!cid)
    return;
  for (int i = 0; i < open_agg_cursor_count; i++)
    if (open_agg_cursors[i] == cid)
      return;
  if (open_agg_cursor_count < 16)
    open_agg_cursors[open_agg_cursor_count++] = cid;
}

static void untrack_agg_cursor(uint64_t cid) {
  for (int i = 0; i < open_agg_cursor_count; i++) {
    if (open_agg_cursors[i] == cid) {
      open_agg_cursors[i] = open_agg_cursors[--open_agg_cursor_count];
      return;
    }
  }
}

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

static IpcPage *alloc_page(void) {
  if (free_pages) {
    IpcPage *p = free_pages;
    free_pages = p->next;
    free_pages_count--;
    p->next = NULL;
    p->local_id = 0;
    p->server_id = 0;
    p->n = 0;
    p->off = 0;
    p->left = 0;
    p->terminal = false;
    p->omit_payload = false;
    return p;
  }
  return calloc(1, sizeof(IpcPage));
}

static void recycle_page(IpcPage *p) {
  if (p->b && !buf && p->allocation <= MAX_RETAIN_PAGE_BUF) {
    buf = p->b;
    capbuf = p->allocation;
    p->b = NULL;
    p->allocation = 0;
  }
  if (free_pages_count < MAX_CACHED_PAGES &&
      p->allocation <= MAX_RETAIN_PAGE_BUF) {
    p->next = free_pages;
    free_pages = p;
    free_pages_count++;
    return;
  }
  free(p->b);
  free(p);
}

static void free_page_pool(void) {
  while (free_pages) {
    IpcPage *p = free_pages;
    free_pages = p->next;
    free(p->b);
    free(p);
  }
  free_pages_count = 0;
}

static void pages_release_all(bool destroy_pool) {
  while (pages) {
    IpcPage *p = pages;
    pages = p->next;
    if (destroy_pool) {
      free(p->b);
      free(p);
    } else {
      recycle_page(p);
    }
  }
  if (destroy_pool)
    free_page_pool();
}

/* CRITICAL: on any EINTR/query cancel/timeout/error, close fd AND reset
 * rxpos = rxlen = 0 so a partial response stream is NEVER reused. */
static void drop(void) {
  if (rd_wes) {
    FreeWaitEventSet(rd_wes);
    rd_wes = NULL;
  }
  if (fd >= 0)
    close(fd);
  fd = -1;
  conn_gen++;
  rxpos = 0;
  rxlen = 0;
  active = false;
  busy = false;
  oneshot = false;
  pending_begin = false;
  has_mutated = false;
  point_retry = false;
  mut_buf_enabled = false;
  mut_buf_count = 0;
  mut_buf_bytes = 5;
  seq = 0;
  open_agg_cursor_count = 0;
  pages_release_all(true);
}

static bool grow(unsigned char **b, size_t *cap, size_t n) {
  if (n <= *cap)
    return true;
  size_t sz = *cap ? *cap : 256;
  while (sz < n)
    sz = sz > (SIZE_MAX / 2) ? n : sz * 2;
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
          fd, current_rpc_timeout_ms(), PG_WAIT_EXTENSION);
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

static bool wait_readable(void) {
  uint64_t tick2 = timing ? now_ns() : 0;
  int r = 0;
  if (rd_wes) {
    WaitEvent ev;
    int got = WaitEventSetWait(rd_wes, current_rpc_timeout_ms(), &ev, 1, PG_WAIT_EXTENSION);
    r = got == 0 ? WL_TIMEOUT : (int)ev.events;
  } else {
    r = WaitLatchOrSocket(
        MyLatch,
        WL_LATCH_SET | WL_SOCKET_READABLE | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
        fd, current_rpc_timeout_ms(), PG_WAIT_EXTENSION);
  }
  if (timing) {
    waits++;
    wait_ns += now_ns() - tick2;
  }
  if (r & WL_LATCH_SET) {
    ResetLatch(MyLatch);
    CHECK_FOR_INTERRUPTS();
  }
  return (r & WL_TIMEOUT) == 0;
}

/* Buffered read using rxbuf so header + body arrive in 1 recv() syscall. */
static bool rx_read(unsigned char *dst, size_t n, bool wait_first) {
  if (rxlen > rxpos) {
    size_t avail = rxlen - rxpos;
    size_t take = Min(avail, n);
    memcpy(dst, rxbuf + rxpos, take);
    rxpos += take;
    dst += take;
    n -= take;
    if (rxpos == rxlen)
      rxpos = rxlen = 0;
  }
  if (!n)
    return true;
  if (!rxbuf && !grow(&rxbuf, &rxcap, RXBUF_INIT))
    return false;
  if (n >= rxcap)
    return ioall(dst, n, false);
  while (n) {
    if (wait_first) {
      wait_first = false;
      if (!wait_readable())
        return false;
    }
    uint64_t tick = timing ? now_ns() : 0;
    ssize_t z = recv(fd, rxbuf, rxcap, 0);
    if (timing) {
      recvs++;
      recv_ns += now_ns() - tick;
    }
    if (z > 0) {
      size_t got = (size_t)z;
      size_t take = Min(got, n);
      memcpy(dst, rxbuf, take);
      dst += take;
      n -= take;
      if (got > take) {
        rxpos = take;
        rxlen = got;
      }
      continue;
    }
    if (z < 0 && errno == EINTR) {
      CHECK_FOR_INTERRUPTS();
      continue;
    }
    if (z < 0 && (errno == EWOULDBLOCK || errno == EAGAIN)) {
      if (!wait_readable())
        return false;
      continue;
    }
    return false;
  }
  return true;
}

static char *frame(int typ, const void *data, size_t n) {
  unsigned char h[40] = {0};
  char *volatile fail = NULL;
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
        !rx_read(h, 40, true)) {
      fail = strdup("IPC connection lost (commit outcome unknown if commit was "
                    "in flight)");
    } else if (memcmp(h, "TDB1", 4) || h[4] != 40 || h[5] || h[6] != 1 ||
               h[7] || h[8] != 1 || h[9] || h[11] || u32(h + 12) ||
               u64(h + 16) != 1 || u64(h + 24) != q ||
               u64(h + 32) > MAXFRAME - 40) {
      fail = strdup("invalid response header");
    } else {
      bodylen = u64(h + 32);
      if (!grow(&buf, &capbuf, bodylen + 1) ||
          (bodylen > 0 && !rx_read(buf, bodylen, false)))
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
  int volatile sock = -1;
  int rc = -1;
  if (a[0] == '/') {
    struct sockaddr_un un = {.sun_family = AF_UNIX};
    if (strlen(a) >= sizeof(un.sun_path))
      return strdup("socket path too long");
    strcpy(un.sun_path, a);
    sock = socket(AF_UNIX, SOCK_STREAM, 0);
    rc = sock < 0 ? -1 : connect(sock, (void *)&un, sizeof(un));
  } else {
    char *end;
    long port = strtol(a, &end, 10);
    if (*end || port <= 0 || port > 65535)
      return strdup("invalid loopback port");
    struct sockaddr_in t = {.sin_family = AF_INET,
                            .sin_addr = {htonl(INADDR_LOOPBACK)},
                            .sin_port = htons(port)};
    sock = socket(AF_INET, SOCK_STREAM, 0);
    rc = sock < 0 ? -1 : connect(sock, (void *)&t, sizeof(t));
    if (sock >= 0) {
      int on = 1;
      if (setsockopt(sock, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on)) < 0) {
        close(sock);
        return strdup("TCP_NODELAY unavailable");
      }
    }
  }
  if (rc < 0 || fcntl(sock, F_SETFL, O_NONBLOCK) < 0) {
    if (sock >= 0)
      close(sock);
    return strdup("could not connect to private owner");
  }
  fcntl(sock, F_SETFD, FD_CLOEXEC);

  WaitEventSet *volatile wes = NULL;
  MemoryContext oldctx = MemoryContextSwitchTo(TopMemoryContext);
  PG_TRY();
  {
    wes = CreateWaitEventSet(NULL, 3);
    AddWaitEventToSet(wes, WL_LATCH_SET, PGINVALID_SOCKET, MyLatch, NULL);
    AddWaitEventToSet(wes, WL_EXIT_ON_PM_DEATH, PGINVALID_SOCKET, NULL, NULL);
    AddWaitEventToSet(wes, WL_SOCKET_READABLE, sock, NULL, NULL);
  }
  PG_CATCH();
  {
    MemoryContextSwitchTo(oldctx);
    if (wes)
      FreeWaitEventSet(wes);
    close(sock);
    PG_RE_THROW();
  }
  PG_END_TRY();
  MemoryContextSwitchTo(oldctx);

  fd = sock;
  conn_gen++;
  rd_wes = wes;
  seq = 0;
  rxpos = 0;
  rxlen = 0;
  unsigned char auth[72];
  memcpy(auth, "FDWTXN01", 8);
  memcpy(auth + 8, token, 64);
  char *e = frame(1, auth, 72);
  if (e) {
    drop();
    return e;
  }
  if (bodylen != 8 || memcmp(buf, "FDWTXN01", 8)) {
    drop();
    return strdup("private capability not negotiated");
  }
  return NULL;
}

void ipc_drop_if_peer_closed(void) {
  if (fd < 0 || active || rxlen > rxpos)
    return;
  unsigned char probe;
  ssize_t z = recv(fd, &probe, 1, MSG_PEEK | MSG_DONTWAIT);
  if (z == 0 || (z < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR))
    drop();
}

char *ipc_open(const char *store, bool write, bool want_oneshot,
               bool defer_begin) {
  if (active)
    return strdup("duplicate OPEN");
  ipc_drop_if_peer_closed();
  if (fd < 0) {
    char *e = dial();
    if (e)
      return e;
  }
  is_echo = !strcmp(store, "echo");
  oneshot = !write && want_oneshot;
  pending_begin = false;
  has_mutated = false;
  point_retry = false;
  ipc_discard_write_batch();
  if (oneshot) {
    active = true;
    return NULL;
  }
  if (defer_begin && !is_echo) {
    active = true;
    pending_begin = true;
    return NULL;
  }
  unsigned char d[64] = {'B'};
  size_t n = strlen(store);
  if (n > 48)
    return strdup("invalid store");
  memcpy(d + 1, store, n);
  char *e = frame(3, d, n + 1);
  if (!e)
    active = true;
  return e;
}

static char *flush_mut_buf(void) {
  if (mut_buf_count == 0)
    return NULL;
  point_retry = false;
  int count = mut_buf_count;
  size_t bytes = mut_buf_bytes;
  mut_buf_count = 0;
  mut_buf_bytes = 5;
  packed[0] = pending_begin ? 'm' : 'M';
  w32(packed + 1, count);
  char *e = frame(3, packed, bytes);
  if (!e) {
    pending_begin = false;
    has_mutated = true;
  }
  return e;
}

void ipc_begin_write_batch(bool allow_batch) {
  if (mut_buf_count > 0) {
    char *fe = flush_mut_buf();
    if (fe)
      t_check(fe, ERRCODE_FDW_ERROR);
  }
  mut_buf_count = 0;
  mut_buf_bytes = 5;
  mut_buf_enabled = allow_batch;
}

char *ipc_flush_write_batch(void) {
  char *e = flush_mut_buf();
  mut_buf_enabled = false;
  return e;
}

void ipc_discard_write_batch(void) {
  mut_buf_enabled = false;
  mut_buf_count = 0;
  mut_buf_bytes = 5;
}

char *ipc_end(bool commit) {
  if (!commit)
    ipc_discard_write_batch();
  if (!active || busy) {
    ipc_discard_write_batch();
    if (busy)
      drop();
    return NULL;
  }
  if (commit && mut_buf_count > 0) {
    char *fe = ipc_flush_write_batch();
    if (fe) {
      active = false;
      pending_begin = false;
      has_mutated = false;
      point_retry = false;
      pages_release_all(false);
      return fe;
    }
  }
  mut_buf_enabled = false;
  if (pending_begin) {
    active = false;
    pending_begin = false;
    has_mutated = false;
    point_retry = false;
    pages_release_all(false);
    return NULL;
  }
  if (oneshot) {
    /* Close any non-terminal multi-page one-shot snapshot cursors on abort so
     * the server never leaks a pinned Snapshot. */
    char *first_err = NULL;
    while (pages) {
      IpcPage *p = pages;
      pages = p->next;
      bool need_close = !p->terminal && p->server_id != 0 && fd >= 0;
      uint64_t sid = p->server_id;
      recycle_page(p);
      if (need_close) {
        unsigned char q[9] = {'X'};
        w64(q + 1, sid);
        char *e = frame(3, q, 9);
        if (e) {
          if (!first_err)
            first_err = e;
          else
            free(e);
        }
      }
    }
    while (open_agg_cursor_count > 0) {
      uint64_t sid = open_agg_cursors[--open_agg_cursor_count];
      if (sid != 0 && fd >= 0) {
        unsigned char q[9] = {'X'};
        w64(q + 1, sid);
        char *e = frame(3, q, 9);
        if (e) {
          if (!first_err)
            first_err = e;
          else
            free(e);
        }
      }
    }
    active = false;
    oneshot = false;
    point_retry = false;
    return first_err;
  }
  unsigned char op = (commit && has_mutated) ? 'C' : 'A';
  char *e = frame(3, &op, 1);
  active = false;
  pending_begin = false;
  has_mutated = false;
  point_retry = false;
  open_agg_cursor_count = 0;
  pages_release_all(false);
  return e;
}

void ipc_close_session(void) {
  /* Never run blocking network I/O or CHECK_FOR_INTERRUPTS() inside
   * before_shmem_exit; closing fd immediately triggers Go defer s.finish(false). */
  drop();
  free(rxbuf);
  rxbuf = NULL;
  rxcap = 0;
  free(buf);
  buf = NULL;
  capbuf = 0;
  free(packed);
  packed = NULL;
  cappacked = 0;
}

static char *unpack(const unsigned char *s, size_t len, bool omit_payload,
                    int *present, int64_t *id, int64_t *b, void *dst,
                    size_t cap, size_t *n, size_t *consume) {
  *present = 0;
  *consume = 0;
  if (!len)
    return NULL;
  if (omit_payload) {
    if (len < 16)
      return strdup("bad packed key-only row");
    *id = u64(s);
    *b = u64(s + 8);
    *n = 0;
    *consume = 16;
    *present = 1;
    return NULL;
  }
  if (len < 20 || u32(s + 16) > len - 20)
    return strdup("bad packed row");
  *id = u64(s);
  *b = u64(s + 8);
  *n = u32(s + 16);
  if (*n <= cap) {
    if (*n > 0)
      memcpy(dst, s + 20, *n);
    *consume = 20 + *n;
  }
  *present = 1;
  return NULL;
}

char *ipc_point(int64_t id, bool omit_payload, int *present, int64_t *b,
                void *p, size_t c, size_t *n) {
  if (mut_buf_count > 0) {
    char *fe = flush_mut_buf();
    if (fe)
      return fe;
  }
  unsigned char q[10];
  size_t qlen = 9;
  q[0] = oneshot ? (is_echo ? 'H' : 'G') : (pending_begin ? 'p' : 'P');
  w64(q + 1, id);
  if (omit_payload) {
    q[9] = IPC_SCAN_OMIT_PAYLOAD;
    qlen = 10;
  }
  char *e = NULL;
  if (!point_retry || retry_key != id || retry_omit_payload != omit_payload) {
    e = frame(3, q, qlen);
    if (e)
      return e;
    pending_begin = false;
  }
  int64_t got = 0;
  size_t consume;
  e = unpack(buf, bodylen, omit_payload, present, &got, b, p, c, n, &consume);
  point_retry = !e && !omit_payload && *present && *n > c;
  retry_key = id;
  retry_omit_payload = omit_payload;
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
  if (p->left > 4096)
    return strdup("oversized row count");
  return NULL;
}

static char *finish_scan_open(bool omit_payload, uint64_t *out_cursor) {
  if (bodylen < 12)
    return strdup("bad first cursor page");
  IpcPage *x = alloc_page();
  if (!x)
    return strdup("insufficient page memory");
  x->local_id = ++next_local_cursor;
  if (x->local_id == 0)
    x->local_id = ++next_local_cursor;
  x->server_id = u64(buf);
  x->omit_payload = omit_payload;
  *out_cursor = x->local_id;
  x->next = pages;
  pages = x;
  return take_page(x, 8);
}

char *ipc_scan_open(int kind, int64_t lo, int64_t hi, uint8_t flags,
                    uint64_t *out_cursor) {
  if (mut_buf_count > 0) {
    char *fe = flush_mut_buf();
    if (fe)
      return fe;
  }
  unsigned char q[19];
  if (oneshot) {
    q[0] = is_echo ? 'h' : 'r';
  } else {
    q[0] = 'R';
    if (pending_begin)
      flags |= IPC_SCAN_IMPLICIT_BEGIN;
  }
  q[1] = (unsigned char)kind;
  w64(q + 2, lo);
  w64(q + 10, hi);
  q[18] = flags;
  char *e = frame(3, q, 19);
  if (e)
    return e;
  pending_begin = false;
  return finish_scan_open((flags & IPC_SCAN_OMIT_PAYLOAD) != 0, out_cursor);
}

char *ipc_composite_open(int64_t bucket, int64_t lo, int64_t hi, uint8_t flags,
                         uint64_t *out_cursor) {
  if (mut_buf_count > 0) {
    char *fe = flush_mut_buf();
    if (fe)
      return fe;
  }
  unsigned char q[26];
  if (oneshot) {
    q[0] = is_echo ? 'h' : 'd';
  } else {
    q[0] = 'D';
    if (pending_begin)
      flags |= IPC_SCAN_IMPLICIT_BEGIN;
  }
  w64(q + 1, bucket);
  w64(q + 9, lo);
  w64(q + 17, hi);
  q[25] = flags;
  char *e = frame(3, q, 26);
  if (e)
    return e;
  pending_begin = false;
  return finish_scan_open((flags & IPC_SCAN_OMIT_PAYLOAD) != 0, out_cursor);
}

char *ipc_agg(int index_kind, int grouped, int64_t lo, int64_t hi,
              int num_specs, const uint8_t *spec_ops, const uint8_t *spec_cols,
              uint64_t *out_cursor, const unsigned char **out_body,
              size_t *out_len) {
  if (num_specs < 1 || num_specs > IPC_AGG_MAX_SPECS)
    return strdup("invalid aggregate spec count");
  if (mut_buf_count > 0) {
    char *fe = flush_mut_buf();
    if (fe)
      return fe;
  }
  unsigned char q[21 + 2 * IPC_AGG_MAX_SPECS];
  uint8_t flags = 0;
  if (oneshot) {
    q[0] = 'q';
  } else {
    q[0] = 'Q';
    if (pending_begin)
      flags |= IPC_SCAN_IMPLICIT_BEGIN;
  }
  q[1] = (unsigned char)index_kind;
  q[2] = (unsigned char)grouped;
  q[3] = flags;
  w64(q + 4, (uint64_t)lo);
  w64(q + 12, (uint64_t)hi);
  q[20] = (unsigned char)num_specs;
  for (int i = 0; i < num_specs; i++) {
    q[21 + 2 * i] = spec_ops[i];
    q[21 + 2 * i + 1] = spec_cols[i];
  }
  char *e = frame(3, q, (size_t)(21 + 2 * num_specs));
  if (e)
    return e;
  pending_begin = false;
  if (bodylen < 20)
    return strdup("truncated aggregate response");
  uint64_t cid = u64(buf);
  if (cid != 0)
    track_agg_cursor(cid);
  *out_cursor = cid;
  *out_body = buf + 8;
  *out_len = bodylen - 8;
  return NULL;
}

char *ipc_agg_next(uint64_t cursor, uint64_t *out_cursor,
                   const unsigned char **out_body, size_t *out_len) {
  unsigned char q[9] = {'U'};
  w64(q + 1, cursor);
  char *e = frame(3, q, 9);
  if (e) {
    untrack_agg_cursor(cursor);
    *out_cursor = 0;
    return e;
  }
  if (bodylen < 20) {
    untrack_agg_cursor(cursor);
    *out_cursor = 0;
    return strdup("truncated aggregate page response");
  }
  uint64_t next_cid = u64(buf);
  if (next_cid == 0)
    untrack_agg_cursor(cursor);
  *out_cursor = next_cid;
  *out_body = buf + 8;
  *out_len = bodylen - 8;
  return NULL;
}

void ipc_agg_close(uint64_t cursor) {
  if (!cursor)
    return;
  untrack_agg_cursor(cursor);
  if (fd < 0)
    return;
  unsigned char q[9] = {'X'};
  w64(q + 1, cursor);
  char *e = frame(3, q, 9);
  free(e);
}

void ipc_scan_close(uint64_t local_id) {
  IpcPage **pp = &pages;
  while (*pp && (*pp)->local_id != local_id)
    pp = &(*pp)->next;
  if (!*pp)
    return;
  IpcPage *p = *pp;
  *pp = p->next;
  bool done = p->terminal || p->server_id == 0;
  uint64_t sid = p->server_id;
  recycle_page(p);
  if (done)
    return;
  unsigned char q[9] = {'X'};
  w64(q + 1, sid);
  char *e = frame(3, q, 9);
  if (e)
    t_check(e, ERRCODE_FDW_ERROR);
}

char *ipc_next(uint64_t local_id, int *present, int64_t *rid, int64_t *b,
               void *dst, size_t cap, size_t *n) {
  if (mut_buf_count > 0) {
    char *fe = flush_mut_buf();
    if (fe)
      return fe;
  }
  IpcPage *p = pages;
  while (p && p->local_id != local_id)
    p = p->next;
  if (!p)
    return strdup("no live cursor");
  if (!p->left) {
    if (p->terminal) {
      *present = 0;
      return NULL;
    }
    unsigned char q[9] = {'N'};
    w64(q + 1, p->server_id);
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
  char *e = unpack(p->b + p->off, p->n - p->off, p->omit_payload, present, rid,
                   b, dst, cap, n, &used);
  if (!e && !*present)
    return strdup("truncated row");
  if (!e && used) {
    p->off += used;
    p->left--;
  }
  return e;
}

static size_t addrow(unsigned char *q, int op, int64_t id, int64_t bucket,
                     const void *p, int n) {
  q[0] = op;
  w64(q + 1, id);
  w64(q + 9, bucket);
  w32(q + 17, n);
  if (n)
    memcpy(q + 21, p, n);
  return 21 + n;
}

char *ipc_mutate(int op, int64_t id, int64_t bucket, const void *p, int n,
                 int *dup) {
  *dup = 0;
  point_retry = false;
  if (n < 0 || n > (1 << 20))
    return strdup("write buffer too large");
  if (mut_buf_enabled && (op == 2 || op == 3)) {
    if (mut_buf_count > 0 &&
        (mut_buf_count >= MUT_BATCH_MAX_ROWS ||
         mut_buf_bytes + 21 + (size_t)n > MUT_BATCH_MAX_BYTES)) {
      char *fe = flush_mut_buf();
      if (fe)
        return fe;
    }
    if (!grow(&packed, &cappacked, mut_buf_bytes + 21 + (size_t)n))
      return strdup("write buffer too large");
    mut_buf_bytes += addrow(packed + mut_buf_bytes, op, id, bucket, p, n);
    mut_buf_count++;
    return NULL;
  }
  if (mut_buf_count > 0) {
    char *fe = flush_mut_buf();
    if (fe)
      return fe;
  }
  if (!grow(&packed, &cappacked, 26 + (size_t)n))
    return strdup("write buffer too large");
  packed[0] = pending_begin ? 'm' : 'M';
  w32(packed + 1, 1);
  size_t z = addrow(packed + 5, op, id, bucket, p, n);
  char *e = frame(3, packed, 5 + z);
  if (!e) {
    pending_begin = false;
    has_mutated = true;
  } else {
    *dup = !strcmp(e, "duplicate TreeDB id");
  }
  return e;
}

static void flushrows(int count, size_t bytes) {
  packed[0] = pending_begin ? 'm' : 'M';
  w32(packed + 1, count);
  char *e = frame(3, packed, bytes);
  if (!e) {
    pending_begin = false;
    has_mutated = true;
  }
  t_check(e, e && !strcmp(e, "duplicate TreeDB id") ? ERRCODE_UNIQUE_VIOLATION
                                                    : ERRCODE_FDW_ERROR);
}

void ipc_batch_insert(TupleTableSlot **slots, int n) {
  if (mut_buf_count > 0) {
    char *fe = flush_mut_buf();
    if (fe)
      t_check(fe, ERRCODE_FDW_ERROR);
  }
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

/* Exact-shape C-only microbenchmark; not part of the proposed FDW public API. */
PG_FUNCTION_INFO_V1(treedb_ipc_probe);
Datum treedb_ipc_probe(PG_FUNCTION_ARGS) {
  if (!superuser())
    ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                    errmsg("only a superuser can run treedb_ipc_probe")));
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
    timing = false;
  }
  PG_CATCH();
  {
    timing = false;
    drop();
    PG_RE_THROW();
  }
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

uint64_t ipc_conn_generation(void) { return conn_gen; }
bool ipc_is_connected(void) { return fd >= 0; }

char *ipc_raw_call(const void *req, size_t req_len,
                   const unsigned char **out_body, size_t *out_len) {
  if (!active && !col_xact_is_active())
    ipc_drop_if_peer_closed();
  if (fd < 0) {
    char *e = dial();
    if (e)
      return e;
  }
  point_retry = false;
  /* Match the Go server's 10-minute deadline for long vector index rebuilds
   * (e.g. 1M+ vectors) without raising the default timeout for normal RPCs. */
  const unsigned char *r = (const unsigned char *)req;
  int prev_override = rpc_timeout_override_ms;
  if (req_len >= 2 && r[0] == COLL_OP_PREFIX && r[1] == COLL_SUB_REBUILD_VECTOR) {
    int rebuild_ms = treedb_ipc_rpc_timeout_ms < 600000 ? 600000
                                                        : treedb_ipc_rpc_timeout_ms;
    rpc_timeout_override_ms = rebuild_ms;
  }
  char *e = NULL;
  PG_TRY();
  {
    e = frame(3, req, req_len);
  }
  PG_FINALLY();
  {
    rpc_timeout_override_ms = prev_override;
  }
  PG_END_TRY();
  if (e)
    return e;
  if (out_body)
    *out_body = buf;
  if (out_len)
    *out_len = bodylen;
  return NULL;
}
