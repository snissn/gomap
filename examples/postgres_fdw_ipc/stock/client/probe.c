/* Minimal real Native Collections client. Only HELLO, PING, GetMany v1 on the
 * documented TDB1 framing. */
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <stdint.h>
#include <unistd.h>
#include <stdlib.h>
#include <stdio.h>
#include <time.h>
#include <string.h>
#include <assert.h>
#include <errno.h>
#define SZ (128 * 1024)
static unsigned char req[SZ], res[SZ], ids[8192], h[40];
static size_t rn;
static uint64_t seq;
static int fd;
static void put64(unsigned char *p, uint64_t x) {
  for (int i = 0; i < 8; i++)
    p[i] = x >> (i * 8);
}
static uint64_t get64(unsigned char *p) {
  uint64_t x = 0;
  for (int i = 0; i < 8; i++)
    x |= (uint64_t)p[i] << (8 * i);
  return x;
}
static size_t vu(unsigned char *p, uint64_t x) {
  size_t n = 0;
  do {
    p[n++] = (x & 127) | (x > 127 ? 128 : 0);
    x >>= 7;
  } while (x);
  return n;
}
static uint64_t rd(const unsigned char *b, size_t len, size_t *off) {
  uint64_t x = 0;
  for (int i = 0; i < 10 && *off < len; i++) {
    uint8_t c = b[(*off)++];
    assert(i < 9 || c <= 1);
    x |= (uint64_t)(c & 127) << (7 * i);
    if (!(c & 128))
      return x;
  }
  abort();
}
static void exact(unsigned char *p, size_t n, int writeit) {
  while (n) {
    ssize_t r = writeit ? send(fd, p, n, MSG_NOSIGNAL) : recv(fd, p, n, 0);
    if (r < 0 && errno == EINTR)
      continue;
    assert(r > 0);
    p += r;
    n -= r;
  }
}
static size_t section(unsigned char *b, unsigned id, const unsigned char *p,
                      size_t len) {
  size_t n = vu(b, id);
  b[n++] = 0;
  n += vu(b + n, len);
  memcpy(b + n, p, len);
  return n + len;
}
static void frame(unsigned type, unsigned expected, size_t n) {
  memset(h, 0, 40);
  memcpy(h, "TDB1", 4);
  h[4] = 40;
  h[6] = 1;
  h[8] = 1;
  h[10] = type;
  put64(h + 24, ++seq);
  put64(h + 32, n);
  struct iovec iov[2] = {{h, 40}, {req, n}};
  struct msghdr m = {0};
  m.msg_iov = iov;
  m.msg_iovlen = 2;
  ssize_t w = sendmsg(fd, &m, MSG_NOSIGNAL);
  assert(w >= 0);
  if (w < 40)
    exact(h + w, 40 - w, 1);
  if (n > (size_t)(w < 40 ? 0 : w - 40))
    exact(req + (w < 40 ? 0 : w - 40), n - (w < 40 ? 0 : w - 40), 1);
  exact(h, 40, 0);
  assert(!memcmp(h, "TDB1", 4) && h[4] == 40 && h[6] == 1 && h[8] == 1 &&
         get64(h + 24) == seq);
  rn = get64(h + 32);
  assert(rn <= SZ);
  exact(res, rn, 0);
  if (h[10] != expected) {
    fprintf(stderr, "wrong frame type %u; bytes %zu\n", h[10], rn);
    abort();
  }
}
static uint64_t nsec(void) {
  struct timespec t;
  clock_gettime(CLOCK_MONOTONIC, &t);
  return (uint64_t)t.tv_sec * 1000000000 + t.tv_nsec;
}
int main(int argc, char **argv) {
  assert(argc == 2);
  fd = socket(AF_INET, SOCK_STREAM, 0);
  struct sockaddr_in a = {.sin_family = AF_INET,
                          .sin_addr = {htonl(INADDR_LOOPBACK)},
                          .sin_port = htons(atoi(argv[1]))};
  assert(connect(fd, (struct sockaddr *)&a, sizeof(a)) == 0);
  int on = 1;
  assert(setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &on, sizeof(on)) == 0);
  char *token = getenv("FDWIPC_SECRET");
  assert(token && strlen(token) == 64);
  exact((unsigned char *)token, 64,
        1); /* private harness gate, not a native authorization feature */
  frame(1, 2, 0);
  assert(rn > 0);
  frame(8, 9, 0);
  uint32_t seed = 613;
  for (unsigned width = 1; width <= 128; width *= 8) {
    unsigned ops = 1200;
    uint64_t total = 0;
    for (unsigned iter = 0; iter < ops + 32; iter++) {
      unsigned char c[3] = {50, 1, 0}, ref[5] = {1, 'd', 'o', 'c', 's'};
      size_t n = section(req, 1, c, 3);
      n += section(req + n, 100, ref, 5);
      size_t m = vu(ids, width);
      memset(ids + m, 8, width);
      m += width;
      size_t keyOff = m;
      for (unsigned j = 0; j < width; j++) {
        seed = 1664525U * seed + 1013904223U;
        char id[10];
        snprintf(id, sizeof(id), "%08u", (seed >> 8) % 16384);
        memcpy(ids + m, id, 8);
        m += 8;
      }
      n += section(req + n, 102, ids, m);
      uint64_t tick = nsec();
      frame(3, 4, n);
      if (iter >= 32)
        total += nsec() - tick;
      size_t i = 0;
      int found = 0;
      while (i < rn) {
        unsigned sec = rd(res, rn, &i);
        rd(res, rn, &i);
        size_t z = rd(res, rn, &i);
        assert(z <= rn - i);
        if (sec == 103) {
          size_t p = 0;
          unsigned char *b = res + i;
          assert(rd(b, z, &p) == width);
          for (unsigned j = 0; j < width; j++)
            assert(rd(b, z, &p) == 128);
          for (unsigned j = 0; j < width; j++) {
            assert(z - p >= 128 && !memcmp(b + p, "{\"k\":\"", 6) &&
                   !memcmp(b + p + 6, ids + keyOff + 8 * j, 8));
            p += 128;
          }
          assert(p == z);
          found++;
        }
        if (sec == 116) {
          assert(z == (width + 7) / 8);
          for (unsigned j = 0; j < width; j++)
            assert(res[i + j / 8] & (1 << (j % 8)));
          found++;
        }
        i += z;
      }
      assert(found == 2);
    }
    printf("{\"api\":\"stock "
           "GetMany\",\"documents_per_rpc\":%u,\"requests\":%u,\"mean_rpc_us\":"
           "%.2f,\"documents_s\":%.0f}\n",
           width, ops, total / (1000. * ops), width * ops * 1e9 / total);
  }
  close(fd);
}
