/* Minimal real Native Collections client. Only HELLO, PING, GetMany v1 on the
 * documented TDB1 framing. */
#include <assert.h>
#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define MAX_BODY_BYTES (128 * 1024)

static unsigned char req_buf[MAX_BODY_BYTES], resp_buf[MAX_BODY_BYTES],
    ids_buf[8192], hdr_buf[40];
static size_t resp_len;
static uint64_t req_seq;
static int sock_fd;

static void put_u64_le(unsigned char *dst, uint64_t val) {
  for (int i = 0; i < 8; i++)
    dst[i] = val >> (i * 8);
}

static uint64_t get_u64_le(const unsigned char *src) {
  uint64_t val = 0;
  for (int i = 0; i < 8; i++)
    val |= (uint64_t)src[i] << (8 * i);
  return val;
}

static size_t put_uvarint(unsigned char *dst, uint64_t val) {
  size_t len = 0;
  do {
    dst[len++] = (val & 127) | (val > 127 ? 128 : 0);
    val >>= 7;
  } while (val);
  return len;
}

static uint64_t read_uvarint(const unsigned char *src, size_t len,
                             size_t *off) {
  uint64_t val = 0;
  for (int i = 0; i < 10 && *off < len; i++) {
    uint8_t byte_val = src[(*off)++];
    assert(i < 9 || byte_val <= 1);
    val |= (uint64_t)(byte_val & 127) << (7 * i);
    if (!(byte_val & 128))
      return val;
  }
  abort();
}

static void io_exact(unsigned char *buf, size_t len, int is_write) {
  while (len) {
    ssize_t n =
        is_write ? send(sock_fd, buf, len, MSG_NOSIGNAL) : recv(sock_fd, buf, len, 0);
    if (n < 0 && errno == EINTR)
      continue;
    assert(n > 0);
    buf += n;
    len -= n;
  }
}

static size_t append_section(unsigned char *dst, unsigned section_id,
                             const unsigned char *payload, size_t payload_len) {
  size_t off = put_uvarint(dst, section_id);
  dst[off++] = 0;
  off += put_uvarint(dst + off, payload_len);
  memcpy(dst + off, payload, payload_len);
  return off + payload_len;
}

static void exchange_frame(unsigned req_type, unsigned expected_resp_type,
                           size_t body_len) {
  memset(hdr_buf, 0, 40);
  memcpy(hdr_buf, "TDB1", 4);
  hdr_buf[4] = 40;
  hdr_buf[6] = 1;
  hdr_buf[8] = 1;
  hdr_buf[10] = req_type;
  put_u64_le(hdr_buf + 24, ++req_seq);
  put_u64_le(hdr_buf + 32, body_len);

  struct iovec iov[2] = {{hdr_buf, 40}, {req_buf, body_len}};
  struct msghdr msg = {0};
  msg.msg_iov = iov;
  msg.msg_iovlen = 2;
  ssize_t written = sendmsg(sock_fd, &msg, MSG_NOSIGNAL);
  assert(written >= 0);
  if (written < 40)
    io_exact(hdr_buf + written, 40 - written, 1);
  if (body_len > (size_t)(written < 40 ? 0 : written - 40)) {
    size_t sent_body = written < 40 ? 0 : (size_t)(written - 40);
    io_exact(req_buf + sent_body, body_len - sent_body, 1);
  }

  io_exact(hdr_buf, 40, 0);
  assert(!memcmp(hdr_buf, "TDB1", 4) && hdr_buf[4] == 40 && hdr_buf[6] == 1 &&
         hdr_buf[8] == 1 && get_u64_le(hdr_buf + 24) == req_seq);
  resp_len = get_u64_le(hdr_buf + 32);
  assert(resp_len <= MAX_BODY_BYTES);
  io_exact(resp_buf, resp_len, 0);
  if (hdr_buf[10] != expected_resp_type) {
    fprintf(stderr, "wrong frame type %u; bytes %zu\n", hdr_buf[10], resp_len);
    abort();
  }
}

static uint64_t monotonic_ns(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (uint64_t)ts.tv_sec * 1000000000ULL + ts.tv_nsec;
}

int main(int argc, char **argv) {
  assert(argc == 2);
  sock_fd = socket(AF_INET, SOCK_STREAM, 0);
  struct sockaddr_in addr = {.sin_family = AF_INET,
                             .sin_addr = {htonl(INADDR_LOOPBACK)},
                             .sin_port = htons(atoi(argv[1]))};
  assert(connect(sock_fd, (struct sockaddr *)&addr, sizeof(addr)) == 0);
  int nodelay = 1;
  assert(setsockopt(sock_fd, IPPROTO_TCP, TCP_NODELAY, &nodelay,
                    sizeof(nodelay)) == 0);
  char *token = getenv("FDWIPC_SECRET");
  assert(token && strlen(token) == 64);
  io_exact((unsigned char *)token, 64,
           1); /* private harness gate, not a native authorization feature */
  exchange_frame(1, 2, 0);
  assert(resp_len > 0);
  exchange_frame(8, 9, 0);

  uint32_t rng_state = 613;
  for (unsigned batch_size = 1; batch_size <= 128; batch_size *= 8) {
    unsigned requests = 1200;
    uint64_t total_ns = 0;
    for (unsigned iter = 0; iter < requests + 32; iter++) {
      unsigned char cmd[3] = {50, 1, 0};
      unsigned char coll_ref[5] = {1, 'd', 'o', 'c', 's'};
      size_t body_len = append_section(req_buf, 1, cmd, 3);
      body_len += append_section(req_buf + body_len, 100, coll_ref, 5);

      size_t ids_len = put_uvarint(ids_buf, batch_size);
      memset(ids_buf + ids_len, 8, batch_size);
      ids_len += batch_size;
      size_t keys_off = ids_len;
      for (unsigned j = 0; j < batch_size; j++) {
        rng_state = 1664525U * rng_state + 1013904223U;
        char doc_id[10];
        snprintf(doc_id, sizeof(doc_id), "%08u", (rng_state >> 8) % 16384);
        memcpy(ids_buf + ids_len, doc_id, 8);
        ids_len += 8;
      }
      body_len += append_section(req_buf + body_len, 102, ids_buf, ids_len);

      uint64_t start_ns = monotonic_ns();
      exchange_frame(3, 4, body_len);
      if (iter >= 32)
        total_ns += monotonic_ns() - start_ns;

      size_t off = 0;
      int sections_found = 0;
      while (off < resp_len) {
        unsigned sec_id = read_uvarint(resp_buf, resp_len, &off);
        read_uvarint(resp_buf, resp_len, &off);
        size_t sec_len = read_uvarint(resp_buf, resp_len, &off);
        assert(sec_len <= resp_len - off);
        if (sec_id == 103) {
          size_t pos = 0;
          unsigned char *sec = resp_buf + off;
          assert(read_uvarint(sec, sec_len, &pos) == batch_size);
          for (unsigned j = 0; j < batch_size; j++)
            assert(read_uvarint(sec, sec_len, &pos) == 128);
          for (unsigned j = 0; j < batch_size; j++) {
            assert(sec_len - pos >= 128 && !memcmp(sec + pos, "{\"k\":\"", 6) &&
                   !memcmp(sec + pos + 6, ids_buf + keys_off + 8 * j, 8));
            pos += 128;
          }
          assert(pos == sec_len);
          sections_found++;
        }
        if (sec_id == 116) {
          assert(sec_len == (batch_size + 7) / 8);
          for (unsigned j = 0; j < batch_size; j++)
            assert(resp_buf[off + j / 8] & (1 << (j % 8)));
          sections_found++;
        }
        off += sec_len;
      }
      assert(sections_found == 2);
    }
    printf("{\"api\":\"stock "
           "GetMany\",\"documents_per_rpc\":%u,\"requests\":%u,\"mean_rpc_us\":"
           "%.2f,\"documents_s\":%.0f}\n",
           batch_size, requests, total_ns / (1000. * requests),
           batch_size * requests * 1e9 / total_ns);
  }
  close(sock_fd);
}
