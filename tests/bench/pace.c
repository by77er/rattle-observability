// Linux loopback load generator for tests/sessions.py. One write per HTTP/2 group.
#define _GNU_SOURCE
#include <err.h>
#include <errno.h>
#include <inttypes.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <nghttp2/nghttp2.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#define SECOND INT64_C(1000000000)
#define FIELD(k, v) {(uint8_t *)(k), (uint8_t *)(v), sizeof(k)-1, sizeof(v)-1, NGHTTP2_NV_FLAG_NONE}

struct reply {
    int64_t start, latency;
    int status_ok;
    struct reply *next;
};

static int fd;
static nghttp2_session *h2;
static struct reply warmup, *finished;
static uint32_t pending;

static int64_t now(void) {
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts)) err(1, "clock_gettime");
    return ts.tv_sec * SECOND + ts.tv_nsec;
}

static int64_t number(const char *arg) {
    char *end;
    errno = 0;
    long long n = strtoll(arg, &end, 10);
    if (errno || end == arg || *end || n < 0) errx(1, "invalid argument %s", arg);
    return n;
}

static void check(int code) {
    if (code < 0) errx(1, "nghttp2: %s", nghttp2_strerror(code));
}

static struct reply *lookup(const nghttp2_frame *frame) {
    struct reply *r = nghttp2_session_get_stream_user_data(h2, frame->hd.stream_id);
    if (!r) errx(1, "unknown stream");
    return r;
}

static int header(nghttp2_session *session, const nghttp2_frame *frame,
                  const uint8_t *key, size_t klen, const uint8_t *value, size_t vlen,
                  uint8_t flags, void *data) {
    (void)session; (void)flags; (void)data;
    if (klen == 7 && !memcmp(key, ":status", 7)) {
        struct reply *r = lookup(frame);
        if (r->status_ok || vlen != 3 || memcmp(value, r == &warmup ? "200" : "204", 3))
            errx(1, "unexpected HTTP status on stream %d", frame->hd.stream_id);
        r->status_ok = 1;
    }
    return 0;
}

static int received(nghttp2_session *session, const nghttp2_frame *frame, void *data) {
    (void)session; (void)data;
    const nghttp2_frame_hd *hd = &frame->hd;
    if (hd->type == NGHTTP2_RST_STREAM || hd->type == NGHTTP2_GOAWAY)
        errx(1, "peer reset stream or ended session");
    if (hd->type == NGHTTP2_HEADERS || hd->type == NGHTTP2_DATA) {
        struct reply *r = lookup(frame);
        if (r != &warmup && hd->type == NGHTTP2_DATA && hd->length)
            errx(1, "unexpected application body");
        if (hd->flags & NGHTTP2_FLAG_END_STREAM) {
            if (!r->status_ok) errx(1, "missing HTTP status");
            r->next = finished;
            finished = r;
        }
    }
    return 0;
}

static void request(struct reply *r, int64_t start) {
    nghttp2_nv fields[] = {
        FIELD(":method", "GET"), FIELD(":scheme", "http"),
        FIELD(":authority", "127.0.0.1"), FIELD(":path", "/")
    };
    if (r == &warmup) fields[3] = (nghttp2_nv)FIELD(":path", "/metrics");
    r->start = start;
    check(nghttp2_submit_request2(h2, NULL, fields, 4, NULL, r));
    pending++;
}

static void flush(void) {
    uint8_t buf[65536];
    size_t size = 0;
    for (;;) {
        const uint8_t *frame;
        nghttp2_ssize n = nghttp2_session_mem_send2(h2, &frame);
        if (n < 0) check((int)n);
        if (!n) break;
        if ((size_t)n > sizeof(buf) - size) errx(1, "group too large");
        memcpy(buf + size, frame, n);
        size += n;
    }
    for (size_t offset = 0; offset < size;) {
        ssize_t n = send(fd, buf + offset, size - offset, MSG_NOSIGNAL);
        if (n <= 0) err(1, "send");
        offset += n;
    }
}

// Timestamp all streams completed by this read together, after decode and ACKs.
static void receive_until(int64_t deadline) {
    int64_t left = deadline - now();
    if (left <= 0) return;
    struct timespec timeout = {left / SECOND, left % SECOND};
    struct pollfd input = {.fd = fd, .events = POLLIN};
    int ready = ppoll(&input, 1, &timeout, NULL);
    if (ready < 0) err(1, "ppoll");
    if (!ready) return;
    uint8_t buf[65536];
    ssize_t n = recv(fd, buf, sizeof(buf), 0);
    if (n < 0) err(1, "recv");
    if (!n) errx(1, "unexpected EOF");
    if (nghttp2_session_mem_recv2(h2, buf, n) != n) errx(1, "HTTP/2 receive failed");
    flush();
    int one = 1;
    if (setsockopt(fd, IPPROTO_TCP, TCP_QUICKACK, &one, sizeof(one))) err(1, "quickack");
    int64_t end = now();
    while (finished) {
        finished->latency = end - finished->start;
        finished = finished->next;
        pending--;
    }
}

static void sync_parent(const char *marker) {
    puts(marker);
    if (fflush(stdout) || getchar() != '\n') errx(1, "parent handshake failed");
}

int main(int argc, char **argv) {
    if (argc != 8) errx(1, "usage: pace PORT GROUPS WIDTH INTERVAL_NS MIN_GAP_NS DELAY_EVERY DELAY_NS");
    int64_t port = number(argv[1]), groups = number(argv[2]), width = number(argv[3]);
    int64_t interval = number(argv[4]), gap = number(argv[5]);
    int64_t every = number(argv[6]), delay = number(argv[7]);
    if (!port || port > 65535 || !groups || !width || width > 32 ||
        groups > (INT32_MAX / 2) / width || !interval || interval > 5*SECOND ||
        gap > 5*SECOND || delay > 5*SECOND || !!every != !!delay)
        errx(1, "invalid pacing parameters");
    int64_t *lag = calloc(groups, sizeof(*lag)), *writes = calloc(groups, sizeof(*writes));
    struct reply *replies = calloc(groups * width, sizeof(*replies));
    if (!lag || !writes || !replies) err(1, "calloc");

    fd = socket(AF_INET, SOCK_STREAM, 0);
    int one = 1;
    struct timeval timeout = {.tv_sec = 5};
    struct sockaddr_in addr = {.sin_family = AF_INET, .sin_port = htons(port),
                               .sin_addr.s_addr = htonl(INADDR_LOOPBACK)};
    if (fd < 0 || setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one)) ||
        setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) ||
        connect(fd, (struct sockaddr *)&addr, sizeof(addr))) err(1, "loopback connection");
    nghttp2_session_callbacks *cb;
    check(nghttp2_session_callbacks_new(&cb));
    nghttp2_session_callbacks_set_on_header_callback(cb, header);
    nghttp2_session_callbacks_set_on_frame_recv_callback(cb, received);
    check(nghttp2_session_client_new(&h2, cb, NULL));
    nghttp2_session_callbacks_del(cb);
    nghttp2_settings_entry no_push = {NGHTTP2_SETTINGS_ENABLE_PUSH, 0};
    check(nghttp2_submit_settings(h2, NGHTTP2_FLAG_NONE, &no_push, 1));
    request(&warmup, now());
    flush();
    while (pending) {
        int64_t deadline = warmup.start + 5*SECOND;
        if (now() >= deadline) errx(1, "warmup timeout");
        receive_until(deadline);
    }
    sync_parent("READY");

    int64_t origin = now(), last_flush = origin, oldest = 0;
    for (int64_t i = 0; i < groups || pending;) {
        while (oldest < i * width && replies[oldest].latency) oldest++;
        int64_t start = now();
        int64_t deadline = pending ? replies[oldest].start + 5*SECOND : start + 5*SECOND;
        if (start >= deadline) errx(1, "response timeout");
        uint32_t limit = nghttp2_session_get_remote_settings(h2, NGHTTP2_SETTINGS_MAX_CONCURRENT_STREAMS);
        if (width > limit) errx(1, "group exceeds stream credit");
        if (i < groups && pending + width <= limit) {
            // Mirror load.release. Lag always uses the original, unshifted due time.
            int64_t due = origin + i * interval;
            int64_t release = due + (every && (i + 1) % every == 0 ? delay : 0);
            if (i && gap && release < last_flush + gap) release = last_flush + gap;
            if (start >= release) {
                lag[i] = start - due;
                for (int64_t j = 0; j < width; j++) request(&replies[i * width + j], start);
                flush();
                last_flush = now();
                writes[i++] = last_flush - start;
                continue;
            }
            if (release < deadline) deadline = release;
        }
        receive_until(deadline);
    }
    sync_parent("DONE");
    printf("{\"lag_ns\":[");
    for (int64_t i = 0; i < groups; i++) printf("%s%" PRId64, i ? "," : "", lag[i]);
    printf("],\"writes_ns\":[");
    for (int64_t i = 0; i < groups; i++) printf("%s%" PRId64, i ? "," : "", writes[i]);
    printf("],\"latency_ns\":[");
    for (int64_t i = 0; i < groups * width; i++) printf("%s%" PRId64, i ? "," : "", replies[i].latency);
    puts("]}");
    nghttp2_session_del(h2);
    close(fd);
    free(lag);
    free(writes);
    free(replies);
    return fflush(stdout) == EOF;
}
