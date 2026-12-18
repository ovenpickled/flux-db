/**
 * benchmark.cpp: pipelined throughput + latency benchmark for flux-db's binary protocol.
 *
 * Usage:
 *   ./benchmark [-n requests] [-P pipeline] [-c clients] [-k keyspace] [-t set,get,zadd,zscore]
 *   ./benchmark 50000 32            (old positional form: requests, pipeline)
 *   FLUX_HOST / FLUX_PORT choose the server (default 127.0.0.1:1234)
 *
 * What it measures, and what it does not:
 *  - Keys are drawn at random from a keyspace (default 100k) instead of hammering one
 *    key, and GET / ZSCORE run against a pre-loaded dataset.
 *  - Requests are encoded before the clock starts and sent a whole pipeline at a time;
 *    responses are read in large chunks. The client costs about one syscall per batch
 *    instead of three per request, so it is far less likely to be the bottleneck.
 *  - Latency is per request: response arrival time minus the time its batch was sent,
 *    in nanoseconds. At pipeline depth 1 that is the round-trip time. At depth N it
 *    includes waiting behind the other requests in flight (queueing), so compare
 *    throughput at high depth and latency at depth 1.
 *  - Throughput is total requests over wall time across all clients.
 */

#include <arpa/inet.h>
#include <ctype.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <functional>
#include <numeric>
#include <set>
#include <string>
#include <thread>
#include <vector>

static const uint8_t TAG_ERR = 1;     // first byte of an error reply (see include/ in server.cpp)

static uint64_t now_ns() {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ULL + (uint64_t)ts.tv_nsec;
}

// ---- wire format ------------------------------------------------------------

static void encode_cmd(std::string &out, const std::vector<std::string> &cmd) {
    uint32_t len = 4;
    for (const auto &s : cmd) len += 4 + (uint32_t)s.size();
    out.append((const char *)&len, 4);
    uint32_t n = (uint32_t)cmd.size();
    out.append((const char *)&n, 4);
    for (const auto &s : cmd) {
        uint32_t p = (uint32_t)s.size();
        out.append((const char *)&p, 4);
        out.append(s);
    }
}

static int connect_server() {
    const char *host = getenv("FLUX_HOST");
    const char *port_s = getenv("FLUX_PORT");
    int port = port_s ? atoi(port_s) : 1234;
    struct sockaddr_in addr = {};
    addr.sin_family = AF_INET;
    addr.sin_port = htons((uint16_t)port);
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (host) {
        struct addrinfo hints = {}, *res = NULL;
        hints.ai_family = AF_INET;
        hints.ai_socktype = SOCK_STREAM;
        if (getaddrinfo(host, NULL, &hints, &res) != 0 || !res) {
            fprintf(stderr, "cannot resolve %s\n", host);
            exit(1);
        }
        addr.sin_addr = ((struct sockaddr_in *)res->ai_addr)->sin_addr;
        freeaddrinfo(res);
    }
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { perror("socket"); exit(1); }
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    if (connect(fd, (const struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("connect (is the server running? set FLUX_PORT if it is not on 1234)");
        exit(1);
    }
    return fd;
}

static void write_all(int fd, const char *p, size_t n) {
    while (n > 0) {
        ssize_t rv = write(fd, p, n);
        if (rv <= 0) { perror("write"); exit(1); }
        p += rv;
        n -= (size_t)rv;
    }
}

// Reads responses in large chunks. `on_response(is_error)` is called once per complete reply.
struct ResponseReader {
    int fd;
    std::vector<char> buf;
    size_t have = 0;
    explicit ResponseReader(int f) : fd(f), buf(1 << 20) {}

    // block until at least one response is available; returns how many were parsed
    template <class F>
    int read_some(F on_response) {
        int count = 0;
        for (;;) {
            size_t pos = 0;
            while (have - pos >= 4) {
                uint32_t len;
                memcpy(&len, buf.data() + pos, 4);
                if (have - pos < 4 + (size_t)len) break;
                bool is_err = len > 0 && (uint8_t)buf[pos + 4] == TAG_ERR;
                on_response(is_err);
                pos += 4 + len;
                count++;
            }
            if (pos > 0) {
                memmove(buf.data(), buf.data() + pos, have - pos);
                have -= pos;
            }
            if (count > 0) return count;
            if (have == buf.size()) buf.resize(buf.size() * 2);
            ssize_t rv = read(fd, buf.data() + have, buf.size() - have);
            if (rv <= 0) { fprintf(stderr, "server closed the connection\n"); exit(1); }
            have += (size_t)rv;
        }
    }
};

// ---- workloads --------------------------------------------------------------

struct Request { size_t off, len; };

struct Workload {
    const char *name;
    // command for request number i, with a random index in [0, keyspace)
    std::vector<std::string> (*make)(uint64_t idx);
    // commands that populate the dataset this workload reads from (empty if none)
    std::vector<std::string> (*preload)(uint64_t idx);
};

static std::string key_of(uint64_t i) {
    char b[32];
    snprintf(b, sizeof(b), "bench:key:%08llu", (unsigned long long)i);
    return b;
}
static std::string member_of(uint64_t i) {
    char b[32];
    snprintf(b, sizeof(b), "member%08llu", (unsigned long long)i);
    return b;
}

static std::vector<std::string> w_set(uint64_t i)     { return {"set", key_of(i), "helloworld"}; }
static std::vector<std::string> w_get(uint64_t i)     { return {"get", key_of(i)}; }
static std::vector<std::string> w_zadd(uint64_t i)    { return {"zadd", "bench:zset", std::to_string((double)(i % 1000) + 0.5), member_of(i)}; }
static std::vector<std::string> w_zscore(uint64_t i)  { return {"zscore", "bench:zset", member_of(i)}; }

static const Workload k_workloads[] = {
    {"SET",    w_set,    nullptr},
    {"GET",    w_get,    w_set},
    {"ZADD",   w_zadd,   nullptr},
    {"ZSCORE", w_zscore, w_zadd},
};

static uint64_t xorshift(uint64_t &s) {
    s ^= s << 13; s ^= s >> 7; s ^= s << 17;
    return s;
}

// load every key/member once, pipelined, untimed
static void preload(const Workload &w, uint64_t keyspace) {
    int fd = connect_server();
    ResponseReader rd(fd);
    const uint64_t depth = 256;
    uint64_t sent = 0, got = 0;
    while (got < keyspace) {
        std::string batch;
        uint64_t take = 0;
        while (sent + take < keyspace && (sent - got) + take < depth) {
            encode_cmd(batch, w.preload(sent + take));
            take++;
        }
        if (take > 0) {
            write_all(fd, batch.data(), batch.size());
            sent += take;
        }
        got += (uint64_t)rd.read_some([](bool) {});
    }
    close(fd);
}

struct ClientResult {
    std::vector<uint64_t> lat_ns;
    uint64_t errors = 0;
};

static void run_client(const Workload &w, uint64_t n, int depth, uint64_t keyspace, uint64_t seed,
                       std::atomic<int> &ready, std::atomic<bool> &go, ClientResult &out) {
    int fd = connect_server();
    // encode everything first so the timed section only does I/O
    std::string wire;
    std::vector<Request> reqs(n);
    uint64_t rng = seed * 0x9E3779B97F4A7C15ULL + 1;
    for (uint64_t i = 0; i < n; ++i) {
        size_t start = wire.size();
        encode_cmd(wire, w.make(xorshift(rng) % keyspace));
        reqs[i] = {start, wire.size() - start};
    }
    out.lat_ns.reserve(n);
    std::vector<uint64_t> sent_at(n);
    ResponseReader rd(fd);

    ready.fetch_add(1);
    while (!go.load()) std::this_thread::yield();

    uint64_t sent = 0, got = 0;
    while (got < n) {
        if (sent < n && sent - got < (uint64_t)depth) {
            uint64_t take = std::min<uint64_t>((uint64_t)depth - (sent - got), n - sent);
            size_t from = reqs[sent].off;
            size_t to = reqs[sent + take - 1].off + reqs[sent + take - 1].len;
            uint64_t t = now_ns();
            for (uint64_t i = 0; i < take; ++i) sent_at[sent + i] = t;
            write_all(fd, wire.data() + from, to - from);
            sent += take;
        }
        uint64_t before = got;
        int c = rd.read_some([&](bool is_err) { if (is_err) out.errors++; });
        uint64_t t = now_ns();
        for (int i = 0; i < c; ++i) out.lat_ns.push_back(t - sent_at[before + i]);
        got += (uint64_t)c;
    }
    close(fd);
}

static double pct(const std::vector<uint64_t> &sorted, double p) {
    if (sorted.empty()) return 0;
    size_t idx = (size_t)(p * (double)(sorted.size() - 1));
    return (double)sorted[idx] / 1000.0;     // ns -> us
}

static void print_histogram(const std::vector<uint64_t> &sorted) {
    static const uint64_t bounds_us[] = {100, 200, 500, 1000, 2000, 5000, 10000, 20000, 50000, UINT64_MAX};
    static const char *labels[] = {"<100us", "<200us", "<500us", "<1ms", "<2ms", "<5ms", "<10ms", "<20ms", "<50ms", ">=50ms"};
    uint64_t counts[10] = {};
    for (uint64_t ns : sorted) {
        uint64_t us = ns / 1000;
        for (int i = 0; i < 10; ++i) if (us < bounds_us[i]) { counts[i]++; break; }
    }
    printf("\n  Latency histogram:\n");
    for (int i = 0; i < 10; ++i) {
        if (!counts[i]) continue;
        double p = 100.0 * (double)counts[i] / (double)sorted.size();
        printf("  %8s | ", labels[i]);
        for (int j = 0; j < (int)(p / 2); ++j) printf("#");
        printf(" %.2f%% (%llu)\n", p, (unsigned long long)counts[i]);
    }
}

static void run_bench(const Workload &w, uint64_t total, int depth, int clients, uint64_t keyspace) {
    if (w.preload) preload(w, keyspace);

    uint64_t per = total / (uint64_t)clients;
    std::vector<ClientResult> results((size_t)clients);
    std::vector<std::thread> threads;
    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    for (int c = 0; c < clients; ++c) {
        threads.emplace_back(run_client, std::cref(w), per, depth, keyspace, (uint64_t)c + 1,
                             std::ref(ready), std::ref(go), std::ref(results[(size_t)c]));
    }
    while (ready.load() < clients) std::this_thread::yield();
    uint64_t t0 = now_ns();
    go.store(true);
    for (auto &t : threads) t.join();
    double secs = (double)(now_ns() - t0) / 1e9;

    std::vector<uint64_t> all;
    uint64_t errors = 0;
    for (auto &r : results) {
        all.insert(all.end(), r.lat_ns.begin(), r.lat_ns.end());
        errors += r.errors;
    }
    std::sort(all.begin(), all.end());
    double avg = all.empty() ? 0 : (double)std::accumulate(all.begin(), all.end(), (uint64_t)0) / (double)all.size() / 1000.0;

    printf("\n============================\n");
    printf("  Benchmark: %s\n", w.name);
    printf("  Requests:  %llu\n", (unsigned long long)(per * (uint64_t)clients));
    printf("  Pipeline:  %d\n", depth);
    printf("  Clients:   %d\n", clients);
    printf("  Keyspace:  %llu\n", (unsigned long long)keyspace);
    printf("============================\n");
    printf("  Throughput: %.0f ops/sec\n", (double)(per * (uint64_t)clients) / secs);
    printf("  Latency avg:  %.1f us\n", avg);
    printf("  Latency p50:  %.1f us\n", pct(all, 0.50));
    printf("  Latency p99:  %.1f us\n", pct(all, 0.99));
    printf("  Latency p999: %.1f us\n", pct(all, 0.999));
    if (errors) printf("  Errors: %llu\n", (unsigned long long)errors);
    print_histogram(all);
    fflush(stdout);
}

int main(int argc, char **argv) {
    uint64_t requests = 50000, keyspace = 100000;
    int depth = 32, clients = 1;
    std::set<std::string> only;
    int positional = 0;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        bool has = i + 1 < argc;
        if (a == "-n" && has) requests = strtoull(argv[++i], NULL, 10);
        else if (a == "-P" && has) depth = atoi(argv[++i]);
        else if (a == "-c" && has) clients = atoi(argv[++i]);
        else if (a == "-k" && has) keyspace = strtoull(argv[++i], NULL, 10);
        else if (a == "-t" && has) {
            std::string list = argv[++i], cur;
            for (char ch : list + ",") {
                if (ch == ',') { for (auto &c : cur) c = (char)toupper(c); if (!cur.empty()) only.insert(cur); cur.clear(); }
                else cur += ch;
            }
        } else if (!a.empty() && isdigit((unsigned char)a[0]) && positional < 2) {
            if (positional++ == 0) requests = strtoull(a.c_str(), NULL, 10); else depth = atoi(a.c_str());
        } else {
            fprintf(stderr, "usage: %s [-n requests] [-P pipeline] [-c clients] [-k keyspace] [-t set,get,zadd,zscore]\n", argv[0]);
            return 2;
        }
    }
    if (requests == 0 || depth <= 0 || clients <= 0 || keyspace == 0 || requests < (uint64_t)clients) {
        fprintf(stderr, "bad arguments\n");
        return 2;
    }
    printf("flux-db benchmark\nrequests=%llu  pipeline=%d  clients=%d  keyspace=%llu\n",
           (unsigned long long)requests, depth, clients, (unsigned long long)keyspace);
    for (const Workload &w : k_workloads) {
        if (!only.empty() && !only.count(w.name)) continue;
        run_bench(w, requests, depth, clients, keyspace);
    }
    printf("\nDone.\n");
    return 0;
}
