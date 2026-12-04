#pragma once

// Tiny Prometheus text-format (0.0.4) exposition helpers. No dependencies.
//
// Threading: Histogram is safe to observe from any thread (relaxed atomics).
// MetricsWriter is a plain string builder used by one thread at a time.

#include <stddef.h>
#include <stdint.h>
#include <atomic>
#include <string>

// Upper bounds in seconds, ascending. +Inf is implicit.
inline constexpr double k_cmd_latency_bounds[] = {
  10e-6, 25e-6, 50e-6, 100e-6, 250e-6, 500e-6,
  1e-3, 2.5e-3, 5e-3, 10e-3, 25e-3, 50e-3, 100e-3, 250e-3, 500e-3, 1.0,
};
inline constexpr double k_fsync_latency_bounds[] = {
  100e-6, 500e-6, 1e-3, 2.5e-3, 5e-3, 10e-3, 25e-3, 50e-3,
  100e-3, 250e-3, 500e-3, 1.0, 2.5, 5.0,
};

struct Histogram {
  static const size_t k_max_bounds = 24;

  const double *bounds;
  size_t nbounds;
  std::atomic<uint64_t> counts[k_max_bounds + 1];   // non-cumulative; last slot is +Inf
  std::atomic<uint64_t> sum_ns;
  std::atomic<uint64_t> count;

  template <size_t N>
  explicit Histogram(const double (&b)[N]) : bounds(b), nbounds(N), sum_ns(0), count(0) {
    static_assert(N <= k_max_bounds, "too many buckets");
    for (size_t i = 0; i <= k_max_bounds; ++i) counts[i].store(0, std::memory_order_relaxed);
  }

  void observe_ns(uint64_t ns) {
    double sec = (double)ns / 1e9;
    size_t i = 0;
    while (i < nbounds && sec > bounds[i]) ++i;      // first bucket with sec <= bound
    counts[i].fetch_add(1, std::memory_order_relaxed);
    sum_ns.fetch_add(ns, std::memory_order_relaxed);
    count.fetch_add(1, std::memory_order_relaxed);
  }
};

struct MetricsWriter {
  std::string out;

  // `# HELP` + `# TYPE` header; call once per metric family, before its samples.
  void family(const char *name, const char *help, const char *type);

  // name{labels} value   (labels is "" or e.g. cmd="get",code="2" built with label()/join)
  void sample(const char *name, const std::string &labels, uint64_t value);
  void sample(const char *name, const std::string &labels, double value);

  // complete histogram family (HELP, TYPE, cumulative buckets, _sum, _count)
  void histogram(const char *name, const char *help, const Histogram &h);
};

// k="v" with Prometheus escaping (backslash, double quote, newline)
std::string metrics_label(const char *key, const std::string &value);
// join two label strings with a comma, tolerating empties
std::string metrics_join(const std::string &a, const std::string &b);
