// Unit tests for the Prometheus text writer and Histogram.
#include <assert.h>
#include <stdio.h>
#include <string>
#include "../include/metrics.h"

static bool has(const std::string &hay, const std::string &needle) {
  return hay.find(needle) != std::string::npos;
}

static void test_bucket_boundaries_are_inclusive() {
  static const double b[] = {0.001, 0.01};
  Histogram h(b);
  h.observe_ns(1000000);       // exactly 1ms   -> le=0.001
  h.observe_ns(1000001);       // just over     -> le=0.01
  h.observe_ns(10000000);      // exactly 10ms  -> le=0.01
  h.observe_ns(10000001);      // just over     -> +Inf
  assert(h.counts[0] == 1 && h.counts[1] == 2 && h.counts[2] == 1);
  assert(h.count == 4);
}

static void test_histogram_exposition_is_cumulative() {
  static const double b[] = {0.001, 0.01};
  Histogram h(b);
  h.observe_ns(500000);
  h.observe_ns(5000000);
  h.observe_ns(5000000);
  h.observe_ns(2000000000);
  MetricsWriter w;
  w.histogram("t_seconds", "test", h);
  assert(has(w.out, "# TYPE t_seconds histogram\n"));
  assert(has(w.out, "t_seconds_bucket{le=\"0.001\"} 1\n"));
  assert(has(w.out, "t_seconds_bucket{le=\"0.01\"} 3\n"));
  assert(has(w.out, "t_seconds_bucket{le=\"+Inf\"} 4\n"));
  assert(has(w.out, "t_seconds_count 4\n"));       // must equal the +Inf bucket
  assert(has(w.out, "t_seconds_sum 2.0105\n"));
}

static void test_empty_histogram() {
  static const double b[] = {1.0};
  Histogram h(b);
  MetricsWriter w;
  w.histogram("e_seconds", "empty", h);
  assert(has(w.out, "e_seconds_bucket{le=\"1\"} 0\n"));
  assert(has(w.out, "e_seconds_bucket{le=\"+Inf\"} 0\n"));
  assert(has(w.out, "e_seconds_sum 0\n"));
  assert(has(w.out, "e_seconds_count 0\n"));
}

static void test_label_escaping_and_join() {
  assert(metrics_label("k", "plain") == "k=\"plain\"");
  assert(metrics_label("k", "a\"b\\c\nd") == "k=\"a\\\"b\\\\c\\nd\"");
  assert(metrics_join("", "b=\"1\"") == "b=\"1\"");
  assert(metrics_join("a=\"1\"", "") == "a=\"1\"");
  assert(metrics_join("a=\"1\"", "b=\"2\"") == "a=\"1\",b=\"2\"");
}

static void test_counter_and_gauge_samples() {
  MetricsWriter w;
  w.family("x_total", "help text", "counter");
  w.sample("x_total", metrics_label("cmd", "get"), (uint64_t)18446744073709551615ull);
  w.sample("y", "", 0.5);
  assert(has(w.out, "# HELP x_total help text\n# TYPE x_total counter\n"));
  assert(has(w.out, "x_total{cmd=\"get\"} 18446744073709551615\n"));
  assert(has(w.out, "y 0.5\n"));
}

int main() {
  test_bucket_boundaries_are_inclusive();
  test_histogram_exposition_is_cumulative();
  test_empty_histogram();
  test_label_escaping_and_join();
  test_counter_and_gauge_samples();
  printf("test_metrics: all tests passed\n");
  return 0;
}
