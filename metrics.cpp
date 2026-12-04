#include <stdio.h>
#include <string.h>
#include "include/metrics.h"

std::string metrics_label(const char *key, const std::string &value) {
  std::string out = key;
  out += "=\"";
  for (char c : value) {
    if (c == '\\') out += "\\\\";
    else if (c == '"') out += "\\\"";
    else if (c == '\n') out += "\\n";
    else out += c;
  }
  out += '"';
  return out;
}

std::string metrics_join(const std::string &a, const std::string &b) {
  if (a.empty()) return b;
  if (b.empty()) return a;
  return a + "," + b;
}

void MetricsWriter::family(const char *name, const char *help, const char *type) {
  out += "# HELP ";
  out += name;
  out += ' ';
  out += help;
  out += "\n# TYPE ";
  out += name;
  out += ' ';
  out += type;
  out += '\n';
}

static void put_sample(std::string &out, const std::string &name, const std::string &labels,
                       const char *value) {
  out += name;
  if (!labels.empty()) {
    out += '{';
    out += labels;
    out += '}';
  }
  out += ' ';
  out += value;
  out += '\n';
}

void MetricsWriter::sample(const char *name, const std::string &labels, uint64_t value) {
  char buf[32];
  snprintf(buf, sizeof(buf), "%llu", (unsigned long long)value);
  put_sample(out, name, labels, buf);
}

void MetricsWriter::sample(const char *name, const std::string &labels, double value) {
  char buf[40];
  snprintf(buf, sizeof(buf), "%.9g", value);
  put_sample(out, name, labels, buf);
}

void MetricsWriter::histogram(const char *name, const char *help, const Histogram &h) {
  family(name, help, "histogram");
  // Snapshot first so buckets, sum and count come from one coherent-enough view.
  uint64_t counts[Histogram::k_max_bounds + 1];
  for (size_t i = 0; i <= h.nbounds; ++i) {
    counts[i] = h.counts[i].load(std::memory_order_relaxed);
  }
  uint64_t sum_ns = h.sum_ns.load(std::memory_order_relaxed);

  std::string bucket = std::string(name) + "_bucket";
  uint64_t cumulative = 0;
  for (size_t i = 0; i < h.nbounds; ++i) {
    cumulative += counts[i];
    char le[40];
    snprintf(le, sizeof(le), "%g", h.bounds[i]);
    sample(bucket.c_str(), metrics_label("le", le), cumulative);
  }
  cumulative += counts[h.nbounds];
  sample(bucket.c_str(), metrics_label("le", "+Inf"), cumulative);
  sample((std::string(name) + "_sum").c_str(), "", (double)sum_ns / 1e9);
  // _count must equal the +Inf bucket, so derive it from the same snapshot
  sample((std::string(name) + "_count").c_str(), "", cumulative);
}
