// Copyright 2026 Myria AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "mooncake_v2/common/prometheus.h"

#include <algorithm>
#include <cassert>
#include <cinttypes>
#include <cmath>
#include <cstdio>

#include "mooncake_v2/common/version.h"

namespace mooncake::v2::prom {

std::vector<uint64_t> ExponentialBuckets(uint64_t first, double factor,
                                         uint64_t last) {
    assert(first > 0 && factor > 1.0);
    std::vector<uint64_t> bounds;
    for (double bound = static_cast<double>(first);; bound *= factor) {
        const auto rounded = static_cast<uint64_t>(std::llround(bound));
        // Rounding repeats a bound only while factor * bound - bound < 1.
        if (bounds.empty() || rounded > bounds.back()) {
            bounds.push_back(rounded);
        }
        if (rounded >= last) return bounds;
    }
}

Histogram::Histogram(const std::vector<uint64_t>& bounds)
    : bounds_(&bounds),
      counts_(std::make_unique<std::atomic<uint64_t>[]>(bounds.size() + 1)) {
    for (size_t k = 0; k <= bounds.size(); ++k) counts_[k] = 0;
}

void Histogram::Observe(uint64_t value) {
    const auto& b = *bounds_;
    // Prometheus buckets are `le`: a value equal to a bound is in it.
    const size_t k = static_cast<size_t>(
        std::lower_bound(b.begin(), b.end(), value) - b.begin());
    counts_[k].fetch_add(1, std::memory_order_relaxed);
    sum_.fetch_add(value, std::memory_order_relaxed);
}

Histogram::Snapshot Histogram::Get() const {
    Snapshot s;
    s.counts.resize(bounds_->size() + 1);
    for (size_t k = 0; k < s.counts.size(); ++k) {
        s.counts[k] = counts_[k].load(std::memory_order_relaxed);
        s.count += s.counts[k];
    }
    s.sum = sum_.load(std::memory_order_relaxed);
    return s;
}

std::string Writer::Label(std::string_view name, std::string_view value) {
    std::string out(name);
    out += "=\"";
    for (char c : value) {
        if (c == '\\' || c == '"') {
            out += '\\';
            out += c;
        } else if (c == '\n') {
            out += "\\n";
        } else {
            out += c;
        }
    }
    out += '"';
    return out;
}

void Writer::Header(std::string_view name, std::string_view type,
                    std::string_view help) {
    out_ << "# HELP " << name << ' ' << help << '\n'
         << "# TYPE " << name << ' ' << type << '\n';
}

void Writer::Name(std::string_view name, std::string_view suffix,
                  std::string_view labels) {
    out_ << name << suffix;
    if (labels_.empty() && labels.empty()) return;
    out_ << '{' << labels_;
    if (!labels_.empty() && !labels.empty()) out_ << ',';
    out_ << labels << '}';
}

void Writer::HistogramSamples(std::string_view name,
                              const prom::Histogram& histogram,
                              std::string_view labels) {
    HistogramSamples(name, histogram.bounds(), histogram.Get(), labels);
}

void Writer::HistogramSamples(std::string_view name,
                              const std::vector<uint64_t>& bounds,
                              const Histogram::Snapshot& s,
                              std::string_view labels) {
    std::string with(labels);
    if (!with.empty()) with += ',';
    uint64_t cumulative = 0;
    for (size_t k = 0; k <= bounds.size(); ++k) {
        cumulative += k < s.counts.size() ? s.counts[k] : 0;
        char le[48];
        if (k < bounds.size()) {
            // As 1.x writes it ("50.000000"): during an upgrade 1.x and 2.0
            // series sum by `le` into one histogram.
            std::snprintf(le, sizeof(le), "le=\"%f\"",
                          static_cast<double>(bounds[k]));
        } else {
            std::snprintf(le, sizeof(le), "le=\"+Inf\"");
        }
        Name(name, "_bucket", with + le);
        out_ << ' ' << cumulative << '\n';
    }
    Name(name, "_sum", labels);
    out_ << ' ' << s.sum << '\n';
    Name(name, "_count", labels);
    out_ << ' ' << s.count << '\n';
}

void Writer::Histogram(std::string_view name, std::string_view help,
                       const prom::Histogram& histogram) {
    Header(name, "histogram", help);
    HistogramSamples(name, histogram);
}

void BuildInfo(Writer& w) {
    w.Header("mooncake_build_info", "gauge",
             "Always 1; the version and the git commit this process was "
             "built from");
    w.Sample("mooncake_build_info", 1,
             Writer::Label("version", Version()) + "," +
                 Writer::Label("git_commit", GitCommit()));
}

}  // namespace mooncake::v2::prom
