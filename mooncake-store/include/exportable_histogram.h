#pragma once

#include <atomic>
#include <cstdint>
#include <map>
#include <string>
#include <vector>

#include <ylt/metric/histogram.hpp>

namespace mooncake {

// A histogram that can be exported while its samples sum to 0. ylt skips a
// histogram until the sum of its samples is above 0, so the first samples
// after a start are the first value Prometheus sees, and rate() and
// increase() leave them out. After ExportWhileEmpty(), this writes the same
// lines with sum 0 instead of nothing.
class ExportableEmptyHistogram : public ylt::metric::histogram_t {
    using Base = ylt::metric::histogram_t;

   public:
    ExportableEmptyHistogram(std::string name, std::string help,
                             std::vector<double> buckets,
                             std::map<std::string, std::string> labels)
        : Base(std::move(name), std::move(help), buckets, std::move(labels)),
          boundaries_(std::move(buckets)) {}

    void ExportWhileEmpty() {
        export_while_empty_.store(true, std::memory_order_relaxed);
    }

    void serialize(std::string& str) override {
        const size_t size_before = str.size();
        Base::serialize(str);
        if (str.size() != size_before ||
            !export_while_empty_.load(std::memory_order_relaxed)) {
            return;
        }
        // The base wrote nothing because the sum is 0. Write what it would
        // have written, with the same series (its _sum and _count carry no
        // labels).
        serialize_head(str);
        int64_t count = 0;
        auto bucket_counts = get_bucket_counts();
        for (size_t i = 0; i < bucket_counts.size(); ++i) {
            str.append(name_).append("_bucket{");
            if (!labels_name_.empty()) {
                build_label_string(str, labels_name_, labels_value_);
                str.append(",");
            }
            if (i == boundaries_.size()) {
                str.append("le=\"+Inf\"} ");
            } else {
                str.append("le=\"")
                    .append(std::to_string(boundaries_[i]))
                    .append("\"} ");
            }
            count += bucket_counts[i]->value();
            str.append(std::to_string(count)).append("\n");
        }
        str.append(name_).append("_sum 0\n");
        str.append(name_)
            .append("_count ")
            .append(std::to_string(count))
            .append("\n");
    }

   private:
    std::vector<double> boundaries_;
    std::atomic<bool> export_while_empty_{false};
};

}  // namespace mooncake
