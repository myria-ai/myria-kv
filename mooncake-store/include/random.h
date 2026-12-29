#pragma once

#include <algorithm>
#include <concepts>
#include <cstddef>
#include <random>
#include <stdexcept>
#include <vector>

namespace mooncake {

using RandomEngine = std::mt19937_64;

namespace detail {

template <typename Result, std::integral DistributionInteger,
          std::uniform_random_bit_generator Generator>
Result sampleUniform(Result lower_bound, Result upper_bound,
                     Generator& generator) {
    std::uniform_int_distribution<DistributionInteger> distribution(
        static_cast<DistributionInteger>(lower_bound),
        static_cast<DistributionInteger>(upper_bound));
    return static_cast<Result>(distribution(generator));
}

}  // namespace detail

// Returns the pseudo-random engine shared by random helpers on this thread.
// The engine is seeded once per thread and is not safe to use from another
// thread.
inline RandomEngine& threadLocalRandomEngine() {
    thread_local RandomEngine engine = [] {
        std::random_device device;
        std::seed_seq seed{device(), device(), device(), device(),
                           device(), device(), device(), device()};
        return RandomEngine(seed);
    }();
    return engine;
}

template <std::uniform_random_bit_generator Generator>
size_t randomIndex(size_t upper_bound, Generator& generator) {
    if (upper_bound == 0) {
        throw std::invalid_argument("randomIndex upper bound must be positive");
    }
    std::uniform_int_distribution<size_t> distribution(0, upper_bound - 1);
    return distribution(generator);
}

// Returns an unbiased random index in [0, upper_bound).
inline size_t randomIndex(size_t upper_bound) {
    return randomIndex(upper_bound, threadLocalRandomEngine());
}

// Returns index i of `weights` with probability weights[i] / sum. Negative
// weights count as zero; when they are all zero, every index is equally
// likely.
template <std::uniform_random_bit_generator Generator>
size_t randomWeightedIndex(const std::vector<double>& weights,
                           Generator& generator) {
    if (weights.empty()) {
        throw std::invalid_argument("randomWeightedIndex weights are empty");
    }
    double sum = 0;
    for (const double weight : weights) {
        sum += std::max(weight, 0.0);
    }
    if (!(sum > 0)) {
        return randomIndex(weights.size(), generator);
    }
    double target = std::uniform_real_distribution<double>(0, sum)(generator);
    size_t last_positive = 0;
    for (size_t i = 0; i < weights.size(); ++i) {
        const double weight = std::max(weights[i], 0.0);
        if (weight <= 0) {
            continue;
        }
        if (target < weight) {
            return i;
        }
        target -= weight;
        last_positive = i;
    }
    // Rounding left target at or past the last weight.
    return last_positive;
}

inline size_t randomWeightedIndex(const std::vector<double>& weights) {
    return randomWeightedIndex(weights, threadLocalRandomEngine());
}

template <std::integral Integer, std::uniform_random_bit_generator Generator>
Integer randomUniform(Integer lower_bound, Integer upper_bound,
                      Generator& generator) {
    if (lower_bound > upper_bound) {
        throw std::invalid_argument(
            "randomUniform lower bound must not exceed upper bound");
    }
    if constexpr (std::signed_integral<Integer>) {
        return detail::sampleUniform<Integer, long long>(
            lower_bound, upper_bound, generator);
    } else {
        return detail::sampleUniform<Integer, unsigned long long>(
            lower_bound, upper_bound, generator);
    }
}

// Returns an unbiased random integer in [lower_bound, upper_bound].
template <std::integral Integer>
Integer randomUniform(Integer lower_bound, Integer upper_bound) {
    return randomUniform(lower_bound, upper_bound, threadLocalRandomEngine());
}

}  // namespace mooncake
