#!/usr/bin/env python3
# Copyright 2026 Myria AI
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Unit tests for the HugeTLB sizing helper."""

from __future__ import annotations

from pathlib import Path
import sys
import unittest


sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_hicache_hugepage_requirements as helper  # noqa: E402


class ParseSizeTest(unittest.TestCase):
    def test_parses_human_readable_units(self) -> None:
        self.assertEqual(helper.parse_size("8gb"), 8 * 1024**3)
        self.assertEqual(helper.parse_size("2MB"), 2 * 1024**2)
        self.assertEqual(helper.parse_size("1.5tb"), int(1.5 * 1024**4))

    def test_rejects_invalid_values(self) -> None:
        with self.assertRaises(ValueError):
            helper.parse_size("eight-gigabytes")


class EvaluateBudgetTest(unittest.TestCase):
    def test_detects_baseline_failure(self) -> None:
        summary = helper.evaluate_budget(
            tp_size=1,
            hicache_size_bytes=80 * 1024**3,
            global_segment_size_bytes=48 * 1024**3,
            arena_pool_size_bytes=0,
            available_bytes=96 * 1024**3,
        )
        self.assertEqual(summary.status, "insufficient_for_baseline")
        self.assertEqual(summary.exit_code, 2)

    def test_detects_partial_arena_budget(self) -> None:
        summary = helper.evaluate_budget(
            tp_size=4,
            hicache_size_bytes=64 * 1024**3,
            global_segment_size_bytes=8 * 1024**3,
            arena_pool_size_bytes=56 * 1024**3,
            available_bytes=320 * 1024**3,
        )
        self.assertEqual(summary.status, "baseline_fits_arena_may_fallback")
        self.assertEqual(summary.exit_code, 1)

    def test_detects_clean_arena_budget(self) -> None:
        summary = helper.evaluate_budget(
            tp_size=4,
            hicache_size_bytes=64 * 1024**3,
            global_segment_size_bytes=8 * 1024**3,
            arena_pool_size_bytes=56 * 1024**3,
            available_bytes=512 * 1024**3,
        )
        self.assertEqual(summary.status, "clean_arena_budget_available")
        self.assertEqual(summary.exit_code, 0)

    def test_supports_planning_only_mode(self) -> None:
        summary = helper.evaluate_budget(
            tp_size=2,
            hicache_size_bytes=56 * 1024**3,
            global_segment_size_bytes=8 * 1024**3,
            arena_pool_size_bytes=56 * 1024**3,
            available_bytes=None,
        )
        self.assertEqual(summary.status, "planning_only")
        self.assertEqual(summary.exit_code, 0)


if __name__ == "__main__":
    unittest.main()
