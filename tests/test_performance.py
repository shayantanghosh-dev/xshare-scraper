"""Bounded, offline workload; not a production SLA or live source benchmark."""
import statistics
import time
import unittest

from utils.sync import prepare_records


class PipelinePerformance(unittest.TestCase):
    def test_synthetic_deduplication_budget(self):
        unique = [{"url": f"https://example.invalid/opportunity/{n}", "title": f"Fixture {n}"} for n in range(10000)]
        records = unique + unique[:1000]
        durations = []
        for _ in range(5):
            start = time.perf_counter()
            prepared, stats = prepare_records(records)
            durations.append((time.perf_counter() - start) * 1000)
            self.assertEqual(len(prepared), 10000)
            self.assertEqual(stats, {"duplicates": 1000, "rejected": 0})
        print(f"Fixture 11,000 rows: median={statistics.median(durations):.1f}ms max={max(durations):.1f}ms")
        self.assertLess(max(durations), 5000, "Offline regression budget exceeded")
