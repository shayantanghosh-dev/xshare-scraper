import unittest

from demo_pipeline import build_report
from utils.sync import prepare_records, sync_records
from demo_pipeline import MemoryClient


class PipelineTests(unittest.TestCase):
    def test_fixture_report_is_deterministic(self):
        report = build_report()
        self.assertEqual(report, build_report())
        self.assertEqual(set(report["categories"]), {"hackathons", "internships", "jobs", "scholarships"})
        self.assertEqual(sum(c["inserted"] for c in report["categories"].values()), 13)
        for name, c in report["categories"].items():
            self.assertEqual(c["received"], c["inserted"] + c["duplicates"] + c["rejected"])
            self.assertEqual(c["replay_inserted"], 0)
            self.assertEqual(c["replay_updated"], c["inserted"])
            self.assertEqual(c["replay_removed"], 0)
            self.assertEqual(c["inserted"], len(report["opportunities"][name]))

    def test_invalid_urls_and_rows(self):
        valid = {"url": "https://example.invalid/path"}
        malformed = [None, [], {}, {"url": " https://example.invalid"}, {"url": "https://u:p@example.invalid"},
                     {"url": "https://example.invalid:99999"}, {"url": "https://foo\\bar"},
                     {"url": "https://example.invalid/a\nb"}]
        rows, stats = prepare_records([valid, *malformed, {**valid, "title": "last"}])
        self.assertEqual(rows, [{**valid, "title": "last"}])
        self.assertEqual(stats, {"duplicates": 1, "rejected": len(malformed)})

    def test_invalid_batch_size(self):
        for size in (0, -1, True, 1.5):
            with self.assertRaises(ValueError):
                sync_records(MemoryClient(), "jobs", [], batch_size=size)
