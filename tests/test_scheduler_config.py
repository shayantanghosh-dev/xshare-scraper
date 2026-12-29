import unittest

from utils.scheduler_config import enabled_sources


class SchedulerConfigTests(unittest.TestCase):
    def test_disabled_mode_never_selects_sources(self):
        self.assertEqual(enabled_sources("devfolio,indeed", False), ())

    def test_enabled_mode_requires_explicit_allowlist(self):
        with self.assertRaises(ValueError):
            enabled_sources("", True)

    def test_invalid_source_is_rejected(self):
        with self.assertRaises(ValueError):
            enabled_sources("linkedin,typo", True)

    def test_sources_deduplicated_in_registry_order(self):
        self.assertEqual(
            enabled_sources(" Indeed,devfolio,indeed ", True),
            ("devfolio", "indeed"),
        )


if __name__ == "__main__":
    unittest.main()
