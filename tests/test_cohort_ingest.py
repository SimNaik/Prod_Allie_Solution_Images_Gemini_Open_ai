"""Tests for cohort id-fetch ingest helpers."""

from __future__ import annotations

import unittest

from bot_agent_clickhouse import _identity_pair_where_clauses
from cohort_ingest import cohort_mapping_keys, load_cohort_pairs


class CohortIngestTests(unittest.TestCase):
    def test_identity_pair_sql_escapes_quotes(self):
        sql = _identity_pair_where_clauses([("a'b", "1")])
        self.assertIn("a''b", sql)
        self.assertIn("version_id = '1'", sql)

    def test_mapping_keys(self):
        keys = cohort_mapping_keys([("q", "v")])
        self.assertEqual(keys, frozenset({"q::v"}))


if __name__ == "__main__":
    unittest.main()
