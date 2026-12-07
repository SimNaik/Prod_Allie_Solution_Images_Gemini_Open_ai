"""Unit tests for ClickHouse subject SQL builders (parity with subject_map)."""

import unittest

from subject_map import _EXACT, _IGNORE_EXACT, canonicalize_subject


class CanonicalizeSubjectParityTests(unittest.TestCase):
    def test_exact_map_matches_python(self):
        for raw, expected in _EXACT.items():
            self.assertEqual(canonicalize_subject(raw), expected)
            self.assertEqual(canonicalize_subject(raw.upper()), expected)

    def test_ignored_labels_empty(self):
        for raw in _IGNORE_EXACT:
            self.assertEqual(canonicalize_subject(raw), "")

    def test_prefix_rules(self):
        self.assertEqual(canonicalize_subject("biology/zoology"), "Biology")
        self.assertEqual(canonicalize_subject("chemistry/oc"), "Chemistry")
        self.assertEqual(canonicalize_subject("physics/mechanics"), "Physics")
        self.assertEqual(canonicalize_subject("maths"), "Maths")

    def test_sql_module_imports(self):
        from clickhouse_subject import (
            canonical_subject_from_meta_sql,
            served_subjects_ch_in_list,
            subject_raw_from_meta_sql,
        )

        self.assertIn("JSONExtractArrayRaw", subject_raw_from_meta_sql())
        self.assertIn("multiIf", canonical_subject_from_meta_sql())
        import os

        old = os.environ.get("SVG_PIPELINE_PRODUCT")
        os.environ["SVG_PIPELINE_PRODUCT"] = "jee_mains"
        try:
            self.assertIn("Physics", served_subjects_ch_in_list() or "")
        finally:
            if old is None:
                os.environ.pop("SVG_PIPELINE_PRODUCT", None)
            else:
                os.environ["SVG_PIPELINE_PRODUCT"] = old


class JeeDiagramFlagUnsetTests(unittest.TestCase):
    def test_sql_drops_true_and_false_flags(self):
        import os

        from bot_agent_clickhouse import diagram_flag_unset_sql, _servable_where_extras

        sql = diagram_flag_unset_sql()
        self.assertIn("diagram_required", sql)
        self.assertIn("NOT", sql)
        self.assertIn("'true'", sql)
        self.assertIn("'false'", sql)
        old = os.environ.get("SVG_PIPELINE_PRODUCT")
        try:
            os.environ["SVG_PIPELINE_PRODUCT"] = "jee_mains"
            for product, stream in (
                ("jee_mains", "STREAM_JEE_MAINS"),
                ("pre_medical", "STREAM_PRE_MEDICAL"),
                ("pncf", "STREAM_PRE_NURTURE"),
            ):
                os.environ["SVG_PIPELINE_PRODUCT"] = product
                extras = _servable_where_extras(stream=stream, require_vtag=False, after_id=None)
                self.assertTrue(any("diagram_required" in part for part in extras), product)
        finally:
            if old is None:
                os.environ.pop("SVG_PIPELINE_PRODUCT", None)
            else:
                os.environ["SVG_PIPELINE_PRODUCT"] = old


if __name__ == "__main__":
    unittest.main()
