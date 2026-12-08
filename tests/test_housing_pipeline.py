"""Offline unit tests for hk-housing-official-data."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import housing_schema
import ingest_srpe_pilot
import ingest_tier2_housing


class TestHousingPipeline(unittest.TestCase):
    def test_clean_and_type_allows_area_and_year_numeric_cols(self) -> None:
        raw = pd.DataFrame(
            {
                "Building Name": ["Tower A", "Tower B"],
                "Floor Area (sqft)": ["520.5", "610.0"],
                "Completion Year": ["1998", "2005"],
                "Transaction Volume": ["1,200", "1,450"],
                "Unnamed: 4": ["", ""],
                "中文重複欄": ["甲", "乙"],
            }
        )
        clean = housing_schema.clean_and_type_dataframe(raw, normalize_headers=True)
        self.assertNotIn("Unnamed: 4", clean.columns)
        self.assertNotIn("中文重複欄", clean.columns)
        self.assertTrue(pd.api.types.is_numeric_dtype(clean["floor_area_sqft"]))
        self.assertTrue(pd.api.types.is_numeric_dtype(clean["completion_year"]))
        self.assertTrue(pd.api.types.is_numeric_dtype(clean["transaction_volume"]))
        housing_schema.validate_housing_quality_gate(clean, "test_housing")

    def test_align_preserves_numeric_when_new_is_all_null(self) -> None:
        old_df = pd.DataFrame({"end_of_day": ["2026-12-01"], "ir_1m": [4.25]})
        new_df = pd.DataFrame({"end_of_day": ["2026-12-02"], "ir_1m": [None]})
        old_a, new_a = housing_schema.align_merged_dtypes(old_df, new_df)
        merged = pd.concat([old_a, new_a], ignore_index=True)
        self.assertTrue(pd.api.types.is_numeric_dtype(merged["ir_1m"]))

    def test_row_regression_guard_blocks_truncated_overwrite(self) -> None:
        old_df = pd.DataFrame({"a": range(100)})
        new_df = pd.DataFrame({"a": range(10)})
        with self.assertRaises(ValueError):
            housing_schema.guard_full_replace_regression(old_df, new_df, "test_ds", min_retention_ratio=0.80)

    def test_srpe_per_development_merge_preserves_failed_targets(self) -> None:
        old_df = pd.DataFrame(
            {
                "development_name": ["DEV_A", "DEV_A", "DEV_B", "DEV_B"],
                "transaction_price_hkd": [5_000_000.0, 5_100_000.0, 6_000_000.0, 6_200_000.0],
                "is_cancelled": [False, False, False, True],
            }
        )
        # Only DEV_A succeeded today; DEV_B failed -> DEV_B's historical rows must be preserved!
        new_df = pd.DataFrame(
            {
                "development_name": ["DEV_A", "DEV_A", "DEV_A"],
                "transaction_price_hkd": [5_000_000.0, 5_100_000.0, 5_300_000.0],
                "is_cancelled": [False, False, False],
            }
        )
        merged = ingest_srpe_pilot.merge_srpe_by_development(old_df, new_df, {"DEV_A"})
        self.assertEqual(len(merged), 5)
        self.assertEqual(set(merged["development_name"]), {"DEV_A", "DEV_B"})

    def test_srpe_price_column_priority_and_cancel_regex(self) -> None:
        # Col 9 has a rebate/parking number, col 5 has statutory transaction price
        cells = ["01-12-2026", "05-12-2026", "", "Tower 1", "12A", "$8,500,000", "", "", "", "Car park $1,500,000"]
        self.assertEqual(ingest_srpe_pilot.extract_price_hkd(cells, "private"), 8_500_000.0)
        # Boilerplate disclaimer must NOT trigger false-positive cancellation
        self.assertIsNone(ingest_srpe_pilot.CANCEL_STATUS_RE.search("If terminated by purchaser, 5% deposit forfeited"))
        self.assertIsNotNone(ingest_srpe_pilot.CANCEL_STATUS_RE.search("Transaction has not proceeded further on 06-12-2026"))

    def test_landsd_wfs_geojson_parser(self) -> None:
        sample = {
            "type": "FeatureCollection",
            "features": [
                {
                    "geometry": {"type": "Point", "coordinates": [114.162, 22.266]},
                    "properties": {"OBJECTID": 1, "Development": "Test Dev", "No_of_Units": "450"},
                }
            ],
        }
        df = ingest_tier2_housing.parse_landsd_wfs_geojson(sample)
        self.assertEqual(len(df), 1)
        self.assertAlmostEqual(df.loc[0, "longitude"], 114.162)
        self.assertAlmostEqual(df.loc[0, "latitude"], 22.266)


if __name__ == "__main__":
    unittest.main()
