"""Shared schema cleaning & typing helpers for hk-housing-official-data."""
from __future__ import annotations

import re
import unicodedata
from typing import Iterable

import numpy as np
import pandas as pd

MISSING_TOKENS = {"", "-", "--", "n.a.", "n/a", "na", "nil", "null", "none", "nan", "..."}

# Columns that should remain text/identifier even if values look numeric
NON_NUMERIC_TOKEN_RE = re.compile(
    r"(?:^|[^a-z0-9])(date|time|month|year|period|pk|code|id|no|num|ref|tel|phone|fax|"
    r"name|address|street|district|estate|building|block|tower|floor|flat|unit|phase|"
    r"url|link|volume|source|category|developer|remark|note|status|type|desc|text|ingested)(?:$|[^a-z0-9])"
)

_LEADING_ZERO_RE = re.compile(r"^0\d+$")


def normalize_text(val) -> str:
    if val is None or (isinstance(val, float) and np.isnan(val)):
        return ""
    s = unicodedata.normalize("NFKC", str(val))
    return re.sub(r"\s+", " ", s).strip()


def _is_non_numeric_col(col_name: str, force_text: set[str]) -> bool:
    low = col_name.strip().lower()
    if low in force_text:
        return True
    # Allow explicit numeric words like "number_of_...", "no_of_...", "count"
    if any(k in low for k in ("no_of", "no. of", "number of", "count", "amount", "price", "index", "rate", "hibor", "balance", "liquidity", "value", "consideration", "volume_hkd", "age", "storey", "storeys", "unit_count", "units")):
        return False
    return bool(NON_NUMERIC_TOKEN_RE.search(low))


def clean_and_type_dataframe(
    df: pd.DataFrame,
    force_text_cols: Iterable[str] = (),
    min_numeric_ratio: float = 0.85,
) -> pd.DataFrame:
    """Clean whitespace/missing tokens and cast numeric columns out of string dtype."""
    out = df.copy()
    out.columns = [re.sub(r"\s+", " ", str(c)).strip() for c in out.columns]
    out = out.dropna(how="all").reset_index(drop=True)

    force_text = {c.strip().lower() for c in force_text_cols}

    for col in out.columns:
        if pd.api.types.is_bool_dtype(out[col]) or pd.api.types.is_numeric_dtype(out[col]):
            continue

        # Normalize text & convert placeholder missing tokens to NaN
        s = out[col].map(lambda v: None if pd.isna(v) else normalize_text(v))
        s = s.map(lambda v: None if (pd.isna(v) or str(v).lower() in MISSING_TOKENS) else str(v))

        if _is_non_numeric_col(col, force_text):
            out[col] = s
            continue

        non_null = s.dropna()
        if non_null.empty:
            out[col] = s
            continue

        # Preserve zero-padded codes (e.g. "00005") as text
        if non_null.str.match(_LEADING_ZERO_RE).any():
            out[col] = s
            continue

        cleaned = (
            non_null.str.replace(",", "", regex=False)
            .str.replace("%", "", regex=False)
            .str.replace("HK$", "", regex=False)
            .str.replace("$", "", regex=False)
            .str.strip()
        )
        parsed = pd.to_numeric(cleaned, errors="coerce")
        valid_ratio = float(parsed.notna().mean())

        if valid_ratio >= min_numeric_ratio:
            full_cleaned = (
                s.astype("object")
                .map(
                    lambda v: None
                    if pd.isna(v)
                    else str(v).replace(",", "").replace("%", "").replace("HK$", "").replace("$", "").strip()
                )
            )
            num_series = pd.to_numeric(full_cleaned, errors="coerce")
            # Use nullable Int64 if all non-null values are exact integers
            non_na_nums = num_series.dropna()
            if not non_na_nums.empty and np.all(np.isfinite(non_na_nums)) and np.all(non_na_nums == np.floor(non_na_nums)):
                out[col] = num_series.astype("Int64")
            else:
                out[col] = num_series.astype("float64")
        else:
            out[col] = s

    return out


def align_merged_dtypes(old_df: pd.DataFrame, new_df: pd.DataFrame) -> pd.DataFrame:
    """Align old_df numeric dtypes to new_df before concat to prevent object upcasting."""
    aligned_old = old_df.copy()
    for col in new_df.columns:
        if col not in aligned_old.columns:
            continue
        if pd.api.types.is_numeric_dtype(new_df[col]) and not pd.api.types.is_numeric_dtype(aligned_old[col]):
            cleaned = (
                aligned_old[col]
                .map(lambda v: None if pd.isna(v) else normalize_text(v))
                .map(lambda v: None if (pd.isna(v) or str(v).lower() in MISSING_TOKENS) else str(v).replace(",", "").replace("%", "").strip())
            )
            aligned_old[col] = pd.to_numeric(cleaned, errors="coerce")
        elif not pd.api.types.is_numeric_dtype(new_df[col]) and not pd.api.types.is_bool_dtype(new_df[col]):
            aligned_old[col] = aligned_old[col].map(
                lambda v: None
                if (pd.isna(v) or str(v).strip().lower() in MISSING_TOKENS)
                else (str(int(v)) if isinstance(v, (int, float)) and float(v).is_integer() else str(v).strip())
            )
    return aligned_old
