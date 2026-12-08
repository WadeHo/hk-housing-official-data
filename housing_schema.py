"""Shared schema cleaning, typing, Quality Gate, and row-safe HF upload helpers for hk-housing-official-data."""
from __future__ import annotations

import re
import time
import unicodedata
from pathlib import Path
from typing import Iterable

import numpy as np
import pandas as pd

MISSING_TOKENS = {"", "-", "--", "n.a.", "n/a", "na", "nil", "null", "none", "nan", "..."}
CJK_RE = re.compile(r"[\u3400-\u9fff\uf900-\ufaff]")

# Columns that should remain text/identifier even if values look numeric
NON_NUMERIC_TOKEN_RE = re.compile(
    r"(?:^|[^a-z0-9])(date|time|month|period|pk|code|id|no|ref|tel|phone|fax|"
    r"name|address|street|district|estate|building|block|tower|flat|phase|"
    r"url|link|source|category|developer|remark|note|status|type|desc|text|ingested)(?:$|[^a-z0-9])"
)

NUMERIC_ALLOW_KEYWORDS = (
    "no_of", "no. of", "number of", "count", "amount", "price", "index", "rate",
    "hibor", "balance", "liquidity", "value", "consideration", "volume", "age",
    "storey", "storeys", "unit_count", "units", "area", "sqft", "sqm", "latitude",
    "longitude", "completion_year", "year_built", "total", "pct", "ratio", "hkd",
)

_LEADING_ZERO_RE = re.compile(r"^0\d+$")


def normalize_text(val) -> str:
    if val is None or (isinstance(val, float) and np.isnan(val)):
        return ""
    s = unicodedata.normalize("NFKC", str(val))
    return re.sub(r"\s+", " ", s).strip()


def normalize_col_name(name: str) -> str:
    s = re.sub(r"\s+", " ", str(name)).strip()
    s = s.replace("%", " pct ").replace("HK$", " hkd ").replace("$", " usd ")
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", s)
    s = re.sub(r"[^a-zA-Z0-9]+", "_", s)
    return re.sub(r"_+", "_", s).strip("_").lower()


def normalize_dataframe_headers(df: pd.DataFrame) -> pd.DataFrame:
    """Drop CJK / Unnamed garbage columns and normalize remaining headers to unique snake_case."""
    keep = [
        c for c in df.columns
        if not CJK_RE.search(str(c)) and not str(c).strip().lower().startswith("unnamed:")
    ]
    out = df[keep].copy()
    seen: dict[str, int] = {}
    new_cols: list[str] = []
    for c in out.columns:
        nc = normalize_col_name(c) or "col"
        cnt = seen.get(nc, 0)
        new_cols.append(nc if cnt == 0 else f"{nc}_{cnt}")
        seen[nc] = cnt + 1
    out.columns = new_cols
    return out.loc[:, ~out.columns.duplicated()].copy()


def _is_non_numeric_col(col_name: str, force_text: set[str]) -> bool:
    low = col_name.strip().lower()
    if low in force_text:
        return True
    if any(k in low for k in NUMERIC_ALLOW_KEYWORDS):
        return False
    return bool(NON_NUMERIC_TOKEN_RE.search(low))


def clean_and_type_dataframe(
    df: pd.DataFrame,
    force_text_cols: Iterable[str] = (),
    min_numeric_ratio: float = 0.85,
    normalize_headers: bool = False,
) -> pd.DataFrame:
    """Clean whitespace/missing tokens and cast numeric columns out of string dtype."""
    out = normalize_dataframe_headers(df) if normalize_headers else df.copy()
    if not normalize_headers:
        out.columns = [re.sub(r"\s+", " ", str(c)).strip() for c in out.columns]
    out = out.dropna(how="all").reset_index(drop=True)

    force_text = {c.strip().lower() for c in force_text_cols}

    for col in out.columns:
        if pd.api.types.is_bool_dtype(out[col]) or pd.api.types.is_numeric_dtype(out[col]):
            continue

        s = out[col].map(lambda v: None if pd.isna(v) else normalize_text(v))
        s = s.map(lambda v: None if (pd.isna(v) or str(v).lower() in MISSING_TOKENS) else str(v))

        if _is_non_numeric_col(col, force_text):
            out[col] = s
            continue

        non_null = s.dropna()
        if non_null.empty:
            out[col] = s
            continue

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
            full_cleaned = s.astype("object").map(
                lambda v: None
                if pd.isna(v)
                else str(v).replace(",", "").replace("%", "").replace("HK$", "").replace("$", "").strip()
            )
            num_series = pd.to_numeric(full_cleaned, errors="coerce")
            non_na_nums = num_series.dropna()
            if not non_na_nums.empty and np.all(np.isfinite(non_na_nums)) and np.all(non_na_nums == np.floor(non_na_nums)):
                out[col] = num_series.astype("Int64")
            else:
                out[col] = num_series.astype("float64")
        else:
            out[col] = s

    return out


def align_merged_dtypes(old_df: pd.DataFrame, new_df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Align old_df and new_df dtypes safely without downgrading numeric columns when new_df is all-null."""
    aligned_old = old_df.copy()
    aligned_new = new_df.copy()
    for col in aligned_new.columns:
        if col not in aligned_old.columns:
            continue
        new_is_num = pd.api.types.is_numeric_dtype(aligned_new[col]) and not pd.api.types.is_bool_dtype(aligned_new[col])
        old_is_num = pd.api.types.is_numeric_dtype(aligned_old[col]) and not pd.api.types.is_bool_dtype(aligned_old[col])
        new_all_na = aligned_new[col].isna().all()
        old_all_na = aligned_old[col].isna().all()

        if old_is_num and new_all_na:
            aligned_new[col] = pd.to_numeric(aligned_new[col], errors="coerce").astype("float64")
        elif new_is_num and not old_is_num:
            cleaned = (
                aligned_old[col]
                .map(lambda v: None if pd.isna(v) else normalize_text(v))
                .map(lambda v: None if (pd.isna(v) or str(v).lower() in MISSING_TOKENS) else str(v).replace(",", "").replace("%", "").strip())
            )
            aligned_old[col] = pd.to_numeric(cleaned, errors="coerce")
        elif pd.api.types.is_bool_dtype(aligned_new[col]) and not pd.api.types.is_bool_dtype(aligned_old[col]):
            aligned_old[col] = aligned_old[col].map(
                lambda v: pd.NA if pd.isna(v) else str(v).strip().lower() in ("true", "1", "y", "yes")
            ).astype("boolean")
            aligned_new[col] = aligned_new[col].astype("boolean")
        elif not new_is_num and not pd.api.types.is_bool_dtype(aligned_new[col]) and not old_all_na:
            aligned_old[col] = aligned_old[col].map(
                lambda v: None
                if (pd.isna(v) or str(v).strip().lower() in MISSING_TOKENS)
                else (str(int(v)) if isinstance(v, (int, float)) and float(v).is_integer() else str(v).strip())
            )
    return aligned_old, aligned_new


def validate_housing_quality_gate(df: pd.DataFrame, dataset_name: str) -> None:
    if df.empty:
        raise ValueError(f"[QualityGate] {dataset_name}: empty dataframe")
    if df.columns.duplicated().any():
        raise ValueError(f"[QualityGate] {dataset_name}: duplicate columns detected")
    cjk_cols = [str(c) for c in df.columns if CJK_RE.search(str(c))]
    if cjk_cols:
        raise ValueError(f"[QualityGate] {dataset_name}: CJK headers detected: {cjk_cols[:5]}")
    bad_cols = [str(c) for c in df.columns if str(c).strip().lower().startswith("unnamed:") or "\n" in str(c)]
    if bad_cols:
        raise ValueError(f"[QualityGate] {dataset_name}: malformed headers detected: {bad_cols[:5]}")


def guard_full_replace_regression(old_df: pd.DataFrame | None, new_df: pd.DataFrame, dataset_name: str, min_retention_ratio: float = 0.80) -> None:
    """Block full-table overwrite if upstream returns a severely truncated dataset."""
    if old_df is None or old_df.empty:
        return
    min_expected = int(len(old_df) * min_retention_ratio)
    if len(new_df) < min_expected:
        raise ValueError(
            f"[RowRegressionGuard] {dataset_name}: refused overwrite ({len(new_df)} rows < {min_retention_ratio*100:.0f}% of existing {len(old_df)} rows)"
        )


def download_existing_parquet(hf_token: str | None, hf_repo_id: str | None, path_in_repo: str) -> pd.DataFrame | None:
    if not (hf_token and hf_repo_id):
        return None
    from huggingface_hub import hf_hub_download
    try:
        from huggingface_hub.errors import EntryNotFoundError
    except ImportError:
        from huggingface_hub.utils import EntryNotFoundError

    for attempt in range(1, 4):
        try:
            existing = hf_hub_download(
                repo_id=hf_repo_id,
                filename=path_in_repo,
                repo_type="dataset",
                token=hf_token,
                force_download=True,
            )
            return pd.read_parquet(existing)
        except EntryNotFoundError:
            return None
        except Exception:
            if attempt == 3:
                raise
            time.sleep(2.0 * attempt)
    return None


def upload_parquet_with_retry(hf_api, local_path: Path, path_in_repo: str, hf_repo_id: str, commit_message: str) -> None:
    if not (hf_api and hf_repo_id):
        return
    for attempt in range(1, 4):
        try:
            hf_api.upload_file(
                path_or_fileobj=str(local_path),
                path_in_repo=path_in_repo,
                repo_id=hf_repo_id,
                repo_type="dataset",
                commit_message=commit_message,
            )
            return
        except Exception:
            if attempt == 3:
                raise
            time.sleep(2.5 * attempt)
