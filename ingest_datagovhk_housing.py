import csv
import io
import os
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from huggingface_hub import HfApi

from housing_schema import (
    clean_and_type_dataframe,
    download_existing_parquet,
    guard_full_replace_regression,
    upload_parquet_with_retry,
    validate_housing_quality_gate,
)

HKT = ZoneInfo("Asia/Hong_Kong")
TMP_DIR = Path("data_tmp")
TMP_DIR.mkdir(exist_ok=True)
QUALITY_LOG = Path("quality_log.csv")
CKAN_API = "https://data.gov.hk/en-data/api/3/action/package_show"


def get_ckan_resources(dataset_id: str) -> list[dict]:
    resp = requests.get(CKAN_API, params={"id": dataset_id}, timeout=30)
    resp.raise_for_status()
    payload = resp.json()
    if not payload.get("success"):
        raise RuntimeError(f"CKAN API failed for {dataset_id}")
    return payload["result"].get("resources", [])


def find_resource_url(resources: list[dict], fmt: str, must_contain: list[str]) -> str:
    fmt_upper = fmt.upper()
    for res in resources:
        res_fmt = str(res.get("format", "")).upper()
        name = str(res.get("name", "")).lower()
        url = str(res.get("url", ""))
        if fmt_upper in res_fmt and all(k.lower() in name for k in must_contain):
            return url.replace("http://", "https://", 1)
    raise ValueError(f"Resource not found for format={fmt}, keywords={must_contain}")


def parse_csv_text_df(text: str, header_anchor: str | None = None) -> pd.DataFrame:
    """Parse CSV text while skipping leading title-banner lines (e.g. RVD 1.4M.csv / 1.3M.csv)."""
    lines = text.splitlines()
    skiprows = 0
    if header_anchor:
        anchor_low = header_anchor.strip().lower()
        for idx, line in enumerate(lines[:15]):
            cells = [c.strip().strip('"').lower() for c in next(csv.reader([line]))]
            if anchor_low in cells:
                skiprows = idx
                break
    else:
        for idx, line in enumerate(lines[:10]):
            cells = [c.strip().strip('"') for c in next(csv.reader([line]))]
            non_empty = [c for c in cells if c]
            if len(cells) >= 3 and len(non_empty) <= 1:
                skiprows = idx + 1
            else:
                break

    df = pd.read_csv(io.StringIO(text), dtype=str, keep_default_na=False, skiprows=skiprows)
    df.columns = [str(c).strip() for c in df.columns]
    return df


def fetch_csv_df(url: str, header_anchor: str | None = None) -> pd.DataFrame:
    resp = requests.get(url, timeout=45)
    resp.raise_for_status()
    for enc in ("utf-8-sig", "utf-8", "cp1252", "latin1"):
        try:
            text = resp.content.decode(enc)
            return parse_csv_text_df(text, header_anchor=header_anchor)
        except Exception:
            continue
    raise ValueError(f"Failed to decode CSV from {url}")


def fetch_json_df(url: str) -> pd.DataFrame:
    resp = requests.get(url, timeout=45)
    resp.raise_for_status()
    data = resp.json()
    if isinstance(data, list):
        return pd.json_normalize(data)
    if isinstance(data, dict):
        for val in data.values():
            if isinstance(val, list) and val and isinstance(val[0], dict):
                return pd.json_normalize(val)
    raise ValueError(f"Unsupported JSON structure from {url}")


def append_quality_log(row: dict) -> None:
    file_exists = QUALITY_LOG.exists()
    fieldnames = ["timestamp_utc", "timestamp_hkt", "dataset", "status", "rows_total", "latest_pk", "note"]
    with QUALITY_LOG.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not file_exists:
            writer.writeheader()
        writer.writerow(row)


def save_and_upload(
    df: pd.DataFrame,
    name: str,
    ts_utc: str,
    ts_hkt: str,
    hf_api: HfApi | None,
    hf_token: str | None,
    hf_repo_id: str | None,
) -> None:
    if df.empty:
        raise ValueError(f"Empty dataframe for {name}")

    df = clean_and_type_dataframe(df, normalize_headers=True)
    df["ingested_at_utc"] = ts_utc
    df["ingested_at_hkt"] = ts_hkt
    validate_housing_quality_gate(df, name)

    local_path = TMP_DIR / f"{name}.parquet"
    path_in_repo = f"data/{name}.parquet"

    if hf_api and hf_repo_id:
        old_df = download_existing_parquet(hf_token, hf_repo_id, path_in_repo)
        guard_full_replace_regression(old_df, df, name, min_retention_ratio=0.85)

    df.to_parquet(local_path, index=False)
    upload_parquet_with_retry(hf_api, local_path, path_in_repo, hf_repo_id, f"Update {name} ({ts_utc})")

    num_cols = sum(1 for c in df.columns if pd.api.types.is_numeric_dtype(df[c]))
    append_quality_log({
        "timestamp_utc": ts_utc,
        "timestamp_hkt": ts_hkt,
        "dataset": name,
        "status": "OK",
        "rows_total": len(df),
        "latest_pk": f"cols={len(df.columns)}|num={num_cols}",
        "note": "uploaded_to_hf" if hf_api else "local_dry_run",
    })
    print(f"[OK] {name}: {len(df)} rows, {len(df.columns)} cols ({num_cols} numeric)")


def run_pipeline() -> None:
    now_utc = datetime.now(timezone.utc)
    now_hkt = now_utc.astimezone(HKT)
    ts_utc = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    ts_hkt = now_hkt.isoformat(timespec="seconds")

    hf_token = os.environ.get("HF_TOKEN")
    hf_repo_id = os.environ.get("HF_REPO_ID")
    hf_api = HfApi(token=hf_token) if hf_token and hf_repo_id else None

    tasks = [
        (
            "rvd_private_domestic_price_index_monthly",
            lambda: fetch_csv_df("https://www.rvd.gov.hk/datagovhk/1.4M.csv", header_anchor="Month"),
        ),
        (
            "rvd_private_domestic_rent_index_monthly",
            lambda: fetch_csv_df(
                find_resource_url(
                    get_ckan_resources("hk-rvd-tsinfo_rvd-property-market-statistics"),
                    "CSV",
                    ["private domestic", "rental indices", "monthly"],
                ),
                header_anchor="Month",
            ),
        ),
        (
            "cci_constituent_estates",
            lambda: fetch_csv_df(
                find_resource_url(
                    get_ckan_resources("centaline-centanetod-ccipropertyinfo"),
                    "CSV",
                    ["cci"],
                )
            ),
        ),
        (
            "ha_tps_sale_transactions",
            lambda: fetch_json_df(
                find_resource_url(
                    get_ckan_resources("hk-housing-tpssale-tpssale"),
                    "JSON",
                    ["english"],
                )
            ),
        ),
    ]

    failures = []
    for name, loader in tasks:
        try:
            df = loader()
            save_and_upload(df, name, ts_utc, ts_hkt, hf_api, hf_token, hf_repo_id)
        except Exception as exc:
            failures.append((name, str(exc)))
            append_quality_log({
                "timestamp_utc": ts_utc,
                "timestamp_hkt": ts_hkt,
                "dataset": name,
                "status": "ERROR",
                "rows_total": 0,
                "latest_pk": "",
                "note": str(exc)[:200],
            })
            print(f"[ERROR] {name}: {exc}")

    if failures:
        raise RuntimeError(f"Failed datasets: {failures}")


if __name__ == "__main__":
    run_pipeline()
