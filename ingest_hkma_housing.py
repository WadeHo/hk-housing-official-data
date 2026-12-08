import csv
import os
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from huggingface_hub import HfApi, hf_hub_download
try:
    from huggingface_hub.errors import EntryNotFoundError
except ImportError:
    from huggingface_hub.utils import EntryNotFoundError

from housing_schema import align_merged_dtypes, clean_and_type_dataframe

HKT = ZoneInfo("Asia/Hong_Kong")
TMP_DIR = Path("data_tmp")
TMP_DIR.mkdir(exist_ok=True)
QUALITY_LOG = Path("quality_log.csv")

ENDPOINTS = [
    {
        "name": "hkma_hibor_daily",
        "url": "https://api.hkma.gov.hk/public/market-data-and-statistics/monthly-statistical-bulletin/er-ir/hk-interbank-ir-daily",
        "params": {"segment": "hibor.fixing"},
        "pk": "end_of_day",
        "max_pages": 15,
    },
    {
        "name": "hkma_interbank_liquidity_daily",
        "url": "https://api.hkma.gov.hk/public/market-data-and-statistics/daily-monetary-statistics/daily-figures-interbank-liquidity",
        "params": {},
        "pk": "end_of_date",
        "max_pages": 15,
    },
    {
        "name": "hkma_residential_mortgage_monthly",
        "url": "https://api.hkma.gov.hk/public/market-data-and-statistics/monthly-statistical-bulletin/banking/residential-mortgage-survey",
        "params": {},
        "pk": "end_of_month",
        "max_pages": 5,
    },
]


def fetch_hkma_records(url: str, base_params: dict, max_pages: int) -> list[dict]:
    records = []
    offset = 0
    for _ in range(max_pages):
        params = {**base_params, "offset": offset}
        resp = requests.get(url, params=params, timeout=30)
        resp.raise_for_status()
        payload = resp.json()
        batch = payload.get("result", {}).get("records", [])
        if not batch:
            break
        records.extend(batch)
        if len(batch) < 100:
            break
        offset += len(batch)
    return records


def append_quality_log(row: dict) -> None:
    file_exists = QUALITY_LOG.exists()
    fieldnames = ["timestamp_utc", "timestamp_hkt", "dataset", "status", "rows_total", "latest_pk", "note"]
    with QUALITY_LOG.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not file_exists:
            writer.writeheader()
        writer.writerow(row)


def run_pipeline() -> None:
    now_utc = datetime.now(timezone.utc)
    now_hkt = now_utc.astimezone(HKT)
    ts_utc = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    ts_hkt = now_hkt.isoformat(timespec="seconds")

    hf_token = os.environ.get("HF_TOKEN")
    hf_repo_id = os.environ.get("HF_REPO_ID")
    hf_api = HfApi(token=hf_token) if hf_token and hf_repo_id else None

    for ep in ENDPOINTS:
        name = ep["name"]
        pk = ep["pk"]
        path_in_repo = f"data/{name}.parquet"
        local_path = TMP_DIR / f"{name}.parquet"

        try:
            new_records = fetch_hkma_records(ep["url"], ep["params"], ep["max_pages"])
            df_new = pd.DataFrame(new_records)
            if df_new.empty or pk not in df_new.columns:
                raise ValueError(f"Empty response or missing primary key '{pk}'")

            df_new = clean_and_type_dataframe(df_new, force_text_cols=(pk,))
            df_new["ingested_at_utc"] = ts_utc
            df_new["ingested_at_hkt"] = ts_hkt

            # 若 Hugging Face 已有舊檔，先拉回合併去重（僅 EntryNotFoundError 才開新檔，網路異常直接中斷防洗掉歷史）
            if hf_api:
                try:
                    existing_file = hf_hub_download(
                        repo_id=hf_repo_id,
                        filename=path_in_repo,
                        repo_type="dataset",
                        token=hf_token,
                        force_download=True,
                    )
                    df_old = pd.read_parquet(existing_file)
                    df_old = align_merged_dtypes(df_old, df_new)
                    df_merged = pd.concat([df_old, df_new], ignore_index=True)
                except EntryNotFoundError:
                    df_merged = df_new
            else:
                df_merged = df_new

            df_merged = df_merged.dropna(subset=[pk])
            df_merged = df_merged.drop_duplicates(subset=[pk], keep="last").sort_values(by=pk).reset_index(drop=True)

            # Data Quality Gate 斷言
            assert df_merged.duplicated(subset=[pk]).sum() == 0, f"Duplicate PK detected in {name}"
            if name == "hkma_hibor_daily" and "ir_1m" in df_merged.columns:
                assert pd.api.types.is_numeric_dtype(df_merged["ir_1m"]), "ir_1m must be numeric dtype"
                ir_1m = df_merged["ir_1m"].dropna()
                assert ((ir_1m >= 0) & (ir_1m <= 25)).all(), "ir_1m out of valid range (0-25%)"

            df_merged.to_parquet(local_path, index=False)

            if hf_api:
                hf_api.upload_file(
                    path_or_fileobj=str(local_path),
                    path_in_repo=path_in_repo,
                    repo_id=hf_repo_id,
                    repo_type="dataset",
                    commit_message=f"Update {name} ({ts_utc})",
                )

            latest_pk = str(df_merged[pk].iloc[-1])
            append_quality_log({
                "timestamp_utc": ts_utc,
                "timestamp_hkt": ts_hkt,
                "dataset": name,
                "status": "OK",
                "rows_total": len(df_merged),
                "latest_pk": latest_pk,
                "note": "uploaded_to_hf" if hf_api else "local_dry_run",
            })
            print(f"[OK] {name}: {len(df_merged)} rows (latest={latest_pk})")

        except Exception as exc:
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
            raise


if __name__ == "__main__":
    run_pipeline()
