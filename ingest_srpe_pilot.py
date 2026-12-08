import csv
import io
import json
import os
import re
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urljoin
from zoneinfo import ZoneInfo

import pandas as pd
import pdfplumber
import requests
from huggingface_hub import HfApi

from housing_schema import (
    align_merged_dtypes,
    download_existing_parquet,
    guard_full_replace_regression,
    upload_parquet_with_retry,
    validate_housing_quality_gate,
)

HKT = ZoneInfo("Asia/Hong_Kong")
TMP_DIR = Path("data_tmp")
TMP_DIR.mkdir(exist_ok=True)
QUALITY_LOG = Path("quality_log.csv")
TARGETS_FILE = Path("srpe_targets.json")
HEADERS = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36"}

DATE_RE = re.compile(r"\b(\d{1,2}[-/]\d{1,2}[-/]\d{4})\b")
PRICE_RE = re.compile(r"(?:HK\$|\$)?\s*([1-9]\d{0,2}(?:,\d{3})+(?:\.\d{1,2})?)")
CANCEL_STATUS_RE = re.compile(
    r"(?:交易再未有進展|買賣合約(?:已)?終止|已撤銷|transaction\s+has\s+not\s+proceeded|did\s+not\s+proceed\s+further|agreement\s+(?:was\s+)?terminated|cancelled\s+on)",
    re.IGNORECASE,
)


def clean_cell(val) -> str:
    if val is None:
        return ""
    normalized = unicodedata.normalize("NFKC", str(val))
    return re.sub(r"\s+", " ", normalized).strip()


def normalize_date_iso(raw_date: str) -> str | None:
    if not raw_date:
        return None
    m = DATE_RE.search(raw_date)
    if not m:
        return None
    token = m.group(1).replace("/", "-")
    for fmt in ("%d-%m-%Y",):
        try:
            return datetime.strptime(token, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None


def extract_price_hkd(cells: list[str], category: str = "private") -> float | None:
    # 租置計劃 (TPS) / 居屋單位成交價常低於 50 萬港元
    min_price = 100_000 if category.lower() in ("tps", "hos") else 500_000
    # Prefer statutory price columns (index 3..8) before scanning trailing payment/remark cells
    search_order = cells[3:9] + cells[:3] + cells[9:]
    for c in search_order:
        for m in PRICE_RE.finditer(c):
            num = float(m.group(1).replace(",", ""))
            if min_price <= num <= 2_000_000_000:
                return num
    return None


def parse_register_pdf(pdf_bytes: bytes, target: dict) -> tuple[list[dict], int]:
    if not pdf_bytes[:4] == b"%PDF":
        raise ValueError(f"Not a valid PDF file from {target['url']}")

    rows_out = []
    with pdfplumber.open(io.BytesIO(pdf_bytes)) as pdf:
        total_pages = len(pdf.pages)
        for page_idx, page in enumerate(pdf.pages, start=1):
            tables = page.extract_tables() or []
            for table in tables:
                for raw_row in table:
                    cells = [clean_cell(c) for c in raw_row]
                    if not any(cells):
                        continue

                    row_text = " | ".join(c for c in cells if c)
                    if "Date of PASP" in row_text or "成交金額" in row_text or "Description of Residential" in row_text:
                        continue

                    first_four = cells[:4]
                    dates_in_first_four = [DATE_RE.search(c).group(1) if DATE_RE.search(c) else "" for c in first_four]
                    if not any(dates_in_first_four[:3]):
                        continue

                    price_hkd = extract_price_hkd(cells, category=target.get("category", "private"))
                    if price_hkd is None:
                        continue

                    date_offset = 1 if (not dates_in_first_four[0] and len(dates_in_first_four) >= 2 and bool(dates_in_first_four[1])) else 0
                    pasp_raw = dates_in_first_four[date_offset] if len(dates_in_first_four) > date_offset else ""
                    asp_raw = dates_in_first_four[date_offset + 1] if len(dates_in_first_four) > date_offset + 1 else ""
                    term_raw = dates_in_first_four[date_offset + 2] if len(dates_in_first_four) > date_offset + 2 else ""

                    # Check statutory termination date OR explicit cancellation phrase (avoid boilerplate false positives)
                    term_col_text = cells[date_offset + 2] if len(cells) > date_offset + 2 else ""
                    is_cancelled = bool(term_raw) or bool(CANCEL_STATUS_RE.search(term_col_text)) or bool(CANCEL_STATUS_RE.search(row_text))

                    col_a_val = cells[0] if len(cells) > 0 else ""
                    col_b_val = cells[1] if len(cells) > 1 else ""
                    col_c_val = cells[2] if len(cells) > 2 else ""
                    rows_out.append({
                        "development_name": target["development_name"],
                        "developer": target["developer"],
                        "category": target["category"],
                        "page_no": page_idx,
                        "col_a": col_a_val,
                        "col_b": col_b_val,
                        "col_c_termination": col_c_val,
                        "pasp_date_iso": normalize_date_iso(pasp_raw),
                        "asp_date_iso": normalize_date_iso(asp_raw),
                        "termination_date_iso": normalize_date_iso(term_raw),
                        "transaction_price_hkd": float(price_hkd),
                        "is_cancelled": bool(is_cancelled),
                        "raw_row_text": row_text[:600],
                        "source_pdf_url": target["url"],
                    })
    return rows_out, total_pages


def merge_srpe_by_development(
    old_df: pd.DataFrame | None,
    new_df: pd.DataFrame,
    succeeded_devs: set[str],
) -> pd.DataFrame:
    """Replace only developments that succeeded today; preserve historical rows for temporarily failing targets."""
    if old_df is None or old_df.empty or "development_name" not in old_df.columns:
        merged = new_df.copy()
    else:
        kept_old = old_df[~old_df["development_name"].isin(succeeded_devs)].copy()
        if not kept_old.empty:
            kept_old, aligned_new = align_merged_dtypes(kept_old, new_df)
            merged = pd.concat([kept_old, aligned_new], ignore_index=True)
        else:
            merged = new_df.copy()
    guard_full_replace_regression(old_df, merged, "srpe_pilot_transactions", min_retention_ratio=0.85)
    validate_housing_quality_gate(merged, "srpe_pilot_transactions")
    return merged


def append_quality_log(row: dict) -> None:
    file_exists = QUALITY_LOG.exists()
    fieldnames = ["timestamp_utc", "timestamp_hkt", "dataset", "status", "rows_total", "latest_pk", "note"]
    with QUALITY_LOG.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if not file_exists:
            writer.writeheader()
        writer.writerow(row)


def resolve_pdf_candidates(target: dict) -> list[str]:
    if target.get("url"):
        return [target["url"]]
    page_url = target["page_url"]
    candidates: list[str] = []
    try:
        resp = requests.get(page_url, headers=HEADERS, timeout=30)
        resp.raise_for_status()
        text = resp.text.replace(r"\/", "/")
        matches = re.findall(
            r'((?:https?://|/)[^\s"\'<>\\]+\.pdf(?:\?[^\s"\'<>\\]*)?)',
            text,
            re.IGNORECASE,
        )
        rot_matches = [m for m in matches if any(k in m.lower() for k in ("rot", "register", "transaction"))]
        other_matches = [m for m in matches if m not in rot_matches]
        for m in rot_matches + other_matches:
            full = urljoin(page_url, m)
            if full not in candidates:
                candidates.append(full)
    except Exception:
        pass

    if target.get("fallback_url") and target["fallback_url"] not in candidates:
        candidates.append(target["fallback_url"])
    if not candidates:
        raise ValueError(f"No PDF link found on {page_url}")
    return candidates


def run_pipeline() -> None:
    now_utc = datetime.now(timezone.utc)
    now_hkt = now_utc.astimezone(HKT)
    ts_utc = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    ts_hkt = now_hkt.isoformat(timespec="seconds")

    hf_token = os.environ.get("HF_TOKEN")
    hf_repo_id = os.environ.get("HF_REPO_ID")
    hf_api = HfApi(token=hf_token) if hf_token and hf_repo_id else None

    targets = json.loads(TARGETS_FILE.read_text(encoding="utf-8"))
    all_rows = []
    succeeded_devs: set[str] = set()

    for target in targets:
        dev = target["development_name"]
        try:
            cand_urls = resolve_pdf_candidates(target)
            pdf_url = None
            pdf_bytes = None
            last_fetch_err = None
            for cand in cand_urls:
                try:
                    resp = requests.get(cand, headers=HEADERS, timeout=60)
                    resp.raise_for_status()
                    if resp.content[:4] == b"%PDF":
                        pdf_url = cand
                        pdf_bytes = resp.content
                        break
                    last_fetch_err = f"Not a valid PDF file from {cand}"
                except Exception as fe:
                    last_fetch_err = str(fe)
            if pdf_bytes is None or pdf_url is None:
                raise ValueError(last_fetch_err or f"No valid PDF downloaded for {dev}")
            parsed_rows, total_pages = parse_register_pdf(pdf_bytes, {**target, "url": pdf_url})
            if not parsed_rows:
                raise ValueError("0 transaction rows extracted")

            cancelled_cnt = sum(1 for r in parsed_rows if r["is_cancelled"])
            all_rows.extend(parsed_rows)
            succeeded_devs.add(dev)

            append_quality_log({
                "timestamp_utc": ts_utc,
                "timestamp_hkt": ts_hkt,
                "dataset": f"srpe_pilot::{dev}",
                "status": "OK",
                "rows_total": len(parsed_rows),
                "latest_pk": f"pages={total_pages}|cancelled={cancelled_cnt}",
                "note": "parsed_ok",
            })
            print(f"[OK] {dev}: {len(parsed_rows)} rows, {cancelled_cnt} cancelled ({total_pages} pages)")
        except Exception as exc:
            append_quality_log({
                "timestamp_utc": ts_utc,
                "timestamp_hkt": ts_hkt,
                "dataset": f"srpe_pilot::{dev}",
                "status": "SOFT_FAIL",
                "rows_total": 0,
                "latest_pk": "",
                "note": str(exc)[:200],
            })
            print(f"[SOFT_FAIL] {dev}: {exc}")

    if not all_rows:
        raise RuntimeError("No SRPE pilot PDF rows extracted across all targets")

    new_df = pd.DataFrame(all_rows)
    new_df["ingested_at_utc"] = ts_utc
    new_df["ingested_at_hkt"] = ts_hkt

    path_in_repo = "data/srpe_pilot_transactions.parquet"
    old_df = download_existing_parquet(hf_token, hf_repo_id, path_in_repo) if hf_api else None
    merged = merge_srpe_by_development(old_df, new_df, succeeded_devs)

    local_path = TMP_DIR / "srpe_pilot_transactions.parquet"
    merged.to_parquet(local_path, index=False)
    upload_parquet_with_retry(hf_api, local_path, path_in_repo, hf_repo_id, f"Update srpe_pilot_transactions ({ts_utc})")

    print(f"[DONE] SRPE Pilot uploaded: {len(merged)} total rows across {len(succeeded_devs)}/{len(targets)} freshly parsed PDFs")


if __name__ == "__main__":
    run_pipeline()
