import csv
import io
import json
import os
import re
import unicodedata
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo
from urllib.parse import urljoin

import pandas as pd
import pdfplumber
import requests
from huggingface_hub import HfApi

HKT = ZoneInfo("Asia/Hong_Kong")
TMP_DIR = Path("data_tmp")
TMP_DIR.mkdir(exist_ok=True)
QUALITY_LOG = Path("quality_log.csv")
TARGETS_FILE = Path("srpe_targets.json")
HEADERS = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36"}

DATE_RE = re.compile(r"\b(\d{1,2}[-/]\d{1,2}[-/]\d{4})\b")
PRICE_RE = re.compile(r"(?:HK\$|\$)?\s*([1-9]\d{0,2}(?:,\d{3})+(?:\.\d{1,2})?)")
CANCEL_KEYWORDS = ("終止", "撤銷", "未有進展", "terminated", "cancelled", "canceled", "did not proceed", "not proceeded further", "not proceeded")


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
    # 租置計劃 (TPS) 單位成交價常低於 50 萬港元（約 15 萬至 50 萬），依類別設定合理下限
    min_price = 100_000 if category.lower() in ("tps", "hos") else 500_000
    for c in cells:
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
                    # 跳過表頭列
                    if "Date of PASP" in row_text or "成交金額" in row_text or "Description of Residential" in row_text:
                        continue

                    # 檢查前 4 欄是否含法定日期（相容 HOS/TPS 第 0 欄為序號或單位編號而日期右移一欄之版面）
                    first_four = cells[:4]
                    dates_in_first_four = [DATE_RE.search(c).group(1) if DATE_RE.search(c) else "" for c in first_four]
                    if not any(dates_in_first_four[:3]):
                        continue

                    price_hkd = extract_price_hkd(cells, category=target.get("category", "private"))
                    if price_hkd is None:
                        continue

                    # 偵測是否為「序號/編號置前」版面（col 0 無日期、col 1 才是 PASP 日期），避免把 col 2 的正常 ASP 日期誤判為撻訂
                    date_offset = 1 if (not dates_in_first_four[0] and len(dates_in_first_four) >= 2 and bool(dates_in_first_four[1])) else 0
                    pasp_raw = dates_in_first_four[date_offset] if len(dates_in_first_four) > date_offset else ""
                    asp_raw = dates_in_first_four[date_offset + 1] if len(dates_in_first_four) > date_offset + 1 else ""
                    term_raw = dates_in_first_four[date_offset + 2] if len(dates_in_first_four) > date_offset + 2 else ""

                    row_lower = row_text.lower()
                    is_cancelled = bool(term_raw) or any(kw in row_lower for kw in CANCEL_KEYWORDS)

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
                        "transaction_price_hkd": price_hkd,
                        "is_cancelled": is_cancelled,
                        "raw_row_text": row_text[:600],
                        "source_pdf_url": target["url"],
                    })
    return rows_out, total_pages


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
    success_count = 0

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
            success_count += 1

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

    df = pd.DataFrame(all_rows)
    df["ingested_at_utc"] = ts_utc
    df["ingested_at_hkt"] = ts_hkt

    local_path = TMP_DIR / "srpe_pilot_transactions.parquet"
    df.to_parquet(local_path, index=False)

    if hf_api and hf_repo_id:
        hf_api.upload_file(
            path_or_fileobj=str(local_path),
            path_in_repo="data/srpe_pilot_transactions.parquet",
            repo_id=hf_repo_id,
            repo_type="dataset",
            commit_message=f"Update srpe_pilot_transactions ({ts_utc})",
        )

    print(f"[DONE] SRPE Pilot uploaded: {len(df)} total rows across {success_count}/{len(targets)} PDFs")


if __name__ == "__main__":
    run_pipeline()
