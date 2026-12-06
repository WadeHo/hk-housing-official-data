import csv
import io
import json
import os
import re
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
CANCEL_KEYWORDS = ("終止", "撤銷", "未有進展", "terminated", "cancelled", "canceled", "did not proceed")


def clean_cell(val) -> str:
    if val is None:
        return ""
    return re.sub(r"\s+", " ", str(val)).strip()


def extract_price_hkd(cells: list[str]) -> float | None:
    for c in cells:
        for m in PRICE_RE.finditer(c):
            num = float(m.group(1).replace(",", ""))
            # 香港住宅一手成交價合理下限（排除面積或編號誤判）
            if 500_000 <= num <= 2_000_000_000:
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

                    # 檢查前 3 欄是否含法定日期（DD-MM-YYYY 或 DD/MM/YYYY）
                    first_three = cells[:3]
                    dates_in_first_three = [DATE_RE.search(c).group(1) if DATE_RE.search(c) else "" for c in first_three]
                    if not any(dates_in_first_three):
                        continue

                    price_hkd = extract_price_hkd(cells)
                    if price_hkd is None:
                        continue

                    # 判斷是否撻訂／終止／撤銷買賣合約
                    date_col_c = dates_in_first_three[2] if len(dates_in_first_three) >= 3 else ""
                    row_lower = row_text.lower()
                    is_cancelled = bool(date_col_c) or any(kw in row_lower for kw in CANCEL_KEYWORDS)

                    rows_out.append({
                        "development_name": target["development_name"],
                        "developer": target["developer"],
                        "category": target["category"],
                        "page_no": page_idx,
                        "col_a": cells[0] if len(cells) > 0 else "",
                        "col_b": cells[1] if len(cells) > 1 else "",
                        "col_c_termination": cells[2] if len(cells) > 2 else "",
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
        
def resolve_pdf_url(target: dict) -> str:
    if target.get("url"):
        return target["url"]
    page_url = target["page_url"]
    resp = requests.get(page_url, headers=HEADERS, timeout=30)
    resp.raise_for_status()

    # 先將 JSON 內常見的 \/ 還原成 /，再全文掃描 .pdf 連結
    text = resp.text.replace(r"\/", "/")
    matches = re.findall(
        r'((?:https?://|/)[^\s"\'<>\\]+\.pdf(?:\?[^\s"\'<>\\]*)?)',
        text,
        re.IGNORECASE,
    )
    if matches:
        # 優先挑檔名含 ROT / register / transaction 的連結
        rot_matches = [m for m in matches if any(k in m.lower() for k in ("rot", "register", "transaction"))]
        return urljoin(page_url, rot_matches[0] if rot_matches else matches[0])

    if target.get("fallback_url"):
        return target["fallback_url"]
    raise ValueError(f"No PDF link found on {page_url}")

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
            pdf_url = resolve_pdf_url(target)
            resp = requests.get(pdf_url, headers=HEADERS, timeout=60)
            resp.raise_for_status()
            parsed_rows, total_pages = parse_register_pdf(resp.content, {**target, "url": pdf_url})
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
