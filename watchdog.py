import csv
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
from huggingface_hub import HfApi, hf_hub_download
from huggingface_hub.hf_api import RepoFile

HKT = ZoneInfo("Asia/Hong_Kong")
QUALITY_LOG = Path("quality_log.csv")
SRPE_TARGETS_FILE = Path("srpe_targets.json")

STALE_HOURS = float(os.environ.get("WATCHDOG_STALE_HOURS", "36"))
MIN_SRPE_OK = int(os.environ.get("WATCHDOG_MIN_SRPE_OK", "13"))

TIER1_CORE = [
    "hkma_hibor_daily",
    "hkma_interbank_liquidity_daily",
    "hkma_residential_mortgage_monthly",
    "rvd_private_domestic_price_index_monthly",
    "rvd_private_domestic_rent_index_monthly",
    "cci_constituent_estates",
    "ha_tps_sale_transactions",
]

TIER2_CORE = [
    "lr_residential_asp_by_price_range",
    "bd_private_building_age_records",
    "rvd_names_of_buildings",
]

TIER2_SOFT_FAIL = [
    "landsd_presale_consent_residential",
]


def parse_utc(ts: str) -> datetime | None:
    if not ts:
        return None
    cleaned = ts.strip().replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(cleaned)
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def load_latest_logs(log_path: Path) -> dict[str, dict]:
    latest: dict[str, dict] = {}
    if not log_path.exists():
        return latest

    with log_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            ds = (row.get("dataset") or "").strip()
            if not ds:
                continue
            dt = parse_utc(row.get("timestamp_utc") or "")
            prev = latest.get(ds)
            if prev is None or (dt and (prev["_dt"] is None or dt >= prev["_dt"])):
                latest[ds] = {
                    "_dt": dt,
                    "timestamp_utc": (row.get("timestamp_utc") or "").strip(),
                    "status": (row.get("status") or "").strip().upper(),
                    "rows_total": int(float(row["rows_total"])) if (row.get("rows_total") or "").strip() else 0,
                    "latest_pk": (row.get("latest_pk") or "").strip(),
                    "note": (row.get("note") or "").strip(),
                }
    return latest


def load_srpe_targets(targets_path: Path, latest_logs: dict[str, dict]) -> list[str]:
    if targets_path.exists():
        raw = json.loads(targets_path.read_text(encoding="utf-8"))
        return [item["development_name"] for item in raw if item.get("development_name")]
    # Fallback: discover from quality_log.csv
    return sorted(k.split("srpe_pilot::", 1)[1] for k in latest_logs if k.startswith("srpe_pilot::"))


def fetch_hf_parquet_map(hf_token: str | None, hf_repo_id: str | None) -> tuple[dict[str, int], str | None]:
    if not hf_repo_id:
        return {}, "HF_REPO_ID is not set in GitHub Actions vars/secrets."
    try:
        api = HfApi(token=hf_token or None)
        tree = api.list_repo_tree(
            repo_id=hf_repo_id,
            path_in_repo="data",
            recursive=True,
            repo_type="dataset",
        )
        parquets = {
            item.path: (item.size or 0)
            for item in tree
            if isinstance(item, RepoFile) and item.path.endswith(".parquet")
        }
        return parquets, None
    except Exception as exc:
        return {}, f"HF API check failed for {hf_repo_id}: {exc}"


def find_hf_parquet_size(parquet_map: dict[str, int], keyword: str) -> tuple[str, int]:
    matches = [(p, sz) for p, sz in parquet_map.items() if keyword.lower() in p.lower()]
    if not matches:
        return "", 0
    matches.sort(key=lambda x: x[0])
    total_size = sum(sz for _, sz in matches)
    return matches[-1][0], total_size



NUMERIC_SCHEMA_EXPECTATIONS = {
    "hkma_hibor_daily": 1,
    "hkma_interbank_liquidity_daily": 1,
    "hkma_residential_mortgage_monthly": 1,
    "rvd_private_domestic_price_index_monthly": 1,
    "rvd_private_domestic_rent_index_monthly": 1,
    "cci_constituent_estates": 1,
    "ha_tps_sale_transactions": 1,
    "lr_residential_asp_by_price_range": 1,
    "bd_private_building_age_records": 1,
    "landsd_presale_consent_residential": 1,
    "srpe_pilot_transactions": 1,
}


def audit_parquet_numeric_schema(hf_token: str | None, hf_repo_id: str | None, hf_path: str, min_num_cols: int) -> str | None:
    if not hf_repo_id or not hf_path:
        return None
    import re as _re
    cjk_re = _re.compile(r"[\u3400-\u9fff\uf900-\ufaff]")
    try:
        local_p = hf_hub_download(
            repo_id=hf_repo_id,
            filename=hf_path,
            repo_type="dataset",
            token=hf_token or None,
            force_download=True,
        )
        df = pd.read_parquet(local_p)
        if df.empty:
            return "parquet_empty(0 rows)"
        cjk_cols = [str(c) for c in df.columns if cjk_re.search(str(c))]
        if cjk_cols:
            return f"cjk_headers({len(cjk_cols)})"
        bad_cols = [str(c) for c in df.columns if str(c).strip().lower().startswith("unnamed:")]
        if bad_cols:
            return f"unnamed_headers({len(bad_cols)})"
        num_cols = sum(1 for c in df.columns if pd.api.types.is_numeric_dtype(df[c]))
        if num_cols < min_num_cols:
            return f"all_string_schema(num_cols={num_cols}<{min_num_cols})"
        return None
    except Exception as exc:
        return f"parquet_read_err({str(exc)[:40]})"


def fmt_size(num_bytes: int) -> str:
    if num_bytes <= 0:
        return "0 B"
    if num_bytes < 1024:
        return f"{num_bytes} B"
    if num_bytes < 1024 * 1024:
        return f"{num_bytes / 1024:.1f} KB"
    return f"{num_bytes / (1024 * 1024):.2f} MB"


def main() -> None:
    now_utc = datetime.now(timezone.utc)
    now_hkt = now_utc.astimezone(HKT)
    checked_str = now_hkt.strftime("%Y-%m-%d %H:%M HKT")

    hf_token = os.environ.get("HF_TOKEN")
    hf_repo_id = os.environ.get("HF_REPO_ID")

    core_failures: list[str] = []
    warnings: list[str] = []

    if not QUALITY_LOG.exists():
        core_failures.append("quality_log.csv not found in repository root.")
    latest_logs = load_latest_logs(QUALITY_LOG)

    parquet_map, hf_err = fetch_hf_parquet_map(hf_token, hf_repo_id)
    if hf_err:
        core_failures.append(hf_err)

    # 1. Audit Tier 1 & Tier 2
    tier_rows_md: list[str] = []
    core_feeds = [(f, "Tier 1", True) for f in TIER1_CORE] + [
        (f, "Tier 2", True) for f in TIER2_CORE
    ] + [(f, "Tier 2 (Soft-fail)", False) for f in TIER2_SOFT_FAIL]

    for feed, tier_label, is_core in core_feeds:
        rec = latest_logs.get(feed)
        hf_path, hf_size = find_hf_parquet_size(parquet_map, feed)
        hf_ok = bool(hf_path and hf_size > 0)

        if rec is None:
            age_str = "N/A"
            status_str = "MISSING"
            rows_str = "0"
            note = "No entry in quality_log.csv"
            icon = "❌" if is_core else "⚠️"
            if is_core:
                core_failures.append(f"[{tier_label}] {feed}: missing in quality_log.csv")
            else:
                warnings.append(f"[{tier_label}] {feed}: missing in quality_log.csv")
        else:
            age_h = (now_utc - rec["_dt"]).total_seconds() / 3600.0 if rec["_dt"] else 9999.0
            age_str = f"{age_h:.1f}h"
            status_str = rec["status"] or "UNKNOWN"
            rows_str = f"{rec['rows_total']:,}"
            note = rec["note"][:60]

            feed_problems = []
            if status_str != "OK":
                feed_problems.append(f"status={status_str}")
            if rec["rows_total"] <= 0:
                feed_problems.append("rows=0")
            if age_h > STALE_HOURS:
                feed_problems.append(f"stale ({age_h:.1f}h > {STALE_HOURS:.0f}h)")
            if not hf_err and not hf_ok:
                feed_problems.append("HF parquet missing/empty")
            elif not hf_err and hf_ok and feed in NUMERIC_SCHEMA_EXPECTATIONS:
                schema_err = audit_parquet_numeric_schema(hf_token, hf_repo_id, hf_path, NUMERIC_SCHEMA_EXPECTATIONS[feed])
                if schema_err:
                    feed_problems.append(schema_err)

            if feed_problems:
                icon = "❌" if is_core else "⚠️"
                msg = f"[{tier_label}] {feed}: {', '.join(feed_problems)}"
                if is_core:
                    core_failures.append(msg)
                else:
                    warnings.append(msg)
            else:
                icon = "✅"

        hf_cell = f"`{fmt_size(hf_size)}`" if hf_ok else ("N/A" if hf_err else "Missing")
        tier_rows_md.append(
            f"| {icon} | {tier_label} | `{feed}` | {status_str} | {rows_str} | {age_str} | {hf_cell} | {note} |"
        )

    # 2. Audit Tier 3 SRPE Pilot
    srpe_targets = load_srpe_targets(SRPE_TARGETS_FILE, latest_logs)
    srpe_ok_count = 0
    srpe_total_rows = 0
    srpe_rows_md: list[str] = []

    for dev in srpe_targets:
        key = f"srpe_pilot::{dev}"
        rec = latest_logs.get(key)
        if rec is None:
            srpe_rows_md.append(f"| ⚠️ | `{dev}` | MISSING | 0 | N/A | No log entry |")
            warnings.append(f"[SRPE] {dev}: missing in quality_log.csv")
            continue

        age_h = (now_utc - rec["_dt"]).total_seconds() / 3600.0 if rec["_dt"] else 9999.0
        is_healthy = rec["status"] == "OK" and rec["rows_total"] > 0 and age_h <= STALE_HOURS
        if is_healthy:
            srpe_ok_count += 1
            srpe_total_rows += rec["rows_total"]
            icon = "✅"
        else:
            icon = "⚠️"
            warnings.append(
                f"[SRPE] {dev}: status={rec['status']}, rows={rec['rows_total']}, age={age_h:.1f}h ({rec['note'][:60]})"
            )
        srpe_rows_md.append(
            f"| {icon} | `{dev}` | {rec['status']} | {rec['rows_total']:,} | {age_h:.1f}h | {rec['latest_pk'] or rec['note'][:60]} |"
        )

    effective_min_srpe = min(MIN_SRPE_OK, len(srpe_targets)) if srpe_targets else 0
    if srpe_ok_count < effective_min_srpe:
        core_failures.append(
            f"[Tier 3 SRPE] Healthy targets {srpe_ok_count}/{len(srpe_targets)} below threshold ({effective_min_srpe})"
        )

    srpe_hf_path, srpe_hf_size = find_hf_parquet_size(parquet_map, "srpe_pilot_transactions.parquet")
    if not hf_err and srpe_hf_size <= 0:
        core_failures.append("[Tier 3 SRPE] HF data/srpe_pilot_transactions.parquet missing or 0 bytes")
    elif not hf_err and srpe_hf_path:
        srpe_schema_err = audit_parquet_numeric_schema(hf_token, hf_repo_id, srpe_hf_path, 1)
        if srpe_schema_err:
            core_failures.append(f"[Tier 3 SRPE] {srpe_schema_err}")

    # 3. Build Markdown Summary
    total_core = len(TIER1_CORE) + len(TIER2_CORE)
    if not core_failures:
        header = (
            f"## ✅ HK Housing Official Data Watchdog — All {total_core} Core Feeds & "
            f"SRPE ({srpe_ok_count}/{len(srpe_targets)}) Healthy"
        )
    else:
        header = f"## ❌ HK Housing Official Data Watchdog — {len(core_failures)} Core Issue(s) Detected"

    lines = [
        header,
        f"- **Checked at**: `{checked_str}`",
        f"- **HF Dataset**: `{hf_repo_id or 'UNSET'}` (`{len(parquet_map)}` Parquet files under `data/`)",
        f"- **Stale Threshold**: `{STALE_HOURS:.0f}h` | **SRPE Threshold**: `>= {effective_min_srpe}/{len(srpe_targets)}`",
        "",
    ]

    if core_failures:
        lines.append("### ❌ Core Failures (Alert Triggered)")
        for err in core_failures:
            lines.append(f"- {err}")
        lines.append("")

    if warnings:
        lines.append("### ⚠️ Non-Blocking Warnings / Soft-Fails")
        for w in warnings:
            lines.append(f"- {w}")
        lines.append("")

    lines.extend([
        "### Tier 1 & Tier 2 Feeds",
        "| | Tier | Dataset | Status | Rows | Age | HF Parquet | Note |",
        "| :-: | :--- | :--- | :-: | --: | --: | --: | :--- |",
        *tier_rows_md,
        "",
        f"### Tier 3 SRPE Pilot ({srpe_ok_count}/{len(srpe_targets)} OK | {srpe_total_rows:,} rows | HF: `{fmt_size(srpe_hf_size)}`)",
        "| | Development | Status | Rows | Age | Info / Note |",
        "| :-: | :--- | :-: | --: | --: | :--- |",
        *srpe_rows_md,
        "",
    ])

    summary_md = "\n".join(lines)
    print(summary_md)

    summary_file = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_file:
        with open(summary_file, "a", encoding="utf-8") as f:
            f.write(summary_md + "\n")

    if core_failures:
        sys.exit(1)


if __name__ == "__main__":
    main()
