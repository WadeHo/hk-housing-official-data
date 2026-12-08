import csv
import io
import json
import os
import re
import xml.etree.ElementTree as ET
import zipfile
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from huggingface_hub import HfApi

from housing_schema import clean_and_type_dataframe

HKT = ZoneInfo("Asia/Hong_Kong")
TMP_DIR = Path("data_tmp")
TMP_DIR.mkdir(exist_ok=True)
QUALITY_LOG = Path("quality_log.csv")
CKAN_API = "https://data.gov.hk/en-data/api/3/action/package_show"
HEADERS = {"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36"}


def strip_ns(tag: str) -> str:
    return tag.split("}", 1)[-1] if "}" in tag else tag


def get_ckan_resources(dataset_id: str) -> list[dict]:
    resp = requests.get(CKAN_API, params={"id": dataset_id}, headers=HEADERS, timeout=30)
    resp.raise_for_status()
    payload = resp.json()
    if not payload.get("success"):
        raise RuntimeError(f"CKAN API failed for {dataset_id}")
    return payload["result"].get("resources", [])


def to_https(url: str) -> str:
    return str(url).replace("http://", "https://", 1)


def decode_csv_bytes(raw: bytes) -> pd.DataFrame:
    for enc in ("utf-8-sig", "utf-8", "cp1252", "latin1"):
        try:
            df = pd.read_csv(io.StringIO(raw.decode(enc)), dtype=str, keep_default_na=False)
            df.columns = [str(c).strip() for c in df.columns]
            return df
        except Exception:
            continue
    raise ValueError("Failed to decode CSV bytes")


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
    hf_repo_id: str | None,
) -> None:
    if df.empty:
        raise ValueError(f"Empty dataframe for {name}")

    df = clean_and_type_dataframe(df)
    df["ingested_at_utc"] = ts_utc
    df["ingested_at_hkt"] = ts_hkt

    local_path = TMP_DIR / f"{name}.parquet"
    path_in_repo = f"data/{name}.parquet"
    df.to_parquet(local_path, index=False)

    if hf_api and hf_repo_id:
        hf_api.upload_file(
            path_or_fileobj=str(local_path),
            path_in_repo=path_in_repo,
            repo_id=hf_repo_id,
            repo_type="dataset",
            commit_message=f"Update {name} ({ts_utc})",
        )

    append_quality_log({
        "timestamp_utc": ts_utc,
        "timestamp_hkt": ts_hkt,
        "dataset": name,
        "status": "OK",
        "rows_total": len(df),
        "latest_pk": f"cols={len(df.columns)}|num={sum(1 for c in df.columns if pd.api.types.is_numeric_dtype(df[c]))}",
        "note": "uploaded_to_hf" if hf_api else "local_dry_run",
    })
    print(f"[OK] {name}: {len(df)} rows, {len(df.columns)} cols")


def load_lr_consideration_all_years() -> pd.DataFrame:
    resources = get_ckan_resources("hk-lr-data5-landreg")
    json_res = [r for r in resources if "JSON" in str(r.get("format", "")).upper()]
    frames = []
    for res in json_res:
        url = to_https(res["url"])
        name = str(res.get("name", ""))
        m = re.search(r"(19|20)\d{2}", name) or re.search(r"(19|20)\d{2}", url)
        year = m.group(0) if m else "unknown"
        resp = requests.get(url, headers=HEADERS, timeout=45)
        resp.raise_for_status()
        # 修正：使用 utf-8-sig 剝離香港政府 JSON 常見的 UTF-8 BOM
        data = json.loads(resp.content.decode("utf-8-sig"))
        if isinstance(data, list) and data:
            sub = pd.json_normalize(data)
            sub.insert(0, "year", year)
            frames.append(sub)
    if not frames:
        raise ValueError("No JSON records found for hk-lr-data5-landreg")
    df = pd.concat(frames, ignore_index=True)
    df.columns = [str(c).strip() for c in df.columns]
    return df


def load_bd_building_age() -> pd.DataFrame:
    resources = get_ckan_resources("hk-bd-opendata-building-information")
    csv_res = [r for r in resources if "CSV" in str(r.get("format", "")).upper()]
    if not csv_res:
        raise ValueError("CSV resource not found for hk-bd-opendata-building-information")
    url = to_https(csv_res[0]["url"])
    resp = requests.get(url, headers=HEADERS, timeout=90)
    resp.raise_for_status()

    buf = io.BytesIO(resp.content)
    # 修正：CSDI 下載端點通常回傳 ZIP 壓縮包，先檢查並自動解壓內部 CSV
    if zipfile.is_zipfile(buf):
        frames = []
        with zipfile.ZipFile(buf) as zf:
            csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv") and not n.startswith("__MACOSX")]
            if not csv_names:
                raise ValueError(f"ZIP contains no CSV: {zf.namelist()}")
            for cname in csv_names:
                frames.append(decode_csv_bytes(zf.read(cname)))
        return pd.concat(frames, ignore_index=True)

    return decode_csv_bytes(resp.content)


def load_landsd_presale_gml() -> pd.DataFrame:
    resources = get_ckan_resources("hk-landsd-openmap-lao-pcrd")
    # Prefer direct downloadable GML/ZIP/XML links over interactive CSDI geoportal HTML pages
    candidates = [
        r for r in resources
        if ("GML" in str(r.get("format", "")).upper() or str(r.get("url", "")).lower().endswith((".gml", ".zip", ".xml")))
    ]
    candidates.sort(key=lambda r: (1 if "geoportal" in str(r.get("url", "")).lower() else 0))
    if not candidates:
        raise ValueError("GML resource not found for hk-landsd-openmap-lao-pcrd")

    raw = None
    url = ""
    last_err = ""
    for res in candidates:
        cand_url = to_https(res["url"])
        resp = requests.get(cand_url, headers=HEADERS, timeout=60)
        resp.raise_for_status()
        cand_raw = resp.content
        preview = cand_raw[:200].decode("utf-8", errors="ignore").strip().lower()
        if preview.startswith("<!doctype html") or preview.startswith("<html"):
            last_err = f"Received HTML portal page instead of GML from {cand_url}"
            continue
        raw = cand_raw
        url = cand_url
        break
    if raw is None:
        raise ValueError(last_err or "No direct non-HTML GML resource available from CKAN")
    buf = io.BytesIO(raw)
    if zipfile.is_zipfile(buf):
        with zipfile.ZipFile(buf) as zf:
            gml_names = [n for n in zf.namelist() if n.lower().endswith((".gml", ".xml")) and not n.startswith("__MACOSX")]
            if not gml_names:
                raise ValueError(f"ZIP contains no GML/XML: {zf.namelist()}")
            raw = zf.read(gml_names[0])

    head_preview = raw[:200].decode("utf-8", errors="ignore").strip().lower()
    if head_preview.startswith("<!doctype html") or head_preview.startswith("<html"):
        raise ValueError(f"Received HTML instead of GML from {url}")

    root = ET.fromstring(raw)
    rows = []
    for elem in root.iter():
        if strip_ns(elem.tag) in ("featureMember", "member"):
            for feat in list(elem):
                rec = {}
                for child in feat.iter():
                    tag = strip_ns(child.tag)
                    if len(child) == 0 and child.text and child.text.strip():
                        txt = child.text.strip()
                        if tag in ("posList", "coordinates") and len(txt) > 300:
                            continue
                        rec[tag] = txt
                if rec:
                    rows.append(rec)
    if not rows:
        raise ValueError("No feature rows parsed from LandsD GML")
    return pd.DataFrame(rows)


def parse_generic_xml_records(xml_bytes: bytes) -> list[dict]:
    root = ET.fromstring(xml_bytes)
    tag_counts = Counter(strip_ns(e.tag) for e in root.iter() if len(e) >= 2)
    if not tag_counts:
        return []
    record_tag, _ = tag_counts.most_common(1)[0]

    rows = []
    for elem in root.iter():
        if strip_ns(elem.tag) == record_tag:
            rec = {}
            for child in elem.iter():
                if child is elem:
                    continue
                if len(child) == 0 and child.text and child.text.strip():
                    rec[strip_ns(child.tag)] = child.text.strip()
            if rec:
                rows.append(rec)
    return rows


def load_rvd_names_of_buildings() -> pd.DataFrame:
    resources = get_ckan_resources("hk-rvd-tsinfo_rvd-names-of-buildings")
    xml_res = [r for r in resources if "XML" in str(r.get("format", "")).upper()]
    if not xml_res:
        raise ValueError("XML resources not found for hk-rvd-tsinfo_rvd-names-of-buildings")
    all_rows = []
    for res in xml_res:
        vol_name = str(res.get("name", ""))
        resp = requests.get(to_https(res["url"]), headers=HEADERS, timeout=90)
        resp.raise_for_status()
        parsed = parse_generic_xml_records(resp.content)
        for r in parsed:
            r["source_volume"] = vol_name
        all_rows.extend(parsed)
    if not all_rows:
        raise ValueError("No records parsed from RVD Names of Buildings XML")
    return pd.DataFrame(all_rows)


def run_pipeline() -> None:
    now_utc = datetime.now(timezone.utc)
    now_hkt = now_utc.astimezone(HKT)
    ts_utc = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    ts_hkt = now_hkt.isoformat(timespec="seconds")

    hf_token = os.environ.get("HF_TOKEN")
    hf_repo_id = os.environ.get("HF_REPO_ID")
    hf_api = HfApi(token=hf_token) if hf_token and hf_repo_id else None

    tasks = [
        ("lr_residential_asp_by_price_range", load_lr_consideration_all_years, False),
        ("bd_private_building_age_records", load_bd_building_age, False),
        ("landsd_presale_consent_residential", load_landsd_presale_gml, True),
        ("rvd_names_of_buildings", load_rvd_names_of_buildings, False),
    ]

    hard_failures = []
    for name, loader, soft_fail in tasks:
        try:
            df = loader()
            save_and_upload(df, name, ts_utc, ts_hkt, hf_api, hf_repo_id)
        except Exception as exc:
            status = "SOFT_FAIL" if soft_fail else "ERROR"
            if not soft_fail:
                hard_failures.append((name, str(exc)))
            append_quality_log({
                "timestamp_utc": ts_utc,
                "timestamp_hkt": ts_hkt,
                "dataset": name,
                "status": status,
                "rows_total": 0,
                "latest_pk": "",
                "note": str(exc)[:200],
            })
            print(f"[{status}] {name}: {exc}")

    if hard_failures:
        raise RuntimeError(f"Failed Tier 2 datasets: {hard_failures}")


if __name__ == "__main__":
    run_pipeline()
