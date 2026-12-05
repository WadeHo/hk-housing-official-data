import csv
import io
import os
import re
import xml.etree.ElementTree as ET
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from huggingface_hub import HfApi

HKT = ZoneInfo("Asia/Hong_Kong")
TMP_DIR = Path("data_tmp")
TMP_DIR.mkdir(exist_ok=True)
QUALITY_LOG = Path("quality_log.csv")
CKAN_API = "https://data.gov.hk/en-data/api/3/action/package_show"


def strip_ns(tag: str) -> str:
    return tag.split("}", 1)[-1] if "}" in tag else tag


def get_ckan_resources(dataset_id: str) -> list[dict]:
    resp = requests.get(CKAN_API, params={"id": dataset_id}, timeout=30)
    resp.raise_for_status()
    payload = resp.json()
    if not payload.get("success"):
        raise RuntimeError(f"CKAN API failed for {dataset_id}")
    return payload["result"].get("resources", [])


def to_https(url: str) -> str:
    return str(url).replace("http://", "https://", 1)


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

    df = df.dropna(how="all").reset_index(drop=True)
    for col in df.columns:
        df[col] = df[col].fillna("").astype(str).str.strip()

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
        "latest_pk": f"cols={len(df.columns)}",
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
        resp = requests.get(url, timeout=45)
        resp.raise_for_status()
        data = resp.json()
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
    resp = requests.get(url, timeout=90)
    resp.raise_for_status()
    for enc in ("utf-8-sig", "utf-8", "cp1252", "latin1"):
        try:
            df = pd.read_csv(io.StringIO(resp.content.decode(enc)), dtype=str, keep_default_na=False)
            df.columns = [str(c).strip() for c in df.columns]
            return df
        except Exception:
            continue
    raise ValueError("Failed to decode BD CSV")


def load_landsd_presale_gml() -> pd.DataFrame:
    resources = get_ckan_resources("hk-landsd-openmap-lao-pcrd")
    gml_res = [r for r in resources if "GML" in str(r.get("format", "")).upper() or str(r.get("url", "")).lower().endswith(".gml")]
    if not gml_res:
        raise ValueError("GML resource not found for hk-landsd-openmap-lao-pcrd")
    resp = requests.get(to_https(gml_res[0]["url"]), timeout=60)
    resp.raise_for_status()
    root = ET.fromstring(resp.content)

    rows = []
    for elem in root.iter():
        if strip_ns(elem.tag) in ("featureMember", "member"):
            for feat in list(elem):
                rec = {}
                for child in feat.iter():
                    tag = strip_ns(child.tag)
                    if len(child) == 0 and child.text and child.text.strip():
                        txt = child.text.strip()
                        # 略過過長的幾何多邊形座標串，保留乾淨屬性與單點座標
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
    # 找出最常重複出現且內含子欄位的紀錄標籤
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
        resp = requests.get(to_https(res["url"]), timeout=90)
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
        ("lr_residential_asp_by_price_range", load_lr_consideration_all_years),
        ("bd_private_building_age_records", load_bd_building_age),
        ("landsd_presale_consent_residential", load_landsd_presale_gml),
        ("rvd_names_of_buildings", load_rvd_names_of_buildings),
    ]

    failures = []
    for name, loader in tasks:
        try:
            df = loader()
            save_and_upload(df, name, ts_utc, ts_hkt, hf_api, hf_repo_id)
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
        raise RuntimeError(f"Failed Tier 2 datasets: {failures}")


if __name__ == "__main__":
    run_pipeline()
