# Hong Kong Official Housing Data Pipeline (`hk-housing-official-data`)

[![Hugging Face Datasets](https://img.shields.io/badge/Hugging%20Face-Datasets-FFD21E?logo=huggingface&logoColor=black)](https://huggingface.co/datasets/WadeHo/hk-housing-official-data)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Operating Cost](https://img.shields.io/badge/Operating%20Cost-HK%240-brightgreen)](#architecture--governance)

An automated, zero-cost ETL and Intelligent Document Processing (IDP) pipeline that consolidates official Hong Kong housing, mortgage, and property statistics alongside statutory **SRPE (Sales of First-hand Residential Properties Electronic Platform)** transaction register PDFs into standardized **Apache Parquet** datasets hosted on [Hugging Face Datasets](https://huggingface.co/datasets/WadeHo/hk-housing-official-data).

> **100% Official & Statutory Sources Only** — This repository ingests exclusively from official Hong Kong government open-data portals (`DATA.GOV.HK`, HKMA Open API, RVD, Land Registry, Buildings Department, Housing Authority, Lands Department) and statutory SRPE disclosures. It performs **zero scraping of private property portals**.

---

## Why This Project?

Hong Kong's official property market data is fragmented across multiple government departments, file encodings, ZIP archives, and unstructured PDF registers—especially primary-market transaction records and cancellations/forfeitures (撻訂), which are published inside statutory PDF documents.

This project solves that fragmentation with a **HK$0 operating-cost architecture**:
- **Automated Daily Ingestion:** Runs unattended on GitHub Actions (`11:45 HKT` daily) and publishes deduplicated Parquet tables to Hugging Face Datasets.
- **Unstructured PDF Parsing (IDP):** Parses statutory SRPE Register of Transactions PDFs across 16 official development sources (private developments, dynamically tracked HKHS listings, New HOS, and TPS), extracting **11,400+ validated transaction records** including cancellation/forfeiture (`is_cancelled`) flags.
- **Decoupled Read-Only Watchdog:** A separate least-privilege workflow (`contents: read`, `12:30 HKT` daily) independently audits freshness, schema/file integrity, and target pass thresholds on Hugging Face without write access to production data.
- **Soft-Fail Isolation:** Upstream government endpoints with intermittent instability are explicitly isolated as soft-fail feeds so they never block core ingestion runs.

---

## Dataset Catalog

All Parquet outputs are hosted on [Hugging Face Datasets](https://huggingface.co/datasets/WadeHo/hk-housing-official-data) to keep this GitHub repository lightweight (code, workflows, target configs, and `quality_log.csv` only).

### Tier 1 — Macro, Mortgage & Official Market Indices (7 Core Feeds)
| Dataset | Source Department | Cadence | Script | Description |
| :--- | :--- | :--- | :--- | :--- |
| `hkma_hibor_daily` | HKMA Open API | Daily | `ingest_hkma_housing.py` | Daily HIBOR rates (H-plan mortgage benchmark) |
| `hkma_interbank_liquidity_daily` | HKMA Open API | Daily | `ingest_hkma_housing.py` | Aggregate balance and interbank liquidity metrics |
| `hkma_residential_mortgage_monthly` | HKMA Open API | Monthly | `ingest_hkma_housing.py` | Monthly residential mortgage survey statistics |
| `rvd_private_domestic_price_index_monthly` | RVD (`DATA.GOV.HK`) | Monthly | `ingest_datagovhk_housing.py` | Official private domestic price indices by class |
| `rvd_private_domestic_rent_index_monthly` | RVD (`DATA.GOV.HK`) | Monthly | `ingest_datagovhk_housing.py` | Official private domestic rental indices by class |
| `cci_constituent_estates` | `DATA.GOV.HK` | Periodic | `ingest_datagovhk_housing.py` | Major constituent housing estate reference metadata |
| `ha_tps_sale_transactions` | Housing Authority | Periodic | `ingest_datagovhk_housing.py` | Tenants Purchase Scheme (TPS) sale transactions |

### Tier 2 — Registry, Building Master Directory & Supply Pipeline (3 Core + 1 Soft-Fail)
| Dataset | Source Department | Status | Script | Description |
| :--- | :--- | :--- | :--- | :--- |
| `lr_residential_asp_by_price_range` | Land Registry | Core | `ingest_tier2_housing.py` | Monthly residential Agreements for Sale & Purchase by consideration bracket |
| `bd_private_building_age_records` | Buildings Department | Core | `ingest_tier2_housing.py` | Private building age and completion records |
| `rvd_names_of_buildings` | RVD (`DATA.GOV.HK`) | Core | `ingest_tier2_housing.py` | Standardized Hong Kong building name master directory (**20,104 records**) |
| `landsd_presale_consent_residential` | Lands Department | Soft-Fail | `ingest_tier2_housing.py` | Presale consent supply indicator (isolated so upstream GML/endpoint issues do not block Tier 2) |

### Tier 3 — Statutory SRPE Primary Sales Register PDF Parser (IDP)
| Component | Coverage | Script / Config | Key Extracted Fields |
| :--- | :--- | :--- | :--- |
| `srpe_transactions` | **16 official sources** (6 private developments, 1 HKHS dynamic `page_url` target, 7 New HOS, 2 TPS) — **11,400+ records** | `ingest_srpe_pilot.py`<br>`srpe_targets.json` | `development_name`, `phase`, `tower`, `floor`, `flat`, `saleable_area_sqft`, `list_price_hkd`, `transaction_price_hkd`, `is_cancelled` (forfeiture/cancellation flag), `source_pdf_url`, `parsed_at_hkt` |

---

## Architecture & Governance

```text
Official APIs / CSVs / ZIPs / SRPE PDFs
                 │
                 ▼
  GitHub Actions (Daily 11:45 HKT)
  ├── ingest_hkma_housing.py       (Tier 1 - HKMA Open API)
  ├── ingest_datagovhk_housing.py  (Tier 1 - RVD / HA / CCI)
  ├── ingest_tier2_housing.py      (Tier 2 - LR / BD / RVD / LandsD soft-fail)
  └── ingest_srpe_pilot.py         (Tier 3 - SRPE PDF Parser via srpe_targets.json)
                 │
                 ├──► Data Quality Gate (PK deduplication, range checks, coverage logs)
                 │
                 ├──► Hugging Face Datasets (Parquet files under data/)
                 └──► GitHub Repo (quality_log.csv audit trail only)
                 │
                 ▼
  Decoupled Watchdog (Daily 12:30 HKT, contents: read)
  └── watchdog.py audits Tier 1 (7), Tier 2 (3+1), Tier 3 (>=13/16),
      and HF Parquet freshness (<36h) & file size → Actions Summary + email alert
```

### Engineering & Quality Controls
- **Timestamps & Timezone Hygiene:** Standardized `timestamp_utc` (ISO 8601), `timestamp_hkt` (`Asia/Hong_Kong`), and `report_month` (`YYYY-MM`) fields across time-series outputs.
- **Deterministic Quality Gates:** Enforces primary-key deduplication prior to upload, physical/market range sanity checks, BOM stripping, automated CSDI ZIP extraction, and per-PDF row/anomaly logging in `quality_log.csv`.
- **Decoupled Read-Only Monitoring:** `watchdog.py` runs in a separate workflow with strictly read-only repository permissions (`contents: read`), checking all core feeds, SRPE target pass count (`>= 13/16`), and Hugging Face Parquet file freshness (`<= 36 hours`).
- **Secret Hygiene:** Uses a scoped, fine-grained `HF_TOKEN` stored strictly in GitHub Actions Secrets with write access limited to the target dataset repository.

---

## Quick Start (Query Parquet Directly via DuckDB)

You can query the hosted Parquet tables directly from Hugging Face using **DuckDB** without cloning the repository or running local ETL:

```sql
-- Example: inspect the latest RVD private domestic price index directly from Hugging Face
SELECT *
FROM read_parquet('hf://datasets/WadeHo/hk-housing-official-data/data/*.parquet')
LIMIT 10;
```

Or in Python:

```python
import duckdb

# Replace <filename>.parquet with the target dataset file in Hugging Face data/
url = "hf://datasets/WadeHo/hk-housing-official-data/data/hkma_hibor_daily.parquet"
df = duckdb.sql(f"SELECT * FROM read_parquet('{url}') ORDER BY 1 DESC LIMIT 10").df()
print(df)
```

---

## Repository Structure

```text
.
├── .github/workflows/
│   ├── ingest.yml                 # Daily scheduled ingestion (11:45 HKT)
│   └── watchdog.yml               # Read-only health & freshness audit (12:30 HKT)
├── ingest_hkma_housing.py         # Tier 1: HKMA Open API feeds
├── ingest_datagovhk_housing.py    # Tier 1: RVD, HA TPS, and CCI feeds
├── ingest_tier2_housing.py        # Tier 2: LR, BD, RVD buildings, LandsD (soft-fail)
├── ingest_srpe_pilot.py           # Tier 3: SRPE statutory PDF parser (IDP)
├── srpe_targets.json              # Target registry for 16 official SRPE sources
├── watchdog.py                    # Decoupled read-only Watchdog monitor
├── quality_log.csv                # Append-only ingestion & quality audit log
└── requirements.txt               # Python dependencies
```

---

## Data Sources, Attribution & Disclaimer

- **Official Data Attribution:** Source data is provided by the Government of the Hong Kong Special Administrative Region via `DATA.GOV.HK`, the Hong Kong Monetary Authority (HKMA), Rating and Valuation Department (RVD), Land Registry (LR), Buildings Department (BD), Lands Department (LandsD), Hong Kong Housing Authority (HA), and statutory disclosures on the Sales of First-hand Residential Properties Electronic Platform (SRPE).
- **Disclaimer:** This repository is built strictly for open-data engineering, research, and analytical reference. While automated quality checks and Watchdog audits are enforced, parsed PDF records (including SRPE prices and cancellation flags) should always be verified against the original statutory documents before making financial, legal, or property decisions. Nothing in this repository constitutes investment or real estate advice.

---

## Author

**Wade Ho** — [GitHub](https://github.com/WadeHo) | [Hugging Face](https://huggingface.co/WadeHo)
