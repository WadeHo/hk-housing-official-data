# Hong Kong Official Housing Data Pipeline (`hk-housing-official-data`)

[[https://github.com/WadeHo/hk-housing-official-data/actions/workflows/ingest.yml/badge.svg]](https://github.com/WadeHo/hk-housing-official-data/actions/workflows/ingest.yml)
[[https://github.com/WadeHo/hk-housing-official-data/actions/workflows/watchdog.yml/badge.svg]](https://github.com/WadeHo/hk-housing-official-data/actions/workflows/watchdog.yml)
[[https://img.shields.io/badge/License-MIT-blue.svg]](LICENSE.txt)
[[https://img.shields.io/badge/Operating%20Cost-HK%240-brightgreen]](#architecture--governance)

An automated, zero-cost (**`HK$0`**) ETL and Intelligent Document Processing (IDP) pipeline that consolidates Hong Kong housing, mortgage, and property statistics—covering **HKMA** (HIBOR & residential mortgages), **RVD** (private domestic price/rental indices & building directory), **Land Registry**, **Buildings Department**, **Housing Authority**, **Lands Department**, `DATA.GOV.HK` open datasets, and a statutory **SRPE First-Hand Residential Sales Register PDF Parser** (transactions & cancellations/forfeitures)—into schema-normalized **Apache Parquet** outputs for your own private archive or local analytics (**DuckDB** / Python).

> **摘要**：本專案為零成本（`HK$0`）香港樓市官方資料自動化 ETL 管線與法定 PDF 解析系統，100% 採用香港政府 API、`DATA.GOV.HK` 開放數據平台及法定公開披露來源（絕不爬蟲商業地產代理網站）。管線可每日產出標準化 **Apache Parquet** 檔案供私有儲存庫或本地 **DuckDB**／Python 分析，涵蓋金管局 (HKMA) HIBOR 與住宅按揭統計、差估署 (RVD) 私人住宅售價／租金指數與大廈名稱表、土地註冊處 (Land Registry) 買賣合約、屋宇署 (Buildings Department) 樓齡紀錄、地政總署 (LandsD) 預售樓花同意書、`DATA.GOV.HK` 屋苑名冊，以及一手住宅物業銷售資訊網 (SRPE) 法定成交紀錄冊 PDF 自動解析（提取成交價與撻訂／撤銷標記 `is_cancelled`）。

> **Compliance & Storage Note**: This repository open-sources the **ETL pipeline, schema validators, and PDF parser code only**. Generated Parquet archives are kept private and are **not publicly redistributed** in order to respect upstream terms of use—in particular the [SRPE Copyright Notice](https://www.srpe.gov.hk/opip/copyright_notice), which restricts downloaded materials to personal or non-commercial internal use. You can run the pipeline locally or deploy it to your own private storage.

## Why This Project?

Hong Kong's official property market data is fragmented across multiple government departments, title-banner CSVs, CSDI WFS endpoints, ZIP archives, and unstructured PDF registers—especially primary-market transaction records and cancellations/forfeitures (撻訂), which are published inside statutory PDF documents.

This project solves that fragmentation with an **`HK$0` operating-cost architecture**:
- **Automated Daily Ingestion & Fault Isolation:** Orchestrated via Cloudflare Worker Cron -> GitHub Actions `workflow_dispatch`, with fault-isolated Tier 1–3 steps so a single upstream blip never skips downstream datasets.
- **Unstructured Statutory PDF Parsing (IDP):** Parses statutory SRPE Register of Transactions PDFs across a curated pilot registry of 16 official development sources (private developments, dynamically tracked HKHS listings, New HOS, and TPS), extracting **11,400+ validated transaction records** including `transaction_price_hkd` and cancellation/forfeiture (`is_cancelled`) flags, with per-development row-safe merging.
- **Strict Schema Typing & Row-Regression Guards:** Enforces clean `snake_case` headers, numeric typing (`float64`/`int64`), CJK/`Unnamed:` header rejection, and row-retention guards (`>= 80–85%`) via [`housing_schema.py`](housing_schema.py).
- **Decoupled Read-Only Watchdog:** A separate least-privilege workflow (`contents: read`) independently audits **pipeline ingestion freshness** (`<= 36h` since last ETL run), numeric Parquet schemas across all 12 outputs, and SRPE pilot pass thresholds (`>= 13/16` soft-fail tolerance for transient upstream PDF outages) without write access to production data.

## Output Schema Catalog (12 Standardized Parquet Tables)

When deployed to your local directory or private Hugging Face dataset repo, the pipeline produces 12 normalized Parquet tables under `data/`:

### Tier 1 — Macro, Mortgage & Market Indices (7 Core Feeds)
| Parquet Output (`data/...`) | Upstream Source / Provider | Upstream Cadence | Schema Highlights |
| :--- | :--- | :--- | :--- |
| `hkma_hibor_daily.parquet` | HKMA (香港金融管理局 Open API) | Daily | `end_of_day`, `ir_overnight`, `ir_1w`, `ir_1m`, `ir_3m`, `ir_6m`, `ir_12m` (`double`) — H-plan mortgage benchmark |
| `hkma_interbank_liquidity_daily.parquet` | HKMA (香港金融管理局 Open API) | Daily | `end_of_date`, `disc_win_base_rate`, `hibor_overnight`, `hibor_fixing_1m`, `opening_balance`, `closing_balance` (`int64`/`double`, 46 cols) |
| `hkma_residential_mortgage_monthly.parquet` | HKMA (香港金融管理局 Open API) | Monthly | `end_of_month`, `outstanding_loans_amt` (`int64`), `outstanding_loans_amt_mom`/`yoy`, `delinquency_ratio` (`double`, 43 cols) |
| `rvd_private_domestic_price_index_monthly.parquet` | RVD (差餉物業估價署) | Monthly | `month`, `class_a`–`class_e`, `classes_a_b_c`, `classes_d_e`, `all_classes` (`double`, 406 monthly rows since 1993) |
| `rvd_private_domestic_rent_index_monthly.parquet` | RVD (差餉物業估價署) | Monthly | `month`, `class_a`–`class_e`, `classes_a_b_c`, `classes_d_e`, `all_classes` (`double`, 406 monthly rows since 1993) |
| `cci_constituent_estates.parquet` | `DATA.GOV.HK` (Provider: Centaline Property Agency Ltd.) | Periodic | `c_estate`, `e_estate`, `pc_addr`, `pe_addr`, `min_opdate`, `max_opdate`, `blgcount` (`int64`, 150 estates) |
| `ha_tps_sale_transactions.parquet` | Housing Authority (香港房屋委員會) | Periodic | `location`, `estate_name`, `estate_map_latitude`/`longitude` (`double`), `transaction_price` (`int64`), `discount_rate`, `assignment_date` (`157k+` rows) |

### Tier 2 — Registry, Building Master Directory & Supply Pipeline (3 Core + 1 Soft-Fail)
| Parquet Output (`data/...`) | Upstream Source | Status | Schema Highlights |
| :--- | :--- | :--- | :--- |
| `lr_residential_asp_by_price_range.parquet` | Land Registry (土地註冊處) | Core | `year` (`int64`), `range_of_consideration_usd_million`, monthly contract counts `jan`–`dec` (`int64`) |
| `bd_private_building_age_records.parquet` | Buildings Department (屋宇署) | Core | `objectid` (`int64`), bilingual `address_e`/`address_c`, building age & completion metadata (`51k+` rows) |
| `rvd_names_of_buildings.parquet` | RVD (差餉物業估價署) | Core | `english_building_name1`, `chinese_building_name1`, bilingual addresses, `year_build` (`int64`), `owners_corporation` (`20,104` rows) |
| `landsd_presale_consent_residential.parquet` | Lands Department (地政總署 CSDI WFS) | Soft-Fail | `objectid`, `lot_number`, `address`, `issue_year` (`int64`), `vendor`, `development_name`, `holding_company`, lat/lon (`794` rows) |

### Tier 3 — Statutory SRPE First-Hand Residential Sales PDF Parser (IDP Pilot)
| Parquet Output (`data/...`) | Coverage | Script / Config | Schema Highlights (`16` cols, `11,400+` rows) |
| :--- | :--- | :--- | :--- |
| `srpe_pilot_transactions.parquet` | **16-source pilot registry** (6 private developments, 1 HKHS dynamic `page_url` target, 7 New HOS, 2 TPS; not full-market coverage) | `ingest_srpe_pilot.py`<br>`srpe_targets.json` | `development_name`, `developer`, `category`, `page_no` (`int64`), `col_a`, `col_b`, `col_c_termination`, `pasp_date_iso`, `asp_date_iso`, `termination_date_iso`, `transaction_price_hkd` (`double`), **`is_cancelled` (`bool`)**, `raw_row_text`, `source_pdf_url`, `ingested_at_utc`, `ingested_at_hkt` |

## Quick Start (Self-Hosted Setup & Local Queries)

### 1. Install Dependencies & Run Offline Unit Tests
```bash
git clone [https://github.com/WadeHo/hk-housing-official-data.git](https://github.com/WadeHo/hk-housing-official-data.git)
cd hk-housing-official-data
pip install -r requirements.txt

# Verify schema hygiene, RVD banner skipping, WFS GeoJSON & SRPE PDF parsing offline
python3 -m unittest discover -s tests -v
```

### 2. Run the Pipeline to Your Own Private Destination
Configure your own private Hugging Face dataset repository (or adapt the output sink for local storage) via environment variables (`HF_TOKEN`, `HF_REPO_ID`), then run the tier scripts:
```bash
python3 ingest_hkma_housing.py
python3 ingest_datagovhk_housing.py
python3 ingest_tier2_housing.py
python3 ingest_srpe_pilot.py
```

### 3. Query Your Generated Parquet Files via DuckDB or Python
```sql
-- 1. Latest Hong Kong RVD Private Domestic Price Index (All Classes & Class A)
SELECT month, class_a, all_classes, all_classes_remarks
FROM read_parquet('data/rvd_private_domestic_price_index_monthly.parquet')
ORDER BY RIGHT(month, 4) DESC, LEFT(month, 2) DESC
LIMIT 12;

-- 2. SRPE First-Hand Sales Pilot: transaction counts, median price & cancellation (撻訂) rate
SELECT
  development_name,
  COUNT(*) AS total_rows,
  SUM(CASE WHEN is_cancelled THEN 1 ELSE 0 END) AS cancelled_rows,
  ROUND(MEDIAN(transaction_price_hkd) / 1e6, 2) AS median_price_hkd_m
FROM read_parquet('data/srpe_pilot_transactions.parquet')
GROUP BY development_name
ORDER BY total_rows DESC;
```

```python
import pandas as pd

df = pd.read_parquet("data/hkma_hibor_daily.parquet")
print(df[["end_of_day", "ir_overnight", "ir_1m", "ir_3m"]].tail(10))
```

## Architecture & Governance

```text
Official APIs / DATA.GOV.HK CSVs / CSDI WFS GeoJSON / Statutory SRPE PDFs
        │
        ▼
Cloudflare Worker Cron ──► GitHub Actions (workflow_dispatch, Fault-Isolated Tiers)
 ├── ingest_hkma_housing.py      (Tier 1 - HKMA Open API, per-endpoint isolation)
 ├── ingest_datagovhk_housing.py (Tier 1 - RVD banner-aware CSV / HA TPS / CCI)
 ├── ingest_tier2_housing.py     (Tier 2 - LR / BD / RVD buildings / LandsD CSDI WFS)
 └── ingest_srpe_pilot.py        (Tier 3 - SRPE PDF Parser, per-development merge)
        │
        ├──► housing_schema.py (Snake_case, Numeric Typing, Quality Gate, Row-Retention Guard)
        ├──► Private Hugging Face Dataset Archive (12 Parquet files under data/)
        └──► GitHub Repo (quality_log.csv audit trail only)
        │
        ▼
Decoupled Watchdog (contents: read)
 └── watchdog.py audits Tier 1 (7), Tier 2 (3+1), Tier 3 (>=13/16),
     numeric Parquet schemas, and pipeline ingestion freshness (<=36h) -> Actions Summary
```

### Engineering & Quality Controls
- **Row-Safe Uploads & Per-Development SRPE Merging**: Full-replace datasets assert `>= 80–85%` row retention against prior Parquets; `ingest_srpe_pilot.py` merges by `development_name` so an unreachable PDF target preserves its previously archived rows instead of wiping history.
- **Deterministic Schema Hygiene**: [`housing_schema.py`](housing_schema.py) strips title-banner rows (e.g., RVD `1.4M.csv` / `1.3M.csv`), normalizes headers to `snake_case`, preserves numeric columns across all-null merges, and blocks CJK/`Unnamed:` headers.
- **Ingestion Freshness vs. Upstream Cadence**: The Watchdog's `<= 36h` freshness check verifies that the daily ETL pipeline executed and synced recently; underlying monthly or periodic datasets (such as RVD indices or building directories) reflect their respective upstream publication schedules.

## Repository Structure

```text
.
├── .github/workflows/
│   ├── ingest.yml          # Daily fault-isolated Tier 1-3 ingestion
│   └── watchdog.yml        # Decoupled read-only health & schema audit
├── tests/
│   └── test_housing_pipeline.py  # Offline unit tests (schema, SRPE, WFS, RVD)
├── housing_schema.py             # Shared cleaning, typing, Quality Gate & HF retry helpers
├── ingest_hkma_housing.py        # Tier 1: HKMA Open API feeds
├── ingest_datagovhk_housing.py   # Tier 1: RVD price/rent indices, HA TPS, CCI
├── ingest_tier2_housing.py       # Tier 2: LR, BD, RVD buildings, LandsD WFS
├── ingest_srpe_pilot.py          # Tier 3: SRPE statutory PDF parser (IDP)
├── srpe_targets.json             # Pilot target registry for 16 official SRPE sources
├── watchdog.py                   # Decoupled read-only Watchdog monitor
├── quality_log.csv               # Append-only ingestion & quality audit log
└── requirements.txt              # Python dependencies
```

## Frequently Asked Questions (FAQ / 常見問題)

### Q1: Why are the generated Parquet datasets not publicly hosted? (為何不公開託管產出的 Parquet 資料集？)
To respect upstream licensing and statutory terms—especially the SRPE Copyright Notice, which permits downloading registers solely for personal or non-commercial internal use and restricts public redistribution—this repository publishes the **ETL and PDF parsing code only**. You can run the pipeline yourself to generate Parquet files locally or in your own private storage.

### Q2: How does the SRPE PDF parser detect cancellations / forfeitures (撻訂)? (SRPE PDF 解析器如何識別一手樓成交價與撻訂／撤銷紀錄？)
`ingest_srpe_pilot.py` parses the statutory Register of Transactions PDF tables (Columns A–H), prioritizes the statutory transaction-price columns (`transaction_price_hkd`), extracts PASP/ASP/termination ISO dates (`pasp_date_iso`, `asp_date_iso`, `termination_date_iso`), and sets `is_cancelled = True` when Column C or statutory termination phrases indicate a cancelled/terminated transaction—while filtering out footnote boilerplate.

### Q3: Why are there 12 separate Parquet files instead of one combined table? (為何拆成 12 個 Parquet 檔案而非合併成一張表？)
Each dataset has a distinct grain and primary key (daily HIBOR rates vs. monthly RVD indices vs. building-level master records vs. unit-level SRPE/TPS transactions). Keeping 12 normalized Parquet tables under `data/` lets DuckDB and pandas query each table with strict native numeric/boolean schemas and join cleanly on month, estate, or building name.

### Q4: Does this repository scrape private property agency websites? (本專案有爬蟲私人地產代理網站嗎？)
No. Every dataset comes strictly from official HKSAR government APIs, `DATA.GOV.HK` open-data feeds (including datasets contributed to `DATA.GOV.HK` by third-party providers such as Centaline Property Agency Limited for CCI constituent estates), and statutory SRPE disclosures.

### Q5: Can parsed SRPE prices and cancellation flags be used directly for legal or financial decisions? (解析出的 SRPE 價格與撻訂標記可直接作為法律或買賣依據嗎？)
No. This repository is provided strictly for open-data engineering, research, and internal analytical reference. Always verify individual transactions against the original statutory SRPE PDF register linked in `source_pdf_url` before making financial, legal, or property decisions.

## Data Sources, Attribution & Disclaimer

- **Data Sources & Attribution:**
  - **HKSAR Government Agencies & Open Data:** Data retrieved via `DATA.GOV.HK`, Hong Kong Monetary Authority (HKMA), Rating and Valuation Department (RVD), Land Registry (LR), Buildings Department (BD), Lands Department (LandsD), and Hong Kong Housing Authority (HA).
  - **CCI Constituent Estates (`cci_constituent_estates.parquet`):** Sourced via `DATA.GOV.HK`; intellectual property rights belong to **Centaline Property Agency Limited (中原地產代理有限公司)** under `DATA.GOV.HK` Terms and Conditions of Use.
  - **SRPE Statutory Disclosures (`srpe_pilot_transactions.parquet`):** Sourced from the Sales of First-hand Residential Properties Electronic Platform (SRPE). Usage is subject to the [SRPE Copyright Notice](https://www.srpe.gov.hk/opip/copyright_notice) (personal or non-commercial internal use only; no public redistribution).
- **License:** Repository source code is released under the [MIT License](LICENSE.txt). Intellectual property rights in all underlying datasets remain with their respective government agencies or data providers.
- **Disclaimer:** Built strictly for data engineering, research, and internal analytical reference. Parsed PDF records (including SRPE prices and cancellation flags) should always be verified against the original statutory documents before making financial, legal, or property decisions. Nothing in this repository constitutes investment or real estate advice.

## Author

**WadeHo** — [GitHub](https://github.com/WadeHo)
