# hk-housing-official-data

Zero-cost (**HK\$0**), best-effort daily ETL pipeline archiving official Hong Kong property market, mortgage/HIBOR, building age, Land Registry, Lands Department presale consent, and SRPE Register of Transactions (PDF) datasets to Hugging Face Datasets as typed Apache Parquet files.

## Update Cadence & Free-Tier SLA
- **Best-Effort Daily on GitHub Actions Free Tier**: Scheduled daily at `03:47 UTC` (`11:47 HKT`), followed by Read-Only Watchdog at `04:33 UTC` (`12:33 HKT`). Subject to GitHub Actions cron jitter; `workflow_dispatch` is enabled.
- **Fault-Isolated Tiers**: Each ingestion tier runs independently in GitHub Actions so a transient failure in one agency API never skips downstream tiers.
- **Row-Safe Uploads & Schema Contract**:
  - `ingest_hkma_housing.py`: Keyed merge with zero historical row-loss assertion.
  - `ingest_datagovhk_housing.py` & `ingest_tier2_housing.py`: English `snake_case` headers, numeric typing (`Int64`/`float64`), Pre-Write Quality Gate (blocks CJK/`Unnamed:` headers), and `>= 80–85%` row-retention guard before full-table replacement.
  - `ingest_srpe_pilot.py`: Per-development merge preserves historical rows for any temporarily unreachable PDF instead of wiping the dataset.
  - `landsd_presale_consent_residential`: Queries the official CSDI WFS GeoJSON endpoint (`csdi:LAO_PCRD`) directly (bypassing the HTML geoportal landing page).

## Dataset Catalog

| Tier | Dataset | Source | Cadence / Notes |
| :--- | :--- | :--- | :--- |
| Tier 1 | `hkma_hibor_daily` | HKMA Open API | Daily fixings (published via Monthly Statistical Bulletin; month-end lag is upstream behavior) |
| Tier 1 | `hkma_interbank_liquidity_daily` | HKMA Open API | Daily Aggregate Balance & liquidity figures |
| Tier 1 | `hkma_residential_mortgage_monthly` | HKMA Open API | Monthly Residential Mortgage Survey |
| Tier 1 | `rvd_private_domestic_price_index_monthly` | RVD (`1.4M.csv`) | Monthly Private Domestic Price Indices |
| Tier 1 | `rvd_private_domestic_rent_index_monthly` | RVD (CKAN) | Monthly Private Domestic Rental Indices |
| Tier 1 | `cci_constituent_estates` | Centaline (DATA.GOV.HK) | Centa-City Index constituent estate metadata |
| Tier 1 | `ha_tps_sale_transactions` | Housing Authority | Tenants Purchase Scheme (TPS) sale transactions |
| Tier 2 | `lr_residential_asp_by_price_range` | Land Registry | Multi-year residential Agreements for Sale & Purchase by consideration |
| Tier 2 | `bd_private_building_age_records` | Buildings Dept | Private building age & storey records |
| Tier 2 | `landsd_presale_consent_residential` | Lands Dept (CSDI WFS) | Issued presale consents for residential developments (with lat/lon) |
| Tier 2 | `rvd_names_of_buildings` | RVD | Official Names of Buildings directory |
| Tier 3 | `srpe_pilot_transactions` | SRPE / Developers / HA | Parsed Register of Transactions PDFs (16 target developments, per-dev merge) |

## Offline Verification

```bash
pip install -r requirements.txt
python -m unittest discover -s tests -v
```
