# rx-lakehouse — Medicare Part D Prescriber Lakehouse

![CI](https://github.com/gchalla2503/rx-lakehouse/actions/workflows/ci.yml/badge.svg)

An end-to-end, tested data platform built on public CMS and FDA prescription-drug data. **Airflow** ingests three sources with different cadences, **Snowflake** stores them in **bronze → silver → gold** layers, and **dbt** models a star schema and analytics marts with 40+ data tests. The full pipeline also runs locally and in CI on **DuckDB**, for free.

> **Business questions:** Which specialties and states drive Medicare Part D spend? Where would filling brand-name prescriptions with generics save the most? Which drugs' costs are growing fastest?

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    A[CMS Part D Prescribers<br/>by Provider and Drug<br/>yearly, ~25M rows/yr]
    B[NPPES NPI Registry<br/>weekly delta files]
    C[openFDA NDC Directory<br/>daily bulk export]
  end
  subgraph Airflow["Airflow (Astro, Airflow 3)"]
    I1[ingest_partd<br/>dynamic task mapping per year]
    I2[ingest_nppes_weekly]
    I3[ingest_openfda<br/>skips unchanged exports]
    L[SnowflakeStageCopyOperator<br/>PUT + COPY INTO, row reconciliation]
  end
  subgraph Snowflake
    RAW[(RAW)]
    ST[[Stream + Task<br/>openFDA CDC merge]]
    BR[(BRONZE<br/>views)]
    SV[(SILVER<br/>typed, deduped, SCD2 snapshot)]
    GD[(GOLD<br/>star schema + marts)]
  end
  A --> I1 --> L
  B --> I2 --> L
  C --> I3 --> L
  L --> RAW --> BR --> SV --> GD
  RAW --> ST
  GD --> BI[Dashboards]
  GD --> AI[rx-ai-analyst<br/>text-to-SQL agent, read-only role]
```

### dbt lineage

```mermaid
flowchart LR
  r1[raw.partd_prescriber_drug] --> b1[brz_partd_prescriber_drug]
  r2[raw.nppes_provider] --> b2[brz_nppes_provider]
  r3[raw.openfda_ndc] --> b3[brz_openfda_ndc]
  b1 --> s1[slv_prescriptions<br/>incremental]
  b1 --> s2[slv_prescriber_year]
  b1 --> s3[slv_drugs]
  b3 --> s3
  b2 --> sn[snap_prescriber<br/>SCD2]
  sn --> d1[dim_prescriber]
  s3 --> d2[dim_drug]
  s1 --> f[fct_prescriptions]
  d2 --> f
  f --> m1[mart_spend_by_specialty]
  f --> m2[mart_brand_generic_opportunity]
  f --> m3[mart_yoy_drug_trend]
```

## Tech stack
Python (polars, requests, tenacity) · Apache Airflow 3 (Astro Runtime) · Snowflake (stages, COPY INTO, Streams, Tasks, RBAC, resource monitors) · dbt Core (incremental models, snapshots, dbt_utils, custom generic tests, exposures) · DuckDB · GitHub Actions · ruff · pytest

## Data sources
| Source | Grain | Cadence | How it's loaded |
|---|---|---|---|
| [CMS Medicare Part D Prescribers – by Provider and Drug](https://data.cms.gov/provider-summary-by-type-of-service/medicare-part-d-prescribers/medicare-part-d-prescribers-by-provider-and-drug) | NPI × drug × year | Yearly | URL resolved from the CMS DCAT catalog, streamed CSV → typed Parquet |
| [NPPES NPI Registry](https://download.cms.gov/nppes/NPI_Files.html) | NPI | Weekly delta | Latest weekly zip discovered from the downloads page; primary taxonomy derived from 15 slots |
| [openFDA NDC Directory](https://open.fda.gov/apis/drug/ndc/) | Product NDC | Daily | Bulk export (the search API caps at 25k results); `export_date` used as a watermark |

All data is public and aggregated. CMS suppresses counts under 11 beneficiaries; the pipeline keeps those as nulls rather than inventing values.

## Quickstart (local, free)
```bash
git clone https://github.com/gchalla2503/rx-lakehouse && cd rx-lakehouse
make setup          # venv + Python deps + dbt packages
make sample-data    # deterministic sample shaped like the RAW tables (with edge cases)
make dbt-local      # dbt seed + build on DuckDB: all models, snapshot and tests
make test           # unit tests for the ingestion code
```

### Run against Snowflake
1. Run [`infra/snowflake/setup.sql`](infra/snowflake/setup.sql) (warehouse, schemas, stage, raw tables, Stream + Task, least-privilege roles, resource monitor).
2. Copy `.env.example` to `.env` and `dbt/rx_lakehouse/profiles.yml.example` to `~/.dbt/profiles.yml`.
3. `make airflow-up` starts Airflow locally with the Astro CLI. Add a `snowflake_default` connection, then trigger `rx_lakehouse` with `{"partd_years": [2022, 2023]}` to backfill Part D.

## Pipeline design
- **Ingestion is idempotent and resumable.** Downloads stream to a `.part` file and are renamed on success; HTTP calls retry with exponential backoff; every row carries `_source_file`, `_batch_id` and `_ingested_at`.
- **Dynamic task mapping** creates one Part D ingestion task per requested year, capped at 2 in parallel.
- **Load reconciliation.** The custom `SnowflakeStageCopyOperator` fails the task if rows parsed ≠ rows loaded.
- **Quality gates.** `dbt build` on bronze/silver (with tests) must pass before gold is built, so a failing test never reaches dashboards or the AI agent.
- **CDC.** NPPES changes become SCD Type 2 history through a dbt snapshot; openFDA changes are merged by a Snowflake Stream + Task that only runs when the stream has data.
- **Least privilege.** Airflow loads RAW only, dbt builds downstream, and BI and the AI agent can read GOLD only.

## Data model
| Model | Grain | Notes |
|---|---|---|
| `fct_prescriptions` | NPI × drug × year | Claims, fills, day supply, cost, beneficiaries, cost per claim, specialty and state as of that year |
| `dim_prescriber` | NPI × version | SCD2 from NPPES (`valid_from`, `valid_to`, `is_current`) |
| `dim_drug` | generic + brand name | `is_generic`, openFDA pharmacologic class |
| `mart_spend_by_specialty` | year × specialty × state | Spend, prescribers, generic claim rate |
| `mart_brand_generic_opportunity` | year × molecule | Estimated savings if brand claims were filled at the generic cost per claim |
| `mart_yoy_drug_trend` | molecule × year | Year-over-year cost change |

Full column definitions: [docs/data-dictionary.md](docs/data-dictionary.md) and the dbt docs site (`dbt docs generate && dbt docs serve`).

## Data quality (42 nodes in `dbt build`, 41 pass and 0 warn on the sample data)
- Keys: unique and not-null on every dimension and fact grain
- Referential integrity: fact → `dim_drug`, fact → `dim_prescriber` (warn only, since deactivated NPIs can drop out of NPPES)
- Domain rules: `total_claims ≥ 11` (CMS publication threshold), non-negative costs, generic rate in [0, 1]
- `reconcile_row_counts`: a custom generic test proving silver deduplication removed only true duplicates
- `assert_fact_cost_matches_silver`: a singular test that catches join fan-out in the fact table
- Source freshness thresholds per source cadence

## CI/CD
Each push and pull request runs ruff, the pytest unit tests, an Airflow DAG integrity check (Airflow 3 installed in CI), and the full `dbt seed` + `dbt build` on DuckDB.

## Results
| Metric | Sample (CI) | Full data (Snowflake) |
|---|---|---|
| Rows processed | 481 raw → 480 silver | _fill in after first full run_ |
| dbt nodes (models, snapshot, tests) | 42 | 42 |
| End-to-end runtime | < 1 s (DuckDB) | _TBD_ |
| Snowflake credits per daily run | n/a | _TBD_ |

_Add a dashboard screenshot from the marts here after the first full run._

## Design decisions
See [docs/decisions.md](docs/decisions.md).

## Roadmap
- [ ] First full Snowflake run and real metrics in the table above
- [ ] Streamlit dashboard on the marts
- [ ] Terraform for Snowflake objects
- [ ] Slim CI (`state:modified+`) against a Snowflake CI schema

## Author
Geetha Challa · [GitHub](https://github.com/gchalla2503)
