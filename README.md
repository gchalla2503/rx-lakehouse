# rx-lakehouse — Medicare Part D Prescriber Lakehouse

![CI](https://github.com/gchalla2503/rx-lakehouse/actions/workflows/ci.yml/badge.svg)

An end-to-end, tested data platform that ingests public CMS and FDA prescription-drug data, models it in **bronze → silver → gold** layers on **Snowflake** with **dbt**, and orchestrates it with **Apache Airflow**. Runs locally for free on DuckDB.

> **Question it answers:** Which prescribers, specialties and drugs drive Medicare Part D spend, how is that changing year over year, and where are the brand-to-generic savings opportunities?

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    A[CMS Part D Prescribers<br/>yearly CSV]
    B[NPPES NPI Registry<br/>monthly + weekly]
    C[openFDA NDC API<br/>daily]
  end
  subgraph Airflow
    I[Ingestion tasks<br/>dynamic task mapping]
  end
  subgraph Snowflake
    BR[(Bronze<br/>raw, append-only)]
    SV[(Silver<br/>typed, deduped, SCD2)]
    GD[(Gold<br/>star schema + marts)]
  end
  A & B & C --> I --> S3[Stage / Parquet] --> BR --> SV --> GD
  GD --> D[Dashboard]
  GD --> E[rx-ai-analyst<br/>text-to-SQL agent]
```

_Replace with a rendered diagram in `docs/images/` once built._

## Tech stack
Python · Apache Airflow · Snowflake (stages, COPY INTO, Streams, Tasks) · dbt Core (dbt-snowflake, dbt-duckdb, dbt-expectations, snapshots) · GitHub Actions · DuckDB · _(stretch)_ Terraform, Streamlit

## Data sources
| Source | Grain | Refresh | Notes |
|---|---|---|---|
| CMS Medicare Part D Prescribers – by Provider and Drug | NPI × drug × year | Yearly | Public, aggregated, no PHI |
| NPPES NPI Registry | NPI | Monthly full + weekly delta | Modeled as SCD Type 2 |
| openFDA NDC Directory | Product NDC | Daily | Paginated API |

## Quickstart (local, free)
```bash
git clone https://github.com/gchalla2503/rx-lakehouse && cd rx-lakehouse
make setup          # venv + dependencies
make sample-data    # small sample into data/sample
make dbt-local      # dbt build against DuckDB
make airflow-up     # Airflow UI at http://localhost:8080 (Astro CLI)
```
Snowflake: copy `dbt/rx_lakehouse/profiles.yml.example` to `~/.dbt/profiles.yml`, fill in `.env`, run `infra/snowflake/setup.sql`, then `make dbt-snowflake`.

## Data model
- **Bronze:** raw loads with `_ingested_at`, `_source_file`, `_batch_id`
- **Silver:** typed and deduplicated; NDC normalized to 11 digits; `snap_prescriber` SCD2 snapshot
- **Gold:** `fct_prescriptions`, `dim_prescriber`, `dim_drug`, `dim_geography`, `dim_date`, plus marts for spend by specialty, brand-vs-generic opportunity and YoY trends

See [docs/data-dictionary.md](docs/data-dictionary.md) and the dbt docs site.

## Data quality
- dbt generic + `dbt-expectations` tests on every model (keys, nulls, ranges, accepted values)
- Source freshness checks
- Row-count reconciliation between bronze and silver (`macros/reconcile_row_counts.sql`)
- Failing tests stop the DAG before gold is published

## Results
| Metric | Value |
|---|---|
| Rows processed (all years) | _TBD_ |
| Full refresh runtime | _TBD_ |
| Incremental run runtime | _TBD_ |
| dbt tests | _TBD_ |
| Snowflake credits per run | _TBD_ |

_Add one chart or dashboard screenshot here._

## Design decisions
See [docs/decisions.md](docs/decisions.md) (ADR-style): why medallion, why SCD2 for prescribers, incremental strategy, DuckDB for CI.

## Roadmap
- [ ] Terraform for Snowflake objects
- [ ] Streamlit dashboard on gold marts
- [ ] Snowpipe auto-ingest path for the daily openFDA feed

## Author
Geetha Challa · [LinkedIn](<link>) · [Portfolio](https://github.com/gchalla2503)
