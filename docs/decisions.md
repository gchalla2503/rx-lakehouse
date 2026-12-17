# Design decisions (ADR log)

## ADR-001: Medallion layers on Snowflake
**Context:** three sources with different cadences, formats and quality.
**Decision:** RAW (exactly what was loaded) → BRONZE (views, consistent typing of load metadata) → SILVER (typed, deduplicated, conformed keys, SCD2) → GOLD (star schema and marts).
**Consequences:** any layer can be rebuilt from RAW; bronze as views costs nothing to store.

## ADR-002: Specialty "as of" the data year in the fact, SCD2 for current attributes
CMS reports each prescriber's specialty and state per data year. Spend is attributed using those values, so 2022 spend stays with the 2022 specialty even if the provider changes later. NPPES history is kept separately as SCD Type 2 (`dim_prescriber`) for "where are they now" questions.

## ADR-003: Incremental silver with `delete+insert` on (npi, drug, year)
CMS republishes corrected years. Reloading a year appends new RAW rows; the incremental model picks rows newer than its high-water mark and replaces matching keys. `delete+insert` works on both Snowflake and DuckDB, so CI exercises the same logic.

## ADR-004: openFDA from bulk export, not the search API
The search API caps `skip` at 25,000 records. The bulk export covers the full directory and comes with an `export_date`, which serves as a cheap watermark to skip unchanged days.

## ADR-005: Part D download URL resolved from the CMS catalog
CMS changes file URLs every release. Reading `data.cms.gov/data.json` and matching on dataset title and temporal coverage avoids hard-coded URLs breaking each year.

## ADR-006: DuckDB for local development and CI
Anyone can clone the repo and run the full dbt project in seconds without a cloud account. Seeds shaped exactly like the RAW tables stand in for Airflow loads and include deliberate edge cases (a duplicate reload, suppressed beneficiary counts, brand and generic versions of the same molecule).

## ADR-007: Quality gate between silver and gold
Airflow runs `dbt build` for bronze/silver first; tests run as part of build, so any failure stops the DAG before gold is rebuilt. Consumers (dashboards and the AI agent) never see data that failed a test.

## ADR-008: Least-privilege roles
`RX_LOADER` writes RAW only, `RX_TRANSFORMER` builds downstream, `RX_READER` reads GOLD only. The AI agent in `rx-ai-analyst` uses `RX_READER`, so even a bad generated query can't touch raw data or write anything.
