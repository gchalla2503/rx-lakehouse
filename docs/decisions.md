# Design decisions (ADR log)

## ADR-001: Medallion layers on Snowflake
**Context:** three sources with different cadences and quality. **Decision:** bronze (raw, replayable) → silver (typed, deduped, conformed) → gold (star schema). **Consequences:** reprocessing is possible from bronze; extra storage is cheap.

## ADR-002: SCD Type 2 for prescribers
Prescribers move and change specialty; spend must be attributed to the attributes valid at the time. Implemented as a dbt snapshot (check strategy).

## ADR-003: DuckDB for local dev and CI
Anyone can clone and run the project for free; Snowflake is used for the deployed version.

## ADR-004: _TBD_ incremental strategy for Part D (merge vs insert_overwrite by year)
