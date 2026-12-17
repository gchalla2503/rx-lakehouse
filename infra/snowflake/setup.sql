-- One-time Snowflake setup for rx-lakehouse. Run as SYSADMIN / SECURITYADMIN.
create warehouse if not exists RX_WH warehouse_size = XSMALL auto_suspend = 60 auto_resume = true;
create database if not exists RX_LAKEHOUSE;
create schema if not exists RX_LAKEHOUSE.RAW;
create schema if not exists RX_LAKEHOUSE.BRONZE;
create schema if not exists RX_LAKEHOUSE.SILVER;
create schema if not exists RX_LAKEHOUSE.GOLD;

create role if not exists RX_LOADER;       -- Airflow: write RAW
create role if not exists RX_TRANSFORMER;  -- dbt: read RAW, write BRONZE/SILVER/GOLD
create role if not exists RX_READER;       -- BI + AI agent: read GOLD only

-- TODO: grants, file format (PARQUET), internal stage @RX_LAKEHOUSE.RAW.LANDING,
-- and a Stream + Task on RAW.OPENFDA_NDC for the incremental path.
