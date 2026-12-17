-- =====================================================================
-- rx-lakehouse: one-time Snowflake setup
-- Run top to bottom in a worksheet as a user with SYSADMIN + SECURITYADMIN.
-- Least-privilege roles:
--   RX_LOADER       Airflow: PUT/COPY into RAW only
--   RX_TRANSFORMER  dbt: read RAW, own BRONZE/SILVER/GOLD
--   RX_READER       BI tools and the rx-ai-analyst agent: read GOLD only
-- =====================================================================

use role sysadmin;

create warehouse if not exists RX_WH
  warehouse_size = xsmall auto_suspend = 60 auto_resume = true initially_suspended = true
  comment = 'rx-lakehouse loads and dbt';

create database if not exists RX_LAKEHOUSE;
create schema if not exists RX_LAKEHOUSE.RAW;
create schema if not exists RX_LAKEHOUSE.BRONZE;
create schema if not exists RX_LAKEHOUSE.SILVER;
create schema if not exists RX_LAKEHOUSE.GOLD;

-- ---------- landing objects ----------
create file format if not exists RX_LAKEHOUSE.RAW.PARQUET_FMT type = parquet;
create stage if not exists RX_LAKEHOUSE.RAW.LANDING file_format = RX_LAKEHOUSE.RAW.PARQUET_FMT;

create table if not exists RX_LAKEHOUSE.RAW.PARTD_PRESCRIBER_DRUG (
  prscrbr_npi varchar, prscrbr_last_org_name varchar, prscrbr_first_name varchar, prscrbr_city varchar,
  prscrbr_state_abrvtn varchar, prscrbr_state_fips varchar, prscrbr_type varchar, prscrbr_type_src varchar,
  brnd_name varchar, gnrc_name varchar, tot_clms number, tot_30day_fills float, tot_day_suply number,
  tot_drug_cst float, tot_benes number, ge65_sprsn_flag varchar, ge65_tot_clms number,
  ge65_tot_30day_fills float, ge65_tot_drug_cst float, ge65_tot_day_suply number, ge65_bene_sprsn_flag varchar,
  ge65_tot_benes number, data_year number,
  _source_file varchar, _batch_id varchar, _ingested_at timestamp_ntz
)
cluster by (data_year);

create table if not exists RX_LAKEHOUSE.RAW.NPPES_PROVIDER (
  npi varchar, entity_type_code varchar, organization_name varchar, last_name varchar, first_name varchar,
  credential varchar, practice_city varchar, practice_state varchar, practice_zip varchar,
  last_update_date varchar, deactivation_date varchar, primary_taxonomy_code varchar,
  _source_file varchar, _batch_id varchar, _ingested_at timestamp_ntz
);

create table if not exists RX_LAKEHOUSE.RAW.OPENFDA_NDC (
  product_ndc varchar, generic_name varchar, brand_name varchar, labeler_name varchar, dosage_form varchar,
  route varchar, marketing_category varchar, product_type varchar, pharm_class varchar,
  marketing_start_date varchar, listing_expiration_date varchar,
  _source_file varchar, _batch_id varchar, _ingested_at timestamp_ntz
);

-- ---------- CDC path: Stream + Task on openFDA ----------
-- The stream captures rows appended by each daily COPY. The task merges them into a
-- current-state table every hour, only when the stream has data (no idle compute).
create table if not exists RX_LAKEHOUSE.RAW.OPENFDA_NDC_CURRENT like RX_LAKEHOUSE.RAW.OPENFDA_NDC;
create stream if not exists RX_LAKEHOUSE.RAW.OPENFDA_NDC_STREAM on table RX_LAKEHOUSE.RAW.OPENFDA_NDC append_only = true;

create or replace task RX_LAKEHOUSE.RAW.MERGE_OPENFDA_NDC
  warehouse = RX_WH
  schedule = '60 MINUTE'
  when system$stream_has_data('RX_LAKEHOUSE.RAW.OPENFDA_NDC_STREAM')
as
merge into RX_LAKEHOUSE.RAW.OPENFDA_NDC_CURRENT t
using (
  select * exclude (metadata$action, metadata$isupdate, metadata$row_id)
  from RX_LAKEHOUSE.RAW.OPENFDA_NDC_STREAM
  qualify row_number() over (partition by product_ndc order by _ingested_at desc) = 1
) s
on t.product_ndc = s.product_ndc
when matched and (
     coalesce(t.generic_name, '') <> coalesce(s.generic_name, '')
  or coalesce(t.brand_name, '') <> coalesce(s.brand_name, '')
  or coalesce(t.pharm_class, '') <> coalesce(s.pharm_class, '')
  or coalesce(t.listing_expiration_date, '') <> coalesce(s.listing_expiration_date, '')
) then update set
  generic_name = s.generic_name, brand_name = s.brand_name, labeler_name = s.labeler_name,
  dosage_form = s.dosage_form, route = s.route, marketing_category = s.marketing_category,
  product_type = s.product_type, pharm_class = s.pharm_class,
  marketing_start_date = s.marketing_start_date, listing_expiration_date = s.listing_expiration_date,
  _source_file = s._source_file, _batch_id = s._batch_id, _ingested_at = s._ingested_at
when not matched then insert values (
  s.product_ndc, s.generic_name, s.brand_name, s.labeler_name, s.dosage_form, s.route,
  s.marketing_category, s.product_type, s.pharm_class, s.marketing_start_date,
  s.listing_expiration_date, s._source_file, s._batch_id, s._ingested_at
);

-- ---------- roles and grants ----------
use role securityadmin;
create role if not exists RX_LOADER;
create role if not exists RX_TRANSFORMER;
create role if not exists RX_READER;
grant role RX_LOADER to role sysadmin;
grant role RX_TRANSFORMER to role sysadmin;
grant role RX_READER to role sysadmin;

grant usage on warehouse RX_WH to role RX_LOADER;
grant usage on warehouse RX_WH to role RX_TRANSFORMER;
grant usage on warehouse RX_WH to role RX_READER;
grant usage on database RX_LAKEHOUSE to role RX_LOADER;
grant usage on database RX_LAKEHOUSE to role RX_TRANSFORMER;
grant usage on database RX_LAKEHOUSE to role RX_READER;

-- loader: RAW only
grant usage on schema RX_LAKEHOUSE.RAW to role RX_LOADER;
grant read, write on stage RX_LAKEHOUSE.RAW.LANDING to role RX_LOADER;
grant usage on file format RX_LAKEHOUSE.RAW.PARQUET_FMT to role RX_LOADER;
grant insert, select on all tables in schema RX_LAKEHOUSE.RAW to role RX_LOADER;
grant insert, select on future tables in schema RX_LAKEHOUSE.RAW to role RX_LOADER;

-- transformer: read RAW, build everything downstream
grant usage on schema RX_LAKEHOUSE.RAW to role RX_TRANSFORMER;
grant select on all tables in schema RX_LAKEHOUSE.RAW to role RX_TRANSFORMER;
grant select on future tables in schema RX_LAKEHOUSE.RAW to role RX_TRANSFORMER;
grant all on schema RX_LAKEHOUSE.BRONZE to role RX_TRANSFORMER;
grant all on schema RX_LAKEHOUSE.SILVER to role RX_TRANSFORMER;
grant all on schema RX_LAKEHOUSE.GOLD to role RX_TRANSFORMER;
grant create schema on database RX_LAKEHOUSE to role RX_TRANSFORMER;  -- dev/CI schemas

-- reader: GOLD only (BI and the AI agent never see raw or intermediate data)
grant usage on schema RX_LAKEHOUSE.GOLD to role RX_READER;
grant select on all tables in schema RX_LAKEHOUSE.GOLD to role RX_READER;
grant select on future tables in schema RX_LAKEHOUSE.GOLD to role RX_READER;
grant select on all views in schema RX_LAKEHOUSE.GOLD to role RX_READER;
grant select on future views in schema RX_LAKEHOUSE.GOLD to role RX_READER;

-- ---------- service users (key-pair auth recommended; set RSA_PUBLIC_KEY afterwards) ----------
create user if not exists RX_AIRFLOW default_role = RX_LOADER default_warehouse = RX_WH type = service;
create user if not exists RX_DBT default_role = RX_TRANSFORMER default_warehouse = RX_WH type = service;
grant role RX_LOADER to user RX_AIRFLOW;
grant role RX_TRANSFORMER to user RX_AIRFLOW;   -- Airflow also runs dbt
grant role RX_TRANSFORMER to user RX_DBT;

-- ---------- cost guardrail ----------
use role accountadmin;
create resource monitor if not exists RX_MONTHLY with credit_quota = 20
  frequency = monthly start_timestamp = immediately
  triggers on 80 percent do notify on 100 percent do suspend;
alter warehouse RX_WH set resource_monitor = RX_MONTHLY;

-- Start the CDC task last (tasks are created suspended)
use role sysadmin;
alter task RX_LAKEHOUSE.RAW.MERGE_OPENFDA_NDC resume;
