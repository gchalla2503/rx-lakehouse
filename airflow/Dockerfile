# Astro Runtime image (Airflow + Python). Check https://www.astronomer.io/docs/astro/runtime-release-notes
# for the current version before building.
FROM astrocrpublic.azurecr.io/runtime:3.1-1

# ingestion/ and dbt/ are copied into include/ by `make airflow-prepare`
ENV PYTHONPATH=/usr/local/airflow/include
ENV DBT_PROJECT_DIR=/usr/local/airflow/include/dbt/rx_lakehouse
ENV DBT_PROFILES_DIR=/usr/local/airflow/include/dbt/rx_lakehouse
