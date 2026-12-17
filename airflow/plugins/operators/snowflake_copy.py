"""Load a local Parquet file into a Snowflake RAW table: PUT to a stage, then COPY INTO.

Pushes load stats (files, rows parsed, rows loaded) to XCom so downstream tasks and
dbt tests can reconcile row counts end to end.
"""
from __future__ import annotations

from pathlib import Path

from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.sdk import BaseOperator


class SnowflakeStageCopyOperator(BaseOperator):
    template_fields = ("local_path", "table", "stage_prefix")

    def __init__(
        self,
        *,
        local_path: str,
        table: str,
        stage: str = "RX_LAKEHOUSE.RAW.LANDING",
        stage_prefix: str = "",
        snowflake_conn_id: str = "snowflake_default",
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.local_path = local_path
        self.table = table
        self.stage = stage
        self.stage_prefix = stage_prefix
        self.snowflake_conn_id = snowflake_conn_id

    def execute(self, context) -> dict:
        if not self.local_path:
            self.log.info("Nothing to load for %s", self.table)
            return {"files": 0, "rows_parsed": 0, "rows_loaded": 0}

        hook = SnowflakeHook(snowflake_conn_id=self.snowflake_conn_id)
        path = Path(self.local_path).resolve()
        target = f"@{self.stage}/{self.stage_prefix or self.table.lower()}"

        hook.run(f"PUT 'file://{path}' {target} AUTO_COMPRESS=FALSE OVERWRITE=TRUE")
        results = hook.get_records(
            f"""
            COPY INTO {self.table}
            FROM {target}/{path.name}
            FILE_FORMAT = (FORMAT_NAME = 'RX_LAKEHOUSE.RAW.PARQUET_FMT')
            MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
            ON_ERROR = ABORT_STATEMENT
            """
        )
        # COPY result columns: file, status, rows_parsed, rows_loaded, ...
        stats = {
            "files": len(results),
            "rows_parsed": sum(int(r[2] or 0) for r in results),
            "rows_loaded": sum(int(r[3] or 0) for r in results),
        }
        self.log.info("Loaded %s: %s", self.table, stats)
        if stats["rows_parsed"] != stats["rows_loaded"]:
            raise ValueError(f"Row mismatch loading {self.table}: {stats}")
        return stats
