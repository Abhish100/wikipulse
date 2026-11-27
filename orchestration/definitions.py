"""Dagster runs the batch steps in order, using the project's main .venv."""
import os
import subprocess
from pathlib import Path

import dagster as dg

ROOT = Path(__file__).resolve().parent.parent
BIN = ROOT / ".venv" / ("Scripts" if os.name == "nt" else "bin")
EXT = ".exe" if os.name == "nt" else ""


def run(context, command):
    result = subprocess.run(
        command,
        cwd=ROOT,
        env={**os.environ, "PYTHONUTF8": "1"},
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        encoding="utf-8",
        errors="replace",
    )
    context.log.info(result.stdout)
    if result.returncode != 0:
        raise dg.Failure(
            description=f"Step failed:\n{result.stdout[-3000:]}"
        )


@dg.asset
def bronze_in_duckdb(context: dg.AssetExecutionContext):
    """Copy the Iceberg bronze table into DuckDB."""
    run(context, [str(BIN / f"python{EXT}"), "ingestion/load_bronze.py"])


@dg.asset(deps=[bronze_in_duckdb])
def dbt_silver_and_gold(context: dg.AssetExecutionContext):
    """Build and test the silver and gold tables."""
    run(context, [
        str(BIN / f"dbt{EXT}"), "--no-use-colors", "build",
        "--project-dir", "transform", "--profiles-dir", "transform",
    ])


refresh_job = dg.define_asset_job("refresh_analytics", selection="*")

# Off until you switch it on in the Dagster page.
every_15_minutes = dg.ScheduleDefinition(job=refresh_job, cron_schedule="*/15 * * * *")

defs = dg.Definitions(
    assets=[bronze_in_duckdb, dbt_silver_and_gold],
    jobs=[refresh_job],
    schedules=[every_15_minutes],
)
