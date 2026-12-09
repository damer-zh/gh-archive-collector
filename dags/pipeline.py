"""Daily Dagster partition: Garage -> DuckDB -> Iceberg -> Spark -> ClickHouse."""
import os
import subprocess
from pathlib import Path

import duckdb
from dagster import (
    AssetExecutionContext,
    DailyPartitionsDefinition,
    Definitions,
    MaterializeResult,
    asset,
    build_schedule_from_partitioned_job,
    define_asset_job,
)

partitions = DailyPartitionsDefinition(start_date="2024-01-01")
JOBS = Path("/opt/jobs")


def sql_literal(value):
    return "'" + value.replace("'", "''") + "'"


def duck_connection(catalog=False):
    con = duckdb.connect()
    con.execute("LOAD httpfs; LOAD iceberg")
    endpoint_url = os.environ.get("S3_ENDPOINT", "http://s3:9000")
    endpoint = endpoint_url.removeprefix("http://").removeprefix("https://").rstrip("/")
    ssl = endpoint_url.startswith("https://")
    con.execute(f"CREATE SECRET s3sec (TYPE s3, KEY_ID {sql_literal(os.environ['S3_ACCESS_KEY'])}, "
                f"SECRET {sql_literal(os.environ['S3_SECRET_KEY'])}, ENDPOINT {sql_literal(endpoint)}, "
                f"REGION {sql_literal(os.environ.get('S3_REGION', 'stand'))}, URL_STYLE 'path', USE_SSL {str(ssl).lower()})")
    if catalog:
        uri = os.environ.get("CATALOG_URL", "http://catalog:8181/catalog")
        con.execute(f"CREATE SECRET ic (TYPE iceberg, TOKEN '', ENDPOINT {sql_literal(uri)})")
        con.execute("ATTACH 'lake' AS lake (TYPE iceberg, SECRET ic, ACCESS_DELEGATION_MODE 'none')")
    return con


def run_duck(day, script, catalog=False):
    con = duck_connection(catalog)
    try:
        con.execute("SET VARIABLE day = ?::DATE", [day])
        con.execute((JOBS / script).read_text(encoding="utf-8"))
    finally:
        con.close()


@asset(partitions_def=partitions)
def clean_events(context: AssetExecutionContext) -> MaterializeResult:
    run_duck(context.partition_key, "clean.sql")
    return MaterializeResult(metadata={"day": context.partition_key})


@asset(partitions_def=partitions, deps=[clean_events])
def iceberg_events(context: AssetExecutionContext) -> MaterializeResult:
    run_duck(context.partition_key, "iceberg_load.sql", catalog=True)
    return MaterializeResult(metadata={"day": context.partition_key})


@asset(partitions_def=partitions, deps=[iceberg_events])
def events_quality(context: AssetExecutionContext) -> MaterializeResult:
    subprocess.run(["spark-submit", str(JOBS / "quality.py"), context.partition_key], check=True)
    return MaterializeResult(metadata={"day": context.partition_key, "policy": "fail on violation"})


@asset(partitions_def=partitions, deps=[events_quality])
def events_hourly(context: AssetExecutionContext) -> MaterializeResult:
    subprocess.run(["spark-submit", str(JOBS / "aggregate.py"), context.partition_key], check=True)
    return MaterializeResult(metadata={"day": context.partition_key})


@asset(partitions_def=partitions, deps=[events_hourly])
def mart_events_hourly(context: AssetExecutionContext) -> MaterializeResult:
    day = context.partition_key  # Dagster partition key is an ISO date, not arbitrary user SQL.
    sql = (JOBS / "hourly_mart_load.sql").read_text(encoding="utf-8")
    subprocess.run(
        [
            "clickhouse-client",
            "--host", os.environ.get("WAREHOUSE_HOST", "warehouse"),
            "--user", os.environ.get("WAREHOUSE_USER", "student"),
            "--password", os.environ.get("WAREHOUSE_PASSWORD", "student"),
            "--multiquery", "--param_day", day, "--query", sql,
        ],
        check=True,
    )
    return MaterializeResult(metadata={"day": day})


assets = [clean_events, iceberg_events, events_quality, events_hourly, mart_events_hourly]
job = define_asset_job("daily_events", selection=assets)
schedule = build_schedule_from_partitioned_job(job, hour_of_day=1, minute_of_hour=30)
defs = Definitions(assets=assets, jobs=[job], schedules=[schedule])
