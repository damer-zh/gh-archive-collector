"""ЛР7: Dagster assets с суточными партициями и расписанием 01:30 UTC."""
from dagster import AssetExecutionContext, DailyPartitionsDefinition, Definitions, MaterializeResult, asset, define_asset_job, ScheduleDefinition
import subprocess

partitions = DailyPartitionsDefinition(start_date="2024-01-01")

@asset(partitions_def=partitions, group_name="lakehouse")
def clean_events(context: AssetExecutionContext) -> MaterializeResult:
    day = context.partition_key
    sql = open("/opt/jobs/clean.sql", encoding="utf-8").read().replace("TARGET_DAY", day)
    subprocess.run(["duckdb", "-c", sql], check=True)
    return MaterializeResult(metadata={"day": day})

@asset(partitions_def=partitions, deps=[clean_events], group_name="lakehouse")
def events_hourly(context: AssetExecutionContext) -> MaterializeResult:
    subprocess.run(["spark-submit", "/opt/jobs/aggregate.py", context.partition_key], check=True)
    return MaterializeResult(metadata={"day": context.partition_key})

@asset(partitions_def=partitions, deps=[events_hourly], group_name="quality")
def events_quality(context: AssetExecutionContext) -> MaterializeResult:
    subprocess.run(["spark-submit", "/opt/jobs/quality.py", context.partition_key], check=True)
    return MaterializeResult(metadata={"day": context.partition_key, "policy": "fail on violation"})

@asset(partitions_def=partitions, deps=[events_quality], group_name="mart")
def mart_events_hourly(context: AssetExecutionContext) -> MaterializeResult:
    day = context.partition_key
    query = f"INSERT INTO mart.events_hourly SELECT * FROM lake.clean.events_hourly WHERE event_date='{day}'"
    subprocess.run(["clickhouse-client", "--multiquery", "--query", query], check=True)
    return MaterializeResult(metadata={"day": day})

job = define_asset_job("daily_events", selection=[clean_events, events_hourly, events_quality, mart_events_hourly])
schedule = ScheduleDefinition(job=job, cron_schedule="30 1 * * *", execution_timezone="UTC")
defs = Definitions(assets=[clean_events, events_hourly, events_quality, mart_events_hourly], jobs=[job], schedules=[schedule])
