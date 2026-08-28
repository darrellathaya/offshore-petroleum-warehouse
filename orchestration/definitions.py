"""Dagster entrypoint: `-m orchestration.definitions`.

The daemon needs this module target explicitly or it exits while the webserver
starts fine - which looks like "schedules just don't run".
"""

from dagster import Definitions

from orchestration.assets import daily_fetch_schedule, fetch_all_job, raw_assets

defs = Definitions(
    assets=raw_assets,
    jobs=[fetch_all_job],
    schedules=[daily_fetch_schedule],
)
