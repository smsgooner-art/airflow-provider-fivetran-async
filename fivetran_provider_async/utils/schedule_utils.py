from __future__ import annotations

from typing import Any

import pendulum
from airflow.exceptions import AirflowSkipException
from airflow.utils import timezone


def _ensure_aware(dt: pendulum.DateTime) -> pendulum.DateTime:
    if dt.tzinfo:
        return dt
    return timezone.make_aware(dt, timezone=timezone.utc)


def _dag_has_schedule(dag: Any) -> bool:
    schedule = getattr(dag, "schedule", None)
    if schedule is not None:
        return schedule not in (None, "@once", "None")

    schedule_interval = getattr(dag, "schedule_interval", None)
    return schedule_interval not in (None, "@once", "None")


def _latest_scheduled_interval_end(dag: Any) -> pendulum.DateTime | None:
    """Return the latest scheduled logical date up to now (matches no-catchup operator pattern)."""
    now = timezone.utcnow()

    if hasattr(dag, "previous_schedule"):
        try:
            previous = dag.previous_schedule(now)
            if previous is not None:
                return _ensure_aware(pendulum.instance(previous))
        except Exception:
            pass

    if hasattr(dag, "get_next_data_interval"):
        try:
            interval = dag.get_next_data_interval(now)
            if interval is not None:
                end = interval.end if hasattr(interval, "end") else interval
                return _ensure_aware(pendulum.instance(end))
        except Exception:
            pass

    return None


def ensure_latest_scheduled_run(context: dict[str, Any]) -> None:
    """
    Skip execution when this DAG run is not the latest scheduled run.

    Intended for use in ``FivetranOperator.pre_execute`` so stale/backfill runs
    do not trigger Fivetran API calls.
    """
    dag = context["dag"]
    if not _dag_has_schedule(dag):
        return

    current_end = context.get("data_interval_end")
    if current_end is None:
        return

    current_end = _ensure_aware(pendulum.instance(current_end))
    latest_end = _latest_scheduled_interval_end(dag)
    if latest_end is None:
        raise AirflowSkipException("No latest schedule found; skipping to avoid unexpected runs.")

    if current_end != latest_end:
        raise AirflowSkipException(
            f"Not the latest scheduled run (current={current_end.to_iso8601_string()}, "
            f"latest={latest_end.to_iso8601_string()}); skipping."
        )
