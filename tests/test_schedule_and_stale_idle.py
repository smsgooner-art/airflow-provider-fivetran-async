import copy
from unittest import mock

import pendulum
import pytest
from airflow.exceptions import AirflowException, AirflowSkipException

from fivetran_provider_async.hooks import FivetranHook
from fivetran_provider_async.utils.schedule_utils import ensure_latest_scheduled_run
from tests.common.static import MOCK_FIVETRAN_RESPONSE_PAYLOAD_SHEETS


class TestEnsureLatestScheduledRun:
    def test_skips_when_not_latest_schedule(self):
        current = pendulum.datetime(2026, 5, 28, 8, 0, tz="UTC")
        latest = pendulum.datetime(2026, 5, 28, 10, 0, tz="UTC")
        dag = mock.Mock()
        dag.schedule = "0 * * * *"
        dag.get_next_data_interval.return_value = mock.Mock(end=latest)

        context = {"dag": dag, "data_interval_end": current}
        with pytest.raises(AirflowSkipException, match="Not the latest scheduled run"):
            ensure_latest_scheduled_run(context)

    def test_allows_latest_schedule(self):
        current = pendulum.datetime(2026, 5, 28, 10, 0, tz="UTC")
        dag = mock.Mock()
        dag.schedule = "0 * * * *"
        dag.get_next_data_interval.return_value = mock.Mock(end=current)

        ensure_latest_scheduled_run({"dag": dag, "data_interval_end": current})

    def test_unscheduled_dag_is_noop(self):
        dag = mock.Mock()
        dag.schedule = None
        dag.schedule_interval = None
        ensure_latest_scheduled_run({"dag": dag, "data_interval_end": pendulum.now("UTC")})


class TestFivetranHookStaleIdle:
    @mock.patch("fivetran_provider_async.hooks.FivetranHook.get_connector")
    def test_stale_idle_raises_after_timeout(self, mock_get_connector):
        baseline = pendulum.datetime(2026, 5, 28, 8, 0, tz="UTC")
        payload = copy.deepcopy(MOCK_FIVETRAN_RESPONSE_PAYLOAD_SHEETS["data"])
        payload["status"]["sync_state"] = "scheduled"
        payload["succeeded_at"] = baseline.to_iso8601_string()
        payload["failed_at"] = None
        mock_get_connector.return_value = payload

        hook = FivetranHook(fivetran_conn_id="conn_fivetran")
        poll_started = pendulum.now("UTC").subtract(seconds=120)

        with pytest.raises(AirflowException, match="appears stale"):
            hook.is_synced_after_target_time(
                connector_id="interchangeable_revenge",
                completed_after_time=baseline,
                stale_idle_timeout_seconds=60,
                saw_syncing=True,
                poll_started_at=poll_started,
                connector_details=payload,
            )

    @mock.patch("fivetran_provider_async.hooks.FivetranHook.get_connector")
    def test_succeeded_at_wins_when_sync_state_still_syncing(self, mock_get_connector):
        baseline = pendulum.datetime(2026, 5, 28, 8, 0, tz="UTC")
        success = baseline.add(minutes=5)
        payload = copy.deepcopy(MOCK_FIVETRAN_RESPONSE_PAYLOAD_SHEETS["data"])
        payload["status"]["sync_state"] = "syncing"
        payload["succeeded_at"] = success.to_iso8601_string()
        mock_get_connector.return_value = payload

        hook = FivetranHook(fivetran_conn_id="conn_fivetran")
        assert hook.is_synced_after_target_time(
            connector_id="interchangeable_revenge",
            completed_after_time=baseline,
            always_wait_when_syncing=False,
            connector_details=payload,
        )
