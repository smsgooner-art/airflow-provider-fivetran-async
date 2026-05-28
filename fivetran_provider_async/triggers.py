from __future__ import annotations

import asyncio
from typing import Any, AsyncIterator, Dict, Tuple

import pendulum
from airflow.exceptions import AirflowException
from airflow.triggers.base import BaseTrigger, TriggerEvent

from fivetran_provider_async.hooks import FivetranHookAsync


class FivetranTrigger(BaseTrigger):
    """
    FivetranTrigger is fired as deferred class with params to run the task in trigger worker

    :param task_id: Reference to task id of the Dag
    :param connector_id: Reference to the Fivetran connector id being used
    :param fivetran_conn_id: Reference to Fivetran connection id
    :param previous_completed_at: The last time the connector ran, collected on Sensor
        initialization.
    :param xcom: If used, FivetranSensor receives timestamp of previously
        completed sync
    :param poke_interval: polling period in seconds to check for the status
    :param reschedule_wait_time: Optional, if connector is in reset state,
        number of seconds to wait before restarting the sync.
    :param stale_idle_timeout_seconds: Optional timeout for stale idle detection (see hook).
    """

    def __init__(
        self,
        task_id: str,
        connector_id: str,
        fivetran_conn_id: str,
        previous_completed_at: pendulum.DateTime | None = None,
        xcom: str = "",
        poke_interval: float = 4.0,
        reschedule_wait_time: int | None = None,
        stale_idle_timeout_seconds: int | None = None,
    ):
        super().__init__()
        self.task_id = task_id
        self.connector_id = connector_id
        self.fivetran_conn_id = fivetran_conn_id
        self.previous_completed_at = previous_completed_at
        self.xcom = xcom
        self.poke_interval = poke_interval
        self.reschedule_wait_time = reschedule_wait_time
        self.stale_idle_timeout_seconds = stale_idle_timeout_seconds

    def serialize(self) -> Tuple[str, Dict[str, Any]]:
        """Serializes FivetranTrigger arguments and classpath."""
        return (
            "fivetran_provider_async.triggers.FivetranTrigger",
            {
                "task_id": self.task_id,
                "poke_interval": self.poke_interval,
                "connector_id": self.connector_id,
                "fivetran_conn_id": self.fivetran_conn_id,
                "previous_completed_at": self.previous_completed_at,
                "xcom": self.xcom,
                "reschedule_wait_time": self.reschedule_wait_time,
                "stale_idle_timeout_seconds": self.stale_idle_timeout_seconds,
            },
        )

    async def run(self) -> AsyncIterator["TriggerEvent"]:  # type: ignore[override]
        """
        Make async connection to Fivetran,
        Trigger will yield when connector's sync finishes
        """
        try:
            hook = FivetranHookAsync(fivetran_conn_id=self.fivetran_conn_id)
            if self.previous_completed_at is None:
                self.previous_completed_at = await hook.get_last_sync_async(self.connector_id, self.xcom)

            poll_started_at = pendulum.now("UTC")
            saw_syncing = False

            while True:
                connector_details = await hook.get_connector_async(self.connector_id)
                sync_state = connector_details["status"]["sync_state"]
                if sync_state == "syncing":
                    saw_syncing = True

                try:
                    res = await hook.is_synced_after_target_time_async(
                        connector_id=self.connector_id,
                        completed_after_time=self.previous_completed_at,
                        reschedule_wait_time=self.reschedule_wait_time,
                        always_wait_when_syncing=False,
                        propagate_failures_forward=True,
                        stale_idle_timeout_seconds=self.stale_idle_timeout_seconds,
                        saw_syncing=saw_syncing,
                        poll_started_at=poll_started_at,
                        connector_details=connector_details,
                    )
                except AirflowException as exc:
                    yield TriggerEvent({"status": "error", "message": str(exc)})
                    return

                if res == "success":
                    self.previous_completed_at = await hook.get_last_sync_async(self.connector_id)
                    msg = "Fivetran connector %s finished syncing at %s" % (
                        self.connector_id,
                        self.previous_completed_at,
                    )
                    yield TriggerEvent(
                        {
                            "status": "success",
                            "message": msg,
                            "return_value": self.previous_completed_at.to_iso8601_string(),
                        }
                    )
                    return

                self.log.info("sync is still running...")
                self.log.info("sleeping for %s seconds.", self.poke_interval)
                await asyncio.sleep(self.poke_interval)
        except Exception as e:
            yield TriggerEvent({"status": "error", "message": str(e)})
            return
