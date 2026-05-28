import pytest
from unittest import mock

from airflow.exceptions import AirflowSkipException
from fivetran_provider_async.operators import FivetranOperator


class TestFivetranOperatorScheduleSkip:
    def test_pre_execute_skips_before_hook(self):
        operator = FivetranOperator(
            task_id="sync",
            connector_id="abc",
            skip_if_not_latest_schedule=True,
        )
        context = {
            "dag": mock.Mock(schedule="0 * * * *"),
            "data_interval_end": mock.Mock(),
        }
        with mock.patch(
            "fivetran_provider_async.operators.ensure_latest_scheduled_run",
            side_effect=AirflowSkipException("skip"),
        ) as ensure_mock:
            with pytest.raises(AirflowSkipException):
                operator.pre_execute(context)
            ensure_mock.assert_called_once_with(context)

    @mock.patch.object(FivetranOperator, "hook", new_callable=mock.PropertyMock)
    def test_execute_not_called_when_pre_execute_skips(self, mock_hook):
        operator = FivetranOperator(task_id="sync", connector_id="abc", skip_if_not_latest_schedule=True)
        with mock.patch.object(
            FivetranOperator,
            "pre_execute",
            side_effect=AirflowSkipException("skip"),
        ):
            with pytest.raises(AirflowSkipException):
                operator.pre_execute({})
        mock_hook.return_value.prep_connector.assert_not_called()
