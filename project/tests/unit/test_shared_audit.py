"""Unit-тесты _shared/audit.py (TODO 5.1)."""

from __future__ import annotations

from datetime import datetime, UTC
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from airflow.sdk.exceptions import AirflowFailException

from _shared import audit


class TestCollectTaskStates:
    def test_xcom_presence_means_success(self):
        ti = MagicMock()
        ti.xcom_pull.side_effect = lambda task_ids: {'a': {'ok': True}, 'b': None}[task_ids]
        states = audit.collect_task_states(ti, ['a', 'b'])
        assert states == {'a': 'success', 'b': 'failed'}

    def test_empty_task_list(self):
        assert audit.collect_task_states(MagicMock(), []) == {}


class TestAuditStatus:
    def test_all_success(self):
        status, message = audit.audit_status({'a': 'success', 'b': 'success'})
        assert status == 'SUCCESS'
        assert message == 'a=success; b=success'

    def test_any_failed(self):
        status, message = audit.audit_status({'a': 'success', 'b': 'failed'})
        assert status == 'FAILED'
        assert message == 'a=success; b=failed'

    def test_empty_states_is_success(self):
        status, _ = audit.audit_status({})
        assert status == 'SUCCESS'


class TestResolveAuditBatchNum:
    def test_xcom_priority(self):
        ti = MagicMock()
        ti.xcom_pull.return_value = {'batch_num': '4'}
        context = {'ti': ti, 'params': {'batch_num': 7}}
        assert audit.resolve_audit_batch_num(context, xcom_task_id='check') == 4
        ti.xcom_pull.assert_called_once_with(task_ids='check')

    def test_params_fallback(self):
        context = {'params': {'batch_num': '7'}}
        assert audit.resolve_audit_batch_num(context) == 7

    def test_contract_fallback(self):
        with patch.object(audit, 'load_contract', return_value={'batch_num': 2}):
            assert audit.resolve_audit_batch_num({}) == 2

    def test_nothing_available_returns_none(self):
        with patch.object(audit, 'load_contract', return_value=None):
            assert audit.resolve_audit_batch_num({}) is None

    def test_non_dict_xcom_ignored(self):
        ti = MagicMock()
        ti.xcom_pull.return_value = 'not a dict'
        context = {'ti': ti, 'params': {'batch_num': 5}}
        assert audit.resolve_audit_batch_num(context, xcom_task_id='check') == 5


class TestInsertDbtRun:
    def test_full_context(self):
        hook = MagicMock()
        started = datetime(2026, 12, 16, tzinfo=UTC)
        logical = datetime(2026, 12, 15, tzinfo=UTC)
        context = {
            'dag_id': 'dag_x',
            'run_id': 'run_x',
            'logical_date': logical,
            'dag_run': SimpleNamespace(start_date=started),
        }
        audit.insert_dbt_run(
            hook, context,
            default_dag_id='default_dag', batch_num=3,
            dbt_command='dbt build', status='SUCCESS', message='ok',
        )
        sql, kwargs = hook.run.call_args.args[0], hook.run.call_args.kwargs
        assert sql == audit.AUDIT_INSERT_SQL
        assert kwargs['parameters'] == (
            'dag_x', 'run_x', logical, 3, 'dbt build', 'SUCCESS', started, 'ok',
        )

    def test_fallbacks(self):
        hook = MagicMock()
        audit.insert_dbt_run(
            hook, {},
            default_dag_id='default_dag', batch_num=None,
            dbt_command='dbt build', status='FAILED', message='m',
        )
        params = hook.run.call_args.kwargs['parameters']
        assert params[0] == 'default_dag'
        assert params[1] == 'unknown'
        assert params[2] is None      # logical_ts
        assert params[6] is None      # started_at → COALESCE(..., now()) в SQL


class TestFailIfAuditFailed:
    def test_success_does_not_raise(self):
        audit.fail_if_audit_failed('SUCCESS', dag_id='d', batch_num=0, message='ok')

    def test_failed_raises_without_retry(self):
        with pytest.raises(AirflowFailException, match='d failed for batch_num=0'):
            audit.fail_if_audit_failed('FAILED', dag_id='d', batch_num=0, message='m')
