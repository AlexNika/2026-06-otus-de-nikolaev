"""Unit-тесты _shared/contract.py (TODO 5.1).

Variable.get и PostgresHook мокируются: тестируется логика контракта,
а не интеграция с Airflow/БД (она покрыта smoke-контуром TODO 5.2).
"""

from __future__ import annotations

import json
import logging
from unittest.mock import MagicMock, patch

import pytest
from airflow.exceptions import AirflowException

from _shared import contract


class TestLoadContract:
    def test_dict_passthrough(self):
        with patch.object(contract.Variable, 'get', return_value={'batch_num': 3}):
            assert contract.load_contract() == {'batch_num': 3}

    def test_json_string(self):
        with patch.object(contract.Variable, 'get', return_value=json.dumps({'batch_num': 3})):
            assert contract.load_contract() == {'batch_num': 3}

    def test_missing_variable_returns_none(self):
        with patch.object(contract.Variable, 'get', return_value=None):
            assert contract.load_contract() is None

    def test_invalid_json_strict_raises(self):
        with patch.object(contract.Variable, 'get', return_value='{bad json'):
            with pytest.raises(ValueError, match='is not valid JSON'):
                contract.load_contract(strict=True)

    def test_invalid_json_non_strict_warns(self, caplog):
        with patch.object(contract.Variable, 'get', return_value='{bad json'):
            with caplog.at_level(logging.WARNING):
                assert contract.load_contract(strict=False) is None
        assert 'is not valid JSON' in caplog.text

    def test_non_object_json_strict_raises(self):
        with patch.object(contract.Variable, 'get', return_value='[1, 2]'):
            with pytest.raises(ValueError, match='must be a JSON object'):
                contract.load_contract(strict=True)

    def test_read_error_strict_chains_exception(self):
        with patch.object(contract.Variable, 'get', side_effect=AirflowException('boom')):
            with pytest.raises(ValueError, match='Cannot read Airflow Variable') as exc_info:
                contract.load_contract(strict=True)
        assert isinstance(exc_info.value.__cause__, AirflowException)

    def test_read_error_non_strict_returns_none(self):
        with patch.object(contract.Variable, 'get', side_effect=AirflowException('boom')):
            assert contract.load_contract(strict=False) is None


class TestResolveBatchNum:
    def test_params_override_wins_over_contract(self, caplog):
        with patch.object(contract, 'load_contract', return_value={'batch_num': 5}):
            with caplog.at_level(logging.WARNING):
                batch_num, result_contract = contract.resolve_batch_num(
                    {'batch_num': '3'}, empty_hint='hint'
                )
        assert batch_num == 3
        assert result_contract == {'batch_num': 5}
        assert 'overrides contract batch_num=5' in caplog.text

    def test_from_variable_contract(self):
        with patch.object(contract, 'load_contract', return_value={'batch_num': '2'}):
            batch_num, result_contract = contract.resolve_batch_num({}, empty_hint='hint')
        assert batch_num == 2
        assert result_contract == {'batch_num': '2'}

    def test_empty_contract_raises_with_hint(self):
        with patch.object(contract, 'load_contract', return_value=None):
            with pytest.raises(ValueError, match='hint'):
                contract.resolve_batch_num({}, empty_hint='hint')

    def test_empty_string_param_falls_back_to_contract(self):
        with patch.object(contract, 'load_contract', return_value={'batch_num': 1}):
            batch_num, _ = contract.resolve_batch_num({'batch_num': ''}, empty_hint='hint')
        assert batch_num == 1

    def test_out_of_range_batch_raises(self):
        with patch.object(contract, 'load_contract', return_value={'batch_num': 999}):
            with pytest.raises(ValueError, match='batch_num must be in'):
                contract.resolve_batch_num({}, empty_hint='hint')


class TestLatestSuccessLog:
    def test_returns_row(self):
        hook = MagicMock()
        hook.get_first.return_value = (10, 22, '2026-01-01')
        assert contract.latest_success_log(hook, 0) == (10, 22, '2026-01-01')
        assert hook.get_first.call_args.kwargs['parameters'] == (0,)

    def test_no_row_raises(self):
        hook = MagicMock()
        hook.get_first.return_value = None
        with pytest.raises(ValueError, match='No successful raw.load_log row'):
            contract.latest_success_log(hook, 0)


class TestReferenceCounts:
    def test_all_non_empty(self):
        hook = MagicMock()
        hook.get_first.return_value = (134, 21, 49688)
        contract.reference_counts(hook)

    @pytest.mark.parametrize('row', [None, (0, 21, 49688), (134, 0, 0)])
    def test_empty_reference_raises(self, row):
        hook = MagicMock()
        hook.get_first.return_value = row
        with pytest.raises(ValueError, match='Reference tables are empty'):
            contract.reference_counts(hook)
