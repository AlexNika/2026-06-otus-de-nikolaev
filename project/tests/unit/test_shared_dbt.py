"""Unit-тесты _shared/dbt.py (TODO 5.1).

subprocess мокируется: проверяются построение команды dbt, нормализация
селекторов, контракты upstream и обработка ошибок/таймаутов.
"""

from __future__ import annotations

import json
import subprocess
from unittest.mock import MagicMock, patch

import pytest

from _shared import dbt as dbt_mod


class TestVarsJson:
    def test_roundtrip(self):
        assert json.loads(dbt_mod.vars_json({'batch_num': 0})) == {'batch_num': 0}


class TestSelectorFromEnv:
    def test_unset_returns_default(self, monkeypatch):
        monkeypatch.delenv('CI_TEST_SELECTOR', raising=False)
        assert dbt_mod.selector_from_env('CI_TEST_SELECTOR', 'staging') == 'staging'

    @pytest.mark.parametrize('raw', ['', '   '])
    def test_empty_normalized_to_default(self, monkeypatch, raw):
        # Пустой KEY= из .env не должен молча отключать прогон/гейт.
        monkeypatch.setenv('CI_TEST_SELECTOR', raw)
        assert dbt_mod.selector_from_env('CI_TEST_SELECTOR', 'staging') == 'staging'

    def test_value_stripped(self, monkeypatch):
        monkeypatch.setenv('CI_TEST_SELECTOR', '  tag:mart  ')
        assert dbt_mod.selector_from_env('CI_TEST_SELECTOR', 'staging') == 'tag:mart'


class TestLoadDagIdList:
    def test_split_strip_drop_empty(self, monkeypatch):
        monkeypatch.setenv('CI_TEST_IDS', 'a, b ,,c,')
        assert dbt_mod.load_dag_id_list('CI_TEST_IDS') == ('a', 'b', 'c')

    def test_unset_returns_empty(self, monkeypatch):
        monkeypatch.delenv('CI_TEST_IDS', raising=False)
        assert dbt_mod.load_dag_id_list('CI_TEST_IDS') == ()


class TestRequireUpstreamDagIds:
    def test_empty_raises_with_env_name(self):
        with pytest.raises(ValueError, match='CI_TEST_IDS is not set'):
            dbt_mod.require_upstream_dag_ids(
                (), env_name='CI_TEST_IDS', kind='transform', example='dag_a'
            )

    def test_non_empty_passthrough(self):
        ids = ('dag_a', 'dag_b')
        assert dbt_mod.require_upstream_dag_ids(
            ids, env_name='CI_TEST_IDS', kind='transform', example='dag_a'
        ) == ids


class TestLatestUpstreamRun:
    def test_success_uppercased(self):
        hook = MagicMock()
        hook.get_first.return_value = ('dag_a', 'success')
        assert dbt_mod.latest_upstream_run(hook, 0, ('dag_a',)) == ('dag_a', 'SUCCESS')
        assert hook.get_first.call_args.kwargs['parameters'] == (['dag_a'], 0)

    def test_no_row_raises(self):
        hook = MagicMock()
        hook.get_first.return_value = None
        with pytest.raises(ValueError, match='No control.dbt_runs row found'):
            dbt_mod.latest_upstream_run(hook, 0, ('dag_a',))

    def test_failed_status_raises(self):
        hook = MagicMock()
        hook.get_first.return_value = ('dag_a', 'FAILED')
        with pytest.raises(ValueError, match='expected SUCCESS'):
            dbt_mod.latest_upstream_run(hook, 0, ('dag_a',))


@pytest.fixture
def run_dbt_env(tmp_path, monkeypatch):
    """Изолированное окружение run_dbt: проект в tmp, dbt в PATH, subprocess мок."""
    project_dir = tmp_path / 'dbt_project'
    project_dir.mkdir()
    monkeypatch.setattr(dbt_mod, 'DBT_PROJECT_DIR', str(project_dir))
    monkeypatch.setattr(dbt_mod, 'DBT_PROFILES_DIR', str(project_dir))
    monkeypatch.setattr(dbt_mod, 'DBT_EXECUTABLE', 'dbt')
    monkeypatch.setattr(dbt_mod, 'DBT_THREADS', 0)
    monkeypatch.setattr(dbt_mod.shutil, 'which', lambda _: '/usr/bin/dbt')
    completed = subprocess.CompletedProcess(args=[], returncode=0, stdout='ok', stderr='')
    with patch.object(dbt_mod.subprocess, 'run', return_value=completed) as run_mock:
        yield project_dir, run_mock


class TestRunDbt:
    def test_command_building(self, run_dbt_env):
        _, run_mock = run_dbt_env
        result = dbt_mod.run_dbt(
            'build', 'tag:mart --exclude tag:mv_heavy', {'batch_num': 1},
            full_refresh=True, target_path='target/dag_x',
        )
        cmd = run_mock.call_args.args[0]
        assert cmd[0] == '/usr/bin/dbt'
        assert cmd[1] == 'build'
        assert '--full-refresh' in cmd
        # Селектор разбит shlex на отдельные токены CLI.
        select_tail = cmd[cmd.index('--select') + 1:cmd.index('--vars')]
        assert select_tail == ['tag:mart', '--exclude', 'tag:mv_heavy']
        assert json.loads(cmd[cmd.index('--vars') + 1]) == {'batch_num': 1}
        assert cmd[cmd.index('--target-path') + 1] == 'target/dag_x'
        assert result['returncode'] == 0

    def test_multiword_subcommand(self, run_dbt_env):
        _, run_mock = run_dbt_env
        dbt_mod.run_dbt('source freshness', 'source:raw', {'batch_num': 0})
        cmd = run_mock.call_args.args[0]
        assert cmd[1:3] == ['source', 'freshness']

    def test_threads_added_when_positive(self, run_dbt_env, monkeypatch):
        _, run_mock = run_dbt_env
        monkeypatch.setattr(dbt_mod, 'DBT_THREADS', 2)
        dbt_mod.run_dbt('run', 'staging', {})
        cmd = run_mock.call_args.args[0]
        assert cmd[cmd.index('--threads') + 1] == '2'

    def test_nonzero_exit_raises(self, run_dbt_env):
        _, run_mock = run_dbt_env
        run_mock.return_value = subprocess.CompletedProcess(args=[], returncode=1, stdout='', stderr='err')
        with pytest.raises(RuntimeError, match='exit code 1'):
            dbt_mod.run_dbt('test', 'staging', {})

    def test_timeout_raises(self, run_dbt_env):
        _, run_mock = run_dbt_env
        run_mock.side_effect = subprocess.TimeoutExpired(cmd='dbt', timeout=5)
        with pytest.raises(RuntimeError, match='timed out after 5s'):
            dbt_mod.run_dbt('run', 'staging', {}, timeout_seconds=5)

    def test_missing_executable_raises(self, run_dbt_env):
        _, run_mock = run_dbt_env
        run_mock.side_effect = FileNotFoundError()
        with pytest.raises(RuntimeError, match='dbt executable not found'):
            dbt_mod.run_dbt('run', 'staging', {})

    def test_missing_project_dir_raises(self, tmp_path, monkeypatch):
        monkeypatch.setattr(dbt_mod, 'DBT_PROJECT_DIR', str(tmp_path / 'absent'))
        with pytest.raises(FileNotFoundError, match='DBT project directory not found'):
            dbt_mod.run_dbt('run', 'staging', {})

    @pytest.mark.usefixtures('run_dbt_env')
    def test_empty_selector_with_require_raises(self):
        with pytest.raises(ValueError, match='selector is empty'):
            dbt_mod.run_dbt('run', '   ', {}, require_selector=True)

    def test_dq_persistence_before_returncode_check(self, run_dbt_env):
        _, run_mock = run_dbt_env
        run_mock.return_value = subprocess.CompletedProcess(args=[], returncode=1, stdout='', stderr='')
        with patch.object(dbt_mod, 'persist_dq_results') as persist_mock:
            with pytest.raises(RuntimeError):
                dbt_mod.run_dbt(
                    'test', 'staging', {},
                    dq_context={'dag_id': 'd', 'run_id': 'r', 'batch_num': 0, 'layer': 'staging'},
                    target_path='target/d',
                )
        # Провал dbt (exit 1) не мешает персистенции истории DQ.
        persist_mock.assert_called_once()
        kwargs = persist_mock.call_args.kwargs
        assert kwargs['dag_id'] == 'd'
        assert kwargs['target_subdir'] == 'target/d'
        assert kwargs['min_mtime'] > 0

    @pytest.mark.usefixtures('run_dbt_env')
    def test_dq_persistence_failure_is_best_effort(self):
        with patch.object(dbt_mod, 'persist_dq_results', side_effect=Exception('db down')):
            result = dbt_mod.run_dbt(
                'test', 'staging', {},
                dq_context={'dag_id': 'd', 'run_id': 'r', 'batch_num': 0, 'layer': 'staging'},
            )
        assert result['returncode'] == 0


class TestTail:
    def test_short_passthrough(self):
        assert dbt_mod._tail('abc') == 'abc'

    def test_none_empty(self):
        assert dbt_mod._tail(None) == ''

    def test_long_truncated(self):
        text = 'x' * 100
        out = dbt_mod._tail(text, limit=10)
        assert out.endswith('x' * 10)
        assert 'tail truncated' in out
