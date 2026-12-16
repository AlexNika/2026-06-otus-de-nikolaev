"""Unit-тесты _shared/dq.py (TODO 5.1): парсинг артефактов dbt и персистенция.

Артефакты run_results.json/manifest.json синтезируются в tmp_path;
PostgresHook мокируется (реальная запись покрыта smoke-контуром TODO 5.2).
"""

from __future__ import annotations

import json
import os
import time
from datetime import datetime, timedelta, UTC
from unittest.mock import MagicMock

import pytest

from _shared import dq


def _write_artifacts(target_dir, results, nodes=None, sources=None, generated_at=None):
    """Мини-артефакты dbt: run_results.json + manifest.json."""
    target_dir.mkdir(parents=True, exist_ok=True)
    metadata = {}
    if generated_at is not None:
        metadata['generated_at'] = generated_at
    (target_dir / 'run_results.json').write_text(
        json.dumps({'metadata': metadata, 'results': results}), encoding='utf-8'
    )
    (target_dir / 'manifest.json').write_text(
        json.dumps({'nodes': nodes or {}, 'sources': sources or {}}), encoding='utf-8'
    )


def _result(unique_id, status='pass', failures=0):
    return {'unique_id': unique_id, 'status': status, 'failures': failures, 'execution_time': 0.1}


class TestBuildDqContext:
    def test_from_context(self):
        context = {'dag_id': 'd', 'run_id': 'r'}
        assert dq.build_dq_context(context, batch_num=1, layer='dds', default_dag_id='x') == {
            'dag_id': 'd', 'run_id': 'r', 'batch_num': 1, 'layer': 'dds',
        }

    def test_fallbacks(self):
        assert dq.build_dq_context({}, batch_num=None, layer='mart', default_dag_id='x') == {
            'dag_id': 'x', 'run_id': 'unknown', 'batch_num': None, 'layer': 'mart',
        }


class TestNormalizeStatus:
    @pytest.mark.parametrize(('raw', 'expected'), [
        ('pass', 'pass'), ('PASS', 'pass'), ('fail', 'fail'), ('warn', 'warn'),
        ('skipped', 'skipped'), ('runtime error', 'error'), ('whatever', 'error'),
    ])
    def test_mapping(self, raw, expected):
        assert dq._normalize_status(raw) == expected


class TestParseRunResults:
    def test_generic_model_test_layer_and_name(self, tmp_path):
        _write_artifacts(
            tmp_path / 'target',
            results=[_result('test.proj.not_null_stg_orders_order_id')],
            nodes={
                'test.proj.not_null_stg_orders_order_id': {
                    'name': 'not_null_stg_orders_order_id',
                    'attached_node': 'model.proj.stg_orders',
                    'tags': [],
                },
                'model.proj.stg_orders': {'name': 'stg_orders', 'schema': 'staging'},
            },
        )
        rows = dq.parse_run_results(str(tmp_path), default_layer='staging')
        assert rows == [{
            'test_name': 'not_null_stg_orders_order_id',
            'model_name': 'stg_orders',
            'layer': 'staging',
            'status': 'pass',
            'failures': 0,
            'execution_time_sec': 0.1,
        }]

    def test_source_test_classified_raw(self, tmp_path):
        _write_artifacts(
            tmp_path / 'target',
            results=[_result('test.proj.source_not_null')],
            nodes={
                'test.proj.source_not_null': {
                    'name': 'source_not_null',
                    'attached_node': 'source.proj.raw.orders',
                    'tags': [],
                },
            },
            sources={'source.proj.raw.orders': {'source_name': 'raw', 'name': 'orders'}},
        )
        rows = dq.parse_run_results(str(tmp_path), default_layer='staging')
        assert rows[0]['layer'] == 'raw'
        assert rows[0]['model_name'] == 'raw.orders'

    def test_cross_layer_singular_test_defaults(self, tmp_path):
        _write_artifacts(
            tmp_path / 'target',
            results=[_result('test.proj.assert_row_counts_reconciliation')],
            nodes={
                'test.proj.assert_row_counts_reconciliation': {
                    'name': 'assert_row_counts_reconciliation',
                    'tags': [],
                    'depends_on': {'nodes': ['model.proj.stg_orders', 'model.proj.fct_orders_enriched']},
                },
                'model.proj.stg_orders': {'name': 'stg_orders', 'schema': 'staging'},
                'model.proj.fct_orders_enriched': {'name': 'fct_orders_enriched', 'schema': 'mart'},
            },
        )
        rows = dq.parse_run_results(str(tmp_path), default_layer='mart')
        assert rows[0]['layer'] == 'mart'      # дефолт DAG-а
        assert rows[0]['model_name'] is None   # кросс-слойный

    def test_layer_tag_priority(self, tmp_path):
        _write_artifacts(
            tmp_path / 'target',
            results=[_result('test.proj.t')],
            nodes={'test.proj.t': {'name': 't', 'tags': ['dds', 'mart'], 'depends_on': {'nodes': []}}},
        )
        rows = dq.parse_run_results(str(tmp_path), default_layer='staging')
        assert rows[0]['layer'] == 'mart'      # приоритет _LAYER_PRIORITY

    def test_source_relationships_model_name_from_kwargs(self, tmp_path):
        # attached_node=None у generic source-тестов; два родителя —
        # тестируемая сущность извлекается из test_metadata.kwargs.model.
        _write_artifacts(
            tmp_path / 'target',
            results=[_result('test.proj.source_relationships')],
            nodes={
                'test.proj.source_relationships': {
                    'name': 'source_relationships',
                    'attached_node': None,
                    'tags': [],
                    'depends_on': {'nodes': ['source.proj.raw.orders', 'model.proj.stg_orders']},
                    'test_metadata': {'kwargs': {'model': "source('raw', 'orders')"}},
                },
                'model.proj.stg_orders': {'name': 'stg_orders', 'schema': 'staging'},
            },
            sources={'source.proj.raw.orders': {'source_name': 'raw', 'name': 'orders'}},
        )
        rows = dq.parse_run_results(str(tmp_path), default_layer='staging')
        assert rows[0]['model_name'] == 'raw.orders'

    def test_non_test_nodes_skipped(self, tmp_path):
        _write_artifacts(
            tmp_path / 'target',
            results=[_result('model.proj.stg_orders'), _result('test.proj.t')],
            nodes={'test.proj.t': {'name': 't', 'tags': ['staging'], 'depends_on': {'nodes': []}}},
        )
        rows = dq.parse_run_results(str(tmp_path), default_layer='staging')
        assert len(rows) == 1

    def test_missing_artifact_returns_empty(self, tmp_path):
        assert dq.parse_run_results(str(tmp_path), default_layer='staging') == []

    def test_stale_by_generated_at(self, tmp_path):
        old = (datetime.now(UTC) - timedelta(hours=1)).isoformat()
        _write_artifacts(
            tmp_path / 'target',
            results=[_result('test.proj.t')],
            nodes={'test.proj.t': {'name': 't', 'tags': [], 'depends_on': {'nodes': []}}},
            generated_at=old,
        )
        assert dq.parse_run_results(str(tmp_path), default_layer='staging', min_mtime=time.time()) == []

    def test_fresh_by_generated_at(self, tmp_path):
        fresh = datetime.now(UTC).isoformat()
        _write_artifacts(
            tmp_path / 'target',
            results=[_result('test.proj.t')],
            nodes={'test.proj.t': {'name': 't', 'tags': [], 'depends_on': {'nodes': []}}},
            generated_at=fresh,
        )
        rows = dq.parse_run_results(str(tmp_path), default_layer='staging', min_mtime=time.time() - 60)
        assert len(rows) == 1

    def test_target_subdir(self, tmp_path):
        _write_artifacts(
            tmp_path / 'target' / 'dag_x',
            results=[_result('test.proj.t')],
            nodes={'test.proj.t': {'name': 't', 'tags': [], 'depends_on': {'nodes': []}}},
        )
        rows = dq.parse_run_results(str(tmp_path), default_layer='staging', target_subdir='target/dag_x')
        assert len(rows) == 1
        # В стандартном target артефактов нет — per-DAG каталог изолирован.
        assert dq.parse_run_results(str(tmp_path), default_layer='staging') == []

    def test_stale_by_mtime_fallback(self, tmp_path):
        # generated_at отсутствует → fallback на mtime (допуск 1 с).
        _write_artifacts(
            tmp_path / 'target',
            results=[_result('test.proj.t')],
            nodes={'test.proj.t': {'name': 't', 'tags': [], 'depends_on': {'nodes': []}}},
        )
        old = time.time() - 3600
        os.utime(tmp_path / 'target' / 'run_results.json', (old, old))
        assert dq.parse_run_results(str(tmp_path), default_layer='staging', min_mtime=time.time()) == []

    def test_invalid_generated_at_falls_back_to_mtime(self, tmp_path):
        # Невалидный generated_at → warning и fallback на mtime;
        # файл только что записан (свежий) → результаты не stale.
        _write_artifacts(
            tmp_path / 'target',
            results=[_result('test.proj.t')],
            nodes={'test.proj.t': {'name': 't', 'tags': [], 'depends_on': {'nodes': []}}},
            generated_at='not-a-timestamp',
        )
        rows = dq.parse_run_results(str(tmp_path), default_layer='staging', min_mtime=time.time() - 60)
        assert len(rows) == 1


class TestPersistDqResults:
    @staticmethod
    def _hook_with_conn():
        hook = MagicMock()
        conn = MagicMock()
        cursor = MagicMock()
        conn.cursor.return_value.__enter__ = MagicMock(return_value=cursor)
        conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        hook.get_conn.return_value = conn
        return hook, conn, cursor

    def test_idempotent_delete_insert(self, tmp_path):
        _write_artifacts(
            tmp_path / 'target',
            results=[_result('test.proj.t', status='fail', failures=2)],
            nodes={'test.proj.t': {'name': 't', 'tags': ['dds'], 'depends_on': {'nodes': []}}},
        )
        hook, conn, cursor = self._hook_with_conn()
        n = dq.persist_dq_results(
            hook, dag_id='d', run_id='r', batch_num=0,
            default_layer='staging', project_dir=str(tmp_path),
        )
        assert n == 1
        # DELETE по (dag_id, run_id) до INSERT — ретрай не плодит дубликаты.
        assert cursor.execute.call_args.args == (dq.DQ_DELETE_SQL, ('d', 'r'))
        insert_args = cursor.executemany.call_args.args
        assert insert_args[0] == dq.DQ_INSERT_SQL
        assert insert_args[1] == [('d', 'r', 0, 'dds', 't', None, 'fail', 2, 0.1)]
        conn.commit.assert_called_once()
        conn.close.assert_called_once()

    def test_no_rows_no_connection(self, tmp_path):
        hook = MagicMock()
        n = dq.persist_dq_results(
            hook, dag_id='d', run_id='r', batch_num=None,
            default_layer='staging', project_dir=str(tmp_path),
        )
        assert n == 0
        hook.get_conn.assert_not_called()

    def test_rollback_on_error(self, tmp_path):
        _write_artifacts(
            tmp_path / 'target',
            results=[_result('test.proj.t')],
            nodes={'test.proj.t': {'name': 't', 'tags': [], 'depends_on': {'nodes': []}}},
        )
        hook, conn, cursor = self._hook_with_conn()
        cursor.executemany.side_effect = Exception('insert failed')
        with pytest.raises(Exception, match='insert failed'):
            dq.persist_dq_results(
                hook, dag_id='d', run_id='r', batch_num=0,
                default_layer='staging', project_dir=str(tmp_path),
            )
        conn.rollback.assert_called_once()
        conn.commit.assert_not_called()
        conn.close.assert_called_once()
