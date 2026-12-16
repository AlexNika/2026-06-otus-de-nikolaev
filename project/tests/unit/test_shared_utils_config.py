"""Unit-тесты _shared/utils.py и _shared/config.py (TODO 5.1)."""

from __future__ import annotations

import logging
from datetime import timedelta

import pytest

from _shared.config import (
    BATCH_CONTRACT_VAR,
    NUM_BATCHES,
    REFERENCE_TABLES,
    make_default_args,
)
from _shared.utils import as_int, optional_int, validate_batch_num


class TestAsInt:
    @pytest.mark.parametrize('value', [5, '5', ' 5 ', 5.0])
    def test_valid(self, value):
        assert as_int(value, 'field') == 5

    @pytest.mark.parametrize('value', ['abc', None, '', '1.5'])
    def test_invalid_raises_with_field_name(self, value):
        with pytest.raises(ValueError, match='field must be integer'):
            as_int(value, 'field')


class TestOptionalInt:
    def test_none(self):
        assert optional_int(None, 'field') is None

    def test_valid(self):
        assert optional_int('7', 'field') == 7

    def test_invalid_returns_none_and_warns(self, caplog):
        with caplog.at_level(logging.WARNING):
            assert optional_int('abc', 'field') is None
        assert 'field is not an integer' in caplog.text


class TestValidateBatchNum:
    @pytest.mark.parametrize('batch_num', [0, NUM_BATCHES - 1])
    def test_valid(self, batch_num):
        validate_batch_num(batch_num)

    @pytest.mark.parametrize('batch_num', [-1, NUM_BATCHES, NUM_BATCHES + 100])
    def test_out_of_range(self, batch_num):
        with pytest.raises(ValueError, match='batch_num must be in'):
            validate_batch_num(batch_num)


class TestConfig:
    def test_contract_constants(self):
        assert BATCH_CONTRACT_VAR == 'instacart_last_batch'
        assert REFERENCE_TABLES == ('aisles', 'departments', 'products')
        assert isinstance(NUM_BATCHES, int) and NUM_BATCHES > 0

    def test_make_default_args_defaults(self):
        args = make_default_args()
        assert args['owner'] == 'de-course'
        assert args['retries'] == 1
        assert args['retry_delay'] == timedelta(minutes=2)
        assert args['email_on_failure'] is False

    def test_make_default_args_no_retry_delay(self):
        args = make_default_args(retry_delay=None)
        assert 'retry_delay' not in args

    def test_make_default_args_custom(self):
        args = make_default_args(owner='custom', retries=3)
        assert args['owner'] == 'custom'
        assert args['retries'] == 3
