"""Unit-тесты data/utils.py (TODO 5.1): чтение env для хостовых скриптов."""

from __future__ import annotations

import pytest

from data.utils import ConfigError, first_required, required, to_bool, to_int


class TestRequired:
    def test_value_stripped(self, monkeypatch):
        monkeypatch.setenv('CI_TEST_VAR', '  value  ')
        assert required('CI_TEST_VAR') == 'value'

    @pytest.mark.parametrize('raw', [None, '', '   '])
    def test_missing_or_empty_raises(self, monkeypatch, raw):
        if raw is None:
            monkeypatch.delenv('CI_TEST_VAR', raising=False)
        else:
            monkeypatch.setenv('CI_TEST_VAR', raw)
        with pytest.raises(ConfigError, match='CI_TEST_VAR'):
            required('CI_TEST_VAR')


class TestFirstRequired:
    def test_first_non_empty_wins(self, monkeypatch):
        monkeypatch.setenv('CI_TEST_A', '')
        monkeypatch.setenv('CI_TEST_B', ' b ')
        assert first_required('CI_TEST_A', 'CI_TEST_B') == 'b'

    def test_none_set_raises_listing_names(self, monkeypatch):
        monkeypatch.delenv('CI_TEST_A', raising=False)
        monkeypatch.delenv('CI_TEST_B', raising=False)
        with pytest.raises(ConfigError, match='CI_TEST_A, CI_TEST_B'):
            first_required('CI_TEST_A', 'CI_TEST_B')


class TestToBool:
    @pytest.mark.parametrize('raw', ['1', 'true', 'TRUE', 'Yes', 'y', 'on', ' on '])
    def test_truthy(self, raw):
        assert to_bool(raw) is True

    @pytest.mark.parametrize('raw', ['0', 'false', 'no', 'off', 'anything'])
    def test_falsy(self, raw):
        assert to_bool(raw) is False

    @pytest.mark.parametrize('raw', [None, '', '   '])
    def test_default(self, raw):
        assert to_bool(raw) is False
        assert to_bool(raw, default=True) is True


class TestToInt:
    def test_value(self):
        assert to_int(' 42 ', default=0) == 42

    @pytest.mark.parametrize('raw', [None, '', '  '])
    def test_default(self, raw):
        assert to_int(raw, default=7) == 7

    def test_invalid_raises(self):
        with pytest.raises(ConfigError, match='целое число'):
            to_int('abc', default=0)
