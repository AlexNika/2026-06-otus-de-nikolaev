"""Общие преобразования и валидация параметров."""

from __future__ import annotations

import logging
from typing import Any

from _shared.config import NUM_BATCHES

logger = logging.getLogger(__name__)


def as_int(value: Any, field_name: str) -> int:
    """Безопасно приводим значение к int."""
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f'{field_name} must be integer, got {value!r}') from exc


def optional_int(value: Any, field_name: str) -> int | None:
    """Приводим к int; None, если значение отсутствует или нечисловое."""
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        logger.warning('%s is not an integer: %r', field_name, value)
        return None


def validate_batch_num(batch_num: int) -> None:
    if not 0 <= batch_num < NUM_BATCHES:
        raise ValueError(f'batch_num must be in [0, {NUM_BATCHES}), got {batch_num}')
