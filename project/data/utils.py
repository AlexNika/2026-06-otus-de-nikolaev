import os

class ConfigError(RuntimeError):
    pass

def required(name: str) -> str:
    value = os.environ.get(name)
    if not value or not value.strip():
        raise ConfigError(f"Отсутствует {name}. Задайте её в окружении или .env")
    return value.strip()

def first_required(*names: str) -> str:
    for name in names:
        value = os.environ.get(name)
        if value and value.strip():
            return value.strip()
    raise ConfigError(f"Не задана ни одна из переменных: {', '.join(names)}")

def to_bool(value: str | None, default: bool=False) -> bool:
    if value is None or not value.strip():
        return default
    return value.strip().lower() in {"1", "true", "yes", "y", "on"}

def to_int(value: str | None, default: int) -> int:
    if value is None or not value.strip():
        return default
    try:
        return int(value.strip())
    except ValueError as e:
        raise ConfigError(f"Ожидалось целое число, получено: {value!r}") from e
