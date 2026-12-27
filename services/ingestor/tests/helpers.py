import json
from collections.abc import Mapping, MutableSequence
from datetime import UTC, datetime
from typing import TypeGuard


class SeededRng:
    def __init__(self, seed: int) -> None:
        self._state = seed & 0x7FFFFFFF

    def _next_int(self, bound: int) -> int:
        self._state = (self._state * 1_103_515_245 + 12_345) & 0x7FFFFFFF
        return self._state % bound

    def shuffle[T](self, items: MutableSequence[T], /) -> None:
        for index in range(len(items) - 1, 0, -1):
            swap_index = self._next_int(index + 1)
            items[index], items[swap_index] = items[swap_index], items[index]


class OrderedRng:
    def shuffle[T](self, _items: MutableSequence[T], /) -> None:
        pass


def must[T](value: T | None) -> T:
    assert value is not None
    return value


def naive_datetime(
    year: int,
    month: int,
    day: int,
    hour: int = 0,
    minute: int = 0,
    second: int = 0,
) -> datetime:
    return datetime(year, month, day, hour, minute, second, tzinfo=UTC).replace(tzinfo=None)


def _is_dict(value: object) -> TypeGuard[dict[object, object]]:
    return isinstance(value, dict)


def _is_list(value: object) -> TypeGuard[list[object]]:
    return isinstance(value, list)


def as_dict(value: object) -> dict[str, object]:
    assert _is_dict(value)
    result: dict[str, object] = {}
    for key, item in value.items():
        assert isinstance(key, str)
        result[key] = item
    return result


def as_list(value: object) -> list[object]:
    assert _is_list(value)
    return value


def json_dict(raw: str) -> dict[str, object]:
    return as_dict(json.loads(raw))


def json_lines(raw: str) -> list[dict[str, object]]:
    return [json_dict(line) for line in raw.splitlines()]


def dict_field(mapping: Mapping[str, object], key: str) -> dict[str, object]:
    return as_dict(mapping[key])


def str_field(mapping: Mapping[str, object], key: str) -> str:
    value = mapping[key]
    assert isinstance(value, str)
    return value


def int_field(mapping: Mapping[str, object], key: str) -> int:
    value = mapping[key]
    assert type(value) is int
    return value
