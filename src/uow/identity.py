import enum
from collections.abc import Iterable
from typing import Final, Literal

from uow.exceptions import DuplicateEntityError


class _Missing(enum.Enum):
    MISSING = "MISSING"

    def __bool__(self) -> Literal[False]:
        return False


MISSING: Final = _Missing.MISSING
type MissingType = Literal[_Missing.MISSING]


class IdentityMap:
    def __init__(self) -> None:
        self._map: dict[tuple[type, tuple[object, ...]], object] = {}

    def get(self, entity_type: type, key: tuple[object, ...]) -> object | None:
        return self._map.get((entity_type, key))

    def put(
        self,
        key: tuple[object, ...],
        entity: object,
    ) -> None:
        entity_type = type(entity)
        map_key = (entity_type, key)
        if map_key in self._map:
            raise DuplicateEntityError(
                f"{entity_type.__name__} with key {key} already registered",
            )
        self._map[map_key] = entity

    def remove(self, entity_type: type, key: tuple[object, ...]) -> None:
        self._map.pop((entity_type, key), None)

    def clear(self) -> None:
        self._map.clear()

    def ensure_can_put_many(
        self,
        additions: Iterable[tuple[tuple[object, ...], object]],
        *,
        excluding: set[tuple[type, tuple[object, ...]]] | None = None,
    ) -> None:
        excluded = excluding or set()
        seen: set[tuple[type, tuple[object, ...]]] = set()
        for key, entity in additions:
            entity_type = type(entity)
            map_key = (entity_type, key)
            if map_key in seen or (
                map_key not in excluded and map_key in self._map
            ):
                raise DuplicateEntityError(
                    f"{entity_type.__name__} with key {key} "
                    "already registered",
                )
            seen.add(map_key)
