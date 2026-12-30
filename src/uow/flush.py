import enum

from uow.instrumentation import InstrumentationRegistry


class OpType(enum.Enum):
    INSERT = "insert"
    UPDATE = "update"
    DELETE = "delete"


def _depth_sort_key(
    depth: dict[type, int],
    item: tuple[OpType, type, list[object]],
) -> int:
    return depth.get(item[1], 0)


def sort_operations(
    registry: InstrumentationRegistry,
    operations: list[tuple[OpType, type, list[object]]],
) -> list[tuple[OpType, type, list[object]]]:
    depth = registry.depth_levels()

    inserts = [op for op in operations if op[0] is OpType.INSERT]
    updates = [op for op in operations if op[0] is OpType.UPDATE]
    deletes = [op for op in operations if op[0] is OpType.DELETE]

    key = lambda item: _depth_sort_key(depth, item)  # noqa: E731

    inserts.sort(key=key)
    updates.sort(key=key)
    deletes.sort(key=key, reverse=True)

    return inserts + updates + deletes
