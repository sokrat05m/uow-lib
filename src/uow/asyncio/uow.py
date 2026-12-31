from typing import Any

from uow.asyncio.mapper import Connection, GenericDataMapper
from uow.base_uow import BaseUnitOfWork
from uow.flush import OpType, sort_operations
from uow.instrumentation import InstrumentationRegistry


class UnitOfWork(BaseUnitOfWork[Connection, GenericDataMapper[Any]]):
    def __init__(
        self,
        connection: Connection,
        registry: InstrumentationRegistry,
    ) -> None:
        super().__init__(connection, registry)

    async def flush(self) -> None:
        try:
            await self._flush()
            self._ensure_unique_post_flush_identities()
            self._post_flush_cleanup()
        except BaseException as exc:
            await self._rollback_on_error(exc)
            raise

    async def commit(self) -> None:
        try:
            await self._flush()
            self._ensure_unique_post_flush_identities()
            await self._connection.commit()
        except BaseException as exc:
            await self._rollback_on_error(exc)
            raise
        self._post_flush_cleanup()

    async def rollback(self) -> None:
        try:
            await self._connection.rollback()
        finally:
            self._detach_all()

    async def _flush(self) -> None:
        operations = self._build_operations()
        ordered = sort_operations(self._registry, operations)

        for op_type, entity_type, entities in ordered:
            mapper = self._get_mapper(entity_type)
            if op_type is OpType.INSERT:
                await mapper.save(entities)
            elif op_type is OpType.UPDATE:
                await mapper.update(entities)
            elif op_type is OpType.DELETE:
                await mapper.delete(entities)

    async def _rollback_on_error(self, original: BaseException) -> None:
        try:
            await self._connection.rollback()
        except Exception as rollback_err:
            original.add_note(
                f"Rollback failed during error recovery: {rollback_err!r}",
            )
        finally:
            self._detach_all()
