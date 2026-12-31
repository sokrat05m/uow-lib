import asyncio
from collections.abc import Iterable
from dataclasses import dataclass
from unittest.mock import AsyncMock

import pytest
from conftest import (
    Delivery,
    FakeDeliveryMapper,
    FakeItemMapper,
    FakeOrderMapper,
    Order,
    OrderItem,
)

from uow import (
    MISSING,
    EntityConfig,
    GenericDataMapper,
    InstrumentationRegistry,
    ListOf,
    UnitOfWork,
)
from uow._entry import _EntityState
from uow.flush import sort_operations
from uow.tracking import _TRACKER_ATTR


class TestRegisterClean:
    def test_no_changes_no_update(self, order_uow: UnitOfWork) -> None:
        order = Order(id=1, customer="Alice", items=[], delivery=None)
        order_uow.register_clean(order)

        ops = order_uow._build_operations()
        assert ops == []

    def test_scalar_change_produces_update(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        order = Order(id=1, customer="Alice", items=[], delivery=None)
        order_uow.register_clean(order)

        order.customer = "Bob"

        ops = order_uow._build_operations()
        assert len(ops) == 1
        op_type, entity_type, entities = ops[0]
        assert op_type.value == "update"
        assert entity_type is Order
        assert entities == [order]


class TestRegisterNew:
    def test_new_entity_produces_insert(self, order_uow: UnitOfWork) -> None:
        order = Order(id=None, customer="Alice", items=[], delivery=None)
        order_uow.register_new(order)

        ops = order_uow._build_operations()
        assert len(ops) == 1
        assert ops[0][0].value == "insert"

    def test_new_with_children(self, order_uow: UnitOfWork) -> None:
        item = OrderItem(id=None, product="X", qty=1)
        order = Order(id=None, customer="Alice", items=[item], delivery=None)
        order_uow.register_new(order)

        ops = order_uow._build_operations()
        types_to_insert = {op[1] for op in ops if op[0].value == "insert"}
        assert Order in types_to_insert
        assert OrderItem in types_to_insert


class TestListTracking:
    def test_append_to_list_registers_new(self, order_uow: UnitOfWork) -> None:
        order = Order(id=1, customer="Alice", items=[], delivery=None)
        order_uow.register_clean(order)

        new_item = OrderItem(id=None, product="Y", qty=2)
        order.items.append(new_item)

        ops = order_uow._build_operations()
        insert_ops = [op for op in ops if op[0].value == "insert"]
        assert len(insert_ops) == 1
        assert insert_ops[0][1] is OrderItem
        assert insert_ops[0][2] == [new_item]

    def test_append_to_list_with_single_sibling_registers_new(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        delivery = Delivery(id=20, address="123 Main")
        order = Order(id=1, customer="Alice", items=[], delivery=delivery)
        order_uow.register_clean(order)

        new_item = OrderItem(id=None, product="Y", qty=2)
        order.items.append(new_item)

        ops = order_uow._build_operations()
        insert_ops = [op for op in ops if op[0].value == "insert"]
        assert len(insert_ops) == 1
        assert insert_ops[0][1] is OrderItem
        assert insert_ops[0][2] == [new_item]

    def test_remove_from_list_marks_deleted(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        item = OrderItem(id=10, product="Z", qty=1)
        order = Order(id=1, customer="Alice", items=[item], delivery=None)
        order_uow.register_clean(order)

        order.items.remove(item)

        ops = order_uow._build_operations()
        delete_ops = [op for op in ops if op[0].value == "delete"]
        assert len(delete_ops) == 1
        assert delete_ops[0][1] is OrderItem


class TestSingleOfReplacement:
    def test_replace_single_child(self, order_uow: UnitOfWork) -> None:
        old_delivery = Delivery(id=1, address="Old St")
        order = Order(id=1, customer="Alice", items=[], delivery=old_delivery)
        order_uow.register_clean(order)

        new_delivery = Delivery(id=None, address="New St")
        order.delivery = new_delivery

        ops = order_uow._build_operations()
        delete_ops = [op for op in ops if op[0].value == "delete"]
        insert_ops = [op for op in ops if op[0].value == "insert"]

        assert any(op[1] is Delivery for op in delete_ops)
        assert any(op[1] is Delivery for op in insert_ops)

    def test_self_assign_single_child_is_noop(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        delivery = Delivery(id=1, address="Main St")
        order = Order(id=1, customer="Alice", items=[], delivery=delivery)
        order_uow.register_clean(order)

        order.delivery = order.delivery

        ops = order_uow._build_operations()
        assert ops == []


class TestFlushOrder:
    def test_independent_types_preserve_registration_order(self) -> None:
        @dataclass
        class User:
            id: int | None
            name: str

        @dataclass
        class Subscription:
            id: int | None
            user_id: int | None

        class FakeUserMapper(GenericDataMapper[User]):
            def __init__(self, conn: object) -> None: ...
            async def save(self, entities: Iterable[User]) -> None: ...
            async def update(self, entities: Iterable[User]) -> None: ...
            async def delete(self, entities: Iterable[User]) -> None: ...

        class FakeSubMapper(GenericDataMapper[Subscription]):
            def __init__(self, conn: object) -> None: ...
            async def save(self, entities: Iterable[Subscription]) -> None: ...
            async def update(
                self,
                entities: Iterable[Subscription],
            ) -> None: ...
            async def delete(
                self,
                entities: Iterable[Subscription],
            ) -> None: ...

        reg = InstrumentationRegistry()
        reg.register(
            EntityConfig(
                entity_type=User,
                identity_key=("id",),
                mapper_type=FakeUserMapper,
                children={},
                depends_on=[],
            ),
        )
        reg.register(
            EntityConfig(
                entity_type=Subscription,
                identity_key=("id",),
                mapper_type=FakeSubMapper,
                children={},
                depends_on=[],
            ),
        )

        conn = AsyncMock()
        uow = UnitOfWork(conn, reg)

        user = User(id=None, name="Alice")
        sub = Subscription(id=None, user_id=None)

        uow.register_new(user)
        uow.register_new(sub)

        ops = uow._build_operations()
        ordered = sort_operations(reg, ops)

        insert_types = [op[1] for op in ordered if op[0].value == "insert"]
        assert insert_types == [User, Subscription]

    def test_reverse_registration_order_respected(self) -> None:
        @dataclass
        class User:
            id: int | None
            name: str

        @dataclass
        class Subscription:
            id: int | None
            user_id: int | None

        class FakeUserMapper(GenericDataMapper[User]):
            def __init__(self, conn: object) -> None: ...
            async def save(self, entities: Iterable[User]) -> None: ...
            async def update(self, entities: Iterable[User]) -> None: ...
            async def delete(self, entities: Iterable[User]) -> None: ...

        class FakeSubMapper(GenericDataMapper[Subscription]):
            def __init__(self, conn: object) -> None: ...
            async def save(self, entities: Iterable[Subscription]) -> None: ...
            async def update(
                self,
                entities: Iterable[Subscription],
            ) -> None: ...
            async def delete(
                self,
                entities: Iterable[Subscription],
            ) -> None: ...

        reg = InstrumentationRegistry()
        reg.register(
            EntityConfig(
                entity_type=User,
                identity_key=("id",),
                mapper_type=FakeUserMapper,
                children={},
                depends_on=[],
            ),
        )
        reg.register(
            EntityConfig(
                entity_type=Subscription,
                identity_key=("id",),
                mapper_type=FakeSubMapper,
                children={},
                depends_on=[],
            ),
        )

        conn = AsyncMock()
        uow = UnitOfWork(conn, reg)

        user = User(id=None, name="Alice")
        sub = Subscription(id=None, user_id=None)

        uow.register_new(sub)
        uow.register_new(user)

        ops = uow._build_operations()
        ordered = sort_operations(reg, ops)

        insert_types = [op[1] for op in ordered if op[0].value == "insert"]
        assert insert_types == [Subscription, User]


class TestCommit:
    @pytest.mark.asyncio
    async def test_commit_calls_mappers(self, order_uow: UnitOfWork) -> None:
        order = Order(id=1, customer="Alice", items=[], delivery=None)
        order_uow.register_clean(order)
        order.customer = "Bob"

        await order_uow.commit()

        mapper = order_uow._mappers[Order]
        assert isinstance(mapper, FakeOrderMapper)
        assert order in mapper.updated

    @pytest.mark.asyncio
    async def test_commit_cleans_state(self, order_uow: UnitOfWork) -> None:
        order = Order(id=1, customer="Alice", items=[], delivery=None)
        order_uow.register_clean(order)
        order.customer = "Bob"

        await order_uow.commit()

        ops = order_uow._build_operations()
        assert ops == []

    @pytest.mark.asyncio
    async def test_full_cycle(self, order_uow: UnitOfWork) -> None:
        item = OrderItem(id=10, product="Widget", qty=5)
        delivery = Delivery(id=20, address="123 Main")
        order = Order(id=1, customer="Alice", items=[item], delivery=delivery)
        order_uow.register_clean(order)

        order.customer = "Bob"
        new_item = OrderItem(id=None, product="Gadget", qty=1)
        order.items.append(new_item)
        item.qty = 10
        new_delivery = Delivery(id=None, address="456 Oak")
        order.delivery = new_delivery

        await order_uow.commit()

        order_mapper = order_uow._mappers[Order]
        item_mapper = order_uow._mappers[OrderItem]
        delivery_mapper = order_uow._mappers[Delivery]

        assert isinstance(order_mapper, FakeOrderMapper)
        assert isinstance(item_mapper, FakeItemMapper)
        assert isinstance(delivery_mapper, FakeDeliveryMapper)

        assert order in order_mapper.updated
        assert item in item_mapper.updated
        assert new_item in item_mapper.saved
        assert delivery in delivery_mapper.deleted
        assert new_delivery in delivery_mapper.saved


class FailingAsyncOrderMapper(FakeOrderMapper):
    async def update(self, entities: Iterable[Order]) -> None:
        raise RuntimeError("mapper failed")


class TestRollbackAndCleanup:
    @pytest.mark.asyncio
    async def test_commit_connection_error_rolls_back_and_detaches(
        self,
        order_uow: UnitOfWork,
        fake_connection: AsyncMock,
    ) -> None:
        item = OrderItem(id=10, product="Widget", qty=1)
        order = Order(id=1, customer="Alice", items=[item], delivery=None)
        deleted_item = OrderItem(id=11, product="Old", qty=1)
        deleted_order = Order(
            id=2,
            customer="Bob",
            items=[deleted_item],
            delivery=None,
        )
        order_uow.register_clean(order)
        order_uow.register_clean(deleted_order)
        order.customer = "Alicia"
        order_uow.register_deleted(deleted_order)
        fake_connection.commit.side_effect = RuntimeError("commit failed")

        with pytest.raises(RuntimeError, match="commit failed"):
            await order_uow.commit()

        fake_connection.rollback.assert_awaited_once_with()
        assert order_uow._entries == {}
        assert order_uow._mappers == {}
        assert order_uow.get(Order, 1) is MISSING
        assert order_uow.get(Order, 2) is MISSING
        assert not hasattr(order, _TRACKER_ATTR)
        assert not hasattr(deleted_order, _TRACKER_ATTR)
        assert type(order.items) is list
        assert type(deleted_order.items) is list

    @pytest.mark.asyncio
    async def test_commit_mapper_error_rolls_back_and_detaches(
        self,
        fake_connection: AsyncMock,
    ) -> None:
        registry = InstrumentationRegistry()
        registry.register(
            EntityConfig(
                entity_type=Order,
                identity_key=("id",),
                mapper_type=FailingAsyncOrderMapper,
                children={"items": ListOf(OrderItem)},
                depends_on=[],
            ),
        )
        registry.register(
            EntityConfig(
                entity_type=OrderItem,
                identity_key=("id",),
                mapper_type=FakeItemMapper,
                children={},
                depends_on=[Order],
            ),
        )
        uow = UnitOfWork(fake_connection, registry)
        order = Order(id=1, customer="Alice", items=[], delivery=None)
        uow.register_clean(order)
        order.customer = "Bob"

        with pytest.raises(RuntimeError, match="mapper failed"):
            await uow.commit()

        fake_connection.rollback.assert_awaited_once_with()
        fake_connection.commit.assert_not_awaited()
        assert uow._entries == {}
        assert uow._mappers == {}
        assert uow.get(Order, 1) is MISSING
        assert not hasattr(order, _TRACKER_ATTR)
        assert type(order.items) is list

    @pytest.mark.asyncio
    async def test_commit_preserves_original_error_when_rollback_fails(
        self,
        order_uow: UnitOfWork,
        fake_connection: AsyncMock,
    ) -> None:
        order = Order(id=1, customer="Alice", items=[], delivery=None)
        order_uow.register_clean(order)
        order.customer = "Bob"
        fake_connection.commit.side_effect = RuntimeError("commit failed")
        fake_connection.rollback.side_effect = ConnectionError(
            "connection lost",
        )

        with pytest.raises(RuntimeError, match="commit failed") as exc_info:
            await order_uow.commit()

        assert any(
            "connection lost" in note
            for note in getattr(exc_info.value, "__notes__", ())
        )
        assert order_uow._entries == {}
        assert order_uow._mappers == {}
        assert order_uow.get(Order, 1) is MISSING
        assert not hasattr(order, _TRACKER_ATTR)
        assert type(order.items) is list

    @pytest.mark.asyncio
    async def test_flush_preserves_original_error_when_rollback_fails(
        self,
        fake_connection: AsyncMock,
    ) -> None:
        registry = InstrumentationRegistry()
        registry.register(
            EntityConfig(
                entity_type=Order,
                identity_key=("id",),
                mapper_type=FailingAsyncOrderMapper,
                children={},
                depends_on=[],
            ),
        )
        uow = UnitOfWork(fake_connection, registry)
        order = Order(id=1, customer="Alice", items=[], delivery=None)
        uow.register_clean(order)
        order.customer = "Bob"
        fake_connection.rollback.side_effect = ConnectionError(
            "connection lost",
        )

        with pytest.raises(RuntimeError, match="mapper failed") as exc_info:
            await uow.flush()

        assert any(
            "connection lost" in note
            for note in getattr(exc_info.value, "__notes__", ())
        )
        assert uow._entries == {}
        assert uow._mappers == {}
        assert not hasattr(order, _TRACKER_ATTR)

    @pytest.mark.asyncio
    async def test_commit_cancelled_rolls_back_and_detaches(
        self,
        order_uow: UnitOfWork,
        fake_connection: AsyncMock,
    ) -> None:
        started = asyncio.Event()
        block = asyncio.Event()

        async def slow_commit() -> None:
            started.set()
            await block.wait()

        fake_connection.commit.side_effect = slow_commit
        order = Order(id=1, customer="Alice", items=[], delivery=None)
        order_uow.register_clean(order)
        order.customer = "Bob"

        task = asyncio.create_task(order_uow.commit())
        await started.wait()
        task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await task

        fake_connection.rollback.assert_awaited_once_with()
        assert order_uow._entries == {}
        assert order_uow._mappers == {}
        assert order_uow.get(Order, 1) is MISSING
        assert not hasattr(order, _TRACKER_ATTR)
        assert type(order.items) is list

    @pytest.mark.asyncio
    async def test_rollback_detaches_when_connection_rollback_fails(
        self,
        order_uow: UnitOfWork,
        fake_connection: AsyncMock,
    ) -> None:
        order = Order(id=1, customer="Alice", items=[], delivery=None)
        order_uow.register_clean(order)
        fake_connection.rollback.side_effect = ConnectionError(
            "connection lost",
        )

        with pytest.raises(ConnectionError, match="connection lost"):
            await order_uow.rollback()

        assert order_uow._entries == {}
        assert order_uow._mappers == {}
        assert order_uow.get(Order, 1) is MISSING
        assert not hasattr(order, _TRACKER_ATTR)
        assert type(order.items) is list

    @pytest.mark.asyncio
    async def test_flush_unwraps_collections_on_deleted_entity(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        item = OrderItem(id=10, product="Widget", qty=1)
        order = Order(id=1, customer="Alice", items=[item], delivery=None)
        order_uow.register_clean(order)
        order_uow.register_deleted(order)

        await order_uow.flush()

        assert type(order.items) is list
        assert not hasattr(order, _TRACKER_ATTR)
        assert order_uow.get(Order, 1) is MISSING

    @pytest.mark.asyncio
    async def test_commit_cleans_state_only_after_connection_commit(
        self,
        order_uow: UnitOfWork,
        fake_connection: AsyncMock,
    ) -> None:
        updated_order = Order(id=1, customer="Alice", items=[], delivery=None)
        deleted_order = Order(id=2, customer="Bob", items=[], delivery=None)
        new_order = Order(id=3, customer="Carol", items=[], delivery=None)
        order_uow.register_clean(updated_order)
        order_uow.register_clean(deleted_order)
        updated_order.customer = "Alicia"
        order_uow.register_deleted(deleted_order)
        order_uow.register_new(new_order)

        observed_during_commit: dict[str, object] = {}

        async def inspect_during_commit() -> None:
            updated_entry = order_uow._entries[id(updated_order)]
            new_entry = order_uow._entries[id(new_order)]
            deleted_entry = order_uow._entries.get(id(deleted_order))
            observed_during_commit["updated_dirty"] = (
                updated_entry.tracker is not None
                and updated_entry.tracker.is_dirty
            )
            observed_during_commit["new_state"] = new_entry.state
            observed_during_commit["new_has_tracker"] = hasattr(
                new_order,
                _TRACKER_ATTR,
            )
            observed_during_commit["new_in_map"] = (
                order_uow.get(Order, 3) is not MISSING
            )
            observed_during_commit["deleted_state"] = (
                None if deleted_entry is None else deleted_entry.state
            )

        fake_connection.commit.side_effect = inspect_during_commit

        await order_uow.commit()

        assert observed_during_commit == {
            "updated_dirty": True,
            "new_state": _EntityState.NEW,
            "new_has_tracker": False,
            "new_in_map": False,
            "deleted_state": _EntityState.DELETED,
        }
        updated_entry = order_uow._entries[id(updated_order)]
        assert updated_entry.tracker is not None
        assert not updated_entry.tracker.is_dirty
        assert order_uow._entries[id(new_order)].state is _EntityState.CLEAN
        assert hasattr(new_order, _TRACKER_ATTR)
        assert order_uow.get(Order, 3) is new_order
        assert id(deleted_order) not in order_uow._entries
        assert order_uow.get(Order, 2) is MISSING

    @pytest.mark.asyncio
    async def test_commit_allows_delete_and_reinsert_with_same_identity(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        old_order = Order(id=1, customer="Old", items=[], delivery=None)
        replacement = Order(id=1, customer="New", items=[], delivery=None)
        order_uow.register_clean(old_order)
        order_uow.register_deleted(old_order)
        order_uow.register_new(replacement)

        await order_uow.commit()

        assert order_uow.get(Order, 1) is replacement
        assert id(old_order) not in order_uow._entries
        assert not hasattr(old_order, _TRACKER_ATTR)
        assert hasattr(replacement, _TRACKER_ATTR)
