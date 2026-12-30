from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import assert_type
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from conftest import Delivery, Order, OrderItem

from uow import (
    MISSING,
    CollectionOfEmbedded,
    DirtyEntityError,
    EmbeddedOf,
    EntityConfig,
    GenericDataMapper,
    InstrumentationRegistry,
    ListOf,
    MissingType,
    SetOf,
    SingleOf,
    UnitOfWork,
    UnregisteredEntityError,
)
from uow.sync import (
    GenericDataMapper as SyncGenericDataMapper,
    UnitOfWork as SyncUnitOfWork,
)


@dataclass(frozen=True)
class ColorId:
    value: UUID


class Color:
    def __init__(
        self,
        color_id: ColorId,
        slug: str,
        tags: list[str] | None = None,
    ) -> None:
        self._id = color_id
        self._slug = slug
        self._tags = [] if tags is None else tags
        self._events: list[str] = []

    @property
    def slug(self) -> str:
        return self._slug

    def rename(self, slug: str) -> None:
        self._slug = slug


class FakeColorMapper(GenericDataMapper[Color]):
    def __init__(self, connection: object) -> None:
        self.saved: list[Color] = []
        self.updated: list[Color] = []
        self.deleted: list[Color] = []

    async def save(self, entities: Iterable[Color]) -> None:
        self.saved.extend(entities)

    async def update(self, entities: Iterable[Color]) -> None:
        self.updated.extend(entities)

    async def delete(self, entities: Iterable[Color]) -> None:
        self.deleted.extend(entities)


@dataclass
class CompositeItem:
    tenant_id: int | None
    item_id: int | None
    label: str


class FakeCompositeMapper(GenericDataMapper[CompositeItem]):
    def __init__(self, connection: object) -> None:
        self.saved: list[CompositeItem] = []
        self.updated: list[CompositeItem] = []
        self.deleted: list[CompositeItem] = []

    async def save(self, entities: Iterable[CompositeItem]) -> None:
        self.saved.extend(entities)

    async def update(self, entities: Iterable[CompositeItem]) -> None:
        self.updated.extend(entities)

    async def delete(self, entities: Iterable[CompositeItem]) -> None:
        self.deleted.extend(entities)


@dataclass(frozen=True)
class Address:
    city: str


@dataclass
class Customer:
    id: int | None
    name: str
    address: Address
    previous: list[Address] = field(default_factory=list)


class FakeCustomerMapper(GenericDataMapper[Customer]):
    def __init__(self, connection: object) -> None:
        self.saved: list[Customer] = []
        self.updated: list[Customer] = []
        self.deleted: list[Customer] = []

    async def save(self, entities: Iterable[Customer]) -> None:
        self.saved.extend(entities)

    async def update(self, entities: Iterable[Customer]) -> None:
        self.updated.extend(entities)

    async def delete(self, entities: Iterable[Customer]) -> None:
        self.deleted.extend(entities)


@dataclass
class Tag:
    id: int | None
    label: str

    def __hash__(self) -> int:
        return hash(self.id)


@dataclass
class Article:
    id: int | None
    title: str
    tags: set[Tag] = field(default_factory=set)


class FakeTagMapper(GenericDataMapper[Tag]):
    def __init__(self, connection: object) -> None:
        self.saved: list[Tag] = []
        self.updated: list[Tag] = []
        self.deleted: list[Tag] = []

    async def save(self, entities: Iterable[Tag]) -> None:
        self.saved.extend(entities)

    async def update(self, entities: Iterable[Tag]) -> None:
        self.updated.extend(entities)

    async def delete(self, entities: Iterable[Tag]) -> None:
        self.deleted.extend(entities)


class FakeArticleMapper(GenericDataMapper[Article]):
    def __init__(self, connection: object) -> None:
        self.saved: list[Article] = []
        self.updated: list[Article] = []
        self.deleted: list[Article] = []

    async def save(self, entities: Iterable[Article]) -> None:
        self.saved.extend(entities)

    async def update(self, entities: Iterable[Article]) -> None:
        self.updated.extend(entities)

    async def delete(self, entities: Iterable[Article]) -> None:
        self.deleted.extend(entities)


@dataclass
class InvoiceDetail:
    invoice_id: int | None
    note: str


@dataclass
class Invoice:
    id: int | None
    title: str
    detail: InvoiceDetail | None = None


class FakeInvoiceMapper(GenericDataMapper[Invoice]):
    def __init__(self, connection: object) -> None: ...
    async def save(self, entities: Iterable[Invoice]) -> None: ...
    async def update(self, entities: Iterable[Invoice]) -> None: ...
    async def delete(self, entities: Iterable[Invoice]) -> None: ...


class FakeInvoiceDetailMapper(GenericDataMapper[InvoiceDetail]):
    def __init__(self, connection: object) -> None: ...
    async def save(self, entities: Iterable[InvoiceDetail]) -> None: ...
    async def update(self, entities: Iterable[InvoiceDetail]) -> None: ...
    async def delete(self, entities: Iterable[InvoiceDetail]) -> None: ...


@dataclass
class Leaf:
    id: int | None
    value: str


@dataclass
class Branch:
    id: int | None
    leaves: list[Leaf] = field(default_factory=list)


@dataclass
class Tree:
    id: int | None
    branch: Branch | None = None


class FakeLeafMapper(GenericDataMapper[Leaf]):
    def __init__(self, connection: object) -> None: ...
    async def save(self, entities: Iterable[Leaf]) -> None: ...
    async def update(self, entities: Iterable[Leaf]) -> None: ...
    async def delete(self, entities: Iterable[Leaf]) -> None: ...


class FakeBranchMapper(GenericDataMapper[Branch]):
    def __init__(self, connection: object) -> None: ...
    async def save(self, entities: Iterable[Branch]) -> None: ...
    async def update(self, entities: Iterable[Branch]) -> None: ...
    async def delete(self, entities: Iterable[Branch]) -> None: ...


class FakeTreeMapper(GenericDataMapper[Tree]):
    def __init__(self, connection: object) -> None: ...
    async def save(self, entities: Iterable[Tree]) -> None: ...
    async def update(self, entities: Iterable[Tree]) -> None: ...
    async def delete(self, entities: Iterable[Tree]) -> None: ...


class SyncColorMapper(SyncGenericDataMapper[Color]):
    def __init__(self, connection: object) -> None:
        self.saved: list[Color] = []
        self.updated: list[Color] = []
        self.deleted: list[Color] = []

    def save(self, entities: Iterable[Color]) -> None:
        self.saved.extend(entities)

    def update(self, entities: Iterable[Color]) -> None:
        self.updated.extend(entities)

    def delete(self, entities: Iterable[Color]) -> None:
        self.deleted.extend(entities)


@pytest.fixture
def color_uow() -> UnitOfWork:
    reg = InstrumentationRegistry()
    reg.register(
        EntityConfig(
            entity_type=Color,
            identity_key=("_id",),
            mapper_type=FakeColorMapper,
            exclude_from_tracking=frozenset({"_events"}),
        ),
    )
    return UnitOfWork(AsyncMock(), reg)


@pytest.fixture
def composite_uow() -> UnitOfWork:
    reg = InstrumentationRegistry()
    reg.register(
        EntityConfig(
            entity_type=CompositeItem,
            identity_key=("tenant_id", "item_id"),
            mapper_type=FakeCompositeMapper,
        ),
    )
    return UnitOfWork(AsyncMock(), reg)


@pytest.fixture
def customer_uow() -> UnitOfWork:
    reg = InstrumentationRegistry()
    reg.register(
        EntityConfig(
            entity_type=Customer,
            identity_key=("id",),
            mapper_type=FakeCustomerMapper,
            children={
                "address": EmbeddedOf(Address),
                "previous": CollectionOfEmbedded(Address),
            },
        ),
    )
    return UnitOfWork(AsyncMock(), reg)


@pytest.fixture
def article_uow() -> UnitOfWork:
    reg = InstrumentationRegistry()
    reg.register(
        EntityConfig(
            entity_type=Article,
            identity_key=("id",),
            mapper_type=FakeArticleMapper,
            children={"tags": SetOf(Tag)},
        ),
    )
    reg.register(
        EntityConfig(
            entity_type=Tag,
            identity_key=("id",),
            mapper_type=FakeTagMapper,
            depends_on=[Article],
        ),
    )
    return UnitOfWork(AsyncMock(), reg)


@pytest.fixture
def invoice_uow() -> UnitOfWork:
    reg = InstrumentationRegistry()
    reg.register(
        EntityConfig(
            entity_type=Invoice,
            identity_key=("id",),
            mapper_type=FakeInvoiceMapper,
            children={
                "detail": SingleOf(InvoiceDetail, parent_key="invoice_id"),
            },
        ),
    )
    reg.register(
        EntityConfig(
            entity_type=InvoiceDetail,
            identity_key=("invoice_id",),
            mapper_type=FakeInvoiceDetailMapper,
            depends_on=[Invoice],
        ),
    )
    return UnitOfWork(AsyncMock(), reg)


@pytest.fixture
def tree_uow() -> UnitOfWork:
    reg = InstrumentationRegistry()
    reg.register(
        EntityConfig(
            entity_type=Tree,
            identity_key=("id",),
            mapper_type=FakeTreeMapper,
            children={"branch": SingleOf(Branch)},
        ),
    )
    reg.register(
        EntityConfig(
            entity_type=Branch,
            identity_key=("id",),
            mapper_type=FakeBranchMapper,
            children={"leaves": ListOf(Leaf)},
            depends_on=[Tree],
        ),
    )
    reg.register(
        EntityConfig(
            entity_type=Leaf,
            identity_key=("id",),
            mapper_type=FakeLeafMapper,
            depends_on=[Branch],
        ),
    )
    return UnitOfWork(AsyncMock(), reg)


@pytest.fixture
def sync_color_uow() -> SyncUnitOfWork:
    reg = InstrumentationRegistry()
    reg.register(
        EntityConfig(
            entity_type=Color,
            identity_key=("_id",),
            mapper_type=SyncColorMapper,
            exclude_from_tracking=frozenset({"_events"}),
        ),
    )
    return SyncUnitOfWork(Mock(), reg)


class TestGetAndMissing:
    def test_missing_sentinel_is_falsy_and_narrows_strictly(
        self,
        color_uow: UnitOfWork,
    ) -> None:
        assert bool(MISSING) is False
        assert not hasattr(color_uow, "is_deleted")

        cid = ColorId(uuid4())
        result = color_uow.get(Color, cid)
        if result is MISSING:
            assert_type(result, MissingType)
        else:
            assert_type(result, Color | None)
        assert result is MISSING

    def test_get_returns_registered_entity_for_scalar_and_tuple_key(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        order = Order(id=1, customer="Alice")
        order_uow.register_clean(order)

        assert order_uow.get(Order, 1) is order
        assert order_uow.get(Order, (1,)) is order

    def test_get_with_value_object_id(self, color_uow: UnitOfWork) -> None:
        raw_uuid = uuid4()
        color = Color(color_id=ColorId(raw_uuid), slug="red")
        color_uow.register_clean(color)

        assert color_uow.get(Color, ColorId(raw_uuid)) is color
        assert color_uow.get(Color, ColorId(uuid4())) is MISSING

    def test_get_with_composite_key(
        self,
        composite_uow: UnitOfWork,
    ) -> None:
        item = CompositeItem(tenant_id=10, item_id=20, label="A")
        partial = CompositeItem(tenant_id=10, item_id=None, label="B")
        composite_uow.register_clean(item)
        composite_uow.register_clean(partial)

        assert composite_uow.get(CompositeItem, (10, 20)) is item
        assert composite_uow.get(CompositeItem, (10, None)) is partial
        assert composite_uow.get(CompositeItem, (10, 21)) is MISSING
        assert composite_uow.get(CompositeItem, (None, None)) is MISSING

    def test_get_with_invalid_composite_key_raises(
        self,
        composite_uow: UnitOfWork,
    ) -> None:
        with pytest.raises(ValueError, match="composite key of length 2"):
            composite_uow.get(CompositeItem, 10)

        with pytest.raises(ValueError, match="composite key of length 2"):
            composite_uow.get(CompositeItem, (10,))

        with pytest.raises(ValueError, match="composite key of length 2"):
            composite_uow.get(CompositeItem, None)

    def test_get_unregistered_type_raises(
        self,
        color_uow: UnitOfWork,
    ) -> None:
        with pytest.raises(UnregisteredEntityError):
            color_uow.get(Order, 1)

    def test_get_returns_missing_for_empty_key(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        assert order_uow.get(Order, None) is MISSING

    def test_deleted_entity_returns_none_until_flush_or_rollback(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        order = Order(id=1, customer="Alice")
        order_uow.register_clean(order)
        order_uow.register_deleted(order)

        assert order_uow.get(Order, 1) is None

    @pytest.mark.asyncio
    async def test_get_finds_new_entity_after_flush_and_missing_after_delete(
        self,
        color_uow: UnitOfWork,
    ) -> None:
        cid = ColorId(uuid4())
        color = Color(color_id=cid, slug="red")
        color_uow.register_new(color)

        assert color_uow.get(Color, cid) is MISSING

        await color_uow.flush()
        assert color_uow.get(Color, cid) is color

        color_uow.register_deleted(color)
        assert color_uow.get(Color, cid) is None

        await color_uow.flush()
        assert color_uow.get(Color, cid) is MISSING

    @pytest.mark.asyncio
    async def test_get_returns_missing_after_rollback(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        order = Order(id=1, customer="Alice")
        order_uow.register_clean(order)
        order_uow.register_deleted(order)

        await order_uow.rollback()

        assert order_uow.get(Order, 1) is MISSING


class TestGetMany:
    def test_partitions_clean_deleted_missing_and_preserves_order(
        self,
        color_uow: UnitOfWork,
    ) -> None:
        id1, id2 = ColorId(uuid4()), ColorId(uuid4())
        id3, id4, id5 = ColorId(uuid4()), ColorId(uuid4()), ColorId(uuid4())
        c1 = Color(color_id=id1, slug="red")
        c2 = Color(color_id=id2, slug="green")
        c3 = Color(color_id=id3, slug="blue")
        color_uow.register_clean(c1)
        color_uow.register_clean(c2)
        color_uow.register_clean(c3)
        color_uow.register_deleted(c2)

        keys = (k for k in [id1, id2, id4, id3, id5, id1, id4])
        found, missing = color_uow.get_many(Color, keys)

        assert list(found.keys()) == [id1, id3]
        assert found[id1] is c1
        assert found[id3] is c3
        assert missing == [id4, id5]

    def test_deduplicates_scalar_and_tuple_aliases_and_skips_none(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        order = Order(id=1, customer="Alice")
        order_uow.register_clean(order)

        found, missing = order_uow.get_many(
            Order,
            [1, (1,), 2, (2,), None],
        )

        assert list(found.keys()) == [1]
        assert found[1] is order
        assert missing == [2]

    def test_composite_keys_partition_and_validate(
        self,
        composite_uow: UnitOfWork,
    ) -> None:
        item = CompositeItem(tenant_id=1, item_id=2, label="A")
        composite_uow.register_clean(item)

        found, missing = composite_uow.get_many(
            CompositeItem,
            [(1, 2), (None, None), (1, None), (1, 2)],
        )

        assert found == {(1, 2): item}
        assert missing == [(1, None)]

        with pytest.raises(ValueError, match="composite key of length 2"):
            composite_uow.get_many(CompositeItem, [None])

    def test_unregistered_type_raises_even_on_empty_keys(
        self,
        color_uow: UnitOfWork,
    ) -> None:
        with pytest.raises(UnregisteredEntityError):
            color_uow.get_many(Order, [])


class TestRegisterCleanDeduplication:
    def test_register_clean_new_to_idm_tracks_changes(
        self,
        color_uow: UnitOfWork,
    ) -> None:
        cid = ColorId(uuid4())
        color = Color(color_id=cid, slug="red")

        registered = color_uow.register_clean(color)

        assert registered is color
        assert color_uow.get(Color, cid) is color
        color.rename("crimson")
        ops = color_uow._build_operations()
        assert len(ops) == 1
        assert ops[0][0].value == "update"
        assert ops[0][2] == [color]

    def test_duplicate_returns_existing_without_overwriting_dirty(
        self,
        color_uow: UnitOfWork,
    ) -> None:
        cid = ColorId(uuid4())
        first = Color(color_id=cid, slug="red")
        color_uow.register_clean(first)
        first.rename("crimson")

        second = Color(color_id=cid, slug="red")
        result = color_uow.register_clean(second)

        assert result is first
        assert first.slug == "crimson"
        assert len(color_uow._entries) == 1

    def test_same_instance_is_idempotent(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        order = Order(id=1, customer="Alice")
        order_uow.register_clean(order)

        assert order_uow.register_clean(order) is order

    def test_empty_identity_registers_clean(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        order = Order(id=None, customer="Alice")

        registered = order_uow.register_clean(order)

        assert registered is order
        assert id(order) in order_uow._entries

    def test_returns_none_for_deleted_entity(
        self,
        color_uow: UnitOfWork,
    ) -> None:
        cid = ColorId(uuid4())
        first = Color(color_id=cid, slug="red")
        color_uow.register_clean(first)
        color_uow.register_deleted(first)

        second = Color(color_id=cid, slug="red")
        assert color_uow.register_clean(second) is None
        assert color_uow.register_clean(first) is None
        assert color_uow.register_clean(second, refresh=True) is None
        assert color_uow.get(Color, cid) is None

    def test_deduplicates_single_and_list_children_already_in_idm(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        existing_delivery = Delivery(id=20, address="Old St")
        existing_item = OrderItem(id=10, product="Widget", qty=1)
        order_uow.register_clean(existing_delivery)
        order_uow.register_clean(existing_item)
        existing_delivery.address = "Edited St"
        existing_item.qty = 9

        order = Order(
            id=1,
            customer="Alice",
            delivery=Delivery(id=20, address="Old St"),
            items=[
                OrderItem(id=10, product="Widget", qty=1),
                OrderItem(id=11, product="Gadget", qty=2),
            ],
        )

        registered = order_uow.register_clean(order)

        assert registered is order
        assert order.delivery is existing_delivery
        assert existing_delivery.address == "Edited St"
        assert list(order.items)[0] is existing_item
        assert existing_item.qty == 9
        assert order.items[1].id == 11

    def test_register_clean_many_deduplicates_and_filters_deleted(
        self,
        color_uow: UnitOfWork,
    ) -> None:
        id1, id2, id3 = ColorId(uuid4()), ColorId(uuid4()), ColorId(uuid4())
        existing = Color(color_id=id1, slug="red")
        deleted = Color(color_id=id2, slug="green")
        color_uow.register_clean(existing)
        color_uow.register_clean(deleted)
        color_uow.register_deleted(deleted)

        fresh1 = Color(color_id=id1, slug="red-db")
        fresh2 = Color(color_id=id2, slug="green-db")
        fresh3 = Color(color_id=id3, slug="blue-db")

        result = color_uow.register_clean_many([fresh1, fresh2, fresh3])

        assert len(result) == 2
        assert result[0] is existing
        assert result[1] is fresh3
        assert color_uow.get(Color, id3) is fresh3


class TestRegisterCleanRefresh:
    def test_refresh_updates_plain_class_in_place_and_keeps_clean(
        self,
        color_uow: UnitOfWork,
    ) -> None:
        cid = ColorId(uuid4())
        first = Color(color_id=cid, slug="red", tags=["warm"])
        color_uow.register_clean(first)
        first._events.append("domain_event")

        fresh = Color(color_id=cid, slug="crimson", tags=["warm", "dark"])
        refreshed = color_uow.register_clean(fresh, refresh=True)

        assert refreshed is first
        assert first.slug == "crimson"
        assert first._tags == ["warm", "dark"]
        assert first._events == ["domain_event"]
        assert color_uow._build_operations() == []

        first._tags.append("featured")
        ops = color_uow._build_operations()
        assert len(ops) == 1
        assert ops[0][0].value == "update"
        assert ops[0][2] == [first]

    def test_refresh_updates_embedded_and_collection_of_embedded(
        self,
        customer_uow: UnitOfWork,
    ) -> None:
        customer = Customer(
            id=1,
            name="Alice",
            address=Address("NYC"),
            previous=[Address("Boston")],
        )
        customer_uow.register_clean(customer)

        fresh = Customer(
            id=1,
            name="Alicia",
            address=Address("LA"),
            previous=[Address("Boston"), Address("Chicago")],
        )
        refreshed = customer_uow.register_clean(fresh, refresh=True)

        assert refreshed is customer
        assert customer.name == "Alicia"
        assert customer.address == Address("LA")
        assert customer.previous == [Address("Boston"), Address("Chicago")]
        assert customer_uow._build_operations() == []

        customer.previous.append(Address("Miami"))
        assert len(customer_uow._build_operations()) == 1

    def test_refresh_updates_single_child_in_place_and_detaches_replaced(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        delivery = Delivery(id=20, address="Old St")
        order = Order(id=1, customer="Alice", delivery=delivery)
        order_uow.register_clean(order)

        fresh_same = Order(
            id=1,
            customer="Alice2",
            delivery=Delivery(id=20, address="New St"),
        )
        refreshed = order_uow.register_clean(fresh_same, refresh=True)

        assert refreshed is order
        assert order.customer == "Alice2"
        assert order.delivery is delivery
        assert delivery.address == "New St"
        assert order_uow._build_operations() == []

        fresh_replaced = Order(
            id=1,
            customer="Alice3",
            delivery=Delivery(id=21, address="Other St"),
        )
        order_uow.register_clean(fresh_replaced, refresh=True)

        assert order.delivery is not None
        assert order.delivery.id == 21
        assert order_uow.get(Delivery, 20) is MISSING
        assert order_uow.get(Delivery, 21) is order.delivery
        assert id(delivery) not in order_uow._entries

    def test_refresh_single_child_cleared_detaches_old_child(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        delivery = Delivery(id=20, address="Old St")
        order = Order(id=1, customer="Alice", delivery=delivery)
        order_uow.register_clean(order)

        order_uow.register_clean(
            Order(id=1, customer="Alice", delivery=None),
            refresh=True,
        )

        assert order.delivery is None
        assert order_uow.get(Delivery, 20) is MISSING
        assert order_uow._build_operations() == []

    def test_refresh_list_children_updates_existing_and_detaches_removed(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        item1 = OrderItem(id=10, product="Widget", qty=1)
        item2 = OrderItem(id=11, product="Gadget", qty=2)
        order = Order(id=1, customer="Alice", items=[item1, item2])
        order_uow.register_clean(order)
        _ = list(order.items)

        fresh_order = Order(
            id=1,
            customer="Alice",
            items=[
                OrderItem(id=10, product="Widget", qty=5),
                OrderItem(id=12, product="Sprocket", qty=3),
            ],
        )
        refreshed = order_uow.register_clean(fresh_order, refresh=True)

        assert refreshed is order
        assert len(order.items) == 2
        assert order.items[0] is item1
        assert item1.qty == 5
        assert order.items[1].id == 12
        assert order_uow.get(OrderItem, 11) is MISSING
        assert id(item2) not in order_uow._entries
        assert order_uow._build_operations() == []

    def test_refresh_unmaterialized_list_children_succeeds(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        item1 = OrderItem(id=10, product="Widget", qty=1)
        order = Order(id=1, customer="Alice", items=[item1])
        order_uow.register_clean(order)

        fresh_order = Order(
            id=1,
            customer="Bob",
            items=[OrderItem(id=10, product="Widget", qty=9)],
        )
        refreshed = order_uow.register_clean(fresh_order, refresh=True)

        assert refreshed is order
        assert order.customer == "Bob"
        assert order.items[0].qty == 9
        assert order_uow._build_operations() == []

    def test_refresh_set_children_updates_existing_and_detaches_removed(
        self,
        article_uow: UnitOfWork,
    ) -> None:
        tag1 = Tag(id=1, label="python")
        tag2 = Tag(id=2, label="old")
        article = Article(id=1, title="V1", tags={tag1, tag2})
        article_uow.register_clean(article)
        _ = list(article.tags)

        fresh = Article(
            id=1,
            title="V2",
            tags={Tag(id=1, label="py314"), Tag(id=3, label="uow")},
        )
        refreshed = article_uow.register_clean(fresh, refresh=True)

        assert refreshed is article
        assert article.title == "V2"
        assert tag1 in article.tags
        assert tag1.label == "py314"
        assert article_uow.get(Tag, 2) is MISSING
        assert article_uow._build_operations() == []

    def test_detached_child_collection_is_unwrapped_from_uow(
        self,
        tree_uow: UnitOfWork,
    ) -> None:
        leaf = Leaf(id=100, value="green")
        branch = Branch(id=10, leaves=[leaf])
        tree = Tree(id=1, branch=branch)
        tree_uow.register_clean(tree)

        tree_uow.register_clean(Tree(id=1, branch=None), refresh=True)

        assert id(branch) not in tree_uow._entries
        extra_leaf = Leaf(id=101, value="detached")
        branch.leaves.append(extra_leaf)
        assert id(extra_leaf) not in tree_uow._entries
        assert tree_uow.get(Leaf, 100) is MISSING
        assert tree_uow._build_operations() == []

    def test_refresh_raises_on_dirty_root_and_same_instance(
        self,
        color_uow: UnitOfWork,
    ) -> None:
        cid = ColorId(uuid4())
        color = Color(color_id=cid, slug="red")
        color_uow.register_clean(color)
        color.rename("local-edit")

        with pytest.raises(DirtyEntityError):
            color_uow.register_clean(
                Color(color_id=cid, slug="from-db"),
                refresh=True,
            )

        with pytest.raises(DirtyEntityError):
            color_uow.register_clean(color, refresh=True)

        assert color.slug == "local-edit"

    def test_refresh_raises_on_mutated_primitive_collection(
        self,
        color_uow: UnitOfWork,
    ) -> None:
        cid = ColorId(uuid4())
        color = Color(color_id=cid, slug="red", tags=["a"])
        color_uow.register_clean(color)
        color._tags.append("b")

        with pytest.raises(DirtyEntityError):
            color_uow.register_clean(
                Color(color_id=cid, slug="red", tags=["db"]),
                refresh=True,
            )

        assert color._tags == ["a", "b"]

    def test_refresh_raises_on_dirty_single_child_without_mutating_parent(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        delivery = Delivery(id=20, address="Old St")
        order = Order(id=1, customer="Alice", delivery=delivery)
        order_uow.register_clean(order)
        delivery.address = "Edited St"

        with pytest.raises(DirtyEntityError):
            order_uow.register_clean(
                Order(
                    id=1,
                    customer="From DB",
                    delivery=Delivery(id=20, address="DB St"),
                ),
                refresh=True,
            )

        assert order.customer == "Alice"
        assert delivery.address == "Edited St"

    def test_refresh_raises_on_dirty_list_child_and_removed_child(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        item = OrderItem(id=10, product="Widget", qty=1)
        order = Order(id=1, customer="Alice", items=[item])
        order_uow.register_clean(order)
        order.items[0].qty = 99

        with pytest.raises(DirtyEntityError):
            order_uow.register_clean(
                Order(
                    id=1,
                    customer="Bob",
                    items=[OrderItem(id=10, product="Widget", qty=2)],
                ),
                refresh=True,
            )
        assert order.customer == "Alice"
        assert item.qty == 99

        item2 = OrderItem(id=11, product="Gadget", qty=1)
        order2 = Order(id=2, customer="Carol", items=[item2])
        order_uow.register_clean(order2)
        order2.items.remove(item2)

        with pytest.raises(DirtyEntityError):
            order_uow.register_clean(
                Order(
                    id=2,
                    customer="Dave",
                    items=[OrderItem(id=11, product="Gadget", qty=1)],
                ),
                refresh=True,
            )
        assert order2.customer == "Carol"

    def test_refresh_raises_atomically_when_parent_key_is_child_identity(
        self,
        invoice_uow: UnitOfWork,
    ) -> None:
        detail = InvoiceDetail(invoice_id=None, note="v1")
        invoice = Invoice(id=1, title="Old", detail=detail)
        invoice_uow.register_clean(invoice)
        detail.note = "dirty-edit"

        with pytest.raises(DirtyEntityError):
            invoice_uow.register_clean(
                Invoice(
                    id=1,
                    title="From DB",
                    detail=InvoiceDetail(invoice_id=None, note="db-note"),
                ),
                refresh=True,
            )

        assert invoice.title == "Old"
        assert detail.note == "dirty-edit"

    def test_refresh_raises_atomically_when_incoming_child_is_dirty(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        dirty_delivery = Delivery(id=21, address="Dirty St")
        order_uow.register_clean(dirty_delivery)
        dirty_delivery.address = "Edited St"

        order = Order(id=1, customer="Alice", delivery=None)
        order_uow.register_clean(order)

        with pytest.raises(DirtyEntityError):
            order_uow.register_clean(
                Order(
                    id=1,
                    customer="From DB",
                    delivery=Delivery(id=21, address="DB St"),
                ),
                refresh=True,
            )

        assert order.customer == "Alice"
        assert order.delivery is None
        assert dirty_delivery.address == "Edited St"


class TestRegisterCleanManyAtomicity:
    def test_batch_refresh_is_atomic_on_later_dirty_entity(
        self,
        color_uow: UnitOfWork,
    ) -> None:
        id1, id2, id3 = ColorId(uuid4()), ColorId(uuid4()), ColorId(uuid4())
        c1 = Color(color_id=id1, slug="v1")
        c2 = Color(color_id=id2, slug="v2")
        color_uow.register_clean(c1)
        color_uow.register_clean(c2)
        c2.rename("dirty")

        absent = Color(color_id=id3, slug="new-from-db")
        with pytest.raises(DirtyEntityError):
            color_uow.register_clean_many(
                [
                    Color(color_id=id1, slug="updated"),
                    absent,
                    Color(color_id=id2, slug="db"),
                ],
                refresh=True,
            )

        assert c1.slug == "v1"
        assert color_uow.get(Color, id3) is MISSING
        assert id(absent) not in color_uow._entries

    def test_batch_refresh_atomic_when_absent_entity_has_dirty_child(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        order1 = Order(id=1, customer="Alice")
        dirty_delivery = Delivery(id=20, address="Old")
        order_uow.register_clean(order1)
        order_uow.register_clean(dirty_delivery)
        dirty_delivery.address = "Dirty"

        with pytest.raises(DirtyEntityError):
            order_uow.register_clean_many(
                [
                    Order(id=1, customer="Changed"),
                    Order(
                        id=2,
                        customer="New",
                        delivery=Delivery(id=20, address="DB"),
                    ),
                ],
                refresh=True,
            )

        assert order1.customer == "Alice"
        assert order_uow.get(Order, 2) is MISSING

    def test_batch_refresh_atomic_on_unregistered_entity(
        self,
        color_uow: UnitOfWork,
    ) -> None:
        cid = ColorId(uuid4())
        c1 = Color(color_id=cid, slug="v1")
        color_uow.register_clean(c1)

        with pytest.raises(UnregisteredEntityError):
            color_uow.register_clean_many(
                [Color(color_id=cid, slug="v2"), Order(id=1, customer="X")],
                refresh=True,
            )

        assert c1.slug == "v1"

    def test_batch_refresh_consumes_single_pass_generator(
        self,
        color_uow: UnitOfWork,
    ) -> None:
        id1, id2 = ColorId(uuid4()), ColorId(uuid4())
        c1 = Color(color_id=id1, slug="v1")
        c2 = Color(color_id=id2, slug="v2")
        color_uow.register_clean(c1)
        color_uow.register_clean(c2)

        gen = (
            item
            for item in [
                Color(color_id=id1, slug="v1-new"),
                Color(color_id=id2, slug="v2-new"),
            ]
        )
        res = color_uow.register_clean_many(gen, refresh=True)

        assert res == [c1, c2]
        assert c1.slug == "v1-new"
        assert c2.slug == "v2-new"

    def test_batch_refresh_keeps_child_also_present_in_batch(
        self,
        order_uow: UnitOfWork,
    ) -> None:
        delivery = Delivery(id=20, address="Old St")
        order = Order(id=1, customer="Alice", delivery=delivery)
        order_uow.register_clean(order)

        res = order_uow.register_clean_many(
            [
                Delivery(id=20, address="New St"),
                Order(id=1, customer="Bob", delivery=None),
            ],
            refresh=True,
        )

        assert res == [delivery, order]
        assert delivery.address == "New St"
        assert order.delivery is None
        assert id(delivery) in order_uow._entries
        assert order_uow.get(Delivery, 20) is delivery
        delivery.address = "Edited St"
        assert len(order_uow._build_operations()) == 1

    @pytest.mark.parametrize("reverse_order", [False, True])
    def test_batch_refresh_single_child_ownership_transfer_order_independent(
        self,
        order_uow: UnitOfWork,
        reverse_order: bool,
    ) -> None:
        delivery = Delivery(id=20, address="Old St")
        order1 = Order(id=1, customer="Alice", delivery=delivery)
        order2 = Order(id=2, customer="Bob", delivery=None)
        order_uow.register_clean(order1)
        order_uow.register_clean(order2)

        batch = [
            Order(
                id=2,
                customer="Bob",
                delivery=Delivery(id=20, address="Moved St"),
            ),
            Order(id=1, customer="Alice", delivery=None),
        ]
        if reverse_order:
            batch.reverse()

        order_uow.register_clean_many(batch, refresh=True)

        assert order1.delivery is None
        assert order2.delivery is delivery
        assert delivery.address == "Moved St"
        assert id(delivery) in order_uow._entries
        delivery.address = "After Move"
        assert len(order_uow._build_operations()) == 1


class TestSyncUnitOfWorkIdentityMap:
    def test_sync_get_get_many_and_register_clean_refresh(
        self,
        sync_color_uow: SyncUnitOfWork,
    ) -> None:
        id1, id2 = ColorId(uuid4()), ColorId(uuid4())
        first = Color(color_id=id1, slug="red")
        assert sync_color_uow.register_clean(first) is first
        assert sync_color_uow.get(Color, id1) is first
        assert sync_color_uow.get(Color, id2) is MISSING

        found, missing = sync_color_uow.get_many(Color, [id1, id2])
        assert found == {id1: first}
        assert missing == [id2]

        refreshed = sync_color_uow.register_clean(
            Color(color_id=id1, slug="crimson"),
            refresh=True,
        )
        assert refreshed is first
        assert first.slug == "crimson"

        sync_color_uow.register_deleted(first)
        assert sync_color_uow.get(Color, id1) is None
        assert sync_color_uow.get_many(Color, [id1, id2]) == ({}, [id2])
        assert (
            sync_color_uow.register_clean(Color(color_id=id1, slug="x"))
            is None
        )
