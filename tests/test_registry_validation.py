from collections.abc import Iterable
from dataclasses import dataclass, field
from unittest.mock import AsyncMock, Mock

import pytest

from uow import (
    CollectionOfEmbedded,
    CyclicDependencyError,
    EmbeddedOf,
    EntityConfig,
    GenericDataMapper,
    InstrumentationRegistry,
    InvalidConfigError,
    ListOf,
    SetOf,
    SingleOf,
    UnitOfWork,
)
from uow.asyncio import Connection as AsyncConnection
from uow.flush import OpType, sort_operations
from uow.sync import (
    Connection as SyncConnection,
    GenericDataMapper as SyncGenericDataMapper,
    UnitOfWork as SyncUnitOfWork,
)


@dataclass(frozen=True)
class Address:
    street: str


@dataclass
class Leaf:
    id: int | None
    branch_id: int | None = None
    label: str = ""


@dataclass
class Branch:
    id: int | None
    root_id: int | None = None
    leaves: list[Leaf] = field(default_factory=list)


@dataclass(unsafe_hash=True)
class Badge:
    code: str


@dataclass
class Profile:
    bio: str


@dataclass
class Root:
    id: int | None
    name: str
    branches: list[Branch] = field(default_factory=list)
    badges: set[Badge] = field(default_factory=set)
    profile: Profile | None = None
    address: Address | None = None
    previous_addresses: list[Address] = field(default_factory=list)
    _events: list[str] = field(default_factory=list)


@dataclass
class Category:
    id: int | None
    parent_id: int | None = None
    children: list[object] = field(default_factory=list)


class PropertyKeyEntity:
    def __init__(self, raw_id: int | None, title: str) -> None:
        self._id = raw_id
        self.title = title

    @property
    def id(self) -> int | None:
        return self._id


class NoopMapper[T](GenericDataMapper[T]):
    def __init__(self, connection: object) -> None:
        self._connection = connection

    async def save(self, entities: Iterable[T]) -> None: ...
    async def update(self, entities: Iterable[T]) -> None: ...
    async def delete(self, entities: Iterable[T]) -> None: ...


class TypedAsyncMapper(GenericDataMapper[Leaf]):
    def __init__(self, connection: AsyncConnection) -> None:
        self._connection = connection

    async def save(self, entities: Iterable[Leaf]) -> None: ...
    async def update(self, entities: Iterable[Leaf]) -> None: ...
    async def delete(self, entities: Iterable[Leaf]) -> None: ...


class TypedSyncMapper(SyncGenericDataMapper[Branch]):
    def __init__(self, connection: SyncConnection) -> None:
        self._connection = connection

    def save(self, entities: Iterable[Branch]) -> None: ...
    def update(self, entities: Iterable[Branch]) -> None: ...
    def delete(self, entities: Iterable[Branch]) -> None: ...


class TestParentKeyDerivedDependencies:
    def test_list_set_and_single_parent_key_order_without_depends_on(
        self,
    ) -> None:
        registry = InstrumentationRegistry(
            [
                EntityConfig(
                    entity_type=Root,
                    identity_key=("id",),
                    mapper_type=NoopMapper,
                    children={
                        "branches": ListOf(Branch, parent_key="root_id"),
                        "badges": SetOf(Badge, parent_key="root_id"),
                        "profile": SingleOf(Profile, parent_key="root_id"),
                    },
                ),
                EntityConfig(
                    entity_type=Branch,
                    identity_key=("id",),
                    mapper_type=NoopMapper,
                    children={"leaves": ListOf(Leaf, parent_key="branch_id")},
                ),
                EntityConfig(
                    entity_type=Leaf,
                    identity_key=("id",),
                    mapper_type=NoopMapper,
                ),
                EntityConfig(
                    entity_type=Badge,
                    identity_key=("root_id", "code"),
                    mapper_type=NoopMapper,
                ),
                EntityConfig(
                    entity_type=Profile,
                    identity_key=("root_id",),
                    mapper_type=NoopMapper,
                ),
            ],
        )

        insert_ops: list[tuple[OpType, type, list[object]]] = [
            (OpType.INSERT, Leaf, [Leaf(id=1)]),
            (OpType.INSERT, Badge, [Badge(code="a")]),
            (OpType.INSERT, Profile, [Profile(bio="hi")]),
            (OpType.INSERT, Branch, [Branch(id=1)]),
            (OpType.INSERT, Root, [Root(id=1, name="r")]),
        ]
        ordered_inserts = sort_operations(registry, insert_ops)
        insert_types = [entity_type for _, entity_type, _ in ordered_inserts]
        assert insert_types[0] is Root
        assert insert_types.index(Branch) < insert_types.index(Leaf)
        assert insert_types[-1] is Leaf

        delete_ops: list[tuple[OpType, type, list[object]]] = [
            (OpType.DELETE, Root, [Root(id=1, name="r")]),
            (OpType.DELETE, Branch, [Branch(id=1)]),
            (OpType.DELETE, Leaf, [Leaf(id=1)]),
            (OpType.DELETE, Profile, [Profile(bio="hi")]),
        ]
        ordered_deletes = sort_operations(registry, delete_ops)
        delete_types = [entity_type for _, entity_type, _ in ordered_deletes]
        assert delete_types[0] is Leaf
        assert delete_types.index(Leaf) < delete_types.index(Branch)
        assert delete_types[-1] is Root

    def test_duplicate_explicit_and_implicit_dependency_is_deduplicated(
        self,
    ) -> None:
        registry = InstrumentationRegistry(
            [
                EntityConfig(
                    entity_type=Root,
                    identity_key=("id",),
                    mapper_type=NoopMapper,
                    children={
                        "branches": ListOf(Branch, parent_key="root_id"),
                    },
                ),
                EntityConfig(
                    entity_type=Branch,
                    identity_key=("id",),
                    mapper_type=NoopMapper,
                    depends_on=[Root],
                ),
            ],
        )

        ops: list[tuple[OpType, type, list[object]]] = [
            (OpType.INSERT, Branch, [Branch(id=1)]),
            (OpType.INSERT, Root, [Root(id=1, name="r")]),
        ]
        ordered = sort_operations(registry, ops)
        assert [entity_type for _, entity_type, _ in ordered] == [Root, Branch]

    def test_child_without_parent_key_allows_parent_to_depend_on_child(
        self,
    ) -> None:
        registry = InstrumentationRegistry(
            [
                EntityConfig(
                    entity_type=Root,
                    identity_key=("id",),
                    mapper_type=NoopMapper,
                    children={"profile": SingleOf(Profile)},
                    depends_on=[Profile],
                ),
                EntityConfig(
                    entity_type=Profile,
                    identity_key=("bio",),
                    mapper_type=NoopMapper,
                ),
            ],
        )

        ops: list[tuple[OpType, type, list[object]]] = [
            (OpType.INSERT, Root, [Root(id=1, name="r")]),
            (OpType.INSERT, Profile, [Profile(bio="hi")]),
        ]
        ordered = sort_operations(registry, ops)
        assert [entity_type for _, entity_type, _ in ordered] == [
            Profile,
            Root,
        ]

    def test_self_referencing_parent_key_does_not_create_cycle(self) -> None:
        registry = InstrumentationRegistry(
            [
                EntityConfig(
                    entity_type=Category,
                    identity_key=("id",),
                    mapper_type=NoopMapper,
                    children={
                        "children": ListOf(Category, parent_key="parent_id"),
                    },
                ),
            ],
        )

        ops: list[tuple[OpType, type, list[object]]] = [
            (OpType.INSERT, Category, [Category(id=1)]),
        ]
        ordered = sort_operations(registry, ops)
        assert [entity_type for _, entity_type, _ in ordered] == [Category]

    def test_implicit_parent_key_and_reverse_depends_on_raises_cycle(
        self,
    ) -> None:
        configs = [
            EntityConfig(
                entity_type=Root,
                identity_key=("id",),
                mapper_type=NoopMapper,
                children={"profile": SingleOf(Profile, parent_key="root_id")},
                depends_on=[Profile],
            ),
            EntityConfig(
                entity_type=Profile,
                identity_key=("root_id",),
                mapper_type=NoopMapper,
            ),
        ]

        with pytest.raises(CyclicDependencyError):
            InstrumentationRegistry(configs)

        registry = InstrumentationRegistry()
        for config in configs:
            registry.register(config)

        with pytest.raises(CyclicDependencyError):
            UnitOfWork(AsyncMock(), registry)


class TestAutomaticRegistryValidation:
    def test_valid_batch_and_reverse_order_parent_key_registration(
        self,
    ) -> None:
        registry = InstrumentationRegistry(
            [
                EntityConfig(
                    entity_type=Profile,
                    identity_key=("root_id",),
                    mapper_type=NoopMapper,
                ),
                EntityConfig(
                    entity_type=Badge,
                    identity_key=("root_id", "code"),
                    mapper_type=NoopMapper,
                ),
                EntityConfig(
                    entity_type=Branch,
                    identity_key=("id",),
                    mapper_type=NoopMapper,
                ),
                EntityConfig(
                    entity_type=Root,
                    identity_key=("id",),
                    mapper_type=NoopMapper,
                    children={
                        "branches": ListOf(Branch, parent_key="root_id"),
                        "badges": SetOf(Badge, parent_key="root_id"),
                        "profile": SingleOf(Profile, parent_key="root_id"),
                        "address": EmbeddedOf(Address),
                        "previous_addresses": CollectionOfEmbedded(Address),
                    },
                    exclude_from_tracking=frozenset({"_events"}),
                ),
                EntityConfig(
                    entity_type=PropertyKeyEntity,
                    identity_key=("id",),
                    mapper_type=NoopMapper,
                ),
            ],
        )

        UnitOfWork(AsyncMock(), registry)
        SyncUnitOfWork(Mock(), registry)

    def test_empty_registry_allows_uow_creation(self) -> None:
        registry = InstrumentationRegistry()
        UnitOfWork(AsyncMock(), registry)

    def test_register_rejects_empty_identity_key_immediately(self) -> None:
        registry = InstrumentationRegistry()

        with pytest.raises(
            InvalidConfigError,
            match="identity_key must not be empty",
        ):
            registry.register(
                EntityConfig(
                    entity_type=Leaf,
                    identity_key=(),
                    mapper_type=NoopMapper,
                ),
            )

        assert Leaf not in registry.all_configs()

    def test_register_rejects_unknown_child_attr_immediately(self) -> None:
        registry = InstrumentationRegistry()

        with pytest.raises(
            InvalidConfigError,
            match="child attribute 'typo_branches' not found on Root",
        ):
            registry.register(
                EntityConfig(
                    entity_type=Root,
                    identity_key=("id",),
                    mapper_type=NoopMapper,
                    children={"typo_branches": ListOf(Branch)},
                ),
            )

        assert Root not in registry.all_configs()

    def test_register_rejects_empty_parent_key_immediately(self) -> None:
        registry = InstrumentationRegistry()

        with pytest.raises(
            InvalidConfigError,
            match="child 'branches' has empty parent_key",
        ):
            registry.register(
                EntityConfig(
                    entity_type=Root,
                    identity_key=("id",),
                    mapper_type=NoopMapper,
                    children={"branches": ListOf(Branch, parent_key="  ")},
                ),
            )

    def test_register_rejects_unknown_exclude_from_tracking_immediately(
        self,
    ) -> None:
        registry = InstrumentationRegistry()

        with pytest.raises(
            InvalidConfigError,
            match=(
                "exclude_from_tracking attribute '_event' not found on Root"
            ),
        ):
            registry.register(
                EntityConfig(
                    entity_type=Root,
                    identity_key=("id",),
                    mapper_type=NoopMapper,
                    exclude_from_tracking=frozenset({"_event"}),
                ),
            )

    def test_register_rejects_child_in_exclude_from_tracking_immediately(
        self,
    ) -> None:
        registry = InstrumentationRegistry()

        with pytest.raises(
            InvalidConfigError,
            match=(
                "child attribute 'branches' cannot be in exclude_from_tracking"
            ),
        ):
            registry.register(
                EntityConfig(
                    entity_type=Root,
                    identity_key=("id",),
                    mapper_type=NoopMapper,
                    children={"branches": ListOf(Branch)},
                    exclude_from_tracking=frozenset({"branches"}),
                ),
            )

    def test_uow_and_batch_init_reject_unknown_identity_key_attr(self) -> None:
        config = EntityConfig(
            entity_type=Leaf,
            identity_key=("missing_id",),
            mapper_type=NoopMapper,
        )

        with pytest.raises(
            InvalidConfigError,
            match="identity_key attribute 'missing_id' not found on Leaf",
        ):
            InstrumentationRegistry([config])

        registry = InstrumentationRegistry()
        registry.register(config)
        with pytest.raises(
            InvalidConfigError,
            match="identity_key attribute 'missing_id' not found on Leaf",
        ):
            UnitOfWork(AsyncMock(), registry)

    def test_uow_and_batch_init_reject_unregistered_child_entity(self) -> None:
        config = EntityConfig(
            entity_type=Root,
            identity_key=("id",),
            mapper_type=NoopMapper,
            children={"branches": ListOf(Branch)},
        )

        with pytest.raises(
            InvalidConfigError,
            match="child 'branches' references unregistered entity Branch",
        ):
            InstrumentationRegistry([config])

        registry = InstrumentationRegistry()
        registry.register(config)
        with pytest.raises(
            InvalidConfigError,
            match="child 'branches' references unregistered entity Branch",
        ):
            SyncUnitOfWork(Mock(), registry)

    def test_uow_and_batch_init_reject_unregistered_depends_on(self) -> None:
        config = EntityConfig(
            entity_type=Branch,
            identity_key=("id",),
            mapper_type=NoopMapper,
            depends_on=[Root],
        )

        with pytest.raises(
            InvalidConfigError,
            match="depends_on references unregistered entity Root",
        ):
            InstrumentationRegistry([config])

        registry = InstrumentationRegistry()
        registry.register(config)
        with pytest.raises(
            InvalidConfigError,
            match="depends_on references unregistered entity Root",
        ):
            UnitOfWork(AsyncMock(), registry)

    def test_uow_and_batch_init_reject_explicit_cycle(self) -> None:
        configs = [
            EntityConfig(
                entity_type=Root,
                identity_key=("id",),
                mapper_type=NoopMapper,
                depends_on=[Branch],
            ),
            EntityConfig(
                entity_type=Branch,
                identity_key=("id",),
                mapper_type=NoopMapper,
                depends_on=[Root],
            ),
        ]

        with pytest.raises(CyclicDependencyError):
            InstrumentationRegistry(configs)

        registry = InstrumentationRegistry()
        for config in configs:
            registry.register(config)
        with pytest.raises(CyclicDependencyError):
            UnitOfWork(AsyncMock(), registry)

    def test_register_after_uow_invalidates_cached_validation(self) -> None:
        registry = InstrumentationRegistry()
        registry.register(
            EntityConfig(
                entity_type=Leaf,
                identity_key=("id",),
                mapper_type=NoopMapper,
            ),
        )
        UnitOfWork(AsyncMock(), registry)

        registry.register(
            EntityConfig(
                entity_type=Branch,
                identity_key=("id",),
                mapper_type=NoopMapper,
                depends_on=[Root],
            ),
        )

        with pytest.raises(
            InvalidConfigError,
            match="depends_on references unregistered entity Root",
        ):
            UnitOfWork(AsyncMock(), registry)

    def test_entity_config_accepts_mappers_with_concrete_connection_types(
        self,
    ) -> None:
        registry = InstrumentationRegistry(
            [
                EntityConfig(
                    entity_type=Leaf,
                    identity_key=("id",),
                    mapper_type=TypedAsyncMapper,
                ),
                EntityConfig(
                    entity_type=Branch,
                    identity_key=("id",),
                    mapper_type=TypedSyncMapper,
                ),
            ],
        )

        assert registry.get(Leaf).mapper_type is TypedAsyncMapper
        assert registry.get(Branch).mapper_type is TypedSyncMapper
