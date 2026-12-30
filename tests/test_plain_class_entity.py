from collections.abc import Iterable
from unittest.mock import AsyncMock

import pytest

from uow import (
    EntityConfig,
    GenericDataMapper,
    InstrumentationRegistry,
    UnitOfWork,
)


class Account:
    def __init__(self, account_id: int | None, name: str) -> None:
        self.account_id = account_id
        self.name = name


class BaseEntity:
    def __init__(self, entity_id: int | None) -> None:
        self.entity_id = entity_id


class Employee(BaseEntity):
    def __init__(self, entity_id: int | None, department: str) -> None:
        super().__init__(entity_id)
        self.department = department


class Color:
    def __init__(self, color_id: int | None, name: str) -> None:
        self._color_id = color_id
        self._name = name

    @property
    def name(self) -> str:
        return self._name

    def change_name(self, name: str) -> None:
        self._name = name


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


class FakeAccountMapper(GenericDataMapper[Account]):
    def __init__(self, connection: object) -> None:
        self.saved: list[Account] = []
        self.updated: list[Account] = []
        self.deleted: list[Account] = []

    async def save(self, entities: Iterable[Account]) -> None:
        self.saved.extend(entities)

    async def update(self, entities: Iterable[Account]) -> None:
        self.updated.extend(entities)

    async def delete(self, entities: Iterable[Account]) -> None:
        self.deleted.extend(entities)


class FakeEmployeeMapper(GenericDataMapper[Employee]):
    def __init__(self, connection: object) -> None:
        self.saved: list[Employee] = []
        self.updated: list[Employee] = []
        self.deleted: list[Employee] = []

    async def save(self, entities: Iterable[Employee]) -> None:
        self.saved.extend(entities)

    async def update(self, entities: Iterable[Employee]) -> None:
        self.updated.extend(entities)

    async def delete(self, entities: Iterable[Employee]) -> None:
        self.deleted.extend(entities)


@pytest.fixture
def account_uow() -> UnitOfWork:
    reg = InstrumentationRegistry()
    reg.register(
        EntityConfig(
            entity_type=Account,
            identity_key=("account_id",),
            mapper_type=FakeAccountMapper,
        ),
    )
    return UnitOfWork(AsyncMock(), reg)


@pytest.fixture
def employee_uow() -> UnitOfWork:
    reg = InstrumentationRegistry()
    reg.register(
        EntityConfig(
            entity_type=Employee,
            identity_key=("entity_id",),
            mapper_type=FakeEmployeeMapper,
        ),
    )
    return UnitOfWork(AsyncMock(), reg)


@pytest.fixture
def color_uow() -> UnitOfWork:
    reg = InstrumentationRegistry()
    reg.register(
        EntityConfig(
            entity_type=Color,
            identity_key=("_color_id",),
            mapper_type=FakeColorMapper,
        ),
    )
    return UnitOfWork(AsyncMock(), reg)


class TestPrivateAttrTracking:
    def test_no_changes_no_update(self, color_uow: UnitOfWork) -> None:
        color = Color(color_id=1, name="Red")
        color_uow.register_clean(color)

        ops = color_uow._build_operations()
        assert ops == []

    def test_private_attr_change_via_method_produces_update(
        self,
        color_uow: UnitOfWork,
    ) -> None:
        color = Color(color_id=1, name="Red")
        color_uow.register_clean(color)

        color.change_name("Blue")

        ops = color_uow._build_operations()
        assert len(ops) == 1
        op_type, entity_type, entities = ops[0]
        assert op_type.value == "update"
        assert entity_type is Color
        assert entities == [color]

    def test_private_attr_direct_change_produces_update(
        self,
        color_uow: UnitOfWork,
    ) -> None:
        color = Color(color_id=1, name="Red")
        color_uow.register_clean(color)

        color._name = "Blue"

        ops = color_uow._build_operations()
        assert len(ops) == 1
        assert ops[0][0].value == "update"

    @pytest.mark.asyncio
    async def test_commit_calls_mapper(self, color_uow: UnitOfWork) -> None:
        color = Color(color_id=1, name="Red")
        color_uow.register_clean(color)
        color.change_name("Blue")

        await color_uow.commit()

        mapper = color_uow._mappers[Color]
        assert isinstance(mapper, FakeColorMapper)
        assert color in mapper.updated

    @pytest.mark.asyncio
    async def test_commit_cleans_state(self, color_uow: UnitOfWork) -> None:
        color = Color(color_id=1, name="Red")
        color_uow.register_clean(color)
        color.change_name("Blue")

        await color_uow.commit()

        ops = color_uow._build_operations()
        assert ops == []


class TestPlainClassEntity:
    def test_no_changes_no_update(self, account_uow: UnitOfWork) -> None:
        account = Account(account_id=1, name="Alice")
        account_uow.register_clean(account)

        ops = account_uow._build_operations()
        assert ops == []

    def test_scalar_change_produces_update(
        self,
        account_uow: UnitOfWork,
    ) -> None:
        account = Account(account_id=1, name="Alice")
        account_uow.register_clean(account)

        account.name = "Bob"

        ops = account_uow._build_operations()
        assert len(ops) == 1
        op_type, entity_type, entities = ops[0]
        assert op_type.value == "update"
        assert entity_type is Account
        assert entities == [account]

    def test_new_entity_produces_insert(self, account_uow: UnitOfWork) -> None:
        account = Account(account_id=None, name="Alice")
        account_uow.register_new(account)

        ops = account_uow._build_operations()
        assert len(ops) == 1
        assert ops[0][0].value == "insert"
        assert ops[0][1] is Account

    def test_delete_produces_delete(self, account_uow: UnitOfWork) -> None:
        account = Account(account_id=1, name="Alice")
        account_uow.register_clean(account)

        account_uow.register_deleted(account)

        ops = account_uow._build_operations()
        assert len(ops) == 1
        assert ops[0][0].value == "delete"

    @pytest.mark.asyncio
    async def test_commit_calls_mapper(self, account_uow: UnitOfWork) -> None:
        account = Account(account_id=1, name="Alice")
        account_uow.register_clean(account)
        account.name = "Bob"

        await account_uow.commit()

        mapper = account_uow._mappers[Account]
        assert isinstance(mapper, FakeAccountMapper)
        assert account in mapper.updated

    @pytest.mark.asyncio
    async def test_commit_cleans_state(self, account_uow: UnitOfWork) -> None:
        account = Account(account_id=1, name="Alice")
        account_uow.register_clean(account)
        account.name = "Bob"

        await account_uow.commit()

        ops = account_uow._build_operations()
        assert ops == []


class AnnotatedInitEntity:
    def __init__(self, entity_id: int | None, title: str) -> None:
        normalized: str = title.strip()
        self._id: int | None = entity_id
        self._title: str = normalized
        self._note: str | None

    def rename(self, title: str) -> None:
        self._title = title


class UnpackedInitEntity:
    def __init__(
        self,
        entity_id: int | None,
        values: list[int],
    ) -> None:
        self._id: int | None = entity_id
        self._first = self._second = 0
        self._head, *self._tail = values


class FakeAnnotatedInitMapper(GenericDataMapper[AnnotatedInitEntity]):
    def __init__(self, connection: object) -> None:
        self.saved: list[AnnotatedInitEntity] = []
        self.updated: list[AnnotatedInitEntity] = []
        self.deleted: list[AnnotatedInitEntity] = []

    async def save(self, entities: Iterable[AnnotatedInitEntity]) -> None:
        self.saved.extend(entities)

    async def update(self, entities: Iterable[AnnotatedInitEntity]) -> None:
        self.updated.extend(entities)

    async def delete(self, entities: Iterable[AnnotatedInitEntity]) -> None:
        self.deleted.extend(entities)


class FakeUnpackedInitMapper(GenericDataMapper[UnpackedInitEntity]):
    def __init__(self, connection: object) -> None:
        self.saved: list[UnpackedInitEntity] = []
        self.updated: list[UnpackedInitEntity] = []
        self.deleted: list[UnpackedInitEntity] = []

    async def save(self, entities: Iterable[UnpackedInitEntity]) -> None:
        self.saved.extend(entities)

    async def update(self, entities: Iterable[UnpackedInitEntity]) -> None:
        self.updated.extend(entities)

    async def delete(self, entities: Iterable[UnpackedInitEntity]) -> None:
        self.deleted.extend(entities)


@pytest.fixture
def annotated_init_uow() -> UnitOfWork:
    reg = InstrumentationRegistry()
    reg.register(
        EntityConfig(
            entity_type=AnnotatedInitEntity,
            identity_key=("_id",),
            mapper_type=FakeAnnotatedInitMapper,
        ),
    )
    return UnitOfWork(AsyncMock(), reg)


@pytest.fixture
def unpacked_init_uow() -> UnitOfWork:
    reg = InstrumentationRegistry()
    reg.register(
        EntityConfig(
            entity_type=UnpackedInitEntity,
            identity_key=("_id",),
            mapper_type=FakeUnpackedInitMapper,
        ),
    )
    return UnitOfWork(AsyncMock(), reg)


class TestAnnotatedAndComplexInitTracking:
    def test_tracked_attrs_includes_annotated_init_fields_only(self) -> None:
        config = EntityConfig(
            entity_type=AnnotatedInitEntity,
            identity_key=("_id",),
            mapper_type=FakeAnnotatedInitMapper,
        )
        assert config.tracked_attrs == frozenset(
            {"_id", "_title", "_note"},
        )

    def test_annotated_init_attr_change_produces_update(
        self,
        annotated_init_uow: UnitOfWork,
    ) -> None:
        entity = AnnotatedInitEntity(entity_id=1, title="Draft")
        annotated_init_uow.register_clean(entity)

        entity.rename("Published")

        ops = annotated_init_uow._build_operations()
        assert len(ops) == 1
        op_type, entity_type, entities = ops[0]
        assert op_type.value == "update"
        assert entity_type is AnnotatedInitEntity
        assert entities == [entity]

    @pytest.mark.asyncio
    async def test_annotated_init_commit_calls_mapper(
        self,
        annotated_init_uow: UnitOfWork,
    ) -> None:
        entity = AnnotatedInitEntity(entity_id=1, title="Draft")
        annotated_init_uow.register_clean(entity)
        entity.rename("Published")

        await annotated_init_uow.commit()

        mapper = annotated_init_uow._mappers[AnnotatedInitEntity]
        assert isinstance(mapper, FakeAnnotatedInitMapper)
        assert entity in mapper.updated

    def test_chained_and_unpacked_init_attrs_tracked(
        self,
        unpacked_init_uow: UnitOfWork,
    ) -> None:
        config = EntityConfig(
            entity_type=UnpackedInitEntity,
            identity_key=("_id",),
            mapper_type=FakeUnpackedInitMapper,
        )
        assert config.tracked_attrs == frozenset(
            {"_id", "_first", "_second", "_head", "_tail"},
        )

        entity = UnpackedInitEntity(entity_id=1, values=[10, 20, 30])
        unpacked_init_uow.register_clean(entity)

        entity._second = 99

        ops = unpacked_init_uow._build_operations()
        assert len(ops) == 1
        assert ops[0][0].value == "update"
        assert ops[0][2] == [entity]


class TestInheritedPlainClassEntity:
    def test_no_changes_no_update(self, employee_uow: UnitOfWork) -> None:
        emp = Employee(entity_id=1, department="Engineering")
        employee_uow.register_clean(emp)

        ops = employee_uow._build_operations()
        assert ops == []

    def test_own_field_change_produces_update(
        self,
        employee_uow: UnitOfWork,
    ) -> None:
        emp = Employee(entity_id=1, department="Engineering")
        employee_uow.register_clean(emp)

        emp.department = "Sales"

        ops = employee_uow._build_operations()
        assert len(ops) == 1
        op_type, entity_type, entities = ops[0]
        assert op_type.value == "update"
        assert entity_type is Employee
        assert entities == [emp]

    def test_inherited_field_change_produces_update(
        self,
        employee_uow: UnitOfWork,
    ) -> None:
        emp = Employee(entity_id=1, department="Engineering")
        employee_uow.register_clean(emp)

        emp.entity_id = 2

        ops = employee_uow._build_operations()
        assert len(ops) == 1
        assert ops[0][0].value == "update"
        assert ops[0][1] is Employee

    def test_new_entity_produces_insert(
        self,
        employee_uow: UnitOfWork,
    ) -> None:
        emp = Employee(entity_id=None, department="Engineering")
        employee_uow.register_new(emp)

        ops = employee_uow._build_operations()
        assert len(ops) == 1
        assert ops[0][0].value == "insert"
        assert ops[0][1] is Employee

    @pytest.mark.asyncio
    async def test_commit_calls_mapper(self, employee_uow: UnitOfWork) -> None:
        emp = Employee(entity_id=1, department="Engineering")
        employee_uow.register_clean(emp)
        emp.department = "Sales"

        await employee_uow.commit()

        mapper = employee_uow._mappers[Employee]
        assert isinstance(mapper, FakeEmployeeMapper)
        assert emp in mapper.updated
