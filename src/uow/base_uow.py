from collections import defaultdict
from collections.abc import Hashable, Iterable
from typing import cast

from uow._entry import _EntityState, _TrackedEntry
from uow.children import ChildTracker
from uow.exceptions import DirtyEntityError, UntrackedEntityError
from uow.flush import OpType
from uow.identity import MISSING, IdentityMap, MissingType
from uow.instrumentation import (
    EntityConfig,
    InstrumentationRegistry,
    ListOf,
    SetOf,
    SingleOf,
)
from uow.tracking import ChangeTracker
from uow.wrapping import CollectionInstrumentor


class BaseUnitOfWork[ConnectionT, MapperT]:
    def __init__(
        self,
        connection: ConnectionT,
        registry: InstrumentationRegistry,
    ) -> None:
        registry.depth_levels()
        self._connection = connection
        self._registry = registry
        self._identity_map = IdentityMap()
        self._entries: dict[int, _TrackedEntry] = {}
        self._mappers: dict[type, MapperT] = {}
        self._children = ChildTracker(
            self._entries,
            self.register_new,
            self.register_clean,
        )
        self._instrumentor = CollectionInstrumentor(self._children)

    def register_new(self, entity: object) -> None:
        if id(entity) in self._entries:
            return
        config = self._registry.get(type(entity))
        entry = _TrackedEntry(
            entity,
            _EntityState.NEW,
            tracker=None,
            config=config,
            single_children={},
            collection_refs={},
        )
        self._entries[id(entity)] = entry
        self._instrumentor.wrap_eager(entity, config)
        ChildTracker.snapshot_collections(entry)
        self._children.register_all_new(entity, config)

    def register_clean[T](
        self,
        entity: T,
        *,
        refresh: bool = False,
    ) -> T | None:
        return self._register_or_refresh_clean(
            entity,
            refresh=refresh,
            prevalidated=False,
            deferred_old_children=None,
            kept_by_owner=None,
        )

    def register_clean_many[T](
        self,
        entities: Iterable[T],
        *,
        refresh: bool = False,
    ) -> list[T]:
        items = list(entities)
        if refresh:
            self._prevalidate_refresh_batch(items)

        old_child_ids: set[int] = set()
        kept_by_owner: dict[int, set[int]] = {}
        registered: list[T] = []
        for entity in items:
            resolved = self._register_or_refresh_clean(
                entity,
                refresh=refresh,
                prevalidated=refresh,
                deferred_old_children=old_child_ids if refresh else None,
                kept_by_owner=kept_by_owner if refresh else None,
            )
            if resolved is not None:
                registered.append(resolved)
                kept_by_owner.setdefault(id(resolved), set())

        if refresh:
            all_kept: set[int] = set(kept_by_owner.keys())
            for child_ids in kept_by_owner.values():
                all_kept.update(child_ids)
            self._detach_orphaned_children(old_child_ids - all_kept)
        return registered

    def register_deleted(self, entity: object) -> None:
        entry = self._entries.get(id(entity))
        if entry is None:
            raise UntrackedEntityError(
                f"{type(entity).__name__} is not tracked by this UoW",
            )
        entry.state = _EntityState.DELETED
        self._children.mark_deleted(entity, entry.config)

    def get[T](
        self,
        entity_type: type[T],
        key: object | tuple[object, ...],
    ) -> T | None | MissingType:
        entry = self._lookup_entry(entity_type, key)
        if entry is None:
            return MISSING
        if entry.state is _EntityState.DELETED:
            return None
        return cast("T", entry.entity)

    def get_many[K: Hashable, T](
        self,
        entity_type: type[T],
        keys: Iterable[K],
    ) -> tuple[dict[K, T], list[K]]:
        config = self._registry.get(entity_type)
        found: dict[K, T] = {}
        missing: list[K] = []
        seen: set[tuple[object, ...]] = set()

        for key in keys:
            normalized = self._normalize_key(config, key)
            if normalized in seen or self._is_identity_empty(normalized):
                continue
            seen.add(normalized)
            entity = self._identity_map.get(entity_type, normalized)
            if entity is None:
                missing.append(key)
                continue
            entry = self._entries.get(id(entity))
            if entry is None:
                missing.append(key)
            elif entry.state is not _EntityState.DELETED:
                found[key] = cast("T", entry.entity)

        return found, missing

    def _get_mapper(self, entity_type: type) -> MapperT:
        if entity_type not in self._mappers:
            config = self._registry.get(entity_type)
            self._mappers[entity_type] = cast(
                "MapperT",
                config.mapper_type(self._connection),
            )
        return self._mappers[entity_type]

    def _build_operations(self) -> list[tuple[OpType, type, list[object]]]:
        self._detect_single_replacements()
        self._detect_collection_replacements()

        groups: dict[tuple[OpType, type], list[object]] = defaultdict(list)

        for entry in self._entries.values():
            entity_type = entry.config.entity_type

            if entry.state is _EntityState.NEW:
                groups[(OpType.INSERT, entity_type)].append(entry.entity)
            elif entry.state is _EntityState.DELETED:
                groups[(OpType.DELETE, entity_type)].append(entry.entity)
            elif (
                entry.state is _EntityState.CLEAN
                and entry.tracker
                and entry.tracker.is_dirty
            ):
                groups[(OpType.UPDATE, entity_type)].append(entry.entity)

        return [(op, et, ents) for (op, et), ents in groups.items()]

    def _detect_single_replacements(self) -> None:
        for entry in list(self._entries.values()):
            if entry.tracker is None or entry.state is _EntityState.DELETED:
                continue

            for attr_name in entry.single_children:
                if attr_name not in entry.tracker.get_dirty_fields():
                    continue

                old_value = entry.single_children[attr_name]
                new_value = getattr(entry.entity, attr_name, None)

                if new_value is old_value:
                    entry.tracker.discard_dirty_field(attr_name)
                    continue

                if old_value is not None and id(old_value) in self._entries:
                    self._entries[id(old_value)].state = _EntityState.DELETED

                if (
                    new_value is not None
                    and id(new_value) not in self._entries
                ):
                    child_spec = entry.config.children[attr_name]
                    if isinstance(child_spec, SingleOf):
                        ChildTracker.set_parent_key(
                            entry.entity,
                            new_value,
                            child_spec,
                            entry.config,
                        )
                    self.register_new(new_value)

    def _detect_collection_replacements(self) -> None:
        for entry in list(self._entries.values()):
            if entry.state is _EntityState.DELETED:
                continue

            dirty_fields = (
                entry.tracker.get_dirty_fields()
                if entry.tracker is not None
                else None
            )
            should_rewrap = entry.state is _EntityState.NEW

            for attr_name, old_collection in entry.collection_refs.items():
                if dirty_fields is not None and attr_name not in dirty_fields:
                    continue

                child_spec = entry.config.children[attr_name]
                if not isinstance(child_spec, (ListOf, SetOf)):
                    continue

                current_collection = cast(
                    "Iterable[object] | None",
                    getattr(entry.entity, attr_name, None),
                )
                if current_collection is old_collection:
                    continue

                old_children = (
                    {}
                    if old_collection is None
                    else {id(child): child for child in old_collection}
                )
                current_children = (
                    {}
                    if current_collection is None
                    else {id(child): child for child in current_collection}
                )

                for child_id, child in old_children.items():
                    if child_id not in current_children:
                        self._children.on_removed(child)

                for child_id, child in current_children.items():
                    if child_id not in old_children:
                        self._children.on_added(
                            child,
                            entry.entity,
                            child_spec,
                            entry.config,
                        )

                should_rewrap = True

            if should_rewrap:
                if entry.state is _EntityState.NEW:
                    self._instrumentor.wrap_eager(entry.entity, entry.config)
                else:
                    self._instrumentor.wrap_lazy(entry.entity, entry.config)
                ChildTracker.snapshot_collections(entry)

    @staticmethod
    def _get_identity(
        entity: object,
        config: EntityConfig,
    ) -> tuple[object, ...]:
        return tuple(getattr(entity, attr) for attr in config.identity_key)

    @staticmethod
    def _is_identity_empty(identity: tuple[object, ...]) -> bool:
        return all(v is None for v in identity)

    def _post_flush_cleanup(self) -> None:
        deleted_ids: list[int] = []

        for eid, entry in self._entries.items():
            if entry.state is not _EntityState.DELETED:
                continue
            if entry.tracker:
                entry.tracker.uninstall()
            CollectionInstrumentor.unwrap(entry.entity, entry.config)
            identity = self._get_identity(entry.entity, entry.config)
            entity_type = type(entry.entity)
            if (
                not self._is_identity_empty(identity)
                and self._identity_map.get(entity_type, identity)
                is entry.entity
            ):
                self._identity_map.remove(entity_type, identity)
            deleted_ids.append(eid)

        for eid in deleted_ids:
            del self._entries[eid]

        for entry in self._entries.values():
            self._finalize_flushed_entry(entry)

    def _detach_all(self) -> None:
        for entry in self._entries.values():
            if entry.tracker:
                entry.tracker.uninstall()
            CollectionInstrumentor.unwrap(entry.entity, entry.config)
        self._entries.clear()
        self._identity_map.clear()
        self._mappers.clear()

    def _lookup_entry(
        self,
        entity_type: type,
        key: object | tuple[object, ...],
    ) -> _TrackedEntry | None:
        config = self._registry.get(entity_type)
        normalized_key = self._normalize_key(config, key)
        if self._is_identity_empty(normalized_key):
            return None
        entity = self._identity_map.get(entity_type, normalized_key)
        if entity is None:
            return None
        return self._entries.get(id(entity))

    @staticmethod
    def _normalize_key(
        config: EntityConfig,
        key: object | tuple[object, ...],
    ) -> tuple[object, ...]:
        expected_len = len(config.identity_key)
        if isinstance(key, tuple) and len(key) == expected_len:
            return key
        if expected_len == 1:
            return (key,)
        raise ValueError(
            f"Expected composite key of length {expected_len} "
            f"for {config.entity_type.__name__}",
        )

    def _register_or_refresh_clean[T](
        self,
        entity: T,
        *,
        refresh: bool,
        prevalidated: bool,
        deferred_old_children: set[int] | None,
        kept_by_owner: dict[int, set[int]] | None,
    ) -> T | None:
        existing_entry = self._entries.get(id(entity))
        if existing_entry is not None:
            return self._handle_same_instance(
                entity,
                existing_entry,
                refresh=refresh,
                prevalidated=prevalidated,
            )

        config = self._registry.get(type(entity))
        identity = self._get_identity(entity, config)
        if self._is_identity_empty(identity):
            self._register_new_clean(
                entity,
                config,
                identity=None,
                refresh=refresh,
                prevalidated=prevalidated,
                deferred_old_children=deferred_old_children,
                kept_by_owner=kept_by_owner,
            )
            return entity

        existing = self._identity_map.get(type(entity), identity)
        if existing is None:
            self._register_new_clean(
                entity,
                config,
                identity=identity,
                refresh=refresh,
                prevalidated=prevalidated,
                deferred_old_children=deferred_old_children,
                kept_by_owner=kept_by_owner,
            )
            return entity

        entry = self._entries.get(id(existing))
        if entry is not None and entry.state is _EntityState.DELETED:
            return None
        if refresh and entry is not None:
            if not prevalidated:
                self._ensure_refreshable(entry, entity, set())
            self._refresh_entry(
                entry,
                entity,
                deferred_old_children=deferred_old_children,
                kept_by_owner=kept_by_owner,
            )
        return cast("T", existing)

    def _handle_same_instance[T](
        self,
        entity: T,
        entry: _TrackedEntry,
        *,
        refresh: bool,
        prevalidated: bool,
    ) -> T | None:
        if entry.state is _EntityState.DELETED:
            return None
        if (
            refresh
            and not prevalidated
            and self._has_pending_changes(entry, set())
        ):
            identity = self._get_identity(entry.entity, entry.config)
            raise DirtyEntityError(
                f"Cannot refresh {type(entry.entity).__name__} with key "
                f"{identity}: entity has uncommitted changes",
            )
        return entity

    def _prevalidate_refresh_batch(self, items: Iterable[object]) -> None:
        visited: set[int] = set()
        for entity in items:
            self._prevalidate_refresh_item(entity, visited)

    def _prevalidate_refresh_item(
        self,
        entity: object,
        visited: set[int],
    ) -> None:
        existing_entry = self._entries.get(id(entity))
        if existing_entry is not None:
            if existing_entry.state is _EntityState.DELETED:
                return
            if self._has_pending_changes(existing_entry, visited):
                identity = self._get_identity(
                    existing_entry.entity,
                    existing_entry.config,
                )
                raise DirtyEntityError(
                    f"Cannot refresh {type(existing_entry.entity).__name__} "
                    f"with key {identity}: entity has uncommitted changes",
                )
            return

        config = self._registry.get(type(entity))
        identity = self._get_identity(entity, config)
        if self._is_identity_empty(identity):
            self._ensure_incoming_children_clean(entity, config, visited)
            return

        existing = self._identity_map.get(type(entity), identity)
        if existing is None:
            self._ensure_incoming_children_clean(entity, config, visited)
            return

        entry = self._entries.get(id(existing))
        if entry is None or entry.state is _EntityState.DELETED:
            return
        self._ensure_refreshable(entry, entity, visited)

    def _register_new_clean(
        self,
        entity: object,
        config: EntityConfig,
        *,
        identity: tuple[object, ...] | None,
        refresh: bool,
        prevalidated: bool,
        deferred_old_children: set[int] | None,
        kept_by_owner: dict[int, set[int]] | None,
    ) -> None:
        if refresh and not prevalidated:
            self._ensure_incoming_children_clean(entity, config, set())

        if identity is not None:
            self._identity_map.put(identity, entity)

        tracker = ChangeTracker(entity, config.tracked_attrs)
        entry = _TrackedEntry(
            entity,
            _EntityState.CLEAN,
            tracker=tracker,
            config=config,
            single_children={},
            collection_refs={},
        )
        self._entries[id(entity)] = entry
        kept_children = self._resolve_new_entity_children(
            entity,
            entry,
            config,
            refresh=refresh,
            prevalidated=prevalidated,
            deferred_old_children=deferred_old_children,
            kept_by_owner=kept_by_owner,
        )
        if kept_by_owner is not None:
            kept_by_owner[id(entity)] = kept_children

        tracker.install()
        self._instrumentor.wrap_lazy(entity, config)
        ChildTracker.snapshot_collections(entry)

    def _resolve_new_entity_children(
        self,
        entity: object,
        entry: _TrackedEntry,
        config: EntityConfig,
        *,
        refresh: bool,
        prevalidated: bool,
        deferred_old_children: set[int] | None,
        kept_by_owner: dict[int, set[int]] | None,
    ) -> set[int]:
        kept: set[int] = set()
        for attr_name, child_spec in config.children.items():
            if isinstance(child_spec, SingleOf):
                resolved_id = self._resolve_single_child(
                    entity,
                    entity,
                    attr_name,
                    child_spec,
                    config,
                    refresh=refresh,
                    prevalidated=prevalidated,
                    deferred_old_children=deferred_old_children,
                    kept_by_owner=kept_by_owner,
                )
                entry.single_children[attr_name] = getattr(
                    entity,
                    attr_name,
                    None,
                )
                if resolved_id is not None:
                    kept.add(resolved_id)
            elif isinstance(child_spec, (ListOf, SetOf)):
                kept.update(
                    self._resolve_collection_children(
                        entity,
                        entity,
                        attr_name,
                        child_spec,
                        config,
                        refresh=refresh,
                        prevalidated=prevalidated,
                        deferred_old_children=deferred_old_children,
                        kept_by_owner=kept_by_owner,
                    ),
                )
        return kept

    def _ensure_refreshable(
        self,
        entry: _TrackedEntry,
        fresh: object,
        visited: set[int],
    ) -> None:
        if self._has_pending_changes(entry, visited):
            identity = self._get_identity(entry.entity, entry.config)
            raise DirtyEntityError(
                f"Cannot refresh {type(entry.entity).__name__} with key "
                f"{identity}: entity has uncommitted changes",
            )
        self._ensure_incoming_children_clean(fresh, entry.config, visited)

    def _has_pending_changes(
        self,
        entry: _TrackedEntry,
        visited: set[int],
    ) -> bool:
        eid = id(entry.entity)
        if eid in visited:
            return False
        visited.add(eid)

        if entry.state is not _EntityState.CLEAN:
            return True
        if entry.tracker is not None and entry.tracker.is_dirty:
            return True
        if self._has_dirty_single_children(entry, visited):
            return True
        return self._has_dirty_collection_children(entry, visited)

    def _has_dirty_single_children(
        self,
        entry: _TrackedEntry,
        visited: set[int],
    ) -> bool:
        for attr_name, old_child in entry.single_children.items():
            if getattr(entry.entity, attr_name, None) is not old_child:
                return True
            if old_child is None:
                continue
            child_entry = self._entries.get(id(old_child))
            if child_entry is not None and self._has_pending_changes(
                child_entry,
                visited,
            ):
                return True
        return False

    def _has_dirty_collection_children(
        self,
        entry: _TrackedEntry,
        visited: set[int],
    ) -> bool:
        current_members = ChildTracker.snapshot_collection_members(
            entry.entity,
            entry.config,
        )
        for attr_name, old_collection in entry.collection_refs.items():
            current = getattr(entry.entity, attr_name, None)
            if current is not old_collection:
                return True
            if current_members.get(attr_name) != entry.collection_members.get(
                attr_name,
            ):
                return True
            if current is not None and self._any_child_has_pending_changes(
                current,
                visited,
            ):
                return True
        return False

    def _any_child_has_pending_changes(
        self,
        collection: Iterable[object],
        visited: set[int],
    ) -> bool:
        for item in ChildTracker.iter_collection_raw(collection):
            child_entry = self._entries.get(id(item))
            if child_entry is not None and self._has_pending_changes(
                child_entry,
                visited,
            ):
                return True
        return False

    def _ensure_incoming_children_clean(
        self,
        fresh: object,
        config: EntityConfig,
        visited: set[int],
    ) -> None:
        parent_id = getattr(fresh, config.identity_key[0], None)
        for attr_name, child_spec in config.children.items():
            if isinstance(child_spec, SingleOf):
                child = getattr(fresh, attr_name, None)
                if child is not None:
                    self._ensure_incoming_entity_clean(
                        child,
                        child_spec.parent_key,
                        parent_id,
                        visited,
                    )
            elif isinstance(child_spec, (ListOf, SetOf)):
                collection = getattr(fresh, attr_name, None)
                if collection is None:
                    continue
                for child in ChildTracker.iter_collection_raw(collection):
                    self._ensure_incoming_entity_clean(
                        child,
                        child_spec.parent_key,
                        parent_id,
                        visited,
                    )

    def _ensure_incoming_entity_clean(
        self,
        child: object,
        parent_key: str | None,
        parent_id: object,
        visited: set[int],
    ) -> None:
        child_config = self._registry.get(type(child))
        child_identity = self._get_incoming_child_identity(
            child,
            child_config,
            parent_key,
            parent_id,
        )
        if self._is_identity_empty(child_identity):
            return
        existing_child = self._identity_map.get(type(child), child_identity)
        if existing_child is None:
            self._ensure_incoming_children_clean(child, child_config, visited)
            return
        child_entry = self._entries.get(id(existing_child))
        if child_entry is None or child_entry.state is _EntityState.DELETED:
            return
        if self._has_pending_changes(child_entry, visited):
            raise DirtyEntityError(
                f"Cannot refresh {type(existing_child).__name__} with key "
                f"{child_identity}: entity has uncommitted changes",
            )
        self._ensure_incoming_children_clean(child, child_config, visited)

    @staticmethod
    def _get_incoming_child_identity(
        child: object,
        child_config: EntityConfig,
        parent_key: str | None,
        parent_id: object,
    ) -> tuple[object, ...]:
        return tuple(
            parent_id
            if parent_key is not None and attr == parent_key
            else getattr(child, attr)
            for attr in child_config.identity_key
        )

    def _refresh_entry(
        self,
        entry: _TrackedEntry,
        fresh: object,
        *,
        deferred_old_children: set[int] | None,
        kept_by_owner: dict[int, set[int]] | None,
    ) -> None:
        existing = entry.entity
        config = entry.config
        old_child_ids = self._collect_tracked_child_ids(entry)

        entity_child_attrs = {
            name
            for name, spec in config.children.items()
            if isinstance(spec, (SingleOf, ListOf, SetOf))
        }
        for attr_name in config.tracked_attrs:
            if attr_name not in entity_child_attrs and hasattr(
                fresh,
                attr_name,
            ):
                object.__setattr__(
                    existing,
                    attr_name,
                    getattr(fresh, attr_name),
                )

        kept_child_ids = self._refresh_children(
            existing,
            fresh,
            config,
            deferred_old_children=deferred_old_children,
            kept_by_owner=kept_by_owner,
        )
        if deferred_old_children is not None and kept_by_owner is not None:
            deferred_old_children.update(old_child_ids)
            kept_by_owner[id(existing)] = kept_child_ids
        else:
            self._detach_orphaned_children(old_child_ids - kept_child_ids)

        if entry.tracker is not None:
            entry.tracker.reset()
        self._instrumentor.wrap_lazy(existing, config)
        entry.single_children = ChildTracker.snapshot_singles(existing, config)
        ChildTracker.snapshot_collections(entry)

    def _refresh_children(
        self,
        existing: object,
        fresh: object,
        config: EntityConfig,
        *,
        deferred_old_children: set[int] | None,
        kept_by_owner: dict[int, set[int]] | None,
    ) -> set[int]:
        kept: set[int] = set()
        for attr_name, child_spec in config.children.items():
            if isinstance(child_spec, SingleOf):
                kept_id = self._resolve_single_child(
                    existing,
                    fresh,
                    attr_name,
                    child_spec,
                    config,
                    refresh=True,
                    prevalidated=True,
                    deferred_old_children=deferred_old_children,
                    kept_by_owner=kept_by_owner,
                )
                if kept_id is not None:
                    kept.add(kept_id)
            elif isinstance(child_spec, (ListOf, SetOf)):
                kept.update(
                    self._resolve_collection_children(
                        existing,
                        fresh,
                        attr_name,
                        child_spec,
                        config,
                        refresh=True,
                        prevalidated=True,
                        deferred_old_children=deferred_old_children,
                        kept_by_owner=kept_by_owner,
                    ),
                )
        return kept

    def _resolve_single_child(
        self,
        target: object,
        source: object,
        attr_name: str,
        child_spec: SingleOf,
        config: EntityConfig,
        *,
        refresh: bool,
        prevalidated: bool,
        deferred_old_children: set[int] | None,
        kept_by_owner: dict[int, set[int]] | None,
    ) -> int | None:
        fresh_child = getattr(source, attr_name, None)
        if fresh_child is None:
            object.__setattr__(target, attr_name, None)
            return None
        ChildTracker.set_parent_key(target, fresh_child, child_spec, config)
        resolved = self._register_or_refresh_clean(
            fresh_child,
            refresh=refresh,
            prevalidated=prevalidated,
            deferred_old_children=deferred_old_children,
            kept_by_owner=kept_by_owner,
        )
        if resolved is not fresh_child or target is not source:
            object.__setattr__(target, attr_name, resolved)
        return None if resolved is None else id(resolved)

    def _resolve_collection_children(
        self,
        target: object,
        source: object,
        attr_name: str,
        child_spec: ListOf | SetOf,
        config: EntityConfig,
        *,
        refresh: bool,
        prevalidated: bool,
        deferred_old_children: set[int] | None,
        kept_by_owner: dict[int, set[int]] | None,
    ) -> set[int]:
        fresh_coll = getattr(source, attr_name, None)
        if fresh_coll is None:
            if target is not source:
                object.__setattr__(target, attr_name, None)
            return set()

        kept: set[int] = set()
        resolved_items: list[object] = []
        changed = target is not source
        for fresh_child in ChildTracker.iter_collection_raw(fresh_coll):
            ChildTracker.set_parent_key(
                target,
                fresh_child,
                child_spec,
                config,
            )
            resolved = self._resolve_collection_item(
                fresh_child,
                refresh=refresh,
                prevalidated=prevalidated,
                deferred_old_children=deferred_old_children,
                kept_by_owner=kept_by_owner,
            )
            if resolved is not fresh_child:
                changed = True
            if resolved is not None:
                resolved_items.append(resolved)
                kept.add(id(resolved))

        if changed:
            new_collection: list[object] | set[object] = (
                resolved_items
                if isinstance(child_spec, ListOf)
                else set(resolved_items)
            )
            object.__setattr__(target, attr_name, new_collection)
        return kept

    def _resolve_collection_item(
        self,
        fresh_child: object,
        *,
        refresh: bool,
        prevalidated: bool,
        deferred_old_children: set[int] | None,
        kept_by_owner: dict[int, set[int]] | None,
    ) -> object | None:
        child_config = self._registry.get(type(fresh_child))
        child_identity = self._get_identity(fresh_child, child_config)
        if self._is_identity_empty(child_identity):
            return fresh_child
        existing_child = self._identity_map.get(
            type(fresh_child),
            child_identity,
        )
        if existing_child is None:
            return fresh_child
        return self._register_or_refresh_clean(
            fresh_child,
            refresh=refresh,
            prevalidated=prevalidated,
            deferred_old_children=deferred_old_children,
            kept_by_owner=kept_by_owner,
        )

    def _collect_tracked_child_ids(self, entry: _TrackedEntry) -> set[int]:
        child_ids: set[int] = set()
        for child in entry.single_children.values():
            if child is not None and id(child) in self._entries:
                child_ids.add(id(child))
        for collection in entry.collection_refs.values():
            if collection is None:
                continue
            for item in ChildTracker.iter_collection_raw(collection):
                if id(item) in self._entries:
                    child_ids.add(id(item))
        return child_ids

    def _detach_orphaned_children(self, orphan_ids: set[int]) -> None:
        for old_id in orphan_ids:
            old_entry = self._entries.get(old_id)
            if old_entry is not None:
                self._detach_entry(old_entry)

    def _detach_entry(self, entry: _TrackedEntry) -> None:
        eid = id(entry.entity)
        if eid not in self._entries:
            return
        child_ids = self._collect_tracked_child_ids(entry)
        if entry.tracker is not None:
            entry.tracker.uninstall()
        CollectionInstrumentor.unwrap(entry.entity, entry.config)
        identity = self._get_identity(entry.entity, entry.config)
        if not self._is_identity_empty(identity):
            self._identity_map.remove(type(entry.entity), identity)
        del self._entries[eid]
        for child_id in child_ids:
            child_entry = self._entries.get(child_id)
            if child_entry is not None:
                self._detach_entry(child_entry)

    def _ensure_unique_post_flush_identities(self) -> None:
        removed: set[tuple[type, tuple[object, ...]]] = set()
        additions: list[tuple[tuple[object, ...], object]] = []

        for entry in self._entries.values():
            identity = self._get_identity(entry.entity, entry.config)
            if self._is_identity_empty(identity):
                continue
            entity_type = type(entry.entity)
            if (
                entry.state is _EntityState.DELETED
                and self._identity_map.get(entity_type, identity)
                is entry.entity
            ):
                removed.add((entity_type, identity))
            elif (
                entry.state is not _EntityState.DELETED
                and entry.tracker is None
            ):
                additions.append((identity, entry.entity))

        self._identity_map.ensure_can_put_many(additions, excluding=removed)

    def _finalize_flushed_entry(self, entry: _TrackedEntry) -> None:
        entry.state = _EntityState.CLEAN
        entry.single_children = ChildTracker.snapshot_singles(
            entry.entity,
            entry.config,
        )
        if entry.tracker:
            entry.tracker.reset()
        else:
            tracker = ChangeTracker(
                entry.entity,
                entry.config.tracked_attrs,
            )
            tracker.install()
            entry.tracker = tracker
            identity = self._get_identity(entry.entity, entry.config)
            if not self._is_identity_empty(identity):
                self._identity_map.put(
                    identity,
                    entry.entity,
                )
        self._instrumentor.wrap_lazy(entry.entity, entry.config)
        ChildTracker.snapshot_collections(entry)
