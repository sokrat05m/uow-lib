import ast
import inspect
import textwrap
from collections import defaultdict, deque
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Any

from uow.exceptions import (
    CyclicDependencyError,
    InvalidConfigError,
    UnregisteredEntityError,
)


@dataclass(frozen=True)
class ListOf:
    entity_type: type
    parent_key: str | None = None


@dataclass(frozen=True)
class SingleOf:
    entity_type: type
    parent_key: str | None = None


@dataclass(frozen=True)
class SetOf:
    entity_type: type
    parent_key: str | None = None


@dataclass(frozen=True)
class EmbeddedOf:
    value_object_type: type


@dataclass(frozen=True)
class CollectionOfEmbedded:
    value_object_type: type


type ChildSpec = ListOf | SingleOf | SetOf | EmbeddedOf | CollectionOfEmbedded


def _get_self_param_name(tree: ast.Module) -> str:
    for node in tree.body:
        if isinstance(node, ast.FunctionDef):
            params = node.args.posonlyargs or node.args.args
            if params:
                return params[0].arg
    return "self"


def _collect_self_attrs(
    target: ast.expr,
    self_name: str,
    attrs: set[str],
) -> None:
    if (
        isinstance(target, ast.Attribute)
        and isinstance(target.value, ast.Name)
        and target.value.id == self_name
    ):
        attrs.add(target.attr)
    elif isinstance(target, (ast.Tuple, ast.List)):
        for element in target.elts:
            _collect_self_attrs(element, self_name, attrs)
    elif isinstance(target, ast.Starred):
        _collect_self_attrs(target.value, self_name, attrs)


def _extract_init_attrs(cls: type) -> set[str]:
    init = cls.__dict__.get("__init__")
    if init is None or not inspect.isfunction(init):
        return set()
    try:
        source = textwrap.dedent(inspect.getsource(init))
    except OSError:
        return set()
    tree = ast.parse(source)
    self_name = _get_self_param_name(tree)
    attrs: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            for target in node.targets:
                _collect_self_attrs(target, self_name, attrs)
        elif isinstance(node, ast.AnnAssign):
            _collect_self_attrs(node.target, self_name, attrs)
    return attrs


def _extract_entity_attrs(entity_type: type) -> frozenset[str]:
    if hasattr(entity_type, "__dataclass_fields__"):
        return frozenset(entity_type.__dataclass_fields__.keys())
    all_attrs: set[str] = set()
    for cls in reversed(entity_type.__mro__):
        if hasattr(cls, "__annotations__"):
            all_attrs.update(cls.__annotations__.keys())
        all_attrs.update(_extract_init_attrs(cls))
    return frozenset(all_attrs)


@dataclass(frozen=True)
class EntityConfig:
    entity_type: type
    identity_key: tuple[str, ...]
    mapper_type: Callable[[Any], object]
    children: dict[str, ChildSpec] = field(default_factory=dict)
    depends_on: list[type] = field(default_factory=list)
    exclude_from_tracking: frozenset[str] = field(default_factory=frozenset)

    @property
    def tracked_attrs(self) -> frozenset[str]:
        return (
            _extract_entity_attrs(self.entity_type)
            - self.exclude_from_tracking
        )


def _add_explicit_edges(
    entity_type: type,
    config: EntityConfig,
    configs: dict[type, EntityConfig],
    edges: list[tuple[type, type]],
    seen: set[tuple[type, type]],
) -> None:
    for dep in config.depends_on:
        edge = (dep, entity_type)
        if dep in configs and edge not in seen:
            seen.add(edge)
            edges.append(edge)


def _add_parent_key_edges(
    parent_type: type,
    config: EntityConfig,
    configs: dict[type, EntityConfig],
    edges: list[tuple[type, type]],
    seen: set[tuple[type, type]],
) -> None:
    for child_spec in config.children.values():
        if not isinstance(child_spec, (ListOf, SetOf, SingleOf)):
            continue
        if child_spec.parent_key is None:
            continue
        child_type = child_spec.entity_type
        edge = (parent_type, child_type)
        if (
            child_type in configs
            and child_type is not parent_type
            and edge not in seen
        ):
            seen.add(edge)
            edges.append(edge)


def _collect_dependency_edges(
    configs: dict[type, EntityConfig],
) -> list[tuple[type, type]]:
    edges: list[tuple[type, type]] = []
    seen: set[tuple[type, type]] = set()
    for entity_type, config in configs.items():
        _add_explicit_edges(entity_type, config, configs, edges, seen)
        _add_parent_key_edges(entity_type, config, configs, edges, seen)
    return edges


def _relax_neighbors(
    node: type,
    adjacency: dict[type, list[type]],
    in_degree: dict[type, int],
    depth: dict[type, int],
    queue: deque[type],
) -> None:
    next_depth = depth[node] + 1
    for neighbor in adjacency[node]:
        in_degree[neighbor] -= 1
        depth[neighbor] = max(depth.get(neighbor, 0), next_depth)
        if in_degree[neighbor] == 0:
            queue.append(neighbor)


def compute_depth_levels(
    configs: dict[type, EntityConfig],
) -> dict[type, int]:
    in_degree: dict[type, int] = {t: 0 for t in configs}
    adjacency: dict[type, list[type]] = {t: [] for t in configs}

    for dep, entity_type in _collect_dependency_edges(configs):
        adjacency[dep].append(entity_type)
        in_degree[entity_type] += 1

    queue = deque(t for t, d in in_degree.items() if d == 0)
    depth: dict[type, int] = {t: 0 for t in queue}
    visited = 0

    while queue:
        node = queue.popleft()
        visited += 1
        _relax_neighbors(node, adjacency, in_degree, depth, queue)

    if visited != len(configs):
        raise CyclicDependencyError(
            "Circular dependency detected among entity configs",
        )
    return depth


def _record_child_parent_keys(
    config: EntityConfig,
    injected: dict[type, set[str]],
) -> None:
    for child_spec in config.children.values():
        if not isinstance(child_spec, (ListOf, SetOf, SingleOf)):
            continue
        if child_spec.parent_key and child_spec.parent_key.strip():
            injected[child_spec.entity_type].add(child_spec.parent_key)


class InstrumentationRegistry:
    def __init__(self, configs: Iterable[EntityConfig] = ()) -> None:
        self._configs: dict[type, EntityConfig] = {}
        self._depth_levels: dict[type, int] | None = None
        has_configs = False
        for config in configs:
            self.register(config)
            has_configs = True
        if has_configs:
            self.depth_levels()

    def register(self, config: EntityConfig) -> None:
        for attr_name, child_spec in config.children.items():
            if isinstance(child_spec, (EmbeddedOf, CollectionOfEmbedded)):
                self._validate_embedded(
                    child_spec.value_object_type,
                    attr_name,
                )
        self._validate_local_config(config)
        self._configs[config.entity_type] = config
        self._depth_levels = None

    def get(self, entity_type: type) -> EntityConfig:
        try:
            return self._configs[entity_type]
        except KeyError:
            raise UnregisteredEntityError(
                f"No config registered for {entity_type.__name__}",
            )

    def all_configs(self) -> dict[type, EntityConfig]:
        return self._configs

    def depth_levels(self) -> dict[type, int]:
        if self._depth_levels is not None:
            return self._depth_levels
        self._validate_cross_configs()
        self._depth_levels = compute_depth_levels(self._configs)
        return self._depth_levels

    @staticmethod
    def _validate_embedded(vo_type: type, attr_name: str) -> None:
        params = getattr(vo_type, "__dataclass_params__", None)
        if params is None or not params.frozen:
            raise TypeError(
                f"EmbeddedOf('{attr_name}'): {vo_type.__name__} "
                "must be a frozen dataclass",
            )

    @classmethod
    def _validate_local_config(cls, config: EntityConfig) -> None:
        known_attrs = _extract_entity_attrs(config.entity_type)
        errors: list[str] = []
        if not config.identity_key:
            errors.append(
                f"{config.entity_type.__name__}: "
                "identity_key must not be empty",
            )
        cls._validate_local_children(config, known_attrs, errors)
        cls._validate_excluded_attrs(config, known_attrs, errors)
        if errors:
            details = "\n- ".join(errors)
            raise InvalidConfigError(
                f"Invalid registry configuration:\n- {details}",
            )

    @staticmethod
    def _validate_local_children(
        config: EntityConfig,
        known_attrs: frozenset[str],
        errors: list[str],
    ) -> None:
        entity_name = config.entity_type.__name__
        for attr_name, child_spec in config.children.items():
            if attr_name not in known_attrs:
                errors.append(
                    f"{entity_name}: child attribute '{attr_name}' "
                    f"not found on {entity_name}",
                )
            if (
                isinstance(child_spec, (ListOf, SetOf, SingleOf))
                and child_spec.parent_key is not None
                and not child_spec.parent_key.strip()
            ):
                errors.append(
                    f"{entity_name}: child '{attr_name}' has empty parent_key",
                )

    @staticmethod
    def _validate_excluded_attrs(
        config: EntityConfig,
        known_attrs: frozenset[str],
        errors: list[str],
    ) -> None:
        entity_name = config.entity_type.__name__
        for attr in sorted(config.exclude_from_tracking):
            if attr not in known_attrs:
                errors.append(
                    f"{entity_name}: exclude_from_tracking attribute "
                    f"'{attr}' not found on {entity_name}",
                )
            if attr in config.children:
                errors.append(
                    f"{entity_name}: child attribute '{attr}' cannot be in "
                    "exclude_from_tracking",
                )

    def _validate_cross_configs(self) -> None:
        injected_parent_keys = self._collect_injected_parent_keys()
        errors: list[str] = []
        for entity_type, config in self._configs.items():
            known_attrs = _extract_entity_attrs(entity_type)
            injected = injected_parent_keys.get(entity_type, set())
            self._validate_identity_key_attrs(
                config,
                known_attrs,
                injected,
                errors,
            )
            self._validate_child_types_registered(config, errors)
            self._validate_depends_on(config, errors)
        if errors:
            details = "\n- ".join(errors)
            raise InvalidConfigError(
                f"Invalid registry configuration:\n- {details}",
            )

    def _collect_injected_parent_keys(self) -> dict[type, set[str]]:
        injected: dict[type, set[str]] = defaultdict(set)
        for config in self._configs.values():
            _record_child_parent_keys(config, injected)
        return injected

    @staticmethod
    def _validate_identity_key_attrs(
        config: EntityConfig,
        known_attrs: frozenset[str],
        injected_keys: set[str],
        errors: list[str],
    ) -> None:
        entity_type = config.entity_type
        entity_name = entity_type.__name__
        for attr in config.identity_key:
            if (
                attr not in known_attrs
                and attr not in injected_keys
                and not hasattr(entity_type, attr)
            ):
                errors.append(
                    f"{entity_name}: identity_key attribute '{attr}' "
                    f"not found on {entity_name}",
                )

    def _validate_child_types_registered(
        self,
        config: EntityConfig,
        errors: list[str],
    ) -> None:
        entity_name = config.entity_type.__name__
        for attr_name, child_spec in config.children.items():
            if not isinstance(child_spec, (ListOf, SetOf, SingleOf)):
                continue
            if child_spec.entity_type not in self._configs:
                child_name = child_spec.entity_type.__name__
                errors.append(
                    f"{entity_name}: child '{attr_name}' references "
                    f"unregistered entity {child_name}",
                )

    def _validate_depends_on(
        self,
        config: EntityConfig,
        errors: list[str],
    ) -> None:
        entity_name = config.entity_type.__name__
        for dep in config.depends_on:
            if dep not in self._configs:
                errors.append(
                    f"{entity_name}: depends_on references unregistered "
                    f"entity {dep.__name__}",
                )
