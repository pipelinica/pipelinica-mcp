"""Structural checks every connector must pass. ``tests/contract`` runs them on all connectors."""

import ast
import datetime as dt
import importlib
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

import yaml
from pydantic import TypeAdapter, ValidationError

from pipelinica.connectors import fields, probe
from pipelinica.connectors.base import (
    AuthKind,
    Catalog,
    ConnectorConfig,
    ConnectorError,
    Destination,
    ErrorKind,
    FieldType,
    Manifest,
    Preset,
    Role,
    SettingKind,
    Source,
    Tools,
    WatchSignal,
    _Part,
)
from pipelinica.connectors.kit.actions import Action, Params
from pipelinica.connectors.kit.reads import Read
from pipelinica.connectors.registry import ConnectorSpec, LoadedConnector

# The only parts of pipelinica a connector may import, besides its own package and the family
# packages (`connectors/_google`, `connectors/_meta`, ...: shared by one platform's connectors).
ALLOWED_INTERNAL = ("pipelinica.connectors.base", "pipelinica.connectors.kit")
FORBIDDEN_EXTERNAL = ("google.cloud.firestore",)
NOT_FAMILIES = frozenset({"_scaffold"})
# How close the manifest's `api_sunset` (the platform's end of the API version the code calls)
# may come: the first or closer, the contract fails; the second or closer, a test warns.
SUNSET_FAILS = dt.timedelta(days=90)
SUNSET_WARNS = dt.timedelta(days=180)


def families(package: str = "pipelinica.connectors") -> dict[str, Path]:
    """The family packages: `_`-prefixed folders of the connectors package that hold code."""
    root = Path(next(iter(importlib.import_module(package).__path__)))
    return {
        f"{package}.{folder.name}": folder
        for folder in sorted(root.iterdir())
        if folder.name.startswith("_")
        and folder.name not in NOT_FAMILIES
        and (folder / "__init__.py").exists()
    }


def check_family(package: str, path: Path) -> list[str]:
    """A family package may import only base, kit and itself: never a connector or another
    family, so a change to one platform cannot reach another's code."""
    return [
        f"{file.relative_to(path)}: imports {module}"
        for file in sorted(path.rglob("*.py"))
        for module in _imported_modules(file)
        if _is_forbidden(module, package, allow_families=False)
    ]


def check_connector(spec: ConnectorSpec, *, today: dt.date | None = None) -> list[str]:
    """Returns every contract problem in one connector. An empty list means it passes.
    `today` (default: today in UTC) dates the `api_sunset` check."""
    problems: list[str] = []
    manifest = spec.manifest
    if manifest.id != spec.path.name:
        problems.append(f"manifest id {manifest.id!r} differs from folder name {spec.path.name!r}")

    if Role.SOURCE in manifest.roles:
        if spec.catalog is None:
            problems.append("sources need a catalog.yaml")
        elif manifest.incremental is not None:
            column = spec.catalog.get(manifest.incremental.date_column)
            if column is None:
                problems.append(
                    f"incremental date_column {manifest.incremental.date_column!r} "
                    "is not in catalog.yaml"
                )
            elif column.type is not FieldType.DATE:
                problems.append(f"incremental date_column {column.name!r} must have type date")
            elif manifest.incremental.periods:
                # Rows longer than a day carry date_start and date_end in its place, which the
                # fields step shows where the locked date is (owner, 2026-11-22).
                levels: list[str | None] = [lv.id for lv in fields.levels(spec.catalog)] or [None]
                loose = [
                    str(level)
                    for level in levels
                    if column.name not in {i.name for i in fields.always(spec.catalog, level)}
                ]
                if loose:
                    problems.append(
                        f"incremental date_column {column.name!r} must be `always: true` at "
                        "every level when rows may cover longer periods "
                        f"(not at {', '.join(loose)})"
                    )
    elif spec.catalog is not None:
        problems.append("catalog.yaml is for sources only")

    auth = manifest.auth
    if auth.kind is AuthKind.OAUTH2 and not auth.provider:
        problems.append("an oauth2 auth block needs a provider")
    if auth.kind is AuthKind.CREDENTIALS and not auth.fields:
        problems.append("a credentials auth block needs its form fields")
    problems += _watch_problems(manifest)
    ending = sunset_soon(manifest, today or dt.datetime.now(dt.UTC).date(), SUNSET_FAILS)
    if ending:
        problems.append(ending)

    cases = spec.path / "tests" / "conformance.py"
    defined = _functions(cases) if cases.exists() else set()
    problems += [
        f"tests/conformance.py must define {role}_case() (pipelinica.connectors.conformance)"
        for role in sorted(manifest.roles)
        if f"{role}_case" not in defined
    ]

    content = spec.path / "content.md"
    if not content.exists() or not content.read_text(encoding="utf-8").strip():
        problems.append("content.md is missing or empty")

    problems += _import_problems(spec)

    try:
        loaded = spec.load()
    except Exception as exc:
        problems.append(f"connector.py failed to import: {exc!r}")
        return problems
    parts: tuple[tuple[Role, object, type], ...] = (
        (Role.SOURCE, loaded.source, Source),
        (Role.DESTINATION, loaded.destination, Destination),
        (Role.TOOLS, loaded.tools, Tools),
    )
    for role, part, base in parts:
        declared = role in manifest.roles
        if declared and part is None:
            problems.append(f"manifest declares {role} but connector.py has no `{role}` object")
        elif part is not None and not declared:
            problems.append(f"connector.py defines `{role}` but the manifest does not declare it")
        elif part is not None:
            problems += _part_problems(role, part, base)
            if auth.kind is AuthKind.CREDENTIALS and (
                getattr(type(part), "check_login", None) is _Part.check_login
            ):
                problems.append(f"`{role}` must override check_login(): the login form's check")
            if not problems:
                problems += _setting_problems(role, part, spec)
    return problems + _watch_hook_problems(manifest, loaded) + _mcp_problems(loaded)


def _mcp_problems(loaded: LoadedConnector) -> list[str]:
    """The MCP's reads and changes: unique names, a description each, parameters that refuse
    unknown keys; a tools connector serves at least one read."""
    problems = []
    named: list[Action[Any] | Read[Any]] = [*loaded.reads, *loaded.actions]
    names = [each.name for each in named]
    repeated = sorted({n for n in names if names.count(n) > 1})
    if repeated:
        problems.append(f"reads and actions repeat names: {repeated}")
    for each in named:
        if not (type(each).__doc__ or "").strip():
            problems.append(f"{each.name!r} needs a docstring: the AI client reads it")
        if not (isinstance(each.params, type) and issubclass(each.params, Params)):
            problems.append(f"{each.name!r}.params must be a kit Params model")
    if loaded.tools is not None and not loaded.reads:
        problems.append("a tools connector needs `reads`: Reporting reads its settings")
    if loaded.tools is not None and not any(
        s.kind is SettingKind.CHOICE and not s.depends_on
        for s in loaded.tools.config_model.settings()
    ):
        problems.append("a tools connector needs an account: a choice setting that depends on none")
    if (loaded.reads or loaded.actions) and loaded.source is None and loaded.tools is None:
        problems.append("reads and actions need a `source` or `tools` for their settings")
    return problems


def sunset_soon(manifest: Manifest, today: dt.date, within: dt.timedelta) -> str:
    """What to do when the platform stops serving the manifest's API version within `within`
    of `today` (`api_sunset`); empty when it doesn't, or announced no end."""
    sunset = manifest.api_sunset
    if sunset is None or sunset - today > within:
        return ""
    when = f"any day from {sunset} (tentative)" if manifest.api_sunset_tentative else f"on {sunset}"
    return f"api_sunset: API {manifest.api_version} stops {when}: move to a newer version"


def _watch_problems(manifest: Manifest) -> list[str]:
    """The manifest says how the weekly API check (`pipelinica fields watch`) learns of the
    platform's changes."""
    watch = manifest.api_watch
    if watch is None:
        return ["manifest.yaml needs an api_watch block (signal: public, live or probe_only)"]
    if watch.signal is WatchSignal.PROBE_ONLY and not watch.why.strip():
        return ["api_watch: probe_only needs a `why`: why no file or endpoint lists the names"]
    return []


def _watch_hook_problems(manifest: Manifest, loaded: LoadedConnector) -> list[str]:
    """A `public` or `live` signal is read by the connector's `api_watch()`; with `probe_only`
    nothing reads one, so there is none."""
    watch = manifest.api_watch
    if watch is None:
        return []
    parts = [p for p in (loaded.source, loaded.destination, loaded.tools) if p is not None]
    implemented = any(_overrides(part, "api_watch") for part in parts)
    probe_only = watch.signal is WatchSignal.PROBE_ONLY
    if probe_only and implemented:
        return ["api_watch: connector.py implements api_watch(), so the signal is public or live"]
    if not probe_only and not implemented:
        return [f"api_watch: signal {watch.signal} needs api_watch() in connector.py"]
    return []


def _overrides(part: object, hook: str) -> bool:
    """Whether the connector's own classes implement the optional hook `hook` (the framework's
    default, if any, doesn't count)."""
    found = getattr(type(part), hook, None)
    defaults = [getattr(base, hook, None) for base in (_Part, Source, Destination)]
    return found is not None and all(found is not default for default in defaults)


def _part_problems(role: Role, part: object, base: type) -> list[str]:
    if not isinstance(part, base):
        return [f"`{role}` must be an instance of {base.__name__}"]
    config_model = getattr(part, "config_model", None)
    if not (isinstance(config_model, type) and issubclass(config_model, ConnectorConfig)):
        return [f"`{role}.config_model` must be a ConnectorConfig subclass"]
    assert isinstance(part, Source | Destination | Tools)
    problems = []
    if part.classify(ConnectorError(ErrorKind.USER_ACTION, "check")) is not ErrorKind.USER_ACTION:
        problems.append(f"`{role}.classify` must keep the kind of a ConnectorError")
    if not isinstance(part.classify(RuntimeError("check")), ErrorKind):
        problems.append(f"`{role}.classify` must return an ErrorKind for any exception")
    for name, value in _state(part, base):
        if isinstance(value, list | dict | set | bytearray):
            problems.append(
                f"`{role}.{name}` is a mutable {type(value).__name__}: the object is shared "
                "between runs, so it must keep no state"
            )
    return problems


def _setting_problems(role: Role, part: object, spec: ConnectorSpec) -> list[str]:
    """The wizard settings must be servable: options for a choice, presets for fields."""
    assert isinstance(part, Source | Destination | Tools)
    problems = []
    earlier: set[str] = set()
    for item in part.config_model.settings():
        where = f"`{role}` setting {item.key!r}"
        if item.kind is SettingKind.CHOICE and type(part).options is _Part.options:
            problems.append(f"{where} is a choice, but `{role}.options` is not implemented")
        if item.kind is SettingKind.FIELDS and not (
            role is Role.SOURCE and spec.catalog is not None and spec.catalog.presets
        ):
            problems.append(f"{where} is a fields setting, but catalog.yaml has no presets")
        elif item.kind is SettingKind.FIELDS and spec.catalog is not None:
            assert not isinstance(part, Tools)  # the branch above refuses fields off a source
            problems += [f"{where}: {p}" for p in _menu_problems(part, item.key, spec.catalog)]
            no_totals = isinstance(part, Source) and type(part).totals is Source.totals
            if probe.metrics(spec.catalog) and no_totals:
                problems.append(f"{where}: implement `totals()` so the probe can classify")
            checks = type(part).check is not _Part.check
            problems += [
                f"{where}: {p}" for p in _verdict_problems(spec, spec.catalog, checks=checks)
            ]
        unknown = sorted(set(item.depends_on) - earlier)
        if unknown:
            problems.append(f"{where} depends on settings not asked before it: {unknown}")
        earlier.add(item.key)
    return problems


def _menu_problems(part: Source[Any] | Destination[Any], key: str, catalog: Catalog) -> list[str]:
    """Every preset is a valid pick at its level, differs from the others and is stored as its
    level's menu groups its fields, and the config model accepts all that each level's menu
    offers and keeps every name of it (docs/field-selection.md)."""
    problems = []
    for preset in catalog.presets:
        level = preset.level or catalog.default_level
        picks = fields.preset_picks(catalog, preset)
        wrong = fields.problems(catalog, level, picks)
        if wrong:
            problems.append(f"preset {preset.name!r}: {' '.join(wrong)}")
        elif fields.stored(catalog, level, picks)[1] != preset.name:
            problems.append(f"preset {preset.name!r} picks the same fields as an earlier one")
        else:
            problems += _preset_groups(part, key, catalog, preset, level)
    levels: list[str | None] = [lv.id for lv in catalog.levels] or [None]
    for level in levels:
        menu = fields.menu(catalog, level)
        offered = [item.name for item in menu]
        if not offered:
            problems.append(f"level {level!r} offers no fields")
            continue
        # The catalog's own groups, as a custom pick stores them: a whole menu that equals a
        # preset would be stored with the preset's groups instead (review, 2026-11-14).
        groups: dict[str, list[str]] = {}
        for item in menu:
            groups.setdefault(item.group, []).append(item.name)
        data: dict[str, Any] = {key: groups}
        if level != catalog.default_level:
            data[fields.LEVEL_KEY] = level
        try:
            part.config_model.model_validate(data)
        except ValidationError as exc:
            refused = [
                str(e.get("msg"))
                for e in exc.errors()
                if e.get("loc") and e["loc"][0] in (key, fields.LEVEL_KEY)
            ]
            if refused:
                problems.append(f"the config refuses level {level!r}'s menu: {refused}")
                continue
        kept = _kept(part.config_model, key, data[key])
        dropped = [name for name in offered if name not in kept]
        if dropped:
            where = f"level {level!r}: " if level else ""
            problems.append(f"{where}the config drops {dropped} (a group it doesn't declare?)")
    return problems


def _preset_groups(
    part: Source[Any] | Destination[Any],
    key: str,
    catalog: Catalog,
    preset: Preset,
    level: str | None,
) -> list[str]:
    """A preset is stored with its own groups (`fields.stored`): each picked field must sit in
    the group the level's menu gives it, an `always` one (which the connector adds by level, in
    the group legacy stored it in) must be the level's, and the config model must keep every
    name, or the pipeline exports other columns than the preset shows (review, 2026-11-19)."""
    where = f"preset {preset.name!r}"
    group_of = {i.name: i.group for i in fields.menu(catalog, level)}
    always = {i.name for i in fields.always(catalog, level)}
    named = [(group, name) for group, names in preset.fields.items() for name in names]
    problems = []
    misfiled = [
        f"{n} (under {g!r}, not {group_of[n]!r})" for g, n in named if group_of.get(n, g) != g
    ]
    if misfiled:
        problems.append(f"{where}: fields in the wrong group: {', '.join(misfiled)}")
    stray = [n for _, n in named if n not in group_of and n not in always]
    if stray:
        problems.append(f"{where}: not fields of level {level!r}: {stray}")
    value = {group: list(names) for group, names in preset.fields.items()}
    try:
        kept = _kept(part.config_model, key, value)
    except ValidationError as exc:
        return [
            *problems,
            f"{where}: the config refuses it: {[e.get('msg') for e in exc.errors()]}",
        ]
    dropped = [n for _, n in named if n not in kept]
    if dropped:
        problems.append(f"{where}: the config drops {dropped} (a group it doesn't declare?)")
    return problems


def _kept(config_model: type[ConnectorConfig], key: str, value: Any) -> set[str]:
    """The names the config model keeps of the fields setting `key` given `value`: a model that
    ignores unknown keys drops a group it doesn't declare without an error. Validates the
    setting alone, as its type and constraints say, since the other settings are missing."""
    adapter: TypeAdapter[Any] = TypeAdapter(config_model.model_fields[key].rebuild_annotation())
    return set(_strings(adapter.dump_python(adapter.validate_python(value), mode="json")))


def _strings(value: Any) -> Iterator[str]:
    """Every string in a dumped value: its own, its items', its mapping's values'."""
    if isinstance(value, str):
        yield value
    elif isinstance(value, Mapping):
        for item in value.values():
            yield from _strings(item)
    elif isinstance(value, list | tuple):
        for item in value:
            yield from _strings(item)


def _verdict_problems(spec: ConnectorSpec, catalog: Catalog, *, checks: bool) -> list[str]:
    """A live menu was probed against the real API at the manifest's version, and the catalog
    agrees with what the platform said about its metrics and ratios (probe.py). As the probe
    itself (cli.py): a source without `check()` has no compatibility to probe (a platform that
    accepts any field, such as Meta's leads), and one without metrics nothing to classify; with
    neither, there is nothing to record."""
    if not checks and not probe.metrics(catalog):
        return []
    path = spec.path / "tests" / probe.FILE
    if not path.exists():
        return [f"tests/{probe.FILE} is missing: run `pipelinica fields probe --write`"]
    recorded = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    version = spec.manifest.api_version
    if checks:
        found = probe.missing(catalog, recorded, version)
    elif recorded.get("api_version") != version:
        found = [f"verdicts are for API {recorded.get('api_version')!r}, not {version!r}"]
    else:
        found = []
    if not found:  # verdicts of this API version: the catalog must agree with them
        found = probe.unclassified(catalog, recorded)
    return [f"{p} (run `pipelinica fields probe --write`)" for p in found]


def _state(part: object, base: type) -> list[tuple[str, object]]:
    """The attributes of `part` and of the connector's own classes (those below `base`)."""
    own = [cls for cls in type(part).__mro__ if issubclass(cls, base) and cls is not base]
    attributes = [(name, value) for cls in own for name, value in vars(cls).items()]
    attributes += list(vars(part).items())
    return [(name, value) for name, value in attributes if not name.startswith("__")]


def _import_problems(spec: ConnectorSpec) -> list[str]:
    """Connector code may import only base, kit, its own package and third-party libraries."""
    problems = []
    for path in sorted(spec.path.rglob("*.py")):
        relative = path.relative_to(spec.path)
        if relative.parts[0] == "tests":
            continue
        for module in _imported_modules(path):
            if _is_forbidden(module, spec.package, allow_families=True):
                problems.append(f"{relative}: imports {module}")
    return problems


def _functions(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    return {node.name for node in tree.body if isinstance(node, ast.FunctionDef)}


def _imported_modules(path: Path) -> list[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    modules = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules += [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            # "from a.b import c" can import the module a.b.c, so check both.
            modules.append(node.module)
            modules += [f"{node.module}.{alias.name}" for alias in node.names]
    return modules


def _is_forbidden(module: str, own_package: str, *, allow_families: bool) -> bool:
    def within(prefix: str) -> bool:
        return module == prefix or module.startswith(prefix + ".")

    if any(within(p) for p in FORBIDDEN_EXTERNAL):
        return True
    if not within("pipelinica"):
        return False
    if module in ("pipelinica", "pipelinica.connectors"):
        return False  # a parent package; the "from X import Y" form is checked as X.Y
    if allow_families and module.startswith("pipelinica.connectors._"):
        return module.split(".")[2] in NOT_FAMILIES
    return not any(within(p) for p in (*ALLOWED_INTERNAL, own_package))
