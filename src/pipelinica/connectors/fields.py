"""The field picker's rules, from a source's catalog alone (docs/field-selection.md): the menu
at a level and how it is laid out, what is wrong with a selection, and how it is stored. Whether
fields work together is the platform's to say, through the connector's `check()`; here are only
the menu and our own limits, so the wizard and a future Looker Studio connector share them."""

import re
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass

from pipelinica.connectors.base import (
    Catalog,
    CatalogField,
    DynamicField,
    FieldKind,
    FieldType,
    Level,
    Period,
    Preset,
)

MAX_FIELDS = 100
CUSTOM = "Custom"
# The source setting a level other than the catalog's default is stored under.
LEVEL_KEY = "level"
# The headings of the fields step for fields without a category (owner, 2026-11-21: the popular
# fields first, then a heading per category).
OTHER = {FieldKind.DIMENSION: "Other dimensions", FieldKind.METRIC: "Other metrics"}
_SHOWN = 5  # names quoted in one message


@dataclass(frozen=True)
class Item:
    """One field of the menu."""

    name: str
    label: str
    kind: FieldKind
    group: str
    description: str
    additive: bool
    popular: bool = False
    category: str = ""


@dataclass(frozen=True)
class Section:
    """Fields under one category heading of the fields step."""

    title: str
    items: tuple[Item, ...]


@dataclass(frozen=True)
class Sections:
    """A level's menu as the picker lays it out: the popular fields, shown first, and the rest
    under a heading per category (owner, 2026-11-21)."""

    popular: tuple[Item, ...]
    more: tuple[Section, ...]


@dataclass(frozen=True)
class Calculated:
    """A ratio the picker shows but doesn't export (CTR, CPC): how to compute it from fields the
    customer can export."""

    name: str
    label: str
    formula: str  # `SUM(clicks) / SUM(impressions) * 100`: our column names, each summed
    export: tuple[str, ...]  # the labels of the fields it needs
    description: str


def menu(catalog: Catalog, level: str | None) -> list[Item]:
    """The fields a customer can pick at `level` (None for a catalog without levels), in
    catalog order; deprecated ones are not offered."""
    return [
        item
        for item, field in _items(catalog)
        if not field.deprecated and (not field.levels or level in field.levels)
    ]


def always(catalog: Catalog, level: str | None) -> list[Item]:
    """The fields every row has at `level` (the date), never picked: the picker shows them
    ticked and locked."""
    return [
        _item(catalog, field, field.name)
        for field in catalog.fields
        if field.always and not field.deprecated and (not field.levels or level in field.levels)
    ]


def sections(catalog: Catalog, level: str | None) -> Sections:
    """The level's menu split in two (owner, 2026-11-14): its popular fields, then the rest in
    sections by category, in catalog order, with the fields that have none in "Other
    dimensions" and "Other metrics" last. A level without a popular field shows its whole menu
    at once (a small catalog, a new connector)."""
    items = menu(catalog, level)
    if not any(item.popular for item in items):
        return Sections(popular=tuple(items), more=())
    grouped: dict[str, list[Item]] = {}
    for item in items:
        if not item.popular:
            grouped.setdefault(item.category or OTHER[item.kind], []).append(item)
    others = list(OTHER.values())
    titles = [t for t in grouped if t not in others] + [t for t in others if t in grouped]
    return Sections(
        popular=tuple(item for item in items if item.popular),
        more=tuple(Section(title, tuple(grouped[title])) for title in titles),
    )


def calculated(catalog: Catalog, level: str | None) -> list[Calculated]:
    """The catalog's derived ratios whose fields are all on the level's menu (deprecated ones
    are not offered)."""
    offered = {item.name: item.label for item in menu(catalog, level)}
    found = []
    for derived in catalog.derived:
        export = list(dict.fromkeys(str(catalog.export_of(name)) for name in derived.inputs))
        if not derived.deprecated and all(name in offered for name in export):
            found.append(
                Calculated(
                    name=derived.name,
                    label=derived.label,
                    formula=_summed(derived.formula),
                    export=tuple(offered[name] for name in export),
                    description=derived.description,
                )
            )
    return found


def levels(catalog: Catalog) -> list[Level]:
    """The levels offered: all but the deprecated ones."""
    return [level for level in catalog.levels if not level.deprecated]


def presets(catalog: Catalog, level: str | None) -> list[Preset]:
    return [p for p in catalog.presets if (p.level or catalog.default_level) == level]


def preset_picks(catalog: Catalog, preset: Preset) -> list[str]:
    """The preset's fields as the customer picks them: all but the `always` ones, which every
    row has anyway."""
    always = {f.name for f in catalog.fields if f.always}
    return [n for names in preset.fields.values() for n in names if n not in always]


def problems(
    catalog: Catalog, level: str | None, names: Sequence[str], period: Period = Period.DAY
) -> list[str]:
    """What is wrong with picking `names` at `level` for rows of `period`, for the customer;
    empty when nothing is. The order of `names` and repeated names never change the verdict."""
    ids = {lv.id: lv.name for lv in levels(catalog)}
    if level not in ids and not (level is None and not catalog.levels):
        return ["Choose a report type."]
    picked = list(dict.fromkeys(names))
    if not picked:
        return ["Choose at least one field."]
    if len(picked) > MAX_FIELDS:
        return [f"Choose at most {MAX_FIELDS} fields."]
    offered = {item.name for item in menu(catalog, level)}
    known = {item.name: field for item, field in _items(catalog)}
    kinds = {item.name: item.kind for item, _ in _items(catalog)}
    for kind, most in limits(catalog, level, period).items():
        if sum(1 for n in picked if kinds.get(n) is kind) > most:
            unit = kind.value if most == 1 else f"{kind.value}s"
            besides = (
                " besides the date"
                if kind is FieldKind.DIMENSION and dated(catalog, level, period)
                else ""
            )
            return [
                f"Choose at most {most} {unit}{besides}: the platform gives no more in one report."
            ]
    found = []
    unknown = [n for n in picked if n not in known]
    if unknown:
        found.append(f"Unknown fields: {_listed(unknown)}.")
    gone = [catalog.label_of(n) for n in picked if n in known and known[n].deprecated]
    if gone:
        found.append(f"No longer offered by the platform: {_listed(gone)}.")
    elsewhere = [
        catalog.label_of(n)
        for n in picked
        if n in known and not known[n].deprecated and n not in offered
    ]
    if elsewhere:
        found.append(f"Not available for {ids[str(level)]}: {_listed(elsewhere)}.")
    return found


def dated(catalog: Catalog, level: str | None, period: Period = Period.DAY) -> int:
    """The dimensions every row has at `level` that a report counts (the date, or a longer row's
    week, month or year); none in one row of the whole range, which has no date dimension."""
    if period is Period.RANGE:
        return 0
    return sum(1 for item in always(catalog, level) if item.kind is FieldKind.DIMENSION)


def limits(
    catalog: Catalog, level: str | None, period: Period = Period.DAY
) -> dict[FieldKind, int]:
    """The most fields of each kind the customer may pick for one report (owner, 2026-11-22):
    the catalog's `max_metrics`, and its `max_dimensions` less those every row has (`dated`)."""
    found: dict[FieldKind, int] = {}
    if catalog.max_metrics is not None:
        found[FieldKind.METRIC] = catalog.max_metrics
    if catalog.max_dimensions is not None:
        found[FieldKind.DIMENSION] = max(0, catalog.max_dimensions - dated(catalog, level, period))
    return found


def full(
    catalog: Catalog, level: str | None, ticked: Collection[str], period: Period = Period.DAY
) -> dict[FieldKind, int]:
    """The kinds whose ticked fields reach their limit (`limits`), each with its limit."""
    kinds = {item.name: item.kind for item in menu(catalog, level)}
    picked = {name for name in ticked if name in kinds}
    return {
        kind: most
        for kind, most in limits(catalog, level, period).items()
        if sum(1 for name in picked if kinds[name] is kind) >= most
    }


def capped(
    catalog: Catalog, level: str | None, ticked: Collection[str], period: Period = Period.DAY
) -> frozenset[str]:
    """The fields the picker disables at the limits: every unticked one of a kind that is
    `full`."""
    kinds = full(catalog, level, ticked, period)
    return frozenset(
        item.name for item in menu(catalog, level) if item.kind in kinds and item.name not in ticked
    )


def stored(
    catalog: Catalog, level: str | None, names: Sequence[str]
) -> tuple[dict[str, list[str]], str]:
    """`schema_fields` and `schema_name` for a selection without problems: a preset of the
    level when the names are exactly its fields (stored as the preset has them), else every
    group of the level's menu in menu order, named "Custom"."""
    picked = set(names)
    for preset in presets(catalog, level):
        if set(preset_picks(catalog, preset)) == picked:
            return {group: list(n) for group, n in preset.fields.items()}, preset.name
    groups: dict[str, list[str]] = {}
    for item in menu(catalog, level):
        groups.setdefault(item.group, [])
        if item.name in picked:
            groups[item.group].append(item.name)
    return groups, CUSTOM


def too_long(catalog: Catalog, level: str | None, days: int | None) -> dict[str, int]:
    """The menu's fields one row can't count over `days` days, each with its `max_range_days`;
    for a range to today (None), which outgrows any limit, every field that has one."""
    by_name = {item.name: field for item, field in _items(catalog)}
    return {
        item.name: most
        for item in menu(catalog, level)
        if (most := by_name[item.name].max_range_days) is not None and (days is None or days > most)
    }


def range_limit(catalog: Catalog, names: Iterable[str]) -> tuple[int, str] | None:
    """The fewest days one request may count the picked `names` over as one row (a field's
    `max_range_days`), with that field's label; None when no picked field has a limit."""
    by_name = {item.name: (item, field) for item, field in _items(catalog)}
    limits = [
        (field.max_range_days, item.label)
        for name in names
        if (pair := by_name.get(name)) is not None
        for item, field in [pair]
        if field.max_range_days is not None
    ]
    return min(limits, default=None)


def picks(schema_fields: Mapping[str, Iterable[str]]) -> list[str]:
    """The field names of a stored `schema_fields`, in order."""
    return [n for names in schema_fields.values() for n in names]


def _items(catalog: Catalog) -> list[tuple[Item, CatalogField | DynamicField]]:
    """Every pickable field, deprecated ones too."""
    found: dict[str, tuple[Item, CatalogField | DynamicField]] = {}
    for field in catalog.fields:
        if not field.always:
            found.setdefault(field.name, (_item(catalog, field, field.name), field))
    for dynamic in catalog.dynamic:
        name = dynamic.requested_as
        if name:
            found.setdefault(name, (_item(catalog, dynamic, name), dynamic))
    return list(found.values())


def _item(catalog: Catalog, field: CatalogField | DynamicField, name: str) -> Item:
    numeric = field.type in (FieldType.INTEGER, FieldType.NUMBER)
    return Item(
        name=name,
        label=catalog.label_of(name),
        kind=field.kind or (FieldKind.METRIC if numeric else FieldKind.DIMENSION),
        group=field.group,
        description=field.description,
        additive=field.additive,
        popular=field.popular,
        category=field.category,
    )


def _summed(formula: str) -> str:
    """Each column summed first, then the ratio: right over any rows, unlike an average of the
    rows' own ratios."""
    return re.sub(r"[A-Za-z_][A-Za-z0-9_.]*", lambda name: f"SUM({name[0]})", formula)


def _listed(names: Sequence[str]) -> str:
    shown = ", ".join(names[:_SHOWN])
    return shown if len(names) <= _SHOWN else f"{shown} and {len(names) - _SHOWN} more"
