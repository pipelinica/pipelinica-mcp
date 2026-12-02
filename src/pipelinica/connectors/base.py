"""What every connector implements.

A connector is one folder under ``pipelinica/connectors/`` holding:

- ``manifest.yaml``: the ``Manifest`` (data, not code)
- ``connector.py``: a module-level ``source`` and/or ``destination`` object
- ``catalog.yaml``: the fields a source can export (sources only)
- ``content.md``: website and help copy
- ``tests/``: the connector's own tests

Connectors receive everything they need through ``Ctx``. They never touch Firestore or stored
tokens directly, and never import other connectors.
"""

import ast
import datetime as dt
import fnmatch
import logging
import re
from abc import ABC, abstractmethod
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from enum import StrEnum
from types import TracebackType
from typing import Any, Protocol, Self

import pyarrow as pa
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationInfo,
    field_validator,
    model_validator,
)

from pipelinica.connectors.watch import ApiWatch, WatchCtx


class Role(StrEnum):
    SOURCE = "source"
    DESTINATION = "destination"
    # A platform AI clients read and change through the MCP only (its `reads` and `actions`),
    # never a pipeline's side: Google Tag Manager (docs/mcp.md, decision 13).
    TOOLS = "tools"


class AuthKind(StrEnum):
    OAUTH2 = "oauth2"
    CREDENTIALS = "credentials"


class CredentialField(BaseModel):
    """One input of a login form (`auth.kind: credentials`)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    key: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    label: str = Field(min_length=1)
    secret: bool = False
    # Shown under the label: where the customer finds the value (an API key's page).
    help: str = ""


class AuthSpec(BaseModel):
    """How a customer connects the platform: the manifest's `auth` block. `auth: oauth2` alone
    is accepted for test manifests; the contract tests require the rest."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    kind: AuthKind
    # oauth2: the provider whose flow the web app runs (google, meta, tiktok, ...) and the scopes
    # to request, as the provider writes them.
    provider: str | None = None
    scopes: tuple[str, ...] = ()
    # oauth2 (Google, Meta, LinkedIn): the scopes AI clients' changes need beyond `scopes`, asked
    # only when the person allows changes on a connection (incremental authorization,
    # docs/mcp.md section 11), so a connection for reports never asks them.
    edit_scopes: tuple[str, ...] = ()
    # credentials: the form's inputs, stored as the access's `access` map.
    fields: tuple[CredentialField, ...] = ()
    # credentials: the key of the field whose value is the connection's `access_id` (legacy's:
    # the login). Never a secret one: the access id shows on pages. None: the login check
    # returns it (`Login.access_id`; one ChatGPT Ads key reaches one ad account, its id).
    access_id: str | None = None

    @model_validator(mode="before")
    @classmethod
    def _kind_alone(cls, value: Any) -> Any:
        return {"kind": value} if isinstance(value, str) else value

    @model_validator(mode="after")
    def _fits_the_kind(self) -> Self:
        if self.kind is AuthKind.OAUTH2 and (self.fields or self.access_id):
            raise ValueError("an oauth2 auth block has no form fields")
        if self.kind is AuthKind.CREDENTIALS and (self.provider or self.scopes or self.edit_scopes):
            raise ValueError("a credentials auth block has no provider or scopes")
        if self.edit_scopes and self.provider not in ("google", "meta", "linkedin"):
            raise ValueError(
                "edit_scopes are asked through Google's, Meta's or LinkedIn's own authorization"
            )
        if self.access_id is not None and not any(
            f.key == self.access_id and not f.secret for f in self.fields
        ):
            raise ValueError("access_id must name one of the form's fields that is not secret")
        return self


class Period(StrEnum):
    """The time one row covers (owner, 2026-11-21): a day by default, or, as an advanced
    option, a week (Monday to Sunday), a calendar month, a calendar year, or the pipeline's whole
    range (its first day to its last day, else to today: one row). The platform counts a longer
    period as a whole, so its per-row values (reach, users) are right for the period. A row is
    dated by its period's first day. A range has no calendar: its window is its one period."""

    DAY = "day"
    WEEK = "week"
    MONTH = "month"
    YEAR = "year"
    RANGE = "range"

    def start_of(self, day: dt.date) -> dt.date:
        """The first day of the period that holds `day` (a range: the day itself)."""
        if self is Period.WEEK:
            return day - dt.timedelta(days=day.weekday())
        if self is Period.MONTH:
            return day.replace(day=1)
        if self is Period.YEAR:
            return day.replace(month=1, day=1)
        return day

    def after(self, day: dt.date) -> dt.date:
        """The first day of the period after the one that holds `day` (a range: the next day;
        a range's window is one period, `Window.periods`)."""
        start = self.start_of(day)
        if self is Period.WEEK:
            return start + dt.timedelta(days=7)
        if self is Period.MONTH:
            return (start + dt.timedelta(days=32)).replace(day=1)
        if self is Period.YEAR:
            return start.replace(year=start.year + 1)
        return start + dt.timedelta(days=1)


# The source step's key for a period other than the day (absent: a day).
PERIOD_KEY = "period"


def period_of(step_data: Mapping[str, Any]) -> Period:
    """The time a row covers, from a source's step data (absent: a day)."""
    raw = step_data.get(PERIOD_KEY)
    if raw is None:
        return Period.DAY
    try:
        return Period(str(raw))
    except ValueError:
        raise ConnectorError(ErrorKind.BUG, f"invalid period {raw!r}") from None


class IncrementalSpec(BaseModel):
    """How an incremental source reloads data (see docs/domain-rules.md, incremental loads)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    date_column: str = Field(min_length=1)
    restatement_days: int = Field(default=30, ge=0)
    # The earliest day a run may fetch, counted back from today. None: no cap.
    max_history_days: int | None = Field(default=None, ge=1)
    # The longer periods a row may cover (`Window.period`), which the wizard offers beside the
    # day: only those the platform counts as a whole, never days added up.
    periods: tuple[Period, ...] = ()
    # The longest whole range (`Period.RANGE`) one request may count, in days. None: no limit.
    max_range_days: int | None = Field(default=None, ge=1)

    @field_validator("periods")
    @classmethod
    def _longer_periods(cls, value: tuple[Period, ...]) -> tuple[Period, ...]:
        if Period.DAY in value or len(set(value)) != len(value):
            raise ValueError("periods lists each longer period once, never the day")
        return value


class WatchSignal(StrEnum):
    """Where the weekly API check (`pipelinica fields watch`) learns of the platform's API
    changes: new, deprecated and removed names, version sunsets."""

    PUBLIC = "public"  # a file or endpoint anyone can read lists the names (a spec, a proto)
    LIVE = "live"  # an endpoint that needs a connection lists them (Google Ads' field service)
    PROBE_ONLY = "probe_only"  # nothing lists them: only the probe, asking the live API, can tell


class WatchSpec(BaseModel):
    """The manifest's `api_watch` block. `public` and `live` need the connector's
    `api_watch()`; the contract tests check both ways."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    signal: WatchSignal
    # For `probe_only`: why no file or endpoint lists the names.
    why: str = ""


class Manifest(BaseModel):
    """The contents of ``manifest.yaml``."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    # Equals the legacy platform key (for example ``facebook_ads``): Firestore documents use it.
    id: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    name: str = Field(min_length=1)
    roles: frozenset[Role] = Field(min_length=1)
    auth: AuthSpec
    api_version: str = Field(min_length=1)
    # When the platform stops serving this API version, if announced (a month alone: its day 1).
    api_sunset: dt.date | None = None
    # True when the platform says the version may stop any day of `api_sunset`'s month.
    api_sunset_tentative: bool = False
    # How the weekly API check learns of changes. Optional here for test manifests; the contract
    # tests require it of every connector.
    api_watch: WatchSpec | None = None
    # Omitted for sources that are fully replaced on every run.
    incremental: IncrementalSpec | None = None
    # The Secret Manager secret holding the platform app's settings as a JSON object (OAuth
    # client id and secret, app id). The engine passes it to the connector as `ctx.app_config`.
    app_config_secret: str | None = Field(default=None, pattern=r"^[A-Za-z0-9_-]{1,255}$")
    # False: AI clients can't read this source through the MCP (docs/mcp.md), though pipelines can.
    mcp: bool = True

    @model_validator(mode="after")
    def _incremental_only_for_sources(self) -> Self:
        if self.incremental is not None and Role.SOURCE not in self.roles:
            raise ValueError("incremental applies to sources only")
        return self

    @model_validator(mode="after")
    def _tools_alone(self) -> Self:
        if Role.TOOLS in self.roles and (len(self.roles) > 1 or not self.mcp):
            raise ValueError("a tools connector is for the MCP only: no other role, mcp true")
        return self

    @model_validator(mode="after")
    def _tentative_needs_a_date(self) -> Self:
        if self.api_sunset_tentative and self.api_sunset is None:
            raise ValueError("api_sunset_tentative needs an api_sunset")
        return self


class FieldType(StrEnum):
    STRING = "string"
    INTEGER = "integer"
    NUMBER = "number"
    BOOLEAN = "boolean"
    DATE = "date"
    DATETIME = "datetime"

    def arrow_type(self) -> pa.DataType:
        return _ARROW_TYPES[self]()


_ARROW_TYPES = {
    FieldType.STRING: pa.string,
    FieldType.INTEGER: pa.int64,
    FieldType.NUMBER: pa.float64,
    FieldType.BOOLEAN: pa.bool_,
    FieldType.DATE: pa.date32,
    FieldType.DATETIME: lambda: pa.timestamp("us", tz="UTC"),
}


class FieldKind(StrEnum):
    DIMENSION = "dimension"
    METRIC = "metric"


class _Changes(BaseModel):
    """What absorbs a platform's API changes (docs/field-selection.md): our name is the
    customer's column and what pipelines store, so it never changes."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    # The platform's name, when it differs from ours (the platform renamed it).
    api_name: str = ""
    # Why it is no longer offered, when the platform deprecated it. Pipelines that picked it
    # keep it as long as the platform serves it.
    deprecated: str = ""


class _Pickable(_Changes):
    """How the field picker (docs/field-selection.md) shows a field."""

    # Shown to the customer; defaults to the name in words.
    label: str = ""
    # Defaults to the type's: numbers are metrics, the rest dimensions.
    kind: FieldKind | None = None
    # The `schema_fields` key the field is stored under (Facebook's `fields` or `breakdowns`).
    group: str = Field(default="fields", pattern=r"^[a-z][a-z0-9_]*$")
    # The catalog's levels the field can be picked at; empty: every level.
    levels: tuple[str, ...] = ()
    # False for a metric whose rows can't be summed (reach, frequency): the picker says so, and
    # a missing value is unknown, not 0.
    additive: bool = True
    # Shown first. The fields step then shows the rest under a heading per `category` (owner,
    # 2026-11-21; empty: "Other dimensions" or "Other metrics"). A level with no popular field
    # shows all.
    popular: bool = False
    category: str = ""
    # The longest range one request may count it over, in days (Google's unique users: 92), for
    # one row of the whole range (`Period.RANGE`); None: the source's `max_range_days` alone.
    max_range_days: int | None = Field(default=None, ge=1)


class CatalogField(_Pickable):
    name: str = Field(min_length=1)
    type: FieldType
    description: str = ""
    # In every row, never picked (`date`).
    always: bool = False


class DynamicField(_Pickable):
    """Fields whose names are only known at run time, such as one column per conversion type.
    With `requested_as`, that name is what the customer picks."""

    # A regular expression the whole field name must match.
    pattern: str = Field(min_length=1)
    type: FieldType
    description: str = ""
    # The field to request from the platform to get these columns (Facebook's `actions`).
    requested_as: str | None = None
    # What ends each column's name (`lead.actions`: `actions`). Defaults to the pattern's when it
    # is `.+\.SUFFIX`; None for any other pattern.
    suffix: str | None = Field(default=None, pattern=r"^[A-Za-z0-9_]+$", validate_default=True)

    @field_validator("pattern")
    @classmethod
    def _compiles(cls, value: str) -> str:
        try:
            re.compile(value)
        except re.error as exc:
            raise ValueError(f"invalid pattern {value!r}: {exc}") from None
        return value

    @field_validator("suffix")
    @classmethod
    def _suffix_of_the_pattern(cls, value: str | None, info: ValidationInfo) -> str | None:
        pattern = info.data.get("pattern")
        shown = _SUFFIXED.fullmatch(pattern) if isinstance(pattern, str) else None
        if shown is None:
            return value
        if value is not None and value != shown[1]:
            raise ValueError(f"suffix {value!r} differs from the pattern's {shown[1]!r}")
        return shown[1]


# A dynamic pattern of the usual shape, `.+\.SUFFIX`: any name, a dot, then the suffix.
_SUFFIXED = re.compile(r"\.\+\\\.([A-Za-z0-9_]+)")


class Excluded(BaseModel):
    """A name the platform's API offers that we deliberately don't offer (`excluded:`), so the
    weekly API check doesn't report it as new."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    # An fnmatch glob over the platform's names, in the notation of `api_name` (`metrics.*_rate`).
    name: str = Field(min_length=1)
    why: str = Field(min_length=1)
    # The catalog's levels it applies to; empty: every level.
    levels: tuple[str, ...] = ()

    def matches(self, name: str, levels: Sequence[str]) -> bool:
        """Whether a platform name, offered at `levels` (empty: every level), is excluded."""
        shared = not self.levels or not levels or bool(set(self.levels) & set(levels))
        return shared and fnmatch.fnmatchcase(name, self.name)


class Preset(BaseModel):
    """A named set of fields the customer starts from in the wizard (legacy
    `data_schemas/schemas`)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    name: str = Field(min_length=1)
    # Stored as the pipeline's `schema_fields`: group (`fields`, `breakdowns`, `metrics`, ...)
    # -> field names, in the order requested.
    fields: dict[str, tuple[str, ...]] = Field(min_length=1)
    # The level it belongs to; None: the catalog's default level.
    level: str | None = None


class Level(_Changes):
    """A report type: what one row is (an ad, a campaign, a keyword)."""

    id: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    name: str = Field(min_length=1)


class DerivedField(_Changes):
    """A ratio the platform computes from other metrics (CTR, CPC, ROAS). It is never exported:
    a ratio of rows can't be added up. The picker shows it with its formula and the fields to
    export instead (docs/field-selection.md); a Looker Studio connector could make it a
    calculated field. `api_name` is the platform's own metric the formula must reproduce:
    `pipelinica fields probe` compares them (connectors/classify.py)."""

    name: str = Field(pattern=r"^[a-z][a-z0-9_]*$")
    label: str = Field(min_length=1)
    # Arithmetic (+ - * /, numbers, parentheses) over additive metrics of the catalog, a dynamic
    # field's columns (`purchase.values`) included. Each name stands for its column's sum over
    # the rows, so the ratio is right for any rows.
    formula: str = Field(min_length=1)
    description: str = ""

    @field_validator("formula")
    @classmethod
    def _arithmetic(cls, value: str) -> str:
        formula_names(value)
        return value

    @property
    def inputs(self) -> tuple[str, ...]:
        return formula_names(self.formula)


_FORMULA_TOKEN = re.compile(
    r"\s*(?:(?P<name>[A-Za-z_][A-Za-z0-9_.]*)|(?P<number>\d+(?:\.\d+)?)|(?P<op>[-+*/()]))\s*"
)
_ARITHMETIC = (
    ast.Expression, ast.BinOp, ast.UnaryOp, ast.Add, ast.Sub, ast.Mult, ast.Div, ast.USub,
    ast.UAdd, ast.Name, ast.Load, ast.Constant,
)  # fmt: skip


def formula_names(formula: str) -> tuple[str, ...]:
    """The field names a derived formula uses, in order. Raises ValueError unless it is
    arithmetic over names and numbers."""
    return _formula(formula)[1]


def evaluate(formula: str, values: Mapping[str, float | None]) -> float | None:
    """A derived formula's value, each name standing for its value in `values`; None when a
    name has none or a divisor is 0. Never runs code: only the arithmetic `formula_names`
    accepts is computed."""
    tree, names = _formula(formula)
    numbers = [values.get(name) for name in names]

    def value(node: ast.AST) -> float | None:
        if isinstance(node, ast.Constant):
            return float(node.value) if isinstance(node.value, int | float) else None
        if isinstance(node, ast.Name):
            return numbers[int(node.id[1:])]
        if isinstance(node, ast.UnaryOp):
            operand = value(node.operand)
            return (
                None
                if operand is None
                else (-operand if isinstance(node.op, ast.USub) else operand)
            )
        assert isinstance(node, ast.BinOp)
        left, right = value(node.left), value(node.right)
        if left is None or right is None:
            return None
        if isinstance(node.op, ast.Add):
            return left + right
        if isinstance(node.op, ast.Sub):
            return left - right
        if isinstance(node.op, ast.Mult):
            return left * right
        return left / right if right else None

    return value(tree.body)


def _formula(formula: str) -> tuple[ast.Expression, tuple[str, ...]]:
    names: list[str] = []
    python: list[str] = []
    at = 0
    while at < len(formula):
        token = _FORMULA_TOKEN.match(formula, at)
        if token is None:
            raise ValueError(f"formula {formula!r}: unexpected {formula[at : at + 12]!r}")
        at = token.end()
        name = token["name"]
        if name:
            names += [name] if name not in names else []
            python.append(f"_{names.index(name)}")
        else:
            python.append(token["number"] or token["op"])
    try:
        tree = ast.parse(" ".join(python), mode="eval")
    except SyntaxError:
        raise ValueError(f"formula {formula!r} is not arithmetic") from None
    if not all(isinstance(node, _ARITHMETIC) for node in ast.walk(tree)):
        raise ValueError(f"formula {formula!r} is not arithmetic")
    if not names:
        raise ValueError(f"formula {formula!r} uses no field")
    return tree, tuple(names)


class Catalog(BaseModel):
    """The contents of ``catalog.yaml``: every field a source can export, its levels and its
    presets.

    With `levels`, the customer picks one first (the first is the default: legacy pipelines have
    no level) and fields from its menu; a level other than the default is stored as the source's
    `level` setting. A `discovered` catalog lists no fields: the columns are found at run time (a
    sheet's header row, a table's schema), each typed with one of the `FieldType`s.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    fields: tuple[CatalogField, ...] = ()
    dynamic: tuple[DynamicField, ...] = ()
    levels: tuple[Level, ...] = ()
    presets: tuple[Preset, ...] = ()
    derived: tuple[DerivedField, ...] = ()
    # Names the platform's API offers that we deliberately don't offer, each with the reason.
    excluded: tuple[Excluded, ...] = ()
    discovered: bool = False
    # The most metrics one report takes (GA4: 10), which the picker holds to (owner,
    # 2026-11-22); None: no limit but MAX_FIELDS.
    max_metrics: int | None = Field(default=None, ge=1)
    # The most dimensions one report takes (GA4: 9), the date every row has among them (or a
    # longer row's week, month or year; none in one row of the whole range), which the picker
    # holds to (owner, 2026-11-22); None: no limit but MAX_FIELDS.
    max_dimensions: int | None = Field(default=None, ge=2)

    @model_validator(mode="after")
    def _fields_or_discovered(self) -> Self:
        if self.discovered and (self.fields or self.dynamic or self.presets):
            raise ValueError("a discovered catalog lists no fields, dynamic fields or presets")
        if not self.discovered and not self.fields:
            raise ValueError("a catalog needs fields, or `discovered: true`")
        return self

    @model_validator(mode="after")
    def _unique_names(self) -> Self:
        names = [f.name for f in self.fields]
        _no_repeats("field names", names)
        preset_names = [p.name for p in self.presets]
        if len(set(preset_names)) != len(preset_names):
            raise ValueError("duplicate preset names")
        requestable = set(names) | {d.requested_as for d in self.dynamic if d.requested_as}
        for preset in self.presets:
            unknown = [n for group in preset.fields.values() for n in group if n not in requestable]
            if unknown:
                raise ValueError(f"preset {preset.name!r}: fields not in the catalog: {unknown}")
        return self

    @model_validator(mode="after")
    def _known_levels(self) -> Self:
        ids = [level.id for level in self.levels]
        if len(set(ids)) != len(ids):
            raise ValueError("duplicate level ids")
        items: list[CatalogField | DynamicField] = [*self.fields, *self.dynamic]
        for item in items:
            unknown = sorted(set(item.levels) - set(ids))
            if unknown:
                raise ValueError(f"{_name(item)!r}: unknown levels {unknown}")
        for preset in self.presets:
            if preset.level is not None and preset.level not in ids:
                raise ValueError(f"preset {preset.name!r}: unknown level {preset.level!r}")
        for excluded in self.excluded:
            unknown = sorted(set(excluded.levels) - set(ids))
            if unknown:
                raise ValueError(f"excluded {excluded.name!r}: unknown levels {unknown}")
        return self

    @model_validator(mode="after")
    def _one_entry_per_name(self) -> Self:
        """Lookups take the first entry that matches, so a second entry with the same name to
        pick, column suffix, platform name or label would be ignored or shown twice."""
        requested = [d.requested_as for d in self.dynamic if d.requested_as]
        _no_repeats("requested_as", requested)
        taken = sorted({f.name for f in self.fields} & set(requested))
        if taken:
            raise ValueError(f"requested_as taken by a field: {taken}")
        _no_repeats("suffixes", [d.suffix for d in self.dynamic if d.suffix])
        levels: list[str | None] = [lv.id for lv in self.levels] or [None]
        for level in levels:
            where = f"level {level!r}: " if level else ""
            here = [(n, item) for n, item in _requestable(self) if _at(item, level)]
            _no_repeats("platform names", [item.api_name or n for n, item in here], where)
            offered = [n for n, item in here if not item.deprecated and not _always(item)]
            _no_repeats("labels", [self.label_of(n) for n in offered], where)
        return self

    @model_validator(mode="after")
    def _excluded_not_offered(self) -> Self:
        """A platform name is either the catalog's or excluded, never both."""
        offered = [(item.api_name or name, item.levels) for name, item in _requestable(self)]
        for excluded in self.excluded:
            matched = [name for name, levels in offered if excluded.matches(name, levels)]
            if matched:
                raise ValueError(f"excluded {excluded.name!r} matches catalog names: {matched}")
        return self

    @model_validator(mode="after")
    def _derived_from_metrics(self) -> Self:
        taken = {f.name for f in self.fields} | {d.requested_as for d in self.dynamic}
        names = [d.name for d in self.derived]
        clashes = sorted({n for n in names if names.count(n) > 1 or n in taken})
        if clashes:
            raise ValueError(f"derived names taken: {clashes}")
        for derived in self.derived:
            wrong = [n for n in derived.inputs if self.export_of(n) is None]
            if wrong:
                raise ValueError(f"derived {derived.name!r}: not additive metrics: {wrong}")
        return self

    @property
    def default_level(self) -> str | None:
        return self.levels[0].id if self.levels else None

    def get(self, name: str) -> CatalogField | None:
        return self._index().fixed.get(name)

    def label_of(self, name: str) -> str:
        """What the customer reads for a field (or for a dynamic field's `requested_as`)."""
        item = self._pickable(name)
        return (item.label if item else "") or name.replace("_", " ").capitalize()

    def api_name_of(self, name: str) -> str:
        """The platform's name for a field or a dynamic field's `requested_as`."""
        item = self._pickable(name)
        return (item.api_name if item else "") or name

    def level_api_name(self, level: str) -> str:
        """The platform's name for a level (a level's id may also be a field's name: Google
        Ads' `keyword` level and `keyword` field)."""
        found = self._index().levels.get(level)
        return (found.api_name if found else "") or level

    def export_of(self, column: str) -> str | None:
        """The field to pick to export `column` when it is an additive number: the column's own
        name, or a dynamic column's `requested_as` (`purchase.values`: `action_values`)."""
        fixed = self.get(column)
        if fixed is not None:
            return fixed.name if not fixed.always and _summable(fixed) else None
        dynamic = self._index().dynamic_of(column)
        return dynamic.requested_as if dynamic is not None and _summable(dynamic) else None

    def _pickable(self, name: str) -> CatalogField | DynamicField | None:
        index = self._index()
        return index.fixed.get(name) or index.requested.get(name)

    def type_of(self, name: str) -> FieldType | None:
        """The type of a fixed field, else of the first dynamic pattern the name matches."""
        index = self._index()
        found = index.fixed.get(name) or index.dynamic_of(name)
        return found.type if found is not None else None

    def arrow_schema(self, names: list[str]) -> pa.Schema:
        """The Arrow schema for the given fields, in the given order."""
        types = {n: self.type_of(n) for n in names}
        missing = [n for n, t in types.items() if t is None]
        if missing:
            raise KeyError(f"not in the catalog: {missing}")
        return pa.schema([(n, t.arrow_type()) for n, t in types.items() if t is not None])

    def _index(self) -> "_Index":
        """The entries by name, built on first use: a run looks a column up for every value.
        Rebuilt for a copy whose entries changed (`model_copy` keeps the original's)."""
        index = self.__dict__.get("_by_name")
        if not isinstance(index, _Index) or not index.covers(self):
            index = _Index(self)
            self.__dict__["_by_name"] = index  # not a field: equality and dumps ignore it
        return index


# How many column names a catalog remembers the dynamic entry of. A source's columns are few (one
# per action type and dynamic field): the limit only bounds memory against made-up names.
_MATCHES_KEPT = 10_000


class _Index:
    """A catalog's entries by name, the first entry winning as in the catalog's order."""

    def __init__(self, catalog: Catalog) -> None:
        self.built_from = (catalog.fields, catalog.dynamic, catalog.levels)
        self.fixed: dict[str, CatalogField] = {}
        for item in catalog.fields:
            self.fixed.setdefault(item.name, item)
        self.requested: dict[str, DynamicField] = {}
        for dynamic in catalog.dynamic:
            if dynamic.requested_as:
                self.requested.setdefault(dynamic.requested_as, dynamic)
        self.levels: dict[str, Level] = {}
        for level in catalog.levels:
            self.levels.setdefault(level.id, level)
        self.patterns = tuple((re.compile(d.pattern), d) for d in catalog.dynamic)
        # Column name -> the first dynamic entry whose pattern matches the whole name.
        self.matched: dict[str, DynamicField | None] = {}

    def covers(self, catalog: Catalog) -> bool:
        fields, dynamic, levels = self.built_from
        return fields is catalog.fields and dynamic is catalog.dynamic and levels is catalog.levels

    def dynamic_of(self, column: str) -> DynamicField | None:
        if column in self.matched:
            return self.matched[column]
        found = next((d for pattern, d in self.patterns if pattern.fullmatch(column)), None)
        if len(self.matched) < _MATCHES_KEPT:
            self.matched[column] = found
        return found


def _requestable(catalog: Catalog) -> list[tuple[str, CatalogField | DynamicField]]:
    """Every entry a request can name, with the name the customer picks (or that is always
    there): each field and each dynamic field's `requested_as`."""
    found: list[tuple[str, CatalogField | DynamicField]] = [(f.name, f) for f in catalog.fields]
    found += [(d.requested_as, d) for d in catalog.dynamic if d.requested_as]
    return found


def _at(item: CatalogField | DynamicField, level: str | None) -> bool:
    """Whether the entry can be picked at `level` (None: a catalog without levels)."""
    return not item.levels or level in item.levels


def _always(item: CatalogField | DynamicField) -> bool:
    return isinstance(item, CatalogField) and item.always


def _no_repeats(what: str, values: Sequence[str], where: str = "") -> None:
    repeated = sorted(value for value, count in Counter(values).items() if count > 1)
    if repeated:
        raise ValueError(f"{where}duplicate {what}: {repeated}")


def _summable(item: CatalogField | DynamicField) -> bool:
    """An additive metric: a number whose rows add up (a numeric field is a metric unless its
    `kind` says otherwise)."""
    numeric = item.type in (FieldType.INTEGER, FieldType.NUMBER)
    return numeric and item.additive and (item.kind or FieldKind.METRIC) is FieldKind.METRIC


def _name(item: CatalogField | DynamicField) -> str:
    return item.name if isinstance(item, CatalogField) else item.pattern


@dataclass(frozen=True)
class Window:
    """An inclusive range of whole days, asked as one row per `period` (and object): per day,
    or per longer period, each counted by the platform as a whole and dated by its first day.
    A longer period's window starts on a period's first day; its last period may end early
    (today's, still going). `replaces`: the run's write replaces everything stored (a first
    load, or a destination without a usable last day), so a day the source leaves out is lost;
    else it merges by date, and a day left out keeps its stored rows."""

    start: dt.date
    end: dt.date
    period: Period = Period.DAY
    replaces: bool = False

    def __post_init__(self) -> None:
        if self.start > self.end:
            raise ValueError(f"window starts after it ends: {self.start} > {self.end}")
        if self.period.start_of(self.start) != self.start:
            raise ValueError(f"a {self.period} window can't start on {self.start}")

    @property
    def days(self) -> int:
        return (self.end - self.start).days + 1

    def periods(self) -> list["Window"]:
        """The window's periods, oldest first, each a window of its own (a range: itself)."""
        if self.period is Period.RANGE:
            return [self]
        found = []
        start = self.start
        while start <= self.end:
            end = min(self.period.after(start) - dt.timedelta(days=1), self.end)
            found.append(Window(start, end, self.period))
            start = end + dt.timedelta(days=1)
        return found


def check_window(chosen: Mapping[str, Any], day: dt.date) -> Window:
    """The window a check asks, as a run asks it: the period that holds `day` (the last day the
    platform has), or a whole range from the step's `start_date` to its `end_date` (else to
    `day`): the wizard asks the fields after the dates (owner, 2026-11-21). A range not begun by
    `day` asks `day` alone, in the range's shape."""
    period = period_of(chosen)
    if period is not Period.RANGE:
        return Window(period.start_of(day), day, period)
    first, last = _iso_day(chosen.get("start_date")), _iso_day(chosen.get("end_date"))
    end = day if last is None else min(last, day)
    if first is None or first > end:
        return Window(day, day, period)
    return Window(first, end, period)


def _iso_day(raw: Any) -> dt.date | None:
    try:
        return dt.date.fromisoformat(str(raw)[:10]) if raw else None
    except ValueError:
        return None


class ErrorKind(StrEnum):
    """What the engine does with a failed run."""

    RETRYABLE = "retryable"  # transient (network, 5xx, timeout): retry soon
    RATE_LIMITED = "rate_limited"  # quota hit: retry later
    USER_ACTION = "user_action"  # the customer must act (reconnect, permissions): tell them
    BUG = "bug"  # anything else: a defect to investigate


class ConnectorError(Exception):
    """An error a connector has already classified."""

    def __init__(
        self,
        kind: ErrorKind,
        message: str,
        *,
        user_message: str | None = None,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message)
        self.kind = kind
        # Short, actionable text shown to the customer (logs page and error email).
        self.user_message = user_message
        # Seconds the platform asked us to wait, if it said.
        self.retry_after = retry_after


class Ctx(Protocol):
    """What the engine hands a connector for one run."""

    @property
    def credentials(self) -> Mapping[str, Any]:
        """The stored access payload for this pipeline's connection."""
        ...

    @property
    def logger(self) -> logging.Logger: ...

    @property
    def app_config(self) -> Mapping[str, Any]:
        """The platform app's own settings and secrets (OAuth client id and secret, app id)."""
        ...

    def save_credentials(self, credentials: Mapping[str, Any]) -> None:
        """Stores a refreshed access payload in place of the current one."""
        ...

    def save_config(self, updates: Mapping[str, Any]) -> None:
        """Stores destination settings now, before the write becomes visible (for example an id
        the write created). Keys are the destination's ``step_data`` keys, as in
        ``WriteResult.config_updates``. Raises if it cannot store them (a pipeline deleted
        meanwhile is not an error: nothing is stored); a source cannot use it."""
        ...

    def remaining_seconds(self) -> float:
        """Time left before the run's deadline. Long waits must end before it."""
        ...


class SettingKind(StrEnum):
    # One row from the connector's `options()`: its id is stored under the field's key, its
    # label under `label_key` and its `stored` settings under their own keys.
    CHOICE = "choice"
    # The source's fields, picked from its catalog's menu (docs/field-selection.md), starting
    # from a preset: stored under the key as `schema_fields`, the preset's name (or "Custom")
    # under `label_key`, a level other than the default under `level`.
    FIELDS = "fields"
    # Typed by the customer; the config model validates it.
    TEXT = "text"


@dataclass(frozen=True)
class Setting:
    """A pipeline setting the wizard asks for (see `setting`)."""

    key: str
    label: str
    kind: SettingKind
    label_key: str | None = None
    # Settings whose chosen values `options()` needs (a dataset list needs the project).
    depends_on: tuple[str, ...] = ()
    help: str = ""
    required: bool = True


def setting(
    label: str,
    kind: SettingKind,
    *,
    label_key: str | None = None,
    depends_on: tuple[str, ...] = (),
    help: str = "",
) -> dict[str, Any]:
    """Marks a config field as a setting the wizard asks for: pass it as the field's
    `json_schema_extra`. The wizard asks settings in field order."""
    return {
        "setting": {
            "label": label,
            "kind": str(kind),
            "label_key": label_key,
            "depends_on": list(depends_on),
            "help": help,
        }
    }


@dataclass(frozen=True)
class Option:
    """One row a `choice` setting offers."""

    id: str
    label: str
    # More settings the choice decides, stored with it (the manager account a Google Ads
    # client account is reached through).
    stored: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class Login:
    """What a login check learned from the platform. `access_id`: the connection's key when the
    form doesn't ask for it (the manifest names no `access_id` field). `name`: the account's
    name where the access id is a code people don't read (ChatGPT Ads' `adacct_…`), shown as
    the connection's name over its id."""

    access_id: str = ""
    name: str = ""


class ConnectorConfig(BaseModel):
    """Base for a connector's pipeline settings.

    Field names are the legacy ``step_data`` keys, so pipeline documents keep their shape.
    Unknown keys are ignored, including tokens that legacy copied into pipeline documents.
    Fields marked with `setting(...)` are the ones the wizard asks for.
    """

    model_config = ConfigDict(extra="ignore", frozen=True)

    @classmethod
    def settings(cls) -> list[Setting]:
        """The settings the wizard asks for, in field order."""
        found = []
        for key, info in cls.model_fields.items():
            extra = info.json_schema_extra
            meta = extra.get("setting") if isinstance(extra, dict) else None
            if not isinstance(meta, dict):
                continue
            found.append(
                Setting(
                    key=key,
                    label=str(meta["label"]),
                    kind=SettingKind(str(meta["kind"])),
                    label_key=meta.get("label_key"),  # type: ignore[arg-type]
                    depends_on=tuple(meta.get("depends_on") or ()),  # type: ignore[arg-type]
                    help=str(meta.get("help") or ""),
                    required=info.is_required(),
                )
            )
        return found


class _Part[ConfigT: ConnectorConfig](ABC):
    config_model: type[ConfigT]
    _sealed = False

    def seal(self) -> None:
        """Makes this object read-only. The engine shares one object between its worker
        threads, so anything a run stored on it would reach other customers' runs. The registry
        seals every connector object it loads."""
        object.__setattr__(self, "_sealed", True)

    def __setattr__(self, name: str, value: Any) -> None:
        self._refuse_when_sealed(name)
        super().__setattr__(name, value)

    def __delattr__(self, name: str) -> None:
        self._refuse_when_sealed(name)
        super().__delattr__(name)

    def _refuse_when_sealed(self, name: str) -> None:
        if self._sealed:
            raise AttributeError(
                f"{type(self).__name__} is shared between runs: keep per-run state off it "
                f"(it tried to set {name!r})"
            )

    def parse_config(self, step_data: Mapping[str, Any]) -> ConfigT:
        """Builds the typed settings from a pipeline document's ``step_data``."""
        return self.config_model.model_validate(dict(step_data))

    def options(self, key: str, chosen: Mapping[str, Any], ctx: Ctx) -> list[Option]:
        """The rows the `choice` setting `key` offers. `chosen` holds the settings picked
        before it (its `depends_on`). Override it when the config has a `choice` setting."""
        raise ConnectorError(ErrorKind.BUG, f"{type(self).__name__} offers no options for {key!r}")

    def check(self, key: str, chosen: Mapping[str, Any], ctx: Ctx) -> Mapping[str, Any]:
        """Checks the answer to the `text` setting `key` with the platform, once the config
        model accepts it; `chosen` holds it and the settings answered before it. Returns more
        settings to store with it (the name the platform knows it by). Raises a ConnectorError
        whose `user_message` says what to change: a spreadsheet the connection can't open, a
        name already taken. Override it when a typed answer can be wrong in ways only the
        platform knows."""
        return {}

    def check_login(self, ctx: Ctx) -> Login | None:
        """Asks the platform whether the login typed into the connection form
        (`ctx.credentials`, keyed by the manifest's `auth.fields`) works, before the web app
        stores it. Raises a ConnectorError whose `user_message` says what is wrong. A connector
        whose manifest has `auth.kind: credentials` must override it. Returns what the platform
        said about the account (`Login`), required when the manifest names no `access_id`."""
        raise ConnectorError(ErrorKind.BUG, f"{type(self).__name__} cannot check a login")

    def classify(self, exc: Exception) -> ErrorKind:
        """Maps an exception from this connector to an ``ErrorKind``.

        Override it to recognise the platform's own errors (auth, permissions, quota).
        """
        return exc.kind if isinstance(exc, ConnectorError) else ErrorKind.BUG

    # The probe's and the API watch's hooks (connectors/probe.py, connectors/watch.py).

    def api_watch(self, ctx: WatchCtx) -> ApiWatch:
        """What the platform says about its own API now, for the weekly check (`pipelinica fields
        watch`): its names, levels, version dates and dated notes, from a public file or
        endpoint (`kit/signals.py` reads the common formats), or with a staging connection.
        Implement it when the manifest's `api_watch.signal` is `public` or `live`; left alone
        (it raises), the manifest says `probe_only` and why."""
        raise NotImplementedError(f"{type(self).__name__} has no api_watch()")


class FieldsRefused(ConnectorError):
    """The platform refused the fields asked for (a name it doesn't know at the level, two it
    won't combine), not the connection or the account. Raise it from `check()` so `pipelinica
    fields probe` records a verdict on the fields and stops on anything else (an expired token
    must not become hundreds of refused fields), and so the wizard's alert on fields the picker
    allowed (docs/runbook.md, "Alerts") fires for the fields only. The wizard shows its
    `user_message`."""

    def __init__(self, message: str, *, user_message: str | None = None) -> None:
        super().__init__(ErrorKind.USER_ACTION, message, user_message=user_message)


class Source[ConfigT: ConnectorConfig](_Part[ConfigT]):
    """Reads rows from a platform."""

    def trial_base(self, key: str, level: str | None, name: str, ctx: Ctx) -> list[str] | None:
        """The picks (names on the level's menu) a probe trial adds the menu field `name` to at
        `level` (`pipelinica fields probe`); None: the level's first preset. Override it when
        the platform takes `name` only beside other fields than that preset's: a compatible
        metric for a Google Ads segment, an audience base for a TikTok audience-only field."""
        return None

    def trial_settings(
        self, key: str, level: str | None, names: Sequence[str], ctx: Ctx
    ) -> Mapping[str, Any]:
        """Step data a probe trial of `names` adds to the pipeline's (default: none): the shape
        the wizard allows them in, such as a longer period for fields a platform refuses per
        day (TikTok's interest categories)."""
        return {}

    @abstractmethod
    def fetch(self, config: ConfigT, window: Window | None, ctx: Ctx) -> Iterator[pa.RecordBatch]:
        """Yields the rows as Arrow record batches whose columns are catalog fields.

        ``window`` is None for sources that are fully replaced on every run. Batches may differ
        in their columns when the catalog has dynamic fields. A window whose ``period`` is
        longer than the day (only one of the manifest's ``incremental.periods``) asks one row
        per period instead of per day, dated by the period's first day in the date column and
        counted by the platform for the whole period, never days added up (the engine checks
        the dates).
        """

    def totals(
        self, config: ConfigT, names: Sequence[str], window: Window, ctx: Ctx, *, daily: bool
    ) -> list[dict[str, str | float | None]]:
        """The whole account's values for `window`, as the platform gives them (numbers as text
        keep their precision): one row per day when `daily`, else one row. `names` are catalog
        metrics, in the units the source exports (a dynamic field's `requested_as` gives every
        column the platform has, such as `lead.actions`), and the platform's own ratios that
        `derived:` entries reproduce (their `api_name`). Only `pipelinica fields probe` calls
        it, to classify the menu (connectors/classify.py); override it to make the source's
        metrics classifiable."""
        raise NotImplementedError(f"{type(self).__name__} has no totals()")

    def compatible(
        self,
        key: str,
        level: str | None,
        chosen: Sequence[str],
        answered: Mapping[str, Any],
        ctx: Ctx,
    ) -> frozenset[str]:
        """The names on `level`'s menu (of the fields setting `key`) that the platform says
        can't be added to the names in `chosen`: the picker greys them out. `answered` holds the
        settings answered before (the account or property it asks about); `ctx` is the one
        `check()` gets. Override it when the platform says which fields combine (GA4's
        checkCompatibility), keeping what it read in a module-level cache (this object is shared
        and keeps no state); `check()` still has the last word. An answer it can't get is no
        answer: return nothing rather than raise."""
        return frozenset()

    def note(
        self, key: str, level: str | None, chosen: Sequence[str], answered: Mapping[str, Any]
    ) -> str:
        """One sentence the picker shows under the menu about what the platform will give for
        the names in `chosen`, without an ask ("" for none): a field it leaves empty in some
        rows (Facebook's Reach with breakdowns, older than 13 months). Never raise."""
        return ""


@dataclass(frozen=True)
class ReplaceAll:
    """Replace everything in the destination with the new rows."""


@dataclass(frozen=True)
class MergeByDate:
    """Replace the stored rows of every ``date_column`` value present in the new rows.

    Stored rows of other dates stay. A date the new rows don't contain is never deleted, so a
    source that returns nothing for a day cannot wipe that day (legacy behaviour in Sheets and
    BigQuery).
    """

    date_column: str


type WriteMode = ReplaceAll | MergeByDate


@dataclass(frozen=True)
class Target:
    """The place a destination writes. No two pipelines may share a `key`: each would replace
    the other's rows. `name` says it to the customer, for example 'table "ads"'."""

    key: str
    name: str


@dataclass(frozen=True)
class WriteResult:
    """What a committed write reports back to the engine."""

    rows: int
    """Rows now stored by this pipeline (for a merge: kept plus new)."""
    config_updates: Mapping[str, Any] = field(default_factory=dict)
    """Settings to store back under the destination's step_data keys (for example an id the
    destination created)."""
    location: str = ""
    """Where the rows went, for run logs: for example 'sheet "Ads" (id: 42)'."""


class WriteTransaction(ABC):
    """One atomic write: nothing becomes visible in the destination before ``commit``.

    Used as a context manager, it aborts when the block raises.
    """

    @abstractmethod
    def append(self, batch: pa.RecordBatch) -> None: ...

    @abstractmethod
    def commit(self) -> WriteResult:
        """Makes every appended row visible at once."""

    @abstractmethod
    def abort(self) -> None:
        """Discards everything appended. Must be safe to call more than once."""

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        if exc is not None:
            self.abort()


class Tools[ConfigT: ConnectorConfig](_Part[ConfigT]):
    """A platform the MCP reads and changes with the connector's `reads` and `actions` only
    (`Role.TOOLS`): its settings (the account first, then what depends on it) and their
    `options()`, as a source's, so list_options and the AI access page's accounts serve it the
    same way. No rows: pipelines never offer it."""


class Destination[ConfigT: ConnectorConfig](_Part[ConfigT]):
    """Writes rows into a platform."""

    def target(self, config: ConfigT) -> Target | None:
        """Where `config` writes, for the wizard's rule that no two pipelines write to one place
        (it compares every pipeline's). None: no such rule for this platform."""
        return None

    @abstractmethod
    def last_loaded_date(self, config: ConfigT, date_column: str, ctx: Ctx) -> dt.date | None:
        """The latest ``date_column`` value already stored, or None when there is no usable one.

        None means the next write replaces everything (the engine uses ``ReplaceAll`` and
        starts at the pipeline's start date): return it whenever the stored rows cannot be
        trusted to be a complete history up to that date."""

    @abstractmethod
    def begin(self, config: ConfigT, mode: WriteMode, ctx: Ctx) -> WriteTransaction:
        """Starts an atomic write.

        Appended batches may differ in their columns (a source can add dynamic fields as it
        goes): a column missing from a batch is empty for that batch's rows.
        """
