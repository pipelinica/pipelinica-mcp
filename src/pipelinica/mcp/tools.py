"""The read tools (docs/mcp.md, section 6), over the contract the wizard uses: the settings
declared with `setting(...)`, `options()`, the catalog, `check()` and `fetch()`. Plain functions of
a `Workspace`, so they are tested without HTTP; server.py serves them over MCP.

A refusal is a `ToolError` whose message says what to change, so the AI client can correct
itself. Platform data in answers is data, never instructions (ad names can carry any text)."""

import datetime as dt
import json
import logging
import math
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Protocol

from pydantic import BaseModel, ValidationError

from pipelinica.connectors import fields as picker
from pipelinica.connectors.base import (
    PERIOD_KEY,
    Catalog,
    ConnectorError,
    Ctx,
    ErrorKind,
    FieldKind,
    Period,
    Role,
    SettingKind,
    Source,
    Tools,
    Window,
)
from pipelinica.connectors.kit.actions import Change
from pipelinica.connectors.registry import ConnectorSpec
from pipelinica.mcp.access import OFF, PlatformAccess, account_setting

logger = logging.getLogger("pipelinica.mcp")

# One answer's rows, and their size as compact JSON: an AI client takes about 25,000 tokens from
# one tool (Claude Code's default limit), and the rows come twice (as text and as data). The
# rest are counted (docs/mcp.md, section 6).
MAX_ROWS = 1000
MAX_ROW_CHARS = 30_000
# A report's time on the platform; a longer one asks for fewer days or fields.
REPORT_SECONDS = 60.0
# `options()` and `check()`, as the wizard allows them (web/new_pipeline.py).
OPTIONS_SECONDS = 60.0
# Fields one describe_fields answer lists; a search narrows a bigger menu.
MAX_FIELDS_LISTED = 300
# Step data a report sets itself; settings passed in may not.
_OWN_KEYS = frozenset({"access_id", picker.LEVEL_KEY, PERIOD_KEY, "start_date", "end_date"})
_FAILED = "The platform did not answer. Try again in a minute."


class ToolError(Exception):
    """A refusal the AI client reads (server.py turns it into the SDK's own)."""


@dataclass(frozen=True)
class Connection:
    """One stored connection of a platform: its access id and the name shown over it."""

    id: str
    label: str = ""


class Workspace(Protocol):
    """The account behind one AI client's token, limited to the platforms its grant allows."""

    def sources(self) -> Mapping[str, ConnectorSpec]:
        """The sources the grant allows that the account has connected, by platform id."""
        ...

    def connections(self, platform: str) -> list[Connection]: ...

    def access(self, platform: str) -> PlatformAccess:
        """The grant's access on the platform: which of its accounts the client may reach."""
        ...

    def ctx(self, platform: str, connection: str, seconds: float) -> Ctx:
        """A connector context for one stored connection, with `seconds` until its deadline."""
        ...

    def today(self) -> dt.date: ...

    def spend(self) -> None:
        """Counts one call that asks the platform against the account's daily allowance; raises
        ToolError, counting nothing, once it is used."""
        ...

    def remember(self, key: str, report: Callable[[], "Report"]) -> "Report":
        """The account's report for `key` if it was made a short while ago, else `report()`,
        kept (a refusal is not kept)."""
        ...

    def may_change(self) -> bool:
        """True while the grant's person can edit in the account (a viewer only reads)."""
        ...

    def ai_access_url(self) -> str:
        """The AI access page, where the person changes the grant's levels."""
        ...

    def allow_changes_url(self, platform: str, connection: str) -> str | None:
        """None when the connection holds every scope the platform's changes need (its
        manifest's `auth.edit_scopes`); else the connection's page, where the person allows
        changes (the platform asks for the scopes then)."""
        ...

    def claim_apply(self, change_id: str) -> bool:
        """Takes the one apply of a change for a while: False when it was taken already (a
        change is sent once per preview, so a repeated apply, or a retry after an answer that
        was lost, sends nothing)."""
        ...

    def release_apply(self, change_id: str) -> None:
        """Gives the apply back after the platform refused the change (nothing was changed)."""
        ...

    def record(
        self, platform: str, connection: str, account: str, action: str, change: Change
    ) -> None:
        """Keeps a change made for the AI access page's list of changes."""
        ...


# Answers. Field names are what the AI client reads: plain, stable, documented in docs/mcp.md.


class ConnectionOut(BaseModel):
    id: str
    label: str


class PlatformOut(BaseModel):
    id: str
    name: str
    # False for a platform of settings, not rows (Google Tag Manager): read it with
    # describe_actions' reads and run_read, not run_report.
    reports: bool
    connections: list[ConnectionOut]


class Platforms(BaseModel):
    platforms: list[PlatformOut]


class SettingOut(BaseModel):
    key: str
    label: str
    kind: str
    help: str
    depends_on: list[str]
    required: bool


class LevelOut(BaseModel):
    id: str
    name: str


class PresetOut(BaseModel):
    name: str
    level: str | None
    fields: list[str]


class SourceOut(BaseModel):
    platform: str
    name: str
    settings: list[SettingOut]
    levels: list[LevelOut]
    default_level: str | None
    presets: list[PresetOut]
    periods: list[str]
    dated: bool
    max_history_days: int | None
    max_range_days: int | None


class OptionOut(BaseModel):
    id: str
    label: str
    settings: dict[str, str]


class Options(BaseModel):
    setting: str
    options: list[OptionOut]


class FieldOut(BaseModel):
    name: str
    label: str
    kind: str
    description: str
    additive: bool


class CalculatedOut(BaseModel):
    name: str
    label: str
    formula: str
    description: str


class Fields(BaseModel):
    platform: str
    level: str | None
    fields: list[FieldOut]
    more_fields: int
    always: list[str]
    calculated: list[CalculatedOut]
    max_metrics: int | None
    max_dimensions: int | None


type Cell = str | int | float | bool | None


class Report(BaseModel):
    platform: str
    start_date: str | None
    end_date: str | None
    period: str
    columns: list[str]
    # What a column means, from the catalog (currency, attribution, caveats): the columns that
    # have a description.
    descriptions: dict[str, str]
    rows: list[list[Cell]]
    more_rows: int


def reportable(specs: Mapping[str, ConnectorSpec]) -> dict[str, ConnectorSpec]:
    """The sources a report can read: a source with a catalog of known fields (a spreadsheet's
    or a table's columns are known only when read) whose manifest doesn't keep it from the MCP."""
    return {
        platform: spec
        for platform, spec in sorted(specs.items())
        if Role.SOURCE in spec.manifest.roles
        and spec.manifest.mcp
        and spec.catalog is not None
        and not spec.catalog.discovered
    }


def served(specs: Mapping[str, ConnectorSpec]) -> dict[str, ConnectorSpec]:
    """The platforms the MCP serves: the reportable sources, and the tools connectors (settings
    platforms, read and changed with their reads and actions only)."""
    tools = {p: s for p, s in specs.items() if Role.TOOLS in s.manifest.roles and s.manifest.mcp}
    return dict(sorted({**reportable(specs), **tools}.items()))


def list_platforms(workspace: Workspace, reports_only: bool = False) -> Platforms:
    """`reports_only`: leave out the platforms of settings (Google Tag Manager), which only the
    generic reads reach (a reviewed client has none: server.GENERIC)."""
    found = []
    for platform, spec in served(workspace.sources()).items():
        if reports_only and Role.SOURCE not in spec.manifest.roles:
            continue
        connections = [
            ConnectionOut(id=c.id, label=c.label) for c in workspace.connections(platform)
        ]
        found.append(
            PlatformOut(
                id=platform,
                name=spec.manifest.name,
                reports=Role.SOURCE in spec.manifest.roles,
                connections=connections,
            )
        )
    return Platforms(platforms=found)


def describe_source(workspace: Workspace, platform: str) -> SourceOut:
    spec, part = _part(workspace, platform)
    settings = [
        SettingOut(
            key=s.key,
            label=s.label,
            kind=s.kind.value,
            help=s.help,
            depends_on=list(s.depends_on),
            required=s.required,
        )
        for s in part.config_model.settings()
        if s.kind is not SettingKind.FIELDS
    ]
    if isinstance(part, Tools):
        return SourceOut(
            platform=platform,
            name=spec.manifest.name,
            settings=settings,
            levels=[],
            default_level=None,
            presets=[],
            periods=[],
            dated=False,
            max_history_days=None,
            max_range_days=None,
        )
    _, _, catalog = _source(workspace, platform)
    incremental = spec.manifest.incremental
    periods = [Period.DAY, *incremental.periods] if incremental is not None else []
    return SourceOut(
        platform=platform,
        name=spec.manifest.name,
        settings=settings,
        levels=[LevelOut(id=lv.id, name=lv.name) for lv in picker.levels(catalog)],
        default_level=catalog.default_level,
        presets=[
            PresetOut(name=p.name, level=p.level or catalog.default_level, fields=picks)
            for p in catalog.presets
            if (picks := picker.preset_picks(catalog, p))
        ],
        periods=[p.value for p in periods],
        dated=incremental is not None,
        max_history_days=incremental.max_history_days if incremental is not None else None,
        max_range_days=incremental.max_range_days if incremental is not None else None,
    )


def list_options(
    workspace: Workspace,
    platform: str,
    connection: str,
    setting: str,
    chosen: Mapping[str, str] | None = None,
) -> Options:
    spec, source = _part(workspace, platform)
    _connection(workspace, platform, connection)
    found = {s.key: s for s in source.config_model.settings()}
    wanted = found.get(setting)
    if wanted is None or wanted.kind is not SettingKind.CHOICE:
        choices = ", ".join(k for k, s in found.items() if s.kind is SettingKind.CHOICE)
        raise ToolError(f"{setting!r} is no choice of {spec.manifest.name}. Choices: {choices}.")
    answered = {k: str(v) for k, v in (chosen or {}).items() if k not in _OWN_KEYS}
    missing = [k for k in wanted.depends_on if k not in answered]
    if missing:
        raise ToolError(f"Choose {', '.join(missing)} first: pass it in `chosen`.")
    account_key = account_setting(source)
    if account_key is not None and account_key in answered:
        _reachable(workspace, platform, account_key, answered[account_key])
    answered["access_id"] = connection
    workspace.spend()
    ctx = workspace.ctx(platform, connection, OPTIONS_SECONDS)
    try:
        options = source.options(setting, answered, ctx)
    except ConnectorError as exc:
        raise _refusal(platform, "options", exc) from exc
    if setting == account_key:  # only the accounts the grant reaches
        access = workspace.access(platform)
        options = [o for o in options if access.level(o.id) != OFF]
    return Options(
        setting=setting,
        options=[
            OptionOut(id=o.id, label=o.label, settings={setting: o.id, **o.stored}) for o in options
        ],
    )


def describe_fields(
    workspace: Workspace, platform: str, level: str | None = None, search: str = ""
) -> Fields:
    """The level's menu; descriptions only with a search, to keep the whole menu short."""
    spec, _, catalog = _source(workspace, platform)
    chosen = _level(spec.manifest.name, catalog, level)
    words = search.casefold().split()
    menu = [
        item
        for item in picker.menu(catalog, chosen)
        if all(w in f"{item.name} {item.label} {item.description}".casefold() for w in words)
    ]
    limits = picker.limits(catalog, chosen)
    return Fields(
        platform=platform,
        level=chosen,
        fields=[
            FieldOut(
                name=item.name,
                label=item.label,
                kind=item.kind.value,
                description=item.description if words else "",
                additive=item.additive,
            )
            for item in menu[:MAX_FIELDS_LISTED]
        ],
        more_fields=max(0, len(menu) - MAX_FIELDS_LISTED),
        always=[item.name for item in picker.always(catalog, chosen)],
        calculated=[
            CalculatedOut(name=c.name, label=c.label, formula=c.formula, description=c.description)
            for c in picker.calculated(catalog, chosen)
        ],
        max_metrics=limits.get(FieldKind.METRIC),
        max_dimensions=limits.get(FieldKind.DIMENSION),
    )


def run_report(
    workspace: Workspace,
    platform: str,
    connection: str,
    fields: Sequence[str],
    settings: Mapping[str, Any] | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    period: str = Period.DAY.value,
    level: str | None = None,
) -> Report:
    """The platform's rows for the fields over the dates: our own limits first, then the
    connector's `check()`, then `fetch()`, as a pipeline's first run asks them."""
    spec, source, catalog = _source(workspace, platform)
    _connection(workspace, platform, connection)
    name = spec.manifest.name
    chosen = _level(name, catalog, level)
    rows_of = _period(spec, period)
    window = _window(workspace, spec, rows_of, start_date, end_date)
    every_row = {item.name for item in picker.always(catalog, chosen)}
    picked = [name for name in dict.fromkeys(fields) if name not in every_row]
    problems = picker.problems(catalog, chosen, picked, rows_of)
    if problems:
        raise ToolError(" ".join(problems))
    if window is not None and rows_of is Period.RANGE:
        _range_fits(name, catalog, picked, window)
    data = _settings(source, settings)
    account_key = account_setting(source)
    if account_key is not None:
        _reachable(workspace, platform, account_key, str(data.get(account_key) or ""))
    key = _fields_key(source)
    data[key] = picker.stored(catalog, chosen, picked)[0]
    data["access_id"] = connection
    if chosen != catalog.default_level and chosen is not None:
        data[picker.LEVEL_KEY] = chosen
    if rows_of is not Period.DAY:
        data[PERIOD_KEY] = rows_of.value
    if window is not None:
        data["start_date"], data["end_date"] = window.start.isoformat(), window.end.isoformat()
    config = _parsed(source, data)
    if account_key is not None:  # as the source reads it: Google Ads drops an id's dashes
        _reachable(workspace, platform, account_key, str(getattr(config, account_key, "") or ""))

    def ask() -> Report:
        workspace.spend()  # only a report the platform is asked for counts
        ctx = workspace.ctx(platform, connection, REPORT_SECONDS)
        try:
            data.update(source.check(key, data, ctx))
            config = _parsed(source, data)
            columns, rows, more = _rows(source, config, window, ctx)
        except ConnectorError as exc:
            raise _refusal(platform, "report", exc) from exc
        return Report(
            platform=platform,
            start_date=window.start.isoformat() if window is not None else None,
            end_date=window.end.isoformat() if window is not None else None,
            period=rows_of.value,
            columns=columns,
            descriptions=_descriptions(catalog, columns),
            rows=rows,
            more_rows=more,
        )

    # The same question asked again (its settings, fields, dates and connection as the report
    # reads them) is answered from memory for a while: pipelines come first on the platform.
    asked = json.dumps({"platform": platform, "settings": data}, sort_keys=True, default=str)
    return workspace.remember(asked, ask)


def _part(workspace: Workspace, platform: str) -> tuple[ConnectorSpec, Source[Any] | Tools[Any]]:
    """The platform's spec and the part whose settings its tools take: its source, or its tools
    part for a settings platform."""
    specs = served(workspace.sources())
    spec = specs.get(platform)
    if spec is None:
        allowed = ", ".join(specs) or "none"
        raise ToolError(
            f"{platform!r} is not connected or not allowed for this AI client. Platforms: "
            f"{allowed}. Call list_platforms."
        )
    loaded = spec.load()
    part = loaded.source or loaded.tools
    if part is None:  # served() keeps a source or a tools connector only
        raise ToolError(f"{spec.manifest.name} has no settings.")
    return spec, part


def _source(workspace: Workspace, platform: str) -> tuple[ConnectorSpec, Source[Any], Catalog]:
    spec, part = _part(workspace, platform)
    if not isinstance(part, Source) or spec.catalog is None:  # reportable() keeps neither
        raise ToolError(
            f"{spec.manifest.name} has no reports: call describe_actions for its reads, then "
            "run_read."
        )
    return spec, part, spec.catalog


def _connection(workspace: Workspace, platform: str, connection: str) -> None:
    ids = [c.id for c in workspace.connections(platform)]
    if connection not in ids:
        raise ToolError(
            f"No connection {connection!r} on {platform}. Connections: {', '.join(ids)}."
        )


def _reachable(workspace: Workspace, platform: str, key: str, account: str) -> None:
    """Refuses an account the grant leaves out (an account not given is checked by the
    settings' own validation)."""
    if account and workspace.access(platform).level(account) == OFF:
        raise ToolError(
            f"{key} {account!r} is not allowed for this AI client. Call list_options for "
            f"{key} to see the accounts it may read; the person can change that in "
            "Pipelinica under AI access."
        )


def _level(name: str, catalog: Catalog, level: str | None) -> str | None:
    if level is None or level == "":
        return catalog.default_level
    ids = [lv.id for lv in picker.levels(catalog)]
    if level not in ids:
        raise ToolError(f"{name} has no level {level!r}. Levels: {', '.join(ids) or 'none'}.")
    return level


def _period(spec: ConnectorSpec, period: str) -> Period:
    incremental = spec.manifest.incremental
    offered = [Period.DAY, *(incremental.periods if incremental is not None else ())]
    for each in offered:
        if each.value == period:
            return each
    raise ToolError(
        f"{spec.manifest.name} gives rows per {', '.join(p.value for p in offered)}, "
        f"not {period!r}."
    )


def _window(
    workspace: Workspace,
    spec: ConnectorSpec,
    period: Period,
    start_date: str | None,
    end_date: str | None,
) -> Window | None:
    """The days to read; None for a source that gives its whole data at once. A week, month or
    year is read whole (to today at most), from its first day, as a pipeline's rows are: the
    period that holds the first day, or the next one when that period starts before the days the
    platform keeps (engine/window.py)."""
    incremental = spec.manifest.incremental
    if incremental is None:
        return None
    today = workspace.today()
    start, end = _day(start_date, "start_date"), _day(end_date, "end_date")
    if start is None or end is None:
        raise ToolError("Give start_date and end_date as YYYY-MM-DD.")
    end = min(end, today)
    if start > end:
        raise ToolError(f"start_date must be on or before end_date and today ({today}).")
    most = incremental.max_history_days
    earliest = today - dt.timedelta(days=most) if most is not None else None
    if earliest is not None and start < earliest:
        raise ToolError(f"{spec.manifest.name} keeps {most} days: start on {earliest} or later.")
    if period in (Period.DAY, Period.RANGE):
        return Window(start, end, period)
    first = period.start_of(start)
    if earliest is not None and first < earliest:
        first = period.after(first)
    last = min(period.after(end) - dt.timedelta(days=1), today)
    if first > last:
        raise ToolError(
            f"{spec.manifest.name} keeps {most} days: no whole {period.value} from {start} to "
            f"{end}. Ask rows per day, or start later."
        )
    return Window(first, last, period)


def _day(raw: str | None, key: str) -> dt.date | None:
    if not raw:
        return None
    try:
        return dt.date.fromisoformat(raw)
    except ValueError:
        raise ToolError(f"{key} must be a day as YYYY-MM-DD.") from None


def _range_fits(name: str, catalog: Catalog, picked: Sequence[str], window: Window) -> None:
    """One row for the whole range counts it in one request: within the source's and the picked
    fields' day limits (web/new_pipeline.py's checks)."""
    limit = picker.range_limit(catalog, picked)
    if limit is not None and window.days > limit[0]:
        most, label = limit
        raise ToolError(
            f"{name} counts {label} over at most {most} days as one row: leave it out, or ask "
            f"{most} days at most."
        )


def _settings(
    source: Source[Any] | Tools[Any], settings: Mapping[str, Any] | None
) -> dict[str, Any]:
    """The settings passed in, limited to the part's own (an option's `settings` included)."""
    fields_keys = {
        str(s.key) for s in source.config_model.settings() if s.kind is SettingKind.FIELDS
    }
    known = set(source.config_model.model_fields) - _OWN_KEYS - fields_keys
    given = dict(settings or {})
    unknown = sorted(set(given) - known)
    if unknown:
        raise ToolError(
            f"Unknown settings: {', '.join(unknown)}. Settings: {', '.join(sorted(known))}."
        )
    return given


def _fields_key(source: Source[Any]) -> str:
    for s in source.config_model.settings():
        if s.kind is SettingKind.FIELDS:
            return str(s.key)
    raise ToolError("This platform has no fields to pick.")


def _parsed(source: Source[Any], data: Mapping[str, Any]) -> Any:
    try:
        return source.parse_config(data)
    except ValidationError as exc:
        # Locations and reasons only: the input values are never echoed back.
        wrong = "; ".join(
            f"{'.'.join(str(p) for p in e['loc'])}: {e['msg'].removeprefix('Value error, ')}"
            for e in exc.errors()
        )
        raise ToolError(f"Settings: {wrong}. Call describe_source and list_options.") from None


def _rows(
    source: Source[Any], config: Any, window: Window | None, ctx: Ctx
) -> tuple[list[str], list[list[Cell]], int]:
    """The first rows within MAX_ROWS and MAX_ROW_CHARS, every column any batch had, and how
    many rows came after them."""
    columns: dict[str, None] = {}
    kept: list[dict[str, Any]] = []
    size = 0
    more = 0
    for batch in source.fetch(config, window, ctx):
        for name in batch.schema.names:
            columns.setdefault(name)
        for row in batch.to_pylist():
            if more == 0 and len(kept) < MAX_ROWS:
                size += len(json.dumps([_cell(v) for v in row.values()], separators=(",", ":")))
                if size <= MAX_ROW_CHARS:
                    kept.append(row)
                    continue
            more += 1
        if ctx.remaining_seconds() <= 0:
            raise ToolError(
                f"The report took over {REPORT_SECONDS:.0f} seconds. Ask for fewer days or fields."
            )
    names = list(columns)
    return names, [[_cell(row.get(n)) for n in names] for row in kept], more


def _descriptions(catalog: Catalog, columns: Sequence[str]) -> dict[str, str]:
    """Each column's catalog description: its field's, else the first dynamic entry whose
    pattern matches the column's whole name (`lead.actions`)."""
    found: dict[str, str] = {}
    for column in columns:
        fixed = catalog.get(column)
        entry = fixed or next((d for d in catalog.dynamic if re.fullmatch(d.pattern, column)), None)
        if entry is not None and entry.description:
            found[column] = entry.description
    return found


def _cell(value: Any) -> Cell:
    if value is None or isinstance(value, bool | int | str):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, dt.date):  # a datetime too
        return value.isoformat()
    return str(value)


def _refusal(platform: str, what: str, exc: ConnectorError) -> ToolError:
    """A connector's refusal as the AI client reads it: its message for the customer, else a
    plain one. Only its kind is logged: a platform's message can hold anything."""
    log = logger.info if exc.kind is ErrorKind.USER_ACTION else logger.warning
    log("%s %s refused: %s", platform, what, exc.kind.value)
    if exc.kind is ErrorKind.RATE_LIMITED:
        return ToolError(exc.user_message or "The platform asks to wait. Try again later.")
    return ToolError(exc.user_message or _FAILED)
