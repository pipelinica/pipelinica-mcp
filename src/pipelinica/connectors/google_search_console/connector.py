"""Google Search Console source: a site's Search Analytics (clicks, impressions, position, by
query, page, country, device, search appearance), one row per day and dimension values, from
the Search Console API with the customer's own Google connection. The site list is sites.list.
A new connector: legacy had none.

Facts (the API reference, and live answers on 2026-12-01): days are Pacific Time; a query pages
by `startRow` and `rowLimit` (at most 25,000); rows come sorted by clicks; Google keeps about 16
months; recent days are partial until final, 2 to 3 days later (`dataState`). Google answers at
most 50,000 rows per day of data and search type (the API's "getting all your data" guide), so
queries and pages are asked a day at a time, and their week, month, year and range rows are built
from the days: clicks and impressions summed, position weighted by impressions. Built months
equal Google's own month answers (2026-10 on three sites, up to 11,712 page rows: the same rows,
clicks, impressions and positions; 2026-12-01). A year of such rows takes 365 queries or more.
A day past the cap still loses its rarest rows: no query shape asks more. Search appearance
takes no other dimension, the date included: its rows are asked one day (or period) at a time,
without the date.
"""

import datetime as dt
import json
import re
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any
from urllib.parse import quote

import google.auth.exceptions
import pyarrow as pa
import requests
from pydantic import BaseModel, ConfigDict, Field, field_validator

from pipelinica.connectors._google import authorized_session, refresh_error
from pipelinica.connectors.base import (
    ConnectorConfig,
    ConnectorError,
    Ctx,
    ErrorKind,
    FieldKind,
    FieldsRefused,
    FieldType,
    Option,
    Period,
    SettingKind,
    Source,
    Window,
    check_window,
    setting,
)
from pipelinica.connectors.google_search_console import _manage
from pipelinica.connectors.google_search_console._errors import QueryRefused, api_error
from pipelinica.connectors.kit import http, signals
from pipelinica.connectors.kit.catalog import catalog_of
from pipelinica.connectors.kit.windows import split_window

API_URL = "https://searchconsole.googleapis.com/webmasters/v3"
DISCOVERY = "https://searchconsole.googleapis.com/$discovery/rest?version=v1"
CATALOG = catalog_of(__file__)
KNOWN = frozenset(f.name for f in CATALOG.fields)
LEVELS = tuple(level.id for level in CATALOG.levels)
# Google's largest page.
PAGE_ROWS = 25_000
# Days one query asks for at once: a day when Query or Page splits the rows (Google's per-day
# row cap; longer rows are then built from the days), else a month.
CHUNK_DAYS = 31
PER_DAY = frozenset({"query", "page"})
# The dimension that takes no other (Google's rule, seen 2026-12-01).
ALONE = "search_appearance"
# Newest figures, partial ones included, as the Search Console report shows them.
DATA_STATE = "ALL"
# A site the account was added to but can't read (`siteUnverifiedUser`): not offered.
UNVERIFIED = "siteUnverifiedUser"
Session = Callable[[Ctx], requests.Session]


class SchemaFields(BaseModel):
    """The dimensions and metrics a preset (or the customer) picks, after `date`."""

    model_config = ConfigDict(extra="ignore", frozen=True)

    fields: list[str] = Field(min_length=1)

    @field_validator("fields")
    @classmethod
    def _known(cls, value: list[str]) -> list[str]:
        unknown = sorted(set(value) - KNOWN)
        if unknown:
            raise ValueError(f"unknown Search Console fields: {unknown}")
        return value


class GoogleSearchConsoleSourceConfig(ConnectorConfig):
    """`pipelines/{id}.source.google_search_console`."""

    site_url: str = Field(
        min_length=1,
        max_length=2048,
        json_schema_extra=setting("Site", SettingKind.CHOICE, label_key="site_name"),
    )
    schema_fields: SchemaFields = Field(
        json_schema_extra=setting("Fields", SettingKind.FIELDS, label_key="schema_name")
    )
    # The search type (the catalog's level), stored by the wizard when it is not Web.
    level: str = LEVELS[0]

    @field_validator("site_url")
    @classmethod
    def _site(cls, value: str) -> str:
        """A Search Console property as Google names it: a URL prefix (`https://example.com/`)
        or a domain (`sc-domain:example.com`)."""
        text = value.strip()
        if not text.startswith(("http://", "https://", "sc-domain:")) or not text.isascii():
            raise ValueError("a Search Console site is a URL or sc-domain:<domain>")
        return text

    @field_validator("level")
    @classmethod
    def _known_level(cls, value: str) -> str:
        if value not in LEVELS:
            raise ValueError(f"unknown search type {value!r}")
        return value


class GoogleSearchConsoleSource(Source[GoogleSearchConsoleSourceConfig]):
    config_model = GoogleSearchConsoleSourceConfig

    def __init__(
        self, session: Session = authorized_session, sleep: Callable[[float], None] = time.sleep
    ) -> None:
        self._session = session
        self._sleep = sleep

    def options(self, key: str, chosen: Mapping[str, Any], ctx: Ctx) -> list[Option]:
        """Every site the connection can read: URL prefixes as Google names them, a domain
        property as "example.com (domain)". Sites it was only added to, unverified, are left
        out: Google gives them no data."""
        if key != "site_url":
            return super().options(key, chosen, ctx)
        answer = self._call(ctx, self._session(ctx), "GET", f"{API_URL}/sites")
        options = [
            Option(id=str(entry["siteUrl"]), label=site_label(str(entry["siteUrl"])))
            for entry in answer.get("siteEntry") or []
            if entry.get("siteUrl") and entry.get("permissionLevel") != UNVERIFIED
        ]
        return sorted(options, key=lambda o: (o.label.casefold(), o.id))

    def check(self, key: str, chosen: Mapping[str, Any], ctx: Ctx) -> Mapping[str, Any]:
        """Asks Google whether it runs the query: the run's own query for yesterday, one row.
        Google names what it refuses (a dimension the search type doesn't have, search
        appearance beside another dimension); no list of its rules is kept here."""
        if key != "schema_fields":
            return super().check(key, chosen, ctx)
        config = self.parse_config(chosen)
        day = dt.datetime.now(dt.UTC).date() - dt.timedelta(days=1)
        window = check_window(chosen, day)
        body = {**_query(config, window, dated=_dated(config, window.period)), "rowLimit": 1}
        try:
            self._call(ctx, self._session(ctx), "POST", _query_url(config), json=body)
        except QueryRefused as exc:
            raise FieldsRefused(str(exc), user_message=_refusal(exc.said)) from exc
        return {}

    def fetch(
        self, config: GoogleSearchConsoleSourceConfig, window: Window | None, ctx: Ctx
    ) -> Iterator[pa.RecordBatch]:
        if window is None:
            raise ConnectorError(ErrorKind.BUG, "the Search Console source is incremental")
        names = _names(config)
        session = self._session(ctx)
        dated = _dated(config, window.period)
        if dated and window.period is not Period.DAY:  # queries or pages: built from the days
            for part in window.periods():
                built = by_period(self._days(config, part, ctx, session))
                for at in range(0, len(built), PAGE_ROWS):
                    yield to_batch(built[at : at + PAGE_ROWS], names, part.start)
            return
        if dated:
            spans = split_window(window, 1 if PER_DAY & set(names) else CHUNK_DAYS)
        elif window.period is Period.DAY:  # search appearance: a query a day, without the date
            spans = split_window(window, 1)
        else:  # a query a period, without the date
            spans = window.periods()
        for span in spans:
            for rows in self._pages(config, span, ctx, session, dated=dated):
                yield to_batch(rows, names, None if dated else span.start)

    def _days(
        self,
        config: GoogleSearchConsoleSourceConfig,
        part: Window,
        ctx: Ctx,
        session: requests.Session,
    ) -> Iterator[list[Mapping[str, Any]]]:
        """The pages of `part`'s rows asked a day at a time, with the date first in `keys`."""
        for day in split_window(Window(part.start, part.end), 1):
            yield from self._pages(config, day, ctx, session, dated=True)

    def _pages(
        self,
        config: GoogleSearchConsoleSourceConfig,
        span: Window,
        ctx: Ctx,
        session: requests.Session,
        *,
        dated: bool,
    ) -> Iterator[list[Mapping[str, Any]]]:
        """The rows of one query, page by page (`startRow`), until a short page."""
        body = _query(config, span, dated=dated)
        start = 0
        while True:
            page = {**body, "startRow": start, "rowLimit": PAGE_ROWS}
            answer = self._call(ctx, session, "POST", _query_url(config), json=page)
            rows = answer.get("rows") or []
            if rows:
                yield rows
            if len(rows) < PAGE_ROWS:
                return
            start += len(rows)

    def totals(
        self,
        config: GoogleSearchConsoleSourceConfig,
        names: Sequence[str],
        window: Window,
        ctx: Ctx,
        *,
        daily: bool,
    ) -> list[dict[str, str | float | None]]:
        """The site's totals for the search type, as Google gives them: by `date` (one row a
        day) or for the whole window (no dimension). `names` are catalog metrics or Google's
        own (`ctr`)."""
        body: dict[str, Any] = {
            "startDate": window.start.isoformat(),
            "endDate": window.end.isoformat(),
            "type": CATALOG.level_api_name(config.level),
            "dataState": DATA_STATE,
            "rowLimit": PAGE_ROWS,
        }
        if daily:
            body["dimensions"] = ["date"]
        answer = self._call(ctx, self._session(ctx), "POST", _query_url(config), json=body)
        asked = {n: CATALOG.api_name_of(n) if n in KNOWN else n for n in names}
        found = []
        for row in answer.get("rows") or []:
            values: dict[str, str | float | None] = {n: row.get(api) for n, api in asked.items()}
            found.append((str((row.get("keys") or [""])[0]), values))
        return [values for _, values in sorted(found, key=lambda item: item[0])]

    def compatible(
        self,
        key: str,
        level: str | None,
        chosen: Sequence[str],
        answered: Mapping[str, Any],
        ctx: Ctx,
    ) -> frozenset[str]:
        """Search appearance takes no other dimension (Google's refusal, seen 2026-12-01):
        ticked, it greys the others; another dimension ticked greys it. No ask: the rule is
        Google's own words, and `check()` still asks."""
        if key != "schema_fields":
            return super().compatible(key, level, chosen, answered, ctx)
        others = {n for n in KNOWN if n not in (ALONE, "date") and _is_dimension(n)}
        picked = set(chosen)
        if ALONE in picked:
            return frozenset(others)
        if picked & others:
            return frozenset({ALONE})
        return frozenset()

    def note(
        self, key: str, level: str | None, chosen: Sequence[str], answered: Mapping[str, Any]
    ) -> str:
        if key != "schema_fields":
            return ""
        if "query" in chosen:
            return (
                "Google leaves out rare queries to protect privacy, so query rows add up to less "
                "than the site's total."
            )
        if "page" in chosen:
            return (
                "With pages, Search Console counts each page shown, so rows can add up to more "
                "than the site's total."
            )
        return ""

    def trial_base(self, key: str, level: str | None, name: str, ctx: Ctx) -> list[str] | None:
        """The probe tries search appearance beside Clicks alone (it takes no other
        dimension); everything else beside the level's first preset."""
        return ["clicks"] if name == ALONE else None

    def api_watch(self, ctx: signals.WatchCtx) -> signals.ApiWatch:
        return watch(ctx)

    def _call(
        self,
        ctx: Ctx,
        session: requests.Session,
        method: str,
        url: str,
        *,
        json: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        def once() -> dict[str, Any]:
            try:
                response = session.request(method, url, json=json, timeout=http.REQUEST_TIMEOUT)
            except google.auth.exceptions.RefreshError as exc:
                raise refresh_error(exc) from exc
            except requests.RequestException as exc:
                raise http.network_error("Search Console", exc) from exc
            if response.status_code >= 400:
                raise api_error(response)
            answer: dict[str, Any] = response.json()
            return answer

        return http.retried(once, ctx, sleep=self._sleep)


def site_label(site_url: str) -> str:
    """A site as people read it: a domain property by its domain, a URL prefix as it is."""
    if site_url.startswith("sc-domain:"):
        return f"{site_url.removeprefix('sc-domain:')} (domain)"
    return site_url


def site_path(site_url: str) -> str:
    """The site as a path segment: Google takes the whole URL percent-encoded."""
    return quote(site_url, safe="")


def to_batch(
    rows: Sequence[Mapping[str, Any]], names: list[str], start: dt.date | None
) -> pa.RecordBatch:
    """Query rows as a batch of the catalog fields `names` (`date`, the dimensions, then the
    metrics). `keys` hold the dimensions in the order asked: the date first when the query
    had it (`start` None), else every row is dated `start`, its period's first day."""
    dimensions = [n for n in names if n != "date" and _is_dimension(n)]
    metrics = [n for n in names if not _is_dimension(n)]
    columns: dict[str, list[Any]] = {name: [] for name in names}
    for row in rows:
        keys = list(row.get("keys") or [])
        if start is None:
            columns["date"].append(_day(keys.pop(0) if keys else None))
        else:
            columns["date"].append(start)
        for name, value in zip(dimensions, keys, strict=True):
            columns[name].append(str(value))
        for name in metrics:
            columns[name].append(_number(row.get(CATALOG.api_name_of(name)), name))
    return pa.RecordBatch.from_pydict(columns, schema=CATALOG.arrow_schema(names))


def by_period(pages: Iterator[list[Mapping[str, Any]]]) -> list[dict[str, Any]]:
    """Daily rows (the date first in `keys`) as one row per other keys, as Google counts a longer
    period: clicks and impressions summed, position weighted by impressions (a row without a
    position weighs nothing). Rows keep the order their keys first came in."""
    sums: dict[tuple[str, ...], list[float]] = {}
    for rows in pages:
        for row in rows:
            keys = tuple(str(k) for k in list(row.get("keys") or [])[1:])
            found = sums.setdefault(keys, [0.0, 0.0, 0.0, 0.0])
            impressions = float(row.get("impressions") or 0)
            found[0] += float(row.get("clicks") or 0)
            found[1] += impressions
            if row.get("position") is not None:
                found[2] += float(row["position"]) * impressions
                found[3] += impressions
    return [
        {
            "keys": list(keys),
            "clicks": clicks,
            "impressions": impressions,
            "position": weighted / weight if weight else None,
        }
        for keys, (clicks, impressions, weighted, weight) in sums.items()
    ]


def _names(config: GoogleSearchConsoleSourceConfig) -> list[str]:
    """`date`, the picked dimensions, then the picked metrics: as the query returns them."""
    picked = list(dict.fromkeys(config.schema_fields.fields))
    return [
        "date",
        *(n for n in picked if _is_dimension(n) and n != "date"),
        *(n for n in picked if not _is_dimension(n)),
    ]


def _dated(config: GoogleSearchConsoleSourceConfig, period: Period) -> bool:
    """Whether the query asks the date as a dimension: rows a day, or longer rows of queries or
    pages (built from the days), without search appearance."""
    fields = set(config.schema_fields.fields)
    return ALONE not in fields and (period is Period.DAY or bool(PER_DAY & fields))


def _query(
    config: GoogleSearchConsoleSourceConfig, window: Window, *, dated: bool
) -> dict[str, Any]:
    """The searchAnalytics.query body: the picked dimensions by Google's names (the date first
    when `dated`), for the level's search type."""
    names = _names(config)
    dimensions = [_dimension(n) for n in names if n != "date" and _is_dimension(n)]
    body: dict[str, Any] = {
        "startDate": window.start.isoformat(),
        "endDate": window.end.isoformat(),
        "type": CATALOG.level_api_name(config.level),
        "dataState": DATA_STATE,
    }
    if dated:
        dimensions.insert(0, "date")
    if dimensions:
        body["dimensions"] = dimensions
    return body


def _query_url(config: GoogleSearchConsoleSourceConfig) -> str:
    return f"{API_URL}/sites/{site_path(config.site_url)}/searchAnalytics/query"


def _dimension(name: str) -> str:
    """Google's dimension as the request names it: `SEARCH_APPEARANCE` as `searchAppearance`."""
    first, *rest = CATALOG.api_name_of(name).lower().split("_")
    return first + "".join(word.capitalize() for word in rest)


def _is_dimension(name: str) -> bool:
    field = CATALOG.get(name)
    if field is None:
        raise ConnectorError(ErrorKind.BUG, f"{name!r} is not in the catalog")
    if field.kind is not None:
        return field.kind is FieldKind.DIMENSION
    return field.type not in (FieldType.INTEGER, FieldType.NUMBER)


def _day(raw: Any) -> dt.date | None:
    try:
        return dt.date.fromisoformat(str(raw))
    except ValueError:
        return None


def _number(raw: Any, name: str) -> int | float | None:
    """Google gives every metric as a JSON number (counts as 12.0)."""
    if raw is None:
        return None
    if CATALOG.type_of(name) is FieldType.INTEGER:
        return round(float(raw))
    return float(raw)


def _refusal(said: str) -> str:
    """Our sentence for Google's refusal, in our labels: the search type without a dimension,
    search appearance beside others; any other refusal keeps Google's words."""
    types = {CATALOG.level_api_name(lv.id).casefold(): lv.name for lv in CATALOG.levels}
    types |= {lv.name.casefold(): lv.name for lv in CATALOG.levels}
    # Google words it both ways: "Request for DISCOVER cannot be grouped by query", "Requests
    # for Discover cannot be grouped by device" (2026-12-01).
    grouped = re.search(r"Requests? for (.+?) cannot be grouped by (\w+)", said)
    if grouped and grouped[1].casefold() in types:
        label = _label_of_dimension(grouped[2])
        return (
            f"Search Console gives no {label} for {types[grouped[1].casefold()]}: untick it, "
            "or pick another search type."
        )
    if "search appearance" in said.lower() and "another dimension" in said.lower():
        return (
            "Search Console gives Search appearance only alone: untick the other dimensions, "
            "or make a second pipeline for them."
        )
    return f"Search Console refused these fields: {said}"


def _label_of_dimension(word: str) -> str:
    """Our label for the dimension Google names: its request name (`device`), or its first
    word (`branded` for brandedClassification, seen 2026-12-01)."""
    wanted = word.casefold()
    for field in CATALOG.fields:
        if field.name != "date" and _is_dimension(field.name):
            name = _dimension(field.name).casefold()
            if name == wanted or (len(wanted) >= 4 and name.startswith(wanted)):
                return CATALOG.label_of(field.name)
    return word


def names_of(doc: Mapping[str, Any]) -> tuple[tuple[signals.ApiName, ...], tuple[str, ...]]:
    """What the discovery document lists: every dimension (`dimensions` enum), every metric
    (`ApiDataRow` but its `keys`) and every search type (`type` enum). Raises when one is
    missing: a changed document is a lost signal, not a removal."""
    request = doc["schemas"]["SearchAnalyticsQueryRequest"]["properties"]
    dimensions = [str(v) for v in request["dimensions"]["items"]["enum"]]
    metrics = [k for k in doc["schemas"]["ApiDataRow"]["properties"] if k != "keys"]
    levels = tuple(str(v) for v in request["type"]["enum"] if v != "TYPE_UNSPECIFIED")
    if not (dimensions and metrics and levels):
        raise ValueError("the discovery document lists no dimensions, metrics or search types")
    names = tuple(signals.ApiName(d, type="dimension") for d in dimensions) + tuple(
        signals.ApiName(m, type="metric") for m in metrics
    )
    return names, levels


def watch(ctx: signals.WatchCtx) -> signals.ApiWatch:
    """The discovery document now. Google publishes no end date for v1."""
    doc = json.loads(signals.fetch(ctx.http, DISCOVERY))
    names, levels = names_of(doc)
    revised = signals.discovery_revision(doc)
    notes = (signals.ApiNote(revised, "Search Console API: the description changed", DISCOVERY),)
    return signals.ApiWatch(
        source=DISCOVERY, names=names, levels=levels, notes=notes if revised > ctx.since else ()
    )


source = GoogleSearchConsoleSource()
# Sites and sitemaps for AI clients (docs/mcp.md, section 11): read with Reporting, changed with
# Editing once the connection allows changes (`auth.edit_scopes`).
reads, actions = _manage.build(authorized_session, time.sleep)
