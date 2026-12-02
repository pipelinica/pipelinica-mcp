"""Google Ads source: daily rows of a report level (campaigns, ad groups, ads, keywords or search
terms; the pipeline's `level`, campaigns when it has none) from the Google Ads API (v26, REST),
read with the customer's own Google connection. The wizard's `check()` validates the run's own
query without running it. A rebuild: legacy used the AdWords API, shut down in 2022, and read
one hard-coded account.

Facts from the real API (2026-11-12): no developer token any more (access is the level of the
OAuth client's Cloud project); `googleAds:search` pages by `nextPageToken` and refuses a page
size; int64 values arrive as text and zero values are left out; days without impressions have
no rows; dates are in the account's time zone; a range before the 37-month limit is answered
empty. An account reached through a manager account needs the manager's id as
`login-customer-id`.
"""

import datetime as dt
import re
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any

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
from pipelinica.connectors.google_ads._actions import (
    AddNegativeKeywords,
    SetDailyBudget,
    SetStatus,
)
from pipelinica.connectors.google_ads._errors import QueryRefused, api_error
from pipelinica.connectors.google_ads._surface import SURFACE, ApiCall, ApiRead
from pipelinica.connectors.kit import http, signals
from pipelinica.connectors.kit.catalog import catalog_of
from pipelinica.connectors.kit.pagination import paginate
from pipelinica.connectors.kit.surface import ListOperations
from pipelinica.connectors.kit.windows import split_window

BASE_URL = "https://googleads.googleapis.com/v26"
FIELDS_URL = f"{BASE_URL}/googleAdsFields:search"
# What the weekly API check asks Google's field service: every name a report can select.
WATCH_QUERY = (
    "SELECT name, category, data_type, is_repeated "
    "WHERE selectable = true AND category IN ('ATTRIBUTE', 'SEGMENT', 'METRIC')"
)

CATALOG = catalog_of(__file__)
# Our field names; each one's GAQL name is its catalog `api_name`, each level's resource too.
KNOWN = frozenset(f.name for f in CATALOG.fields)
LEVELS = tuple(level.id for level in CATALOG.levels)
# Every row is one day of one campaign, ad group, ad, keyword or search term (the level), split
# further by a device or network field.
ALWAYS = ("date", "campaign_id")
# The segment that replaces `segments.date` when a row covers a week, a month or a year: Google
# counts the whole period itself (impression shares, unique counts). A range has none: with no
# date segment selected, the date filter's whole range is one row per object.
PERIOD_SEGMENTS = {
    Period.WEEK: "segments.week",
    Period.MONTH: "segments.month",
    Period.YEAR: "segments.year",
}
# Money in millionths of the account's currency, exported in the currency: every `_micros` name
# and Google's averaged costs, whose names don't say it (Avg. CPE came as 40413 for 0.04 PLN).
MICROS = frozenset(
    f.name
    for f in CATALOG.fields
    if re.fullmatch(
        r".+_micros|metrics\.(trueview_)?average_c(ost|p[a-z])", CATALOG.api_name_of(f.name)
    )
)
# Google takes these segments only beside conversion metrics (clicks, impressions, cost, ... are
# refused at every level, checked 2026-11-19): the probe tries them on a base of such metrics.
CONVERSION_SEGMENTS = frozenset({"conversion_action_name", "conversion_action_category"})
CONVERSION_BASE = ["campaign_name", "conversions"]
ACCOUNT = (
    "SELECT customer.id, customer.descriptive_name, customer.manager, customer.status FROM customer"
)
CLIENTS = (
    "SELECT customer_client.id, customer_client.descriptive_name, customer_client.manager, "
    "customer_client.status FROM customer_client "
    "WHERE customer_client.level >= 1 AND customer_client.hidden = FALSE"
)
# Google's field service answer for the menu (`compatible`): each field's category and the segments
# and metrics it can be selected with, for the API version (the account makes no difference).
# Module state, as the source object is shared between threads and keeps none: one answer a
# day, a failure a minute (it greys nothing), the seconds Google gets to answer a click.
SELECTABLE_KEPT = 86400.0
FAILURE_KEPT = 60.0
HINT_TIMEOUT = 5.0
FIELD_PAGES = 5
_SELECTABLE_LOCK = threading.Lock()
_SELECTABLE: tuple[float, "dict[str, _Selectable] | None"] | None = None
Session = Callable[[Ctx], requests.Session]


class _Selectable(BaseModel):
    """One GAQL field in the field service: its category (ATTRIBUTE, SEGMENT or METRIC) and the
    menu's GAQL names it can be selected beside."""

    model_config = ConfigDict(frozen=True)

    category: str
    with_: frozenset[str]


class SchemaFields(BaseModel):
    """The fields a preset (or, later, the customer) picks, after `date` and `campaign_id`."""

    model_config = ConfigDict(extra="ignore", frozen=True)

    fields: list[str] = Field(min_length=1)

    @field_validator("fields")
    @classmethod
    def _known(cls, value: list[str]) -> list[str]:
        unknown = sorted(set(value) - KNOWN)
        if unknown:
            raise ValueError(f"unknown Google Ads fields: {unknown}")
        return value


class GoogleAdsSourceConfig(ConnectorConfig):
    """`pipelines/{id}.source.google_ads`."""

    account_id: str = Field(
        json_schema_extra=setting("Account", SettingKind.CHOICE, label_key="account_name")
    )
    # The manager account the account is reached through (legacy's key); stored with the
    # account choice, as `login-customer-id` of every request.
    mcc_id: str | None = None
    schema_fields: SchemaFields = Field(
        json_schema_extra=setting("Fields", SettingKind.FIELDS, label_key="schema_name")
    )
    # The report level (the catalog's), stored by the wizard when it is not `campaign`.
    level: str = LEVELS[0]

    @field_validator("level")
    @classmethod
    def _known_level(cls, value: str) -> str:
        if value not in LEVELS:
            raise ValueError(f"unknown level {value!r}")
        return value

    @field_validator("account_id", "mcc_id", mode="before")
    @classmethod
    def _digits(cls, value: Any) -> Any:
        """Customer ids as Google Ads shows them (123-456-7890) or as digits: 10 ASCII digits,
        no leading zero (one spelling per account, as the grant's check needs)."""
        if value is None or value == "":
            return None
        text = str(value).replace("-", "").strip()
        if not re.fullmatch(r"[1-9][0-9]{9}", text):
            raise ValueError("a Google Ads customer id has 10 digits, the first not 0")
        return text


class GoogleAdsSource(Source[GoogleAdsSourceConfig]):
    config_model = GoogleAdsSourceConfig

    def __init__(
        self,
        session: Session = authorized_session,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._session = session
        self._sleep = sleep
        self._clock = clock

    def options(self, key: str, chosen: Mapping[str, Any], ctx: Ctx) -> list[Option]:
        """The client accounts the connection can read: its own, and every enabled client under
        the manager accounts it holds (those carry the manager's id). An account the connection
        can't query is left out; the token itself was proven by the first call."""
        if key != "account_id":
            return super().options(key, chosen, ctx)
        session = self._session(ctx)
        listed = self._call(ctx, session, "GET", "/customers:listAccessibleCustomers")
        direct: dict[str, Option] = {}
        through: dict[str, Option] = {}
        for name in listed.get("resourceNames") or []:
            customer_id = str(name).rsplit("/", 1)[-1]
            try:
                (row,) = self._search(ctx, session, customer_id, ACCOUNT, None)
            except ConnectorError as exc:
                if exc.kind is ErrorKind.USER_ACTION:  # cancelled, not set up, no access
                    continue
                raise
            account = row["customer"]
            if account.get("status") != "ENABLED":
                continue
            if not account.get("manager"):
                direct[customer_id] = _option(account, None)
                continue
            try:
                clients = self._search(ctx, session, customer_id, CLIENTS, customer_id)
            except ConnectorError as exc:
                if exc.kind is ErrorKind.USER_ACTION:
                    continue
                raise
            for client_row in clients:
                client = client_row["customerClient"]
                if client.get("status") == "ENABLED" and not client.get("manager"):
                    through.setdefault(str(client["id"]), _option(client, customer_id))
        options = {**through, **direct}  # reached directly: no manager needed
        return sorted(options.values(), key=lambda o: (o.label.casefold(), o.id))

    def check(self, key: str, chosen: Mapping[str, Any], ctx: Ctx) -> Mapping[str, Any]:
        """Asks Google whether it takes the fields at the level: the run's own query for
        yesterday, validated and not run (`validateOnly`, free). Google names the fields it
        refuses; no list of its rules is kept here (docs/field-selection.md)."""
        if key != "schema_fields":
            return super().check(key, chosen, ctx)
        config = self.parse_config(chosen)
        day = dt.datetime.now(dt.UTC).date() - dt.timedelta(days=1)
        # Google takes some metrics only per day (Avg. target CPA).
        window = check_window(chosen, day)
        body = {"query": _query(config, window), "validateOnly": True}
        path = f"/customers/{config.account_id}/googleAds:search"
        try:
            self._call(ctx, self._session(ctx), "POST", path, json=body, manager=config.mcc_id)
        except QueryRefused as exc:
            ours = _refusal_sentence(exc.messages)
            said = " ".join(_labelled(m) for m in exc.messages) or "it doesn't take them together."
            raise FieldsRefused(
                str(exc), user_message=ours or f"Google Ads refused these fields: {said}"
            ) from exc
        return {}

    def compatible(
        self,
        key: str,
        level: str | None,
        chosen: Sequence[str],
        answered: Mapping[str, Any],
        ctx: Ctx,
    ) -> frozenset[str]:
        """The menu's fields that Google says can't be selected with a pick, both ways (its field
        service, `selectable_with`), the picks that clash among themselves included. Only
        segments take part: Google lists no metric beside a metric. A hint for the picker: one
        quick ask for the whole menu, no retry, kept a day (a failure a minute, and it greys
        nothing); `check()` keeps the last word."""
        if key != "schema_fields":
            return super().compatible(key, level, chosen, answered, ctx)
        shown = level if level in LEVELS else LEVELS[0]
        menu = [
            f.name for f in CATALOG.fields if not f.always and (not f.levels or shown in f.levels)
        ]
        picks = [name for name in dict.fromkeys(chosen) if name in menu]
        table = self._field_service(ctx) if picks else None
        if table is None:
            return frozenset()
        return frozenset(
            name
            for name in menu
            for pick in picks
            if name != pick and _clash(table, CATALOG.api_name_of(name), CATALOG.api_name_of(pick))
        )

    def _field_service(self, ctx: Ctx) -> "dict[str, _Selectable] | None":
        """What Google's field service says about the menu's fields; None when it can't say."""
        global _SELECTABLE
        now = self._clock()
        with _SELECTABLE_LOCK:
            if _SELECTABLE is not None and _SELECTABLE[0] > now:
                return _SELECTABLE[1]
        found = self._ask_field_service(ctx)
        with _SELECTABLE_LOCK:
            _SELECTABLE = (now + (SELECTABLE_KEPT if found is not None else FAILURE_KEPT), found)
        return found

    def _ask_field_service(self, ctx: Ctx) -> "dict[str, _Selectable] | None":
        """The menu's segments and metrics: attributes never clash (`_clash`)."""
        menu = {
            gaql
            for f in CATALOG.fields
            if not f.always
            and (gaql := CATALOG.api_name_of(f.name)).startswith(("segments.", "metrics."))
        }
        names = ", ".join(f"'{name}'" for name in sorted(menu))
        query = f"SELECT name, category, selectable_with WHERE name IN ({names})"
        table: dict[str, _Selectable] = {}
        token: str | None = None
        try:
            session = self._session(ctx)
            for _ in range(FIELD_PAGES):
                body = {"query": query, "pageSize": 1000, **({"pageToken": token} if token else {})}
                response = session.request("POST", FIELDS_URL, json=body, timeout=HINT_TIMEOUT)
                if response.status_code >= 400:
                    raise api_error(response)
                answer: dict[str, Any] = response.json()
                for item in answer.get("results") or []:
                    with_ = frozenset(item.get("selectableWith") or []) & menu
                    table[str(item["name"])] = _Selectable(category=item["category"], with_=with_)
                token = answer.get("nextPageToken") or None
                if token is None:
                    break
            else:
                return None  # more pages than the menu can fill: no trustworthy answer
        except (ConnectorError, google.auth.exceptions.RefreshError, KeyError, ValueError) as exc:
            ctx.logger.warning("Google Ads compatibility not read: %s", exc)
            return None
        except requests.RequestException as exc:  # its text can hold the URL
            ctx.logger.warning("Google Ads compatibility not read: %s", type(exc).__name__)
            return None
        return table or None

    def trial_base(self, key: str, level: str | None, name: str, ctx: Ctx) -> list[str] | None:
        """The probe adds a conversion segment to the campaign name and conversions (Google
        refuses a conversion segment beside the clicks, impressions and cost that the level's
        first preset holds). Another segment Google takes only beside some metrics (its field
        service says which) goes on the first preset without the metrics it can't be selected
        with, and beside the first menu metric it can be when none of the preset's is left."""
        if name in CONVERSION_SEGMENTS:
            return CONVERSION_BASE
        gaql = CATALOG.api_name_of(name)
        table = self._field_service(ctx) if gaql.startswith("segments.") else None
        if table is None:
            return None
        shown = level if level in LEVELS else LEVELS[0]
        preset = next(p for p in CATALOG.presets if (p.level or CATALOG.default_level) == shown)
        picks = [n for names in preset.fields.values() for n in names if n not in ALWAYS]
        kept = [n for n in picks if not _clash(table, CATALOG.api_name_of(n), gaql)]
        if kept == picks:
            return None
        if not any(CATALOG.api_name_of(n).startswith("metrics.") for n in kept):
            menu = [f.name for f in CATALOG.fields if not f.levels or shown in f.levels]
            fitting = [
                n
                for n in menu
                if (metric := CATALOG.api_name_of(n)).startswith("metrics.")
                and metric in table  # Google's word that it fits, not its silence
                and not _clash(table, metric, gaql)
            ]
            if not fitting:
                return None
            kept.append(fitting[0])
        return kept

    def fetch(
        self, config: GoogleAdsSourceConfig, window: Window | None, ctx: Ctx
    ) -> Iterator[pa.RecordBatch]:
        if window is None:
            raise ConnectorError(ErrorKind.BUG, "the Google Ads source is incremental: no window")
        names = _names(config)
        session = self._session(ctx)
        activity = _activity(names, every_resource=window.period is Period.RANGE)
        # Google leaves a metric it counts over a few days at most (unique users: 92) empty in a
        # longer request, per day too: 1,226 daily rows of 138 days had none, 30 days had them
        # (staging 2026-11-21). Days go in parts that short; a period asks whole (Google refuses
        # these metrics beside a period segment, and a range is limited by the wizard).
        limit = min(
            (f.max_range_days for n in names if (f := CATALOG.get(n)) and f.max_range_days),
            default=None,
        )
        daily = window.period is Period.DAY and limit is not None
        for part in split_window(window, limit) if daily and limit else [window]:
            query = _query(config, part)

            def page(token: str | None, query: str = query) -> tuple[list[Any], str | None]:
                body = {"query": query, **({"pageToken": token} if token else {})}
                answer = self._call(
                    ctx,
                    session,
                    "POST",
                    f"/customers/{config.account_id}/googleAds:search",
                    json=body,
                    manager=config.mcc_id,
                )
                # One item per page: a page becomes one batch.
                return [answer.get("results") or []], answer.get("nextPageToken") or None

            for rows in paginate(page):
                active = [row for row in rows if _active(row, activity)]
                if active:
                    yield to_batch(active, names, window.period, window.start)

    def totals(
        self,
        config: GoogleAdsSourceConfig,
        names: Sequence[str],
        window: Window,
        ctx: Ctx,
        *,
        daily: bool,
    ) -> list[dict[str, str | float | None]]:
        """The account's totals (GAQL `FROM customer`): catalog metrics in the units the source
        exports (cost in the account's currency); any other name is a GAQL metric
        (`metrics.ctr`), as Google gives it."""
        gaql = {name: CATALOG.api_name_of(name) if name in KNOWN else name for name in names}
        select = ", ".join(dict.fromkeys([*gaql.values(), *(["segments.date"] if daily else [])]))
        query = (
            f"SELECT {select} FROM customer WHERE segments.date "
            f"BETWEEN '{window.start.isoformat()}' AND '{window.end.isoformat()}'"
        )
        found = self._search(ctx, self._session(ctx), config.account_id, query, config.mcc_id)
        return [
            {
                name: _value(_at(row, field), name) if name in KNOWN else _at(row, field)
                for name, field in gaql.items()
            }
            for row in found
        ]

    def api_watch(self, ctx: signals.WatchCtx) -> signals.ApiWatch:
        """What each level can select, as Google's field service lists it (it needs a login, so
        the staging connection, but no account): the attributes of the level's resource and of
        the resources Google names as its attribute resources, and the resource's segments and
        metrics. A type is the service's (`INT64`, `ENUM`), with `[]` when repeated. Which
        resources become report types is ours to choose: no level is listed."""
        run = ctx.connection
        if run is None:
            raise ConnectorError(ErrorKind.BUG, "the Google Ads reader needs a connection")
        session = self._session(run)
        resources = {CATALOG.level_api_name(level.id): level.id for level in CATALOG.levels}
        quoted = ", ".join(f"'{name}'" for name in resources)
        query = f"SELECT name, attribute_resources, segments, metrics WHERE name IN ({quoted})"
        found = {str(item["name"]): item for item in self._fields(run, session, query)}
        selectable = {str(item["name"]): item for item in self._fields(run, session, WATCH_QUERY)}
        names: list[signals.ApiName] = []
        for resource, level in resources.items():
            item = found.get(resource)
            if item is None:  # Google no longer lists the resource: its fields show as removed
                continue
            owners = {resource, *(item.get("attributeResources") or [])}
            listed = sorted(
                name
                for name, field in selectable.items()
                if field.get("category") == "ATTRIBUTE" and name.split(".", 1)[0] in owners
            )
            listed += sorted(item.get("segments") or []) + sorted(item.get("metrics") or [])
            names += [
                signals.ApiName(name, level=level, type=_field_type(selectable.get(name)))
                for name in listed
            ]
        return signals.ApiWatch(source=f"{FIELDS_URL} ({WATCH_QUERY})", names=tuple(names))

    def _fields(self, ctx: Ctx, session: requests.Session, query: str) -> list[dict[str, Any]]:
        """Every result of a field service query."""

        def page(token: str | None) -> tuple[list[Any], str | None]:
            body = {"query": query, **({"pageToken": token} if token else {})}
            answer = self._call(ctx, session, "POST", "/googleAdsFields:search", json=body)
            return list(answer.get("results") or []), answer.get("nextPageToken") or None

        return list(paginate(page))

    def _search(
        self, ctx: Ctx, session: requests.Session, customer_id: str, query: str, manager: str | None
    ) -> list[dict[str, Any]]:
        """Every row of a small query (account lists)."""

        def page(token: str | None) -> tuple[list[Any], str | None]:
            body = {"query": query, **({"pageToken": token} if token else {})}
            path = f"/customers/{customer_id}/googleAds:search"
            answer = self._call(ctx, session, "POST", path, json=body, manager=manager)
            return list(answer.get("results") or []), answer.get("nextPageToken") or None

        return list(paginate(page))

    def _call(
        self,
        ctx: Ctx,
        session: requests.Session,
        method: str,
        path: str,
        *,
        json: Mapping[str, Any] | None = None,
        manager: str | None = None,
        once_only: bool = False,
        refusal: Callable[[requests.Response], ConnectorError] = api_error,
    ) -> dict[str, Any]:
        """One API call, retried on a passing failure unless `once_only` (a change: a lost answer
        may hide a change made); `refusal` turns an error answer into the error raised."""
        headers = {"login-customer-id": manager} if manager else {}

        def once() -> dict[str, Any]:
            try:
                response = session.request(
                    method,
                    BASE_URL + path,
                    json=json,
                    headers=headers,
                    timeout=http.REQUEST_TIMEOUT,
                )
            except google.auth.exceptions.RefreshError as exc:
                raise refresh_error(exc) from exc
            except requests.RequestException as exc:
                raise http.network_error("Google Ads", exc) from exc
            if response.status_code >= 400:
                raise refusal(response)
            try:
                answer: dict[str, Any] = response.json()
            except ValueError as exc:
                # A 2xx that is not JSON (a proxy's page): a change may be made, so it is a
                # lost answer (`once_only` callers report it as not confirmed), never a crash.
                raise ConnectorError(
                    ErrorKind.RETRYABLE,
                    f"Google Ads answered {response.status_code} with a body that is not JSON",
                ) from exc
            return answer

        return once() if once_only else http.retried(once, ctx, sleep=self._sleep)


def _field_type(field: Mapping[str, Any] | None) -> str | None:
    """A field service entry's type: `INT64`, `ENUM`, `STRING[]` when repeated."""
    if field is None or not field.get("dataType"):
        return None
    return str(field["dataType"]) + ("[]" if field.get("isRepeated") else "")


def _clash(table: Mapping[str, _Selectable], one: str, other: str) -> bool:
    """Whether Google says the two GAQL fields can't be selected together: a segment is not in
    the other's list (checked both ways). Attributes are always selectable; metrics are not
    listed beside metrics, so a pair of them is never a clash."""
    a, b = table.get(one), table.get(other)
    if a is None or b is None:  # a field Google no longer lists: no word on it
        return False
    if "SEGMENT" not in (a.category, b.category) or "ATTRIBUTE" in (a.category, b.category):
        return False
    return other not in a.with_ or one not in b.with_


def _option(account: Mapping[str, Any], manager: str | None) -> Option:
    customer_id = str(account["id"])
    shown = f"{customer_id[:3]}-{customer_id[3:6]}-{customer_id[6:]}"
    name = str(account.get("descriptiveName") or "").strip()
    return Option(
        id=customer_id,
        label=f"{name} ({shown})" if name else shown,
        stored={"mcc_id": manager} if manager else {},
    )


def to_batch(
    rows: list[Mapping[str, Any]],
    names: list[str],
    period: Period = Period.DAY,
    start: dt.date | None = None,
) -> pa.RecordBatch:
    """API rows as a batch of the catalog fields `names`, in that order. The `date` of a longer
    period comes from its segment (the Monday, the 1st, the year); a range's rows have none:
    they are dated by its first day, `start`."""
    columns = {
        name: [
            start
            if period is Period.RANGE and name == "date" and start is not None
            else _value(_at(row, _gaql(name, period)), name)
            for row in rows
        ]
        for name in names
    }
    return pa.RecordBatch.from_pydict(columns, schema=CATALOG.arrow_schema(names))


def _gaql(name: str, period: Period) -> str:
    """A field's GAQL name; the row's date is its period's segment when the period isn't a day."""
    if name == "date" and period is not Period.DAY:
        return PERIOD_SEGMENTS[period]
    return CATALOG.api_name_of(name)


def _names(config: GoogleAdsSourceConfig) -> list[str]:
    return list(dict.fromkeys([*ALWAYS, *config.schema_fields.fields]))


def _activity(names: list[str], *, every_resource: bool = False) -> list[str]:
    """The picked metrics that add up, when a metric that doesn't is picked too: then they
    decide which rows are worth exporting (see `_active`). Otherwise none: every row is. A
    range selects no date segment, and then Google lists every resource, all-zero ones too (58
    of 62 campaigns in staging, 2026-11-21): `every_resource` makes them decide always."""
    metrics = [
        field
        for name in names
        if (field := CATALOG.get(name)) is not None
        and field.type in (FieldType.INTEGER, FieldType.NUMBER)
        and (field.kind or FieldKind.METRIC) is FieldKind.METRIC
    ]
    if all(field.additive for field in metrics) and not every_resource:
        return []
    return [field.name for field in metrics if field.additive]


def _active(row: Mapping[str, Any], activity: list[str]) -> bool:
    """Google leaves out a row whose metrics are all zero, but a picked metric that doesn't add
    up counts: with the Quality Score picked, a keyword without impressions comes back on every
    day (thousands of empty rows a day, staging 2026-11-13). Such a row, with none of the picked
    metrics that add up, is left out as Google would without it. Such rows carry their zeros as
    text ("0"), so values are compared as numbers."""
    return not activity or any(float(_at(row, CATALOG.api_name_of(n)) or 0) for n in activity)


def _query(config: GoogleAdsSourceConfig, window: Window) -> str:
    """The report: the level's resource, its fields by their GAQL names, one row per day (or per
    week, month or year: the period's segment instead of `segments.date`, which the filter still
    needs; a range ending mid-period returns that period's days so far). A range (the whole
    window as one row per object) selects no date segment at all: the filter alone makes
    Google count the range. A period segment the customer picked too is selected once."""
    select = ", ".join(
        dict.fromkeys(
            _gaql(name, window.period)
            for name in _names(config)
            if not (window.period is Period.RANGE and name == "date")
        )
    )
    return (
        f"SELECT {select} FROM {CATALOG.level_api_name(config.level)} WHERE segments.date "
        f"BETWEEN '{window.start.isoformat()}' AND '{window.end.isoformat()}'"
    )


def _gaql_labels() -> dict[str, str]:
    """Our label of each GAQL field; metrics and segments also by the short name Google writes
    ('impressions' as well as 'metrics.impressions')."""
    labels = {}
    for field in CATALOG.fields:
        gaql = CATALOG.api_name_of(field.name)
        labels[gaql] = CATALOG.label_of(field.name)
        if gaql.startswith(("metrics.", "segments.")):
            labels.setdefault(gaql.split(".", 1)[1], labels[gaql])
    return labels


_SEGMENT_WITH_METRICS = re.compile(
    r"'([a-z0-9_.]+)'\(unsupported metrics: ((?:'[a-z0-9_.]+',? ?)+)\)"
)
_PAIR = re.compile(r"'([a-z0-9_.]+)' and '([a-z0-9_.]+)'")


def _refusal_sentence(messages: Sequence[str]) -> str | None:
    """Our sentence for the two refusals the picker greys out ahead (a segment beside metrics it
    can't have, two fields that clash), in our labels; None when Google said anything else or
    named a field we don't have."""
    labels = _gaql_labels()
    beside: list[str] = []
    pairs: list[str] = []
    for message in messages:
        found = _SEGMENT_WITH_METRICS.findall(message)
        clashes = _PAIR.findall(message) if "may not be selected together" in message else []
        if found:
            for segment, metrics in found:
                names = re.findall(r"'([a-z0-9_.]+)'", metrics)
                if segment not in labels or any(n not in labels for n in names):
                    return None
                beside.append(f"{labels[segment]} beside {', '.join(labels[n] for n in names)}")
        elif clashes:
            for first, second in clashes:
                if first not in labels or second not in labels:
                    return None
                pairs.append(f"{labels[first]} with {labels[second]}")
        else:
            return None
    if beside and not pairs:
        many = len(beside) > 1
        return (
            f"Google Ads can't give {', or '.join(beside)}: untick those metrics, "
            f"or make a second pipeline for {'them' if many else 'it'}."
        )
    if pairs and not beside:
        return (
            f"Google Ads can't combine {', '.join(pairs)}. "
            "Choose fewer fields, or make a second pipeline for the others."
        )
    return None


def _labelled(message: str) -> str:
    """Google's message with each GAQL field it quotes in our label: 'segments.device' and,
    as Google also writes metrics, 'impressions' become "Device" and "Impressions"."""
    labels = _gaql_labels()
    return re.sub(
        r"'([a-z0-9_.]+)'",
        lambda quoted: f'"{labels[quoted[1]]}"' if quoted[1] in labels else quoted[0],
        message,
    )


def _at(row: Mapping[str, Any], gaql: str) -> Any:
    """A GAQL field in a REST answer row, each part camel-cased: `metrics.cost_micros` is
    row.metrics.costMicros, `ad_group_criterion.keyword.text` row.adGroupCriterion.keyword.text."""
    value: Any = row
    for part in gaql.split("."):
        value = value.get(_camel(part)) if isinstance(value, dict) else None
    return value


def _camel(name: str) -> str:
    head, *rest = name.split("_")
    return head + "".join(p.title() for p in rest)


def _value(raw: Any, name: str) -> Any:
    """Zero metrics are left out of the answer; int64 values come as text. A missing number
    that isn't an additive metric (a Quality Score Google has too little data for, an
    impression share) stays empty: 0 would be false. A list (final URLs) is one text, its
    items joined by ", "."""
    field = CATALOG.get(name)
    if (
        raw is None
        and field is not None
        and (field.kind is FieldKind.DIMENSION or not field.additive)
    ):
        return None
    kind = CATALOG.type_of(name)
    if kind is FieldType.DATE:
        text = str(raw)
        return dt.date(int(text), 1, 1) if len(text) == 4 else dt.date.fromisoformat(text)
    if kind is FieldType.INTEGER:
        return int(raw or 0)
    if kind is FieldType.NUMBER:
        number = int(raw or 0) if name in MICROS else float(raw or 0)
        return number / 1_000_000 if name in MICROS else number
    if kind is FieldType.BOOLEAN:
        return None if raw is None else bool(raw)
    if isinstance(raw, list):
        return ", ".join(str(item) for item in raw)
    return None if raw is None else str(raw)


source = GoogleAdsSource()
# What AI clients may change, with Editing (docs/mcp.md, section 11): the typed changes, then
# any change of the whole API (api_call, the registry in api_surface.json).
actions = (
    SetStatus(source),
    SetDailyBudget(source),
    AddNegativeKeywords(source),
    ApiCall(source),
)
# What AI clients may read beyond reports, with Reporting: any read of the API, and the registry.
reads = (ApiRead(source), ListOperations(SURFACE))
