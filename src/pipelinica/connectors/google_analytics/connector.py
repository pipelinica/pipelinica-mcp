"""Google Analytics 4 source: daily rows of a GA4 property's report (the customer's dimensions
and metrics, one row per day and dimension values) from the GA4 Data API (v1beta, REST), read
with the customer's own Google connection. The property list comes from the Admin API. A new
connector: legacy's Universal Analytics one read the Reporting API v4, shut down in 2024.

Facts from Google's documentation (2026-11-19): every value arrives as text, `date` as YYYYMMDD
in the property's time zone; a report pages by `offset` and `limit` (at most 250,000 rows) up to
its `rowCount`; rows whose metrics are all zero are left out; a report takes at most 9
dimensions and 10 metrics; each report costs the property's hourly and daily token quota.
"""

import datetime as dt
import re
import threading
import time
from collections import OrderedDict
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
    period_of,
    setting,
)
from pipelinica.connectors.google_analytics import _admin, _schema_page
from pipelinica.connectors.google_analytics._errors import QueryRefused, api_error
from pipelinica.connectors.kit import http, signals
from pipelinica.connectors.kit.catalog import catalog_of
from pipelinica.connectors.kit.pagination import paginate
from pipelinica.connectors.kit.windows import split_window

DATA_URL = "https://analyticsdata.googleapis.com/v1beta"
ADMIN_URL = "https://analyticsadmin.googleapis.com/v1beta"
CATALOG = catalog_of(__file__)
KNOWN = frozenset(f.name for f in CATALOG.fields)
# Rows a report page asks for: well under Google's 250,000, so a page stays a small batch.
PAGE_ROWS = 50_000
# Days a report asks for at once: a first load of years is split into months.
CHUNK_DAYS = 31
# Metrics a report takes at once (Google's limit).
MAX_METRICS = 10
# The dimension GA4 counts a longer period by, in place of `date`: its value is the period's
# label (YYYYWW of the ISO year's Monday-start weeks, YYYYMM, YYYY).
PERIOD_DIMENSIONS = {
    Period.WEEK: "isoYearIsoWeek",
    Period.MONTH: "yearMonth",
    Period.YEAR: "year",
}
# GA4's compatibility answers (`compatible`), per (property, picks), the latest kept: module
# state, as the source object is shared between threads and keeps none.
COMPATIBLE_KEPT = 1024
_COMPATIBLE: OrderedDict[tuple[str, frozenset[str]], tuple[float, frozenset[str]]] = OrderedDict()
# The hint's limits: seconds for GA4's answer, and how long an answer and a failure are kept.
HINT_TIMEOUT = 8.0
ANSWER_KEPT = 3600.0
FAILURE_KEPT = 60.0
_COMPATIBLE_LOCK = threading.Lock()
# Our menu names by GA4's names.
_BY_API = {CATALOG.api_name_of(f.name): f.name for f in CATALOG.fields if not f.always}
# The metric a probe trial puts beside a dimension (`trial_base`).
BASE_METRIC = "active_users"
# Google Ads metrics: GA4 takes them only beside a session campaign ("Please add
# sessionCampaignName", in every property tried, 2026-11-19), and a probe trial adds this one.
CAMPAIGN_ONLY = frozenset(
    {
        "advertiserAdClicks",
        "advertiserAdCost",
        "advertiserAdImpressions",
        "advertiserAdCostPerClick",
        "advertiserAdCostPerKeyEvent",
        "returnOnAdSpend",
    }
)
CAMPAIGN = "session_campaign_name"
# Rolling metrics: for a window GA4 gives the sum of their days, which is no window figure (DAU /
# MAU over 14 days of OKO.press came to 0.93, 7-day users to 5.9 million; 2026-11-19).
SUMMED_DAYS = frozenset(
    {"active7DayUsers", "active28DayUsers", "dauPerMau", "dauPerWau", "wauPerMau"}
)
# Those metrics by our names: greyed in the picker for rows longer than a day.
ROLLING = frozenset(f.name for f in CATALOG.fields if CATALOG.api_name_of(f.name) in SUMMED_DAYS)
# The Admin API's largest page of account summaries.
SUMMARIES_PAGE = 200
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
            raise ValueError(f"unknown Google Analytics fields: {unknown}")
        return value


class GoogleAnalyticsSourceConfig(ConnectorConfig):
    """`pipelines/{id}.source.google_analytics`."""

    property_id: str = Field(
        json_schema_extra=setting("Property", SettingKind.CHOICE, label_key="property_name")
    )
    schema_fields: SchemaFields = Field(
        json_schema_extra=setting("Fields", SettingKind.FIELDS, label_key="schema_name")
    )

    @field_validator("property_id", mode="before")
    @classmethod
    def _digits(cls, value: Any) -> Any:
        """A GA4 property id, as digits or as the API names it (`properties/123`)."""
        text = str(value).strip().removeprefix("properties/")
        if not (text.isascii() and text.isdigit()):
            raise ValueError("a Google Analytics 4 property id is a number")
        return text


class GoogleAnalyticsSource(Source[GoogleAnalyticsSourceConfig]):
    config_model = GoogleAnalyticsSourceConfig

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
        """Every GA4 property the connection can read, named "Property (Account)"."""
        if key != "property_id":
            return super().options(key, chosen, ctx)
        session = self._session(ctx)

        def page(token: str | None) -> tuple[list[Any], str | None]:
            params: dict[str, str | int] = {"pageSize": SUMMARIES_PAGE}
            if token:
                params["pageToken"] = token
            answer = self._call(ctx, session, "GET", f"{ADMIN_URL}/accountSummaries", params=params)
            return list(answer.get("accountSummaries") or []), answer.get("nextPageToken") or None

        options = []
        for account in paginate(page):
            account_name = str(account.get("displayName") or "").strip()
            for prop in account.get("propertySummaries") or []:
                property_id = str(prop.get("property", "")).removeprefix("properties/")
                name = str(prop.get("displayName") or "").strip() or property_id
                label = f"{name} ({account_name})" if account_name else name
                options.append(Option(id=property_id, label=label))
        return sorted(options, key=lambda o: (o.label.casefold(), o.id))

    def check(self, key: str, chosen: Mapping[str, Any], ctx: Ctx) -> Mapping[str, Any]:
        """Asks Google whether it runs the report: the run's own report for yesterday, one row.
        Google names what it refuses (a field it doesn't know, fields it won't combine, too
        many); no list of its rules is kept here (docs/field-selection.md)."""
        if key != "schema_fields":
            return super().check(key, chosen, ctx)
        config = self.parse_config(chosen)
        day = dt.datetime.now(dt.UTC).date() - dt.timedelta(days=1)
        period = period_of(chosen)  # the period's own dimension, as a run asks it
        rolling = [n for n in _names(config) if CATALOG.api_name_of(n) in SUMMED_DAYS]
        if period is not Period.DAY and rolling:
            # GA4 takes them per period but defines them per day: no figure for the period
            # (a month's 28-day users came to 0.07 to 0.09 of its days' sum, staging 2026-11-21).
            labels = ", ".join(CATALOG.label_of(n) for n in rolling)
            raise FieldsRefused(
                f"{rolling} per {period}",
                user_message=f"Google Analytics counts {labels} for each day only: untick them, "
                "or keep one row a day.",
            )
        body = {**_report(config, check_window(chosen, day)), "limit": 1}
        try:
            self._call(ctx, self._session(ctx), "POST", _run_report(config), json=body)
        except QueryRefused as exc:
            raise FieldsRefused(str(exc), user_message=_refusal(exc.said)) from exc
        return {}

    def fetch(
        self, config: GoogleAnalyticsSourceConfig, window: Window | None, ctx: Ctx
    ) -> Iterator[pa.RecordBatch]:
        if window is None:
            raise ConnectorError(ErrorKind.BUG, "the Google Analytics source is incremental")
        names = _names(config)
        session = self._session(ctx)
        for chunk in split_window(window, CHUNK_DAYS):
            report = _report(config, chunk)

            def page(offset: int | None, report: dict[str, Any] = report) -> tuple[Any, int | None]:
                start = offset or 0
                body = {**report, "offset": start, "limit": PAGE_ROWS}
                answer = self._call(ctx, session, "POST", _run_report(config), json=body)
                _warn(answer, ctx)
                rows = answer.get("rows") or []
                after = start + len(rows)
                more = bool(rows) and after < int(answer.get("rowCount") or 0)
                # One item per page: a page becomes one batch.
                return [rows], after if more else None

            for rows in paginate(page):
                if rows:
                    yield to_batch(rows, names, window.period, chunk.start)

    def totals(
        self,
        config: GoogleAnalyticsSourceConfig,
        names: Sequence[str],
        window: Window,
        ctx: Ctx,
        *,
        daily: bool,
    ) -> list[dict[str, str | float | None]]:
        """The property's totals: catalog metrics, and any other name as a GA4 metric
        (`engagementRate`), as Google gives them (text). A report takes 10 metrics, so more are
        asked in several, joined by day.

        Each is asked by `date`, the window's figure being the report's TOTAL row: without
        `date`, GA4 refuses Search Console metrics, and a rolling metric in the request makes
        it sum every metric's days (OKO.press's active users over 14 days came to 1,065,725
        instead of 773,898; 2026-11-19). Google Ads metrics are asked by session campaign (the
        TOTAL row is the property's), a day a report, with every other name when all fit in one
        report: GA4 totals an Ads ratio from the request's own metrics (cost per key event with
        Key events beside it is cost / all key events, 3.06; without, cost / the key events of
        Ads campaigns' sessions, 653.80; 2026-11-04). A rolling metric has no window figure."""
        session = self._session(ctx)
        asked = {name: CATALOG.api_name_of(name) if name in KNOWN else name for name in names}
        merged: dict[str, dict[str, str | float | None]] = {}
        ads = any(api in CAMPAIGN_ONLY for api in asked.values())
        together = ads and len(asked) <= MAX_METRICS
        by_date = [(n, a) for n, a in asked.items() if not together and a not in CAMPAIGN_ONLY]
        by_campaign = [(n, a) for n, a in asked.items() if together or a in CAMPAIGN_ONLY]
        for start in range(0, len(by_date), MAX_METRICS):
            part = dict(by_date[start : start + MAX_METRICS])
            rows, total = self._totals_report(ctx, session, config, part, window, by_day=True)
            for day, values in rows.items() if daily else [("", total)]:
                merged.setdefault(day, {}).update(values)
        spans = split_window(window, 1) if daily else [window]
        for start in range(0, len(by_campaign), MAX_METRICS):
            part = dict(by_campaign[start : start + MAX_METRICS])
            for span in spans:
                _, total = self._totals_report(ctx, session, config, part, span, by_day=False)
                key = span.start.strftime("%Y%m%d") if daily else ""
                if total:
                    merged.setdefault(key, {}).update(total)
        if not daily:
            for values in merged.values():
                values.update({n: None for n in values if asked[n] in SUMMED_DAYS})
        return [merged[day] for day in sorted(merged)]

    def _totals_report(
        self,
        ctx: Ctx,
        session: requests.Session,
        config: GoogleAnalyticsSourceConfig,
        part: Mapping[str, str],
        window: Window,
        *,
        by_day: bool,
    ) -> tuple[dict[str, dict[str, str | float | None]], dict[str, str | float | None]]:
        """One report of `part` (GA4 metrics by our names), by `date` or by session campaign:
        its rows by day (by `date` only) and its TOTAL row, empty where GA4 has no rows."""
        dimension = "date" if by_day else CATALOG.api_name_of(CAMPAIGN)
        body: dict[str, Any] = {
            "dateRanges": [_range(window)],
            "dimensions": [{"name": dimension}],
            "metrics": [{"name": metric} for metric in part.values()],
            "metricAggregations": ["TOTAL"],
        }
        body |= {"keepEmptyRows": True, "orderBys": [_by("date")]} if by_day else {"limit": 1}
        answer = self._call(ctx, session, "POST", _run_report(config), json=body)

        def values(row: Mapping[str, Any]) -> dict[str, str | float | None]:
            cells = row.get("metricValues") or []
            return dict(zip(part, [c.get("value") for c in cells], strict=True)) if cells else {}

        rows = (answer.get("rows") or []) if by_day else []
        totals = answer.get("totals") or [{}]
        return {r["dimensionValues"][0]["value"]: values(r) for r in rows}, values(totals[0])

    def compatible(
        self,
        key: str,
        level: str | None,
        chosen: Sequence[str],
        answered: Mapping[str, Any],
        ctx: Ctx,
    ) -> frozenset[str]:
        """The fields GA4 says don't combine with the others in the picks, in the chosen
        property (checkCompatibility, per property: custom definitions differ), the picks that
        clash among themselves included. A hint for the picker: one quick ask, no retry; each
        answer kept an hour per property and picks, a failure a minute (it greys nothing)."""
        if key != "schema_fields":
            return super().compatible(key, level, chosen, answered, ctx)
        property_id = str(answered.get("property_id") or "").removeprefix("properties/")
        picks = frozenset(name for name in chosen if name in KNOWN)
        # Rows longer than a day can't have the rolling metrics (check() refuses them): greyed
        # without an ask, a ticked one among them (owner, 2026-11-22).
        ruled = ROLLING if picks and period_of(answered) is not Period.DAY else frozenset()
        if not (property_id.isascii() and property_id.isdigit()) or not picks:
            return ruled
        remembered = (property_id, picks)
        now = self._clock()
        with _COMPATIBLE_LOCK:
            kept = _COMPATIBLE.get(remembered)
            if kept is not None and kept[0] > now:
                _COMPATIBLE.move_to_end(remembered)
                return kept[1] | ruled
        found, keep = self._incompatible(property_id, picks, ctx)
        with _COMPATIBLE_LOCK:
            _COMPATIBLE[remembered] = (now + keep, found)
            _COMPATIBLE.move_to_end(remembered)
            while len(_COMPATIBLE) > COMPATIBLE_KEPT:
                _COMPATIBLE.popitem(last=False)
        return found | ruled

    def _incompatible(
        self, property_id: str, picks: frozenset[str], ctx: Ctx
    ) -> tuple[frozenset[str], float]:
        """GA4's answer for the picks, and how long to keep it."""
        names = sorted(picks - {"date"})
        body = {
            "dimensions": [{"name": "date"}]
            + [{"name": CATALOG.api_name_of(n)} for n in names if _is_dimension(n)],
            "metrics": [{"name": CATALOG.api_name_of(n)} for n in names if not _is_dimension(n)],
            "compatibilityFilter": "INCOMPATIBLE",
        }
        url = f"{DATA_URL}/properties/{property_id}:checkCompatibility"
        try:
            response = self._session(ctx).request("POST", url, json=body, timeout=HINT_TIMEOUT)
            if response.status_code >= 400:
                raise api_error(response)
            answer: dict[str, Any] = response.json()
        except (ConnectorError, google.auth.exceptions.RefreshError, ValueError) as exc:
            ctx.logger.warning("Google Analytics compatibility not read: %s", exc)
            return frozenset(), FAILURE_KEPT
        except requests.RequestException as exc:  # its text can hold the URL
            ctx.logger.warning("Google Analytics compatibility not read: %s", type(exc).__name__)
            return frozenset(), FAILURE_KEPT
        said = [
            str((item.get(part) or {}).get("apiName") or "")
            for field, part in (
                ("dimensionCompatibilities", "dimensionMetadata"),
                ("metricCompatibilities", "metricMetadata"),
            )
            for item in answer.get(field) or []
        ]
        return frozenset(_BY_API[n] for n in said if n in _BY_API), ANSWER_KEPT

    def trial_base(self, key: str, level: str | None, name: str, ctx: Ctx) -> list[str] | None:
        """The probe tries a dimension next to Active users, and a metric beside `date` alone:
        the first preset mixes session metrics, which GA4 won't combine with event- or
        item-scoped dimensions (campaign, CM360, items), nor item metrics with event ones. GA4's
        checkCompatibility said Active users goes with every kind of dimension (2026-11-19). A
        Google Ads metric goes beside Session campaign (`CAMPAIGN_ONLY`)."""
        if _is_dimension(name):
            return [BASE_METRIC]
        return [CAMPAIGN] if CATALOG.api_name_of(name) in CAMPAIGN_ONLY else []

    def api_watch(self, ctx: signals.WatchCtx) -> signals.ApiWatch:
        return _schema_page.watch(ctx)

    def _call(
        self,
        ctx: Ctx,
        session: requests.Session,
        method: str,
        url: str,
        *,
        json: Mapping[str, Any] | None = None,
        params: Mapping[str, str | int] | None = None,
    ) -> dict[str, Any]:
        def once() -> dict[str, Any]:
            try:
                response = session.request(
                    method, url, json=json, params=params, timeout=http.REQUEST_TIMEOUT
                )
            except google.auth.exceptions.RefreshError as exc:
                raise refresh_error(exc) from exc
            except requests.RequestException as exc:
                raise http.network_error("Google Analytics", exc) from exc
            if response.status_code >= 400:
                raise api_error(response)
            answer: dict[str, Any] = response.json()
            return answer

        return http.retried(once, ctx, sleep=self._sleep)


def to_batch(
    rows: list[Mapping[str, Any]],
    names: list[str],
    period: Period = Period.DAY,
    start: dt.date | None = None,
) -> pa.RecordBatch:
    """Report rows as a batch of the catalog fields `names` (`date`, the dimensions, then the
    metrics: the order the report asked for them). For a longer period `date` is the first day
    of the period GA4 labels the row with; a picked dimension that is that label shares its cell.
    A range has no label: `date` is `start`, the range's first day."""
    dimensions = [n for n in names if _is_dimension(n)]
    metrics = [n for n in names if not _is_dimension(n)]
    asked = _dimensions(names, period)
    columns: dict[str, list[Any]] = {name: [] for name in names}
    for row in rows:
        cells = row.get("dimensionValues") or []
        for name in dimensions:
            if name == "date" and period is Period.RANGE:
                columns[name].append(start)
                continue
            index = 0 if name == "date" else asked.index(CATALOG.api_name_of(name))
            raw = cells[index].get("value")
            columns[name].append(
                _period_start(raw, period) if name == "date" else _value(raw, name)
            )
        for name, cell in zip(metrics, row.get("metricValues") or [], strict=True):
            columns[name].append(_value(cell.get("value"), name))
    return pa.RecordBatch.from_pydict(columns, schema=CATALOG.arrow_schema(names))


def _names(config: GoogleAnalyticsSourceConfig) -> list[str]:
    """`date`, the picked dimensions, then the picked metrics: as the report returns them."""
    picked = list(dict.fromkeys(config.schema_fields.fields))
    return [
        "date",
        *(n for n in picked if _is_dimension(n) and n != "date"),
        *(n for n in picked if not _is_dimension(n)),
    ]


def _dimensions(names: list[str], period: Period) -> list[str]:
    """The report's dimensions by GA4's names: the period's (`date` for a day), then the picked
    ones, the period's label once if it was picked too. A range has no date dimension: GA4 counts
    one date range whole, so its rows are the picked dimensions' alone."""
    others = (CATALOG.api_name_of(n) for n in names if n != "date" and _is_dimension(n))
    if period is Period.RANGE:
        return list(others)
    first = "date" if period is Period.DAY else PERIOD_DIMENSIONS[period]
    return [first, *(d for d in others if d != first)]


def _period_start(raw: Any, period: Period) -> dt.date | None:
    """The first day of the period GA4's label names, None for "(not set)"."""
    text = str(raw)
    if period is Period.DAY:
        return _value(raw, "date")  # type: ignore[no-any-return]
    if not text.isdigit():
        return None
    if period is Period.WEEK and len(text) == 6:
        return dt.date.fromisocalendar(int(text[:4]), int(text[4:]), 1)
    if period is Period.MONTH and len(text) == 6:
        return dt.date(int(text[:4]), int(text[4:]), 1)
    if period is Period.YEAR and len(text) == 4:
        return dt.date(int(text), 1, 1)
    return None


def _is_dimension(name: str) -> bool:
    field = CATALOG.get(name)
    if field is None:
        raise ConnectorError(ErrorKind.BUG, f"{name!r} is not in the catalog")
    if field.kind is not None:
        return field.kind is FieldKind.DIMENSION
    return field.type not in (FieldType.INTEGER, FieldType.NUMBER)


def _report(config: GoogleAnalyticsSourceConfig, window: Window) -> dict[str, Any]:
    """The runReport body: the picked fields by their GA4 names, one row per day (per period
    when the window has one: GA4 then counts each row's users over the whole period). Ordered
    by every dimension, `date` first: a row's dimension values are unique, so the order is
    total and offset pages neither repeat nor skip a row (Google orders only by `orderBys`)."""
    names = _names(config)
    dimensions = _dimensions(names, window.period)
    body: dict[str, Any] = {
        "dateRanges": [_range(window)],
        "metrics": [{"name": CATALOG.api_name_of(n)} for n in names if not _is_dimension(n)],
    }
    if dimensions:  # a range with no picked dimension is a report of one row
        body["dimensions"] = [{"name": d} for d in dimensions]
        body["orderBys"] = [_by(d) for d in dimensions]
    return body


def _run_report(config: GoogleAnalyticsSourceConfig) -> str:
    return f"{DATA_URL}/properties/{config.property_id}:runReport"


def _range(window: Window) -> dict[str, str]:
    return {"startDate": window.start.isoformat(), "endDate": window.end.isoformat()}


def _by(dimension: str) -> dict[str, Any]:
    return {"dimension": {"dimensionName": dimension}}


def _refusal(said: str) -> str:
    """Our sentence for Google's refusal: the fields it won't combine, or too many metrics,
    in our labels; any other refusal keeps Google's words with our labels."""
    labels = {CATALOG.api_name_of(f.name): CATALOG.label_of(f.name) for f in CATALOG.fields}
    remove = re.search(r"Please remove (.+?) to make the request compatible", said)
    if remove:
        named = [labels[w] for w in re.findall(r"[A-Za-z][A-Za-z0-9]*", remove[1]) if w in labels]
        if len(named) == 1:
            return (
                f"Google Analytics can't combine {named[0]} with your other picks: "
                "untick it, or make a second pipeline for it."
            )
        if named:
            return (
                f"Google Analytics can't combine {', '.join(named)} with your other picks: "
                "untick them, or make a second pipeline for them."
            )
    limit = re.search(r"limited to (\d+) metrics.*?This request is for (\d+) metrics", said, re.S)
    if limit:
        return (
            f"Google Analytics gives at most {limit[1]} metrics in one report. "
            f"You picked {limit[2]}: untick some, or make a second pipeline for the others."
        )
    return f"Google Analytics refused these fields: {_labelled(said)}"


def _labelled(message: str) -> str:
    """Google's message with each GA4 name it quotes in our label: `sessionSource` becomes
    "Session source"."""
    labels = {CATALOG.api_name_of(f.name): CATALOG.label_of(f.name) for f in CATALOG.fields}
    return re.sub(
        r"\b[a-z][A-Za-z0-9]+\b",
        lambda word: (
            f'"{labels[word[0]]}"' if word[0] in labels and word[0] != word[0].lower() else word[0]
        ),
        message,
    )


def _warn(answer: Mapping[str, Any], ctx: Ctx) -> None:
    """Logs what GA4 says it did to the figures (thresholds, sampling, rows folded into
    "(other)"): the export goes on, as the GA4 UI shows them."""
    meta = answer.get("metadata") or {}
    said = [
        what
        for what, flag in (
            ("thresholds applied", meta.get("subjectToThresholding")),
            ("sampled", meta.get("samplingMetadatas")),
            ('rows folded into "(other)"', meta.get("dataLossFromOtherRow")),
        )
        if flag
    ]
    if said:
        ctx.logger.warning("Google Analytics report: %s", ", ".join(said))


def _value(raw: Any, name: str) -> Any:
    """Every value arrives as text; dates as YYYYMMDD."""
    kind = CATALOG.type_of(name)
    if raw is None:
        return None
    if kind is FieldType.DATE:
        text = str(raw)
        if not (len(text) == 8 and text.isdigit()):
            return None  # "(not set)"
        return dt.date(int(text[:4]), int(text[4:6]), int(text[6:]))
    if kind is FieldType.INTEGER:
        return int(float(raw))
    if kind is FieldType.NUMBER:
        return float(raw)
    return str(raw)


source = GoogleAnalyticsSource()
# A property's settings for AI clients (docs/mcp.md, section 11): read with Reporting, changed
# with Editing once the connection allows changes (`auth.edit_scopes`).
reads, actions = _admin.build(authorized_session, time.sleep)
