"""RTB House source: an advertiser's RTB stats from the Client's panel API (v5), one row per day
split by the breakdowns picked (legacy: per subcampaign). Plain `requests` with HTTP Basic auth
instead of legacy's `rtbhouse-sdk` 8.0.0 (a thin wrapper of the same endpoints).

Facts from the real API (2026-11-15, read-only on a stored connection): days are UTC
(`utcOffsetHours` is refused); every number comes as a float, counts too; days without delivery
come back with null metrics; `countConvention` is required with a conversion metric and refused
without one; a result above about 100,000 rows is refused ("Too many rows to return"), so a window
is fetched in parts of at most 90 days, halved while RTB House still refuses one. The rows of a
day, summed, equal the advertiser's own summary stats exactly.
"""

import datetime as dt
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, wait
from typing import Any

import pyarrow as pa
import requests
import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator

from pipelinica.connectors.base import (
    ConnectorConfig,
    ConnectorError,
    Ctx,
    ErrorKind,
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
from pipelinica.connectors.kit import http, signals
from pipelinica.connectors.kit.catalog import catalog_of
from pipelinica.connectors.kit.surface import ListOperations
from pipelinica.connectors.kit.windows import split_window
from pipelinica.connectors.rtb_house._actions import SetAdvertiserStatus, SetCampaignStatus
from pipelinica.connectors.rtb_house._errors import (
    LOGIN_REFUSED,
    RECONNECT,
    ParamsRefused,
    TooManyRows,
    api_error,
    classify,
)
from pipelinica.connectors.rtb_house._surface import SURFACE, ApiRead

BASE_URL = "https://api.panel.rtbhouse.com/v5"
# What the weekly API check reads: the rtb-stats part of RTB House's public OpenAPI file.
WATCH_URL = "https://api.panel.rtbhouse.com/api/docs/path_rtb_dpa_stats_api.yaml"
CHUNK_DAYS = 90
CATALOG = catalog_of(__file__)
DIMENSIONS = frozenset(f.name for f in CATALOG.fields if f.group == "group_by")
METRICS = frozenset(f.name for f in CATALOG.fields if f.group == "metrics")
# Legacy's `group_by` starts with it; here it is the `date` every row has.
DAY = "day"
# The menu's breakdowns in the catalog's order, and its metrics with RTB House's names.
CATALOG_DIMENSIONS = [f.name for f in CATALOG.fields if f.group == "group_by"]
CATALOG_METRICS = {
    f.name: CATALOG.api_name_of(f.name) for f in CATALOG.fields if f.group == "metrics"
}
LEGACY_METRICS = [
    "impsCount", "clicksCount", "campaignCost", "conversionsCount", "conversionsValue",
]  # fmt: skip
# RTB House requires a count convention with these metrics and refuses one without them.
CONVERSION_METRICS = frozenset(
    {"conversionsCount", "conversionsValue", "cr", "ecpa", "roas", "ecps"}
)
# Legacy's convention: RTB House's "Last Click 30d".
COUNT_CONVENTION = "ATTRIBUTED"
# RTB House's compatibility answers (`compatible`), per (advertiser, ticked breakdowns), the latest
# kept: module state, as the source object is shared between threads and keeps none.
COMPATIBLE_KEPT = 1024
_COMPATIBLE: OrderedDict[tuple[str, frozenset[str]], tuple[float, frozenset[str]]] = OrderedDict()
_COMPATIBLE_LOCK = threading.Lock()
# The hint's limits: seconds for one request, seconds for all the asks together, and how long an
# answer and a failure are kept.
HINT_TIMEOUT = 4.0
HINT_TOTAL = 4.5
ANSWER_KEPT = 3600.0
FAILURE_KEPT = 60.0
# The metric a breakdown ask carries (every advertiser offers it).
ASK_METRIC = "impsCount"


class SchemaFields(BaseModel):
    """Legacy's `schema_fields`; its defaults are legacy's (rtb_house.py)."""

    model_config = ConfigDict(extra="ignore", frozen=True)

    group_by: list[str] = Field(default_factory=lambda: ["subcampaign"])
    # RTB House, not this model, says which metrics an advertiser offers: `check()` asks.
    metrics: list[str] = Field(default_factory=lambda: list(LEGACY_METRICS))

    @field_validator("group_by")
    @classmethod
    def _known_breakdowns(cls, value: list[str]) -> list[str]:
        picked = [name for name in value if name != DAY]
        unknown = sorted(set(picked) - DIMENSIONS)
        if unknown:
            raise ValueError(f"unknown RTB House breakdowns: {unknown}")
        return picked

    @field_validator("metrics")
    @classmethod
    def _known_metrics(cls, value: list[str]) -> list[str]:
        unknown = sorted(set(value) - METRICS)
        if unknown:
            raise ValueError(f"unknown RTB House metrics: {unknown}")
        return value


class RtbHouseSourceConfig(ConnectorConfig):
    """`pipelines/{id}.source.rtb_house`. The wizard stores a preset's breakdowns and metrics in
    `schema_fields` (and its name in `schema_name`)."""

    # The advertiser's hash, as legacy's wizard stored it from `/advertisers`.
    advertiser_id: str = Field(
        pattern=r"^[A-Za-z0-9]+$",
        json_schema_extra=setting("Advertiser", SettingKind.CHOICE, label_key="advertiser_name"),
    )
    schema_fields: SchemaFields = Field(
        json_schema_extra=setting("Fields", SettingKind.FIELDS, label_key="schema_name"),
    )

    @property
    def dimensions(self) -> list[str]:
        return list(dict.fromkeys(self.schema_fields.group_by))

    @property
    def metrics(self) -> list[str]:
        return list(dict.fromkeys(self.schema_fields.metrics))


class RtbHouseSource(Source[RtbHouseSourceConfig]):
    config_model = RtbHouseSourceConfig

    def __init__(
        self,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._sleep = sleep
        self._clock = clock

    def classify(self, exc: Exception) -> ErrorKind:
        return classify(exc)

    def options(self, key: str, chosen: Mapping[str, Any], ctx: Ctx) -> list[Option]:
        """The advertisers the login can read (one answer, no pages)."""
        if key != "advertiser_id":
            return super().options(key, chosen, ctx)
        listed = [
            Option(id=str(a["hash"]), label=str(a.get("name") or a["hash"]))
            for a in self._get(ctx, "/advertisers", {})
        ]
        return sorted(listed, key=lambda option: (option.label.casefold(), option.id))

    def check_login(self, ctx: Ctx) -> None:
        """Legacy's check: the login works when RTB House lists its advertisers."""
        try:
            self._get(ctx, "/advertisers", {})
        except ConnectorError as exc:
            if exc.user_message != RECONNECT:
                raise
            # The login typed into the form, not a stored connection's.
            raise ConnectorError(exc.kind, str(exc), user_message=LOGIN_REFUSED) from exc

    def fetch(
        self, config: RtbHouseSourceConfig, window: Window | None, ctx: Ctx
    ) -> Iterator[pa.RecordBatch]:
        if window is None:
            raise ConnectorError(ErrorKind.BUG, "the RTB House source is incremental: no window")
        # A period is asked whole, one request each (RTB House's counts are per request), and
        # never split: CHUNK_DAYS and the halving are for days.
        chunks = (
            split_window(window, CHUNK_DAYS) if window.period is Period.DAY else window.periods()
        )
        for chunk in chunks:
            for rows in self._stats(ctx, config, chunk):
                if rows:
                    day = None if chunk.period is Period.DAY else chunk.start
                    yield to_batch(rows, config.dimensions, config.metrics, day)

    def check(self, key: str, chosen: Mapping[str, Any], ctx: Ctx) -> Mapping[str, Any]:
        """Asks RTB House whether it takes the breakdowns and metrics: yesterday's stats, as a
        run asks them. RTB House names the metrics an advertiser doesn't offer and refuses
        breakdowns that don't combine; no list of its rules is kept here
        (docs/field-selection.md)."""
        if key != "schema_fields":
            return super().check(key, chosen, ctx)
        config = self.parse_config(chosen)
        day = dt.datetime.now(dt.UTC).date() - dt.timedelta(days=1)
        try:
            # A period's request has no day key, as a run asks it.
            window = check_window(chosen, day)
            self._get(ctx, _stats_path(config), _params(config, window))
        except ParamsRefused as exc:
            raise FieldsRefused(str(exc), user_message=_refusal(exc, config)) from exc
        return {}

    def compatible(
        self,
        key: str,
        level: str | None,
        chosen: Sequence[str],
        answered: Mapping[str, Any],
        ctx: Ctx,
    ) -> frozenset[str]:
        """The fields RTB House says don't fit the picks, for the chosen advertiser: each
        breakdown not ticked is asked beside the ticked ones (alone when none is ticked;
        yesterday's stats, as `check()` asks) and greyed when RTB House refuses the combination
        or says the advertiser doesn't offer it, the ticked ones are asked among themselves, and
        one ask with every metric names those the advertiser doesn't offer. A hint for the
        picker: the asks run in parallel, one short try each, all within HINT_TOTAL (an ask not
        done in time is no answer); the answer is kept an hour per advertiser and ticked
        breakdowns, a failure a minute (what failed greys nothing)."""
        if key != "schema_fields":
            return super().compatible(key, level, chosen, answered, ctx)
        advertiser = str(answered.get("advertiser_id") or "")
        if not advertiser.isascii() or not advertiser.isalnum():
            return frozenset()
        if not (ctx.credentials.get("login") and ctx.credentials.get("password")):
            return frozenset()
        ticked = [n for n in CATALOG_DIMENSIONS if n in chosen]
        remembered = (advertiser, frozenset(ticked))
        now = self._clock()
        with _COMPATIBLE_LOCK:
            kept = _COMPATIBLE.get(remembered)
            if kept is not None and kept[0] > now:
                _COMPATIBLE.move_to_end(remembered)
                return kept[1]
        found, keep = self._incompatible(advertiser, ticked, ctx)
        with _COMPATIBLE_LOCK:
            _COMPATIBLE[remembered] = (now + keep, found)
            _COMPATIBLE.move_to_end(remembered)
            while len(_COMPATIBLE) > COMPATIBLE_KEPT:
                _COMPATIBLE.popitem(last=False)
        return found

    def _incompatible(
        self, advertiser: str, ticked: list[str], ctx: Ctx
    ) -> tuple[frozenset[str], float]:
        """RTB House's refusals for the breakdowns and metrics, and how long to keep them."""
        day = dt.datetime.now(dt.UTC).date() - dt.timedelta(days=1)
        window = Window(day, day)
        asks: list[tuple[str, list[str], list[str]]] = [
            ("metrics", [], list(CATALOG_METRICS))
        ]  # (what the refusal names, breakdowns, metrics)
        asks += [
            (name, [*ticked, name], [ASK_METRIC])
            for name in CATALOG_DIMENSIONS
            if name not in ticked
        ]
        if len(ticked) > 1:
            asks.append(("ticked", ticked, [ASK_METRIC]))
        path = f"/advertisers/{advertiser}/rtb-stats"

        def ask(item: tuple[str, list[str], list[str]]) -> frozenset[str] | None:
            what, dimensions, metrics = item
            try:
                self._request(ctx, path, _ask_params(dimensions, metrics, window), HINT_TIMEOUT)
            except ParamsRefused as exc:
                if what == "metrics":
                    return frozenset(m for m, api in CATALOG_METRICS.items() if api in exc.refused)
                if not exc.combination:
                    if what in CATALOG_DIMENSIONS and CATALOG.api_name_of(what) in exc.refused:
                        return frozenset({what})  # the advertiser doesn't offer this breakdown
                    # otherwise not a verdict on the breakdowns
                    ctx.logger.warning("RTB House compatibility not read: %s", exc)
                    return None
                return frozenset(ticked) if what == "ticked" else frozenset({what})
            except (ConnectorError, ValueError) as exc:
                ctx.logger.warning("RTB House compatibility not read: %s", exc)
                return None
            return frozenset()

        pool = ThreadPoolExecutor(max_workers=len(asks))
        futures = [pool.submit(ask, item) for item in asks]
        pool.shutdown(wait=False)  # never wait for a slow ask
        wait(futures, timeout=HINT_TOTAL)
        answers = [f.result() if f.done() and not f.exception() else None for f in futures]
        found: frozenset[str] = frozenset().union(*(a for a in answers if a is not None))
        return found, FAILURE_KEPT if None in answers else ANSWER_KEPT

    def totals(
        self,
        config: RtbHouseSourceConfig,
        names: Sequence[str],
        window: Window,
        ctx: Ctx,
        *,
        daily: bool,
    ) -> list[dict[str, str | float | None]]:
        """The advertiser's summary stats, RTB House's own totals: per day, or one row for the
        window (grouped by advertiser)."""
        metrics = {name: CATALOG.api_name_of(name) for name in names}
        api = list(dict.fromkeys(metrics.values()))
        params: dict[str, Any] = {
            "dayFrom": window.start.isoformat(),
            "dayTo": window.end.isoformat(),
            "groupBy": DAY if daily else "advertiser",
            "metrics": "-".join(api),
        }
        if CONVERSION_METRICS & set(api):
            params["countConvention"] = COUNT_CONVENTION
        rows = self._get(ctx, f"/advertisers/{config.advertiser_id}/summary-stats", params)
        return [{name: _number(row.get(a)) for name, a in metrics.items()} for row in rows]

    def _stats(
        self, ctx: Ctx, config: RtbHouseSourceConfig, window: Window
    ) -> Iterator[list[dict[str, Any]]]:
        """The window's rows, in halves while RTB House finds the result too big."""
        try:
            rows = self._get(ctx, _stats_path(config), _params(config, window))
        except TooManyRows as exc:
            if window.period is not Period.DAY:  # a period's counts can't be split
                raise ConnectorError(
                    ErrorKind.USER_ACTION,
                    str(exc),
                    user_message=f"RTB House finds {_whole(window.period)} of these breakdowns "
                    "too big to return. Choose fewer breakdowns, or one row a day.",
                ) from exc
            if window.days == 1:
                raise
            middle = window.start + dt.timedelta(days=window.days // 2 - 1)
            yield from self._stats(ctx, config, Window(window.start, middle))
            yield from self._stats(ctx, config, Window(middle + dt.timedelta(days=1), window.end))
            return
        yield rows

    def api_watch(self, ctx: signals.WatchCtx) -> signals.ApiWatch:
        """The groupBy and metrics values rtb-stats takes, as RTB House's public OpenAPI file
        lists them (the `examples` of the two query parameters)."""
        spec = yaml.safe_load(signals.fetch(ctx.http, WATCH_URL))
        parameters = spec["rtb-stats"]["get"]["parameters"]
        listed = {
            str(p.get("name")): [str(name) for name in p.get("examples") or {}]
            for p in parameters
            if isinstance(p, dict)
        }
        names = [*listed.get("groupBy", []), *listed.get("metrics", [])]
        if not listed.get("groupBy") or not listed.get("metrics"):
            raise ValueError(
                f"no groupBy or metrics values in {WATCH_URL}: has its layout changed?"
            )
        return signals.ApiWatch(source=WATCH_URL, names=tuple(signals.ApiName(n) for n in names))

    def _get(self, ctx: Ctx, path: str, params: Mapping[str, Any]) -> list[dict[str, Any]]:
        return http.retried(
            lambda: self._request(ctx, path, params, http.REQUEST_TIMEOUT), ctx, sleep=self._sleep
        )

    def _request(
        self, ctx: Ctx, path: str, params: Mapping[str, Any], timeout: float
    ) -> list[dict[str, Any]]:
        """One try of a GET."""
        login, password = ctx.credentials.get("login"), ctx.credentials.get("password")
        if not login or not password:
            raise ConnectorError(
                ErrorKind.USER_ACTION, "missing login or password", user_message=RECONNECT
            )

        try:
            response = requests.get(
                BASE_URL + path,
                params=dict(params),
                auth=(str(login), str(password)),
                timeout=timeout,
            )
        except requests.RequestException as exc:
            raise http.network_error("RTB House", exc) from exc
        error = api_error(response)
        if error is not None:
            raise error
        try:
            data = response.json().get("data")
        except (ValueError, AttributeError):
            data = None
        if not isinstance(data, list):
            raise ConnectorError(ErrorKind.BUG, f"RTB House answered {path} without a data list")
        return data

    def _call(
        self,
        ctx: Ctx,
        method: str,
        path: str,
        params: Sequence[tuple[str, str]] = (),
        body: Mapping[str, Any] | None = None,
        *,
        once_only: bool = False,
        refusal: Callable[[requests.Response], ConnectorError | None] = api_error,
    ) -> Any:
        """One call whose answer's `data` may be a list or an object (the MCP's reads and
        changes). `once_only`: a change, sent once and never retried (a lost answer may hide a
        change made). `refusal` words an error answer."""
        login, password = ctx.credentials.get("login"), ctx.credentials.get("password")
        if not login or not password:
            raise ConnectorError(
                ErrorKind.USER_ACTION, "missing login or password", user_message=RECONNECT
            )

        def once() -> Any:
            try:
                response = requests.request(
                    method,
                    BASE_URL + path,
                    params=list(params),
                    json=body,
                    auth=(str(login), str(password)),
                    timeout=http.REQUEST_TIMEOUT,
                    allow_redirects=not once_only,
                )
            except requests.RequestException as exc:
                raise http.network_error("RTB House", exc) from exc
            if once_only and 300 <= response.status_code < 400:
                # A redirect of a change may have been followed elsewhere: not known to be made.
                raise ConnectorError(
                    ErrorKind.RETRYABLE,
                    f"RTB House answered {path} with a redirect ({response.status_code})",
                )
            error = refusal(response)
            if error is not None:
                raise error
            try:
                answer = response.json()
            except ValueError:
                answer = None
            if not isinstance(answer, dict) or "data" not in answer:
                if once_only:  # a success without a body: the change was made
                    return {}
                raise ConnectorError(ErrorKind.BUG, f"RTB House answered {path} without data")
            return answer["data"]

        if once_only:
            return once()
        return http.retried(once, ctx, sleep=self._sleep)


def _whole(period: Period) -> str:
    return "the whole date range" if period is Period.RANGE else f"a whole {period}"


def _stats_path(config: RtbHouseSourceConfig) -> str:
    return f"/advertisers/{config.advertiser_id}/rtb-stats"


def _params(config: RtbHouseSourceConfig, window: Window) -> dict[str, Any]:
    """The run's request: every row a day, split by the breakdowns. A longer period's window
    (one period) drops the day key: its rows are the period's, whole ("advertiser" when no
    breakdown is picked, as RTB House needs a key)."""
    metrics = [CATALOG.api_name_of(name) for name in config.metrics]
    keys = [CATALOG.api_name_of(n) for n in config.dimensions]
    if window.period is Period.DAY:
        group_by = "-".join([DAY, *keys])
    else:
        group_by = "-".join(keys) or "advertiser"
    params: dict[str, Any] = {
        "dayFrom": window.start.isoformat(),
        "dayTo": window.end.isoformat(),
        "groupBy": group_by,
        "metrics": "-".join(metrics),
    }
    if CONVERSION_METRICS & set(metrics):
        params["countConvention"] = COUNT_CONVENTION
    return params


def _ask_params(dimensions: list[str], metrics: list[str], window: Window) -> dict[str, Any]:
    """A compatibility ask: the run's request for these breakdowns and metrics (menu names)."""
    api = [CATALOG.api_name_of(name) for name in metrics]
    params: dict[str, Any] = {
        "dayFrom": window.start.isoformat(),
        "dayTo": window.end.isoformat(),
        "groupBy": "-".join([DAY, *(CATALOG.api_name_of(n) for n in dimensions)]),
        "metrics": "-".join(api),
    }
    if CONVERSION_METRICS & set(api):
        params["countConvention"] = COUNT_CONVENTION
    return params


def _refusal(exc: ParamsRefused, config: RtbHouseSourceConfig) -> str:
    """RTB House's refusal of the fields, in the catalog's labels."""
    if exc.combination and len(config.dimensions) > 1:
        labels = ", ".join(CATALOG.label_of(name) for name in config.dimensions)
        return (
            f"RTB House can't combine these breakdowns: {labels}. Choose fewer breakdowns, or "
            "make a second pipeline for the others."
        )
    if exc.refused:
        labels = ", ".join(CATALOG.label_of(name) for name in exc.refused)
        return f"RTB House doesn't offer these fields for this advertiser: {labels}."
    return f"RTB House refused these fields: {exc.message}"


def to_batch(
    rows: Sequence[Mapping[str, Any]],
    dimensions: list[str],
    metrics: list[str],
    period_start: dt.date | None = None,
) -> pa.RecordBatch:
    """Stats rows as a batch: date, then the breakdowns, then the metrics, as legacy wrote them.
    The rows of a period have no day: `period_start` dates them."""
    columns: dict[str, list[Any]] = {
        "date": [period_start or dt.date.fromisoformat(str(row[DAY])[:10]) for row in rows]
    }
    for name in dimensions:
        api = CATALOG.api_name_of(name)
        columns[name] = [None if row.get(api) is None else str(row[api]) for row in rows]
    for name in metrics:
        api = CATALOG.api_name_of(name)
        columns[name] = [_value(row.get(api), name) for row in rows]
    return pa.RecordBatch.from_pydict(columns, schema=CATALOG.arrow_schema(list(columns)))


def _value(raw: Any, name: str) -> int | float:
    """A metric: RTB House sends floats, and null on a day without delivery (0 here, as
    legacy's casts made it); every metric of the catalog adds up."""
    number = _number(raw) or 0.0
    return round(number) if CATALOG.type_of(name) is FieldType.INTEGER else number


def _number(raw: Any) -> float | None:
    return None if raw is None else float(raw)


source = RtbHouseSource()
# The whole readable API for AI clients (docs/mcp.md section 11) and two typed status changes.
# The connection's login is the one level: Editing is the Pipelinica grant per advertiser (AI
# access); the login's own panel rights decide whether RTB House accepts a change.
reads = (ListOperations(SURFACE), ApiRead(source))
actions = (SetAdvertiserStatus(source), SetCampaignStatus(source))
