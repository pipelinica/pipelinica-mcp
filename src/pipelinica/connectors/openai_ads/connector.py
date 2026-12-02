"""ChatGPT Ads source: OpenAI's Insights report (Ads API v1), one row per campaign, ad group, ad
or the whole ad account (the pipeline's `level`, campaigns when it has none) per day, split
further by one breakdown (country, device or platform) when picked. Plain `requests`, with the
connection's API key as a bearer token; a key reads one ad account.

From OpenAI's reference (developers.openai.com/ads, read 2026-11-20): days and money are in the
ad account's time zone and currency; daily rows go back 365 days; a page holds at most 2,000 rows
and the next is asked with `after` = the page's `last_id` while `has_more`.

Seen on the real API (2026-11-20, one ad account, read-only): flat names (`campaign_id`) and
dotted ones (`campaign.status`) are both taken, and rows come with flat keys; a breakdown's value
is asked by its dotted name (`country.name`; `country_name` is refused), and plain metric names
give the breakdown's values; today has no rows yet and a range starting tomorrow is refused, so a
run reads up to yesterday in the account's time zone; two segments are taken but their metrics
repeat a group's total on each row, so one breakdown is the rule here; sales fields are refused
with any segment, conversions with the platform segment; campaign, ad group and ad rows add up to
the account's totals, breakdown rows don't (OpenAI computes them apart: up to 58 PLN a day).
"""

import datetime as dt
import json
import re
import time
import zoneinfo
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any, Self

import pyarrow as pa
import requests
from pydantic import BaseModel, ConfigDict, Field, ValidationInfo, field_validator, model_validator

from pipelinica.connectors.base import (
    ConnectorConfig,
    ConnectorError,
    Ctx,
    ErrorKind,
    FieldsRefused,
    FieldType,
    Login,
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
from pipelinica.connectors.kit.pagination import paginate
from pipelinica.connectors.kit.surface import ListOperations
from pipelinica.connectors.kit.windows import split_window
from pipelinica.connectors.openai_ads import _spec
from pipelinica.connectors.openai_ads._actions import SetDailyBudget, SetStatus
from pipelinica.connectors.openai_ads._errors import (
    KEY_REFUSED,
    RECONNECT,
    ParamsRefused,
    api_error,
    classify,
)
from pipelinica.connectors.openai_ads._surface import SURFACE, ApiCall, ApiRead

BASE_URL = "https://api.ads.openai.com/v1"
INSIGHTS = "/ad_account/insights"
# Days per request (OpenAI allows up to 365 with conversion metrics); each is read page by page.
CHUNK_DAYS = 31
PAGE_SIZE = 2000
ACCOUNT_ID = r"^adacct_[A-Za-z0-9_]+$"
CATALOG = catalog_of(__file__)
# The ids every row of a level has (the catalog's `always` fields that list it).
IDS = {
    level.id: [
        f.name
        for f in CATALOG.fields
        if f.always and f.name != "date" and (not f.levels or level.id in f.levels)
    ]
    for level in CATALOG.levels
}
LEVELS = tuple(IDS)
GROUPS = ("dimensions", "breakdowns", "metrics")
NAMES = {
    group: frozenset(f.name for f in CATALOG.fields if f.group == group and not f.always)
    for group in GROUPS
}
# Each breakdown: OpenAI's segment, and the segment field a request names for its value.
SEGMENTS = {
    "country_name": ("country", "country.name"),
    "device_type": ("device", "device.type"),
    "platform": ("platform", "platform"),
}
BREAKDOWNS = frozenset(SEGMENTS)
# What OpenAI refuses beside a breakdown (seen 2026-11-20): its "sales performance fields"
# (CPA among them) beside any, and conversions beside the platform.
SALES = frozenset(
    {"order_created_attributed_sales", "order_created_attributed_sales_currency", "cpa"}
)
NOT_WITH = {name: SALES for name in SEGMENTS} | {"platform": SALES | {"conversions"}}
# The names that can break a rule, and so can be greyed out.
RULED = BREAKDOWNS | SALES | {"conversions"}
ONE_BREAKDOWN = (
    "ChatGPT Ads splits a report by one breakdown at a time: pick Country, Device or Platform."
)


class SchemaFields(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)

    dimensions: list[str] = Field(default_factory=list)
    breakdowns: list[str] = Field(default_factory=list)
    metrics: list[str] = Field(default_factory=list)

    @field_validator("dimensions", "breakdowns", "metrics")
    @classmethod
    def _known(cls, value: list[str], info: ValidationInfo) -> list[str]:
        group = str(info.field_name)
        unknown = sorted(set(value) - NAMES[group])
        if unknown:
            raise ValueError(f"unknown ChatGPT Ads {group}: {unknown}")
        return value


class OpenaiAdsSourceConfig(ConnectorConfig):
    """`pipelines/{id}.source.openai_ads`. The wizard stores a preset's fields in `schema_fields`
    (and its name in `schema_name`), and a level other than campaigns in `level`."""

    account_id: str = Field(
        pattern=ACCOUNT_ID,
        json_schema_extra=setting("Ad account", SettingKind.CHOICE, label_key="account_name"),
    )
    schema_fields: SchemaFields = Field(
        json_schema_extra=setting("Fields", SettingKind.FIELDS, label_key="schema_name"),
    )
    level: str = LEVELS[0]

    @field_validator("level")
    @classmethod
    def _known_level(cls, value: str) -> str:
        if value not in LEVELS:
            raise ValueError(f"unknown level {value!r}")
        return value

    @model_validator(mode="after")
    def _fields_of_the_level(self) -> Self:
        picked = [*self.schema_fields.dimensions, *self.schema_fields.metrics]
        foreign = sorted(
            name
            for name in picked
            if (found := CATALOG.get(name)) is not None
            and found.levels
            and self.level not in found.levels
        )
        if foreign:
            raise ValueError(f"fields of another level than {self.level!r}: {foreign}")
        return self

    @property
    def columns(self) -> list[str]:
        """The level's ids, then the dimensions, the breakdown and the metrics picked."""
        picks = self.schema_fields
        return list(dict.fromkeys([*IDS[self.level], *picks.dimensions, *picks.breakdowns,
                                   *picks.metrics]))  # fmt: skip

    @property
    def segment(self) -> str | None:
        """OpenAI's segment of the breakdown picked, if one is."""
        picked = self.schema_fields.breakdowns
        return SEGMENTS[picked[0]][0] if picked else None


class OpenaiAdsSource(Source[OpenaiAdsSourceConfig]):
    config_model = OpenaiAdsSourceConfig

    def __init__(
        self,
        sleep: Callable[[float], None] = time.sleep,
        now: Callable[[], dt.datetime] = lambda: dt.datetime.now(dt.UTC),
    ) -> None:
        self._sleep = sleep
        self._now = now

    def classify(self, exc: Exception) -> ErrorKind:
        return classify(exc)

    def options(self, key: str, chosen: Mapping[str, Any], ctx: Ctx) -> list[Option]:
        """The ad account of the connection's key (a key reads one)."""
        if key != "account_id":
            return super().options(key, chosen, ctx)
        account = self._get(ctx, "/ad_account", [])
        return [Option(id=str(account["id"]), label=_account_name(account))]

    def check_login(self, ctx: Ctx) -> Login:
        """OpenAI accepts the key. One key reaches one ad account: its id names the connection,
        and its name is shown over it."""
        try:
            account = self._get(ctx, "/ad_account", [])
        except ConnectorError as exc:
            if exc.user_message != RECONNECT:
                raise
            # A 401 or no key: the key typed into the form, not a stored connection's.
            raise ConnectorError(exc.kind, str(exc), user_message=KEY_REFUSED) from exc
        found = str(account.get("id") or "")
        if not re.fullmatch(ACCOUNT_ID, found):
            raise ConnectorError(ErrorKind.BUG, f"OpenAI's ad account has no usable id: {found!r}")
        name = str(account.get("account_name") or account.get("name") or "")
        return Login(access_id=found, name=name)

    def fetch(
        self, config: OpenaiAdsSourceConfig, window: Window | None, ctx: Ctx
    ) -> Iterator[pa.RecordBatch]:
        if window is None:
            raise ConnectorError(ErrorKind.BUG, "the ChatGPT Ads source is incremental: no window")
        refused = unsupported(config)
        if refused:
            raise ConnectorError(ErrorKind.USER_ACTION, refused, user_message=refused)
        account = self._get(ctx, "/ad_account", [])
        if str(account.get("id")) != config.account_id:
            raise ConnectorError(
                ErrorKind.USER_ACTION,
                "the connection's key belongs to another ad account",
                user_message=(
                    "The API key of this connection belongs to another ad account. Connect the "
                    "key of this pipeline's ad account."
                ),
            )
        last = self._last_full_day(account)
        if window.start > last:
            return
        clipped = Window(window.start, min(window.end, last), window.period)
        # A period is asked whole (granularity "none", under OpenAI's 365 days) and never split:
        # its rows carry no day, so each is dated by the period's first day.
        chunks = (
            split_window(clipped, CHUNK_DAYS) if window.period is Period.DAY else clipped.periods()
        )
        for chunk in chunks:
            first = None if chunk.period is Period.DAY else chunk.start
            for rows in self._pages(ctx, _params(config, chunk)):
                if rows:
                    yield to_batch(rows, config, first)

    def check(self, key: str, chosen: Mapping[str, Any], ctx: Ctx) -> Mapping[str, Any]:
        """Asks OpenAI whether it takes the fields: one row of a past day's report, as a run
        asks it. Two breakdowns, which OpenAI takes but answers with repeated totals, are
        refused without asking."""
        if key != "schema_fields":
            return super().check(key, chosen, ctx)
        config = self.parse_config(chosen)
        refused = unsupported(config)
        if refused:
            raise FieldsRefused(refused, user_message=refused)
        day = self._now().date() - dt.timedelta(days=2)  # over in every time zone
        try:
            window = check_window(chosen, day)  # a period's request has no day, as a run asks it
            self._get(ctx, INSIGHTS, _params(config, window, limit=1))
        except ParamsRefused as exc:
            raise FieldsRefused(str(exc), user_message=refusal(exc.message)) from exc
        return {}

    def compatible(
        self,
        key: str,
        level: str | None,
        chosen: Sequence[str],
        answered: Mapping[str, Any],
        ctx: Ctx,
    ) -> frozenset[str]:
        """The rules seen on the real API, without asking (OpenAI lists none): one breakdown
        at a time, no sales fields beside a breakdown, no conversions beside the platform.
        Ticked fields that break them are named; otherwise the fields that can't be added."""
        if key != "schema_fields":
            return super().compatible(key, level, chosen, answered, ctx)
        picked = set(chosen)
        clashing = clashes(picked)
        if clashing:
            return clashing
        return frozenset(name for name in RULED - picked if clashes(picked | {name}))

    def trial_base(self, key: str, level: str | None, name: str, ctx: Ctx) -> list[str] | None:
        """A breakdown is tried beside the level's first preset without what some breakdown
        refuses (sales, conversions)."""
        if name not in BREAKDOWNS:
            return None
        at = level or CATALOG.default_level
        preset = next(p for p in CATALOG.presets if (p.level or CATALOG.default_level) == at)
        refused = SALES | {"conversions"}
        return [n for names in preset.fields.values() for n in names if n not in refused]

    def totals(
        self,
        config: OpenaiAdsSourceConfig,
        names: Sequence[str],
        window: Window,
        ctx: Ctx,
        *,
        daily: bool,
    ) -> list[dict[str, str | float | None]]:
        """The ad account's own totals (`aggregation_level=ad_account`): per day, or one row for
        the window. `names` are catalog metrics and OpenAI's ratios (`ctr`, ...)."""
        metrics = {name: CATALOG.api_name_of(name) for name in names}
        day = CATALOG.api_name_of("date")
        params = [
            ("aggregation_level", "ad_account"),
            ("time_granularity", "daily" if daily else "none"),
            ("time_ranges[]", _date_range(window)),
            ("limit", str(PAGE_SIZE)),
            *((("fields[]", day),) if daily else ()),
            *(("fields[]", api) for api in dict.fromkeys(metrics.values())),
        ]
        rows = [flat(row) for page in self._pages(ctx, params) for row in page]
        if daily:
            rows.sort(key=lambda row: str(row.get(day)))
        return [{name: _number(row.get(api)) for name, api in metrics.items()} for row in rows]

    def api_watch(self, ctx: signals.WatchCtx) -> signals.ApiWatch:
        return _spec.watch(ctx)

    def _last_full_day(self, account: Mapping[str, Any]) -> dt.date:
        """The day before today in the ad account's time zone."""
        name = str(account.get("timezone") or "UTC")
        try:
            zone = zoneinfo.ZoneInfo(name)
        except (zoneinfo.ZoneInfoNotFoundError, ValueError) as exc:
            raise ConnectorError(ErrorKind.BUG, f"unknown ad account time zone {name!r}") from exc
        return self._now().astimezone(zone).date() - dt.timedelta(days=1)

    def _pages(self, ctx: Ctx, params: list[tuple[str, str]]) -> Iterator[list[Mapping[str, Any]]]:
        """Each page's rows, following `last_id` while OpenAI has more."""

        def page(cursor: str | None) -> tuple[list[list[Mapping[str, Any]]], str | None]:
            body = self._get(ctx, INSIGHTS, [*params, *((("after", cursor),) if cursor else ())])
            rows = body.get("data")
            if not isinstance(rows, list):
                raise ConnectorError(ErrorKind.BUG, "OpenAI answered insights without a data list")
            more = body.get("last_id") if body.get("has_more") else None
            return [rows], str(more) if more else None

        return paginate(page)

    def _get(self, ctx: Ctx, path: str, params: list[tuple[str, str]]) -> dict[str, Any]:
        return self._call(ctx, "GET", path, params)

    def _call(
        self,
        ctx: Ctx,
        method: str,
        path: str,
        params: Sequence[tuple[str, str]] = (),
        body: Mapping[str, Any] | None = None,
        *,
        once_only: bool = False,
        idempotency_key: str | None = None,
        refusal: Callable[[requests.Response], ConnectorError | None] = api_error,
    ) -> dict[str, Any]:
        """One call with the connection's key. `once_only`: a change, sent once and never
        retried (a lost answer may hide a change made). `refusal` words an error answer."""
        key = str(ctx.credentials.get("api_key") or "").strip()
        if not key:
            raise ConnectorError(ErrorKind.USER_ACTION, "missing api_key", user_message=RECONNECT)
        headers = {"Authorization": f"Bearer {key}", "Accept": "application/json"}
        if idempotency_key:
            headers["Idempotency-Key"] = idempotency_key

        def once() -> dict[str, Any]:
            try:
                response = requests.request(
                    method,
                    BASE_URL + path,
                    headers=headers,
                    params=list(params),
                    json=body,
                    timeout=http.REQUEST_TIMEOUT,
                )
            except requests.RequestException as exc:
                raise http.network_error("OpenAI Ads", exc) from exc
            error = refusal(response)
            if error is not None:
                raise error
            try:
                answer = response.json()
            except ValueError:
                answer = None
            if not isinstance(answer, dict):
                if once_only:  # a success without a body: the change was made
                    return {}
                raise ConnectorError(ErrorKind.BUG, f"OpenAI answered {path} without an object")
            return answer

        if once_only:
            return once()
        return http.retried(once, ctx, sleep=self._sleep)


def _account_name(account: Mapping[str, Any]) -> str:
    """The account's own name (`account_name`, as Ads Manager shows it), else its legal one."""
    return str(account.get("account_name") or account.get("name") or account["id"])


def unsupported(config: OpenaiAdsSourceConfig) -> str | None:
    """Why OpenAI can't report the picks, by its documented rules; None when it can."""
    return ONE_BREAKDOWN if len(set(config.schema_fields.breakdowns)) > 1 else None


def clashes(names: set[str]) -> frozenset[str]:
    """The names that break a rule seen on the real API (`compatible`), none when they fit."""
    breakdowns = names & BREAKDOWNS
    if len(breakdowns) > 1:
        return frozenset(breakdowns)
    for breakdown in breakdowns:
        refused = names & NOT_WITH[breakdown]
        if refused:
            return frozenset({breakdown, *refused})
    return frozenset()


# OpenAI's refusal of a name the level doesn't offer: it lists every name it does.
NOT_OFFERED = "Each value in fields must be one of"


def refusal(message: str) -> str:
    """OpenAI's refusal of the fields, for the customer."""
    if message.startswith(NOT_OFFERED):
        return "ChatGPT Ads doesn't offer one of these fields in this report. Untick it."
    return f"ChatGPT Ads refused these fields: {message}"


def _params(
    config: OpenaiAdsSourceConfig, window: Window, *, limit: int = PAGE_SIZE
) -> list[tuple[str, str]]:
    """The run's request: daily rows of the level (one row per period, without the day field,
    for a longer period), the picks as OpenAI names them."""
    segment = config.segment
    daily = window.period is Period.DAY
    params = [
        ("aggregation_level", CATALOG.level_api_name(config.level)),
        ("time_granularity", "daily" if daily else "none"),
        ("time_ranges[]", _date_range(window)),
        ("limit", str(limit)),
        *((("fields[]", CATALOG.api_name_of("date")),) if daily else ()),
        *(("fields[]", requested(name)) for name in config.columns),
    ]
    if segment:
        params.append(("segments[]", segment))
    return params


def _date_range(window: Window) -> str:
    """Whole days in the ad account's time zone, `until` included."""
    return json.dumps(
        {"type": "date_range", "since": window.start.isoformat(), "until": window.end.isoformat()}
    )


def requested(name: str) -> str:
    """The name a request asks a catalog field by: a breakdown's segment field (`country.name`),
    else OpenAI's name; plain metric names give a segment's values."""
    return SEGMENTS[name][1] if name in SEGMENTS else CATALOG.api_name_of(name)


def flat(row: Mapping[str, Any], prefix: str = "") -> dict[str, Any]:
    """A row with OpenAI's flat keys: nested objects and dotted names joined with `_`
    (`campaign.id` and `{"campaign": {"id"}}` are `campaign_id`)."""
    found: dict[str, Any] = {}
    for key, value in row.items():
        name = prefix + str(key).replace(".", "_")
        if isinstance(value, Mapping):
            found.update(flat(value, name + "_"))
        else:
            found[name] = value
    return found


def to_batch(
    rows: Sequence[Mapping[str, Any]],
    config: OpenaiAdsSourceConfig,
    period_start: dt.date | None = None,
) -> pa.RecordBatch:
    """Insights rows as a batch: date, then the level's ids and the picks, in that order. A
    period's rows have no day: each is dated by `period_start`."""
    rows = [flat(row) for row in rows]
    day = CATALOG.api_name_of("date")
    columns: dict[str, list[Any]] = {"date": [period_start or _day(row.get(day)) for row in rows]}
    for name in config.columns:
        key = requested(name).replace(".", "_")
        columns[name] = [_value(row.get(key), name) for row in rows]
    return pa.RecordBatch.from_pydict(columns, schema=CATALOG.arrow_schema(list(columns)))


def _day(raw: Any) -> dt.date:
    if raw is None:
        raise ConnectorError(ErrorKind.BUG, "OpenAI sent an insights row without its day")
    return dt.date.fromisoformat(str(raw)[:10])


def _value(raw: Any, name: str) -> Any:
    """A cell as its catalog type. OpenAI's null means "not available", not 0: it stays empty.
    Times come as Unix seconds in text (`campaign_start_time`: "1791102694")."""
    if raw is None:
        return None
    kind = CATALOG.type_of(name)
    if kind is FieldType.DATETIME:
        return dt.datetime.fromtimestamp(int(float(str(raw))), dt.UTC)
    if kind is FieldType.INTEGER:
        return int(raw) if isinstance(raw, int) else int(float(str(raw)))
    if kind is FieldType.NUMBER:
        return float(raw)
    return str(raw)


def _number(raw: Any) -> str | None:
    """A total as the text OpenAI sent: its ratios are rounded (CTR 0.0294), and the probe
    compares them within the digits shown. A float's shortest text is the JSON's."""
    return None if raw is None else str(raw)


source = OpenaiAdsSource()
# The whole API for AI clients (docs/mcp.md section 11): the registry's reads, and its changes
# beside the typed ones. The connection's API key is the one level: Editing is the Pipelinica
# grant per ad account (AI access), not a scope of the key.
reads = (ListOperations(SURFACE), ApiRead(source))
actions = (SetStatus(source), SetDailyBudget(source), ApiCall(source))
