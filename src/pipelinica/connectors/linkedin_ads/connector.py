"""LinkedIn Ads source: rows of a campaign, creative, campaign group or account (the pipeline's
`level`, campaigns when it has none) per day, or per calendar month, year or the whole range, from
LinkedIn's Marketing API (`/rest/adAnalytics`, version 202611), read with the customer's own
LinkedIn connection. The wizard's `check()` asks LinkedIn for the run's own request of yesterday.

Facts from the real API (checked live 2026-11-22, a test account with one served day):
- every call sends `LinkedIn-Version` and `X-Restli-Protocol-Version: 2.0.0`. A request names at
  most 20 fields, `dateRange` and `pivotValues` among them: metrics go in groups of 18, and
  their rows are joined on the day and the pivot values.
- LinkedIn leaves out a row whose requested metrics are all 0, so a key one group has and
  another lacks is 0 for an additive metric, empty for one that doesn't add up. A metric LinkedIn
  drops silently from a row that is there (reach with Device, an audience breakdown, or ALL over
  more than 92 days) is empty, never 0.
- the statistics finder takes the breakdowns (pivots) beside the level's own; the analytics
  finder takes one audience (MEMBER_*) pivot, with the account, one campaign or one campaign
  group as the facet. A response holds at most 15,000 rows and has no pages.
- `timeGranularity=ALL` counts the request's range as a whole (reach too) and echoes it; MONTHLY
  and YEARLY give whole calendar months and years. A month, a year or a range is therefore one
  ALL request each, its rows dated by its first day. LinkedIn counts ranges older than 6 months
  from the first of a month: a response that widened the range is refused, never misdated.
- money is a decimal string with float noise ("9.9999999999999995053"): rounded to 2 decimals.
- the names and statuses come from the listings (ad account, campaign groups, campaigns,
  creatives), joined here; the audience values (functions, seniorities, industries, titles,
  places, companies) from LinkedIn's taxonomies.
"""

import calendar
import datetime as dt
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation
from typing import Any, NamedTuple

import pyarrow as pa
import requests
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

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
    period_of,
    setting,
)
from pipelinica.connectors.kit import http, signals
from pipelinica.connectors.kit.catalog import catalog_of
from pipelinica.connectors.kit.pagination import paginate
from pipelinica.connectors.kit.surface import ListOperations
from pipelinica.connectors.kit.windows import split_window
from pipelinica.connectors.linkedin_ads import _oauth, _watch
from pipelinica.connectors.linkedin_ads._actions import SetDailyBudget, SetStatus
from pipelinica.connectors.linkedin_ads._errors import (
    RECONNECT,
    ReportRefused,
    Unauthorized,
    api_error,
    token_error,
)
from pipelinica.connectors.linkedin_ads._surface import SURFACE, ApiCall, ApiRead

API_VERSION = "202611"  # the manifest's `api_version`
CATALOG = catalog_of(__file__)
LEVELS = tuple(level.id for level in CATALOG.levels)
LEVEL_PIVOTS = {level.id: CATALOG.level_api_name(level.id) for level in CATALOG.levels}
KNOWN = frozenset(f.name for f in CATALOG.fields)
LEGACY_DATE = "dateRange"  # legacy pipelines stored it among their fields: the date is always there
DATE = "date"
# The most metrics one request names: LinkedIn takes 20 fields, `dateRange` and `pivotValues`
# among them (checked live: 20 metrics refused, 18 taken).
GROUP = 18
CHUNK_DAYS = 30
ROW_CAP = 15_000  # rows in one response, which has no pages
PAGE = 1000  # an ad account's listing page (creatives: 100)
CREATIVE_PAGE = 100
LOOKUP = 50  # ids in one taxonomy lookup
LOCALE = "(language:en,country:US)"
# Refresh the access token when it expires within this many seconds.
TOKEN_MARGIN = 86400.0
MONEY = frozenset({"costInLocalCurrency", "costInUsd", "conversionValueInLocalCurrency"})
BREAKDOWN_CATEGORY = "Breakdowns"
AUDIENCE_CATEGORY = "Audience (demographics)"
# Field -> the pivot that splits rows by it (a companion id shares its name's pivot).
BREAKDOWNS = {
    f.name: f.api_name.split(".")[0] for f in CATALOG.fields if f.category == BREAKDOWN_CATEGORY
}
AUDIENCE = {
    f.name: f.api_name.split(".")[0] for f in CATALOG.fields if f.category == AUDIENCE_CATEGORY
}
METRICS = frozenset(
    f.name
    for f in CATALOG.fields
    if f.type in (FieldType.INTEGER, FieldType.NUMBER) and not f.always
)
# Listing fields: joined from an endpoint, not named on the schema page (`adCampaigns.name`).
LISTED = frozenset(f.api_name for f in CATALOG.fields if "." in f.api_name)
# What LinkedIn drops silently from a row, beside an audience pivot or Device (checked live
# 2026-11-22): it doesn't refuse these, so the picker greys them (`compatible`) and `check()`
# refuses them in our words.
NO_AUDIENCE_METRICS = frozenset(
    {"approximateMemberReach", "conversionValueInLocalCurrency", "cardClicks", "cardImpressions"}
    | {"viralCardClicks", "viralCardImpressions", "audiencePenetration"}
)
# Audience penetration goes where reach goes (checked live 2026-11-22: absent beside Device and
# beside an audience pivot).
NO_DEVICE_METRICS = frozenset(
    {"approximateMemberReach", "conversionValueInLocalCurrency", "audiencePenetration"}
)
PER_ROW = " (per row: don't add rows up)"
# Fields LinkedIn gives only over at most this many days in one request.
LIMITED = {f.name: f.max_range_days for f in CATALOG.fields if f.max_range_days}
# How long LinkedIn keeps audience data (its docs, read 2026-11-22): months back for daily rows,
# and for rows of a month, a year or a range. A request before it is `DATE_TOO_EARLY`.
AUDIENCE_DAILY_MONTHS = 6
AUDIENCE_MONTHS = 24
SIZES = {"SIZE_1": "1 employee", "SIZE_2_TO_10": "2-10 employees"}
TOO_EARLY = (
    "LinkedIn keeps audience data for 6 months with daily rows and 2 years with rows of a "
    "month, a year or a range. Choose a later first day, or drop the audience breakdown."
)
WIDENED = (
    "LinkedIn counts a month, a year or a range that reaches back more than 6 months as whole "
    "calendar months, so its figures would not match the dates. Use rows of a day for older "
    "dates, or begin on the first day of a month and end on its last."
)
TOO_MANY_ROWS = (
    "LinkedIn gave the most rows one request holds (15,000). Choose fewer breakdowns, or a "
    "higher level."
)
Session = Callable[[], requests.Session]


class SchemaFields(BaseModel):
    """The fields a pick holds, after the level's ids and `date`. Legacy pipelines stored
    `dateRange` among them: the date is always there, so it is dropped."""

    model_config = ConfigDict(extra="ignore", frozen=True)

    fields: list[str] = Field(min_length=1)

    @field_validator("fields", mode="before")
    @classmethod
    def _without_the_legacy_date(cls, value: Any) -> Any:
        return [n for n in value if n != LEGACY_DATE] if isinstance(value, list) else value

    @field_validator("fields")
    @classmethod
    def _known(cls, value: list[str]) -> list[str]:
        unknown = sorted(set(value) - KNOWN)
        if unknown:
            raise ValueError(f"unknown LinkedIn Ads fields: {unknown}")
        return value


class LinkedinAdsSourceConfig(ConnectorConfig):
    """`pipelines/{id}.source.linkedin_ads`, under the legacy step_data key names."""

    account_id: str = Field(
        pattern=r"^\d+$",
        json_schema_extra=setting("Ad account", SettingKind.CHOICE, label_key="account_name"),
    )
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

    @model_validator(mode="after")
    def _offered_at_the_level(self) -> "LinkedinAdsSourceConfig":
        elsewhere = sorted(n for n in self.schema_fields.fields if self.level not in _levels_of(n))
        if elsewhere:
            raise ValueError(f"not offered at level {self.level!r}: {elsewhere}")
        return self


def _levels_of(name: str) -> tuple[str, ...]:
    field = CATALOG.get(name)
    return (field.levels or LEVELS) if field is not None else ()


@dataclass(frozen=True)
class _Plan:
    """What a pick asks LinkedIn: the columns, the picks, the metrics (never none: `impressions`
    is asked to find the rows), the breakdown pivots and the audience pivots."""

    names: list[str]
    picks: list[str]
    asked: list[str]
    pivots: list[str]
    audiences: list[str]

    @property
    def audience(self) -> str | None:
        return self.audiences[0] if self.audiences else None

    def groups(self) -> list[list[str]]:
        return [self.asked[at : at + GROUP] for at in range(0, len(self.asked), GROUP)]


def _plan(config: LinkedinAdsSourceConfig) -> _Plan:
    """The level's ids (and `date`), then the picked fields; the metrics asked in groups."""
    ids = [
        f.name for f in CATALOG.fields if f.always and (not f.levels or config.level in f.levels)
    ]
    picks = list(dict.fromkeys(config.schema_fields.fields))
    metrics = [n for n in picks if n in METRICS]
    return _Plan(
        names=list(dict.fromkeys([*ids, *picks])),
        picks=picks,
        asked=metrics or ["impressions"],
        pivots=list(dict.fromkeys(BREAKDOWNS[n] for n in picks if n in BREAKDOWNS)),
        audiences=list(dict.fromkeys(AUDIENCE[n] for n in picks if n in AUDIENCE)),
    )


def _runnable(plan: _Plan) -> None:
    """A run's guard: an audience breakdown is asked alone (the analytics finder takes one
    pivot). The run also refuses the silent-empty clashes `check()` refuses (`fetch`)."""
    if plan.audiences and (plan.pivots or len(plan.audiences) > 1):
        raise ConnectorError(
            ErrorKind.USER_ACTION,
            "an audience breakdown beside another breakdown",
            user_message="LinkedIn gives an audience breakdown only on its own: untick the "
            "other breakdowns, or make a second pipeline for them.",
        )


class _Row(NamedTuple):
    """One row LinkedIn gave: the day, the level's urn, the breakdown values (or the one
    audience value), and the metrics as LinkedIn sent them."""

    day: dt.date
    urn: str
    extra: tuple[str, ...]
    metrics: dict[str, Any]


class Reply(NamedTuple):
    """A LinkedIn answer to an AI client's call: its status, headers (a create's id is the
    `x-restli-id` header) and its JSON object (`{}` for none, as a 201 or a 204)."""

    status: int
    headers: Mapping[str, str]
    body: dict[str, Any]


class _RowCap(Exception):
    """A response held the most rows LinkedIn gives: ask a shorter window."""


class _Api:
    """One run's calls: its session, the access token (refreshed before it expires) and the
    waits. Made per run: the source object is shared and keeps no state."""

    def __init__(
        self,
        ctx: Ctx,
        session: requests.Session,
        sleep: Callable[[float], None],
        now: Callable[[], float],
    ) -> None:
        self.ctx, self.session, self.sleep, self.now = ctx, session, sleep, now
        self._access = ""

    def token(self) -> str:
        """The access token: the stored one while it lasts, else a fresh one. A legacy entry
        has no `expires_at`, so its token counts as expired."""
        if not self._access:
            stored = self.ctx.credentials
            expires = stored.get("expires_at")
            if (
                stored.get("access_token")
                and isinstance(expires, int | float)
                and expires - self.now() > TOKEN_MARGIN
            ):
                self._access = str(stored["access_token"])
            else:
                self.refresh()
        return self._access

    def refresh(self) -> None:
        """A new access token from the stored refresh token, saved before it is used. A new
        refresh token in the answer replaces the old one; else the old one stays."""
        ctx = self.ctx
        stored = str(ctx.credentials.get("refresh_token") or "")
        if not stored:
            raise ConnectorError(
                ErrorKind.USER_ACTION, "no LinkedIn refresh token stored", user_message=RECONNECT
            )
        form = {
            "grant_type": "refresh_token",
            "refresh_token": stored,
            "client_id": str(ctx.app_config["client_id"]),
            "client_secret": str(ctx.app_config["client_secret"]),
        }

        def once() -> dict[str, Any]:
            try:
                response = self.session.post(
                    _oauth.TOKEN_URL, data=form, timeout=http.REQUEST_TIMEOUT
                )
            except requests.RequestException as exc:
                raise http.network_error("LinkedIn sign-in", exc) from exc
            error = token_error(response)
            if error is not None:
                raise error
            try:
                answer = response.json()
            except ValueError as exc:
                raise ConnectorError(
                    ErrorKind.RETRYABLE, "LinkedIn sign-in answered without JSON"
                ) from exc
            if not isinstance(answer, dict) or not answer.get("access_token"):
                raise ConnectorError(ErrorKind.RETRYABLE, "LinkedIn sign-in gave no access token")
            return answer

        answer = http.retried(once, ctx, sleep=self.sleep)
        issued = self.now()
        saved: dict[str, Any] = {
            **ctx.credentials,
            "access_token": str(answer["access_token"]),
            "expires_at": int(issued + float(answer.get("expires_in") or 0)),
            "refresh_token": str(answer.get("refresh_token") or stored),
        }
        if answer.get("refresh_token_expires_in"):
            saved["refresh_token_expires_at"] = int(
                issued + float(answer["refresh_token_expires_in"])
            )
        ctx.save_credentials(saved)
        self._access = str(answer["access_token"])

    def get(self, url: str) -> dict[str, Any]:
        """A LinkedIn answer. A 401 with a token we thought valid refreshes it once and asks
        again; a second one is the customer's (reconnect)."""
        try:
            return http.retried(lambda: self._once(url), self.ctx, sleep=self.sleep)
        except Unauthorized:
            self.refresh()
        return http.retried(lambda: self._once(url), self.ctx, sleep=self.sleep)

    def send(
        self,
        method: str,
        url: str,
        *,
        body: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        once_only: bool = False,
        refusal: Callable[[requests.Response], ConnectorError | None] = api_error,
    ) -> Reply:
        """One call for an AI client. `once_only`: a change, sent once and never retried (a lost
        answer may hide a change made); only a 401, which means nothing was done, refreshes the
        token and sends it again. `refusal` words an error answer."""

        def once() -> Reply:
            sent = {
                "Authorization": f"Bearer {self.token()}",
                "LinkedIn-Version": API_VERSION,
                "X-Restli-Protocol-Version": "2.0.0",
                **(headers or {}),
            }
            try:
                response = self.session.request(
                    method,
                    url,
                    headers=sent,
                    json=body,
                    timeout=http.REQUEST_TIMEOUT,
                )
            except requests.RequestException as exc:
                raise http.network_error("LinkedIn", exc) from exc
            error = refusal(response)
            if error is not None:
                raise error
            try:
                answer = response.json()
            except ValueError:
                answer = {}  # a 201 or a 204 has no body: the change was made
            return Reply(
                response.status_code,
                {k.lower(): v for k, v in response.headers.items()},
                answer if isinstance(answer, dict) else {},
            )

        def attempt() -> Reply:
            try:
                return once()
            except Unauthorized:
                self.refresh()
                return once()

        if once_only:
            return attempt()
        return http.retried(attempt, self.ctx, sleep=self.sleep)

    def _once(self, url: str) -> dict[str, Any]:
        headers = {
            "Authorization": f"Bearer {self.token()}",
            "LinkedIn-Version": API_VERSION,
            "X-Restli-Protocol-Version": "2.0.0",
        }
        try:
            response = self.session.get(url, headers=headers, timeout=http.REQUEST_TIMEOUT)
        except requests.RequestException as exc:
            raise http.network_error("LinkedIn", exc) from exc
        error = api_error(response)
        if error is not None:
            raise error
        try:
            answer = response.json()
        except ValueError as exc:
            raise ConnectorError(
                ErrorKind.RETRYABLE, f"LinkedIn answered HTTP {response.status_code} without JSON"
            ) from exc
        return answer if isinstance(answer, dict) else {}


class LinkedinAdsSource(Source[LinkedinAdsSourceConfig]):
    config_model = LinkedinAdsSourceConfig

    def __init__(
        self,
        session: Session = requests.Session,
        sleep: Callable[[float], None] = time.sleep,
        now: Callable[[], float] = time.time,
    ) -> None:
        self._session = session
        self._sleep = sleep
        self._now = now

    def _api(self, ctx: Ctx) -> _Api:
        return _Api(ctx, self._session(), self._sleep, self._now)

    def call(
        self,
        ctx: Ctx,
        method: str,
        url: str,
        *,
        body: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        once_only: bool = False,
        refusal: Callable[[requests.Response], ConnectorError | None] = api_error,
    ) -> Reply:
        """One call of an AI client's read or change (`_surface.py`, `_actions.py`), with the
        connection's token."""
        return self._api(ctx).send(
            method, url, body=body, headers=headers, once_only=once_only, refusal=refusal
        )

    def _today(self) -> dt.date:
        return dt.datetime.fromtimestamp(self._now(), dt.UTC).date()

    def options(self, key: str, chosen: Mapping[str, Any], ctx: Ctx) -> list[Option]:
        """Every ad account the connected member can see, every page, as "Name (id)"."""
        if key != "account_id":
            return super().options(key, chosen, ctx)
        api = self._api(ctx)

        def page(token: str | None) -> tuple[list[Any], str | None]:
            query = f"q=search&pageSize={PAGE}" + (f"&pageToken={token}" if token else "")
            answer = api.get(f"{_oauth.API}/rest/adAccounts?{query}")
            return _list(answer.get("elements")), _next(answer)

        found = {
            str(item["id"]): Option(id=str(item["id"]), label=_account_label(item))
            for item in paginate(page)
            if isinstance(item, dict) and item.get("id")
        }
        return sorted(found.values(), key=lambda o: (o.label.casefold(), o.id))

    def check(self, key: str, chosen: Mapping[str, Any], ctx: Ctx) -> Mapping[str, Any]:
        """Asks LinkedIn for the run's own request of yesterday (or the period's shape): every
        metric group, the level's pivot and the breakdowns, or the audience request on the
        account. LinkedIn names the fields and pivots it doesn't know and says why it won't build
        a request; the few combinations it silently empties instead are refused first, in our
        words, without an ask."""
        if key != "schema_fields":
            return super().check(key, chosen, ctx)
        config = self.parse_config(chosen)
        plan = _plan(config)
        period = period_of(chosen)
        today = self._today()
        _refuse_clashes(plan, period)
        _refuse_old_audience(plan, chosen, period, today)
        window = check_window(chosen, today - dt.timedelta(days=1))
        api = self._api(ctx)
        account = _account_urn(config.account_id)
        try:
            for group in plan.groups():
                if plan.audience:
                    url = _analytics_url(plan.audience, window, f"accounts=List({account})", group)
                else:
                    pivots = [LEVEL_PIVOTS[config.level], *plan.pivots]
                    url = _statistics_url(pivots, window, f"accounts=List({account})", group)
                answer = api.get(url)
                if window.period is not Period.DAY:  # a range LinkedIn widened: as the run
                    for element in _list(answer.get("elements")):
                        _row_day(element, window)
        except ReportRefused as exc:
            raise FieldsRefused(str(exc), user_message=_refusal(exc)) from exc
        return {}

    def compatible(
        self,
        key: str,
        level: str | None,
        chosen: Sequence[str],
        answered: Mapping[str, Any],
        ctx: Ctx,
    ) -> frozenset[str]:
        """The fields of the level LinkedIn can't give beside the ticked ones, from the rules
        it doesn't refuse but silently empties (verified live 2026-11-22, no ask is made): an
        audience breakdown is alone and has no reach, conversion value or carousel metrics;
        Device has no reach or conversion value; a year is longer than reach's 92 days.
        Ticked fields that clash are named too. `check()` keeps the last word."""
        if key != "schema_fields":
            return super().compatible(key, level, chosen, answered, ctx)
        menu = [f.name for f in CATALOG.fields if not f.always and (level in _levels_of(f.name))]
        period = period_of(answered)
        greyed = {
            name
            for name in menu
            if any(_clash(name, ticked) for ticked in chosen if ticked != name)
            or (period is Period.YEAR and name in LIMITED)
        }
        return frozenset(greyed)

    def trial_base(self, key: str, level: str | None, name: str, ctx: Ctx) -> list[str] | None:
        """The probe tries a breakdown beside metrics LinkedIn can combine with it (no reach,
        conversion value or carousel metrics), and a conversation button beside its node."""
        if name not in AUDIENCE and name not in BREAKDOWNS:
            return None
        base = ["impressions", "clicks", "costInLocalCurrency"]
        return [*base, "conversation_node"] if name == "conversation_option" else base

    def fetch(
        self, config: LinkedinAdsSourceConfig, window: Window | None, ctx: Ctx
    ) -> Iterator[pa.RecordBatch]:
        if window is None:
            raise ConnectorError(ErrorKind.BUG, "the LinkedIn Ads source is incremental: no window")
        plan = _plan(config)
        _runnable(plan)
        _refuse_clashes(plan, window.period)
        api = self._api(ctx)
        today = self._today()
        joins = _Joins(api, config)
        lookups = _Lookups(api, ctx, config.account_id)
        chunks = (
            split_window(window, CHUNK_DAYS) if window.period is Period.DAY else window.periods()
        )
        for chunk in chunks:
            for rows in self._parts(api, config, plan, chunk, today):
                if rows:
                    lookups.prepare(plan, rows)
                    yield _batch(config, plan, rows, joins, lookups)

    def _parts(
        self,
        api: _Api,
        config: LinkedinAdsSourceConfig,
        plan: _Plan,
        window: Window,
        today: dt.date,
    ) -> Iterator[list[_Row]]:
        """The rows of a window, in two halves (recursively) when LinkedIn's answer is at its
        row limit and the window is days; a period or a single day at the limit is refused."""
        if plan.audience:
            clipped = _clip_audience(window, today)
            if clipped is None:
                api.ctx.logger.info(
                    "LinkedIn keeps no audience data for %s to %s: skipped",
                    window.start,
                    window.end,
                )
                return
            window = clipped
        try:
            rows = self._rows(api, config, plan, window)
        except _RowCap:
            if window.period is not Period.DAY or window.days < 2:
                raise ConnectorError(
                    ErrorKind.USER_ACTION, TOO_MANY_ROWS, user_message=TOO_MANY_ROWS
                ) from None
            middle = window.start + dt.timedelta(days=window.days // 2)
            yield from self._parts(
                api, config, plan, Window(window.start, middle - dt.timedelta(days=1)), today
            )
            yield from self._parts(api, config, plan, Window(middle, window.end), today)
            return
        yield rows

    def _rows(
        self, api: _Api, config: LinkedinAdsSourceConfig, plan: _Plan, window: Window
    ) -> list[_Row]:
        account = _account_urn(config.account_id)
        if plan.audience is None:
            pivots = [LEVEL_PIVOTS[config.level], *plan.pivots]
            return _collect(
                api,
                window,
                plan.groups(),
                lambda group: _statistics_url(pivots, window, f"accounts=List({account})", group),
            )
        if config.level == "account":
            facets = [("accounts", account)]
        else:
            # The audience finder takes one campaign (or group): find those with activity first.
            kind = "sponsoredCampaign" if config.level == "campaign" else "sponsoredCampaignGroup"
            name = "campaigns" if config.level == "campaign" else "campaignGroups"
            pivots = [LEVEL_PIVOTS[config.level]]
            active = _collect(
                api,
                window,
                [["impressions"]],
                lambda group: _statistics_url(pivots, window, f"accounts=List({account})", group),
            )
            facets = [(name, _urn(kind, _tail(urn))) for urn in sorted({r.urn for r in active})]
        rows: list[_Row] = []
        for facet, urn in facets:
            rows += self._audience_rows(api, plan, window, facet, urn)
        return rows

    def _audience_rows(
        self, api: _Api, plan: _Plan, window: Window, facet: str, urn: str
    ) -> list[_Row]:
        """One owner's audience rows: the analytics finder's value is the row's breakdown, the
        owner (the account, a campaign or a group) its urn."""
        pivot = str(plan.audience)
        found = _collect(
            api,
            window,
            plan.groups(),
            lambda group: _analytics_url(pivot, window, f"{facet}=List({urn})", group),
        )
        return [row._replace(urn=_decode(urn), extra=(row.urn,)) for row in found]

    def totals(
        self,
        config: LinkedinAdsSourceConfig,
        names: Sequence[str],
        window: Window,
        ctx: Ctx,
        *,
        daily: bool,
    ) -> list[dict[str, str | float | None]]:
        """The ad account's totals (`q=analytics&pivot=ACCOUNT`), as LinkedIn gives them (text
        kept): one row a day, or one for the window. A name that isn't a catalog metric is asked
        as it is (`costPerQualifiedLead`) and counts as one that doesn't add up."""
        asked = list(dict.fromkeys(names))
        groups = [asked[at : at + GROUP] for at in range(0, len(asked), GROUP)]
        shaped = Window(window.start, window.end, Period.DAY if daily else Period.RANGE)
        account = _account_urn(config.account_id)
        rows = _collect(
            self._api(ctx),
            shaped,
            groups,
            lambda group: _analytics_url("ACCOUNT", shaped, f"accounts=List({account})", group),
        )
        return [
            {n: None if row.metrics.get(n) is None else str(row.metrics[n]) for n in asked}
            for row in sorted(rows, key=lambda r: r.day)
        ]

    def api_watch(self, ctx: signals.WatchCtx) -> signals.ApiWatch:
        """The metrics of LinkedIn's schema page and the pivots of both finders, as that page
        lists them, with the listing fields this connector reads from endpoints of their own."""
        url = _watch.page_url(ctx.api_version)
        page = signals.fetch(ctx.http, url)
        metrics, pivots = _watch.metrics_of(page), _watch.pivots_of(page)
        if not metrics or not pivots:
            raise ValueError(f"no metric or pivot names in {url}: has the page's layout changed?")
        extra = [signals.ApiName(n) for n in (*_watch.PROSE_PIVOTS, *sorted(LISTED))]
        return signals.ApiWatch(source=url, names=(*metrics, *pivots, *extra))


# The request ---------------------------------------------------------------------------------


def _urn(kind: str, ident: str) -> str:
    return f"urn%3Ali%3A{kind}%3A{ident}"


def _account_urn(account_id: str) -> str:
    return _urn("sponsoredAccount", account_id)


def _decode(urn: str) -> str:
    return urn.replace("%3A", ":")


def _tail(urn: Any) -> str:
    """The id of a urn (`urn:li:sponsoredCampaign:123`: `123`)."""
    return str(urn).rsplit(":", 1)[-1]


def _day(part: Mapping[str, Any]) -> dt.date:
    return dt.date(int(part["year"]), int(part["month"]), int(part["day"]))


def _dates(window: Window) -> str:
    def one(day: dt.date) -> str:
        return f"(year:{day.year},month:{day.month},day:{day.day})"

    return f"(start:{one(window.start)},end:{one(window.end)})"


def _tail_of_request(window: Window, facet: str, fields: Sequence[str]) -> str:
    granularity = "DAILY" if window.period is Period.DAY else "ALL"
    asked = ",".join([*fields, "dateRange", "pivotValues"])
    return f"dateRange={_dates(window)}&timeGranularity={granularity}&{facet}&fields={asked}"


def _statistics_url(
    pivots: Sequence[str], window: Window, facet: str, fields: Sequence[str]
) -> str:
    """The statistics finder: the level's pivot, then the breakdowns."""
    return (
        f"{_oauth.API}/rest/adAnalytics?q=statistics&pivots=List({','.join(pivots)})&"
        + _tail_of_request(window, facet, fields)
    )


def _analytics_url(pivot: str, window: Window, facet: str, fields: Sequence[str]) -> str:
    """The analytics finder: one pivot (an audience one, or ACCOUNT)."""
    return f"{_oauth.API}/rest/adAnalytics?q=analytics&pivot={pivot}&" + _tail_of_request(
        window, facet, fields
    )


def _collect(
    api: _Api,
    window: Window,
    groups: Sequence[Sequence[str]],
    url_of: Callable[[Sequence[str]], str],
) -> list[_Row]:
    """The rows of every metric group, joined on the day and the pivot values. LinkedIn leaves
    out a row whose metrics are all 0: a key missing from a group is 0 for an additive metric
    and empty for one that doesn't add up; a metric missing from a row that is there is empty."""
    merged: dict[tuple[dt.date, tuple[str, ...]], dict[str, Any]] = {}
    present: list[set[tuple[dt.date, tuple[str, ...]]]] = []
    for group in groups:
        elements = _list(api.get(url_of(group)).get("elements"))
        if len(elements) >= ROW_CAP:
            raise _RowCap
        seen: set[tuple[dt.date, tuple[str, ...]]] = set()
        for element in elements:
            if not isinstance(element, dict):
                continue
            key = (
                _row_day(element, window),
                tuple(str(v) for v in element.get("pivotValues") or []),
            )
            seen.add(key)
            bucket = merged.setdefault(key, {})
            for name in group:
                bucket[name] = element.get(name)
        present.append(seen)
    for key, bucket in merged.items():
        for group, seen in zip(groups, present, strict=True):
            if key not in seen:
                for name in group:
                    bucket[name] = 0 if _additive(name) else None
    return [
        _Row(day, values[0] if values else "", values[1:], bucket)
        for (day, values), bucket in merged.items()
    ]


def _additive(name: str) -> bool:
    field = CATALOG.get(name)
    return field is not None and field.additive


def _row_day(element: Mapping[str, Any], window: Window) -> dt.date:
    """The day of a row: its own for rows of a day; for a period, the request's first day,
    once LinkedIn's echo of the range is the range asked (it widens one older than 6 months)."""
    span = element.get("dateRange")
    if not isinstance(span, dict) or not isinstance(span.get("start"), dict):
        raise ConnectorError(ErrorKind.BUG, "a LinkedIn row has no dateRange")
    start = _day(span["start"])
    if window.period is Period.DAY:
        return start
    end = _day(span["end"]) if isinstance(span.get("end"), dict) else start
    if (start, end) != (window.start, window.end):
        raise ConnectorError(
            ErrorKind.USER_ACTION, "LinkedIn widened the range", user_message=WIDENED
        )
    return window.start


def _list(raw: Any) -> list[Any]:
    return raw if isinstance(raw, list) else []


def _next(answer: Mapping[str, Any]) -> str | None:
    metadata = answer.get("metadata")
    token = metadata.get("nextPageToken") if isinstance(metadata, dict) else None
    return str(token) if token else None


# The rules -----------------------------------------------------------------------------------


def _clash(a: str, b: str) -> bool:
    """Whether LinkedIn can't give `a` and `b` together: it silently empties them (verified
    live 2026-11-22) or won't build the request."""
    for one, other in ((a, b), (b, a)):
        if one in AUDIENCE:
            if other in AUDIENCE:
                return AUDIENCE[one] != AUDIENCE[other]
            if other in BREAKDOWNS or other in NO_AUDIENCE_METRICS:
                return True
        if one == "device" and other in NO_DEVICE_METRICS:
            return True
    return False


def _refuse_clashes(plan: _Plan, period: Period) -> None:
    """The combinations LinkedIn answers with an empty field instead of a refusal, in our
    words: nothing is asked of LinkedIn."""
    picked = plan.picks
    for index, one in enumerate(picked):
        for other in picked[index + 1 :]:
            if _clash(one, other):
                raise FieldsRefused(
                    f"{one} with {other}",
                    user_message=f"LinkedIn can't give {_named(one)} together with "
                    f"{_named(other)}: untick one of them, or make a second pipeline "
                    "for the other.",
                )
    if period is Period.YEAR:
        limited = [n for n in picked if n in LIMITED]
        if limited:
            labels = ", ".join(_named(n) for n in limited)
            raise FieldsRefused(
                f"{limited} over a year",
                user_message=f"LinkedIn gives {labels} for at most 92 days in one row: untick "
                "it, or go back and choose rows of a day or a month.",
            )


def _named(name: str) -> str:
    """A field's label in a sentence: without the picker's per-row note."""
    return CATALOG.label_of(name).removesuffix(PER_ROW)


def _months_back(day: dt.date, months: int) -> dt.date:
    year, month = divmod(day.year * 12 + day.month - 1 - months, 12)
    month += 1
    return dt.date(year, month, min(day.day, calendar.monthrange(year, month)[1]))


def _audience_limit(period: Period, today: dt.date) -> dt.date:
    """The first day LinkedIn still gives audience data for, in rows of this period."""
    months = AUDIENCE_DAILY_MONTHS if period is Period.DAY else AUDIENCE_MONTHS
    return _months_back(today, months) + dt.timedelta(days=1)


def _refuse_old_audience(
    plan: _Plan, chosen: Mapping[str, Any], period: Period, today: dt.date
) -> None:
    """An audience breakdown from a first day older than LinkedIn keeps it, in our words."""
    if not plan.audience:
        return
    raw = str(chosen.get("start_date") or "")[:10]
    try:
        first = dt.date.fromisoformat(raw)
    except ValueError:
        return
    # A month's or a year's row begins on its first day: the run asks it whole or not at all.
    if period is Period.MONTH:
        first = first.replace(day=1)
    elif period is Period.YEAR:
        first = dt.date(first.year, 1, 1)
    limit = _audience_limit(period, today)
    if first < limit:
        earliest = limit  # the first day a pipeline may begin on: a whole month or year after it
        if period is Period.MONTH and limit.day != 1:
            earliest = (limit.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
        elif period is Period.YEAR and (limit.month, limit.day) != (1, 1):
            earliest = dt.date(limit.year + 1, 1, 1)
        raise FieldsRefused(
            f"audience breakdown from {first}",
            user_message=f"{TOO_EARLY} The first row would begin on {first}; the earliest first "
            f"day LinkedIn gives for this choice is {earliest}.",
        )


def _clip_audience(window: Window, today: dt.date) -> Window | None:
    """The window without the days before LinkedIn's audience data (days are clipped; a
    month or a year that starts earlier can't be, so it is skipped), None when nothing is left."""
    limit = _audience_limit(window.period, today)
    if window.end < limit:
        return None
    if window.start >= limit:
        return window
    if window.period in (Period.DAY, Period.RANGE):
        return Window(limit, window.end, window.period)
    return None


def _refusal(exc: ReportRefused) -> str:
    """LinkedIn's refusal of the request, with the fields and pivots it names in our labels;
    its own words when it names none."""
    labels = [_named(n) if CATALOG.get(n) else n for n in exc.fields]
    by_pivot: dict[str, str] = {}
    for field in CATALOG.fields:  # the main field before its companion id (`conversion_id`)
        if field.api_name and not field.always:
            by_pivot.setdefault(field.api_name.split(".")[0], _named(field.name))
    levels = {lv.api_name: f"the report type {lv.name}" for lv in CATALOG.levels if lv.api_name}
    labels += [levels.get(p) or by_pivot.get(p) or p for p in exc.pivots]
    if labels:
        shown = ", ".join(f'"{label}"' for label in labels)
        return (
            f"LinkedIn refused these fields: {shown}. Untick them, or make a second pipeline "
            "for them."
        )
    return f"LinkedIn refused this choice of fields: {exc.message}".strip()


# The listings and the lookups ---------------------------------------------------------------


def _account_label(item: Mapping[str, Any]) -> str:
    name = str(item.get("name") or "").strip()
    ident = str(item["id"])
    return f"{name} ({ident})" if name else ident


class _Joins:
    """The names and statuses of the account, its campaign groups, campaigns and creatives,
    read once per run and only when a row needs them. Made per run."""

    def __init__(self, api: _Api, config: LinkedinAdsSourceConfig) -> None:
        self._api = api
        self._account_id = config.account_id
        self._loaded: dict[str, dict[str, Mapping[str, Any]]] = {}

    def _listing(self, kind: str, path: str, size: int) -> dict[str, Mapping[str, Any]]:
        if kind not in self._loaded:
            base = f"{_oauth.API}/rest/adAccounts/{self._account_id}/{path}"

            def page(token: str | None) -> tuple[list[Any], str | None]:
                joined = "&" if "?" in base else "?"
                url = f"{base}{joined}pageSize={size}" + (f"&pageToken={token}" if token else "")
                answer = self._api.get(url)
                return _list(answer.get("elements")), _next(answer)

            self._loaded[kind] = {
                _tail(item["id"]): item
                for item in paginate(page)
                if isinstance(item, dict) and item.get("id") is not None
            }
        return self._loaded[kind]

    def account(self) -> Mapping[str, Any]:
        if "account" not in self._loaded:
            found = self._api.get(f"{_oauth.API}/rest/adAccounts/{self._account_id}")
            self._loaded["account"] = {self._account_id: found}
        return self._loaded["account"][self._account_id]

    def groups(self) -> dict[str, Mapping[str, Any]]:
        statuses = "ACTIVE,ARCHIVED,CANCELED,DRAFT,PAUSED,PENDING_DELETION,REMOVED"
        path = f"adCampaignGroups?q=search&search=(status:(values:List({statuses})))"
        return self._listing("groups", path, PAGE)

    def campaigns(self) -> dict[str, Mapping[str, Any]]:
        statuses = "ACTIVE,PAUSED,ARCHIVED,COMPLETED,CANCELED,DRAFT,PENDING_DELETION,REMOVED"
        path = f"adCampaigns?q=search&search=(status:(values:List({statuses})))"
        return self._listing("campaigns", path, PAGE)

    def creatives(self) -> dict[str, Mapping[str, Any]]:
        return self._listing("creatives", "creatives?q=criteria", CREATIVE_PAGE)


class _Lookups:
    """The names behind the ids and urns LinkedIn's rows hold (conversions, companies, audience
    taxonomies), looked up in batches and kept for the run. A lookup LinkedIn refuses leaves the
    value as it came: a name that can't be read is no reason to fail a run."""

    def __init__(self, api: _Api, ctx: Ctx, account_id: str) -> None:
        self._api, self._ctx, self._account_id = api, ctx, account_id
        self._names: dict[tuple[str, str], str] = {}
        self._lists: set[str] = set()

    def name(self, pivot: str, urn: str) -> str:
        return self._names.get((pivot, _tail(urn)), urn)

    def prepare(self, plan: _Plan, rows: Sequence[_Row]) -> None:
        if plan.audience:
            self._prepare(plan.audience, {r.extra[-1] for r in rows if r.extra})
        for index, pivot in enumerate(plan.pivots):
            if pivot in ("CONVERSION", "COMPANY"):
                self._prepare(pivot, {r.extra[index] for r in rows if len(r.extra) > index})

    def _prepare(self, pivot: str, values: set[str]) -> None:
        todo = sorted(v for v in values if (pivot, _tail(v)) not in self._names)
        if not todo:
            return
        try:
            self._lookup(pivot, todo)
        except ConnectorError as exc:
            if exc.kind in (ErrorKind.RETRYABLE, ErrorKind.RATE_LIMITED):
                raise
            self._ctx.logger.warning("LinkedIn names for %s not read: %s", pivot, exc)

    def _lookup(self, pivot: str, values: list[str]) -> None:
        ids = [_tail(v) for v in values]
        if pivot in ("MEMBER_JOB_FUNCTION", "MEMBER_SENIORITY"):
            endpoint = "functions" if pivot == "MEMBER_JOB_FUNCTION" else "seniorities"
            if endpoint not in self._lists:
                self._taxonomy(pivot, endpoint)
                self._lists.add(endpoint)
        elif pivot == "MEMBER_INDUSTRY":
            for ident in ids:
                path = f"industryTaxonomyVersions/DEFAULT/industries/{ident}?locale={LOCALE}"
                try:
                    found = self._api.get(f"{_oauth.API}/rest/{path}")
                except ConnectorError as exc:
                    if exc.kind in (ErrorKind.RETRYABLE, ErrorKind.RATE_LIMITED):
                        raise
                    self._ctx.logger.warning("LinkedIn industry %s not named: %s", ident, exc)
                    continue
                self._remember(pivot, ident, _localized(found))
        elif pivot == "MEMBER_COUNTRY_V2" or pivot in GEO_PIVOTS:
            self._batches(pivot, ids, "geo", lambda e: _nested(e, "defaultLocalizedName", "value"))
        elif pivot == "MEMBER_JOB_TITLE":
            self._batches(pivot, ids, "titles", _localized)
        elif pivot in ("MEMBER_COMPANY", "COMPANY"):
            self._batches(
                pivot, ids, "organizationsLookup", lambda e: _text(e.get("localizedName"))
            )
        elif pivot == "MEMBER_COMPANY_SIZE":
            for value in values:
                self._names[(pivot, _tail(value))] = _size(value)
        elif pivot == "CONVERSION":
            answer = self._api.get(
                f"{_oauth.API}/rest/conversions?q=account&account={_account_urn(self._account_id)}"
            )
            for item in _list(answer.get("elements")):
                if isinstance(item, dict) and item.get("id") is not None:
                    self._remember(pivot, _tail(item["id"]), _text(item.get("name")))

    def _taxonomy(self, pivot: str, endpoint: str) -> None:
        def page(start: int | None) -> tuple[list[Any], int | None]:
            at = start or 0
            answer = self._api.get(
                f"{_oauth.API}/rest/{endpoint}?locale={LOCALE}&start={at}&count={PAGE}"
            )
            found = _list(answer.get("elements"))
            return found, at + len(found) if len(found) >= PAGE else None

        for item in paginate(page):
            if isinstance(item, dict) and item.get("id") is not None:
                self._remember(pivot, _tail(item["id"]), _localized(item))

    def _batches(
        self,
        pivot: str,
        ids: list[str],
        endpoint: str,
        name_of: Callable[[Mapping[str, Any]], str],
    ) -> None:
        for at in range(0, len(ids), LOOKUP):
            batch = ids[at : at + LOOKUP]
            query = f"ids=List({','.join(batch)})"
            if endpoint in ("geo", "titles"):
                query += f"&locale={LOCALE}"
            results = self._api.get(f"{_oauth.API}/rest/{endpoint}?{query}").get("results")
            for ident, item in results.items() if isinstance(results, dict) else []:
                if isinstance(item, dict):
                    self._remember(pivot, str(ident), name_of(item))

    def _remember(self, pivot: str, ident: str, name: str) -> None:
        if name:
            self._names[(pivot, ident)] = name


GEO_PIVOTS = frozenset({"MEMBER_REGION_V2", "MEMBER_COUNTY", "MEMBER_DESIGNATED_MARKET_AREA"})


def _text(raw: Any) -> str:
    return str(raw).strip() if raw is not None else ""


def _nested(item: Mapping[str, Any], *path: str) -> str:
    value: Any = item
    for key in path:
        value = value.get(key) if isinstance(value, dict) else None
    return _text(value)


def _localized(item: Mapping[str, Any]) -> str:
    """A taxonomy item's English name (`name.localized.en_US`)."""
    return _nested(item, "name", "localized", "en_US")


def _size(value: str) -> str:
    """`SIZE_11_TO_50` as "11-50 employees", `SIZE_10001_OR_MORE` as "10001+ employees"."""
    if value in SIZES:
        return SIZES[value]
    parts = value.removeprefix("SIZE_").split("_")
    if len(parts) == 3 and parts[1] == "TO" and all(p.isdigit() for p in (parts[0], parts[2])):
        return f"{parts[0]}-{parts[2]} employees"
    if len(parts) == 3 and parts[1:] == ["OR", "MORE"] and parts[0].isdigit():
        return f"{parts[0]}+ employees"
    return value


# The rows as batches -------------------------------------------------------------------------


def _first_value(item: Mapping[str, Any], *path: str) -> Any:
    value: Any = item
    for key in path:
        value = value.get(key) if isinstance(value, Mapping) else None
    return value


def _reference(content: Any) -> str | None:
    """The first `reference` urn inside a creative's content (a post, a share, a document)."""
    if isinstance(content, dict):
        if isinstance(content.get("reference"), str):
            return str(content["reference"])
        for value in content.values():
            found = _reference(value)
            if found:
                return found
    return None


def _batch(
    config: LinkedinAdsSourceConfig,
    plan: _Plan,
    rows: Sequence[_Row],
    joins: _Joins,
    lookups: _Lookups,
) -> pa.RecordBatch:
    columns: dict[str, list[Any]] = {name: [] for name in plan.names}
    for row in rows:
        known = _Known(config, row, joins)
        for name in plan.names:
            columns[name].append(_cell(name, config, plan, row, known, lookups))
    return pa.RecordBatch.from_pydict(columns, schema=CATALOG.arrow_schema(plan.names))


class _Known:
    """The listing entries of one row: its creative, campaign, campaign group, found through
    the creative's campaign and the campaign's group. Loaded only when a column asks."""

    def __init__(self, config: LinkedinAdsSourceConfig, row: _Row, joins: _Joins) -> None:
        self.level, self.row, self.joins = config.level, row, joins

    def creative(self) -> Mapping[str, Any]:
        if self.level != "creative":
            return {}
        return self.joins.creatives().get(_tail(self.row.urn), {})

    def campaign_id(self) -> str | None:
        if self.level == "campaign":
            return _tail(self.row.urn)
        if self.level == "creative":
            urn = self.creative().get("campaign")
            return _tail(urn) if urn else None
        return None

    def campaign(self) -> Mapping[str, Any]:
        ident = self.campaign_id()
        return self.joins.campaigns().get(ident, {}) if ident else {}

    def group_id(self) -> str | None:
        if self.level == "campaign_group":
            return _tail(self.row.urn)
        urn = self.campaign().get("campaignGroup")
        return _tail(urn) if urn else None

    def group(self) -> Mapping[str, Any]:
        ident = self.group_id()
        return self.joins.groups().get(ident, {}) if ident else {}


def _cell(
    name: str,
    config: LinkedinAdsSourceConfig,
    plan: _Plan,
    row: _Row,
    known: _Known,
    lookups: _Lookups,
) -> Any:
    """One column of one row, as its catalog type."""
    if name == DATE:
        return row.day
    if name in METRICS:
        return _metric(name, row.metrics.get(name))
    if name == "account_id":
        return config.account_id
    if name in ("account_name", "currency"):
        account = known.joins.account()
        return _text(account.get("name" if name == "account_name" else "currency")) or None
    if name == "campaign_group_id":
        return known.group_id()
    if name == "campaign_id":
        return known.campaign_id()
    if name == "creative_id":
        return _tail(row.urn)
    if name in ("campaign_group_name", "campaign_group_status"):
        return _text(known.group().get("name" if name.endswith("name") else "status")) or None
    if name.startswith("campaign_"):
        return _campaign_cell(name, known.campaign())
    if name.startswith("creative_"):
        creative = known.creative()
        if name == "creative_post":
            return _reference(creative.get("content"))
        return _text(creative.get("name" if name == "creative_name" else "intendedStatus")) or None
    if name in AUDIENCE:
        value = row.extra[-1] if row.extra else None
        return _pivot_value(name, AUDIENCE[name], value, lookups)
    pivot = BREAKDOWNS[name]
    at = plan.pivots.index(pivot)
    return _pivot_value(name, pivot, row.extra[at] if at < len(row.extra) else None, lookups)


def _campaign_cell(name: str, campaign: Mapping[str, Any]) -> str | None:
    path = {
        "campaign_name": ("name",),
        "campaign_status": ("status",),
        "campaign_type": ("type",),
        "campaign_objective": ("objectiveType",),
        "campaign_cost_type": ("costType",),
        "campaign_optimization_goal": ("optimizationTargetType",),
        "campaign_country": ("locale", "country"),
        "campaign_language": ("locale", "language"),
    }[name]
    return _text(_first_value(campaign, *path)) or None


def _pivot_value(name: str, pivot: str, value: str | None, lookups: _Lookups) -> str | None:
    """A breakdown's value: the name behind an id where LinkedIn has one, the id for a field
    named `..._id`, else the value as LinkedIn sends it."""
    if value is None:
        return None
    if name.endswith("_id"):
        return _tail(value)
    if pivot in LOOKED_UP:
        return lookups.name(pivot, value)
    return value


LOOKED_UP = frozenset(
    {"CONVERSION", "COMPANY", "MEMBER_COMPANY", "MEMBER_JOB_FUNCTION", "MEMBER_SENIORITY"}
    | {"MEMBER_INDUSTRY", "MEMBER_JOB_TITLE", "MEMBER_COUNTRY_V2", "MEMBER_COMPANY_SIZE"}
    | GEO_PIVOTS
)


def _metric(name: str, raw: Any) -> Any:
    """A metric as its catalog type. Money (decimal text with float noise) is rounded to 2
    decimals; a metric LinkedIn left out of the row is empty, never 0."""
    if raw is None:
        return None
    field = CATALOG.get(name)
    if field is None:
        raise ConnectorError(ErrorKind.BUG, f"{name!r} is not in the catalog")
    try:
        number = Decimal(str(raw))
    except InvalidOperation:
        raise ConnectorError(ErrorKind.BUG, f"LinkedIn gave {name} a non-number") from None
    if name in MONEY:
        return float(number.quantize(Decimal("0.01"), rounding=ROUND_HALF_EVEN))
    if field.type is FieldType.INTEGER:
        if number != number.to_integral_value():
            raise ConnectorError(ErrorKind.BUG, f"LinkedIn gave {name} a fraction")
        return int(number)
    return float(number)


source = LinkedinAdsSource()
# The whole API for AI clients (docs/mcp.md section 11): the registry's reads, and its changes
# beside the typed ones. Editing is the connection's `rw_ads` scope (`auth.edit_scopes`) and the
# Pipelinica grant per ad account (AI access).
reads = (ListOperations(SURFACE), ApiRead(source))
actions = (SetStatus(source), SetDailyBudget(source), ApiCall(source))
