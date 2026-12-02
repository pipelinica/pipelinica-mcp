"""Facebook Ads source: daily, ad-level Insights from the Meta Marketing API.

Behaviour kept from legacy `pipeline_vm/facebook_ads.py`:
- the stored token is exchanged for a fresh long-lived one on every run and stored back
- reports run as async jobs over 31-day chunks; a chunk that keeps failing (3 attempts) is
  split into smaller ones (11, 4, 2, then 1 day) after a doubling wait (20, 40, 80, 160 s)
- the result page size starts at 1000 and halves on "Please reduce the amount of data"

Fixed: job polling has a timeout; errors the customer must fix (token, permissions, a missing
account) stop the run at once, and Meta rate limits stop it after the per-call retries, instead
of grinding through every chunk retry and split; every wait ends before the run deadline.

New: the Insights level (legacy: always `ad`), and the wizard asks Facebook whether it accepts
the fields (`check`).
"""

import calendar
import concurrent.futures
import datetime as dt
import re
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from typing import Any

import pyarrow as pa
from facebook_business.adobjects.adaccount import AdAccount
from facebook_business.api import FacebookAdsApi
from facebook_business.exceptions import FacebookRequestError
from facebook_business.session import FacebookSession
from pydantic import BaseModel, ConfigDict, Field, field_validator

from pipelinica.connectors._meta import (
    API_VERSION,
    RECONNECT,
    ad_accounts,
    classify,
    connect,
    exchange_token,
    to_connector_error,
)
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
    period_of,
    setting,
)
from pipelinica.connectors.facebook_ads._actions import (
    SendConversionEvents,
    SetDailyBudget,
    SetStatus,
)
from pipelinica.connectors.facebook_ads._api import ApiCall, ApiRead, load
from pipelinica.connectors.facebook_ads._graph import report_params, run_report
from pipelinica.connectors.facebook_ads._rows import (
    ACTION_FIELDS,
    CATALOG,
    entries,
    list_total,
    to_batch,
)
from pipelinica.connectors.kit import http, signals
from pipelinica.connectors.kit.surface import ListOperations
from pipelinica.connectors.kit.windows import split_window

CHUNK_DAYS = (31, 11, 4, 2, 1)
ATTEMPTS_PER_CHUNK = 3
FIRST_SPLIT_WAIT = 20.0
BREAKDOWNS = tuple(f.name for f in CATALOG.fields if f.group == "breakdowns")
# The breakdowns the picker's hint asks about: the popular ones (owner, 2026-11-21). Staging and
# production share one Facebook app, whose hourly call limit can't take one ask per breakdown on
# every tick; Continue's check() decides the others.
HINTED = tuple(f.name for f in CATALOG.fields if f.group == "breakdowns" and f.popular)
LEVELS = tuple(level.id for level in CATALOG.levels)
# Facebook's refusal of breakdowns that don't combine. It lists `action_type`, the default action
# breakdown, which the customer never picks.
COMBINATION = re.compile(r"Current combination of data breakdown columns \(([^)]*)\) is invalid")
# Facebook's refusal of a SKAN postback count (ALONE) beside other fields; it names the count.
ALONE_REFUSED = re.compile(r"\b(\w+) should not be queried with other field values")
# Legacy default when a pipeline has no schema_fields.
DEFAULT_FIELDS = (
    "account_currency", "campaign_name", "adset_name", "ad_name", "impressions",
    "inline_link_clicks", "spend",
)  # fmt: skip
REQUEST_FIELDS = frozenset(
    {f.name for f in CATALOG.fields if f.name != "date" and f.name not in BREAKDOWNS}
    | ACTION_FIELDS.keys()
)
STOP_KINDS = frozenset({ErrorKind.USER_ACTION, ErrorKind.RATE_LIMITED})
# A breakdown Facebook gives only beside another (probed 2026-11-19: Placement alone is refused
# as "an invalid combination" of one breakdown), and the one it needs: to say so when Facebook
# refuses it alone, and for the probe to try it beside that one. Facebook still decides.
NEEDS = {"platform_position": "publisher_platform"}
# With any breakdown, Facebook leaves reach, frequency and its unique counts empty, without an
# error, for a request that starts more than 13 months back (staging 2026-11-21: 0 of 1,974 range
# rows from 15 months back had them, all 1,878 from 12 months; without a breakdown all had them).
# A run that merges by date never asks those days again, so it can't overwrite the values it
# stored; a write that replaces everything (`Window.replaces`) asks them all, and their rows come
# with those fields empty (owner, 2026-11-22: empty, never 0).
REACH_MONTHS = 13
# SKAN postback counts, which Facebook refuses beside any other metric, another count included
# ("total_postbacks should not be queried with other field values"), and takes alone or beside
# fields that aren't metrics (probed 2026-11-22: Campaign name, the Age breakdown): the probe asks
# them alone, the picker greys them beside a metric (`_ruled`), and Facebook decides on Continue.
ALONE = frozenset({"total_postbacks", "total_postbacks_detailed", "total_postbacks_detailed_v4"})
# Every metric a pick can hold: the numbers, and the columns per action type.
METRICS = frozenset(
    {
        f.name
        for f in CATALOG.fields
        if f.kind is FieldKind.METRIC
        or (f.kind is None and f.type in (FieldType.INTEGER, FieldType.NUMBER))
    }
    | ACTION_FIELDS.keys()
)
# Breakdowns Facebook refuses beside `action_type`, the action breakdown it applies by default,
# and takes with none (probed 2026-11-21): asked without it, so never beside a field answered
# per action type (ACTION_FIELDS), whose columns need it. check() says so before asking.
# `signal_source` beside them gets "Service temporarily unavailable" (2/1504041) instead.
WITHOUT_ACTION_TYPE = frozenset({
    "affiliate_click_region", "affiliate_link_url", "breakdown_ad_objective",
    "crm_advertiser_l12_territory_ids",
    "crm_ult_advertiser_id",
    "existing_post_id", "instagram_ads_follow_type", "instagram_ads_instagram_media_product_type",
    "instagram_ads_time_since_creation_bucket", "is_rendered_as_delayed_skip_ad",
    "sot_attribution_model_type", "sot_attribution_window", "sot_channel", "sot_event_type",
    "signal_source", "sot_source", "standard_event_content_type",
})  # fmt: skip
# Facebook's answers about breakdowns (`compatible`), per (account, level, ticked breakdowns),
# the latest kept: module state, as the source object is shared between threads and keeps none.
COMPATIBLE_KEPT = 1024
_COMPATIBLE: OrderedDict[tuple[str, str, frozenset[str]], tuple[float, frozenset[str]]] = (
    OrderedDict()
)
_COMPATIBLE_LOCK = threading.Lock()
# The hint's limits: seconds for one Insights ask and for all of them together, and how long an
# answer and a failure are kept.
HINT_TIMEOUT = 4.0
HINT_TOTAL = 4.5
ANSWER_KEPT = 3600.0
FAILURE_KEPT = 60.0
# `act_` and ASCII digits without a leading zero: one spelling per ad account.
ACCOUNT = re.compile(r"act_[1-9][0-9]{0,19}")
# What the weekly API check reads: Meta's Python SDK, generated from Meta's API specs.
WATCH_REPO = "facebook/facebook-python-business-sdk"
WATCH_PATH = "facebook_business/adobjects/adsinsights.py"


class SchemaFields(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)

    fields: list[str]
    breakdowns: list[str] = []

    @field_validator("fields")
    @classmethod
    def _known_fields(cls, value: list[str]) -> list[str]:
        unknown = sorted(set(value) - REQUEST_FIELDS)
        if unknown:
            raise ValueError(f"unknown Insights fields: {unknown}")
        return value

    @field_validator("breakdowns")
    @classmethod
    def _known_breakdowns(cls, value: list[str]) -> list[str]:
        unknown = sorted(set(value) - set(BREAKDOWNS))
        if unknown:
            raise ValueError(f"unknown breakdowns: {unknown}")
        return value


class FacebookAdsSourceConfig(ConnectorConfig):
    """`pipelines/{id}.source.facebook_ads`. The wizard stores a preset's fields and breakdowns
    in `schema_fields` (and its name in `schema_name`)."""

    account_id: str = Field(
        pattern=r"^act_[1-9][0-9]{0,19}$",
        json_schema_extra=setting("Ad account", SettingKind.CHOICE, label_key="account_name"),
    )
    schema_fields: SchemaFields | None = Field(
        default=None,
        json_schema_extra=setting("Fields", SettingKind.FIELDS, label_key="schema_name"),
    )
    # The Insights level, stored by the wizard when it is not legacy's `ad`.
    level: str = LEVELS[0]

    @field_validator("level")
    @classmethod
    def _known_level(cls, value: str) -> str:
        if value not in LEVELS:
            raise ValueError(f"unknown level {value!r}")
        return value

    @property
    def fields(self) -> list[str]:
        return list(self.schema_fields.fields if self.schema_fields else DEFAULT_FIELDS)

    @property
    def breakdowns(self) -> list[str]:
        return list(self.schema_fields.breakdowns if self.schema_fields else [])


class FacebookAdsSource(Source[FacebookAdsSourceConfig]):
    config_model = FacebookAdsSourceConfig

    def __init__(
        self,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._sleep = sleep
        self._clock = clock

    def options(self, key: str, chosen: Mapping[str, Any], ctx: Ctx) -> list[Option]:
        """The ad accounts the connected Facebook user can read (`_meta.ad_accounts`)."""
        if key != "account_id":
            return super().options(key, chosen, ctx)
        return ad_accounts(ctx, self._sleep)

    def check(self, key: str, chosen: Mapping[str, Any], ctx: Ctx) -> Mapping[str, Any]:
        """Asks Facebook whether it accepts the fields at the level: a synchronous Insights call
        for yesterday, of one row. Facebook names the breakdowns it can't combine; no list of
        its own rules is kept here (docs/field-selection.md). A row of a longer period asks the
        same fields over the period (`all_days`), so the check stays one day: a synchronous call
        over a year could time out. A range's check asks one day in the range's shape."""
        if key != "schema_fields":
            return super().check(key, chosen, ctx)
        config = self.parse_config(chosen)
        counted = _counted_once(config)
        first = _first_day(chosen)
        cutoff = _reach_cutoff(_today())
        # Rows of a day, week, month or year keep them, empty before the cutoff (`note`); the
        # one row of a range would have them empty for good.
        ranged = period_of(chosen) is Period.RANGE
        if counted and ranged and first is not None and first < cutoff:
            labels = ", ".join(CATALOG.label_of(n) for n in counted)
            raise FieldsRefused(
                f"{counted} with breakdowns from {first}",
                user_message=f"Facebook gives {labels} with breakdowns only from {cutoff} on: go "
                "back and pick a later first day, or untick the breakdowns.",
            )
        alone = [n for n in config.breakdowns if n in WITHOUT_ACTION_TYPE]
        per_type = [n for n in config.fields if n in ACTION_FIELDS]
        if alone and per_type:
            labels = ", ".join(CATALOG.label_of(n) for n in alone)
            columns = ", ".join(CATALOG.label_of(n) for n in per_type)
            raise FieldsRefused(
                f"{alone} need no action breakdown, {per_type} need action_type",
                user_message=f"Facebook gives {labels} only without the columns per action "
                f"type: untick {columns}, or make a second pipeline for them.",
            )
        token = ctx.credentials.get("access_token")
        if not token:
            raise ConnectorError(
                ErrorKind.USER_ACTION, "missing access_token", user_message=RECONNECT
            )
        api = connect(str(token), ctx)
        day = dt.datetime.now(dt.UTC).date() - dt.timedelta(days=1)
        # A range asks one day in its own shape (`all_days`), not its days: this synchronous call
        # refused a year (365 days: "Invalid parameter", 272 passed) that the run's async job
        # took (staging 2026-11-21). Any other period: the day.
        period = Period.RANGE if period_of(chosen) is Period.RANGE else Period.DAY
        params = _params(Window(day, day, period), config)

        def first_row() -> object:
            rows = AdAccount(config.account_id, api=api).get_insights(params={**params, "limit": 1})
            return next(iter(rows), None)

        try:
            http.retried(first_row, ctx, classify=classify, sleep=self._sleep)
        except Exception as exc:
            raise _refusal(exc) from exc
        return {}

    def compatible(
        self,
        key: str,
        level: str | None,
        chosen: Sequence[str],
        answered: Mapping[str, Any],
        ctx: Ctx,
    ) -> frozenset[str]:
        """The popular breakdowns (HINTED) Facebook refuses beside the ticked ones, asked of
        Facebook: for each one not ticked, one Insights call (yesterday, one row, one cheap
        field) with the ticked breakdowns and that one, all at once. The other breakdowns are
        never greyed by an ask: Continue's check() asks Facebook about them. Placement is asked
        with its platform (NEEDS) so it stays available. When the ticked breakdowns are refused
        by themselves, the answer is the ticked ones Facebook names (they clash) and nothing else
        is greyed by the ask. A hint for the picker: short timeouts, no retry; an answer is kept
        an hour per account, level and ticked breakdowns, a failure a minute, and it greys
        nothing. Besides, the rules kept here grey without an ask (`_ruled`): the columns per
        action type and the breakdowns Facebook gives only without them, and the SKAN postback
        counts beside another metric."""
        if key != "schema_fields":
            return super().compatible(key, level, chosen, answered, ctx)
        ruled = _ruled(chosen) | _unreached(chosen, answered)
        account = str(answered.get("account_id") or "")
        level = level or LEVELS[0]
        ticked = frozenset(n for n in chosen if n in BREAKDOWNS)
        token = ctx.credentials.get("access_token")
        if not (ACCOUNT.fullmatch(account) and level in LEVELS and ticked and token):
            return ruled
        remembered = (account, level, ticked)
        now = self._clock()
        with _COMPATIBLE_LOCK:
            kept = _COMPATIBLE.get(remembered)
            if kept is not None and kept[0] > now:
                _COMPATIBLE.move_to_end(remembered)
                return kept[1] | ruled
        found, keep = self._refused(account, level, ticked, str(token), ctx)
        with _COMPATIBLE_LOCK:
            _COMPATIBLE[remembered] = (now + keep, found)
            _COMPATIBLE.move_to_end(remembered)
            while len(_COMPATIBLE) > COMPATIBLE_KEPT:
                _COMPATIBLE.popitem(last=False)
        return found | ruled

    def _refused(
        self, account: str, level: str, ticked: frozenset[str], token: str, ctx: Ctx
    ) -> tuple[frozenset[str], float]:
        """Facebook's answer for the ticked breakdowns, and how long to keep it."""
        # Placement needs its platform: ticked alone it is asked with it (check() says so).
        base = ticked | {NEEDS[n] for n in ticked if n in NEEDS}
        candidates = [n for n in HINTED if n not in ticked]
        trials = {n: base | {n, NEEDS.get(n, n)} for n in candidates}
        trials[""] = base  # the ticked ones by themselves
        day = dt.datetime.now(dt.UTC).date() - dt.timedelta(days=1)
        pool = concurrent.futures.ThreadPoolExecutor(max_workers=len(trials))
        futures = {
            name: pool.submit(_ask, account, level, picks, day, token, ctx)
            for name, picks in trials.items()
        }
        # Returns at once and cancels nothing: every ask runs, a slow one is only left behind
        # (the wait below has the time limit).
        pool.shutdown(wait=False)
        concurrent.futures.wait(futures.values(), timeout=HINT_TOTAL)
        refusals: dict[str, frozenset[str] | None] = {}
        try:
            for name, future in futures.items():
                refusals[name] = future.result(timeout=0)
        except Exception as exc:  # a timeout, the network, the token: no answer, no greying
            ctx.logger.warning("Facebook compatibility not read: %s", type(exc).__name__)
            return frozenset(), FAILURE_KEPT
        clash = refusals[""]
        if clash is not None:  # the ticked ones clash: grey nothing else
            return (clash & ticked) or ticked, ANSWER_KEPT
        return frozenset(n for n in candidates if refusals[n] is not None), ANSWER_KEPT

    def note(
        self, key: str, level: str | None, chosen: Sequence[str], answered: Mapping[str, Any]
    ) -> str:
        """Rows from before the cutoff have reach, frequency and the unique counts empty beside
        a breakdown (owner, 2026-11-22: keep the field, leave those rows empty, never 0)."""
        if key != "schema_fields":
            return ""
        counted = _counted(chosen)
        first = _first_day(answered)
        cutoff = _reach_cutoff(_today())
        if not counted or first is None or first >= cutoff or period_of(answered) is Period.RANGE:
            return ""
        labels = ", ".join(CATALOG.label_of(n) for n in counted)
        return (
            f"Facebook gives {labels} with breakdowns only from {cutoff} on: rows before that "
            "have them empty."
        )

    def classify(self, exc: Exception) -> ErrorKind:
        return classify(exc)

    def trial_base(self, key: str, level: str | None, name: str, ctx: Ctx) -> list[str] | None:
        """The probe tries a breakdown that needs another (NEEDS) on the level's first preset
        with that other one beside it, and one Facebook gives only without the action type
        (WITHOUT_ACTION_TYPE) on that preset without its fields answered per action type, and a
        SKAN postback count (ALONE) alone."""
        if name in ALONE:
            return []
        needed = NEEDS.get(name)
        if needed is None and name not in WITHOUT_ACTION_TYPE:
            return None
        always = {f.name for f in CATALOG.fields if f.always}
        preset = next(p for p in CATALOG.presets if (p.level or CATALOG.default_level) == level)
        picks = [n for names in preset.fields.values() for n in names if n not in always]
        if needed is None:
            return [n for n in picks if n not in ACTION_FIELDS]
        return [*picks, needed]

    def totals(
        self,
        config: FacebookAdsSourceConfig,
        names: Sequence[str],
        window: Window,
        ctx: Ctx,
        *,
        daily: bool,
    ) -> list[dict[str, str | float | None]]:
        """Account-level Insights: reach is the account's, not a sum of its ads'. A list metric
        comes back per action type: `<type>.actions` and `<type>.values` for our dynamic
        columns, `<type>.<metric>` for Facebook's own (`lead.cost_per_action_type`). The lists
        of other names (outbound clicks, video counts and their ratios) come back as one plain
        value under their own name: the entries' sum."""
        token = ctx.credentials.get("access_token")
        if not token:
            raise ConnectorError(
                ErrorKind.USER_ACTION, "missing access_token", user_message=RECONNECT
            )
        api = connect(str(token), ctx)
        asked: dict[str, str] = {}  # Facebook's field -> our name, or the list's suffix
        plain: set[str] = set()  # Facebook's fields whose list is summed into one value
        for name in names:
            if name in ACTION_FIELDS or "." not in name:
                asked[CATALOG.api_name_of(name)] = ACTION_FIELDS.get(name, name)
                if name not in ACTION_FIELDS:
                    plain.add(CATALOG.api_name_of(name))
            else:
                asked[name.rsplit(".", 1)[1]] = name.rsplit(".", 1)[1]
        params = {
            **report_params(window, list(asked), [], "account"),
            "time_increment": 1 if daily else "all_days",
            "limit": 500,
        }

        def rows() -> list[dict[str, Any]]:
            insights = AdAccount(config.account_id, api=api).get_insights(params=params)
            return [dict(row) for row in insights]

        try:
            found = http.retried(rows, ctx, classify=classify, sleep=self._sleep)
        except Exception as exc:
            raise _refusal(exc) from exc
        totals = []
        for row in found:
            values: dict[str, str | float | None] = {}
            for field, ours in asked.items():
                raw = row.get(field)
                if isinstance(raw, list) and field in plain:  # the entries' sum, as text
                    metric = CATALOG.get(ours)  # a ratio's api_name is no catalog field
                    summable = metric is not None and metric.additive
                    total = list_total(raw, ours, summable=summable)
                    values[ours] = None if total is None else str(total)
                elif isinstance(raw, list):
                    for kind, value in entries(raw, field):
                        values[f"{kind}.{ours}"] = value
                else:
                    values[ours] = raw
            totals.append(values)
        return totals

    def api_watch(self, ctx: signals.WatchCtx) -> signals.ApiWatch:
        """Insights' fields and breakdowns, and its levels, as Meta's Python SDK lists them on
        its main branch; a field keeps the SDK's type (`list<AdsActionStats>`). No name carries
        a level: the SDK says none, and Facebook leaves out another level's fields without an
        error, so the probe decides where a field works."""
        text = signals.github_raw(ctx.http, WATCH_REPO, WATCH_PATH)
        types = dict(
            re.findall(
                r"^        '(\w+)': '([^']*)',?$",
                _sdk_block(text, "    _field_types = {"),
                re.MULTILINE,
            )
        )
        fields = _sdk_values(text, "Field")
        names = [signals.ApiName(name, type=types.get(name)) for name in fields]
        names += [signals.ApiName(name) for name in _sdk_values(text, "Breakdowns")]
        return signals.ApiWatch(
            source=f"{signals.GITHUB_RAW}/{WATCH_REPO}/main/{WATCH_PATH}",
            names=tuple(names),
            levels=tuple(_sdk_values(text, "Level")),
        )

    def fetch(
        self, config: FacebookAdsSourceConfig, window: Window | None, ctx: Ctx
    ) -> Iterator[pa.RecordBatch]:
        if window is None:
            raise ConnectorError(ErrorKind.BUG, "facebook_ads is incremental and needs a window")
        cut = _within_reach(config, window, _today())
        if cut is None:
            return  # every day of the window is out of Facebook's reach for these fields
        window = cut
        api = connect(exchange_token(ctx, self._sleep), ctx)
        if window.period is not Period.DAY:
            # One ask per period, never split: Facebook's unique counts hold for the whole range.
            for part in window.periods():
                if rows := self._period(api, config, part, ctx):
                    yield to_batch(rows, config.fields, config.breakdowns)
            return
        for part in _split_at_cutoff(config, window, _today()):
            for chunk in split_window(part, CHUNK_DAYS[0]):
                yield from self._chunk(api, config, chunk, ctx, level=0)

    def _chunk(
        self,
        api: FacebookAdsApi,
        config: FacebookAdsSourceConfig,
        window: Window,
        ctx: Ctx,
        level: int,
    ) -> Iterator[pa.RecordBatch]:
        """Rows of one chunk, all at once: a retried chunk never yields a row twice."""
        try:
            rows = self._with_attempts(api, config, window, ctx)
        except ConnectorError as error:
            wait = FIRST_SPLIT_WAIT * 2**level
            last_level = level + 1 == len(CHUNK_DAYS)
            if error.kind in STOP_KINDS or last_level or wait >= ctx.remaining_seconds():
                raise
            ctx.logger.warning(
                "Insights failed for %s..%s (%s); retrying in %d-day chunks after %g s",
                window.start,
                window.end,
                error,
                CHUNK_DAYS[level + 1],
                wait,
            )
        else:
            if rows:
                yield to_batch(rows, config.fields, config.breakdowns)
            return
        self._sleep(wait)
        for part in split_window(window, CHUNK_DAYS[level + 1]):
            yield from self._chunk(api, config, part, ctx, level + 1)

    def _period(
        self, api: FacebookAdsApi, config: FacebookAdsSourceConfig, period: Window, ctx: Ctx
    ) -> list[dict[str, object]]:
        """Rows of one whole period. A period that keeps failing can't be split as days are:
        the error keeps its kind (an outage still retries) and says what the customer can
        change."""
        try:
            return self._with_attempts(api, config, period, ctx)
        except ConnectorError as error:
            if error.kind in STOP_KINDS:
                raise
            raise ConnectorError(
                error.kind,
                str(error),
                user_message=f"Facebook couldn't count {period.start} to {period.end} as one "
                f"{period.period}. Choose fewer breakdowns or fields, or one row a day.",
                retry_after=error.retry_after,
            ) from error

    def _with_attempts(
        self, api: FacebookAdsApi, config: FacebookAdsSourceConfig, window: Window, ctx: Ctx
    ) -> list[dict[str, object]]:
        params = _params(window, config)
        error: ConnectorError | None = None
        for _ in range(ATTEMPTS_PER_CHUNK):
            try:
                return run_report(api, config.account_id, params, ctx, self._sleep, self._clock)
            except Exception as exc:
                error = to_connector_error(exc)
                if error.kind in STOP_KINDS:
                    raise error from exc
        assert error is not None
        raise error


def _today() -> dt.date:
    return dt.datetime.now(dt.UTC).date()


def _reach_cutoff(today: dt.date) -> dt.date:
    """The first day Facebook still gives unique counts for with breakdowns: 13 months back."""
    month = today.month - REACH_MONTHS
    year, month = today.year + (month - 1) // 12, (month - 1) % 12 + 1
    last = calendar.monthrange(year, month)[1]
    return dt.date(year, month, min(today.day, last))


def _counted_once(config: FacebookAdsSourceConfig) -> list[str]:
    """The picked fields Facebook leaves empty past `REACH_MONTHS` beside a breakdown: reach,
    frequency and its unique counts (none without a breakdown)."""
    return _counted([*config.fields, *config.breakdowns])


def _split_at_cutoff(
    config: FacebookAdsSourceConfig, window: Window, today: dt.date
) -> list[Window]:
    """Days from both sides of the cutoff, asked apart when the unique fields are picked with a
    breakdown: Facebook leaves them empty in every row of a request that starts before it."""
    cutoff = _reach_cutoff(today)
    if not _counted_once(config) or not window.start < cutoff <= window.end:
        return [window]
    before = Window(window.start, cutoff - dt.timedelta(days=1), window.period)
    return [before, Window(cutoff, window.end, window.period)]


def _counted(chosen: Sequence[str]) -> list[str]:
    """`_counted_once` of the picks by name."""
    if not any(n in BREAKDOWNS for n in chosen):
        return []
    return [n for n in dict.fromkeys(chosen) if _once(n)]


def _once(name: str) -> bool:
    """Reach, frequency or a unique count: Facebook leaves it empty past `REACH_MONTHS` beside
    a breakdown."""
    return name in ("reach", "frequency") or name.startswith(("unique_", "cost_per_unique_"))


def _unreached(chosen: Collection[str], answered: Mapping[str, Any]) -> frozenset[str]:
    """One row of a range from before the cutoff can't have reach, frequency or the unique
    counts beside a breakdown (check() refuses it): each side greys the other."""
    first = _first_day(answered)
    if period_of(answered) is not Period.RANGE or first is None or first >= _reach_cutoff(_today()):
        return frozenset()
    found: set[str] = set()
    if any(n in BREAKDOWNS for n in chosen):
        found |= {f.name for f in CATALOG.fields if _once(f.name)} | {
            n for n in ACTION_FIELDS if _once(n)
        }
    if any(_once(n) for n in chosen):
        found |= set(BREAKDOWNS)
    return frozenset(found)


def _first_day(chosen: Mapping[str, Any]) -> dt.date | None:
    try:
        return dt.date.fromisoformat(str(chosen.get("start_date"))[:10])
    except ValueError:
        return None


def _within_reach(config: FacebookAdsSourceConfig, window: Window, today: dt.date) -> Window | None:
    """The part of `window` Facebook still counts the picked unique fields for: periods that
    start before the cutoff are left out (their stored rows keep their values); None when none
    is left. A write that replaces everything keeps nothing, so it asks them all: their unique
    fields come empty (owner, 2026-11-22: empty, never 0). A whole range can't be cut: one that
    starts before the cutoff fails for the customer to change."""
    cutoff = _reach_cutoff(today)
    if not _counted_once(config) or window.start >= cutoff:
        return window
    if window.replaces and window.period is not Period.RANGE:
        return window
    if window.period is Period.RANGE:
        labels = ", ".join(CATALOG.label_of(n) for n in _counted_once(config))
        raise ConnectorError(
            ErrorKind.USER_ACTION,
            f"range from {window.start} with unique counts and breakdowns",
            user_message=f"Facebook no longer gives {labels} with breakdowns for a range that "
            f"starts on {window.start} (only from {cutoff} on), so this row is no longer "
            "refreshed: your table keeps its values. Pause the pipeline, or untick the breakdowns.",
        )
    start = cutoff if window.period.start_of(cutoff) == cutoff else window.period.after(cutoff)
    return Window(start, window.end, window.period) if start <= window.end else None


def _params(window: Window, config: FacebookAdsSourceConfig) -> dict[str, Any]:
    """The Insights request, in Facebook's names for the fields and the level; with no action
    breakdown for a breakdown Facebook gives only without one (WITHOUT_ACTION_TYPE)."""
    return report_params(
        window,
        [CATALOG.api_name_of(n) for n in config.fields],
        [CATALOG.api_name_of(n) for n in config.breakdowns],
        CATALOG.level_api_name(config.level),
        action_type=not WITHOUT_ACTION_TYPE & set(config.breakdowns),
    )


def _ask(
    account: str,
    level: str,
    breakdowns: frozenset[str],
    day: dt.date,
    token: str,
    ctx: Ctx,
) -> frozenset[str] | None:
    """One Insights call of one row for `day` with these breakdowns, once, with a short timeout:
    None when Facebook takes it, else the breakdowns it names as not combining. Any other error
    is raised."""
    session = FacebookSession(
        ctx.app_config["app_id"], ctx.app_config["app_secret"], token, timeout=HINT_TIMEOUT
    )
    api = FacebookAdsApi(session, api_version=API_VERSION)
    params = report_params(
        Window(day, day),
        [CATALOG.api_name_of("spend")],
        [CATALOG.api_name_of(n) for n in sorted(breakdowns)],
        CATALOG.level_api_name(level),
        action_type=not WITHOUT_ACTION_TYPE & breakdowns,
    )
    try:
        next(iter(AdAccount(account, api=api).get_insights(params={**params, "limit": 1})), None)
    except FacebookRequestError as exc:
        found = COMBINATION.search(str(exc.api_error_message() or ""))
        if exc.api_error_code() != 100 or not found:
            raise
        return frozenset(_ours(n.strip()) for n in found.group(1).split(","))
    return None


def _ruled(chosen: Collection[str]) -> frozenset[str]:
    """What Facebook's rules kept here refuse beside the picks, for the picker to grey without
    an ask (owner, 2026-11-22): the columns per action type (ACTION_FIELDS) beside a breakdown
    Facebook gives only without one (WITHOUT_ACTION_TYPE), and those breakdowns beside such a
    column; every other metric beside a SKAN postback count (ALONE), and the counts beside any
    other metric. Picks on both sides of a rule are in it: they clash."""
    picked = set(chosen)
    found: set[str] = set()
    if picked & WITHOUT_ACTION_TYPE:
        found |= ACTION_FIELDS.keys()
    if picked & ACTION_FIELDS.keys():
        found |= WITHOUT_ACTION_TYPE
    for name in picked & METRICS:
        found |= METRICS - {name} if name in ALONE else ALONE
    return frozenset(found)


def _refusal(exc: Exception) -> ConnectorError:
    """Facebook's refusal of the fields, in the catalog's labels (`FieldsRefused`); any other
    error as `to_connector_error` classifies it."""
    error = to_connector_error(exc)
    if error.kind is not ErrorKind.BUG or not isinstance(exc, FacebookRequestError):
        return error
    message = str(exc.api_error_message() or "")
    found = COMBINATION.search(message)
    if found:
        names = [n.strip() for n in found.group(1).split(",") if n.strip() != "action_type"]
        ours = [_ours(n) for n in names]
        # A breakdown that needs its partner (Placement needs Platform) and has none among the
        # ticked ones: the fix is to add it, whatever else Facebook names.
        lacking = next((n for n in ours if n in NEEDS and NEEDS[n] not in ours), None)
        if lacking is not None:
            needed = NEEDS[lacking]
            label, other = CATALOG.label_of(lacking), CATALOG.label_of(needed)
            return FieldsRefused(
                str(error),
                user_message=f"Facebook gives {label} only together with {other}: tick {other} "
                "as well.",
            )
        labels = ", ".join(CATALOG.label_of(_ours(n)) for n in names)
        return FieldsRefused(
            str(error),
            user_message=f"Facebook can't combine these breakdowns: {labels}. Choose fewer "
            "breakdowns, or make a second pipeline for the others.",
        )
    alone = ALONE_REFUSED.search(message)
    if alone and exc.api_error_code() == 100:  # a SKAN postback count beside other fields
        label = CATALOG.label_of(_ours(alone.group(1)))
        return FieldsRefused(
            str(error),
            user_message=f"Facebook gives {label} only without other metrics: untick them, or "
            "make a second pipeline for it.",
        )
    if exc.api_error_code() == 100:  # an invalid parameter: Facebook says which
        return FieldsRefused(
            str(error),
            user_message=f"Facebook refused these fields: {message.removeprefix('(#100) ')}",
        )
    return error


def _sdk_block(text: str, opening: str) -> str:
    """The lines indented under `opening` (a line of the SDK's AdsInsights class)."""
    indent = opening[: len(opening) - len(opening.lstrip())] + "    "
    found = re.search(
        rf"^{re.escape(opening)}(?!\w)[^\n]*\n((?:\n|{indent}[^\n]*\n)*)", text, re.MULTILINE
    )
    if found is None:
        raise ValueError(f"no {opening.strip()!r} in {WATCH_PATH}: has its layout changed?")
    return found[1]


def _sdk_values(text: str, name: str) -> list[str]:
    """The values of the SDK's class `name` nested in AdsInsights (`class Breakdowns:`)."""
    values = re.findall(
        r"^        \w+ = '([^']+)'$", _sdk_block(text, f"    class {name}"), re.MULTILINE
    )
    if not values:
        raise ValueError(f"no values in class {name} of {WATCH_PATH}: has its layout changed?")
    return values


def _ours(api_name: str) -> str:
    """Our name for a field Facebook names."""
    return next((f.name for f in CATALOG.fields if f.api_name == api_name), api_name)


source = FacebookAdsSource()
# The whole API for AI clients (docs/mcp.md, section 11): the registry in surface.json.
_REGISTRY = load()
reads = (ListOperations(_REGISTRY.surface), ApiRead(_REGISTRY, time.sleep))
actions = (
    SetStatus(time.sleep),
    SetDailyBudget(time.sleep),
    SendConversionEvents(time.sleep),
    ApiCall(_REGISTRY, time.sleep),
)
