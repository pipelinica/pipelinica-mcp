"""TikTok Ads source: the daily report of the Marketing API (v1.3), one row per campaign, ad group
or ad (the pipeline's `level`, campaigns when it has none) per day: BASIC, or AUDIENCE when a
breakdown or attribute only that report lists is picked (`AUDIENCE_ONLY`: age, gender, country,
platform, interests and the like); breakdowns split each day's row. The wizard's `check()`
asks TikTok for one row of the run's report at the level: TikTok names the breakdowns it can't
combine.

Facts from the real API (2026-11-12): errors come as HTTP 200 with a non-zero `code`; a daily
report spans at most 30 days and a page at most 1000 rows; metric values are text; days without
spend have no rows; `stat_time_day` is `YYYY-MM-DD HH:MM:SS` in the advertiser's time zone.
"""

import datetime as dt
import json
import re
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Self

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
from pipelinica.connectors.kit.windows import split_window
from pipelinica.connectors.tiktok_ads import _watch
from pipelinica.connectors.tiktok_ads._errors import (
    RECONNECT,
    ParamsRefused,
    api_error,
    classify,
)

BASE_URL = "https://business-api.tiktok.com/open_api/v1.3"
CHUNK_DAYS = 30
PAGE_SIZE = 1000
CATALOG = catalog_of(__file__)
# Every row is one campaign, ad group or ad (the level) on one day; the audience breakdowns split
# it further. The ids in a row: the campaign's, then each lower level's, the last being the
# row's own (the catalog's `always` fields that list the level).
IDS = {
    level.id: [
        f.name
        for f in CATALOG.fields
        if f.always and f.name != "date" and (not f.levels or level.id in f.levels)
    ]
    for level in CATALOG.levels
}
LEVELS = tuple(IDS)
# Every dimension a pick can split rows by.
AUDIENCE = frozenset(f.name for f in CATALOG.fields if f.group == "dimensions")
# The breakdowns the picker asks TikTok about (`compatible`): the popular ones. The rest wait for
# `check()` (as Facebook's: one live call per breakdown is too many for 14 more).
POPULAR_BREAKDOWNS = frozenset(
    f.name for f in CATALOG.fields if f.group == "dimensions" and f.popular
)
# The names only TikTok's AUDIENCE report lists (its docs, 2026-11-21): the audience breakdowns and
# the attribute metrics beside them. A pick of any of them is an AUDIENCE report; every other
# name is in the BASIC report, whose breakdowns (an image, a post, a search term) are no audience.
AUDIENCE_ONLY = frozenset(
    {
        *("age", "gender", "country_code", "platform", "province_id", "dma_id", "ac", "language"),
        *("interest_category", "interest_category_tier2", "interest_category_tier3"),
        *("interest_category_tier4", "behavior_id", "placement", "device_brand_id"),
        *("contextual_tag", "hashtag", "audience_tags", "additional_interests"),
        "purchase_intention",
        *("device_brand_name", "behavior_name", "action_category", "action_scene"),
        *("user_action", "action_period", "delivery_type", "adgroup_display_name"),
        *("adgroup_schedule", "optimization_preference", "image_info", "ad_display_name"),
        "identity_type",
    }
)

# Probed 2026-11-21. Breakdowns TikTok refuses beside a day ("breakdown by time not supported"):
# rows of a week, a month, a year or the whole range take them (those ask no day).
NOT_DAILY = frozenset(
    {"interest_category", "interest_category_tier2", "interest_category_tier3"}
    | {"interest_category_tier4", "device_brand_id"}
)
# Fields TikTok gives only beside another, and the one they need (one of them is enough).
NEEDS: dict[str, tuple[str, ...]] = {
    **dict.fromkeys(
        ("action_category", "action_period", "action_scene", "behavior_name", "user_action"),
        ("behavior_id",),
    ),
    "device_brand_name": ("device_brand_id",),
    "component_name": ("page_id",),
    "single_image_impressions": ("image_id",),
    "minis_name": ("minis_id",),
    "skan_postback_sequence": ("skan_conversion",),
}
# What rows of a day can't have, which the picker greys without an ask (owner, 2026-11-22): the
# breakdowns TikTok refuses beside a day, and the fields that need only those.
NOT_DAILY_PICKS = NOT_DAILY | {name for name, need in NEEDS.items() if set(need) <= NOT_DAILY}
# Attributes of the audience report: refused beside the level's id and the day alone, taken
# beside any audience breakdown (Age, for the probe).
NEEDS_AUDIENCE = frozenset(
    {"ad_display_name", "adgroup_display_name", "adgroup_schedule", "delivery_type"}
    | {"identity_type", "image_info", "optimization_preference"}
)
DIMENSIONS = AUDIENCE | {name for ids in IDS.values() for name in ids}
METRICS = frozenset(f.name for f in CATALOG.fields if f.group == "metrics")
# TikTok's refusal of dimensions that don't combine: the dimensions asked as a list
# ("['campaign_id', 'stat_time_day', 'age', 'country_code'] is not supported"), or one name
# without brackets when a breakdown of the BASIC report (a post) meets an audience one (seen
# 2026-11-22: "post_id is not supported" beside Age).
COMBINATION = re.compile(r"Invalid value for dimensions: \[?([^\]]*?)\]? is not supported")
# TikTok's refusal of more dimensions than a report takes (seen 2026-11-19: "dimensions: Length
# must be between 1 and 4", with the id, the date and three breakdowns): the most it takes.
TOO_MANY = re.compile(r"dimensions: Length must be between \d+ and (\d+)")
# A probe's answer to the count refusal: every breakdown, as the report has no room for another.
FULL = AUDIENCE
# TikTok's compatibility answers (`compatible`), per (advertiser, level, ticked breakdowns,
# period), the latest kept: module state, as the source object is shared between threads and
# keeps none.
COMPATIBLE_KEPT = 1024
_COMPATIBLE: OrderedDict[tuple[str, str, frozenset[str], Period], tuple[float, frozenset[str]]] = (
    OrderedDict()
)
_COMPATIBLE_LOCK = threading.Lock()
# The hint's limits: seconds for each of TikTok's answers, and how long an answer and a failure
# are kept.
HINT_TIMEOUT = 2.5
ANSWER_KEPT = 3600.0
FAILURE_KEPT = 60.0


class SchemaFields(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)

    dimensions: list[str] = Field(default_factory=lambda: ["campaign_id"])
    # TikTok, not this model, says what a report needs (a performance metric): `check()` asks.
    metrics: list[str] = Field(default_factory=list)

    @field_validator("dimensions")
    @classmethod
    def _known_dimensions(cls, value: list[str]) -> list[str]:
        unknown = sorted(set(value) - DIMENSIONS)
        if unknown:
            raise ValueError(f"unknown TikTok dimensions: {unknown}")
        return value

    @field_validator("metrics")
    @classmethod
    def _known_metrics(cls, value: list[str]) -> list[str]:
        unknown = sorted(set(value) - METRICS)
        if unknown:
            raise ValueError(f"unknown TikTok metrics: {unknown}")
        return value


class TiktokAdsSourceConfig(ConnectorConfig):
    """`pipelines/{id}.source.tiktok_ads`. The wizard stores a preset's dimensions and metrics
    in `schema_fields` (and its name in `schema_name`)."""

    account_id: str = Field(
        pattern=r"^\d+$",
        json_schema_extra=setting("Advertiser", SettingKind.CHOICE, label_key="account_name"),
    )
    schema_fields: SchemaFields = Field(
        json_schema_extra=setting("Fields", SettingKind.FIELDS, label_key="schema_name"),
    )

    # The report level (the catalog's), stored by the wizard when it is not `campaign`, legacy's.
    level: str = LEVELS[0]

    @field_validator("level")
    @classmethod
    def _known_level(cls, value: str) -> str:
        if value not in LEVELS:
            raise ValueError(f"unknown level {value!r}")
        return value

    @model_validator(mode="after")
    def _ids_of_the_level(self) -> Self:
        foreign = sorted(set(self.schema_fields.dimensions) & ids_below(self.level))
        if foreign:
            raise ValueError(f"ids of a lower level than {self.level!r}: {foreign}")
        return self

    @property
    def dimensions(self) -> list[str]:
        """The level's ids (the campaign's, ...), then the audience breakdowns picked (a pick
        stores only those)."""
        return list(dict.fromkeys([*IDS[self.level], *self.schema_fields.dimensions]))


class TiktokAdsSource(Source[TiktokAdsSourceConfig]):
    config_model = TiktokAdsSourceConfig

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
        """The advertisers the connection can read. This call needs the app's id and secret as
        well as the token."""
        if key != "account_id":
            return super().options(key, chosen, ctx)
        app_id, secret = ctx.app_config.get("app_id"), ctx.app_config.get("secret")
        if not app_id or not secret:
            raise ConnectorError(ErrorKind.BUG, "the tiktok-app secret lacks app_id or secret")
        data = self._get(ctx, "/oauth2/advertiser/get/", {"app_id": app_id, "secret": secret})
        listed = [
            Option(
                id=str(a["advertiser_id"]),
                label=str(a.get("advertiser_name") or a["advertiser_id"]),
            )
            for a in data.get("list") or []
        ]
        return sorted(listed, key=lambda option: (option.label.casefold(), option.id))

    def fetch(
        self, config: TiktokAdsSourceConfig, window: Window | None, ctx: Ctx
    ) -> Iterator[pa.RecordBatch]:
        if window is None:
            raise ConnectorError(ErrorKind.BUG, "the TikTok source is incremental: no window")
        # A period is asked whole, without the day dimension: reach is TikTok's for the period.
        # The report without stat_time_day spans up to 365 days, so a period is never split.
        chunks = (
            split_window(window, CHUNK_DAYS) if window.period is Period.DAY else window.periods()
        )
        for chunk in chunks:

            def page(number: int | None, chunk: Window = chunk) -> tuple[list[Any], int | None]:
                current = number or 1
                params = {**_report(config, chunk), "page": current, "page_size": PAGE_SIZE}
                data = self._get(ctx, "/report/integrated/get/", params)
                total = int((data.get("page_info") or {}).get("total_page") or 0)
                return list(data.get("list") or []), current + 1 if current < total else None

            rows = list(paginate(page))
            if rows:
                first = None if chunk.period is Period.DAY else chunk.start
                yield to_batch(rows, config.dimensions, config.schema_fields.metrics, first)

    def check(self, key: str, chosen: Mapping[str, Any], ctx: Ctx) -> Mapping[str, Any]:
        """Asks TikTok whether it takes the breakdowns and metrics: one row of yesterday's
        report, as a run asks it. TikTok names the breakdowns it can't combine; no list of its
        rules is kept here (docs/field-selection.md)."""
        if key != "schema_fields":
            return super().check(key, chosen, ctx)
        config = self.parse_config(chosen)
        _check_rules(config, period_of(chosen))
        day = dt.datetime.now(dt.UTC).date() - dt.timedelta(days=1)
        # A period's report has no day dimension, as a run asks it.
        window = check_window(chosen, day)
        params = {**_report(config, window), "page": 1, "page_size": 1}
        try:
            self._get(ctx, "/report/integrated/get/", params)
        except ParamsRefused as exc:
            said = _refusal(exc.message, config, daily=window.period is Period.DAY)
            raise FieldsRefused(str(exc), user_message=said) from exc
        return {}

    def trial_base(self, key: str, level: str | None, name: str, ctx: Ctx) -> list[str] | None:
        """The probe tries a field TikTok gives only beside another (NEEDS, NEEDS_AUDIENCE) on
        the level's first preset with that other one beside it."""
        need = NEEDS.get(name) or (("age",) if name in NEEDS_AUDIENCE else None)
        if need is None:
            return None
        always = {f.name for f in CATALOG.fields if f.always}
        preset = next(p for p in CATALOG.presets if (p.level or CATALOG.default_level) == level)
        picks = [n for names in preset.fields.values() for n in names if n not in always]
        return [*picks, *(n for n in need if n not in picks)]

    def trial_settings(
        self, key: str, level: str | None, names: Sequence[str], ctx: Ctx
    ) -> Mapping[str, Any]:
        """A trial of a breakdown TikTok refuses beside a day asks the whole range of the last
        month, the shape the wizard allows it in."""
        if not (set(names) & (NOT_DAILY | {"device_brand_name"})):
            return {}
        today = dt.datetime.now(dt.UTC).date()
        start, end = today - dt.timedelta(days=30), today - dt.timedelta(days=2)
        return {"period": Period.RANGE.value, "start_date": str(start), "end_date": str(end)}

    def compatible(
        self,
        key: str,
        level: str | None,
        chosen: Sequence[str],
        answered: Mapping[str, Any],
        ctx: Ctx,
    ) -> frozenset[str]:
        """The breakdowns TikTok refuses beside the ticked ones at `level`, and the ticked ones
        that clash among themselves. TikTok has no list of what combines, so it is asked as
        `check()` asks: one row of the report the run asks (its period: a daily report has a
        day dimension, a longer one none), the ticked breakdowns plus the candidate, with Cost;
        one ask per unticked popular breakdown, in parallel, no retry. When the ticks fill the
        report (TikTok's count refusal), every other breakdown is greyed. Each answer is kept an
        hour per advertiser, level, ticks and period, a failure a minute (it greys nothing).
        Only breakdowns are greyed; `check()` keeps the last word. Rows of a day also grey what
        they can't have (NOT_DAILY_PICKS) without an ask, a ticked one among them (it clashes
        with the day); with one ticked, nothing is asked, as TikTok refuses every ask."""
        if key != "schema_fields":
            return super().compatible(key, level, chosen, answered, ctx)
        daily = period_of(answered) is Period.DAY
        ruled = NOT_DAILY_PICKS if daily and chosen else frozenset()
        account = str(answered.get("account_id") or "")
        ticked = frozenset(name for name in chosen if name in AUDIENCE)
        at = level if level in LEVELS else LEVELS[0]
        if not (account.isascii() and account.isdigit()) or not ticked or ticked & ruled:
            return ruled
        day = dt.datetime.now(dt.UTC).date() - dt.timedelta(days=1)
        window = check_window(answered, day)
        remembered = (account, at, ticked, window.period)
        now = self._clock()
        with _COMPATIBLE_LOCK:
            kept = _COMPATIBLE.get(remembered)
            if kept is not None and kept[0] > now:
                _COMPATIBLE.move_to_end(remembered)
                return kept[1] | ruled
        found, keep = self._refused(account, at, ticked, window, ctx)
        with _COMPATIBLE_LOCK:
            _COMPATIBLE[remembered] = (now + keep, found)
            _COMPATIBLE.move_to_end(remembered)
            while len(_COMPATIBLE) > COMPATIBLE_KEPT:
                _COMPATIBLE.popitem(last=False)
        return found | ruled

    def _refused(
        self, account: str, level: str, ticked: frozenset[str], window: Window, ctx: Ctx
    ) -> tuple[frozenset[str], float]:
        """The breakdowns TikTok refuses with the ticked ones, and how long to keep that."""
        candidates = sorted(POPULAR_BREAKDOWNS - ticked)
        asks = [ticked | {name} for name in candidates]
        # Several ticked breakdowns are asked alone too: if TikTok refuses them, adding more
        # can't help, so name them and grey nothing else.
        if len(ticked) > 1:
            asks.insert(0, ticked)
        with ThreadPoolExecutor(max_workers=len(asks)) as pool:
            answers = list(
                pool.map(lambda names: self._probe(account, level, names, window, ctx), asks)
            )
        keep = FAILURE_KEPT if any(answer is None for answer in answers) else ANSWER_KEPT
        if len(ticked) > 1:
            alone, *answers = answers
            if alone == FULL:  # more ticks than the report takes: they clash, nothing fits
                return AUDIENCE, keep
            if alone:
                named = alone & ticked
                # One name (a post's breakdown beside an audience one): it clashes with the
                # other ticks, so the picker names them all.
                return frozenset(named if len(named) > 1 else ticked), keep
        if FULL in answers:  # the ticks fill the report: no breakdown fits beside them
            return AUDIENCE - ticked, keep
        greyed = {name for name, refused in zip(candidates, answers, strict=True) if refused}
        return frozenset(greyed), keep

    def _probe(
        self, account: str, level: str, breakdowns: frozenset[str], window: Window, ctx: Ctx
    ) -> frozenset[str] | None:
        """One ask: the breakdowns TikTok names as refused (an empty set when it takes them;
        FULL when the report has no room for them), or None when there is no answer (a failure,
        or a refusal that isn't about breakdowns)."""
        token = ctx.credentials.get("access_token")
        if not token:
            return None
        config = TiktokAdsSourceConfig(
            account_id=account,
            level=level,
            schema_fields=SchemaFields(dimensions=sorted(breakdowns), metrics=["spend"]),
        )
        params = {**_report(config, window), "page": 1, "page_size": 1}
        try:
            response = requests.get(
                BASE_URL + "/report/integrated/get/",
                headers={"Access-Token": str(token)},
                params=params,
                timeout=HINT_TIMEOUT,
            )
            error = api_error(response)
        except requests.RequestException as exc:  # its text can hold the URL
            ctx.logger.warning("TikTok compatibility not read: %s", type(exc).__name__)
            return None
        if error is None:
            return frozenset()
        if isinstance(error, ParamsRefused) and TOO_MANY.search(error.message):
            return FULL
        named = _named(error.message) if isinstance(error, ParamsRefused) else None
        if named is None:
            ctx.logger.warning("TikTok compatibility not read: %s", error)
            return None
        return frozenset(named) & AUDIENCE or breakdowns

    def totals(
        self,
        config: TiktokAdsSourceConfig,
        names: Sequence[str],
        window: Window,
        ctx: Ctx,
        *,
        daily: bool,
    ) -> list[dict[str, str | float | None]]:
        """The advertiser's totals (`AUCTION_ADVERTISER`), as TikTok gives them: reach is the
        advertiser's, not a sum of campaigns'. Daily rows are read in requests of at most 30
        days, as TikTok allows; the whole window's in one, since a non-additive value can't be
        built from parts."""
        metrics = {name: CATALOG.api_name_of(name) for name in names}
        dimensions = ["advertiser_id", *(["stat_time_day"] if daily else [])]
        chunks = split_window(window, CHUNK_DAYS) if daily else [window]
        found = []
        for chunk in chunks:

            def page(number: int | None, chunk: Window = chunk) -> tuple[list[Any], int | None]:
                current = number or 1
                data = self._get(
                    ctx,
                    "/report/integrated/get/",
                    {
                        "advertiser_id": config.account_id,
                        "report_type": "BASIC",
                        "data_level": "AUCTION_ADVERTISER",
                        "dimensions": json.dumps(dimensions),
                        "metrics": json.dumps(list(dict.fromkeys(metrics.values()))),
                        "start_date": chunk.start.isoformat(),
                        "end_date": chunk.end.isoformat(),
                        "page": current,
                        "page_size": PAGE_SIZE,
                    },
                )
                total = int((data.get("page_info") or {}).get("total_page") or 0)
                return list(data.get("list") or []), current + 1 if current < total else None

            found += [
                {name: (row.get("metrics") or {}).get(api) for name, api in metrics.items()}
                for row in paginate(page)
            ]
        return found

    def api_watch(self, ctx: signals.WatchCtx) -> signals.ApiWatch:
        """Every metric and dimension name of TikTok's four report pages (basic and audience
        reports), as its developer portal serves them: the name, the type word, TikTok's flag."""
        names: list[signals.ApiName] = []
        for (_slug, kind), url in zip(_watch.PAGES, _watch.SOURCES, strict=True):
            listed = _watch.names_of(_watch.page_markdown(signals.fetch(ctx.http, url), url), kind)
            if not listed:
                raise ValueError(f"no names in {url}: has the page's layout changed?")
            names += listed
        return signals.ApiWatch(source=" ".join(_watch.SOURCES), names=tuple(names))

    def _get(self, ctx: Ctx, path: str, params: Mapping[str, Any]) -> dict[str, Any]:
        token = ctx.credentials.get("access_token")
        if not token:
            raise ConnectorError(
                ErrorKind.USER_ACTION, "missing access_token", user_message=RECONNECT
            )

        def once() -> dict[str, Any]:
            try:
                response = requests.get(
                    BASE_URL + path,
                    headers={"Access-Token": str(token)},
                    params=dict(params),
                    timeout=http.REQUEST_TIMEOUT,
                )
            except requests.RequestException as exc:
                raise http.network_error("TikTok", exc) from exc
            error = api_error(response)
            if error is not None:
                raise error
            body: dict[str, Any] = response.json()
            data: dict[str, Any] = body.get("data") or {}
            return data

        return http.retried(once, ctx, sleep=self._sleep)


def ids_below(level: str) -> set[str]:
    """The ids no row of `level` has: those of the levels under it."""
    return {name for ids in IDS.values() for name in ids} - set(IDS[level])


def _check_rules(config: "TiktokAdsSourceConfig", period: Period) -> None:
    """What TikTok refuses that the customer can fix on this step, said before asking it: a field
    without the one it needs beside it, a breakdown TikTok gives only without a daily split."""
    picked = {*config.dimensions, *config.schema_fields.metrics}
    for name, need in NEEDS.items():
        if name in picked and not picked & set(need):
            raise FieldsRefused(
                f"{name} without {need}",
                user_message=f"TikTok gives {CATALOG.label_of(name)} only beside "
                f"{CATALOG.label_of(need[0])}: tick it as well.",
            )
    audience = sorted(n for n in picked if n in NEEDS_AUDIENCE)
    if audience and not set(config.dimensions) & AUDIENCE_ONLY:
        labels = ", ".join(CATALOG.label_of(n) for n in audience)
        raise FieldsRefused(
            f"{audience} without an audience breakdown",
            user_message=f"TikTok gives {labels} only beside an audience breakdown, such as "
            "Age: tick one as well.",
        )
    daily = sorted(n for n in picked if n in NOT_DAILY)
    if daily and period is Period.DAY:
        labels = ", ".join(CATALOG.label_of(n) for n in daily)
        raise FieldsRefused(
            f"{daily} per day",
            user_message=f"TikTok gives {labels} only without a daily split: go back and "
            "choose a week, a month, a year or the whole range.",
        )


def _report(config: TiktokAdsSourceConfig, window: Window) -> dict[str, Any]:
    """The run's report at the level: AUDIENCE when a name only it lists is picked
    (`AUDIENCE_ONLY`), BASIC otherwise.
    TikTok takes the level's own id as the dimension; the parent ids come as attribute metrics."""
    audience = any(
        name in AUDIENCE_ONLY for name in [*config.dimensions, *config.schema_fields.metrics]
    )
    *parents, own = IDS[config.level]
    split = [name for name in config.dimensions if name not in IDS[config.level]]
    metrics = [*parents, *(n for n in config.schema_fields.metrics if n not in parents)]
    dimensions = [CATALOG.api_name_of(n) for n in [own, *split]]
    return {
        "advertiser_id": config.account_id,
        "report_type": "AUDIENCE" if audience else "BASIC",
        "data_level": CATALOG.level_api_name(config.level),
        "dimensions": json.dumps(
            dimensions if window.period is not Period.DAY else [*dimensions, "stat_time_day"]
        ),
        "metrics": json.dumps([CATALOG.api_name_of(n) for n in metrics]),
        "start_date": window.start.isoformat(),
        "end_date": window.end.isoformat(),
    }


# TikTok's words for a report without performance metrics (seen 2026-11-13), and ours.
NO_METRICS = (
    "Pick at least one metric such as Impressions, Clicks or Cost: names and the currency alone "
    "make no report."
)
NO_METRICS_SAID = ("Shorter than minimum length", "Attribute Metrics")
# TikTok's word for metrics and breakdowns that don't go together (seen 2026-11-22).
NO_RELATION = "have no relation"


def _named(message: str) -> list[str] | None:
    """The dimensions TikTok's refusal of a combination names, in its order; None when it is
    another refusal."""
    found = COMBINATION.search(message)
    if found is None:
        return None
    return [n.strip().strip("'\"") for n in found.group(1).split(",")]


def _labels(names: Sequence[str]) -> str:
    return ", ".join(CATALOG.label_of(n) for n in names)


def _refusal(message: str, config: TiktokAdsSourceConfig, *, daily: bool) -> str:
    """TikTok's refusal of the fields, in the catalog's labels. `daily`: the report has a day
    dimension (rows of a day)."""
    ticked = [n for n in config.schema_fields.dimensions if n in AUDIENCE]
    # Names and the currency are attribute metrics: they alone make no report.
    performance = any(
        CATALOG.type_of(n) is not FieldType.STRING for n in config.schema_fields.metrics
    )
    if any(said in message for said in NO_METRICS_SAID) or (
        NO_RELATION in message and not performance
    ):
        return f"TikTok refused these fields. {NO_METRICS}"
    if NO_RELATION in message and len(ticked) > 1:
        return (
            f"TikTok can't combine these breakdowns: {_labels(ticked)}. Choose fewer "
            "breakdowns, or make a second pipeline for the others."
        )
    if NO_RELATION in message and ticked:
        return (
            f"TikTok can't give {_labels(ticked)} with the picked metrics: untick it, or make a "
            "second pipeline for it."
        )
    room = TOO_MANY.search(message)
    if room:
        # TikTok's most, less the row's own id and, in a daily report, the day.
        most = int(room[1]) - 1 - daily
        unit = "breakdown" if most == 1 else "breakdowns"
        rows = f" with daily rows ({most + 1} with weekly or longer rows)" if daily else ""
        return (
            f"TikTok takes at most {most} {unit}{rows}. You picked {len(ticked)}: "
            f"{_labels(ticked)}. Choose fewer breakdowns, or make a second pipeline for the others."
        )
    named = _named(message)
    if named is not None:
        picked = [n for n in named if n in AUDIENCE]
        others = [n for n in ticked if n not in picked]
        if len(picked) > 1:
            return (
                f"TikTok can't combine these breakdowns: {_labels(picked)}. Choose fewer "
                "breakdowns, or make a second pipeline for the others."
            )
        if picked and others:
            return (
                f"TikTok can't combine {_labels(picked)} with {_labels(others)}. Choose fewer "
                "breakdowns, or make a second pipeline for the others."
            )
    shown = re.sub(
        r"'([a-z_]+)'",
        lambda quoted: f'"{CATALOG.label_of(quoted[1])}"' if CATALOG.get(quoted[1]) else quoted[0],
        message,
    )
    return f"TikTok refused these fields: {shown.strip()}"


def to_batch(
    rows: list[Mapping[str, Any]],
    dimensions: list[str],
    metrics: list[str],
    period_start: dt.date | None = None,
) -> pa.RecordBatch:
    """Report rows as a batch: date, then the dimensions, then the metrics, as requested. A
    period's report has no day: every row is dated by `period_start`."""
    columns: dict[str, list[Any]] = {
        "date": [
            period_start or dt.date.fromisoformat(str(r["dimensions"]["stat_time_day"])[:10])
            for r in rows
        ]
    }
    for name in dimensions:
        api = CATALOG.api_name_of(name)
        # The level's own id and the breakdowns are dimensions; the parent ids are metrics.
        columns[name] = [_text(r["dimensions"].get(api, r["metrics"].get(api))) for r in rows]
    for name in metrics:
        columns[name] = [_value(r["metrics"].get(CATALOG.api_name_of(name)), name) for r in rows]
    return pa.RecordBatch.from_pydict(columns, schema=CATALOG.arrow_schema(list(columns)))


def _text(raw: Any) -> str | None:
    return None if raw is None else str(raw)


def _value(raw: Any, name: str) -> Any:
    """TikTok sends every metric as text, and "-" where it has none; numbers missing are 0, as
    legacy's casts made them, but a missing one that doesn't add up (reach, frequency) is unknown
    and stays empty. A flag (`is_aco`) is text or a boolean."""
    kind = CATALOG.type_of(name)
    if kind is FieldType.BOOLEAN:
        flag = str(raw).strip().lower()
        return True if flag in ("true", "1") else False if flag in ("false", "0") else None
    if kind in (FieldType.INTEGER, FieldType.NUMBER):
        missing = raw is None or str(raw).strip() in ("", "-")
        field = CATALOG.get(name)
        if missing and field is not None and not field.additive:
            return None
        if kind is FieldType.INTEGER:
            return 0 if missing else int(float(str(raw)))
        return 0.0 if missing else float(str(raw))
    return _text(raw)


source = TiktokAdsSource()
