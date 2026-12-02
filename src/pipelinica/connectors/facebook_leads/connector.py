"""Facebook Lead Ads source: the leads people sent through the Instant Forms of an ad account's ads,
one row per lead, from the Graph API: `GET /act_<id>/ads`, then `GET /<ad_id>/leads` for every ad
(Meta has no account-level leads edge).

Behaviour kept from legacy `pipeline_vm/facebook_leads.py`:
- the setting is the ad account; the stored token is exchanged for a fresh long-lived one on
  every run and stored back, as for Facebook Ads
- the form's answers (`field_data`) become one column per question, named by the question's key;
  several answers to one question are joined by ", "
- `date` is the day of `created_time`, in UTC as Graph sends it

Facts from the real API (probed 2026-11-15, Graph v27.0; docs/connectors.md):
- `time_created` filtering takes only the strict GREATER_THAN and LESS_THAN
- unknown field names are accepted without an error, so the catalog is the only check (the
  wizard asks Meta nothing about the fields)
- an ad whose Page withholds its leads from this Facebook user answers "(#100) Requires
  pages_manage_ads or leads_retrieval permission to manage the object", even with
  `leads_retrieval` granted: 272 of one account's 276 ads did
- `/act_<id>/ads` leaves archived ads out unless asked for, and refuses DELETED in
  `effective_status`
- leads older than about 90 days no longer come back

Fixed:
- legacy reloaded every lead from the start date on every run and replaced; every run still
  reloads all Meta serves (90 days), but merged by day (see manifest.yaml), so leads Meta stops
  serving stay in the destination
- an account with too many ads to read within a run stops before the run's deadline, with a
  message, instead of running past it and being retried from the start
- legacy left archived ads out, so their leads vanished from the next reload
- legacy retried every error 5 times with flat 10 s waits, then failed the run, also for one ad
  whose leads the user may not read; such an ad is now skipped, and the run fails only when every
  ad refuses (a Facebook user sees the same leads in Meta's own tools)
- a form question named like a lead field (`id`, `platform`) overwrote it; it is now
  `<key>_answer`. An empty answer is empty, not "[]".
- legacy's filter left out a lead sent at exactly midnight and depended on the server's zone
"""

import copy
import datetime as dt
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import Any

import pyarrow as pa
from facebook_business.adobjects.ad import Ad
from facebook_business.adobjects.adaccount import AdAccount
from facebook_business.api import FacebookAdsApi
from pydantic import BaseModel, ConfigDict, Field, field_validator

from pipelinica.connectors._meta import (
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
    FieldType,
    Option,
    SettingKind,
    Source,
    Window,
    setting,
)
from pipelinica.connectors.kit import http
from pipelinica.connectors.kit.catalog import catalog_of

CATALOG = catalog_of(__file__)
ANSWERS = "field_data"
CREATED = "created_time"
# The lead fields a pipeline can pick, and the column names a form answer must not take.
LEAD_FIELDS = frozenset(f.name for f in CATALOG.fields if not f.always)
TAKEN = frozenset(f.name for f in CATALOG.fields)
# Legacy's preset asked for `form_name`, which is no Lead field: Meta never returned it. A
# pipeline that stored it keeps working without it.
NEVER_RETURNED = frozenset({"form_name"})
# Every status `effective_status` takes except DELETED, which v27 refuses; without the list,
# archived ads are left out.
AD_STATUSES = [
    "ACTIVE", "PAUSED", "PENDING_REVIEW", "DISAPPROVED", "PREAPPROVED", "PENDING_BILLING_INFO",
    "CAMPAIGN_PAUSED", "ARCHIVED", "ADSET_PAUSED", "IN_PROCESS", "WITH_ISSUES",
]  # fmt: skip
PAGE_SIZE = 500
# Meta's answer for an ad whose Page withholds its leads from this user.
WITHHELD = "Requires pages_manage_ads or leads_retrieval permission"
ALL_WITHHELD = (
    "Meta withholds the leads of every ad in this account from this connection: the connected "
    "Facebook user needs leads access to the ads' Pages (a Page role, or Leads Access Manager in "
    "Meta Business Suite)."
)
# One request per ad (about 0.4 s, probed): about 4,500 ads fit in the engine's 30-minute run.
# A run stops this long before its deadline, so it ends with this message and is not retried;
# at most a quarter of the time it was given, so a short deadline (an AI client's report: 60 s,
# docs/mcp.md) still reads its ads (with 60 s against 60 s it stopped at the first one).
STOP_BEFORE_DEADLINE = 60.0
TOO_MANY_ADS = (
    "This ad account has too many ads to read all their leads within one refresh: contact our "
    "support."
)


class SchemaFields(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)

    fields: list[str]

    @field_validator("fields")
    @classmethod
    def _known_fields(cls, value: list[str]) -> list[str]:
        kept = [name for name in value if name not in NEVER_RETURNED]
        unknown = sorted(set(kept) - LEAD_FIELDS - {ANSWERS})
        if unknown:
            raise ValueError(f"unknown lead fields: {unknown}")
        return kept


class FacebookLeadsSourceConfig(ConnectorConfig):
    """`pipelines/{id}.source.facebook_leads`, as legacy's wizard stored it: the ad account, and
    a preset's fields in `schema_fields` (its name in `schema_name`)."""

    account_id: str = Field(
        pattern=r"^act_\d+$",
        json_schema_extra=setting("Ad account", SettingKind.CHOICE, label_key="account_name"),
    )
    schema_fields: SchemaFields = Field(
        json_schema_extra=setting("Fields", SettingKind.FIELDS, label_key="schema_name"),
    )

    @property
    def fields(self) -> list[str]:
        return list(self.schema_fields.fields)


class FacebookLeadsSource(Source[FacebookLeadsSourceConfig]):
    config_model = FacebookLeadsSourceConfig

    def __init__(self, sleep: Callable[[float], None] = time.sleep) -> None:
        self._sleep = sleep

    def classify(self, exc: Exception) -> ErrorKind:
        return classify(exc)

    def options(self, key: str, chosen: Mapping[str, Any], ctx: Ctx) -> list[Option]:
        """The ad accounts the connected Facebook user can read (`_meta.ad_accounts`)."""
        if key != "account_id":
            return super().options(key, chosen, ctx)
        return ad_accounts(ctx, self._sleep)

    def fetch(
        self, config: FacebookLeadsSourceConfig, window: Window | None, ctx: Ctx
    ) -> Iterator[pa.RecordBatch]:
        if window is None:
            raise ConnectorError(ErrorKind.BUG, "facebook_leads is incremental and needs a window")
        api = connect(exchange_token(ctx, self._sleep), ctx)
        yield from self.leads(api, config, window, ctx)

    def leads(
        self, api: FacebookAdsApi, config: FacebookLeadsSourceConfig, window: Window, ctx: Ctx
    ) -> Iterator[pa.RecordBatch]:
        """The leads every ad of the account got in the window: one batch per ad that has any,
        with all its pages read first, so a retried page never yields a lead twice."""
        account = AdAccount(config.account_id, api=api)
        ads = self._call(
            lambda: [
                str(ad["id"])
                for ad in account.get_ads(
                    fields=["id"], params={"effective_status": AD_STATUSES, "limit": PAGE_SIZE}
                )
            ],
            ctx,
        )
        fields = [CATALOG.api_name_of(n) for n in dict.fromkeys([CREATED, *config.fields])]
        params = _lead_params(window)
        withheld = 0
        margin = min(STOP_BEFORE_DEADLINE, ctx.remaining_seconds() / 4)
        for done, ad_id in enumerate(ads):
            if ctx.remaining_seconds() < margin:
                # Retrying would repeat the same requests: a defect for us to look at.
                raise ConnectorError(
                    ErrorKind.BUG,
                    f"the run deadline is near after {done} of {len(ads)} ads",
                    user_message=TOO_MANY_ADS,
                )

            def ad_leads(ad_id: str = ad_id) -> list[dict[str, Any]]:
                # The SDK's cursor writes its paging position into the params it is given.
                leads = Ad(ad_id, api=api).get_leads(
                    fields=list(fields), params=copy.deepcopy(params)
                )
                return [dict(lead) for lead in leads]

            try:
                found = self._call(ad_leads, ctx)
            except ConnectorError as error:
                if WITHHELD not in str(error):
                    raise
                withheld += 1
                continue
            rows = [row for row in found if window.start <= _created(row).date() <= window.end]
            if rows:
                yield to_batch(rows, config.fields)
        if withheld:
            ctx.logger.warning(
                "%d of %d ads withheld their leads: %s", withheld, len(ads), WITHHELD
            )
        if ads and withheld == len(ads):
            raise ConnectorError(
                ErrorKind.USER_ACTION,
                f"all {withheld} ads: {WITHHELD}",
                user_message=ALL_WITHHELD,
            )

    def _call[T](self, fn: Callable[[], T], ctx: Ctx) -> T:
        try:
            return http.retried(fn, ctx, classify=classify, sleep=self._sleep)
        except Exception as exc:
            raise to_connector_error(exc) from exc


def _lead_params(window: Window) -> dict[str, Any]:
    """Leads sent in the window's UTC days. Graph filters `time_created` (unix seconds) with
    strict operators only: after the second before the first day, before the day after the
    last."""
    start = dt.datetime.combine(window.start, dt.time(), dt.UTC)
    end = dt.datetime.combine(window.end + dt.timedelta(days=1), dt.time(), dt.UTC)
    return {
        "filtering": [
            {
                "field": "time_created",
                "operator": "GREATER_THAN",
                "value": int(start.timestamp()) - 1,
            },
            {"field": "time_created", "operator": "LESS_THAN", "value": int(end.timestamp())},
        ],
        "limit": PAGE_SIZE,
    }


def to_batch(rows: Sequence[Mapping[str, Any]], fields: Sequence[str]) -> pa.RecordBatch:
    """Leads as a batch: the picked lead fields in the order picked, `date`, then one column per
    form question in the order the questions first appear."""
    columns: dict[str, list[Any]] = {}
    for name in fields:
        if name != ANSWERS:
            key = CATALOG.api_name_of(name)
            columns[name] = [_value(row.get(key), name) for row in rows]
    columns["date"] = [_created(row).date() for row in rows]
    if ANSWERS in fields:
        answers = [_answers(row.get(CATALOG.api_name_of(ANSWERS))) for row in rows]
        for question in dict.fromkeys(q for found in answers for q in found):
            column = question
            while column in TAKEN or column in columns:
                column += "_answer"
            columns[column] = [found.get(question) for found in answers]
    return pa.RecordBatch.from_pydict(columns, schema=CATALOG.arrow_schema(list(columns)))


def _answers(raw: Any) -> dict[str, str | None]:
    """`field_data` ({name, values} per question) as question -> answer text; several values
    joined by ", ", none as empty."""
    found: dict[str, list[str]] = {}
    for item in raw or []:
        values = item.get("values")
        values = [values] if isinstance(values, str) else values or []
        found.setdefault(str(item.get("name") or "answer"), []).extend(str(v) for v in values)
    return {question: ", ".join(values) or None for question, values in found.items()}


def _created(row: Mapping[str, Any]) -> dt.datetime:
    """`created_time` as Graph sends it (`2026-11-10T12:34:56+0000`), in UTC."""
    raw = row.get(CREATED)
    try:
        return dt.datetime.strptime(str(raw), "%Y-%m-%dT%H:%M:%S%z").astimezone(dt.UTC)
    except ValueError:
        raise ConnectorError(ErrorKind.BUG, f"a lead's created_time is {raw!r}") from None


def _value(raw: Any, name: str) -> Any:
    kind = CATALOG.type_of(name)
    if raw is None:
        return None
    if kind is FieldType.DATETIME:
        return _created({CREATED: raw})
    if kind is FieldType.BOOLEAN:
        if isinstance(raw, bool):
            return raw
        text = str(raw).strip().lower()
        if text in ("true", "1", "false", "0"):
            return text in ("true", "1")
        raise ConnectorError(ErrorKind.BUG, f"{name}: expected true or false, got {raw!r}")
    return str(raw)


source = FacebookLeadsSource()
