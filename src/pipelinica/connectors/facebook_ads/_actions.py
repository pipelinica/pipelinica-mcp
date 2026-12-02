"""The changes AI clients may make in Facebook Ads (docs/mcp.md, section 11; owner, 2026-11-27):
pause or enable a campaign, an ad set or an ad; set a campaign's or an ad set's daily budget;
send conversion events to a pixel of the ad account (owner, 2026-11-28: conversion uploads on every
platform, always confirmed; `SendConversionEvents`, which Meta can't validate first). The first two
read the current state from the Graph API and plans one POST per object, which the preview
sends with `execution_options=["validate_only"]` (checked, not made) and the apply sends once,
never retried.

Facts (Marketing API reference v27.0 and a read-only probe of staging's connection, 2026-11-27):
`status` takes ACTIVE or PAUSED (DELETED and ARCHIVED are never offered: they can't be undone
here); `daily_budget` is an integer in the account currency's minor unit (its offset: 100 for
most currencies, 1 for JPY and others, https://developers.facebook.com/docs/marketing-api/
currencies), on the campaign (an Advantage campaign budget) or on its ad sets, never both; an
ad set on a lifetime budget reads `daily_budget` "0"; the account's activity log (`/act_X/
activities?oid=...`) keeps each budget change with its old and new amount, in minor units."""

import json
import re
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Literal

from facebook_business.api import FacebookAdsApi
from facebook_business.exceptions import FacebookRequestError
from pydantic import Field

from pipelinica.connectors._meta import (
    NO_ACCESS,
    PERMISSION_CODES,
    connect,
    stored_token,
    to_connector_error,
)
from pipelinica.connectors.base import ConnectorError, Ctx, ErrorKind
from pipelinica.connectors.kit import http
from pipelinica.connectors.kit.actions import (
    Action,
    Change,
    Line,
    OutcomeUnknown,
    Params,
    Planned,
    risky,
)

# A new daily budget is at most this many times the budget of RAISE_WINDOW ago (owner,
# 2026-11-26, as in Google Ads): a slip of the AI client's can't spend ten times the budget, and
# raises one after another (by AI clients, people or other tools) can't add up past it.
MAX_RAISE = 2
RAISE_WINDOW = timedelta(hours=24)
# A change Meta lists in the activity log after this long (not measured): an object updated more
# recently than this with no budget change in the log has one that is not listed yet.
LOG_LAG = timedelta(hours=1)
# The field only one kind of object has (a campaign's objective, an ad set's optimization goal, an
# ad's ad set): Graph answers "nonexisting field" for any other, so `level` is checked against
# the object's real type (the preview must not call an ad set a campaign).
_TYPE_FIELD = {"campaign": "objective", "ad_set": "optimization_goal", "ad": "adset_id"}
# Pages of the account's activity log read for one object's last day (a day of one object's
# changes is a few events; the cap keeps a runaway log from holding the change).
MAX_PAGES = 10
BUDGET_EVENTS = frozenset({"update_ad_set_budget", "update_campaign_budget"})
# `act_` and ASCII digits without a leading zero, ids the same: one spelling per account and
# object, so the grant's check and the request name the same one (never `\d`: any script's
# digits).
_ACCOUNT = re.compile(r"^act_[1-9][0-9]{0,19}$")
_ID = r"^[1-9][0-9]{0,24}$"
_STATUS_WORDS = {
    "ACTIVE": "Active",
    "PAUSED": "Paused",
    "DELETED": "Deleted",
    "ARCHIVED": "Archived",
}
_LEVEL_WORDS = {"campaign": "campaign", "ad_set": "ad set", "ad": "ad"}
# Currencies whose minor unit is the whole unit (offset 1); every other currency Meta lists has
# offset 100 (the currency table, read 2026-11-27). A currency in neither list is refused.
OFFSET_ONE = frozenset(
    {"CLP", "COP", "CRC", "HUF", "ISK", "IDR", "JPY", "KRW", "PYG", "TWD", "VND"}
)
OFFSET_HUNDRED = frozenset(
    {
        "DZD",
        "ARS",
        "AUD",
        "BHD",
        "BDT",
        "BOB",
        "BGN",
        "BRL",
        "GBP",
        "CAD",
        "CNY",
        "HRK",
        "CZK",
        "DKK",
        "EGP",
        "EUR",
        "GTQ",
        "HNL",
        "HKD",
        "INR",
        "ILS",
        "JOD",
        "KES",
        "LVL",
        "LTL",
        "MOP",
        "MYR",
        "MXN",
        "NZD",
        "NIO",
        "NGN",
        "NOK",
        "PKR",
        "PEN",
        "PHP",
        "PLN",
        "QAR",
        "RON",
        "RUB",
        "SAR",
        "RSD",
        "SGD",
        "SKK",
        "ZAR",
        "SEK",
        "CHF",
        "THB",
        "TRY",
        "AED",
        "UAH",
        "USD",
        "UYU",
        "VEF",
        "VES",
    }
)
_STATUS_FIELDS = {
    "campaign": "name,status,effective_status",
    "ad_set": "name,status,effective_status,campaign{name,status}",
    "ad": "name,status,effective_status,adset{name,status},campaign{name,status}",
}
_UNKNOWN = (
    "Facebook did not answer, so the change may or may not be made. Check the current state "
    "(run_report) before asking again."
)
CHANGE_DENIED = (
    "Facebook did not allow the change. The connected Facebook user needs the Advertiser or "
    "Admin role on this ad account (Business Settings), and must have agreed to Editing when "
    "connecting."
)


def change_error(exc: Exception) -> ConnectorError:
    """A refused change: a login, quota or passing failure as any call's; a permission refusal
    in words about changes; else Facebook's own reason."""
    if isinstance(exc, FacebookRequestError):
        code = exc.api_error_code()
        if code in PERMISSION_CODES:
            return ConnectorError(
                ErrorKind.USER_ACTION,
                f"Graph error {code} (HTTP {exc.http_status()}): {exc.api_error_message()}",
                user_message=CHANGE_DENIED,
            )
    error = to_connector_error(exc)
    if error.kind is ErrorKind.BUG and isinstance(exc, FacebookRequestError):
        body = exc.body() if callable(getattr(exc, "body", None)) else {}
        reason = ""
        if isinstance(body, Mapping) and isinstance(body.get("error"), Mapping):
            said = body["error"]
            reason = str(said.get("error_user_msg") or said.get("message") or "")
        reason = " ".join((reason or str(exc.api_error_message() or "")).split())
        if reason:
            return ConnectorError(
                ErrorKind.USER_ACTION,
                str(error),
                user_message="Facebook refused the change: " + reason,
            )
    return error


def read_error(exc: Exception) -> ConnectorError:
    """A refused read: as any call's, but Facebook's own reason for a refused request (a value
    it does not accept, a field it does not know) goes to the AI client, so it can correct the
    call (live on staging 2026-11-27: a wrong ad_format came back as a bare failure)."""
    error = to_connector_error(exc)
    if error.kind is ErrorKind.BUG and isinstance(exc, FacebookRequestError):
        reason = " ".join(str(exc.api_error_message() or "").split())
        if reason:
            return ConnectorError(
                ErrorKind.USER_ACTION,
                str(error),
                user_message="Facebook refused the read: " + reason[:600],
            )
    return error


class _Graph:
    """Reads through the connection's token (the Graph API object of one call), and the checks
    every change and read of an object shares: the object is in the granted ad account, a daily
    budget raise is within its cap. The typed actions, api_read and api_call build on it."""

    def __init__(self, sleep: Callable[[float], None]) -> None:
        self._sleep = sleep

    def _get(self, path: tuple[str, ...], params: Mapping[str, Any], ctx: Ctx) -> dict[str, Any]:
        """One read, retried as every read is; a Graph refusal as a ConnectorError."""
        api: FacebookAdsApi = connect(stored_token(ctx), ctx)

        def read() -> dict[str, Any]:
            answer = api.call("GET", path, params=dict(params)).json()
            return answer if isinstance(answer, dict) else {}

        try:
            return http.retried(
                read, ctx, classify=lambda exc: to_connector_error(exc).kind, sleep=self._sleep
            )
        except Exception as exc:
            raise self._wrap(exc) from exc

    _wrap = staticmethod(to_connector_error)  # how a refused read is told (ApiRead's own)

    def _object(
        self, settings: Mapping[str, str], level: str, object_id: str, fields: str, ctx: Ctx
    ) -> dict[str, Any]:
        """A campaign, ad set or ad of the account: one that is not found, or that belongs to
        another ad account the connection reaches, is refused the same way."""
        words = f"There is no {_LEVEL_WORDS[level]} {object_id} in this ad account."
        return self._in_account(settings, object_id, f"{_TYPE_FIELD[level]},{fields}", words, ctx)

    def _in_account(
        self, settings: Mapping[str, str], object_id: str, fields: str, words: str, ctx: Ctx
    ) -> dict[str, Any]:
        """The object `object_id` read with `account_id` and `fields`, refused with `words`
        unless it is in the granted ad account: one not found, of another type (a field it
        doesn't have) or of another ad account the connection reaches is refused the same way.
        Every call that names an object id reads it here first (the typed actions and api_call)."""
        account = _target(settings)
        asked = ",".join(dict.fromkeys(["account_id", *(f for f in fields.split(",") if f)]))
        try:
            found = self._get((object_id,), {"fields": asked}, ctx)
        except ConnectorError as exc:
            if exc.user_message == NO_ACCESS or "nonexisting field" in str(exc):
                raise _refused(words) from exc
            raise
        if str(found.get("account_id") or "") != account.removeprefix("act_"):
            raise _refused(words)
        return found

    def _capped_raise(
        self,
        settings: Mapping[str, str],
        object_id: str,
        named: str,
        before: int,
        after: int,
        updated: Any,
        currency: str,
        ctx: Ctx,
    ) -> int:
        """The daily budget of RAISE_WINDOW ago, after refusing a raise from `before` to `after`
        (minor units) past MAX_RAISE times it (set_daily_budget and api_call share it)."""
        start = self._budget_a_day_ago(settings, object_id, before, updated, ctx)
        if after > start * MAX_RAISE:
            raise _refused(
                f"A change here at most doubles the daily budget of 24 hours ago: at most "
                f"{_money(start * MAX_RAISE, currency)} for the {named}: it was "
                f"{_money(start, currency)} 24 hours ago and is {_money(before, currency)} "
                "now. Ask again tomorrow, or make a bigger raise in Ads Manager."
            )
        return start

    def _budget_a_day_ago(
        self,
        settings: Mapping[str, str],
        object_id: str,
        now_minor: int,
        updated: Any,
        ctx: Ctx,
    ) -> int:
        """The budget's amount RAISE_WINDOW ago, from the account's activity log (every change,
        made anywhere: Ads Manager, other tools, AI clients): the old amount of its first change
        since, else the current one. A log that doesn't end at the current budget (a change
        not listed yet), that can't be read, or that is empty for an object updated within
        LOG_LAG (a change not listed yet) is refused: the raise can't be judged."""
        now = _now()
        params: dict[str, Any] = {
            "fields": "event_time,event_type,extra_data",
            "oid": object_id,
            "since": int((now - RAISE_WINDOW).timestamp()),
            "until": int((now + timedelta(days=1)).timestamp()),
            "limit": 100,
        }
        events: list[tuple[str, int, int]] = []
        for _ in range(MAX_PAGES):
            page = self._get((_target(settings), "activities"), params, ctx)
            for row in page.get("data") or []:
                if isinstance(row, Mapping) and row.get("event_type") in BUDGET_EVENTS:
                    events.append(_amounts(row))
            cursor = ((page.get("paging") or {}).get("cursors") or {}).get("after")
            if not (page.get("paging") or {}).get("next") or not cursor:
                break
            params = {**params, "after": cursor}
        else:
            raise _unreadable()
        if not events:
            if _updated_within(updated, now, LOG_LAG):
                raise _unreadable()
            return now_minor
        events.sort()
        if events[-1][2] != now_minor:
            raise _unreadable()
        return events[0][1]


class _FacebookAction[P: Params](_Graph, Action[P]):
    """A typed change: one POST per object, checked with `validate_only`, sent once."""

    def check(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> None:
        self._send(planned, ctx, validate=True)

    def apply(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> Change:
        self._send(planned, ctx, validate=False)
        return planned.change

    def _send(self, planned: Planned, ctx: Ctx, *, validate: bool) -> None:
        api = connect(stored_token(ctx), ctx)
        for object_id, params in planned.requests:
            body = dict(params)
            if validate:
                body["execution_options"] = ["validate_only"]
            try:
                api.call("POST", (object_id,), params=body)
            except Exception as exc:
                error = change_error(exc)
                if not validate and error.kind is ErrorKind.RETRYABLE:
                    raise OutcomeUnknown(str(error), user_message=_UNKNOWN) from exc
                raise error from exc


class StatusParams(Params):
    level: Literal["campaign", "ad_set", "ad"] = Field(description="What to pause or enable.")
    id: str = Field(
        pattern=_ID, description="Its id (digits): run_report's campaign_id, adset_id or ad_id."
    )
    status: Literal["ACTIVE", "PAUSED"] = Field(description="The new status.")


class SetStatus(_FacebookAction[StatusParams]):
    """Pauses or enables a campaign, an ad set or an ad. Never archives or deletes."""

    name = "set_status"
    title = "Pause or enable campaigns, ad sets and ads"
    params = StatusParams

    def plan(self, settings: Mapping[str, str], params: StatusParams, ctx: Ctx) -> Planned:
        level, wanted = params.level, params.status
        item = self._object(settings, level, params.id, _STATUS_FIELDS[level], ctx)
        named = _named(_LEVEL_WORDS[level], item.get("name"), params.id)
        now = str(item.get("status") or "")
        if now in ("DELETED", "ARCHIVED"):
            raise _refused(
                f"The {named} is {now.lower()}: Facebook doesn't let it be paused or enabled."
            )
        if now == wanted:
            raise _refused(f"The {named} is already {_STATUS_WORDS[wanted].lower()}.")
        notes = []
        if wanted == "ACTIVE":
            for key, kind in (("campaign", "campaign"), ("adset", "ad set")):
                parent = item.get(key)
                if isinstance(parent, Mapping) and parent.get("status") == "PAUSED":
                    notes.append(
                        f"Its {kind} {parent.get('name') or ''} is paused, so it won't run."
                    )
            if level == "ad" and item.get("effective_status") == "DISAPPROVED":
                notes.append("Facebook disapproved this ad, so it won't run.")
        verb = "Enable" if wanted == "ACTIVE" else "Pause"
        planned = Planned(
            change=Change(
                summary=f"{verb} the {named}.",
                lines=[
                    Line(
                        what=f"Status of the {named}",
                        before=_STATUS_WORDS.get(now, now),
                        after=_STATUS_WORDS[wanted],
                    )
                ],
                notes=[" ".join(n.split()) for n in notes],
            ),
            requests=[[params.id, {"status": wanted}]],
        )
        if wanted == "ACTIVE":
            planned = risky(planned, "Enabling it lets it serve and spend money.")
        return planned


class BudgetParams(Params):
    level: Literal["campaign", "ad_set"] = Field(
        description="Where the budget is set: the campaign (an Advantage campaign budget) or "
        "the ad set. A budget is on one of the two."
    )
    id: str = Field(pattern=_ID, description="The campaign's or ad set's id (digits).")
    daily_budget: Decimal = Field(
        gt=0,
        max_digits=15,
        decimal_places=2,
        description="The new daily budget in the ad account's currency, such as 80 or 80.50 "
        "(not cents).",
    )


class SetDailyBudget(_FacebookAction[BudgetParams]):
    """Sets a campaign's or an ad set's daily budget, at most double what it was 24 hours ago.
    A budget on a lifetime basis, or set on the campaign when asked for its ad set, is refused:
    the message says where it is."""

    name = "set_daily_budget"
    title = "Set a campaign's or ad set's daily budget"
    params = BudgetParams

    def plan(self, settings: Mapping[str, str], params: BudgetParams, ctx: Ctx) -> Planned:
        level = params.level
        fields = "name,status,daily_budget,lifetime_budget,updated_time"
        if level == "ad_set":
            fields += ",campaign{name,daily_budget,lifetime_budget}"
        item = self._object(settings, level, params.id, fields, ctx)
        named = _named(_LEVEL_WORDS[level], item.get("name"), params.id)
        if item.get("status") in ("DELETED", "ARCHIVED"):
            raise _refused(f"The {named} is {str(item['status']).lower()}.")
        before = _minor(item.get("daily_budget"))
        if before == 0:
            raise _refused(self._no_daily(level, named, item))
        currency = str(
            self._get((_target(settings),), {"fields": "currency"}, ctx).get("currency") or ""
        )
        offset = _offset(currency)
        wanted = params.daily_budget * offset
        if wanted != wanted.to_integral_value():
            step = Decimal(1) / offset
            raise _refused(
                f"{currency} budgets go in steps of {step.normalize():f}: "
                f"{params.daily_budget.normalize():f} is not one."
            )
        after = int(wanted)
        if after == before:
            raise _refused(f"The {named}'s daily budget is already {_money(before, currency)}.")
        start = before
        if after > before:
            start = self._capped_raise(
                settings, params.id, named, before, after, item.get("updated_time"), currency, ctx
            )
        notes = [
            "Facebook may spend up to 25% over the daily budget on a day, but over a week no "
            "more than 7 times it."
        ]
        planned = Planned(
            change=Change(
                summary=f"Set the daily budget of the {named} to {_money(after, currency)}.",
                lines=[
                    Line(
                        what=f"Daily budget of the {named}",
                        before=_money(before, currency),
                        after=_money(after, currency),
                    )
                ],
                notes=notes,
            ),
            requests=[[params.id, {"daily_budget": str(after)}]],
            state={"a_day_ago": start, "currency": currency},
        )
        if after > before:
            planned = risky(planned, "A higher budget lets it spend more money.")
        return planned

    @staticmethod
    def _no_daily(level: str, named: str, item: Mapping[str, Any]) -> str:
        if _minor(item.get("lifetime_budget")):
            return f"The {named} has a lifetime budget, not a daily one: change it in Ads Manager."
        parent = item.get("campaign")
        if (
            level == "ad_set"
            and isinstance(parent, Mapping)
            and (_minor(parent.get("daily_budget")) or _minor(parent.get("lifetime_budget")))
        ):
            campaign = _named("campaign", parent.get("name"), parent.get("id"))
            return f"The budget of the {named} is set on its {campaign}: ask for that one's."
        if level == "campaign":
            return (
                f"The {named} has no budget of its own: its ad sets have one each. Ask for an "
                "ad set's."
            )
        return f"The {named} has no daily budget."


# Meta's Conversions API (https://developers.facebook.com/docs/marketing-api/conversions-api/
# parameters): at most 1,000 events a request; an event at most 7 days old (62 for a physical
# store); people's contact data in `user_data` SHA-256 hashed, lowercase hex. One invalid event
# makes Meta refuse the whole request.
MAX_EVENTS = 1000
_EVENT_AGE = {"physical_store": timedelta(days=62)}
_MAX_AGE = timedelta(days=7)
_SKEW = timedelta(minutes=1)
_ACTION_SOURCES = frozenset(
    {
        "email",
        "website",
        "app",
        "phone_call",
        "chat",
        "physical_store",
        "system_generated",
        "business_messaging",
        "other",
    }
)
_HASHED = ("em", "ph", "fn", "ln", "ge", "db", "ct", "st", "zp", "country")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_EVENT_NAME = re.compile(r"^[A-Za-z0-9_ -]{1,50}$")
_ANSWER_KEYS = ("events_received", "messages", "fbtrace_id")


class EventsParams(Params):
    pixel_id: str = Field(
        pattern=_ID,
        description="The pixel's (dataset's) id, digits: api_read account.adspixels.list lists "
        "the pixels of the ad account.",
    )
    events: list[dict[str, Any]] = Field(
        min_length=1,
        max_length=MAX_EVENTS,
        description="Server events as Meta's Conversions API takes them, such as "
        '{"event_name": "Purchase", "event_time": 1764300000, "action_source": "website", '
        '"event_id": "order-1001", "user_data": {"em": ["<sha256 of the lowercased e-mail>"]}, '
        '"custom_data": {"currency": "PLN", "value": 120}}. user_data keys em, ph, fn, ln, ge, '
        "db, ct, st, zp and country are SHA-256 hashes (64 lowercase hex); event_time is Unix "
        "seconds, at most 7 days ago (62 for physical_store).",
    )
    test_event_code: str | None = Field(
        default=None,
        pattern=r"^[A-Za-z0-9]{1,32}$",
        description="The code Events Manager's Test events tab shows for this pixel and the "
        "events' action source, such as TEST12345: the events show there while that session is "
        "open. Leave it out to send real events.",
    )


class SendConversionEvents(_Graph, Action[EventsParams]):
    """Sends server events (purchases, leads, sign-ups) to a pixel of the ad account through
    Meta's Conversions API, as the business's own server would. Always high risk: Meta counts
    them for reporting, attribution and bidding, and can't take them back. People's contact
    data goes only hashed (SHA-256); plain contact data is refused."""

    name = "send_conversion_events"
    title = "Send conversion events to a pixel"
    params = EventsParams

    def plan(self, settings: Mapping[str, str], params: EventsParams, ctx: Ctx) -> Planned:
        pixel = self._pixel(settings, params.pixel_id, ctx)
        named = _named("pixel", pixel.get("name"), params.pixel_id)
        now = _now()
        counts: dict[str, list[int]] = {}
        for number, event in enumerate(params.events, 1):
            name, moment = _checked_event(number, event, now)
            counts.setdefault(name, []).append(moment)
        lines = [
            Line(
                what=f"{name} events",
                before="",
                after=f"{len(times)}, {_utc(min(times))}"
                + (f" to {_utc(max(times))}" if max(times) != min(times) else ""),
            )
            for name, times in counts.items()
        ]
        notes = [
            "Meta has no test mode for this: the preview is Pipelinica's own check, and Meta "
            "checks the events only when they are sent. One event Meta refuses stops them all.",
            "An event_id Meta already has from the pixel for the same event_name within 48 hours "
            "is counted once.",
        ]
        body: dict[str, Any] = {"data": list(params.events)}
        if params.test_event_code:
            body["test_event_code"] = params.test_event_code
            notes.append(
                f"Test code {params.test_event_code}: the events show in Events Manager's Test "
                "events tab only if it is the code that tab shows for this pixel and action "
                "source; with another code Meta still receives them."
            )
        count = len(params.events)
        planned = Planned(
            change=Change(
                summary=f"Send {count} conversion event{'s' if count > 1 else ''} to the {named}.",
                lines=lines,
                notes=notes,
            ),
            requests={"pixel": params.pixel_id, "params": body},
        )
        return risky(
            planned,
            "Meta counts these events for reporting, attribution and bidding, and can't take "
            "them back.",
        )

    def check(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> None:
        """Meta has no validate-only mode for events: `plan` did the checks."""

    def apply(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> Change:
        api = connect(stored_token(ctx), ctx)
        request = planned.requests
        try:
            answer = api.call(
                "POST", (request["pixel"], "events"), params=dict(request["params"])
            ).json()
        except Exception as exc:
            error = change_error(exc)
            if error.kind is ErrorKind.RETRYABLE:
                raise OutcomeUnknown(str(error), user_message=_UNKNOWN_EVENTS) from exc
            raise error from exc
        said = {k: answer[k] for k in _ANSWER_KEYS if isinstance(answer, Mapping) and k in answer}
        text = json.dumps(said, separators=(",", ":"))[:500]
        return planned.change.model_copy(
            update={"notes": [*planned.change.notes, f"Facebook answered: {text}"]}
        )

    def _pixel(self, settings: Mapping[str, str], pixel_id: str, ctx: Ctx) -> dict[str, Any]:
        """The pixel, if the ad account lists it (its own or one shared with it); else refused.
        A pixel has no account_id, so the account's own list is the proof."""
        params: dict[str, Any] = {"fields": "id,name", "limit": 100}
        for _ in range(MAX_PAGES):
            page = self._get((_target(settings), "adspixels"), params, ctx)
            for row in page.get("data") or []:
                if isinstance(row, Mapping) and str(row.get("id")) == pixel_id:
                    return dict(row)
            cursor = ((page.get("paging") or {}).get("cursors") or {}).get("after")
            if not (page.get("paging") or {}).get("next") or not cursor:
                break
            params = {**params, "after": cursor}
        raise _refused(
            f"There is no pixel {pixel_id} in this ad account: Events Manager shows the ids of "
            "its pixels."
        )


def _checked_event(number: int, event: Mapping[str, Any], now: datetime) -> tuple[str, int]:
    """An event's name and time, after refusing what Meta would refuse or what would send a
    person's contact data unhashed."""
    where = f"Event {number}"
    name = event.get("event_name")
    if not isinstance(name, str) or not _EVENT_NAME.fullmatch(name):
        raise _refused(f"{where}: event_name is a name such as Purchase or Lead.")
    source = event.get("action_source")
    if source not in _ACTION_SOURCES:
        raise _refused(f"{where}: action_source is one of {', '.join(sorted(_ACTION_SOURCES))}.")
    moment = event.get("event_time")
    if isinstance(moment, bool) or not isinstance(moment, int):
        raise _refused(f"{where}: event_time is Unix seconds, a whole number.")
    oldest = now - _EVENT_AGE.get(str(source), _MAX_AGE)
    if moment < oldest.timestamp() or moment > (now + _SKEW).timestamp():
        days = _EVENT_AGE.get(str(source), _MAX_AGE).days
        raise _refused(
            f"{where}: event_time {_utc(moment)} is in the future or more than {days} days "
            "ago: Meta refuses it."
        )
    user = event.get("user_data")
    if not isinstance(user, Mapping) or not user:
        raise _refused(f"{where}: user_data names the person, hashed (em, ph...) or by fbp/fbc.")
    for key in _HASHED:
        if key not in user:
            continue
        values = user[key] if isinstance(user[key], list) else [user[key]]
        if not values or not all(isinstance(v, str) and _SHA256.fullmatch(v) for v in values):
            raise _refused(
                f"{where}: user_data.{key} must be SHA-256 hashed (64 lowercase hex) of the "
                "normalized value: Pipelinica never sends a person's contact data in plain text."
            )
    return name, moment


def _utc(moment: int) -> str:
    return datetime.fromtimestamp(moment, UTC).strftime("%Y-%m-%d %H:%M UTC")


_UNKNOWN_EVENTS = (
    "Facebook did not answer, so the events may or may not be received. Check Events Manager "
    "before sending them again; send them again with the same event_id, so Meta counts each "
    "once."
)


def _updated_within(updated: Any, now: datetime, span: timedelta) -> bool:
    """Whether the object's `updated_time` (Graph's `2026-11-27T12:00:00+0100`) is within `span`
    of `now`; False when it is not given or can't be read."""
    try:
        moment = datetime.strptime(str(updated), "%Y-%m-%dT%H:%M:%S%z")
    except ValueError:
        return False
    return now - moment <= span


def _amounts(row: Mapping[str, Any]) -> tuple[str, int, int]:
    """(time, old amount, new amount) of a budget event, in minor units."""
    try:
        extra = json.loads(str(row.get("extra_data")))
        old = int(extra["old_value"]["old_value"])
        new = int(extra["new_value"]["new_value"])
        return str(row["event_time"]), old, new
    except (ValueError, KeyError, TypeError):
        raise _unreadable() from None


def _unreadable() -> ConnectorError:
    return _refused(
        "The budget's changes of the last 24 hours can't be read, or the latest is not listed "
        "yet, so a raise can't be judged. Try again in a few minutes, or raise it in Ads "
        "Manager."
    )


def _target(settings: Mapping[str, str]) -> str:
    """The ad account's id exactly as list_options gives it (`act_` and digits): never
    reformatted, so the grant's check (mcp/changes.py) and the request name the same account."""
    account = str(settings.get("account_id") or "")
    if not _ACCOUNT.fullmatch(account):
        raise _refused("account_id is an ad account's id, act_ and digits: use list_options.")
    return account


def _refused(message: str) -> ConnectorError:
    return ConnectorError(ErrorKind.USER_ACTION, message, user_message=message)


def _named(kind: str, name: Any, item_id: Any) -> str:
    """`campaign Spring sale (123)`, `ad 456` when it has no name."""
    text = " ".join(str(name or "").split())
    return " ".join(p for p in (kind, text, f"({item_id})" if text else str(item_id)) if p)


def _minor(value: Any) -> int:
    """A budget as the Graph API gives it: an integer in minor units, as text; 0 for none."""
    try:
        return int(str(value))
    except ValueError:
        return 0


def _offset(currency: str) -> int:
    if currency in OFFSET_ONE:
        return 1
    if currency in OFFSET_HUNDRED:
        return 100
    raise _refused(
        f"The ad account's currency ({currency or 'unknown'}) is not one whose budget unit is "
        "known here: change the budget in Ads Manager."
    )


def _now() -> datetime:
    """The clock (a function, so tests set it)."""
    return datetime.now(UTC)


def _money(minor: int, currency: str) -> str:
    offset = _offset(currency)
    exponent = Decimal("0.01") if offset == 100 else Decimal(1)
    amount = (Decimal(minor) / offset).quantize(exponent, ROUND_HALF_UP)
    return f"{amount:,.2f} {currency}" if offset == 100 else f"{amount:,.0f} {currency}"
