"""The changes AI clients may make in Google Ads (docs/mcp.md, section 11; owner, 2026-11-26):
pause or enable a campaign, an ad group or an ad; set a campaign's daily budget; add negative
keywords to a campaign or an ad group. Each reads the current state with GAQL and plans one
`:mutate` request, which the preview sends with `validateOnly` (checked, not made) and the apply
sends once, never retried.

Facts (Google Ads API v26 reference, read 2026-11-26): REMOVED is final, so it is never offered
and never left; a budget's `period` can't change, and a total budget (CUSTOM_PERIOD) has no
`amount_micros`; a shared budget's amount is the daily budget of every campaign on it together;
negative keywords don't match close variants; keyword text is at most 80 characters. Google
keeps its other rules (a budget's minimum, a campaign type that takes no negatives) and says
them at the preview: `change_error` puts them in plain words."""

import re
from collections.abc import Callable, Mapping
from datetime import datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Literal, Self
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import requests
from pydantic import Field, field_validator, model_validator

from pipelinica.connectors.base import ConnectorError, Ctx, ErrorKind
from pipelinica.connectors.google_ads._errors import RATE_LIMITED, TRANSIENT, api_error, codes
from pipelinica.connectors.google_ads._errors import messages as error_messages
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
# 2026-11-26): a slip of the AI client's (a zero too many) can't spend ten times the budget, and
# raises one after another (by AI clients, people or other tools) can't add up past it.
MAX_RAISE = 2
RAISE_WINDOW = timedelta(hours=24)
# The most rows one change_event query returns (Google's limit).
CHANGE_EVENTS = 10_000
# Negative keywords one change adds.
MAX_KEYWORDS = 50
# Google's limits on a keyword's text (CriterionError KEYWORD_TEXT_TOO_LONG; Google Ads Help:
# 10 words). Characters it refuses (Help, answer 2453972); match types are not written into the
# text here: `match_type` says them.
KEYWORD_CHARS = 80
KEYWORD_WORDS = 10
_BAD_CHARS = frozenset(',!@%();<>?|[]"')
# Ids as Google writes them: ASCII digits ([0-9], never \d, which takes any script's digits),
# no leading zero.
_ID = r"^[1-9][0-9]{0,19}$"
_CUSTOMER_ID = re.compile(r"[1-9][0-9]{9}")
_BUDGET = re.compile(r"customers/[1-9][0-9]*/campaignBudgets/[1-9][0-9]*")
_STATUS_WORDS = {"ENABLED": "Enabled", "PAUSED": "Paused", "REMOVED": "Removed"}
_LEVEL_WORDS = {"campaign": "campaign", "ad_group": "ad group", "ad": "ad"}
_UNKNOWN = (
    "Google Ads did not answer, so the change may or may not be made. Check the current state "
    "(run_report) before asking again."
)
# Error codes of a refused change, in plain words (Google Ads API v26 error enums).
CHANGE_REFUSALS = {
    "RESOURCE_NOT_FOUND": "That campaign, ad group or ad is not in this Google Ads account.",
    "BUDGET_BELOW_PER_DAY_MINIMUM": "The budget is below the minimum that Google Ads accepts.",
    "NON_MULTIPLE_OF_MINIMUM_CURRENCY_UNIT": (
        "Google Ads accepts this amount only in whole units of the account's currency: round it."
    ),
    "MONEY_AMOUNT_TOO_LARGE": "The amount is too large for Google Ads.",
    "INVALID_STATUS_CHANGE": "Google Ads doesn't allow this status change.",
    "INVALID_OPERATION_IF_SERVING_STATUS_HAS_ENDED": (
        "The campaign has ended, so Google Ads no longer changes it."
    ),
    "CANNOT_MODIFY_FOR_TRIAL_CAMPAIGN": (
        "This campaign belongs to an experiment: change it in the experiment in Google Ads."
    ),
    "KEYWORD_TEXT_TOO_LONG": f"A keyword is longer than {KEYWORD_CHARS} characters.",
    "KEYWORD_HAS_TOO_MANY_WORDS": f"A keyword has more than {KEYWORD_WORDS} words.",
    "KEYWORD_HAS_INVALID_CHARS": "A keyword contains a character that Google Ads does not accept.",
    "INVALID_KEYWORD_TEXT": "Google Ads does not accept the text of a keyword.",
    "CANNOT_EXCLUDE_CRITERIA_TYPE": "This type of campaign does not accept negative keywords here.",
    "CANNOT_TARGET_AND_EXCLUDE": (
        "A keyword you gave is already a regular keyword of this campaign, so it cannot also "
        "be a negative keyword."
    ),
    "ACTION_NOT_PERMITTED": (
        "The connected Google account can only read this Google Ads account. An admin of the "
        "account can give it Standard access."
    ),
    "EU_POLITICAL_ADVERTISING_DECLARATION_REQUIRED": (
        "Google Ads accepts no changes until the account answers the EU political advertising "
        "question in Google Ads."
    ),
}


def change_error(response: requests.Response) -> ConnectorError:
    """A refused change: a login, quota or passing failure as any call's (`api_error`); else
    Google's reason, in our words where we have them, else in Google's."""
    try:
        body = response.json()
    except ValueError:
        body = None
    found = codes(body)
    values = set(found.values())
    for code in found.values():
        if code in CHANGE_REFUSALS:
            detail = f"Google Ads API {response.status_code}: {code}"
            return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=CHANGE_REFUSALS[code])
    passing = values & (RATE_LIMITED | TRANSIENT) or response.status_code in (
        429,
        500,
        502,
        503,
        504,
    )
    said = error_messages(body)
    if passing or not said or {"authenticationError", "authorizationError"} & set(found):
        return api_error(response)
    named = ", ".join(f"{k}.{v}" for k, v in sorted(found.items()))
    return ConnectorError(
        ErrorKind.USER_ACTION,
        f"Google Ads API {response.status_code}: {named}",
        user_message="Google Ads refused the change: " + " ".join(said),
    )


class _GoogleAdsAction[P: Params](Action[P]):
    """Reads with GAQL and sends one planned `:mutate` request per service through the source's
    own calls (its login, manager header and errors)."""

    def __init__(self, api: Any) -> None:
        self._api = api  # GoogleAdsSource (connector.py imports this module)

    def check(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> None:
        self._send(settings, planned, ctx, validate=True)

    def apply(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> Change:
        self._send(settings, planned, ctx, validate=False)
        return planned.change

    def _send(
        self, settings: Mapping[str, str], planned: Planned, ctx: Ctx, *, validate: bool
    ) -> None:
        customer, manager = _target(settings)
        session = self._api._session(ctx)
        for service, operations in planned.requests:
            body: dict[str, Any] = {"operations": operations}
            if validate:
                body["validateOnly"] = True
            try:
                self._api._call(
                    ctx,
                    session,
                    "POST",
                    f"/customers/{customer}/{service}:mutate",
                    json=body,
                    manager=manager,
                    once_only=not validate,
                    refusal=change_error,
                )
            except ConnectorError as exc:
                if not validate and exc.kind is ErrorKind.RETRYABLE:
                    raise OutcomeUnknown(str(exc), user_message=_UNKNOWN) from exc
                raise

    def _rows(self, settings: Mapping[str, str], query: str, ctx: Ctx) -> list[dict[str, Any]]:
        customer, manager = _target(settings)
        rows: list[dict[str, Any]] = self._api._search(
            ctx, self._api._session(ctx), customer, query, manager
        )
        return rows


class StatusParams(Params):
    level: Literal["campaign", "ad_group", "ad"] = Field(description="What to pause or enable.")
    id: str = Field(
        pattern=_ID,
        description="Its id (digits): run_report's campaign_id, ad_group_id or ad_id.",
    )
    ad_group_id: str | None = Field(
        default=None, pattern=_ID, description="For an ad: its ad group's id."
    )
    status: Literal["ENABLED", "PAUSED"] = Field(description="The new status.")

    @model_validator(mode="after")
    def _ad_needs_its_group(self) -> Self:
        if self.level == "ad" and not self.ad_group_id:
            raise ValueError("an ad needs its ad_group_id")
        return self


class SetStatus(_GoogleAdsAction[StatusParams]):
    """Pauses or enables a campaign, an ad group or an ad. Never removes: removing is final."""

    name = "set_status"
    title = "Pause or enable campaigns, ad groups and ads"
    params = StatusParams

    def plan(self, settings: Mapping[str, str], params: StatusParams, ctx: Ctx) -> Planned:
        customer, _ = _target(settings)
        level, wanted = params.level, params.status
        if level == "campaign":
            query = (
                "SELECT campaign.id, campaign.name, campaign.status FROM campaign "
                f"WHERE campaign.id = {params.id}"
            )
        elif level == "ad_group":
            query = (
                "SELECT ad_group.id, ad_group.name, ad_group.status, campaign.name, "
                f"campaign.status FROM ad_group WHERE ad_group.id = {params.id}"
            )
        else:
            query = (
                "SELECT ad_group_ad.ad.id, ad_group_ad.ad.name, ad_group_ad.status, "
                "ad_group_ad.policy_summary.approval_status, ad_group.name, ad_group.status, "
                f"campaign.status FROM ad_group_ad WHERE ad_group.id = {params.ad_group_id} "
                f"AND ad_group_ad.ad.id = {params.id}"
            )
        rows = self._rows(settings, query, ctx)
        if not rows:
            raise _refused(f"There is no {_LEVEL_WORDS[level]} {params.id} in this account.")
        row = rows[0]
        campaign, group = row.get("campaign") or {}, row.get("adGroup") or {}
        if level == "campaign":
            item, resource = campaign, f"campaigns/{params.id}"
            service = "campaigns"
        elif level == "ad_group":
            item, resource = group, f"adGroups/{params.id}"
            service = "adGroups"
        else:
            item = row.get("adGroupAd") or {}
            resource, service = f"adGroupAds/{params.ad_group_id}~{params.id}", "adGroupAds"
        now = str(item.get("status") or "")
        named = _named(_LEVEL_WORDS[level], _name_of(level, item), params.id)
        if now == "REMOVED":
            raise _refused(f"The {named} is removed: Google Ads can't pause or enable it again.")
        if now == wanted:
            raise _refused(f"The {named} is already {_STATUS_WORDS[wanted].lower()}.")
        notes = []
        if wanted == "ENABLED":
            if level != "campaign" and campaign.get("status") == "PAUSED":
                notes.append(
                    f"Its campaign {campaign.get('name') or ''} is paused, so it won't run."
                )
            if level == "ad" and group.get("status") == "PAUSED":
                notes.append(f"Its ad group {group.get('name') or ''} is paused, so it won't run.")
            approval = (item.get("policySummary") or {}).get("approvalStatus")
            if level == "ad" and approval == "DISAPPROVED":
                notes.append("Google disapproved this ad, so it won't run.")
        verb = "Enable" if wanted == "ENABLED" else "Pause"
        operation = {
            "updateMask": "status",
            "update": {"resourceName": f"customers/{customer}/{resource}", "status": wanted},
        }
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
            requests=[[service, [operation]]],
        )
        if wanted == "ENABLED":
            planned = risky(planned, "Enabling it lets it serve and spend money.")
        return planned


class BudgetParams(Params):
    campaign_id: str = Field(pattern=_ID, description="The campaign's id (digits).")
    daily_budget: Decimal = Field(
        gt=0,
        max_digits=15,
        decimal_places=6,
        description="The new average daily budget in the account's currency, such as 80 or "
        "80.50 (not micros).",
    )


class SetDailyBudget(_GoogleAdsAction[BudgetParams]):
    """Sets a campaign's average daily budget, at most double what it was 24 hours ago. A
    budget shared by several campaigns is their budget together: the preview names them."""

    name = "set_daily_budget"
    title = "Set a campaign's daily budget"
    params = BudgetParams

    def plan(self, settings: Mapping[str, str], params: BudgetParams, ctx: Ctx) -> Planned:
        query = (
            "SELECT campaign.id, campaign.name, campaign.status, campaign.campaign_budget, "
            "campaign_budget.amount_micros, campaign_budget.period, "
            "campaign_budget.explicitly_shared, customer.currency_code, customer.time_zone "
            "FROM campaign "
            f"WHERE campaign.id = {params.campaign_id}"
        )
        rows = self._rows(settings, query, ctx)
        if not rows:
            raise _refused(f"There is no campaign {params.campaign_id} in this account.")
        row = rows[0]
        campaign, budget = row.get("campaign") or {}, row.get("campaignBudget") or {}
        named = _named("campaign", campaign.get("name"), params.campaign_id)
        if campaign.get("status") == "REMOVED":
            raise _refused(f"The {named} is removed.")
        resource = str(campaign.get("campaignBudget") or "")
        if not _BUDGET.fullmatch(resource):
            raise _refused(f"The {named} has no budget of its own to set.")
        if budget.get("period") != "DAILY" or budget.get("amountMicros") is None:
            raise _refused(
                f"The {named} has a total budget for its dates, not a daily one: change it in "
                "Google Ads."
            )
        customer = row.get("customer") or {}
        currency = str(customer.get("currencyCode") or "")
        before = int(budget["amountMicros"])
        after = int((params.daily_budget * 1_000_000).to_integral_value(ROUND_HALF_UP))
        if after == before:
            raise _refused(f"The {named}'s daily budget is already {_money(before, currency)}.")
        start = before
        if after > before:
            start = capped_raise(
                lambda query: self._rows(settings, query, ctx),
                resource,
                before,
                after,
                customer,
                f"the {named}",
            )
        notes, sharing = [], []
        if budget.get("explicitlyShared"):
            others = self._rows(
                settings,
                "SELECT campaign.id, campaign.name FROM campaign WHERE "
                f"campaign.campaign_budget = '{resource}' AND campaign.status != 'REMOVED'",
                ctx,
            )
            sharing = sorted(
                str((r.get("campaign") or {}).get("id") or "")
                for r in others
                if str((r.get("campaign") or {}).get("id")) != params.campaign_id
            )
            names = [
                _named(
                    "", (r.get("campaign") or {}).get("name"), (r.get("campaign") or {}).get("id")
                )
                for r in others
                if str((r.get("campaign") or {}).get("id")) != params.campaign_id
            ]
            if names:
                notes.append(
                    "This budget is shared: the new amount is the daily budget of these campaigns "
                    f"together with it: {', '.join(n.strip() for n in names)}."
                )
        notes.append(
            "Google may spend up to twice the daily budget on a day, and about 30.4 times it in "
            "a month."
        )
        operation = {
            "updateMask": "amountMicros",
            "update": {"resourceName": resource, "amountMicros": str(after)},
        }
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
            requests=[["campaignBudgets", [operation]]],
            state={"budget": resource, "shared_with": sharing, "a_day_ago": start},
        )
        if after > before:
            planned = risky(planned, "A higher budget lets the campaign spend more money.")
        return planned


def capped_raise(
    rows: Callable[[str], list[dict[str, Any]]],
    resource: str,
    before: int,
    after: int,
    customer: Mapping[str, Any],
    named: str,
) -> int:
    """The budget `resource`'s amount of RAISE_WINDOW ago (micros), refusing a raise from
    `before` to `after` above MAX_RAISE times it. `rows` runs a GAQL query on the account;
    `customer` holds its currency and time zone (`customer.currency_code`, `.time_zone`);
    `named` is what the refusal calls the budget ("the campaign Spring sale (5)"). Used by
    set_daily_budget and api_call, so both keep the same limit."""
    start = budget_a_day_ago(rows, resource, before, customer)
    if after > start * MAX_RAISE:
        currency = str(customer.get("currencyCode") or "")
        raise _refused(
            f"A change here at most doubles the daily budget of 24 hours ago: at most "
            f"{_money(start * MAX_RAISE, currency)} for {named}: it was "
            f"{_money(start, currency)} 24 hours ago and is {_money(before, currency)} "
            "now. Ask again tomorrow, or make a bigger raise in Google Ads."
        )
    return start


def budget_a_day_ago(
    rows: Callable[[str], list[dict[str, Any]]],
    resource: str,
    now_micros: int,
    customer: Mapping[str, Any],
) -> int:
    """The budget's amount RAISE_WINDOW ago, from Google's change history (every change, made
    anywhere: the interface, other tools, AI clients): the amount before its first change since,
    else the current one. Times are in the account's time zone."""
    try:
        zone = ZoneInfo(str(customer.get("timeZone") or "UTC"))
    except (ZoneInfoNotFoundError, ValueError):
        zone = ZoneInfo("UTC")
    now = _now(zone)
    # Both ends of the time are required (CHANGE_DATE_RANGE_INFINITE); the end is a day ahead
    # of the clock, so a change of this second is never left out. The resource name can't be
    # filtered on (PROHIBITED_FIELD_IN_WHERE_CLAUSE, 2026-11-26), so the account's budget
    # changes of the day come back and this budget's are picked here; 10,000 is the most one
    # query returns.
    query = (
        "SELECT change_event.change_date_time, change_event.change_resource_name, "
        "change_event.old_resource FROM change_event "
        "WHERE change_event.change_resource_type = 'CAMPAIGN_BUDGET' "
        f"AND change_event.change_date_time >= '{now - RAISE_WINDOW:%Y-%m-%d %H:%M:%S}' "
        f"AND change_event.change_date_time <= '{now + timedelta(days=1):%Y-%m-%d %H:%M:%S}' "
        f"ORDER BY change_event.change_date_time ASC LIMIT {CHANGE_EVENTS}"
    )
    found = rows(query)
    if len(found) >= CHANGE_EVENTS:
        # This budget's first change may be past the last row: the limit can't be checked.
        raise _refused(
            f"Google Ads lists {CHANGE_EVENTS:,} or more budget changes in this account in the "
            "last 24 hours, so the budget of 24 hours ago can't be checked. Make this raise in "
            "Google Ads itself."
        )
    for row in found:
        event = row.get("changeEvent") or {}
        if event.get("changeResourceName") != resource:
            continue
        old = (event.get("oldResource") or {}).get("campaignBudget") or {}
        if old.get("amountMicros") is not None:
            return int(old["amountMicros"])
    return now_micros


class Keyword(Params):
    text: str = Field(description="The words alone, without brackets, quotes or a minus.")
    match_type: Literal["EXACT", "PHRASE", "BROAD"] = Field(
        default="EXACT", description="EXACT, PHRASE or BROAD."
    )

    @field_validator("text")
    @classmethod
    def _plain_words(cls, value: str) -> str:
        text = " ".join(value.split())
        if not text:
            raise ValueError("a keyword needs words")
        if len(text) > KEYWORD_CHARS:
            raise ValueError(f"a keyword has at most {KEYWORD_CHARS} characters")
        if len(text.split()) > KEYWORD_WORDS:
            raise ValueError(f"a keyword has at most {KEYWORD_WORDS} words")
        bad = sorted({c for c in text if c in _BAD_CHARS})
        if bad or text.startswith("-"):
            raise ValueError(
                "write the words alone (match_type says exact or phrase); Google Ads refuses "
                + ", ".join(bad or ["a leading minus"])
            )
        return text


class NegativeParams(Params):
    campaign_id: str | None = Field(
        default=None, pattern=_ID, description="The campaign to add them to; or ad_group_id."
    )
    ad_group_id: str | None = Field(
        default=None, pattern=_ID, description="The ad group to add them to; or campaign_id."
    )
    keywords: list[Keyword] = Field(
        min_length=1, max_length=MAX_KEYWORDS, description="The negative keywords."
    )

    @model_validator(mode="after")
    def _one_place(self) -> Self:
        if (self.campaign_id is None) == (self.ad_group_id is None):
            raise ValueError("give campaign_id or ad_group_id, one of them")
        return self


class AddNegativeKeywords(_GoogleAdsAction[NegativeParams]):
    """Adds negative keywords to a campaign or an ad group, so its ads don't show for those
    searches. One already there is left out. Negatives don't match close variants: add plurals
    and misspellings too."""

    name = "add_negative_keywords"
    title = "Add negative keywords"
    params = NegativeParams

    def plan(self, settings: Mapping[str, str], params: NegativeParams, ctx: Ctx) -> Planned:
        customer, _ = _target(settings)
        if params.campaign_id is not None:
            level, item_id, table, key = (
                "campaign",
                params.campaign_id,
                "campaign_criterion",
                "campaign",
            )
            found = self._rows(
                settings,
                "SELECT campaign.id, campaign.name, campaign.status FROM campaign "
                f"WHERE campaign.id = {item_id}",
                ctx,
            )
            where = f"campaign.id = {item_id}"
            service, parent = "campaignCriteria", f"customers/{customer}/campaigns/{item_id}"
        else:
            level, item_id, table, key = (
                "ad_group",
                str(params.ad_group_id),
                "ad_group_criterion",
                "adGroup",
            )
            found = self._rows(
                settings,
                "SELECT ad_group.id, ad_group.name, ad_group.status FROM ad_group "
                f"WHERE ad_group.id = {item_id}",
                ctx,
            )
            where = f"ad_group.id = {item_id}"
            service, parent = "adGroupCriteria", f"customers/{customer}/adGroups/{item_id}"
        if not found:
            raise _refused(f"There is no {_LEVEL_WORDS[level]} {item_id} in this account.")
        item = found[0].get(key) or {}
        named = _named(_LEVEL_WORDS[level], item.get("name"), item_id)
        if item.get("status") == "REMOVED":
            raise _refused(f"The {named} is removed.")
        existing = self._rows(
            settings,
            f"SELECT {table}.keyword.text, {table}.keyword.match_type FROM {table} WHERE "
            f"{where} AND {table}.type = 'KEYWORD' AND {table}.negative = TRUE AND "
            f"{table}.status != 'REMOVED'",
            ctx,
        )
        criterion = "campaignCriterion" if level == "campaign" else "adGroupCriterion"
        have = {
            (str(kw.get("text") or "").casefold(), str(kw.get("matchType") or ""))
            for row in existing
            if (kw := (row.get(criterion) or {}).get("keyword") or {})
        }
        added, already, asked = [], [], set()
        for keyword in params.keywords:
            pair = (keyword.text.casefold(), keyword.match_type)
            if pair in asked:  # asked twice: once is enough
                continue
            asked.add(pair)
            if pair in have:
                already.append(_shown(keyword))
            else:
                added.append(keyword)
        if not added:
            raise _refused(f"Every keyword is already negative in the {named}.")
        notes = [f"Already negative, left out: {', '.join(already)}."] if already else []
        notes.append("Negative keywords don't match close variants: add plurals and misspellings.")
        operations = [
            {
                "create": {
                    key: parent,
                    "negative": True,
                    "keyword": {"text": kw.text, "matchType": kw.match_type},
                }
            }
            for kw in added
        ]
        count = f"{len(added)} negative keyword{'s' if len(added) > 1 else ''}"
        return Planned(
            change=Change(
                summary=f"Add {count} to the {named}.",
                lines=[
                    Line(what=f"Negative keyword in the {named}", before="", after=_shown(kw))
                    for kw in added
                ],
                notes=notes,
            ),
            requests=[[service, operations]],
        )


def _target(settings: Mapping[str, str]) -> tuple[str, str | None]:
    """The account's id and its manager's exactly as list_options gives them, 10 ASCII digits
    with no leading zero: never reformatted, and no other spelling of the same account taken, so
    the grant's check (mcp/changes.py) and the request name the same account."""
    customer = str(settings.get("account_id") or "")
    manager = str(settings.get("mcc_id") or "") or None
    if not _CUSTOMER_ID.fullmatch(customer) or (manager and not _CUSTOMER_ID.fullmatch(manager)):
        raise _refused(
            "account_id (and mcc_id, if given) must be 10-digit Google Ads ids. "
            "Use the values from list_options."
        )
    return customer, manager


def _refused(message: str) -> ConnectorError:
    return ConnectorError(ErrorKind.USER_ACTION, message, user_message=message)


def _name_of(level: str, item: Mapping[str, Any]) -> str:
    if level == "ad":
        return str((item.get("ad") or {}).get("name") or "")
    return str(item.get("name") or "")


def _named(kind: str, name: Any, item_id: Any) -> str:
    """`campaign Spring sale (123)`, `ad 456` when it has no name."""
    text = " ".join(str(name or "").split())
    return " ".join(p for p in (kind, text, f"({item_id})" if text else str(item_id)) if p)


def _now(zone: ZoneInfo) -> datetime:
    """The clock, in the account's time zone (a function, so tests set it)."""
    return datetime.now(zone)


def _money(micros: int, currency: str) -> str:
    amount = (Decimal(micros) / 1_000_000).quantize(Decimal("0.01"), ROUND_HALF_UP)
    return f"{amount:,.2f} {currency}".strip()


def _shown(keyword: Keyword) -> str:
    """Google Ads' own notation: [exact], "phrase", broad."""
    if keyword.match_type == "EXACT":
        return f"[{keyword.text}]"
    if keyword.match_type == "PHRASE":
        return f'"{keyword.text}"'
    return keyword.text
