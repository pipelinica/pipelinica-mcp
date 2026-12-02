"""The changes AI clients may make in LinkedIn Ads (docs/mcp.md, section 11; owner, 2026-11-27):
turn a campaign, a campaign group or a creative on or off, and set a campaign's daily budget.
Each reads the current state from the Marketing API (version 202611) and plans one request, which
the apply sends once, never retried.

Facts (LinkedIn's pages on learn.microsoft.com, read 2026-11-27; a campaign group and a campaign
were created, partially updated and deleted as DRAFT on a live ad account on 2026-11-28; ACTIVE,
budgets and creatives were not run live): a change is a Rest.li partial update, `POST .../{id}`
with the header `X-RestLi-Method: PARTIAL_UPDATE` and the body `{"patch": {"$set": {...}}}`; a
campaign's and a campaign group's status is `status`, a creative's is `intendedStatus` (its id is a
URN, encoded in the path); a budget is `{"amount": "80.50", "currencyCode": "EUR"}` with the
amount a decimal string and the currency the ad account's. A connection changes an ad account only
with the `rw_ads` scope, a role that edits on that ad account (Viewer reads only, even with
`rw_ads`) and, while Pipelinica's LinkedIn app has the Development tier, only for the ad accounts
on the app's list (at most 5): LinkedIn answers anything else with HTTP 403, which reads "this
connection cannot change this ad account". There is no validate-only mode and no change history:
the preview is checked against the state read, not by LinkedIn, and a raise is judged against the
budget as it is now (owner, 2026-11-27: "double the current budget"), so raises made one after
another add up."""

import re
import urllib.parse
from collections.abc import Mapping
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from typing import Any, Literal

from pydantic import Field

from pipelinica.connectors.base import ConnectorError, Ctx, ErrorKind
from pipelinica.connectors.kit.actions import (
    Action,
    Change,
    Line,
    OutcomeUnknown,
    Params,
    Planned,
    risky,
)
from pipelinica.connectors.linkedin_ads import _oauth
from pipelinica.connectors.linkedin_ads._errors import change_error, clean, read_error

REST = f"{_oauth.API}/rest"
# The ad account's id (the connector's `account_id`; a test keeps them equal).
ACCOUNT = r"^\d{1,20}$"
_ID = r"^\d{1,20}$"
_CREATIVE = r"^(?:urn:li:sponsoredCreative:)?\d{1,20}$"
PARTIAL = {"X-RestLi-Method": "PARTIAL_UPDATE"}
# A new budget is at most this many times the budget as it is (owner, 2026-11-27): LinkedIn has
# no change history to read the budget of 24 hours ago from.
MAX_RAISE = 2
# A budget amount LinkedIn sent that is read as a number: digits, at most 6 decimals. Anything
# else (a float's noise, an exponent, a sign) is refused, so the cap is never skipped.
CLEAN_AMOUNT = re.compile(r"^\d{1,12}(?:\.\d{1,6})?$")
# Statuses a change here never moves on from: LinkedIn keeps these final or in a removal.
FINAL = frozenset({"ARCHIVED", "REMOVED", "PENDING_DELETION", "CANCELED", "CANCELLED", "COMPLETED"})
RAISE_RISK = "A higher budget lets it spend more money."
RAISE_NOTE = (
    "LinkedIn keeps no change history, so this limit is on the budget as it is now: raises one "
    "after another add up."
)
PREVIEW_NOTE = (
    "LinkedIn can't check a change before it is made: it may still refuse this one when it is "
    "applied, and says why."
)
_UNKNOWN = (
    "LinkedIn did not answer, so the change may or may not be made. Check the current state "
    "on the platform before asking again."
)


def encoded_urn(kind: str, ident: str) -> str:
    """`urn:li:sponsoredCreative:1` as a path segment: `urn%3Ali%3AsponsoredCreative%3A1`."""
    return urllib.parse.quote(f"urn:li:{kind}:{ident}", safe="")


def creative_id(value: str) -> str:
    """A creative's number from its id or URN."""
    return value.rsplit(":", 1)[-1]


class _Scoped:
    """Reads for the granted ad account, through the source's own calls (its token, headers and
    errors)."""

    def __init__(self, source: Any) -> None:
        self._source = source  # LinkedinAdsSource (connector.py imports this module)

    def _granted(self, settings: Mapping[str, str]) -> str:
        granted = str(settings.get("account_id") or "")
        if not re.fullmatch(ACCOUNT, granted):
            raise _refused("account_id is the ad account's id (digits): use list_options.")
        return granted

    def _get(self, ctx: Ctx, path: str) -> dict[str, Any]:
        reply = self._source.call(ctx, "GET", REST + path, refusal=read_error)
        body: dict[str, Any] = reply.body
        return body

    def _account(self, settings: Mapping[str, str], ctx: Ctx) -> dict[str, Any]:
        """The granted ad account as LinkedIn answers it: it must be readable by this
        connection, and be that account."""
        granted = self._granted(settings)
        account = self._get(ctx, f"/adAccounts/{granted}")
        if str(account.get("id")) != granted:
            raise _refused(
                "LinkedIn did not answer with the granted ad account, so nothing is sent."
            )
        return account

    def _item(self, settings: Mapping[str, str], ctx: Ctx, path: str, gone: str) -> dict[str, Any]:
        """One item by its path. An id LinkedIn calls not found is `gone`, in plain words."""
        try:
            return self._get(ctx, path)
        except ConnectorError as exc:
            if exc.user_message and "no such item" in exc.user_message:
                raise _refused(gone) from exc
            raise


class _LinkedinAction[P: Params](_Scoped, Action[P]):
    """Sends through the source's own calls, only for the granted ad account."""

    def check(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> None:
        """Nothing to ask: LinkedIn has no validate-only mode. The preview's notes say so."""

    def apply(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> Change:
        self._send(settings, planned, ctx)
        return planned.change

    def _send(
        self, settings: Mapping[str, str], planned: Planned, ctx: Ctx
    ) -> list[tuple[int, Mapping[str, str], dict[str, Any]]]:
        """Sends the planned requests once each; (status, headers, body) of each answer. A lost
        answer is "may or may not be made" (never retried)."""
        self._account(settings, ctx)
        answers = []
        for method, path, body, headers in planned.requests:
            try:
                reply = self._source.call(
                    ctx,
                    method,
                    REST + path,
                    body=body,
                    headers=headers or None,
                    once_only=True,
                    refusal=change_error,
                )
            except ConnectorError as exc:
                if exc.kind is ErrorKind.RETRYABLE:
                    raise OutcomeUnknown(str(exc), user_message=_UNKNOWN) from exc
                raise
            answers.append((reply.status, reply.headers, reply.body))
        return answers


def amount_of(value: Any, what: str) -> Decimal:
    """A budget amount as LinkedIn sends it (a decimal string); refuses anything else."""
    if not isinstance(value, str) or not CLEAN_AMOUNT.fullmatch(value):
        raise _refused(
            f"LinkedIn gave {what} as {value!r}, not a plain decimal, so the budget is not "
            "changed here. Change it in Campaign Manager."
        )
    try:
        return Decimal(value)
    except InvalidOperation as exc:  # the pattern allows no other
        raise _refused(f"LinkedIn gave {what} as {value!r}.") from exc


def budget_of(item: Mapping[str, Any], key: str) -> tuple[Decimal, str] | None:
    """The item's budget `key` as (amount, currency); None when it has none. Fails closed: one
    that is not an amount and a currency is refused, so the cap is never skipped."""
    if key not in item or item[key] is None:
        return None
    budget = item[key]
    if not isinstance(budget, Mapping) or not isinstance(budget.get("currencyCode"), str):
        raise _refused(
            f"LinkedIn gave {key} in a shape this does not read, so the budget is not changed "
            "here. Change it in Campaign Manager."
        )
    return amount_of(budget.get("amount"), key), str(budget["currencyCode"])


def judge_amount(
    before: Decimal | None, after: Decimal, named: str, currency: str, what: str
) -> bool:
    """Whether a new budget is a raise (high risk); refuses one above MAX_RAISE times the budget
    as it is now. A budget that was not set can't be raised by setting it. The one rule for
    set_daily_budget and api_call."""
    if before is None:
        return False
    if after > before * MAX_RAISE:
        raise _refused(
            f"A change here at most doubles the {what} as it is: at most "
            f"{money(before * MAX_RAISE, currency)} for the {named}, which is "
            f"{money(before, currency)} now. Raise it in steps, or make a bigger raise in "
            "Campaign Manager."
        )
    return after > before


def money_object(amount: Decimal, currency: str) -> dict[str, str]:
    """The budget as LinkedIn takes it: a decimal string with 2 decimals."""
    return {
        "amount": f"{amount.quantize(Decimal('0.01'), ROUND_HALF_UP):f}",
        "currencyCode": currency,
    }


def money(amount: Decimal, currency: str) -> str:
    return f"{amount.quantize(Decimal('0.01'), ROUND_HALF_UP):,.2f} {currency}".strip()


def named(kind: str, name: Any, item_id: Any) -> str:
    """`campaign Spring sale (123)`, `campaign 123` when it has no name."""
    text = " ".join(str(clean(str(name or ""))).split())
    return " ".join(p for p in (kind, text, f"({item_id})" if text else str(item_id)) if p)


def budget_lines(item: Mapping[str, Any], label: str, skip: Any = ()) -> list[Line]:
    """The budgets the item has now (a line each, not the ones in `skip`), shown when it is turned
    on: a status change shows what it lets spend. An item with neither (a creative) shows none."""
    lines = [
        Line(what=f"{key} of the {label} (now)", before=_shown_budget(item[key]), after="unchanged")
        for key in ("dailyBudget", "totalBudget")
        if key in item and key not in skip
    ]
    if not lines and not skip and "creative" not in label:
        lines.append(Line(what=f"Budget of the {label} (now)", before="none", after="unchanged"))
    return lines


def _shown_budget(value: Any) -> str:
    if isinstance(value, Mapping):
        return f"{value.get('amount')} {value.get('currencyCode')}"[:60]
    return "unknown"


class StatusParams(Params):
    level: Literal["campaign", "campaign_group", "creative"] = Field(
        description="What to pause or turn on."
    )
    id: str = Field(
        pattern=_CREATIVE,
        description="Its id (a creative's id may be its URN): run_report's campaign, campaign "
        "group or creative id.",
    )
    status: Literal["ACTIVE", "PAUSED"] = Field(description="The new status.")


_LEVELS = {
    "campaign": ("adCampaigns", "status", "campaign"),
    "campaign_group": ("adCampaignGroups", "status", "campaign group"),
    "creative": ("creatives", "intendedStatus", "creative"),
}


class SetStatus(_LinkedinAction[StatusParams]):
    """Pauses or turns on a campaign, a campaign group or a creative (a creative's intended
    status). Never archives or deletes."""

    name = "set_status"
    title = "Pause or turn on campaigns, campaign groups and creatives"
    params = StatusParams

    def plan(self, settings: Mapping[str, str], params: StatusParams, ctx: Ctx) -> Planned:
        granted = self._granted(settings)
        edge, key, word = _LEVELS[params.level]
        ident = (
            encoded_urn("sponsoredCreative", creative_id(params.id))
            if params.level == "creative"
            else params.id
        )
        path = f"/adAccounts/{granted}/{edge}/{ident}"
        self._account(settings, ctx)
        item = self._item(
            settings, ctx, path, f"There is no {word} {params.id} in this ad account."
        )
        label = named(word, item.get("name"), creative_id(params.id))
        now = str(item.get(key) or "")
        if now in FINAL:
            raise _refused(f"The {label} is {now.lower()}: it is not changed here.")
        if now == params.status:
            raise _refused(f"The {label} is already {now.lower()}.")
        planned = Planned(
            change=Change(
                summary=f"{'Turn on' if params.status == 'ACTIVE' else 'Pause'} the {label}.",
                lines=[
                    Line(
                        what=f"Status of the {label}",
                        before=now.lower(),
                        after=params.status.lower(),
                    )
                ],
                notes=[PREVIEW_NOTE],
            ),
            requests=[["POST", path, {"patch": {"$set": {key: params.status}}}, PARTIAL]],
        )
        if params.status == "ACTIVE":
            planned.change.lines.extend(budget_lines(item, label))
            planned = risky(planned, "Turning it on lets it serve and spend money.")
        return planned


class BudgetParams(Params):
    campaign_id: str = Field(pattern=_ID, description="The campaign's id.")
    daily_budget: Decimal = Field(
        gt=0,
        max_digits=15,
        decimal_places=2,
        description="The new daily budget in the ad account's currency, such as 80 or 80.50.",
    )


class SetDailyBudget(_LinkedinAction[BudgetParams]):
    """Sets a campaign's daily budget, at most double what it is now (LinkedIn keeps no change
    history, so raises made one after another add up). The currency stays the ad account's."""

    name = "set_daily_budget"
    title = "Set a campaign's daily budget"
    params = BudgetParams

    def plan(self, settings: Mapping[str, str], params: BudgetParams, ctx: Ctx) -> Planned:
        granted = self._granted(settings)
        account = self._account(settings, ctx)
        path = f"/adAccounts/{granted}/adCampaigns/{params.campaign_id}"
        campaign = self._item(
            settings, ctx, path, f"There is no campaign {params.campaign_id} in this ad account."
        )
        label = named("campaign", campaign.get("name"), params.campaign_id)
        if str(campaign.get("status") or "") in FINAL:
            raise _refused(
                f"The {label} is {str(campaign['status']).lower()}: it is not changed here."
            )
        currency = str(account.get("currency") or "")
        current = budget_of(campaign, "dailyBudget")
        if current is None:
            raise _refused(
                f"The {label} has no daily budget to compare with (it may run on a total "
                "budget), so it is not changed here. Change it in Campaign Manager."
            )
        before, before_currency = current
        if not currency or before_currency != currency:
            raise _refused(
                f"The {label}'s budget is in {before_currency}, not the ad account's currency "
                f"({currency or 'unknown'}), so it is not changed here."
            )
        after = params.daily_budget
        if after == before:
            raise _refused(f"The {label}'s daily budget is already {money(after, currency)}.")
        raises = judge_amount(before, after, label, currency, "daily budget")
        planned = Planned(
            change=Change(
                summary=f"Set the daily budget of the {label}.",
                lines=[
                    Line(
                        what=f"Daily budget of the {label}",
                        before=money(before, currency),
                        after=money(after, currency),
                    )
                ],
                notes=[PREVIEW_NOTE, *([RAISE_NOTE] if raises else [])],
            ),
            requests=[
                [
                    "POST",
                    path,
                    {"patch": {"$set": {"dailyBudget": money_object(after, currency)}}},
                    PARTIAL,
                ]
            ],
            state={"before": str(before)},
        )
        return risky(planned, RAISE_RISK) if raises else planned


def _refused(message: str) -> ConnectorError:
    return ConnectorError(ErrorKind.USER_ACTION, message, user_message=message)
