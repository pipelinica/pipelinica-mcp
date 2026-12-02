"""The changes AI clients may make in Microsoft Advertising (docs/mcp.md, section 11; owner,
2026-11-27): pause or enable a campaign, an ad group or an ad; set a campaign's daily budget; add
negative keywords to a campaign or an ad group. Each reads the current state from the Campaign
Management REST API (v13) and plans one request, which the apply sends once, never retried.

Facts (Microsoft Advertising API reference and its REST SDK, read 2026-11-27; reads confirmed on
staging's connection, whose one account has no campaigns, so a campaign's own answer is the SDK's
shape, not yet seen): ids are strings of digits; `PUT /Campaigns`, `/AdGroups`, `/Ads`, `/Budgets`
update, `POST /EntityNegativeKeywords` adds, and the answer's `PartialErrors` (also on a 200) say
what was refused. There is no validate-only mode and no change history: the preview is checked
against the state read, not by Microsoft, and a raise is judged against the budget as it is now
(owner, 2026-11-27: "double the current budget"), so raises made one after another add up. A
campaign's status is Active or Paused (BudgetPaused, BudgetAndManualPaused and Suspended are the
service's), an ad group's also Expired (read-only), an ad's also Inactive (in editorial review,
read-only); a campaign `BudgetId` above zero means a shared budget, set through `/Budgets`.
`CampaignType` of the campaign query is a comma-separated string (a space or a list answer
"NullRequest")."""

import re
from collections.abc import Mapping
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Literal, Self

import requests
from pydantic import Field, field_validator, model_validator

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
from pipelinica.connectors.microsoft_ads._errors import api_error, faults

CAMPAIGN_URL = "https://campaign.api.bingads.microsoft.com/CampaignManagement/v13"
CUSTOMER_URL = "https://clientcenter.api.bingads.microsoft.com/CustomerManagement/v13"
# A new daily budget is at most this many times the budget as it is (owner, 2026-11-27): there is
# no change history to read the budget of 24 hours ago from, as Google Ads and Facebook Ads have.
MAX_RAISE = 2
# Negative keywords one change adds, and a keyword's text (Microsoft: at most 100 characters).
MAX_KEYWORDS = 50
KEYWORD_CHARS = 100
_BAD_CHARS = frozenset('[]"')
# An id: ASCII digits, no leading zero (review 2026-11-27, round 2: `\d` also takes other
# scripts' digits, and "0123" would be another spelling of account 123).
_ID = r"^[1-9][0-9]{0,19}$"
# Accounts whose customer one action keeps (a fact of the account, never the client's).
MAX_CACHED = 1000
_CAMPAIGN_TYPES = (
    "Search,Shopping,DynamicSearchAds,Audience,Hotel,PerformanceMax,App,ObjectiveBased"
)
_AD_TYPES = [
    "Text", "Image", "Product", "AppInstall", "ExpandedText", "DynamicSearch", "ResponsiveAd",
    "ResponsiveSearch", "Hotel",
]  # fmt: skip
_LEVEL_WORDS = {"campaign": "campaign", "ad_group": "ad group", "ad": "ad"}
_WORDS = {"Active": "Active", "Paused": "Paused"}
# Service codes of an id that names nothing (CampaignServiceInvalidCampaignId, ...AdGroupId,
# ...AdId): read as "not found".
_NOT_FOUND = frozenset({1100, 1201, 1300})
RAISE_RISK = "A higher budget lets the campaign spend more money."
RAISE_NOTE = (
    "Microsoft Advertising keeps no change history, so this limit is on the budget as it is now: "
    "raises one after another add up."
)
_PREVIEW_NOTE = (
    "Microsoft Advertising can't check a change before it is made: it may still refuse this one "
    "when it is applied, and says why."
)
_UNKNOWN = (
    "Microsoft Advertising did not answer, so the change may or may not be made. Check the "
    "current state (run_report) before asking again."
)


def change_error(response: requests.Response) -> ConnectorError:
    """A refused change: a login, quota or passing failure as any call's (`api_error`); else
    Microsoft's own reason."""
    error = api_error(response)
    try:
        body = response.json()
    except ValueError:
        body = None
    said = [str(item.get("Message") or "") for item in faults(body)]
    if error.kind is ErrorKind.BUG and any(said):
        return ConnectorError(
            ErrorKind.USER_ACTION,
            str(error),
            user_message="Microsoft Advertising refused the change: " + " ".join(said),
        )
    return error


def refused_by(answer: Mapping[str, Any]) -> ConnectorError | None:
    """The error of an answer whose `PartialErrors` (or nested ones) name a refused item."""
    items = list(answer.get("PartialErrors") or [])
    for nested in answer.get("NestedPartialErrors") or []:
        if isinstance(nested, Mapping):  # a collection: its own error, then its items
            items += [nested, *(nested.get("BatchErrors") or [])]
    items = [item for item in items if isinstance(item, Mapping)]
    if not items:
        return None
    messages = [str(item.get("Message") or item.get("ErrorCode") or "") for item in items]
    said = " ".join(m for m in messages if m)
    named = [str(item.get("ErrorCode") or item.get("Code") or "") for item in items]
    codes = ", ".join(c for c in named if c)
    return ConnectorError(
        ErrorKind.USER_ACTION,
        f"Microsoft Advertising refused the change: {codes}",
        user_message=f"Microsoft Advertising refused the change: {said}".strip(),
    )


class _Scoped:
    """The granted account and its customer, the customer found by Microsoft, never taken from
    the client: the settings' customer_id is only checked against it."""

    def __init__(self, source: Any) -> None:
        self._source = source  # MicrosoftAdsSource (connector.py imports this module)
        # Account id -> its customer (GetAccount's ParentCustomerId), a fact of the account.
        self._customers: dict[str, str] = {}

    def _target(self, settings: Mapping[str, str], ctx: Ctx) -> tuple[str, str]:
        """The account's id and its customer's, digits. A settings customer_id other than the
        account's own customer is refused."""
        account = _account_of(settings)
        given = str(settings.get("customer_id") or "")
        if given and not re.fullmatch(_ID, given):
            raise _refused("account_id (and customer_id) are digits: use list_options.")
        customer = self._customers.get(account)
        if customer is None:
            answer = self._source._api(ctx).post(
                f"{CUSTOMER_URL}/Account/Query", {"AccountId": account}, account_id=account
            )
            found = answer.get("Account")
            customer = str(found.get("ParentCustomerId") or "") if isinstance(found, dict) else ""
            if not re.fullmatch(_ID, customer):
                raise _refused(
                    f"Microsoft Advertising did not say which customer account {account} belongs "
                    "to, so nothing is sent."
                )
            if len(self._customers) >= MAX_CACHED:
                self._customers.clear()
            self._customers[account] = customer
        if given and given != customer:
            raise _refused(
                f"customer_id {given} is not the customer of account {account}: use the "
                "settings list_options gives."
            )
        return account, customer


class _MicrosoftAction[P: Params](_Scoped, Action[P]):
    """Reads and sends through the source's own calls (its login, headers and errors)."""

    def check(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> None:
        """Nothing to ask: Microsoft Advertising has no validate-only mode. The preview's notes
        say so."""

    def apply(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> Change:
        for answer in self._send(settings, planned, ctx):
            if (found := refused_by(answer)) is not None:
                raise found
        return planned.change

    def _send(
        self, settings: Mapping[str, str], planned: Planned, ctx: Ctx
    ) -> list[dict[str, Any]]:
        """Sends the planned requests once each; the answers. A lost answer is "may or may not
        be made" (never retried); the answers' own refusals are the caller's."""
        account, customer = self._target(settings, ctx)
        api = self._source._api(ctx)
        answers = []
        for method, path, body in planned.requests:
            try:
                answer = api.post(
                    f"{CAMPAIGN_URL}/{path}",
                    body,
                    customer_id=customer,
                    account_id=account,
                    method=method,
                    once_only=True,
                    refusal=change_error,
                )
            except ConnectorError as exc:
                if exc.kind is ErrorKind.RETRYABLE:
                    raise OutcomeUnknown(str(exc), user_message=_UNKNOWN) from exc
                raise
            answers.append(answer)
        return answers

    def _read(
        self,
        settings: Mapping[str, str],
        ctx: Ctx,
        path: str,
        body: Mapping[str, Any],
        key: str,
        *,
        gone: str,
        base: str = CAMPAIGN_URL,
    ) -> list[dict[str, Any]]:
        """One query's items. An id Microsoft calls invalid is `gone`, in plain words."""
        account, customer = self._target(settings, ctx)
        try:
            answer = self._source._api(ctx).post(
                f"{base}/{path}", body, customer_id=customer, account_id=account
            )
        except ConnectorError as exc:
            if _code_of(exc) in _NOT_FOUND:
                raise _refused(gone) from exc
            raise
        items = answer.get(key) or []
        return [item for item in items if isinstance(item, dict)]

    def _campaign(self, settings: Mapping[str, str], campaign_id: str, ctx: Ctx) -> dict[str, Any]:
        account = _account_of(settings)
        found = self._read(
            settings,
            ctx,
            "Campaigns/QueryByAccountId",
            {"AccountId": account, "CampaignType": _CAMPAIGN_TYPES},
            "Campaigns",
            gone=f"There is no campaign {campaign_id} in this account.",
        )
        for campaign in found:
            if str(campaign.get("Id")) == campaign_id:
                return campaign
        raise _refused(f"There is no campaign {campaign_id} in this account.")

    def _currency(self, settings: Mapping[str, str], ctx: Ctx) -> str:
        account, customer = self._target(settings, ctx)
        answer = self._source._api(ctx).post(
            f"{CUSTOMER_URL}/Account/Query",
            {"AccountId": account},
            customer_id=customer,
            account_id=account,
        )
        return str((answer.get("Account") or {}).get("CurrencyCode") or "")


def judge_budget(before: Decimal, after: Decimal, named: str, currency: str) -> bool:
    """Whether a new daily budget is a raise (high risk); refuses one above MAX_RAISE times the
    budget as it is now. The one rule for set_daily_budget and api_call."""
    if after > before * MAX_RAISE:
        raise _refused(
            f"A change here at most doubles the daily budget as it is: at most "
            f"{_money(before * MAX_RAISE, currency)} for the {named}, which is "
            f"{_money(before, currency)} now. Raise it in steps, or make a bigger raise in "
            "Microsoft Advertising."
        )
    return after > before


class StatusParams(Params):
    level: Literal["campaign", "ad_group", "ad"] = Field(description="What to pause or enable.")
    id: str = Field(
        pattern=_ID,
        description="Its id (digits): run_report's campaign_id, ad_group_id or ad_id.",
    )
    campaign_id: str | None = Field(
        default=None, pattern=_ID, description="For an ad group: its campaign's id."
    )
    ad_group_id: str | None = Field(
        default=None, pattern=_ID, description="For an ad: its ad group's id."
    )
    status: Literal["ACTIVE", "PAUSED"] = Field(description="The new status.")

    @model_validator(mode="after")
    def _its_parent(self) -> Self:
        if self.level == "ad_group" and not self.campaign_id:
            raise ValueError("an ad group needs its campaign_id")
        if self.level == "ad" and not self.ad_group_id:
            raise ValueError("an ad needs its ad_group_id")
        return self


class SetStatus(_MicrosoftAction[StatusParams]):
    """Pauses or enables a campaign, an ad group or an ad. Never deletes."""

    name = "set_status"
    title = "Pause or enable campaigns, ad groups and ads"
    params = StatusParams

    def plan(self, settings: Mapping[str, str], params: StatusParams, ctx: Ctx) -> Planned:
        account = _account_of(settings)
        level, wanted = params.level, "Active" if params.status == "ACTIVE" else "Paused"
        parent: dict[str, Any] = {}
        if level == "campaign":
            item = self._campaign(settings, params.id, ctx)
            request = _put(
                "Campaigns",
                {"AccountId": account, "Campaigns": [{"Id": params.id, "Status": wanted}]},
            )
        elif level == "ad_group":
            groups = self._read(
                settings,
                ctx,
                "AdGroups/QueryByCampaignId",
                {"CampaignId": params.campaign_id},
                "AdGroups",
                gone=f"There is no campaign {params.campaign_id} in this account.",
            )
            item = _find(groups, params.id, "ad group")
            parent = self._campaign(settings, str(params.campaign_id), ctx)
            request = _put(
                "AdGroups",
                {
                    "CampaignId": params.campaign_id,
                    "AdGroups": [{"Id": params.id, "Status": wanted}],
                },
            )
        else:
            ads = self._read(
                settings,
                ctx,
                "Ads/QueryByAdGroupId",
                {"AdGroupId": params.ad_group_id, "AdTypes": _AD_TYPES},
                "Ads",
                gone=f"There is no ad group {params.ad_group_id} in this account.",
            )
            item = _find(ads, params.id, "ad")
            request = _put(
                "Ads",
                {
                    "AdGroupId": params.ad_group_id,
                    "Ads": [{"Id": params.id, "Type": item.get("Type"), "Status": wanted}],
                },
            )
        named = _named(_LEVEL_WORDS[level], item.get("Name") or item.get("Title"), params.id)
        now = str(item.get("Status") or "")
        if now in ("Deleted", "Expired", "Inactive", "Suspended"):
            raise _refused(
                f"The {named} is {_STATUS_STATE.get(now, now.lower())}: Microsoft Advertising "
                "doesn't let it be paused or enabled."
            )
        if _same(now, wanted):
            raise _refused(f"The {named} is already {wanted.lower()}.")
        notes = [_PREVIEW_NOTE]
        if wanted == "Active":
            if now == "BudgetPaused":
                notes.append(
                    "It was paused because its budget ran out: it pauses again until the budget "
                    "is raised."
                )
            if parent.get("Status") in ("Paused", "BudgetPaused", "BudgetAndManualPaused"):
                notes.append(f"Its campaign {parent.get('Name') or ''} is paused, so it won't run.")
        verb = "Enable" if wanted == "Active" else "Pause"
        planned = Planned(
            change=Change(
                summary=f"{verb} the {named}.",
                lines=[
                    Line(
                        what=f"Status of the {named}",
                        before=_shown_status(now),
                        after=wanted,
                    )
                ],
                notes=[" ".join(n.split()) for n in notes],
            ),
            requests=[request],
        )
        if wanted == "Active":
            planned = risky(planned, "Enabling it lets it serve and spend money.")
        return planned


class BudgetParams(Params):
    campaign_id: str = Field(pattern=_ID, description="The campaign's id (digits).")
    daily_budget: Decimal = Field(
        gt=0,
        max_digits=15,
        decimal_places=2,
        description="The new daily budget in the account's currency, such as 80 or 80.50.",
    )


class SetDailyBudget(_MicrosoftAction[BudgetParams]):
    """Sets a campaign's daily budget, at most double what it is now (Microsoft Advertising keeps
    no change history, so raises made one after another add up). A budget shared by several
    campaigns is theirs together: the preview says how many."""

    name = "set_daily_budget"
    title = "Set a campaign's daily budget"
    params = BudgetParams

    def plan(self, settings: Mapping[str, str], params: BudgetParams, ctx: Ctx) -> Planned:
        campaign = self._campaign(settings, params.campaign_id, ctx)
        named = _named("campaign", campaign.get("Name"), params.campaign_id)
        if campaign.get("ExperimentId"):
            raise _refused(
                f"The {named} is an experiment: its budget is its base campaign's, change that."
            )
        account = _account_of(settings)
        shared = str(campaign.get("BudgetId") or "")
        notes = [_PREVIEW_NOTE]
        sharing = shared not in ("", "0")
        if sharing:
            found = self._read(
                settings,
                ctx,
                "Budgets/QueryByIds",
                {"BudgetIds": [shared]},
                "Budgets",
                gone=f"The shared budget of the {named} is not found.",
            )
            budget = found[0] if found else {}
            before_amount = budget.get("Amount")
            count = int(budget.get("AssociationCount") or 0)
            if count > 1:
                notes.append(
                    f"This budget is shared by {count} campaigns: the new amount is their daily "
                    "budget together."
                )
            elif count != 1:  # not given: a shared budget until Microsoft says it is one campaign's
                notes.append(
                    "This budget is shared, and Microsoft Advertising did not say by how many "
                    "campaigns: the new amount is their daily budget together."
                )
            state: Any = {"budget": shared, "shared_by": count}
        else:
            before_amount = campaign.get("DailyBudget")
            state = {"budget": "own"}
        if before_amount is None:
            raise _refused(f"The {named} has no daily budget to set.")
        before = Decimal(str(before_amount)).quantize(Decimal("0.01"), ROUND_HALF_UP)
        after = params.daily_budget.quantize(Decimal("0.01"), ROUND_HALF_UP)
        if after == before:
            currency = self._currency(settings, ctx)
            raise _refused(f"The {named}'s daily budget is already {_money(before, currency)}.")
        currency = self._currency(settings, ctx)
        if judge_budget(before, after, named, currency):
            notes.append(RAISE_NOTE)
        if sharing:
            request = _put("Budgets", {"Budgets": [{"Id": shared, "Amount": float(after)}]})
        else:
            request = _put(
                "Campaigns",
                {
                    "AccountId": account,
                    "Campaigns": [{"Id": params.campaign_id, "DailyBudget": float(after)}],
                },
            )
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
            requests=[request],
            state=state | {"before": str(before)},
        )
        if after > before:
            planned = risky(planned, RAISE_RISK)
        return planned


class Keyword(Params):
    text: str = Field(description="The words alone, without brackets or quotes.")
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
        if bad := sorted({c for c in text if c in _BAD_CHARS}):
            raise ValueError(
                "write the words alone (match_type says exact or phrase); not " + ", ".join(bad)
            )
        return text


class NegativeParams(Params):
    campaign_id: str | None = Field(
        default=None, pattern=_ID, description="The campaign to add them to."
    )
    ad_group_id: str | None = Field(
        default=None,
        pattern=_ID,
        description="Or the ad group to add them to (with its campaign_id).",
    )
    keywords: list[Keyword] = Field(
        min_length=1, max_length=MAX_KEYWORDS, description="The negative keywords."
    )

    @model_validator(mode="after")
    def _one_place(self) -> Self:
        if self.campaign_id is None:
            raise ValueError("give the campaign_id (and the ad_group_id for an ad group)")
        return self


class AddNegativeKeywords(_MicrosoftAction[NegativeParams]):
    """Adds negative keywords to a campaign, or to one of its ad groups, so its ads don't show for
    those searches. One already there is left out."""

    name = "add_negative_keywords"
    title = "Add negative keywords"
    params = NegativeParams

    def plan(self, settings: Mapping[str, str], params: NegativeParams, ctx: Ctx) -> Planned:
        campaign_id = str(params.campaign_id)
        if params.ad_group_id is None:
            level, item_id = "campaign", campaign_id
            item = self._campaign(settings, campaign_id, ctx)
            entity, parent = "Campaign", None
        else:
            level, item_id = "ad_group", params.ad_group_id
            self._campaign(settings, campaign_id, ctx)  # the parent is the account's, too
            groups = self._read(
                settings,
                ctx,
                "AdGroups/QueryByCampaignId",
                {"CampaignId": campaign_id},
                "AdGroups",
                gone=f"There is no campaign {campaign_id} in this account.",
            )
            item = _find(groups, item_id, "ad group")
            entity, parent = "AdGroup", campaign_id
        named = _named(_LEVEL_WORDS[level], item.get("Name"), item_id)
        if item.get("Status") == "Deleted":
            raise _refused(f"The {named} is deleted.")
        asked = {"EntityType": entity, "EntityIds": [item_id]}
        if parent:
            asked["ParentEntityId"] = parent
        existing = self._read(
            settings,
            ctx,
            "NegativeKeywords/QueryByEntityIds",
            asked,
            "EntityNegativeKeywords",
            gone=f"There is no {_LEVEL_WORDS[level]} {item_id} in this account.",
        )
        have = {
            (str(kw.get("Text") or "").casefold(), str(kw.get("MatchType") or "").upper())
            for each in existing
            for kw in each.get("NegativeKeywords") or []
            if isinstance(kw, Mapping)
        }
        added: list[Keyword] = []
        already: list[Keyword] = []
        seen: set[tuple[str, str]] = set()
        for keyword in params.keywords:
            pair = (keyword.text.casefold(), keyword.match_type)
            if pair in seen:  # asked twice: once is enough
                continue
            seen.add(pair)
            (already if pair in have else added).append(keyword)
        if not added:
            raise _refused(f"Every keyword is already negative in the {named}.")
        notes = [_PREVIEW_NOTE]
        if already:
            notes.append(f"Already negative, left out: {', '.join(_shown(k) for k in already)}.")
        body = {
            "EntityNegativeKeywords": [
                {
                    "EntityId": item_id,
                    "EntityType": entity,
                    "NegativeKeywords": [
                        {
                            "Type": "NegativeKeyword",
                            "Text": kw.text,
                            "MatchType": kw.match_type.capitalize(),
                        }
                        for kw in added
                    ],
                }
            ]
        }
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
            requests=[["POST", "EntityNegativeKeywords", body]],
        )

    def apply(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> Change:
        """Keywords are added one by one: an answer can refuse some and add the rest, which the
        change then says (a refusal of all, or of the whole request, is a refusal)."""
        (answer,) = self._send(settings, planned, ctx)
        if not answer.get("PartialErrors"):
            items = [
                item
                for each in answer.get("NestedPartialErrors") or []
                if isinstance(each, Mapping)
                for item in each.get("BatchErrors") or []
                if isinstance(item, Mapping) and item.get("Index") is not None
            ]
            lines = planned.change.lines
            failed = {int(i["Index"]): i for i in items if 0 <= int(i["Index"]) < len(lines)}
            if failed and len(failed) < len(lines):
                refused = [
                    f"{lines[n].after} ({failed[n].get('Message') or failed[n].get('ErrorCode')})"
                    for n in sorted(failed)
                ]
                added = [line for n, line in enumerate(lines) if n not in failed]
                what = planned.change.lines[0].what.removeprefix("Negative keyword in the ")
                return Change(
                    summary=f"Added {len(added)} of {len(lines)} negative keywords to the {what}.",
                    lines=added,
                    notes=[
                        *planned.change.notes,
                        f"Microsoft Advertising refused: {', '.join(refused)}.",
                    ],
                )
        if (found := refused_by(answer)) is not None:
            raise found
        return planned.change


_STATUS_STATE = {
    "Inactive": "in editorial review (or failed it)",
    "Expired": "expired",
    "Deleted": "deleted",
    "Suspended": "suspended by Microsoft Advertising",
}


def _same(now: str, wanted: str) -> bool:
    """A campaign paused by the person or by the budget too is paused."""
    if wanted == "Active":
        return now == "Active"
    return now in ("Paused", "BudgetAndManualPaused")


def _shown_status(now: str) -> str:
    return {"BudgetPaused": "Paused (budget used up)", "BudgetAndManualPaused": "Paused"}.get(
        now, now
    )


def _put(path: str, body: Mapping[str, Any]) -> list[Any]:
    return ["PUT", path, dict(body)]


def _find(items: list[dict[str, Any]], item_id: str, kind: str) -> dict[str, Any]:
    for item in items:
        if str(item.get("Id")) == item_id:
            return item
    raise _refused(f"There is no {kind} {item_id} in this account.")


def _account_of(settings: Mapping[str, str]) -> str:
    """The granted account's id, digits, as list_options gives it."""
    account = str(settings.get("account_id") or "")
    if not re.fullmatch(_ID, account):
        raise _refused("account_id (and customer_id) are digits: use list_options.")
    return account


def _refused(message: str) -> ConnectorError:
    return ConnectorError(ErrorKind.USER_ACTION, message, user_message=message)


def _code_of(exc: ConnectorError) -> int | None:
    found = re.search(r"API \d+: (\d+) ", str(exc))
    return int(found[1]) if found else None


def _named(kind: str, name: Any, item_id: Any) -> str:
    """`campaign Spring sale (123)`, `ad 456` when it has no name."""
    text = " ".join(str(name or "").split())
    return " ".join(p for p in (kind, text, f"({item_id})" if text else str(item_id)) if p)


def _money(amount: Decimal, currency: str) -> str:
    return f"{amount.quantize(Decimal('0.01'), ROUND_HALF_UP):,.2f} {currency}".strip()


def _shown(keyword: Keyword) -> str:
    """Microsoft Advertising's notation: [exact], "phrase", broad."""
    if keyword.match_type == "EXACT":
        return f"[{keyword.text}]"
    if keyword.match_type == "PHRASE":
        return f'"{keyword.text}"'
    return keyword.text
