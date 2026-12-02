"""The changes AI clients may make in ChatGPT Ads (docs/mcp.md, section 11; owner, 2026-11-27):
turn a campaign, an ad group or an ad on or off, and set a campaign's daily or lifetime budget.
Each reads the current state from OpenAI's Ads API (v1) and plans one request, which the apply
sends once, never retried.

Facts (OpenAI's OpenAPI description, developers.openai.com/ads/openapi.json, version 2.3.0, read
2026-11-27; on 2026-11-27 a live PAUSED campaign create, a rename and an archive were applied on
the owner's test ad account, and reads of the account, campaigns, ad groups and ads ran live): a
key belongs to one ad account, which no path names, and ids are not tied to an ad account, so
every call first checks that GET /ad_account is the granted account and that GET /ad_accounts
lists only that account; `POST /{campaigns|ad_groups|ads}/{id}/activate` and `/pause` set the
status,
`POST /campaigns/{id}` updates the budget (`budget.daily_spend_limit_micros` and
`budget.lifetime_spend_limit_micros`, whole micros, at least 1,000,000); statuses are lower case
(`active`, `paused`, `archived`). There is no validate-only mode and no change history: the
preview is checked against the state read, not by OpenAI, and a raise is judged against the budget
as it is now (owner, 2026-11-27: "double the current budget"), so raises made one after another
add up. A refusal for a key that may not write is an HTTP 403."""

import contextlib
import hashlib
import json
import re
from collections.abc import Mapping
from decimal import ROUND_HALF_UP, Decimal
from typing import Any, Literal, Self

import requests
from pydantic import Field, model_validator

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
from pipelinica.connectors.openai_ads._errors import ParamsRefused, api_error, said

# An id OpenAI gives (`cmpn_...`): letters, digits, `_` and `-`, never a separator.
_ID = r"^[A-Za-z0-9_-]{1,100}$"
# The ad account's id (the connector's ACCOUNT_ID; a test keeps them equal).
_ACCOUNT = r"^adacct_[A-Za-z0-9_]+$"
MICROS = 1_000_000
BUDGET_KEYS = frozenset({"daily_spend_limit_micros", "lifetime_spend_limit_micros"})
# A new budget is at most this many times the budget as it is (owner, 2026-11-27): there is no
# change history to read the budget of 24 hours ago from, as Google Ads and Facebook Ads have.
MAX_RAISE = 2
_PATHS = {"campaign": "/campaigns", "ad_group": "/ad_groups", "ad": "/ads"}
_LEVEL_WORDS = {"campaign": "campaign", "ad_group": "ad group", "ad": "ad"}
RAISE_RISK = "A higher budget lets the campaign spend more money."
RAISE_NOTE = (
    "ChatGPT Ads keeps no change history, so this limit is on the budget as it is now: raises "
    "one after another add up."
)
PREVIEW_NOTE = (
    "ChatGPT Ads can't check a change before it is made: it may still refuse this one when it is "
    "applied, and says why."
)
NO_WRITE = (
    "This connection cannot change this ad account: ChatGPT Ads refused the change (HTTP 403). "
    "The API key may be read-only, or the account may not allow this change."
)
_UNKNOWN = (
    "ChatGPT Ads did not answer, so the change may or may not be made. Check the current state "
    "on the platform before asking again."
)


def read_error(response: requests.Response) -> ConnectorError | None:
    """A refused read: a login, quota or passing failure as any call's (`api_error`); else
    OpenAI's own reason."""
    error = api_error(response)
    if isinstance(error, ParamsRefused):
        return ConnectorError(
            ErrorKind.USER_ACTION,
            str(error),
            user_message=f"ChatGPT Ads refused the read: {error.message}",
        )
    return error


def change_error(response: requests.Response) -> ConnectorError | None:
    """A refused change: a login, quota or passing failure as any call's; a 403 as "this
    connection cannot change this account"; any other refusal in OpenAI's own words."""
    error = api_error(response)
    status = response.status_code
    if (
        error is None
        or status == 401
        or error.kind in (ErrorKind.RATE_LIMITED, ErrorKind.RETRYABLE)
    ):
        return error
    reason = said(response)
    if status == 403:
        return ConnectorError(
            ErrorKind.USER_ACTION, str(error), user_message=f"{NO_WRITE} It said: {reason}"
        )
    if status < 500:
        return ConnectorError(
            ErrorKind.USER_ACTION,
            str(error),
            user_message=f"ChatGPT Ads refused the change: {reason}",
        )
    return error


class _Scoped:
    """Reads for the ad account the key belongs to, through the source's own calls (its key,
    headers and errors)."""

    def __init__(self, source: Any) -> None:
        self._source = source  # OpenaiAdsSource (connector.py imports this module)

    def _account(self, settings: Mapping[str, str], ctx: Ctx) -> dict[str, Any]:
        """The ad account of the key, which must be the granted one (never the client's pick)."""
        granted = str(settings.get("account_id") or "")
        if not re.fullmatch(_ACCOUNT, granted):
            raise _refused("account_id is the ad account's id (adacct_...): use list_options.")
        account = self._source._call(ctx, "GET", "/ad_account", refusal=read_error)
        if str(account.get("id")) != granted:
            raise _refused(
                "The API key of this connection belongs to another ad account than the granted "
                "one, so nothing is sent."
            )
        if getattr(ctx, "_openai_one_account", None) != granted:
            listed = self._source._call(ctx, "GET", "/ad_accounts", refusal=read_error)
            rows = listed.get("data")
            ids = (
                [str(r.get("id")) for r in rows if isinstance(r, Mapping)]
                if isinstance(rows, list)
                else []
            )
            if ids != [granted] or listed.get("has_more"):
                raise _refused(
                    "The API key of this connection reaches more ad accounts than the granted "
                    "one (or ChatGPT Ads did not list them), and ids of campaigns, ad groups and "
                    "ads are not tied to an ad account, so nothing is sent. Use a key of this "
                    "ad account alone."
                )
            with contextlib.suppress(AttributeError):
                ctx._openai_one_account = granted  # type: ignore[attr-defined]
        return account  # type: ignore[no-any-return]

    def _item(self, settings: Mapping[str, str], ctx: Ctx, path: str, gone: str) -> dict[str, Any]:
        """One item by its path. An id OpenAI calls not found is `gone`, in plain words."""
        self._account(settings, ctx)
        try:
            return self._source._call(ctx, "GET", path, refusal=read_error)  # type: ignore[no-any-return]
        except ConnectorError as exc:
            if " HTTP 404:" in str(exc):
                raise _refused(gone) from exc
            raise


class _OpenaiAction[P: Params](_Scoped, Action[P]):
    """Sends through the source's own calls, only for the ad account the key belongs to."""

    def check(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> None:
        """Nothing to ask: ChatGPT Ads has no validate-only mode. The preview's notes say so."""

    def apply(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> Change:
        self._send(settings, planned, ctx)
        return planned.change

    def _send(
        self,
        settings: Mapping[str, str],
        planned: Planned,
        ctx: Ctx,
        *,
        creates: frozenset[tuple[str, str]] = frozenset(),
    ) -> list[dict[str, Any]]:
        """Sends the planned requests once each; the answers. A lost answer is "may or may not
        be made" (never retried). A create carries an Idempotency-Key that is the same for the
        same plan, so a repeated apply of it can't make a second one."""
        account = self._account(settings, ctx)
        answers = []
        for n, (method, path, body) in enumerate(planned.requests):
            try:
                answer = self._source._call(
                    ctx,
                    method,
                    path,
                    body=body,
                    once_only=True,
                    idempotency_key=(
                        _key(account.get("id"), n, method, path, body)
                        if (method, path) in creates
                        else None
                    ),
                    refusal=change_error,
                )
            except ConnectorError as exc:
                if exc.kind is ErrorKind.RETRYABLE:
                    raise OutcomeUnknown(str(exc), user_message=_UNKNOWN) from exc
                raise
            answers.append(answer)
        return answers


def _key(account: Any, n: int, method: str, path: str, body: Any) -> str:
    """A stable Idempotency-Key for one request of a plan: a hash of the ad account, the
    request's place in the plan, its method, path and body (the MCP's change id covers the same
    request and state, so one change keeps one key)."""
    text = json.dumps([account, n, method, path, body], sort_keys=True, separators=(",", ":"))
    return "pipelinica-" + hashlib.sha256(text.encode()).hexdigest()


def micros_of(amount: Decimal) -> int:
    """An amount in the account's currency as whole micros; refuses less than 1."""
    micros = int((amount * MICROS).to_integral_value(ROUND_HALF_UP))
    if micros < MICROS:
        raise _refused("A budget is at least 1.00 in the account's currency.")
    return micros


def read_limits(campaign: Mapping[str, Any]) -> dict[str, int | None]:
    """The campaign's budget limits as whole micros (None = not set). Fails closed: no budget
    object (or one with neither limit key), or a limit that is not a whole number, is refused, so
    the cap is never skipped."""
    budget = campaign.get("budget")
    if not isinstance(budget, Mapping) or not any(k in budget for k in BUDGET_KEYS):
        raise _refused(
            "ChatGPT Ads gave this campaign no budget to compare with, so the budget is not "
            "changed here. Change it in ChatGPT Ads Manager."
        )
    limits: dict[str, int | None] = {}
    for key in BUDGET_KEYS:
        value = budget.get(key)
        if value is None:
            limits[key] = None
            continue
        try:
            number = Decimal(str(value)) if not isinstance(value, bool) else None
        except ArithmeticError:
            number = None
        if number is None or not number.is_finite() or number != number.to_integral_value():
            raise _refused(
                f"ChatGPT Ads gave {key} as {value!r}, not a whole number, so the budget is not "
                "changed here."
            )
        limits[key] = int(number)
    return limits


def judge_budget(before: Any, after: int, named: str, currency: str, what: str) -> bool:
    """Whether a new budget is a raise (high risk); refuses one above MAX_RAISE times the budget
    as it is now. A limit that was not set can't be raised by setting it. The one rule for
    set_daily_budget and api_call."""
    if not isinstance(before, int) or isinstance(before, bool):
        return False
    if after > before * MAX_RAISE:
        raise _refused(
            f"A change here at most doubles the {what} as it is: at most "
            f"{money(before * MAX_RAISE, currency)} for the {named}, which is "
            f"{money(before, currency)} now. Raise it in steps, or make a bigger raise in "
            "ChatGPT Ads Manager."
        )
    return after > before


class StatusParams(Params):
    level: Literal["campaign", "ad_group", "ad"] = Field(description="What to pause or turn on.")
    id: str = Field(
        pattern=_ID,
        description="Its id: run_report's campaign_id, ad_group_id or ad_id.",
    )
    status: Literal["ACTIVE", "PAUSED"] = Field(description="The new status.")


class SetStatus(_OpenaiAction[StatusParams]):
    """Pauses or turns on a campaign, an ad group or an ad. Never archives."""

    name = "set_status"
    title = "Pause or turn on campaigns, ad groups and ads"
    params = StatusParams

    def plan(self, settings: Mapping[str, str], params: StatusParams, ctx: Ctx) -> Planned:
        base = f"{_PATHS[params.level]}/{params.id}"
        word = _LEVEL_WORDS[params.level]
        item = self._item(
            settings, ctx, base, f"There is no {word} {params.id} in this ad account."
        )
        named = _named(word, item.get("name"), params.id)
        now = str(item.get("status") or "").lower()
        wanted = params.status.lower()
        if now == "archived":
            raise _refused(f"The {named} is archived: ChatGPT Ads doesn't let it be changed.")
        if now == wanted:
            raise _refused(f"The {named} is already {wanted}.")
        verb = "activate" if wanted == "active" else "pause"
        planned = Planned(
            change=Change(
                summary=f"{'Turn on' if wanted == 'active' else 'Pause'} the {named}.",
                lines=[Line(what=f"Status of the {named}", before=now, after=wanted)],
                notes=[PREVIEW_NOTE],
            ),
            requests=[["POST", f"{base}/{verb}", None]],
        )
        if wanted == "active":
            planned = risky(planned, "Turning it on lets it serve and spend money.")
        return planned


class BudgetParams(Params):
    campaign_id: str = Field(pattern=_ID, description="The campaign's id.")
    daily_budget: Decimal | None = Field(
        default=None,
        gt=0,
        max_digits=15,
        decimal_places=2,
        description="The new daily budget in the account's currency, such as 80 or 80.50.",
    )
    lifetime_budget: Decimal | None = Field(
        default=None,
        gt=0,
        max_digits=15,
        decimal_places=2,
        description="The new lifetime budget in the account's currency.",
    )

    @model_validator(mode="after")
    def _one_at_least(self) -> Self:
        if self.daily_budget is None and self.lifetime_budget is None:
            raise ValueError("give daily_budget, lifetime_budget or both")
        return self


class SetDailyBudget(_OpenaiAction[BudgetParams]):
    """Sets a campaign's daily budget, its lifetime budget, or both, at most double what each is
    now (ChatGPT Ads keeps no change history, so raises made one after another add up)."""

    name = "set_daily_budget"
    title = "Set a campaign's daily or lifetime budget"
    params = BudgetParams

    def plan(self, settings: Mapping[str, str], params: BudgetParams, ctx: Ctx) -> Planned:
        campaign = self._item(
            settings,
            ctx,
            f"/campaigns/{params.campaign_id}",
            f"There is no campaign {params.campaign_id} in this ad account.",
        )
        named = _named("campaign", campaign.get("name"), params.campaign_id)
        if str(campaign.get("status") or "").lower() == "archived":
            raise _refused(f"The {named} is archived: ChatGPT Ads doesn't let it be changed.")
        currency = str(self._account(settings, ctx).get("currency_code") or "")
        current = read_limits(campaign)
        sent = {k: v for k, v in current.items() if v is not None}
        lines, whats, raises = [], [], False
        for key, what, asked in (
            ("daily_spend_limit_micros", "daily budget", params.daily_budget),
            ("lifetime_spend_limit_micros", "lifetime budget", params.lifetime_budget),
        ):
            if asked is None:
                continue
            after = micros_of(asked)
            before = current.get(key)
            if before == after:
                raise _refused(f"The {named}'s {what} is already {money(after, currency)}.")
            raises |= judge_budget(before, after, named, currency, what)
            if before is None and any(v is not None for v in current.values()):
                raises = True  # a limit the campaign has not got, set beside another one
            sent[key] = after
            whats.append(what)
            lines.append(
                Line(
                    what=f"{what.capitalize()} of the {named}",
                    before=money(before, currency) if isinstance(before, int) else "none",
                    after=money(after, currency),
                )
            )
        planned = Planned(
            change=Change(
                summary=f"Set the {' and '.join(whats)} of the {named}.",
                lines=lines,
                notes=[PREVIEW_NOTE, *([RAISE_NOTE] if raises else [])],
            ),
            requests=[["POST", f"/campaigns/{params.campaign_id}", {"budget": sent}]],
            state={"before": {k: current.get(k) for k in sorted(BUDGET_KEYS)}},
        )
        return risky(planned, RAISE_RISK) if raises else planned


def _named(kind: str, name: Any, item_id: Any) -> str:
    """`campaign Spring sale (cmpn_1)`, `ad cmpn_1` when it has no name."""
    text = " ".join(str(name or "").split())
    return " ".join(p for p in (kind, text, f"({item_id})" if text else str(item_id)) if p)


def money(micros: int, currency: str) -> str:
    amount = (Decimal(micros) / MICROS).quantize(Decimal("0.01"), ROUND_HALF_UP)
    return f"{amount:,.2f} {currency}".strip()


def _refused(message: str) -> ConnectorError:
    return ConnectorError(ErrorKind.USER_ACTION, message, user_message=message)
