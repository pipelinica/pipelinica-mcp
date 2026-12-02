"""The changes AI clients may make in RTB House (docs/mcp.md, section 11; owner, 2026-11-27): turn
the granted advertiser, or one of its campaigns, on or off. Each reads the current state from the
Client's panel API (v5) and plans one request, which the apply sends once, never retried.

Facts (RTB House's public OpenAPI file, read 2026-11-27): `PUT /advertisers/{hash}/status` and
`PUT /advertisers/{hash}/campaigns/{campaignHash}/status` take `{"isActive": true|false}`; true
makes the status ACTIVE, false PAUSED. There is no validate-only mode and no change history, so
the preview is checked against the state read, not by RTB House.

NOT RUN AGAINST A LIVE RTB HOUSE ACCOUNT (owner, 2026-11-27: the writes ship without a live test
until the owner's own RTB House account is verified; every login stored today is a customer's).
They are tested on simulated answers only.

Scope: a login reaches every advertiser its panel user sees, so before every call the granted
advertiser must be one that the login's own `GET /advertisers` lists, and the path always names it
(the client never names an advertiser). Every change is high risk, the owner's rule until a test
advertiser exists: turning on spends money, pausing the advertiser stops all delivery, and pausing
a campaign is confirmed too."""

import re
from collections.abc import Mapping
from typing import Any, Literal

import requests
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
from pipelinica.connectors.rtb_house._errors import ParamsRefused, api_error

# The advertiser's hash (the connector's `advertiser_id`; a test keeps them equal).
ADVERTISER = r"^[A-Za-z0-9]+$"
# A campaign's hash: letters and digits, as RTB House's other hashes (`_`, `-` allowed to fail
# open to a "no such campaign" refusal rather than a pattern error).
_HASH = r"^[A-Za-z0-9_-]{1,100}$"
PREVIEW_NOTE = (
    "RTB House can't check a change before it is made: it may still refuse this one when it is "
    "applied, and says why."
)
NO_WRITE = (
    "This connection cannot change this advertiser: RTB House refused the change (HTTP 403). "
    "The login's panel user may lack the right to edit it."
)
UNKNOWN = (
    "RTB House did not answer, so the change may or may not be made. Check the current state "
    "on the platform before asking again."
)
ON = "Turning it on lets it deliver ads and spend money."
OFF_ADVERTISER = "Pausing the advertiser stops all its campaigns' delivery."
OFF_CAMPAIGN = (
    "Until the owner has a test advertiser, every RTB House change is confirmed by the user: "
    "this one stops the campaign's delivery."
)


def read_error(response: requests.Response) -> ConnectorError | None:
    """A refused read: a login, quota or passing failure as any call's (`api_error`); else RTB
    House's own reason."""
    error = api_error(response)
    if isinstance(error, ParamsRefused):
        return ConnectorError(
            ErrorKind.USER_ACTION,
            str(error),
            user_message=f"RTB House refused the read: {error.message}",
        )
    return error


def change_error(response: requests.Response) -> ConnectorError | None:
    """A refused change: a login, quota or passing failure as any call's; a 403 as "this
    connection cannot change this advertiser"; any other refusal in RTB House's own words."""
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
            user_message=f"RTB House refused the change: {reason}",
        )
    return error


def said(response: requests.Response) -> str:
    """RTB House's words for a failed request (`message`), at most 300 characters. An answer that
    is not JSON is never shown: only its status line (`reason`), as it may be a proxy's page."""
    try:
        body: Any = response.json()
    except ValueError:
        body = None
    found = body.get("message") if isinstance(body, dict) else None
    text = " ".join(str(found or "").split())
    return text[:300] or " ".join(str(response.reason or "").split())[:300] or "no message"


class _Scoped:
    """Reads for the granted advertiser, through the source's own calls (its login and errors)."""

    def __init__(self, source: Any) -> None:
        self._source = source  # RtbHouseSource (connector.py imports this module)

    def _advertiser(self, settings: Mapping[str, str], ctx: Ctx) -> tuple[str, dict[str, Any]]:
        """The granted advertiser's hash and its row of the login's own advertiser list. Refused
        when the login does not list it: nothing is sent for an advertiser it cannot see."""
        granted = str(settings.get("advertiser_id") or "")
        if not re.fullmatch(ADVERTISER, granted):
            raise refused("advertiser_id is the advertiser's hash: use list_options.")
        rows = self._source._call(ctx, "GET", "/advertisers", refusal=read_error)
        listed = rows if isinstance(rows, list) else []
        found = next(
            (r for r in listed if isinstance(r, Mapping) and r.get("hash") == granted), None
        )
        if found is None:
            raise refused(
                "The login of this connection does not list the granted advertiser, so nothing "
                "is sent."
            )
        return granted, dict(found)


class _RtbAction[P: Params](_Scoped, Action[P]):
    """Sends through the source's own calls, only for the granted advertiser."""

    def check(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> None:
        """Nothing to ask: RTB House has no validate-only mode. The preview's notes say so."""

    def apply(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> Change:
        self._advertiser(settings, ctx)
        for method, path, body in planned.requests:
            try:
                self._source._call(
                    ctx, method, path, body=body, once_only=True, refusal=change_error
                )
            except ConnectorError as exc:
                if exc.kind is ErrorKind.RETRYABLE:
                    raise OutcomeUnknown(str(exc), user_message=UNKNOWN) from exc
                raise
        return planned.change


class AdvertiserStatusParams(Params):
    status: Literal["ACTIVE", "PAUSED"] = Field(
        description="The advertiser's new status: ACTIVE turns it on, PAUSED stops all delivery."
    )


class SetAdvertiserStatus(_RtbAction[AdvertiserStatusParams]):
    """Pauses or turns on the granted advertiser (PUT /advertisers/{hash}/status). High risk
    either way: turning it on lets it spend, and pausing it stops every campaign's delivery, so
    ask the user and confirm. Reads the status first, shows before and after, and changes nothing
    when it is already as asked."""

    name = "set_advertiser_status"
    title = "Pause or turn on the advertiser"
    params = AdvertiserStatusParams

    def plan(
        self, settings: Mapping[str, str], params: AdvertiserStatusParams, ctx: Ctx
    ) -> Planned:
        granted, row = self._advertiser(settings, ctx)
        named = _named("advertiser", row.get("name"), granted)
        now = str(row.get("status") or "").upper()
        # RTB House's own 403 is the guard for a login that may not write; this only skips a
        # known no.
        if row.get("isEditable") is False:
            raise refused(f"RTB House does not let this login edit the {named}.")
        if now == params.status:
            raise refused(f"The {named} is already {params.status.lower()}.")
        wanted = params.status == "ACTIVE"
        planned = Planned(
            change=Change(
                summary=f"{'Turn on' if wanted else 'Pause'} the {named}.",
                lines=[
                    Line(
                        what=f"Status of the {named}",
                        before=now.lower(),
                        after=params.status.lower(),
                    )
                ],
                notes=[PREVIEW_NOTE],
            ),
            requests=[["PUT", f"/advertisers/{granted}/status", {"isActive": wanted}]],
            state={"before": now},
        )
        return risky(planned, ON if wanted else OFF_ADVERTISER)


class CampaignStatusParams(Params):
    campaign_id: str = Field(
        pattern=_HASH, description="The campaign's hash: ListCampaigns' `hash` (api_read)."
    )
    status: Literal["ACTIVE", "PAUSED"] = Field(description="The campaign's new status.")


class SetCampaignStatus(_RtbAction[CampaignStatusParams]):
    """Pauses or turns on one campaign of the granted advertiser (PUT
    /advertisers/{hash}/campaigns/{campaignHash}/status). High risk either way (the owner's rule
    until a test advertiser exists): ask the user and confirm. Reads the status first, shows
    before and after, and changes nothing when it is already as asked."""

    name = "set_campaign_status"
    title = "Pause or turn on a campaign"
    params = CampaignStatusParams

    def plan(self, settings: Mapping[str, str], params: CampaignStatusParams, ctx: Ctx) -> Planned:
        granted, _ = self._advertiser(settings, ctx)
        rows = self._source._call(
            ctx, "GET", f"/advertisers/{granted}/campaigns", refusal=read_error
        )
        item = next(
            (
                r
                for r in (rows if isinstance(rows, list) else [])
                if isinstance(r, Mapping) and r.get("hash") == params.campaign_id
            ),
            None,
        )
        if item is None:
            raise refused(f"There is no campaign {params.campaign_id} in this advertiser.")
        named = _named("campaign", item.get("name"), params.campaign_id)
        now = str(item.get("status") or "").upper()
        # RTB House's own 403 is the guard for a login that may not write; this only skips a
        # known no.
        if item.get("isEditable") is False:
            raise refused(f"RTB House does not let this login edit the {named}.")
        if now == params.status:
            raise refused(f"The {named} is already {params.status.lower()}.")
        wanted = params.status == "ACTIVE"
        planned = Planned(
            change=Change(
                summary=f"{'Turn on' if wanted else 'Pause'} the {named}.",
                lines=[
                    Line(
                        what=f"Status of the {named}",
                        before=now.lower(),
                        after=params.status.lower(),
                    )
                ],
                notes=[PREVIEW_NOTE],
            ),
            requests=[
                [
                    "PUT",
                    f"/advertisers/{granted}/campaigns/{params.campaign_id}/status",
                    {"isActive": wanted},
                ]
            ],
            state={"before": now},
        )
        return risky(planned, ON if wanted else OFF_CAMPAIGN)


def _named(kind: str, name: Any, item_id: Any) -> str:
    """`advertiser Shop PL (abc123)`, `advertiser abc123` when it has no name."""
    text = " ".join(str(name or "").split())
    return " ".join(p for p in (kind, text, f"({item_id})" if text else str(item_id)) if p)


def refused(message: str) -> ConnectorError:
    return ConnectorError(ErrorKind.USER_ACTION, message, user_message=message)
