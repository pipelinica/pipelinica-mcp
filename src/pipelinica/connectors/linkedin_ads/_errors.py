"""LinkedIn's error answers (checked live 2026-11-22, version 202611): 401 with
`serviceErrorCode` 65600 `INVALID_ACCESS_TOKEN` (no or a bad token); 403 `ACCESS_DENIED`
(`serviceErrorCode` 100, "Not enough permissions to access: ..."); 404 `NOT_FOUND` for an ad
account the member can't see; 400 for a field or pivot it doesn't know (the message names it), a
request it won't build, or `DATE_TOO_EARLY` for a date before the data it keeps; 426
`NONEXISTENT_VERSION` once a version has ended; 429 for a throttle. An ad account id the member
can't read is a 200 with no rows in a facet, so a missing account is never an error there."""

import re
from collections.abc import Mapping
from typing import Any

import requests

from pipelinica.connectors.base import ConnectorError, ErrorKind
from pipelinica.connectors.kit.http import transient_error

RECONNECT = "Cannot get access to LinkedIn. Try to refresh the access or contact our support"
NO_ACCESS = (
    "This LinkedIn connection can't read the ad account. Make sure the connected LinkedIn "
    "member can see it in Campaign Manager, then refresh the access or contact our support"
)
NO_ACCOUNT = (
    "LinkedIn says the ad account is not there for this connection. Make sure the connected "
    "LinkedIn member can see it in Campaign Manager, then refresh the access"
)
TOO_EARLY_WORD = "DATE_TOO_EARLY"
# LinkedIn's limits (its Ads Reporting page, read 2026-11-22), for its DATE_TOO_EARLY refusal.
TOO_EARLY = (
    "LinkedIn keeps ad data for 10 years, and audience data for 6 months with daily rows and 2 "
    "years with rows of a month, a year or a range: choose a later first day."
)
# A field LinkedIn doesn't know at the version: `Projected field "ctr" not present in schema ...`.
UNKNOWN_FIELD = re.compile(r'Projected field \\?"([^"\\]+)\\?" not present in schema')
# A pivot it doesn't know: `ERROR :: /value :: "NOPE" is not an enum symbol`.
UNKNOWN_PIVOT = re.compile(r'"([A-Z0-9_]+)" is not an enum symbol')


class Unauthorized(ConnectorError):
    """HTTP 401: the access token was refused. The caller may refresh it once and try again;
    a second refusal is the customer's (reconnect)."""

    def __init__(self, detail: str) -> None:
        super().__init__(ErrorKind.USER_ACTION, detail, user_message=RECONNECT)


class ReportRefused(ConnectorError):
    """LinkedIn refused the report's parameters (HTTP 400). `message` is its own text; `fields`
    and `pivots` are the names it says it doesn't know. Ours to fix at run time; the customer's
    pick when asked in the wizard."""

    def __init__(self, detail: str, message: str, fields: list[str], pivots: list[str]) -> None:
        super().__init__(ErrorKind.BUG, detail)
        self.message = message
        self.fields = fields
        self.pivots = pivots


def _body(response: requests.Response) -> Mapping[str, Any]:
    try:
        body = response.json()
    except ValueError:
        return {}
    return body if isinstance(body, dict) else {}


def _texts(body: Mapping[str, Any]) -> list[str]:
    """LinkedIn's message and the descriptions of its input errors."""
    found = [str(body.get("message") or "")]
    details = body.get("errorDetails")
    errors = details.get("inputErrors") if isinstance(details, dict) else None
    if isinstance(errors, list):
        found += [str(e.get("description") or "") for e in errors if isinstance(e, dict)]
    return [text for text in found if text]


def api_error(response: requests.Response) -> ConnectorError | None:
    """The error a LinkedIn answer carries, or None for a success."""
    status = response.status_code
    body = _body(response)
    code = str(body.get("code") or "")
    message = str(body.get("message") or "")
    shown = f"LinkedIn API HTTP {status}" + (f" {code}" if code else "")
    detail = f"{shown}: {message[:200]}" if message else shown
    transient = transient_error(status, detail, response.headers)
    if transient is not None:
        return transient
    if status < 400:
        return None
    if status == 401:
        return Unauthorized(detail)
    if status == 403:
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=NO_ACCESS)
    if status == 404:
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=NO_ACCOUNT)
    if status == 426:
        # The version this connector asks has ended: ours to fix, not the customer's.
        return ConnectorError(ErrorKind.BUG, f"{detail} (the API version has ended)")
    if status == 400:
        texts = _texts(body)
        if TOO_EARLY_WORD in response.text:
            return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=TOO_EARLY)
        fields = [m[1] for text in texts for m in UNKNOWN_FIELD.finditer(text)]
        pivots = [m[1] for text in texts for m in UNKNOWN_PIVOT.finditer(text)]
        return ReportRefused(detail, " ".join(texts) or message, fields, pivots)
    return ConnectorError(ErrorKind.BUG, detail)


def token_error(response: requests.Response) -> ConnectorError | None:
    """The error LinkedIn's token endpoint gave (a refused refresh token is `invalid_grant`, or
    `invalid_request` for one that has expired), or None for a success."""
    status = response.status_code
    body = _body(response)
    said = str(body.get("error") or "")
    detail = f"LinkedIn sign-in HTTP {status}" + (f", {said}" if said else "")
    transient = transient_error(status, detail, response.headers)
    if transient is not None:
        return transient
    if status < 400:
        return None
    if status in (400, 401, 403):
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=RECONNECT)
    return ConnectorError(ErrorKind.BUG, detail)


# The AI clients' reads and changes (docs/mcp.md, section 11; `_surface.py`, `_actions.py`).
NO_WRITE = (
    "This connection cannot change this ad account: LinkedIn refused the change (HTTP 403). The "
    "connected LinkedIn member may have the Viewer role on the ad account (Viewer reads only, "
    "even with rw_ads), the connection may not hold the rw_ads permission, or the ad account may "
    "not be on the list of Pipelinica's LinkedIn app, which has the Development tier (it changes "
    "at most 5 ad accounts)."
)
NO_READ = (
    "LinkedIn refused this read (HTTP 403). The connected LinkedIn member may lack the ad "
    "account role it needs, or the connection may lack the permission it asks."
)
NOT_FOUND = "LinkedIn has no such item in this ad account."


SIGNED = re.compile(
    r"(?:&amp;|[?&;])(?:sig|signature|token|access_token|x-amz-signature|x-goog-signature"
    r"|x-amz-credential|expires)=|licdn\.com[^\s\"']*[?&]t=",
    re.IGNORECASE,
)
SIGNED_TEXT = "(a signed address, not shown)"
PERSON_TEXT = "(a person, not shown)"
EMAIL_TEXT = "(an e-mail address, not shown)"
_EMAIL = re.compile(r"[\w.+'-]+@[\w-]+(?:\.[\w-]+)+")


def clean(value: Any) -> Any:
    """`value` with no signed address, person URN or e-mail address in any text."""
    if isinstance(value, Mapping):
        return {clean(k) if isinstance(k, str) else k: clean(v) for k, v in value.items()}
    if isinstance(value, list):
        return [clean(item) for item in value]
    if isinstance(value, str):
        if SIGNED.search(value):
            return SIGNED_TEXT
        value = _PERSON_URN_TEXT.sub(PERSON_TEXT, value)
        return _EMAIL.sub(EMAIL_TEXT, value)
    return value


_PERSON_URN_TEXT = re.compile(
    r"(?i)urn(?::|%3A)li(?::|%3A)(?:person|member|email|fsd_profile)\w*(?::|%3A)[^\s\"',)&]+"
)


def said(response: requests.Response) -> str:
    """LinkedIn's words for a failed request: its message and the descriptions of its input
    errors, at most 300 characters."""
    texts = _texts(_body(response)) or [response.text]
    text = " ".join(" ".join(texts).split())
    text = str(clean(text))
    return text[:300] or response.reason or "no message"


def read_error(response: requests.Response) -> ConnectorError | None:
    """A refused read: a login, quota or passing failure as any call's (`api_error`); a 403, a
    404 and a 400 in words for the AI client, with LinkedIn's own reason."""
    status = response.status_code
    error = api_error(response)
    if (
        error is None
        or status == 401
        or error.kind in (ErrorKind.RATE_LIMITED, ErrorKind.RETRYABLE)
    ):
        return error
    if status == 403:
        return ConnectorError(
            ErrorKind.USER_ACTION, str(error), user_message=f"{NO_READ} It said: {said(response)}"
        )
    if status == 404:
        return ConnectorError(ErrorKind.USER_ACTION, str(error), user_message=NOT_FOUND)
    if status < 500:
        return ConnectorError(
            ErrorKind.USER_ACTION,
            str(error),
            user_message=f"LinkedIn refused the read: {said(response)}",
        )
    return error


def change_error(response: requests.Response) -> ConnectorError | None:
    """A refused change: a login (401: nothing was done, the caller may refresh once), quota or
    passing failure as any call's; a 403 as "this connection cannot change this ad account"; any
    other refusal in LinkedIn's own words."""
    status = response.status_code
    error = api_error(response)
    if (
        error is None
        or status == 401
        or error.kind in (ErrorKind.RATE_LIMITED, ErrorKind.RETRYABLE)
    ):
        return error
    if status == 403:
        return ConnectorError(
            ErrorKind.USER_ACTION, str(error), user_message=f"{NO_WRITE} It said: {said(response)}"
        )
    if status < 500:
        return ConnectorError(
            ErrorKind.USER_ACTION,
            str(error),
            user_message=f"LinkedIn refused the change: {said(response)}",
        )
    return error
