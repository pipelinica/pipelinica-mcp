"""RTB House's error answers (API v5). Seen on 2026-11-15: a JSON body `{message, status:
"error", httpCode, appCode, errors?}`; 401 `INVALID_CREDENTIALS` ("Invalid credentials" for a
wrong login, "Unauthorized" without one); 404 `ENTITY_NOT_FOUND` for an advertiser the login
can't see; 400 `INVALID_PARAMETERS` with `errors: {metrics|groupBy: "Invalid values: ...
Allowed values: ..."}`; 400 "Not supported groupBy / date range" for breakdowns that don't
combine; 400 "Too many rows to return" for a result too big; 410 from nginx (HTML) for a retired
API version."""

import re
from typing import Any

import requests

from pipelinica.connectors.base import ConnectorError, ErrorKind
from pipelinica.connectors.kit.http import transient_error

RECONNECT = (
    "Cannot log in to RTB House. Check the login and password of the connection "
    "or contact our support"
)
# The login and password just typed into the form, refused (owner, 2026-11-20: legacy's words
# above, for a stored connection, read oddly there).
LOGIN_REFUSED = "RTB House doesn't accept this login and password. Check them and try again."
NO_ACCESS = (
    "Missing permissions: make sure You have access to this advertiser "
    "or contact our support to resolve this problem"
)
TOO_MANY_ROWS = "Too many rows to return"
COMBINATION = "Not supported groupBy"
INVALID_VALUES = re.compile(r"Invalid values: ([^.]*)\.")


class TooManyRows(ConnectorError):
    """RTB House refused a result as too big: the window is fetched in smaller parts."""

    def __init__(self, detail: str) -> None:
        super().__init__(ErrorKind.BUG, detail)


class ParamsRefused(ConnectorError):
    """RTB House refused the breakdowns or metrics. Ours to fix at run time; the customer's pick
    when checked in the wizard. `refused` holds the API names it named as invalid (empty for a
    combination it doesn't support); `message` is its own text."""

    def __init__(
        self, detail: str, message: str, refused: tuple[str, ...], *, combination: bool
    ) -> None:
        super().__init__(ErrorKind.BUG, detail)
        self.message = message
        self.refused = refused
        self.combination = combination


def classify(exc: Exception) -> ErrorKind:
    return exc.kind if isinstance(exc, ConnectorError) else ErrorKind.BUG


def api_error(response: requests.Response) -> ConnectorError | None:
    """The error an RTB House answer carries, or None for a success."""
    if response.status_code < 400:
        return None
    try:
        body = response.json()
    except ValueError:
        body = None
    body = body if isinstance(body, dict) else {}
    message = str(body.get("message") or "")
    raw_errors = body.get("errors")
    errors: dict[str, Any] = raw_errors if isinstance(raw_errors, dict) else {}
    said = "; ".join(f"{key}: {value}" for key, value in sorted(errors.items()))
    detail = (
        f"RTB House API HTTP {response.status_code} {body.get('appCode') or ''}: "
        f"{message or response.text[:200]}{f' ({said})' if said else ''}"
    )
    transient = transient_error(response.status_code, detail, response.headers)
    if transient is not None:
        return transient
    status, app_code = response.status_code, body.get("appCode")
    if status == 401 or app_code == "INVALID_CREDENTIALS":
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=RECONNECT)
    if status in (403, 404):
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=NO_ACCESS)
    if TOO_MANY_ROWS in message:
        return TooManyRows(detail)
    if COMBINATION in message:
        return ParamsRefused(detail, message, (), combination=True)
    if app_code == "INVALID_PARAMETERS":
        refused = tuple(
            name.strip()
            for value in errors.values()
            for found in INVALID_VALUES.finditer(str(value))
            for name in found.group(1).split(",")
            if name.strip()
        )
        return ParamsRefused(detail, said or message, refused, combination=False)
    return ConnectorError(ErrorKind.BUG, detail)
