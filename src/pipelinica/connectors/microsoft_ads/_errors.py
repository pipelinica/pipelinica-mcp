"""Microsoft Advertising's error answers, by kind.

The REST API (v13) answers an error with HTTP 400, 401, 403 or 500 and an `ApplicationFault` body:
`{"TrackingId", "Type": "AdApiFaultDetail", "Errors": [{"Code", "ErrorCode", "Message"}]}` or
`{"Type": "ApiFaultDetail", "OperationErrors": [...], "BatchErrors": [...]}` (the shapes of
Microsoft's REST SDK, msads 13.0.31). The codes are from Microsoft's operation error codes
(2026-11-20). The token endpoint answers OAuth errors: `{"error", "error_description"}`.
Not yet seen from the real API: check them on the first staging runs.
"""

from collections.abc import Iterator
from typing import Any

import requests

from pipelinica.connectors.base import ConnectorError, ErrorKind
from pipelinica.connectors.kit import http

RECONNECT = (
    "Cannot get access to Microsoft Advertising. Try to refresh the access or contact our support"
)
NO_ACCESS = (
    "Missing permissions: make sure the connected Microsoft account can see this Microsoft "
    "Advertising account, or contact our support"
)
COMPROMISED = (
    "Microsoft Advertising locked the account after suspicious activity: sign in to Microsoft "
    "Advertising, then refresh the access"
)
# InvalidCredentials (an inactive account or user, an invalid token), AuthenticationTokenExpired,
# UserLoginAccessDenied.
RECONNECT_CODES = frozenset({105, 109, 120})
USER_COMPROMISED = 108
# NoMeasureSelected: the report has no performance column.
NO_MEASURE = 2017
# UserIsNotAuthorized (106, 1001), the report's account not authorized or not valid.
NO_ACCESS_CODES = frozenset({106, 1001, 1102, 2003, 2018, 2020, 2023, 2035})
# CallRateExceeded (per customer, a sliding minute), ConcurrentRequestOverLimit (reports).
RATE_LIMIT_CODES = frozenset({117, 207})
RATE_LIMIT_WAIT = 60.0
INTERNAL_ERROR = 0
# Reporting's own codes are 2001-2099: what is wrong with the report request itself (its
# columns, their combination, the aggregation). The date and scope codes are ours.
REPORT_CODES = range(2001, 2100)
OURS = frozenset({2004, 2005, 2007, 2008, 2009, 2010, 2011, 2012, 2013, 2040, 2041, 116})
# The token endpoint's errors: a refresh token Microsoft no longer accepts (revoked, expired,
# its user's password changed, MFA or a policy now required) needs a new connection.
GRANT_ERRORS = frozenset({"invalid_grant", "interaction_required", "consent_required"})


class ReportRefused(ConnectorError):
    """Microsoft refused the report's columns (a name the report type doesn't offer, two it
    won't combine, no performance column): `messages` say which. Ours to fix at run time; the
    customer's pick when checked in the wizard."""

    def __init__(
        self, detail: str, messages: list[str], codes: frozenset[int] = frozenset()
    ) -> None:
        super().__init__(ErrorKind.BUG, detail)
        self.messages = messages
        self.codes = codes


def faults(body: Any) -> list[dict[str, Any]]:
    """Every error item of an `ApplicationFault`, at its top level or one level down."""
    found: list[dict[str, Any]] = []
    for part in _parts(body):
        for key in ("Errors", "OperationErrors", "BatchErrors"):
            items = part.get(key)
            if isinstance(items, list):
                found += [item for item in items if isinstance(item, dict)]
    return found


def _parts(body: Any) -> Iterator[dict[str, Any]]:
    if isinstance(body, dict):
        yield body
        for value in body.values():
            if isinstance(value, dict):
                yield value


def _code(item: dict[str, Any]) -> int | None:
    try:
        return int(item.get("Code"))  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None


def api_error(response: requests.Response) -> ConnectorError:
    """The error of a Microsoft Advertising API answer with an error status."""
    try:
        body = response.json()
    except ValueError:
        body = None
    items = faults(body)
    codes = {code for item in items if (code := _code(item)) is not None}
    said = "; ".join(
        f"{item.get('Code')} {item.get('ErrorCode') or ''}: {item.get('Message') or ''}".strip()
        for item in items
    )
    detail = f"Microsoft Advertising API {response.status_code}: {said or response.text[:300]}"
    if codes & RATE_LIMIT_CODES or response.status_code == 429:
        return ConnectorError(
            ErrorKind.RATE_LIMITED,
            detail,
            retry_after=http.retry_after(response.headers) or RATE_LIMIT_WAIT,
        )
    if USER_COMPROMISED in codes:
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=COMPROMISED)
    if codes & RECONNECT_CODES:
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=RECONNECT)
    if codes & NO_ACCESS_CODES:
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=NO_ACCESS)
    refused = sorted(code for code in codes if code in REPORT_CODES and code not in OURS)
    if refused:
        return ReportRefused(
            detail, [str(item.get("Message") or "") for item in items], frozenset(codes)
        )
    if INTERNAL_ERROR in codes or response.status_code >= 500:
        return ConnectorError(ErrorKind.RETRYABLE, detail)
    if not codes and response.status_code == 401:
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=RECONNECT)
    if not codes and response.status_code == 403:
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=NO_ACCESS)
    return ConnectorError(ErrorKind.BUG, detail)


def token_error(response: requests.Response) -> ConnectorError:
    """The error of the Microsoft identity platform's token endpoint. Its description can quote
    the request, never the token: it is kept to its first line."""
    try:
        body = response.json()
    except ValueError:
        body = None
    body = body if isinstance(body, dict) else {}
    error = str(body.get("error") or "")
    description = str(body.get("error_description") or "").splitlines()[:1]
    detail = f"Microsoft token refresh: HTTP {response.status_code} {error} {' '.join(description)}"
    transient = http.transient_error(response.status_code, detail, response.headers)
    if transient is not None or error == "temporarily_unavailable":
        return transient or ConnectorError(ErrorKind.RETRYABLE, detail)
    if error in GRANT_ERRORS:
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=RECONNECT)
    # invalid_client, unauthorized_client: our app's secret (expired?) or settings.
    return ConnectorError(ErrorKind.BUG, detail)
