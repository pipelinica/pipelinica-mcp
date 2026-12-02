"""Google Ads API errors by kind.

An error answer (seen on v26, 2026-11-12) is `{"error": {"code", "status", "message",
"details": [{"@type": ".../GoogleAdsFailure", "errors": [{"errorCode": {"<category>":
"<CODE>"}, "message"}], "requestId"}]}}`: the codes are what tells the cases apart.
"""

from typing import Any

import requests

from pipelinica.connectors._google import RECONNECT, shared_error
from pipelinica.connectors.base import ConnectorError, ErrorKind
from pipelinica.connectors.kit import http

NO_ACCESS = (
    "Missing permissions: make sure the connected Google account can see this Google Ads "
    "account, or contact our support"
)
NOT_ENABLED = "The Google Ads account is not active (cancelled or not yet set up)"
RATE_LIMITED = frozenset({"RESOURCE_EXHAUSTED", "RESOURCE_TEMPORARILY_EXHAUSTED"})
TRANSIENT = frozenset({"INTERNAL_ERROR", "TRANSIENT_ERROR", "DEADLINE_EXCEEDED"})
# authenticationError codes a new connection does not fix: the Google account has no access.
NOT_ADS_ACCESS = frozenset({"CUSTOMER_NOT_FOUND", "NOT_ADS_USER"})
# A bare 403 about the API itself (disabled in our Cloud project): ours to fix.
OUR_SETUP = ("has not been used", "is disabled", "SERVICE_DISABLED")


class QueryRefused(ConnectorError):
    """Google refused the query itself (a field it doesn't know, or two it won't select
    together): its `messages` name the GAQL fields."""

    def __init__(self, message: str, messages: list[str]) -> None:
        super().__init__(ErrorKind.BUG, message)
        self.messages = messages


def messages(body: Any) -> list[str]:
    """The message of every GoogleAdsError in an error answer."""
    error = body.get("error") if isinstance(body, dict) else None
    details = error.get("details") if isinstance(error, dict) else None
    return [
        str(item["message"])
        for detail in (details if isinstance(details, list) else [])
        if isinstance(detail, dict)
        for item in detail.get("errors") or []
        if isinstance(item, dict) and item.get("message")
    ]


def codes(body: Any) -> dict[str, str]:
    """`{"<category>": "<CODE>"}` of every GoogleAdsError in an error answer."""
    found: dict[str, str] = {}
    error = body.get("error") if isinstance(body, dict) else None
    details = error.get("details") if isinstance(error, dict) else None
    for detail in details if isinstance(details, list) else []:
        for item in detail.get("errors") or [] if isinstance(detail, dict) else []:
            code = item.get("errorCode") if isinstance(item, dict) else None
            if isinstance(code, dict):
                found.update({str(k): str(v) for k, v in code.items()})
    return found


def api_error(response: requests.Response) -> ConnectorError:
    try:
        body = response.json()
    except ValueError:
        body = None
    error = body.get("error") if isinstance(body, dict) else None
    error = error if isinstance(error, dict) else {}
    status = str(error.get("status", ""))
    found = codes(body)
    named = ", ".join(f"{k}.{v}" for k, v in sorted(found.items()))
    detail = (
        f"Google Ads API {response.status_code} {status} {named}: "
        f"{error.get('message') or response.text[:300]}"
    )
    values = set(found.values())
    if values & RATE_LIMITED:
        wait = http.retry_after(response.headers)
        return ConnectorError(ErrorKind.RATE_LIMITED, detail, retry_after=wait)
    if values & TRANSIENT:
        return ConnectorError(ErrorKind.RETRYABLE, detail)
    if found.get("authenticationError") in NOT_ADS_ACCESS:
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=NO_ACCESS)
    if "authenticationError" in found:  # the token (revoked, expired, invalid)
        return ConnectorError(
            ErrorKind.USER_ACTION, detail, user_message=f"Cannot use the Google access: {RECONNECT}"
        )
    if found.get("authorizationError") == "CUSTOMER_NOT_ENABLED":
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=NOT_ENABLED)
    if found.get("authorizationError") == "CLOUD_PROJECT_NOT_APPROVED_FOR_PRODUCTION":
        return ConnectorError(ErrorKind.BUG, detail)  # ours: the project's API access level
    if not found and response.status_code == 403 and any(w in detail for w in OUR_SETUP):
        return ConnectorError(ErrorKind.BUG, detail)
    if "authorizationError" in found or response.status_code == 403:
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=NO_ACCESS)
    if "queryError" in found:  # ours at run time; the customer's pick when checked in the wizard
        return QueryRefused(detail, messages(body))
    shared = shared_error(response.status_code, status, detail, response.headers)
    if shared is not None:
        return shared
    return ConnectorError(ErrorKind.BUG, detail)
