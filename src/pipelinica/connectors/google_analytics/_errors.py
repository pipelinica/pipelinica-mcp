"""GA4 Data and Admin API errors by kind.

An error answer is `{"error": {"code", "status", "message", "details"}}` (developers.google.com/
analytics/devguides/reporting/data/v1/errors): 400 INVALID_ARGUMENT for a report Google won't run
(a field it doesn't know, fields it won't combine, too many of them), 401 UNAUTHENTICATED,
403 PERMISSION_DENIED (no access to the property, or the API off in our Cloud project), 429
RESOURCE_EXHAUSTED (the property's token quota), 5xx.
"""

from typing import Any

import requests

from pipelinica.connectors._google import RECONNECT, shared_error
from pipelinica.connectors.base import ConnectorError, ErrorKind

NO_ACCESS = (
    "Missing permissions: make sure the connected Google account can see this Google Analytics "
    "property, or contact our support"
)
NOT_FOUND = "The Google Analytics property was not found: it may have been deleted"
# 403 reasons (the error's `details[].reason`, seen 2026-11-19): the API off in the OAuth
# client's Cloud project (ours to fix), and a token without a scope the API takes (a legacy
# connection's `analytics`, which the Admin API's property list refuses: it takes
# `analytics.readonly` or `analytics.edit`; a new connection fixes it).
OUR_SETUP = "SERVICE_DISABLED"
NO_SCOPE = "ACCESS_TOKEN_SCOPE_INSUFFICIENT"


class QueryRefused(ConnectorError):
    """Google refused the report itself (a field it doesn't know, fields it won't combine, too
    many): a bug at run time, as a stored pipeline's report ran before; `check()` turns it into
    the customer's `FieldsRefused` in the wizard. `said` is Google's message."""

    def __init__(self, message: str, said: str) -> None:
        super().__init__(ErrorKind.BUG, message)
        self.said = said


def reasons(error: dict[str, Any]) -> set[str]:
    details = error.get("details")
    return {
        str(d["reason"])
        for d in (details if isinstance(details, list) else [])
        if isinstance(d, dict) and d.get("reason")
    }


def api_error(response: requests.Response) -> ConnectorError:
    try:
        body: Any = response.json()
    except ValueError:
        body = None
    error = body.get("error") if isinstance(body, dict) else None
    error = error if isinstance(error, dict) else {}
    status = str(error.get("status", ""))
    message = str(error.get("message") or response.text[:300])
    detail = f"Google Analytics API {response.status_code} {status}: {message}"
    shared = shared_error(response.status_code, status, detail, response.headers)
    if shared is not None:
        return shared
    found = reasons(error)
    if response.status_code == 403 and OUR_SETUP in found:
        return ConnectorError(ErrorKind.BUG, detail)
    if response.status_code == 403 and NO_SCOPE in found:
        return ConnectorError(
            ErrorKind.USER_ACTION,
            detail,
            user_message=f"The connection lacks the Google Analytics permission: {RECONNECT}",
        )
    if response.status_code == 403 or status == "PERMISSION_DENIED":
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=NO_ACCESS)
    if response.status_code == 404 or status == "NOT_FOUND":
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=NOT_FOUND)
    if response.status_code == 400 or status == "INVALID_ARGUMENT":
        return QueryRefused(detail, message)
    return ConnectorError(ErrorKind.BUG, detail)
