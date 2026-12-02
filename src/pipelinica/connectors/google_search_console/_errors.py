"""Search Console API errors by kind.

An error answer is `{"error": {"code", "status", "message", "errors": [{"reason", ...}]}}` (the
v3-style `errors` list beside the `details` of newer Google APIs). Seen 2026-12-01: 400 with
Google's words for a query it won't run ("Request for DISCOVER cannot be grouped by query",
"Cannot group by search appearance dimension together with another dimension", an unknown
dimension). Documented: 403 for a site the account can't see, 429 or 403 `quotaExceeded` /
`rateLimitExceeded` for the per-site and per-user quotas (developers.google.com/webmaster-tools/
limits), 5xx.
"""

from typing import Any

import requests

from pipelinica.connectors._google import RECONNECT, shared_error
from pipelinica.connectors.base import ConnectorError, ErrorKind

NO_ACCESS = (
    "Missing permissions: make sure the connected Google account can see this site in Search "
    "Console, or contact our support"
)
NOT_FOUND = "The site was not found in Search Console: it may have been removed"
# 403 reasons: the API off in the OAuth client's Cloud project (ours to fix), a token without a
# scope the call takes, and the quotas (v3's words and the newer RESOURCE_EXHAUSTED).
OUR_SETUP = "SERVICE_DISABLED"
NO_SCOPE = {"ACCESS_TOKEN_SCOPE_INSUFFICIENT", "insufficientPermissions"}
QUOTA = {"quotaExceeded", "rateLimitExceeded", "userRateLimitExceeded", "RATE_LIMIT_EXCEEDED"}


class QueryRefused(ConnectorError):
    """Google refused the query itself (fields it won't combine, a search type without a
    dimension): a bug at run time, as a stored pipeline's query ran before; `check()` turns it
    into the customer's `FieldsRefused` in the wizard. `said` is Google's message."""

    def __init__(self, message: str, said: str) -> None:
        super().__init__(ErrorKind.BUG, message)
        self.said = said


def body_error(response: requests.Response) -> dict[str, Any]:
    try:
        body: Any = response.json()
    except ValueError:
        body = None
    error = body.get("error") if isinstance(body, dict) else None
    return error if isinstance(error, dict) else {}


def reasons(error: dict[str, Any]) -> set[str]:
    found = set()
    for key in ("details", "errors"):
        items = error.get(key)
        for item in items if isinstance(items, list) else []:
            if isinstance(item, dict) and item.get("reason"):
                found.add(str(item["reason"]))
    return found


def api_error(response: requests.Response) -> ConnectorError:
    error = body_error(response)
    status = str(error.get("status", ""))
    message = str(error.get("message") or response.text[:300])
    detail = f"Search Console API {response.status_code} {status}: {message}"
    found = reasons(error)
    code = 429 if found & QUOTA else response.status_code
    shared = shared_error(code, status, detail, response.headers)
    if shared is not None:
        return shared
    if response.status_code == 403 and OUR_SETUP in found:
        return ConnectorError(ErrorKind.BUG, detail)
    if response.status_code == 403 and found & NO_SCOPE:
        return ConnectorError(
            ErrorKind.USER_ACTION,
            detail,
            user_message=f"The connection lacks the Search Console permission: {RECONNECT}",
        )
    if response.status_code == 403 or status == "PERMISSION_DENIED":
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=NO_ACCESS)
    if response.status_code == 404 or status == "NOT_FOUND":
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=NOT_FOUND)
    if response.status_code == 400 or status == "INVALID_ARGUMENT":
        return QueryRefused(detail, message)
    return ConnectorError(ErrorKind.BUG, detail)
