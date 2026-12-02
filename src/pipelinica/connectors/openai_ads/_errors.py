"""OpenAI Ads API error answers (developers.openai.com/ads/troubleshooting): 401 a key it doesn't
accept, 403 access denied, 400 a validation error, 404 not found, 413 too large, 429 rate
limited. Seen 2026-11-20: a JSON body `{"error": {"message", "type", "code", "param"}}`; a 400's
message starts with "400: " ("400: Sales performance fields do not support segmented
insights."); a 401's message quotes the key sent ("Incorrect API key provided: sk-..."), so only
its `code` (`invalid_api_key`) is kept; a 403 also refuses a field not enabled for the account
("403: Viewer-time reporting is not enabled for this ad account.")."""

from typing import Any

import requests

from pipelinica.connectors.base import ConnectorError, ErrorKind
from pipelinica.connectors.kit.http import transient_error

# A stored key refused in a run. "refresh the access", as every connector says it: the
# pipeline's page then offers Connect again (web/views.py RECONNECT).
RECONNECT = (
    "OpenAI no longer accepts this connection's API key. Create a new key in ChatGPT Ads "
    "Manager (Settings), then refresh the access with it, or contact our support."
)
# The key just typed into the login form, refused (owner, 2026-11-20: the words above read
# oddly there).
KEY_REFUSED = (
    "OpenAI doesn't accept this API key. Copy the whole key again, or create a new one in "
    "ChatGPT Ads Manager (Settings)."
)
NO_ACCESS = (
    "OpenAI refused access to this ad account. Check that the account is active and that the "
    "API key belongs to it, or contact our support."
)


class ParamsRefused(ConnectorError):
    """OpenAI refused the request's fields or settings (HTTP 400). Ours to fix at run time; the
    customer's pick when checked in the wizard. `message` is OpenAI's own text."""

    def __init__(self, detail: str, message: str) -> None:
        super().__init__(ErrorKind.BUG, detail)
        self.message = message


def classify(exc: Exception) -> ErrorKind:
    return exc.kind if isinstance(exc, ConnectorError) else ErrorKind.BUG


def api_error(response: requests.Response) -> ConnectorError | None:
    """The error an OpenAI Ads answer carries, or None for a success."""
    status = response.status_code
    if status < 400:
        return None
    message = said(response)
    if status == 401:  # its message quotes the key
        message = code(response) or "key refused"
    detail = f"OpenAI Ads API HTTP {status}: {message}"
    transient = transient_error(status, detail, response.headers)
    if transient is not None:
        return transient
    if status == 401:
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=RECONNECT)
    if status in (403, 404):
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=NO_ACCESS)
    if status in (400, 422):
        return ParamsRefused(detail, message)
    return ConnectorError(ErrorKind.BUG, detail)


def said(response: requests.Response) -> str:
    """OpenAI's words for a failed request, without its "400: " prefix, at most 300
    characters."""
    error = _error(response)
    found = error.get("message") if isinstance(error, dict) else error
    text = " ".join((str(found) if found else response.text).split())
    if text.startswith(f"{response.status_code}: "):
        text = text.removeprefix(f"{response.status_code}: ")
    return text[:300] or response.reason or "no message"


def code(response: requests.Response) -> str:
    """OpenAI's error code (`invalid_api_key`), if it sent one."""
    error = _error(response)
    return str(error.get("code") or "") if isinstance(error, dict) else ""


def _error(response: requests.Response) -> Any:
    try:
        body: Any = response.json()
    except ValueError:
        return None
    return (body.get("error") or body.get("message")) if isinstance(body, dict) else None
