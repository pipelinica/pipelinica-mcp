"""TikTok's error answers. The Marketing API answers HTTP 200 with a non-zero `code` for most
errors. Seen on 2026-11-12: 40002 invalid parameter, 40105 "Access token is incorrect or has been
revoked", 40001 no permission for an endpoint. The other codes below are from TikTok's code list
as third parties quote it (the official page could not be read): match messages too."""

import requests

from pipelinica.connectors.base import ConnectorError, ErrorKind
from pipelinica.connectors.kit.http import transient_error

RECONNECT = "Cannot get access to TikTok. Try to refresh the access or contact our support"
NO_ACCESS = (
    "Missing permissions: make sure You have access to this advertiser "
    "or contact our support to resolve this problem"
)
RATE_LIMIT_CODES = frozenset({40100, 40133})
RATE_LIMIT_WORDS = ("too frequent", "too many", "rate limit")
TOKEN_CODES = frozenset({40102, 40104, 40105})
PERMISSION_CODES = frozenset({40001})


INVALID_PARAMETERS = 40002


class ParamsRefused(ConnectorError):
    """TikTok refused the report's parameters (40002): its `message` names the dimensions or
    metrics, as in "Invalid value for dimensions: ['campaign_id', 'age', 'country_code'] is not
    supported." Ours to fix at run time; the customer's pick when checked in the wizard."""

    def __init__(self, detail: str, message: str) -> None:
        super().__init__(ErrorKind.BUG, detail)
        self.message = message


def classify(exc: Exception) -> ErrorKind:
    return exc.kind if isinstance(exc, ConnectorError) else ErrorKind.BUG


def api_error(response: requests.Response) -> ConnectorError | None:
    """The error a TikTok answer carries, or None when it is a success (code 0)."""
    try:
        body = response.json()
    except ValueError:
        body = None
    body = body if isinstance(body, dict) else {}
    code, message = body.get("code"), str(body.get("message") or "")
    detail = (
        f"TikTok API HTTP {response.status_code}, code {code}: {message or response.text[:200]}"
    )
    transient = transient_error(response.status_code, detail, response.headers)
    if transient is not None:
        return transient
    if response.status_code < 400 and code == 0:
        return None
    text = message.lower()
    if code in RATE_LIMIT_CODES or any(word in text for word in RATE_LIMIT_WORDS):
        return ConnectorError(ErrorKind.RATE_LIMITED, detail)
    if code in TOKEN_CODES or "access token" in text:
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=RECONNECT)
    if code in PERMISSION_CODES or "permission" in text:
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=NO_ACCESS)
    if isinstance(code, int) and 50000 <= code < 60000:
        return ConnectorError(ErrorKind.RETRYABLE, detail)
    if code == INVALID_PARAMETERS:
        return ParamsRefused(detail, message)
    return ConnectorError(ErrorKind.BUG, detail)
