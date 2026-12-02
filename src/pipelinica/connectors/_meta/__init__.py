"""Meta's Graph API: the version, the long-lived token exchange, the per-run API object, the ad
account list and the error codes every Graph call shares. Used by the Meta connectors (Facebook Ads,
Facebook Lead Ads).

A family package: connectors may import it; it imports only `base` and `kit`."""

import json
from collections.abc import Callable
from typing import Any

import requests
from facebook_business.adobjects.user import User
from facebook_business.api import FacebookAdsApi
from facebook_business.exceptions import FacebookRequestError
from facebook_business.session import FacebookSession

from pipelinica.connectors.base import ConnectorError, Ctx, ErrorKind, Option
from pipelinica.connectors.kit.http import REQUEST_TIMEOUT, network_error, retried

API_VERSION = "v27.0"
GRAPH_URL = "https://graph.facebook.com"

RECONNECT = "Cannot refresh Facebook token. Try to refresh the access or contact our support"
NO_ACCESS = (
    "Missing permissions: make sure You have access to this account "
    "or contact our support to resolve this problem"
)
TOO_MUCH_DATA = "Please reduce the amount of data"
# Graph error codes: https://developers.facebook.com/docs/graph-api/guides/error-handling
TOKEN_CODES = {102, 190, 463, 467}
PERMISSION_CODES = {10, *range(200, 300)}
RATE_LIMIT_CODES = {4, 17, 32, 341, 613, *range(80000, 80015)}
TRANSIENT_CODES = {1, 2}


def classify(exc: Exception) -> ErrorKind:
    return to_connector_error(exc).kind


def to_connector_error(exc: Exception) -> ConnectorError:
    """Maps SDK and network errors to classified errors with the legacy customer messages."""
    if isinstance(exc, ConnectorError):
        return exc
    if isinstance(exc, requests.RequestException):
        return network_error("Graph", exc)
    if not isinstance(exc, FacebookRequestError):
        return ConnectorError(ErrorKind.BUG, f"{type(exc).__name__}: {exc}")
    code = exc.api_error_code()
    message = str(exc.api_error_message() or "")
    detail = f"Graph error {code}/{exc.api_error_subcode()} (HTTP {exc.http_status()}): {message}"
    if code in TOKEN_CODES:
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=RECONNECT)
    if code in PERMISSION_CODES or "does not exist" in message or "missing permission" in message:
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=NO_ACCESS)
    if code in RATE_LIMIT_CODES:
        return ConnectorError(ErrorKind.RATE_LIMITED, detail, retry_after=_regain_seconds(exc))
    if code in TRANSIENT_CODES or exc.api_transient_error() or (exc.http_status() or 0) >= 500:
        return ConnectorError(ErrorKind.RETRYABLE, detail)
    if TOO_MUCH_DATA in message:
        return ConnectorError(ErrorKind.RETRYABLE, detail)
    return ConnectorError(ErrorKind.BUG, detail)


def exchange_token(ctx: Ctx, sleep: Callable[[float], None]) -> str:
    """Swaps the stored token for a fresh long-lived one and stores it, as legacy did on every
    run. This keeps the 60-day token alive."""
    try:
        token = ctx.credentials["access_token"]
        app_id, app_secret = ctx.app_config["app_id"], ctx.app_config["app_secret"]
    except KeyError as exc:
        raise ConnectorError(
            ErrorKind.USER_ACTION, f"missing {exc.args[0]}", user_message=RECONNECT
        ) from None

    def call() -> dict[str, Any]:
        try:
            response = requests.get(
                f"{GRAPH_URL}/{API_VERSION}/oauth/access_token",
                params={
                    "grant_type": "fb_exchange_token",
                    "client_id": app_id,
                    "client_secret": app_secret,
                    "fb_exchange_token": token,
                },
                timeout=REQUEST_TIMEOUT,
            )
        except requests.RequestException as exc:
            raise to_connector_error(exc) from exc
        body: dict[str, Any] = response.json()
        if response.status_code >= 500:
            raise ConnectorError(
                ErrorKind.RETRYABLE, f"token exchange: HTTP {response.status_code}"
            )
        if "access_token" not in body:
            error = body.get("error", {})
            raise ConnectorError(
                ErrorKind.USER_ACTION,
                f"token exchange failed: {error.get('code')} {error.get('message')}",
                user_message=RECONNECT,
            )
        return body

    fresh = retried(call, ctx, classify=classify, sleep=sleep)
    # The answer replaces the stored token whole, and the connection's level (`scope`, what the
    # person allowed when connecting) is not in it: keep it.
    if "scope" in ctx.credentials:
        fresh = {**fresh, "scope": ctx.credentials["scope"]}
    ctx.save_credentials(fresh)
    return str(fresh["access_token"])


def connect(token: str, ctx: Ctx) -> FacebookAdsApi:
    """An API object for this run only (not the SDK's process-wide default)."""
    session = FacebookSession(
        ctx.app_config["app_id"], ctx.app_config["app_secret"], token, timeout=REQUEST_TIMEOUT
    )
    return FacebookAdsApi(session, api_version=API_VERSION)


def stored_token(ctx: Ctx) -> str:
    """The connection's token as stored (the wizard uses it without an exchange)."""
    token = ctx.credentials.get("access_token")
    if not token:
        raise ConnectorError(ErrorKind.USER_ACTION, "missing access_token", user_message=RECONNECT)
    return str(token)


def ad_accounts(ctx: Ctx, sleep: Callable[[float], None]) -> list[Option]:
    """The ad accounts the connected Facebook user can read (every page, unlike legacy's first
    1000), by name. Uses the stored token as it is: no exchange in the wizard."""
    api = connect(stored_token(ctx), ctx)

    def accounts() -> list[Option]:
        found = User(fbid="me", api=api).get_ad_accounts(fields=["name"], params={"limit": 500})
        return [Option(id=str(a["id"]), label=str(a.get("name") or a["id"])) for a in found]

    try:
        listed = retried(accounts, ctx, classify=classify, sleep=sleep)
    except Exception as exc:
        raise to_connector_error(exc) from exc
    return sorted(listed, key=lambda option: (option.label.casefold(), option.id))


def _regain_seconds(exc: FacebookRequestError) -> float | None:
    """Seconds until Meta lifts the throttle, from the business use case usage header."""
    # The SDK keeps response headers only in a private attribute.
    headers = getattr(exc, "_http_headers", None) or {}
    raw = headers.get("x-business-use-case-usage") or headers.get("X-Business-Use-Case-Usage")
    if not raw:
        return None
    try:
        usage = json.loads(raw)
        minutes = max(
            float(entry.get("estimated_time_to_regain_access", 0))
            for entries in usage.values()
            for entry in entries
        )
    except (ValueError, AttributeError, TypeError):
        return None
    return minutes * 60 if minutes > 0 else None
