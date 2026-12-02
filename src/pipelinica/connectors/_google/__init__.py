"""Google APIs called with the user's stored Google connection: the token refresh and the errors
every Google API shares. Used by the Google connectors (Sheets, BigQuery, ...).

A family package: connectors may import it; it imports only `base` and `kit`."""

from collections.abc import Mapping

import google.auth.exceptions
import google.auth.transport.requests
import google.oauth2.credentials
import requests

from pipelinica.connectors.base import ConnectorError, Ctx, ErrorKind
from pipelinica.connectors.kit.http import transient_error

TOKEN_URI = "https://oauth2.googleapis.com/token"
RECONNECT = "please refresh the access or contact our support"
# Legacy `runner_logs.py` text for a 401 and for unauthorized_client.
UNAUTHORIZED_CLIENT = (
    "Unauthorized client: cannot get the access. Try to refresh the access or contact our support"
)


def user_credentials(ctx: Ctx) -> google.oauth2.credentials.Credentials:
    """Credentials that get a fresh access token from the stored refresh token on first use.
    The refreshed token is not stored back (legacy never did)."""
    try:
        refresh_token = ctx.credentials["refresh_token"]
        client_id = ctx.app_config["client_id"]
        client_secret = ctx.app_config["client_secret"]
    except KeyError as exc:
        raise ConnectorError(
            ErrorKind.USER_ACTION,
            f"missing {exc.args[0]} for Google credentials",
            user_message=f"Cannot use the Google access: {RECONNECT}",
        ) from None
    return google.oauth2.credentials.Credentials(  # type: ignore[no-untyped-call]
        token=None,
        refresh_token=refresh_token,
        token_uri=TOKEN_URI,
        client_id=client_id,
        client_secret=client_secret,
    )


def authorized_session(ctx: Ctx) -> requests.Session:
    """A `requests` session authorised with `user_credentials`."""
    return google.auth.transport.requests.AuthorizedSession(user_credentials(ctx))  # type: ignore[no-untyped-call]


def refresh_error(exc: google.auth.exceptions.RefreshError) -> ConnectorError:
    text = str(exc)
    if "invalid_grant" in text:
        user = f"Invalid grant: {RECONNECT}"
    elif "unauthorized_client" in text:
        user = UNAUTHORIZED_CLIENT
    else:
        return ConnectorError(ErrorKind.RETRYABLE, f"Google token refresh failed: {text}")
    return ConnectorError(
        ErrorKind.USER_ACTION, f"Google token refresh failed: {text}", user_message=user
    )


def shared_error(
    status: int, api_status: str, detail: str, headers: Mapping[str, str]
) -> ConnectorError | None:
    """Quota, server errors and 401, the same for every Google API; None for the API's own
    cases. `api_status` is the error body's `status` (`RESOURCE_EXHAUSTED`, ...)."""
    if api_status == "RESOURCE_EXHAUSTED":
        status = 429
    error = transient_error(status, detail, headers)
    if error is None and status == 401:
        error = ConnectorError(ErrorKind.USER_ACTION, detail, user_message=UNAUTHORIZED_CLIENT)
    return error
