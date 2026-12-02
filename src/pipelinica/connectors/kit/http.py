"""HTTP pieces every connector needs: the timeout, network failures, quota and server errors,
and the retry wiring."""

import time
from collections.abc import Callable, Mapping

import requests

from pipelinica.connectors.base import ConnectorError, Ctx, ErrorKind
from pipelinica.connectors.kit.retry import call_with_retry

REQUEST_TIMEOUT = 120.0


def network_error(api: str, exc: requests.RequestException) -> ConnectorError:
    """A request that got no answer, as a retryable error. Not the exception text: it can hold
    the request URL, whose query may carry a token or an app secret."""
    return ConnectorError(ErrorKind.RETRYABLE, f"{api} request failed ({type(exc).__name__})")


def transient_error(status: int, detail: str, headers: Mapping[str, str]) -> ConnectorError | None:
    """HTTP 429 (quota, waiting `Retry-After` when sent) and 5xx as retryable errors; None for
    any other status."""
    if status == 429:
        return ConnectorError(ErrorKind.RATE_LIMITED, detail, retry_after=retry_after(headers))
    if status >= 500:
        return ConnectorError(ErrorKind.RETRYABLE, detail)
    return None


def retry_after(headers: Mapping[str, str]) -> float | None:
    """The `Retry-After` header in seconds (the HTTP-date form is ignored)."""
    value = headers.get("Retry-After")
    return float(value) if value and value.isdigit() else None


def kind_of(exc: Exception) -> ErrorKind:
    """The kind of a classified error; anything else is a bug."""
    return exc.kind if isinstance(exc, ConnectorError) else ErrorKind.BUG


def retried[T](
    fn: Callable[[], T],
    ctx: Ctx,
    *,
    classify: Callable[[Exception], ErrorKind] = kind_of,
    sleep: Callable[[float], None] = time.sleep,
    base_delay: float = 1.0,
    label: str = "",
) -> T:
    """`call_with_retry` within the run's deadline; `base_delay` sets how long the first wait can
    be (it doubles each time): a per-minute quota wants longer ones than a passing failure;
    `label` names the platform in the log line of a quota hit."""
    return call_with_retry(
        fn,
        classify=classify,
        remaining_seconds=ctx.remaining_seconds,
        sleep=sleep,
        base_delay=base_delay,
        label=label,
    )
