"""Retry with exponential backoff and full jitter, for calls that can fail transiently."""

import logging
import random
import time
from collections.abc import Callable

from pipelinica.connectors.base import ConnectorError, ErrorKind

logger = logging.getLogger("pipelinica.connectors.retry")
RETRY_KINDS = frozenset({ErrorKind.RETRYABLE, ErrorKind.RATE_LIMITED})


def call_with_retry[T](
    fn: Callable[[], T],
    *,
    classify: Callable[[Exception], ErrorKind],
    attempts: int = 5,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    remaining_seconds: Callable[[], float] | None = None,
    sleep: Callable[[float], None] = time.sleep,
    jitter: Callable[[], float] = random.random,
    label: str = "",
) -> T:
    """Calls ``fn`` and retries it while ``classify`` says the error is retryable or a quota hit.

    Waits a random time up to ``base_delay * 2**(attempt - 1)`` (capped at ``max_delay``), or the
    ``retry_after`` the platform sent. Gives up, re-raising the last error, after ``attempts``
    calls or when the next wait would pass the run deadline (``remaining_seconds``).
    """
    if attempts < 1:
        raise ValueError("attempts must be at least 1")
    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except Exception as exc:
            if classify(exc) not in RETRY_KINDS or attempt == attempts:
                raise
            delay = _delay(exc, attempt, base_delay, max_delay, jitter)
            if remaining_seconds is not None and delay >= remaining_seconds():
                raise
            if classify(exc) is ErrorKind.RATE_LIMITED:
                # A quota hit that a retry absorbs leaves no failure to log: this is its trace.
                logger.info(
                    "%squota hit, waiting %.1f s (attempt %d of %d)",
                    f"{label}: " if label else "",
                    delay,
                    attempt,
                    attempts,
                )
            sleep(delay)
    raise AssertionError("unreachable")


def _delay(
    exc: Exception,
    attempt: int,
    base_delay: float,
    max_delay: float,
    jitter: Callable[[], float],
) -> float:
    if isinstance(exc, ConnectorError) and exc.retry_after is not None:
        return min(exc.retry_after, max_delay)
    return jitter() * min(max_delay, base_delay * 2.0 ** (attempt - 1))
