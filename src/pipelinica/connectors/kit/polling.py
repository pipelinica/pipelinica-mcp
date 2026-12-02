"""Wait for something to become ready, such as an async report, with a timeout."""

import time
from collections.abc import Callable

from pipelinica.connectors.base import ConnectorError, ErrorKind


def poll_until[T](
    check: Callable[[], T | None],
    *,
    interval: float,
    timeout: float,
    backoff: float = 1.5,
    max_interval: float = 60.0,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> T:
    """Calls ``check`` until it returns something other than None, and returns that.

    Waits ``interval`` seconds between calls, growing by ``backoff`` up to ``max_interval``.
    Raises ``ConnectorError(RETRYABLE)`` once ``timeout`` seconds have passed. Pass
    ``min(your_limit, ctx.remaining_seconds())`` as the timeout.
    """
    deadline = clock() + timeout
    wait = interval
    while True:
        result = check()
        if result is not None:
            return result
        left = deadline - clock()
        if left <= 0:
            raise ConnectorError(ErrorKind.RETRYABLE, f"not ready after {timeout:g} s")
        sleep(min(wait, left))
        wait = min(wait * backoff, max_interval)
