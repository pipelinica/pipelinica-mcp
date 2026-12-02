"""One async Insights report. The Graph API's shared parts (version, token, errors) are in
the `_meta` family package."""

import copy
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from facebook_business.adobjects.adaccount import AdAccount
from facebook_business.api import FacebookAdsApi

from pipelinica.connectors._meta import TOO_MUCH_DATA, classify, to_connector_error
from pipelinica.connectors.base import ConnectorError, Ctx, ErrorKind, Period, Window
from pipelinica.connectors.kit import http
from pipelinica.connectors.kit.polling import poll_until
from pipelinica.connectors.kit.retry import call_with_retry

JOB_TIMEOUT = 1800.0
FIRST_LIMIT = 1000
MIN_LIMIT = 50

# Ads in every state, so paused, archived and deleted ads keep reporting (legacy list).
EFFECTIVE_STATUSES = [
    "ACTIVE", "PAUSED", "DELETED", "PENDING_REVIEW", "DISAPPROVED", "PREAPPROVED",
    "PENDING_BILLING_INFO", "CAMPAIGN_PAUSED", "ARCHIVED", "ADSET_PAUSED", "IN_PROCESS",
    "WITH_ISSUES",
]  # fmt: skip
RUNNING = {"Job Not Started", "Job Started", "Job Running"}


def report_params(
    window: Window,
    fields: Sequence[str],
    breakdowns: Sequence[str],
    level: str = "ad",
    *,
    action_type: bool = True,
) -> dict[str, Any]:
    """The Insights request. Without `action_type`, it asks for no action breakdown: Facebook
    applies `action_type` by default, and refuses some breakdowns beside it. A longer-period
    window asks `all_days`: one row per object for the whole range, counted by Facebook (reach
    and the other unique values), dated by the range's first day."""
    return {
        "level": level,
        "time_increment": 1 if window.period is Period.DAY else "all_days",
        "time_range": {"since": window.start.isoformat(), "until": window.end.isoformat()},
        "action_attribution_windows": ["7d_click"],
        "fields": list(fields),
        "breakdowns": list(breakdowns),
        **({} if action_type else {"action_breakdowns": []}),
        "filtering": [
            {"field": "ad.effective_status", "operator": "IN", "value": EFFECTIVE_STATUSES}
        ],
    }


def run_report(
    api: FacebookAdsApi,
    account_id: str,
    params: Mapping[str, Any],
    ctx: Ctx,
    sleep: Callable[[float], None],
    clock: Callable[[], float] = time.monotonic,
) -> list[dict[str, Any]]:
    """Runs one async Insights report and returns all its rows."""

    def retried[T](fn: Callable[[], T]) -> T:
        return http.retried(fn, ctx, classify=classify, sleep=sleep)

    account = AdAccount(account_id, api=api)
    # The SDK adds to the params it is given.
    job = retried(lambda: account.get_insights_async(params=copy.deepcopy(dict(params))))

    def status() -> Mapping[str, Any] | None:
        current = retried(lambda: job.api_get())
        state = current["async_status"]
        if state in RUNNING:
            return None
        if state != "Job Completed" or current["async_percent_completion"] < 100:
            raise ConnectorError(ErrorKind.RETRYABLE, f"Insights job ended with {state!r}")
        return dict(current)

    poll_until(
        status,
        interval=2.0,
        timeout=min(JOB_TIMEOUT, ctx.remaining_seconds()),
        max_interval=30.0,
        sleep=sleep,
        clock=clock,
    )

    # "Please reduce the amount of data" (error code 1) halves the page size at once instead of
    # being retried as a transient error.
    def results_classify(exc: Exception) -> ErrorKind:
        return ErrorKind.BUG if TOO_MUCH_DATA in str(exc) else classify(exc)

    def rows(limit: int) -> list[dict[str, Any]]:
        return [dict(row) for row in job.get_result(params={"limit": limit})]

    limit = FIRST_LIMIT
    while True:
        try:
            return call_with_retry(
                lambda: rows(limit),  # noqa: B023 (called before `limit` changes)
                classify=results_classify,
                remaining_seconds=ctx.remaining_seconds,
                sleep=sleep,
            )
        except Exception as exc:
            if TOO_MUCH_DATA not in str(exc):
                raise
            if limit // 2 < MIN_LIMIT:
                raise to_connector_error(exc) from exc
            limit //= 2
