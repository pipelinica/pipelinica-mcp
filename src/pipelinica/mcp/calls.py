"""The tool call being answered, for its log entries (docs/mcp.md, section 14): the server sets
its fields (`call`, `tool`, `grant`...) while the call runs, and the app's log formatter adds
them to every entry (engine/logs.py). Kept here, in the public code, so the server imports
nothing of the app."""

import contextlib
from collections.abc import Iterator
from contextvars import ContextVar

_FIELDS: ContextVar[dict[str, str] | None] = ContextVar("mcp_call", default=None)


@contextlib.contextmanager
def answering(**fields: str) -> Iterator[None]:
    """Marks the block as one tool call with `fields`."""
    token = _FIELDS.set(dict(fields))
    try:
        yield
    finally:
        _FIELDS.reset(token)


def fields() -> dict[str, str]:
    """The current call's fields, or none outside a call."""
    return dict(_FIELDS.get() or {})


def add(**more: str) -> None:
    """Adds `more` to the current call's fields (such as whether a report came from the cache);
    nothing outside a call."""
    found = _FIELDS.get()
    if found is not None:
        found.update(more)
