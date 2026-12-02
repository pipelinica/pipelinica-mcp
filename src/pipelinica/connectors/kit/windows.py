"""Split date ranges into chunks an API accepts."""

from pipelinica.connectors.base import Window


def split_window(window: Window, max_days: int) -> list[Window]:
    """Splits ``window`` into consecutive windows of at most ``max_days`` days, oldest first.
    A window of longer periods splits only between them: a chunk holds whole periods, at least
    one even when it is longer than ``max_days`` (a period's unique counts can't be split)."""
    if max_days < 1:
        raise ValueError("max_days must be at least 1")
    chunks: list[Window] = []
    for part in window.periods():
        last = chunks[-1] if chunks else None
        if last is not None and (part.end - last.start).days < max_days:
            chunks[-1] = Window(last.start, part.end, window.period)
        else:
            chunks.append(part)
    return chunks
