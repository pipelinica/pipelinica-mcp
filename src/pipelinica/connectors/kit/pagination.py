"""Iterate over a cursor-paginated API."""

from collections.abc import Callable, Hashable, Iterable, Iterator

from pipelinica.connectors.base import ConnectorError, ErrorKind


def paginate[T, C: Hashable](
    fetch_page: Callable[[C | None], tuple[Iterable[T], C | None]],
    *,
    max_pages: int = 10_000,
) -> Iterator[T]:
    """Yields every item across pages.

    ``fetch_page(cursor)`` returns ``(items, next_cursor)``. The first call gets ``None``, and a
    ``None`` next cursor ends the iteration. A repeated cursor or more than ``max_pages`` pages
    raises ``ConnectorError(BUG)`` instead of looping forever.
    """
    cursor: C | None = None
    seen: set[C] = set()
    for _ in range(max_pages):
        items, next_cursor = fetch_page(cursor)
        yield from items
        if next_cursor is None:
            return
        if next_cursor in seen:
            raise ConnectorError(ErrorKind.BUG, f"pagination cursor repeated: {next_cursor!r}")
        seen.add(next_cursor)
        cursor = next_cursor
    raise ConnectorError(ErrorKind.BUG, f"more than {max_pages} pages")
