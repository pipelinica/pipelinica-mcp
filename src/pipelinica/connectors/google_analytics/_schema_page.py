"""The weekly API check's reader: Google's public API schema page of the GA4 Data API, whose
"Dimensions" and "Metrics" tables list every name a report can ask for (first cell: the API
name). The tables under "Custom dimensions", "Custom channel groups" and "Custom metrics" give
name patterns per property (`customEvent:parameter_name`), not names: they are skipped."""

from html.parser import HTMLParser

from pipelinica.connectors.kit import signals

PAGE = "https://developers.google.com/analytics/devguides/reporting/data/v1/api-schema"
SECTIONS = {"dimensions": "dimension", "metrics": "metric"}


class _Tables(HTMLParser):
    """The first cell of each body row, under the h2 section it is in."""

    def __init__(self) -> None:
        super().__init__()
        self.section: str | None = None
        self.rows: list[tuple[str, str]] = []
        self._cell: list[str] | None = None
        self._first: str | None = None
        self._in_row = False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        found = dict(attrs).get("id") or ""
        if tag == "h2":
            self.section = found
        elif tag == "h3" and found.startswith("custom-"):
            self.section = None
        elif tag == "tr":
            self._in_row, self._first = True, None
        elif tag == "td" and self._in_row and self._first is None:
            self._cell = []

    def handle_endtag(self, tag: str) -> None:
        if tag == "td" and self._cell is not None:
            self._first = " ".join("".join(self._cell).split())
            self._cell = None
        elif tag == "tr" and self._in_row:
            self._in_row = False
            if self.section in SECTIONS and self._first:
                self.rows.append((self.section, self._first))

    def handle_data(self, data: str) -> None:
        if self._cell is not None:
            self._cell.append(data)


def names(html: str) -> tuple[signals.ApiName, ...]:
    """Every dimension and metric the page lists, typed `dimension` or `metric`. Raises when
    either table is missing: a changed page is a lost signal, not a removal."""
    tables = _Tables()
    tables.feed(html)
    found = tuple(
        signals.ApiName(name, type=SECTIONS[section])
        for section, name in tables.rows
        if name.replace("_", "").isalnum()  # an API name, not a header or a sentence
    )
    for kind in SECTIONS.values():
        if not any(n.type == kind for n in found):
            raise ValueError(f"no {kind} table on {PAGE}")
    return found


def watch(ctx: signals.WatchCtx) -> signals.ApiWatch:
    """What the schema page lists now. Google publishes no end date for v1beta."""
    return signals.ApiWatch(source=PAGE, names=names(signals.fetch(ctx.http, PAGE)))
