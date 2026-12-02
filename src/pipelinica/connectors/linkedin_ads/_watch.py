"""LinkedIn's metric and pivot name lists, as its Ads Reporting schema page serves them on
learn.microsoft.com (the weekly API check, `api_watch()` in connector.py): the "Metrics
Available" table (name, type) and the pivot enums of the analytics and statistics finders'
parameter tables. Facts only: names and the type word."""

import html
import re

from pipelinica.connectors.kit.signals import ApiName

PAGE = (
    "https://learn.microsoft.com/en-us/linkedin/marketing/integrations/ads-reporting/"
    "ads-reporting-schema?view=li-lms-{year}-{month}"
)
# The table's rows that are the response's own parts, not metrics.
NOT_METRICS = frozenset({"dateRange", "pivotValues"})
# The pivot the docs name in prose only ("... MEMBER_COUNTY ..."), which the API takes
# (checked live 2026-11-22: `urn:li:geo` values of counties).
PROSE_PIVOTS = ("MEMBER_COUNTY",)
ROW = re.compile(r"<tr>\s*<td>(.*?)</td>\s*<td>(.*?)</td>", re.DOTALL)
PIVOT_CELL = re.compile(r"<td>pivots?\.value</td>\s*<td>(.*?)</td>", re.DOTALL)
PIVOT_ITEM = re.compile(r"<li>\s*([A-Z][A-Z0-9_]+)\s*[-:]")
TYPE_WORD = re.compile(r"\b(long|double|BigDecimal)\b")


def page_url(api_version: str) -> str:
    """The schema page of a version (`202611`: the `li-lms-2026-11` moniker)."""
    return PAGE.format(year=api_version[:4], month=api_version[4:6])


def _text(cell: str) -> str:
    return html.unescape(re.sub(r"<[^>]+>", "", cell)).strip()


def _section(page: str, anchor: str) -> str:
    """The page from the heading `anchor` to the end of its first table."""
    start = page.find(f'id="{anchor}"')
    if start < 0:
        raise ValueError(f"no section {anchor!r}: has the page's layout changed?")
    end = page.find("</table>", start)
    return page[start : end if end >= 0 else len(page)]


def metrics_of(page: str) -> list[ApiName]:
    """The metrics of the "Metrics Available" table, with LinkedIn's type word."""
    found = []
    for name, type_cell in ROW.findall(_section(page, "metrics-available")):
        field = _text(name)
        if not field or field in NOT_METRICS or not re.fullmatch(r"[A-Za-z][A-Za-z0-9]*", field):
            continue
        word = TYPE_WORD.search(_text(type_cell))
        found.append(ApiName(field, type=word[1] if word else None))
    return found


def pivots_of(page: str) -> list[ApiName]:
    """The pivot enum values of both finders, each once."""
    found: dict[str, ApiName] = {}
    for anchor in ("analytics-finder-query-parameters", "statistics-finder-query-parameters"):
        cell = PIVOT_CELL.search(_section(page, anchor))
        if cell is None:
            raise ValueError(f"no pivot row in {anchor!r}: has the page's layout changed?")
        for name in PIVOT_ITEM.findall(cell[1]):
            found.setdefault(name, ApiName(name))
    return list(found.values())
