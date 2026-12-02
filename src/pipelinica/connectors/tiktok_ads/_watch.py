"""TikTok's report name lists, as its developer portal serves them (the weekly API check,
`api_watch()` in connector.py): four pages whose `data.content_data` is Markdown tables, one
row per metric or dimension. Facts only: names, the type word, whether TikTok flags the name."""

import json
import re
from collections.abc import Iterator

from pipelinica.connectors.kit.signals import ApiName

PORTAL = "https://business-api.tiktok.com/gateway/api/doc/client/node/get/v2/"
VERSION = "1.3"
# (page slug, the type word of its names: None when the table has a Type column)
PAGES: tuple[tuple[str, str | None], ...] = (
    ("basic-reports-supported-metrics", None),
    ("basic-reports-supported-dimensions", "dimension"),
    ("audience-reports-supported-metrics", None),
    ("audience-reports-supported-dimensions", "dimension"),
)
NAME = re.compile(r"[a-z][a-z0-9_]*")
# A table of names starts with one of these headers (the others explain grouping rules and
# differences between versions).
HEADERS = ("field", "dimension name")


def page_url(slug: str) -> str:
    return f"{PORTAL}?content_slug={slug}&version={VERSION}"


SOURCES = tuple(page_url(slug) for slug, _ in PAGES)


def page_markdown(body: str, url: str) -> str:
    """The Markdown of a portal answer. Raises ValueError when TikTok answered an error."""
    data = json.loads(body)
    text = (data.get("data") or {}).get("content_data")
    if data.get("code") != 0 or not isinstance(text, str):
        raise ValueError(f"TikTok's docs portal answered {url} without a page: {data.get('code')}")
    return text


def names_of(text: str, kind: str | None) -> list[ApiName]:
    """Every name of every table of names on the page. `kind` is the type word for tables
    without a Type column (dimensions; SKAN metrics list no type)."""
    found: list[ApiName] = []
    for header, rows in _tables(text):
        if header[0].lower() not in HEADERS:
            continue
        type_at = next((n for n, h in enumerate(header) if h.lower() == "type"), None)
        flagged = ""  # a group's heading row carries the flag for the rows below it
        for cells in rows:
            name = cells[0].replace("`", "").split(" ")[0].split("{")[0].strip()
            if not any(cells[1:]) and "{" in cells[0]:  # "Page View {-deprecated}   | | |"
                flagged = _flag(cells[0])
                continue
            if not any(cells[1:]):
                flagged = ""
                continue
            if not NAME.fullmatch(name):
                continue
            kind_word = cells[type_at] if type_at is not None and type_at < len(cells) else kind
            found.append(
                ApiName(name, type=kind_word or None, deprecated=_flag(cells[0]) or flagged)
            )
    return found


def _flag(cell: str) -> str:
    """TikTok's own words in a name's `{-deprecated}` or `{-To be deprecated}` tag."""
    tag = re.search(r"\{-?([^}]*deprecated[^}]*)\}", cell, flags=re.IGNORECASE)
    return " ".join(tag[1].split()) if tag else ""


def _tables(text: str) -> Iterator[tuple[list[str], list[list[str]]]]:
    """The `xtable` blocks as (header cells, body rows). Some rows start with `#|`."""
    inside = False
    lines: list[list[str]] = []
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("```xtable"):
            inside, lines = True, []
        elif inside and stripped.startswith("```"):
            inside = False
            if len(lines) >= 2:
                yield lines[0], lines[2:]
        elif inside and stripped.lstrip("#").startswith("|"):
            lines.append(_cells(stripped.lstrip("#")))


def _cells(line: str) -> list[str]:
    inner = line.strip().removeprefix("|").removesuffix("|")
    return [re.sub(r"\{\s*\d+%\s*\}", "", c).strip() for c in re.split(r"(?<!\\)\|", inner)]
