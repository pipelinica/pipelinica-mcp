"""Reading what platforms publish about their own APIs, for a connector's `api_watch()`
(connectors/watch.py; `pipelinica fields watch`, docs/runbook.md). Connectors may import only
`base` and `kit`, so the watch's types come from here too.

Every helper raises on what it can't read (an HTTP error, a changed layout): the weekly check
reports a lost signal instead of "everything was removed". Readers keep facts only (names,
types, dates), never a spec's text.
"""

import datetime as dt
import json
import re
import xml.etree.ElementTree as ElementTree
from collections.abc import Iterable, Iterator, Mapping
from typing import Any

import requests

from pipelinica.connectors.kit.http import REQUEST_TIMEOUT
from pipelinica.connectors.watch import ApiName, ApiNote, ApiVersions, ApiWatch, WatchCtx

__all__ = [
    "ApiName",
    "ApiNote",
    "ApiVersions",
    "ApiWatch",
    "WatchCtx",
    "atom_entries",
    "discovery_names",
    "discovery_revision",
    "discovery_watch",
    "fetch",
    "github_raw",
    "markdown_table",
    "proto_fields",
    "published_day",
]

GITHUB_RAW = "https://raw.githubusercontent.com"
# Atom's XML namespace.
ATOM = "{http://www.w3.org/2005/Atom}"
# The platform's words when it flags a name, cut to this length for the report.
WORDS = 160


def fetch(http: requests.Session, url: str) -> str:
    """The text of a public file or page (no credentials)."""
    response = http.get(url, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()
    return response.text


def github_raw(http: requests.Session, repo: str, path: str, ref: str = "main") -> str:
    """A file of a public GitHub repository (`owner/name`), as committed on `ref`. Raw files
    count against no API quota."""
    return fetch(http, f"{GITHUB_RAW}/{repo}/{ref}/{path}")


# Google's discovery documents (Sheets, BigQuery, ...) --------------------------------------------


def discovery_revision(doc: Mapping[str, Any]) -> dt.date:
    """The day the document was last generated (its `revision`, `YYYYMMDD`)."""
    return dt.datetime.strptime(str(doc["revision"]), "%Y%m%d").date()


def discovery_names(
    doc: Mapping[str, Any], schemas: Iterable[str], methods: Iterable[str]
) -> tuple[ApiName, ...]:
    """What a connector uses of a discovery document, as names a change of which the weekly
    check reports: every property of `schemas` (`ValueRange.values`), every method of `methods`
    by its id (`sheets.spreadsheets.values.get`) and its parameters (`...get?majorDimension`),
    and their enum values (`ValueRange.majorDimension=ROWS`). Types are the document's words
    (`string/int64`, `array<Sheet>`); `deprecated` its words for a flagged name. A schema or
    method missing from the document lists nothing, so its names show as removed."""
    found: list[ApiName] = []
    defined = doc.get("schemas") or {}
    for schema in schemas:
        properties = (defined.get(schema) or {}).get("properties") or {}
        for name, spec in properties.items():
            found += _described(f"{schema}.{name}", spec)
    known = dict(_methods(doc.get("resources") or {}))
    for method_id in methods:
        method = known.get(method_id)
        if method is None:
            continue
        found.append(
            ApiName(
                method_id,
                type=f"{method.get('httpMethod', '')} {method.get('path', '')}",
                deprecated=_words(method),
            )
        )
        for name, spec in (method.get("parameters") or {}).items():
            found += _described(f"{method_id}?{name}", spec)
    return tuple(found)


def discovery_watch(
    ctx: WatchCtx, url: str, schemas: Iterable[str], methods: Iterable[str], title: str
) -> ApiWatch:
    """A discovery document read as a signal: the names `discovery_names` lists, and a note
    when the document was revised after `ctx.since` (titled `title`). It publishes no version
    dates."""
    doc = json.loads(fetch(ctx.http, url))
    revised = discovery_revision(doc)
    notes = (ApiNote(revised, f"{title}: the API description changed", url),)
    return ApiWatch(
        source=url,
        names=discovery_names(doc, schemas, methods),
        notes=notes if revised > ctx.since else (),
    )


def _described(name: str, spec: Mapping[str, Any]) -> list[ApiName]:
    found = [ApiName(name, type=_type(spec), deprecated=_words(spec))]
    values = spec.get("enum") or spec.get("items", {}).get("enum") or []
    flags = spec.get("enumDeprecated") or spec.get("items", {}).get("enumDeprecated") or []
    for n, value in enumerate(values):
        flagged = n < len(flags) and flags[n] is True
        found.append(ApiName(f"{name}={value}", deprecated="deprecated" if flagged else ""))
    return found


def _type(spec: Mapping[str, Any]) -> str:
    if "$ref" in spec:
        return str(spec["$ref"])
    kind = str(spec.get("type", ""))
    if kind == "array":
        return f"array<{_type(spec.get('items') or {})}>"
    return f"{kind}/{spec['format']}" if spec.get("format") else kind


def _words(spec: Mapping[str, Any]) -> str:
    """The description of a flagged name, cut short: what the platform says about it."""
    if spec.get("deprecated") is not True:
        return ""
    said = " ".join(str(spec.get("description") or "deprecated").split())
    return said if len(said) <= WORDS else said[: WORDS - 3] + "..."


def _methods(resources: Mapping[str, Any]) -> Iterator[tuple[str, Mapping[str, Any]]]:
    for resource in resources.values():
        for method in (resource.get("methods") or {}).values():
            yield str(method.get("id", "")), method
        yield from _methods(resource.get("resources") or {})


# Markdown, feeds and protos ------------------------------------------------------------------


def markdown_table(text: str, after: str = "") -> list[dict[str, str]]:
    """The rows of the first pipe table in `text` (the first after the line containing `after`,
    when given), each as {header: cell}, the cells' Markdown (emphasis, links, escapes) reduced
    to text. Rows between the header and its `|---|` line are left out. Raises ValueError when
    there is no such table."""
    lines = text.splitlines()
    if after:
        start = next((n for n, line in enumerate(lines) if after in line), None)
        if start is None:
            raise ValueError(f"no line containing {after!r}")
        lines = lines[start + 1 :]
    table: list[str] = []
    for line in lines:
        if line.strip().startswith("|"):
            table.append(line.strip())
        elif table:
            break
    rule = next((n for n, line in enumerate(table) if re.fullmatch(r"[|:\-\s]+", line)), None)
    if not table or rule is None:
        raise ValueError("no table" + (f" after {after!r}" if after else ""))
    headers = _cells(table[0])
    return [
        dict(zip(headers, [*_cells(line), *[""] * len(headers)], strict=False))
        for line in table[rule + 1 :]
    ]


def _cells(line: str) -> list[str]:
    inner = line.strip().removeprefix("|").removesuffix("|")
    return [_text(cell) for cell in re.split(r"(?<!\\)\|", inner)]


def _text(cell: str) -> str:
    cell = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", cell)  # a link: its text
    cell = re.sub(r"\\(.)", r"\1", cell.replace("**", "").replace("__", ""))
    return " ".join(cell.split())


MONTHS = {
    name: number
    for number, name in enumerate(
        (
            "january", "february", "march", "april", "may", "june", "july", "august",
            "september", "october", "november", "december",
        ),
        start=1,
    )
}  # fmt: skip


def published_day(text: str) -> dt.date | None:
    """A date as docs write it: "October 14, 2026", "2026-10-14", or a month alone ("November
    2027": its first day). None when the text holds none."""
    found = re.search(r"\b(\d{4})-(\d{2})-(\d{2})\b", text)
    if found:
        return dt.date(int(found[1]), int(found[2]), int(found[3]))
    for found in re.finditer(r"\b([A-Za-z]+)\s+(?:(\d{1,2}),\s*)?(\d{4})\b", text):
        month = MONTHS.get(found[1].lower())
        if month is not None:
            return dt.date(int(found[3]), month, int(found[2] or 1))
    return None


def atom_entries(text: str, since: dt.date | None = None) -> tuple[ApiNote, ...]:
    """An Atom feed's entries as notes (the day each was updated, else published; its title;
    its link), in the feed's order; with `since`, those dated after it only."""
    root = ElementTree.fromstring(text)
    if root.tag != f"{ATOM}feed":
        raise ValueError(f"not an Atom feed: {root.tag}")
    found = []
    for entry in root.iter(f"{ATOM}entry"):
        stamp = entry.findtext(f"{ATOM}updated") or entry.findtext(f"{ATOM}published") or ""
        day = dt.datetime.fromisoformat(stamp.strip()).date()
        links = entry.findall(f"{ATOM}link")
        link = next((li for li in links if li.get("rel", "alternate") == "alternate"), None)
        title = " ".join((entry.findtext(f"{ATOM}title") or "").split())
        if since is None or day > since:
            found.append(ApiNote(day, title, (link.get("href") or "") if link is not None else ""))
    return tuple(found)


def proto_fields(text: str, message: str) -> list[tuple[str, str]]:
    """(name, type) of every field of the top-level `message` of a .proto file, in file order:
    the members of its `oneof`s too, not those of the messages and enums nested in it. Raises
    ValueError when the file has no such message."""
    code = re.sub(r"//[^\n]*|/\*.*?\*/", " ", _unquoted(text), flags=re.DOTALL)
    start = re.search(rf"(?m)^message\s+{re.escape(message)}\s*\{{", code)
    if start is None:
        raise ValueError(f"no message {message!r}")
    found = []
    kinds = ["message"]  # the blocks open around the statement: the message, a oneof, ...
    statement, brackets = "", 0  # a field's `[...]` options may hold braces of their own
    for char in code[start.end() :]:
        if brackets or char in "[]":
            brackets = max(0, brackets + (char == "[") - (char == "]"))
            statement += char
        elif char == "{":
            kinds.append((statement.split() or [""])[0])
            statement = ""
        elif char == "}":
            kinds.pop()
            statement = ""
            if not kinds:
                break
        elif char == ";":
            ours = len(kinds) == 1 or (len(kinds) == 2 and kinds[-1] == "oneof")
            field = _field(statement) if ours else None
            if field is not None:
                found.append(field)
            statement = ""
        else:
            statement += char
    return found


def _field(statement: str) -> tuple[str, str] | None:
    """A field declaration (`optional int64 clicks = 3 [...]`), or None for anything else
    (`option`, `reserved`). A qualified type may be wrapped onto the next line."""
    joined = re.sub(r"\s*\.\s*", ".", statement)
    found = re.match(
        r"\s*(?:optional\s+|repeated\s+)?(map\s*<[^>]*>|[\w.]+)\s+(\w+)\s*=\s*\d+", joined
    )
    if found is None or found[1] in ("option", "reserved", "extensions"):
        return None
    return found[2], " ".join(found[1].split())


def _unquoted(text: str) -> str:
    """The text with each string literal emptied, so a `//` or a brace inside one can't count."""
    return re.sub(r'"(?:[^"\\\n]|\\.)*"', '""', text)
