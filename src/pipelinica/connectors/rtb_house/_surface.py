"""RTB House's readable API for AI clients (docs/mcp.md, section 11; owner, 2026-11-27): `api_read`
runs any read the registry has (Reporting) and `list_operations` lists them. There is no generic
change: the only changes are the two typed status actions (`_actions.py`).

The registry is data, `api_surface.json`: 20 GET operations of RTB House's public OpenAPI file
(api.panel.rtbhouse.com/api/docs/openapi.yaml, v5), checked by hand on 2026-11-27 (the API is
small and has no machine-readable list of its risks). A name not in it is refused ("fail
closed"), as is every path, query name and method it does not list; what is never offered is in
its `denied`, with the reason. load() checks the registry again: only GET reads, no token path.

Scope: a login reaches every advertiser its panel user sees, so the client never names an
advertiser. The path's `{hash}` is always the granted advertiser, which must be one that the
login's own `/advertisers` lists (`_Scoped._advertiser`, checked before every call); the list of
advertisers is cut to the granted one, and `advertisers-summary-stats` always carries the granted
advertiser as its `advertisers` filter.

Answers go through `kit.surface.redact` with HIDDEN: the advertiser's contact people, the user's
login, e-mail and hash id, conversions' cookie hashes and identifiers, offers' custom properties
(not sampled yet: hidden until they are). `/user/info` gives its permissions only, and `/client`
its company name only (address, VAT number and e-mail are left out)."""

import datetime as dt
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pydantic import Field

from pipelinica.connectors.base import Ctx
from pipelinica.connectors.kit.actions import Params
from pipelinica.connectors.kit.reads import Read
from pipelinica.connectors.kit.surface import Operation, Surface, redact, segment
from pipelinica.connectors.rtb_house._actions import _Scoped, read_error, refused

SURFACE_FILE = Path(__file__).with_name("api_surface.json")
_NAME = r"^[A-Z][A-Za-z0-9]{1,99}$"
_PATH = re.compile(r"^/[a-z/{}-]+$")
_QUERY = re.compile(r"^[A-Za-z]{1,40}$")
# A path that matches is never offered (a token's rotation).
DENIED_PATHS = re.compile(r"/tokens")
MAX_QUERY_ITEMS = 50
MAX_TEXT = 300
# What the answer of a conversion list, offer list and the like may not return, at any depth
# (kit.surface.redact): the people's data and the hashes that identify a person's browser.
HIDDEN = re.compile(
    r"(?i:contactPerson|login|e-?mail|hashId|cookieHash|conversionIdentifier|conversionHash"
    r"|customProperties|secret|token|password|credential|api_?key|signature)"
)
# `/client`: everything but the company name (the invoicing address, VAT number and e-mail).
CLIENT_HIDDEN = re.compile(r"^(?:vat_number|street1|street2|postal_code|city|country|email)$")


@dataclass(frozen=True)
class Param:
    """One query name an operation takes."""

    name: str
    type: str  # text, int, bool or date
    enum: tuple[str, ...] = ()
    join: str = ""  # the separator when the value is a list
    required: bool = False


@dataclass(frozen=True)
class Shape:
    """What the registry adds to an operation: its query names, and the filters it always
    carries (`granted`: the advertiser)."""

    query: tuple[Param, ...]
    forced: tuple[str, ...] = ()


def load(path: Path = SURFACE_FILE) -> tuple[Surface, dict[str, Shape]]:
    """The registry, checked: a lower-case path without a token, a GET read only."""
    data = json.loads(path.read_text())
    operations, shapes = [], {}
    for entry in data["operations"]:
        name, where = entry["name"], entry["path"]
        if not re.fullmatch(_NAME, name) or not _PATH.fullmatch(where) or ".." in where:
            raise ValueError(f"{name}: not a name or not a path: {where!r}")
        if DENIED_PATHS.search(where):
            raise ValueError(f"{name}: its path says it is never offered (denied): {where!r}")
        if entry["kind"] != "read" or entry["method"] != "GET":
            raise ValueError(f"{name}: only GET reads are in the registry (changes are typed)")
        query = tuple(
            Param(
                p["name"],
                p["type"],
                tuple(p.get("enum", ())),
                p.get("join", ""),
                p.get("required") is True,
            )
            for p in entry["query"]
        )
        for p in query:
            if not _QUERY.fullmatch(p.name) or p.type not in ("text", "int", "bool", "date"):
                raise ValueError(f"{name}: odd query {p.name!r}")
        operations.append(
            Operation(
                name=name,
                kind="read",
                method="GET",
                path=where,
                summary=entry.get("summary", ""),
                doc=entry.get("doc", ""),
            )
        )
        shapes[name] = Shape(query, tuple(entry.get("forced", {})))
    return Surface(tuple(operations), denied=dict(data["denied"])), shapes


SURFACE, SHAPES = load()


def _operation(name: str) -> tuple[Operation, Shape]:
    segment(name)  # a name, never a path: it only picks an entry of the registry
    found = SURFACE.get(name)
    if found is None:
        why = SURFACE.denied.get(name)
        if why:
            raise refused(f"{name} is never offered to AI clients: {why}.")
        raise refused(f"RTB House has no operation {name!r} here: list_operations lists them.")
    return found, SHAPES[name]


def queried(
    operation: Operation, shape: Shape, query: Mapping[str, Any], granted: str
) -> list[tuple[str, str]]:
    """The query as RTB House takes it: only the operation's own names, each value checked; a
    list is joined with the name's separator; the forced filters carry the granted advertiser."""
    known = {p.name: p for p in shape.query}
    unknown = sorted(set(query) - set(known))
    if unknown:
        takes = ", ".join(known) or "no query"
        raise refused(f"{operation.name} has no query {', '.join(unknown)}. It takes: {takes}.")
    missing = [p.name for p in shape.query if p.required and p.name not in query]
    if missing:
        raise refused(f"{operation.name} needs query {', '.join(missing)}.")
    sent: list[tuple[str, str]] = []
    for name, value in query.items():
        param = known[name]
        if isinstance(value, list):
            if not param.join:
                raise refused(f"query.{name} takes one value, not a list.")
            if not value or len(value) > MAX_QUERY_ITEMS:
                raise refused(f"query.{name} has 1 to {MAX_QUERY_ITEMS} values.")
            sent.append((name, param.join.join(_text(param, v) for v in value)))
        else:
            sent.append((name, _text(param, value)))
    sent.extend((name, granted) for name in shape.forced)
    return sent


def _text(param: Param, value: Any) -> str:
    """One value as the text sent, refused when it is not of the name's type."""
    if param.type == "bool":
        if not isinstance(value, bool):
            raise refused(f"query.{param.name} is true or false.")
        return "true" if value else "false"
    if param.type == "int":
        if isinstance(value, bool) or not isinstance(value, int):
            raise refused(f"query.{param.name} is a whole number.")
        return str(value)
    if not isinstance(value, str) or not value or len(value) > MAX_TEXT:
        raise refused(f"query.{param.name} is text of at most {MAX_TEXT} characters.")
    if param.type == "date":
        try:
            dt.date.fromisoformat(value)
        except ValueError:
            raise refused(f"query.{param.name} is a day, YYYY-MM-DD: {value!r}.") from None
    if param.enum and value not in param.enum:
        raise refused(f"query.{param.name} is one of {', '.join(param.enum)}: {value!r}.")
    return value


def readable(operation: Operation, data: Any, granted: str) -> Any:
    """A read's answer as the AI client gets it: only the granted advertiser in the list of
    advertisers, only the permissions of `/user/info`, no address of `/client`, and no HIDDEN
    key at any depth."""
    if operation.name == "ListAdvertisers" and isinstance(data, list):
        data = [r for r in data if isinstance(r, Mapping) and r.get("hash") == granted]
    elif operation.name == "GetUserInfo":
        permissions = data.get("permissions") if isinstance(data, Mapping) else None
        data = {"permissions": permissions if isinstance(permissions, list) else []}
    elif operation.name == "GetAdvertiserClient":
        data = redact(data, CLIENT_HIDDEN)
    return redact(data, HIDDEN)


class ApiReadParams(Params):
    operation: str = Field(
        pattern=_NAME,
        description="A read's name from list_operations, such as ListCampaigns, ListOffers or "
        "GetRtbStats.",
    )
    query: dict[str, Any] = Field(
        default_factory=dict,
        description="The query as RTB House's reference shows it (the doc link of "
        "list_operations): a list for a name that takes several values, days as YYYY-MM-DD.",
    )


class ApiRead(_Scoped, Read[ApiReadParams]):
    """Runs any read RTB House's API has (list_operations): the granted advertiser, its
    campaigns, offers, offer categories, creatives, rate cards, billing, conversions, the client's
    company name, every stats endpoint and the connection's permissions. It never changes
    anything, and it stays in the granted advertiser (the advertiser needs no id: it is always
    this one). The advertiser's contact people, the user's login and e-mail, conversions' cookie
    hashes and identifiers, offers' custom properties, and the client's address, VAT number and
    e-mail are left out. Performance numbers for a table come from run_report."""

    name = "api_read"
    title = "Read anything in RTB House's API"
    params = ApiReadParams

    def run(self, settings: Mapping[str, str], params: ApiReadParams, ctx: Ctx) -> Any:
        operation, shape = _operation(params.operation)
        granted, _ = self._advertiser(settings, ctx)
        query = queried(operation, shape, params.query, granted)
        path = operation.path.replace("{hash}", granted)
        data = self._source._call(ctx, operation.method, path, query, refusal=read_error)
        return {"data": readable(operation, data, granted)}
