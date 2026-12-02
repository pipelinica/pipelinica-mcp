"""A platform's whole API as the MCP offers it (docs/mcp.md, section 11; owner, 2026-11-27: "a
superpower that can do all what API allows": view everything in Reporting, create, edit and
delete in Editing, a risky change always confirmed by the user).

A connector describes the operations its API has as a `Surface`: a registry the AI client reads
(`list_operations`, so it needs no documentation of its own) and the connector's generic read
(`api_read`) and change (`api_call`) validate against, so a call names an operation the registry
has, never a free path. What is never offered (access and permissions, billing, linking accounts,
creating or closing accounts) is in `denied` with its reason, and stays out of the registry.

The registry is data checked into the connector's folder, taken from the API's own machine-readable
description (a discovery document, an SDK's endpoints) with its source and date, so a new
operation of the API is one regenerated file, not code."""

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

from pydantic import Field

from pipelinica.connectors.base import Ctx
from pipelinica.connectors.kit.actions import Params
from pipelinica.connectors.kit.reads import Read

Kind = Literal["read", "create", "update", "delete", "other"]
# What a read is allowed to be: it must never change anything.
READS: tuple[Kind, ...] = ("read",)


@dataclass(frozen=True)
class Operation:
    """One thing the API can do. `name` is what the AI client passes. `method` and `path` are the
    API's own (the path a template: `{account}` is the granted ad account, never the client's).
    `risk` is the operation's own floor (a delete is high); a connector's classifier raises it
    from what the call says (a status set to enabled, a budget raised)."""

    name: str
    kind: Kind
    method: str
    path: str
    summary: str = ""
    doc: str = ""
    risk: Literal["normal", "high"] = "normal"


@dataclass(frozen=True)
class Surface:
    """The operations a platform's API has, and what is kept out of them."""

    operations: tuple[Operation, ...]
    # Name -> why it is never offered (users and permissions, billing, account links, ...).
    denied: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        names = [o.name for o in self.operations]
        if len(names) != len(set(names)):
            raise ValueError("an operation is listed twice")
        kept = set(names) & set(self.denied)
        if kept:
            raise ValueError(f"denied operations are in the registry: {sorted(kept)}")

    def get(self, name: str) -> Operation | None:
        return next((o for o in self.operations if o.name == name), None)

    def of(self, *kinds: Kind) -> tuple[Operation, ...]:
        return tuple(o for o in self.operations if o.kind in kinds)


class OperationsParams(Params):
    kind: Kind | None = Field(
        default=None, description="Only operations of this kind: read, create, update, delete."
    )
    search: str | None = Field(
        default=None, max_length=100, description="Only operations whose name or summary has it."
    )


class ListOperations(Read[OperationsParams]):
    """Lists every operation this platform's API offers through the MCP: its name, what kind it
    is (read, create, update, delete), a one-line summary and the API reference page. Read an
    operation's page for the body it takes. Operations that are never offered (users and
    permissions, billing, linking accounts) are not listed."""

    name = "list_operations"
    title = "List the API's operations"
    params = OperationsParams

    def __init__(self, surface: Surface) -> None:
        self._surface = surface

    def run(self, settings: Mapping[str, str], params: OperationsParams, ctx: Ctx) -> Any:
        found = self._surface.operations
        if params.kind:
            found = tuple(o for o in found if o.kind == params.kind)
        if params.search:
            wanted = params.search.casefold()
            found = tuple(
                o for o in found if wanted in o.name.casefold() or wanted in o.summary.casefold()
            )
        return {
            "operations": [
                {
                    "name": o.name,
                    "kind": o.kind,
                    "summary": o.summary,
                    "doc": o.doc,
                    **({"risk": "high"} if o.risk == "high" else {}),
                }
                for o in found
            ]
        }


# What a call may put in a path segment it names (an id, an edge, a service): never a separator,
# a dot segment, a query or an escape, so no call leaves the account it was granted.
_SEGMENT = re.compile(r"^[A-Za-z0-9_~.-]{1,200}$")


def segment(value: str) -> str:
    """`value` as one safe path segment, else a ValueError saying so."""
    if not _SEGMENT.fullmatch(value) or value in (".", "..") or ".." in value:
        raise ValueError(f"{value!r} is not an id or a name")
    return value


def reaches_other_accounts(value: Any, pattern: re.Pattern[str], granted: str) -> list[str]:
    """Every string in `value` (any depth) that `pattern` finds an account id in, other than
    `granted`: a body must not name another account's resources."""
    found: list[str] = []
    for text in _strings(value):
        for match in pattern.finditer(text):
            if match.group(1) != granted:
                found.append(text)
                break
    return found


def _strings(value: Any) -> Iterable[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, Mapping):
        for key, item in value.items():
            yield str(key)
            yield from _strings(item)
    elif isinstance(value, list | tuple):
        for item in value:
            yield from _strings(item)


# The net under every classifier (security review, round 3, 2026-11-27: each round found one more
# unlisted spelling, field or route that spends money or turns something on). A change is routine
# only when every key it sets, at any depth, is on the connector's reviewed `benign` list; any other
# change is high risk by default and says which keys are not on it. A new field of the API is
# therefore confirmed by the user until someone reviews it, never waved through.
def keys_of(value: Any) -> set[str]:
    """Every mapping key of `value`, at any depth, as it is written."""
    found: set[str] = set()
    if isinstance(value, Mapping):
        for key, item in value.items():
            found.add(str(key))
            found |= keys_of(item)
    elif isinstance(value, list | tuple):
        for item in value:
            found |= keys_of(item)
    return found


def unreviewed(value: Any, benign: frozenset[str]) -> list[str]:
    """The keys of `value` that are not on `benign` (compared without case), sorted."""
    return sorted(k for k in keys_of(value) if k.casefold() not in benign)


def redact(value: Any, hidden: re.Pattern[str]) -> Any:
    """A copy of `value` without the mapping entries whose key `hidden` finds, at any depth: an
    answer must not return a secret, a signed address or a person's data whatever route asked."""
    if isinstance(value, Mapping):
        return {k: redact(v, hidden) for k, v in value.items() if not hidden.search(str(k))}
    if isinstance(value, list | tuple):
        return [redact(item, hidden) for item in value]
    return value
