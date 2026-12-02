"""What a platform says about its own API now, for the weekly check (`pipelinica fields watch`,
docs/runbook.md): a connector's `api_watch()` reads it into an `ApiWatch`, and
`connectors/drift.py` compares that with the catalog, its `excluded:` list and the committed
baseline `<connector>/tests/api_watch.yaml`.

A signal proposes, the probe decides: a name a spec lists is no proof that an app may request
it. A reader that can't read raises (the check reports a lost signal, never "everything was
removed"), and readers keep facts only (names, types, dates), never a spec's text. Connectors
import these types through `kit/signals.py`, with the helpers that read the common formats."""

import datetime as dt
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    import requests

    from pipelinica.connectors.base import Ctx


@dataclass(frozen=True)
class ApiName:
    name: str  # the platform's name, in the notation of `api_name`
    level: str | None = None  # a catalog level when the signal says; None: any level
    type: str | None = None  # the platform's own type word
    deprecated: str = ""  # the platform's own words when it flags the name
    replaced_by: str = ""  # the new name when the platform says


@dataclass(frozen=True)
class ApiVersions:
    sunset: dt.date | None  # when our api_version stops, as published (month only: day 1)
    tentative: bool = False
    newer: tuple[str, ...] = ()


@dataclass(frozen=True)
class ApiNote:
    day: dt.date
    title: str
    url: str


@dataclass(frozen=True)
class ApiWatch:
    source: str  # what was read (URLs), for the report
    names: tuple[ApiName, ...] | None = None  # None: this signal can't list names
    levels: tuple[str, ...] = ()
    versions: ApiVersions | None = None
    notes: tuple[ApiNote, ...] = ()  # dated after ctx.since


class WatchCtx(Protocol):
    """What `api_watch()` gets."""

    @property
    def http(self) -> "requests.Session":
        """The session to read with: tests swap in one that serves recorded responses."""
        ...

    @property
    def credentials(self) -> Mapping[str, Any] | None:
        """None for a public reader; the stored access of a staging pipeline's connection for a
        `live` one."""
        ...

    @property
    def connection(self) -> "Ctx | None":
        """That staging connection as a run's `Ctx` (app settings, token refresh, deadline), so
        a `live` reader can make the source's own authenticated calls; None for a public one."""
        ...

    @property
    def api_version(self) -> str:
        """The manifest's."""
        ...

    @property
    def since(self) -> dt.date:
        """Notes dated on or before it are left out."""
        ...

    @property
    def today(self) -> dt.date: ...


@dataclass(frozen=True)
class ReaderCtx:
    """The `WatchCtx` of `pipelinica fields watch`."""

    http: "requests.Session" = field(repr=False)
    api_version: str
    since: dt.date
    today: dt.date
    credentials: Mapping[str, Any] | None = field(default=None, repr=False)
    connection: "Ctx | None" = field(default=None, repr=False)
