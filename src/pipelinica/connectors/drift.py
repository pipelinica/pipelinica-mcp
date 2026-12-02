"""The weekly check's comparer (`pipelinica fields watch`, docs/runbook.md): what a connector's
`api_watch()` read (connectors/watch.py) against its catalog, the catalog's `excluded:` list and
the committed baseline `<connector>/tests/api_watch.yaml`; the manifest's `api_sunset`; and,
with `--live`, what the probe found against the committed `field_verdicts.yaml`. It knows no
platform: only the readers do.

Findings, by severity:

- BREAK: a catalog name the platform no longer lists or renamed, an API version that stops
  within 90 days, a menu field or preset the platform refuses;
- ACT: a name the platform deprecated that the catalog still offers, a changed type, a version
  that stops within 180 days or whose published date differs from the manifest's, a reader that
  lost its signal, a metric whose class changed;
- NEW: a name the platform offers that is neither in the catalog nor in `excluded:`;
- INFO: newer versions, dated notes, what changed in a part of an API a destination uses.

A destination (or a source whose catalog is `discovered`) has no menu: its reader lists the part
of the API it uses, and the baseline is what it used when last written.
"""

import datetime as dt
import fnmatch
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, ClassVar, Protocol

import yaml

from pipelinica.connectors import classify
from pipelinica.connectors.base import Catalog
from pipelinica.connectors.probe import Verdict
from pipelinica.connectors.watch import ApiName, ApiNote, ApiVersions, ApiWatch

BREAK, ACT, NEW, INFO = "BREAK", "ACT", "NEW", "INFO"
SEVERITIES = (BREAK, ACT, NEW, INFO)
SOON, LATER = 90, 180  # days before an API version stops: BREAK, then ACT
FILE = "api_watch.yaml"
HEADER = "# Written by `pipelinica fields watch --write` (connectors/drift.py). Don't edit.\n"
FINAL = frozenset({classify.ADDITIVE, classify.NOT_ADDITIVE, classify.RATIO, classify.NOT_RATIO})
BROKEN = frozenset({classify.NOT_ADDITIVE, classify.NOT_RATIO})  # the class changes reported


@dataclass(frozen=True)
class Finding:
    severity: str  # one of SEVERITIES
    kind: str  # removed, renamed, deprecated, retyped, signal_lost, new, version, note, ...
    text: str

    def line(self, connector: str) -> str:
        return f"FINDING {self.severity} {connector} {self.kind}: {self.text}"


@dataclass
class Report:
    """The findings of one run of the check, by connector, and what it could not check."""

    findings: list[tuple[str, Finding]] = field(default_factory=list)
    unchecked: list[tuple[str, str]] = field(default_factory=list)

    SHOWN: ClassVar[int] = 40  # lines per severity in the mail

    def add(self, connector: str, found: Iterable[Finding]) -> None:
        self.findings += [(connector, f) for f in found]

    def lines(self) -> list[str]:
        """`FINDING <severity> <connector> <kind>: <text>`, the most severe first."""
        return [f.line(connector) for connector, f in self._sorted()]

    def counts(self) -> dict[str, int]:
        found = {severity: 0 for severity in SEVERITIES}
        for _, finding in self.findings:
            found[finding.severity] += 1
        return {severity: n for severity, n in found.items() if n}

    def exit_code(self) -> int:
        """2 when something could not be checked, 1 with findings above INFO, else 0."""
        if self.unchecked:
            return 2
        return 1 if any(f.severity != INFO for _, f in self.findings) else 0

    def mail(self, title: str) -> tuple[str, str]:
        """The subject and the plain text of the report."""
        counts = ", ".join(f"{n} {severity}" for severity, n in self.counts().items())
        said = [counts] if counts else []
        said += ["could not check everything"] if self.unchecked else []
        subject = f"Pipelinica API watch: {'; '.join(said) or 'all clear'}"
        if not said:
            return subject, f"{title}\n\nAll clear: no API change found.\n"
        text = [title, ""]
        for severity in SEVERITIES:
            found = [(c, f) for c, f in self._sorted() if f.severity == severity]
            if found:
                text.append(f"{severity} ({len(found)})")
                text += [f"  {c}  {f.kind}: {f.text}" for c, f in found[: self.SHOWN]]
                if len(found) > self.SHOWN:
                    text.append(f"  and {len(found) - self.SHOWN} more: run the check by hand")
                text.append("")
        if self.unchecked:
            text.append(f"Not checked ({len(self.unchecked)})")
            text += [f"  {connector}  {why}" for connector, why in self.unchecked]
            text.append("")
        text.append('What each finding asks for: docs/runbook.md, "The weekly API check".')
        return subject, "\n".join(text) + "\n"

    def _sorted(self) -> list[tuple[str, Finding]]:
        return sorted(self.findings, key=lambda found: SEVERITIES.index(found[1].severity))


class Exclusion(Protocol):
    """An entry of a catalog's `excluded:` list: names the API offers that we don't."""

    @property
    def name(self) -> str:
        """An fnmatch glob over the platform's names."""
        ...

    @property
    def levels(self) -> Sequence[str]:
        """Where it applies; empty: every level."""
        ...


@dataclass(frozen=True)
class Baseline:
    """A committed `api_watch.yaml`: what the reader listed when it was last written."""

    api_version: str
    read: dt.date
    source: str
    sunset: dt.date | None
    names: tuple[ApiName, ...]


def read_baseline(path: Path) -> Baseline | None:
    if not path.exists():
        return None
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    names = tuple(
        ApiName(
            str(record["name"]),
            level=record.get("level"),
            type=record.get("type"),
            deprecated="deprecated" if record.get("deprecated") else "",
            replaced_by=str(record.get("replaced_by") or ""),
        )
        for record in data.get("names") or []
    )
    sunset = data.get("sunset")
    return Baseline(
        api_version=str(data.get("api_version") or ""),
        read=dt.date.fromisoformat(str(data.get("read"))),
        source=str(data.get("source") or ""),
        sunset=dt.date.fromisoformat(str(sunset)) if sunset else None,
        names=names,
    )


def write_baseline(path: Path, watch: ApiWatch, api_version: str, today: dt.date) -> None:
    """Facts only (names, levels, types, whether flagged), sorted, one line per name."""
    records = []
    for item in sorted(_unique(watch.names or ()).values(), key=_order):
        record: dict[str, Any] = {"name": item.name}
        record |= {"level": item.level} if item.level else {}
        record |= {"type": item.type} if item.type else {}
        record |= {"deprecated": True} if item.deprecated else {}
        record |= {"replaced_by": item.replaced_by} if item.replaced_by else {}
        records.append(record)
    sunset = watch.versions.sunset if watch.versions else None
    data = {
        "api_version": api_version,
        "read": today.isoformat(),
        "source": watch.source,
        "sunset": sunset.isoformat() if sunset else None,
        "names": records,
    }
    text = yaml.safe_dump(
        data, sort_keys=False, default_flow_style=None, allow_unicode=True, width=1000
    )
    path.write_text(HEADER + text, encoding="utf-8")


def sunset(api_version: str, day: dt.date | None, tentative: bool, today: dt.date) -> list[Finding]:
    """The manifest's `api_sunset`: BREAK within 90 days, ACT within 180."""
    if day is None:
        return []
    left = (day - today).days
    when = f"in {day:%B %Y} (any day that month)" if tentative else f"on {day}"
    if left < 0:
        return [Finding(BREAK, "version", f"API {api_version} stopped {when}: upgrade")]
    if left <= LATER:
        severity = BREAK if left <= SOON else ACT
        return [Finding(severity, "version", f"API {api_version} stops {when}, in {left} days")]
    return []


def compare(
    watch: ApiWatch,
    *,
    catalog: Catalog | None,
    excluded: Sequence[Exclusion],
    baseline: Baseline | None,
    api_version: str,
    api_sunset: dt.date | None,
    today: dt.date,
) -> list[Finding]:
    """Everything `watch` says that the catalog or the baseline doesn't."""
    found = _versions(watch.versions, api_version, api_sunset, today) + _notes(watch.notes)
    if watch.names is None:
        if baseline is not None and baseline.names:
            said = f"the reader lists no names; the baseline has {len(baseline.names)}"
            found.append(Finding(ACT, "signal_lost", said))
        return found
    lost = _lost(watch.names, baseline, api_version)
    if lost is not None:
        return [*found, lost]
    same = baseline if baseline is not None and baseline.api_version == api_version else None
    if baseline is None or same is None:
        why = "none yet" if baseline is None else f"it is for API {baseline.api_version}"
        found.append(Finding(INFO, "baseline", f"{why}: write one with --write"))
    ours = _ours(catalog)
    if catalog is None or not ours:  # no menu: the reader lists what the connector uses
        return found + (_against_baseline(watch.names, same) if same else [])
    return found + _against_catalog(watch.names, watch.levels, ours, catalog, excluded, same)


def lost(why: str) -> Finding:
    """A reader that raised."""
    return Finding(ACT, "signal_lost", f"the reader failed: {why}")


def probe_changes(
    recorded: Mapping[str, Any], verdicts: Iterable[Verdict], classes: Iterable[classify.Verdict]
) -> list[Finding]:
    """What the live probe found against the committed `field_verdicts.yaml`: a preset or menu
    field refused now that wasn't when it was probed (pairs are the platform's rules: not
    findings), a metric or ratio that no longer adds up or matches its formula. A metric without
    data now is no change, and neither is one that adds up now: one window that adds up proves
    little (a recorded mismatch does), so it flips back and forth on the same metric."""
    found = []
    before = {(v.get("level"), v.get("what")): v for v in recorded.get("verdicts") or []}
    for verdict in verdicts:
        if verdict.what.startswith("pair "):
            continue
        where = f"{verdict.what} at level {verdict.level}" if verdict.level else verdict.what
        held = before.get((verdict.level, verdict.what))
        known = held is not None and not held.get("ok")
        if not verdict.ok and not known:
            found.append(Finding(BREAK, "refused", f"{where}: {verdict.said}"))
        elif verdict.ok and known:
            found.append(Finding(INFO, "taken", f"{where}: refused when last probed, taken now"))
    kinds = {c.get("name"): c.get("kind") for c in recorded.get("classes") or []}
    for answer in classes:
        was = kinds.get(answer.name)
        if was in FINAL and answer.kind in BROKEN and was != answer.kind:
            found.append(Finding(ACT, "class", f"{answer.name}: was {was}, now {answer.kind}"))
    return found


def _versions(
    versions: ApiVersions | None, api_version: str, api_sunset: dt.date | None, today: dt.date
) -> list[Finding]:
    if versions is None:
        return []
    found = []
    if versions.newer:
        found.append(Finding(INFO, "version", f"newer versions: {', '.join(versions.newer)}"))
    published = versions.sunset
    if published is not None and published != api_sunset:
        said = f"the platform says API {api_version} stops on {published}"
        set_it = f"api_sunset: {published}" + (
            " and api_sunset_tentative" if versions.tentative else ""
        )
        found.append(
            Finding(ACT, "version", f"{said}; the manifest says {api_sunset}: set {set_it}")
        )
        found += sunset(api_version, published, versions.tentative, today)
    return found


def _notes(notes: Iterable[ApiNote]) -> list[Finding]:
    return [Finding(INFO, "note", f"{n.day}: {n.title} {n.url}".rstrip()) for n in notes]


def _lost(names: Sequence[ApiName], baseline: Baseline | None, api_version: str) -> Finding | None:
    if not names:
        return Finding(ACT, "signal_lost", "the reader listed no names")
    before = len(baseline.names) if baseline and baseline.api_version == api_version else 0
    if len(names) * 2 < before:
        said = f"the reader listed {len(names)} names, fewer than half the baseline's {before}"
        return Finding(ACT, "signal_lost", f"{said}: has its source changed layout?")
    return None


@dataclass(frozen=True)
class _Entry:
    """A catalog entry, by the platform's name."""

    what: str  # "field spend", "dynamic actions", "derived ctr"
    levels: tuple[str | None, ...]  # where it is offered (None: a catalog without levels)
    deprecated: bool


def _ours(catalog: Catalog | None) -> dict[str, list[_Entry]]:
    """The menu's names (an `always` field is the connector's own plumbing, checked by every
    run), the platform's ratios `derived:` entries reproduce: by the platform's name. A ratio
    needs its platform metric at one level only: the formula is ours at every level, and the
    metric only checks it (Google gives Conv. value / cost at keyword level alone)."""
    if catalog is None or catalog.discovered:
        return {}
    every: tuple[str | None, ...] = tuple(lv.id for lv in catalog.levels) or (None,)
    found: dict[str, list[_Entry]] = {}
    for item in catalog.fields:
        if not item.always:
            entry = _Entry(f"field {item.name}", item.levels or every, bool(item.deprecated))
            found.setdefault(item.api_name or item.name, []).append(entry)
    for dynamic in catalog.dynamic:
        if dynamic.requested_as:
            entry = _Entry(
                f"dynamic {dynamic.requested_as}", dynamic.levels or every, bool(dynamic.deprecated)
            )
            found.setdefault(dynamic.api_name or dynamic.requested_as, []).append(entry)
    for derived in catalog.derived:
        if derived.api_name:
            entry = _Entry(f"derived {derived.name}", (None,), bool(derived.deprecated))
            found.setdefault(derived.api_name, []).append(entry)
    return found


def _against_catalog(
    names: Sequence[ApiName],
    levels: Sequence[str],
    ours: Mapping[str, list[_Entry]],
    catalog: Catalog,
    excluded: Sequence[Exclusion],
    baseline: Baseline | None,
) -> list[Finding]:
    listed: dict[str, set[str | None]] = {}
    for item in names:
        listed.setdefault(item.name, set()).add(item.level)
    found = []
    for name, entries in ours.items():
        for entry in entries:
            gone = [level for level in entry.levels if not _listed(listed, name, level)]
            if gone == list(entry.levels):
                found.append(
                    Finding(BREAK, "removed", f"{entry.what} ({name}) is no longer listed")
                )
            elif gone:
                at = ", ".join(str(level) for level in gone)
                found.append(Finding(BREAK, "removed", f"{entry.what} ({name}) at levels {at}"))
    owned = _owned(ours)
    flagged: dict[str, ApiName] = {}  # by name: once, whatever the levels
    for item in names:
        if (item.replaced_by or item.deprecated) and item.name in owned:
            flagged.setdefault(item.name, item)
    for name, item in sorted(flagged.items()):
        offered = [entry for entry in owned[name] if not entry.deprecated]
        if item.replaced_by:
            said = f"{owned[name][0].what} ({name}) is now {item.replaced_by}: set `api_name`"
            found.append(Finding(BREAK, "renamed", said))
        elif offered:
            said = f"{offered[0].what} ({name}): {item.deprecated}; mark it `deprecated:`"
            found.append(Finding(ACT, "deprecated", said))
    found += _retyped(names, baseline, set(owned))
    # An always-on field (the date of every row) is in the catalog, if not on the menu: not new.
    plumbing = {f.api_name or f.name for f in catalog.fields if f.always}
    found += _new_names([n for n in names if n.name not in plumbing], owned, excluded)
    if levels:
        found += _levels(levels, catalog, excluded)
    return found


def _owned(ours: Mapping[str, list[_Entry]]) -> dict[str, list[_Entry]]:
    """`ours`, with the field of each `<action type>.<field>` name (see `_listed`)."""
    owned = dict(ours)
    for name, entries in ours.items():
        if "." in name:
            owned.setdefault(name.rsplit(".", 1)[1], entries)
    return owned


def _against_baseline(names: Sequence[ApiName], baseline: Baseline) -> list[Finding]:
    before, now = _unique(baseline.names), _unique(names)
    found = [
        Finding(BREAK, "removed", f"{_where(item)} is no longer listed")
        for key, item in sorted(before.items())
        if key not in now
    ]
    for key, item in sorted(now.items()):
        old = before.get(key)
        if old is None:
            found.append(Finding(INFO, "new", _where(item)))
        elif item.deprecated and not old.deprecated:
            found.append(Finding(ACT, "deprecated", f"{_where(item)}: {item.deprecated}"))
    return found + _retyped(names, baseline, None)


def _retyped(
    names: Sequence[ApiName], baseline: Baseline | None, ours: set[str] | None
) -> list[Finding]:
    """Types that differ from the baseline's, for `ours` (None: every name)."""
    if baseline is None:
        return []
    before = _unique(baseline.names)
    found = []
    for key, item in sorted(_unique(names).items()):
        old = before.get(key)
        changed = old is not None and old.type and item.type and old.type != item.type
        if changed and (ours is None or item.name in ours):
            assert old is not None
            found.append(Finding(ACT, "retyped", f"{_where(item)}: {old.type} -> {item.type}"))
    return found


def _new_names(
    names: Sequence[ApiName], ours: Mapping[str, list[_Entry]], excluded: Sequence[Exclusion]
) -> list[Finding]:
    """A name in neither the catalog nor `excluded:`, with the levels the platform says."""
    new: dict[str, set[str | None]] = {}
    for item in names:
        if item.name not in ours and not _excluded(excluded, item.name, item.level):
            new.setdefault(item.name, set()).add(item.level)
    found = []
    for name in sorted(new):
        levels = sorted(str(level) for level in new[name] if level is not None)
        at = f" (levels {', '.join(levels)})" if levels and None not in new[name] else ""
        found.append(Finding(NEW, "new", f"{name}{at}"))
    return found


def _levels(
    levels: Sequence[str], catalog: Catalog, excluded: Sequence[Exclusion]
) -> list[Finding]:
    ours = {catalog.level_api_name(level.id): level for level in catalog.levels}
    found = [
        Finding(BREAK, "removed", f"level {level.id} ({name}) is no longer listed")
        for name, level in ours.items()
        if name not in levels
    ]
    found += [
        Finding(NEW, "new", f"level {name}")
        for name in sorted(set(levels) - set(ours))
        if not _excluded(excluded, name, None)
    ]
    return found


def _listed(listed: Mapping[str, set[str | None]], name: str, level: str | None) -> bool:
    """Whether the platform lists `name` at `level`. A name of the `<action type>.<field>`
    scheme (Facebook's `lead.cost_per_action_type`) is listed when its field is."""
    levels = listed.get(name)
    if levels is None and "." in name:
        levels = listed.get(name.rsplit(".", 1)[1])
    return levels is not None and (None in levels or level is None or level in levels)


def _excluded(excluded: Sequence[Exclusion], name: str, level: str | None) -> bool:
    return any(
        fnmatch.fnmatchcase(name, entry.name)
        and (not entry.levels or level is None or level in entry.levels)
        for entry in excluded
    )


def _unique(names: Iterable[ApiName]) -> dict[tuple[str, str], ApiName]:
    """By name and level, the first of each."""
    found: dict[tuple[str, str], ApiName] = {}
    for item in names:
        found.setdefault((item.name, item.level or ""), item)
    return found


def _order(item: ApiName) -> tuple[str, str]:
    return item.name, item.level or ""


def _where(item: ApiName) -> str:
    return f"{item.name} at level {item.level}" if item.level else item.name
