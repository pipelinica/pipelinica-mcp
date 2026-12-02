"""What the platform says about a source's field menu (docs/field-selection.md), asked in staging
by `pipelinica fields probe` and recorded in the connector's `tests/field_verdicts.yaml`:

- compatibility, through the connector's own `check()`: every preset, every menu field added to
  its trial base (the level's first preset, or what the source's `trial_base()` says), and pairs
  within a group (Facebook's breakdowns);
- classes, through its `totals()` (connectors/classify.py): which metrics add up, and whether
  each `derived:` formula gives the platform's own ratio, over the accounts the connection
  reaches until each has data.

A menu of hundreds of fields over several levels is asked in batches (`batched`): one trial adds
up to 25 fields to the base, a refused one is split in halves until each refused field stands
alone, and the fields of a group that turn out not to combine (breakdowns) are then asked one by
one; so are, from the start, those of the group whose pairs are asked (`pairs`): one of them may
need another beside it, which a passing batch hides. A run writes the file as it goes and
resumes: what passed at the manifest's API version is not asked again (a preset, only with the
fields it has now). Only a refusal of the fields is a verdict (`FieldsRefused`, or a
USER_ACTION once a trial the platform took before still passes): an expired token or a lost
permission stops the run instead of becoming hundreds of refused fields.

The contract suite then holds a live source's catalog to the verdicts at the manifest's API
version, so a new field, a new level or an API upgrade is probed before it ships."""

import itertools
import os
import re
import time
from collections.abc import Callable, Collection, Generator, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from pipelinica.connectors import classify, fields
from pipelinica.connectors.base import (
    Catalog,
    CatalogField,
    ConnectorError,
    Ctx,
    DynamicField,
    ErrorKind,
    FieldKind,
    FieldsRefused,
    FieldType,
    Source,
    Window,
)

FILE = "field_verdicts.yaml"
HEADER = (
    "# Written by `pipelinica fields probe` (connectors/probe.py). Edit only `accepted`: a menu\n"
    "# field the platform refuses for every test account (it offers it only to some), accepted\n"
    "# with the reason, by its trial (`field NAME`); or `classes`, a menu whose metrics had no\n"
    "# data on any test account, with the reason.\n"
)
# Words in a metric's name that say it may not add up (docs/field-selection.md, research): a
# metric the probe found no data for must not be declared additive with such a name.
DOUBTFUL = (
    "reach", "unique", "frequency", "rate", "ctr", "cpc", "cpm", "cost_per", "roas", "average",
    "share", "score",
)  # fmt: skip
# How a platform refuses a metric it can't give for an account: a verdict, not a failure.
REFUSALS = frozenset({ErrorKind.USER_ACTION, ErrorKind.BUG})
BATCH = 25  # menu fields one trial adds to its base
TOTALS_BATCH = 50  # metrics one totals() request asks for
MARGIN = 60.0  # seconds of the deadline a request needs to start
IN_A_ROW = 3  # requests failing in a row that say the platform is down: stop
FINAL = frozenset({classify.ADDITIVE, classify.NOT_ADDITIVE, classify.RATIO, classify.NOT_RATIO})


@dataclass(frozen=True)
class Trial:
    level: str | None
    what: str  # "preset NAME", "field NAME" or "pair A+B"
    names: tuple[str, ...]


@dataclass(frozen=True)
class Verdict:
    level: str | None
    what: str
    ok: bool
    said: str = ""
    # A preset's fields as asked: a preset changed under the same name is asked again.
    fields: tuple[str, ...] = ()

    def record(self) -> dict[str, Any]:
        found: dict[str, Any] = {"level": self.level, "what": self.what, "ok": self.ok}
        if self.said:
            found["said"] = self.said
        if self.fields:
            found["fields"] = list(self.fields)
        return found


@dataclass(frozen=True)
class Asked:
    """One platform call of a run, for the log: what it asked, how long it took, and what the
    platform said when it refused."""

    level: str | None
    what: str
    seconds: float
    ok: bool
    said: str = ""


class Stopped(Exception):
    """The run can't go on: the deadline is near, or the platform refuses what it took before
    (an expired token, a lost permission). What was found so far stands."""


def trials(
    catalog: Catalog, pairs: str | None = None, levels: Collection[str] | None = None
) -> list[Trial]:
    """One trial per preset, per menu field (added to the level's first preset) and, with
    `pairs`, per pair of the group's fields: at every level, or those of `levels`."""
    found = []
    for level in _levels(catalog, levels):
        presets = fields.presets(catalog, level)
        base = tuple(fields.preset_picks(catalog, presets[0])) if presets else ()
        found += [
            Trial(level, f"preset {p.name}", tuple(fields.preset_picks(catalog, p)))
            for p in presets
        ]
        menu = fields.menu(catalog, level)
        found += [Trial(level, f"field {i.name}", (*base, i.name)) for i in menu]
        grouped = [i.name for i in menu if i.group == pairs]
        found += [
            Trial(level, f"pair {a}+{b}", (*base, a, b))
            for a, b in itertools.combinations(grouped, 2)
        ]
    return found


def run(
    part: Source[Any],
    key: str,
    settings: Mapping[str, Any],
    catalog: Catalog,
    planned: Sequence[Trial],
    ctx: Ctx,
    pause: float = 1.0,
    sleep: Callable[[float], None] = time.sleep,
) -> Iterator[Verdict]:
    """Each planned trial's verdict, one call each, as `check()` gives it with the pipeline's
    other `settings` (`batched` asks a whole menu in far fewer calls)."""
    asker = _Asker(part, key, settings, catalog, ctx, pause, sleep, time.monotonic)
    for trial in planned:
        _, said, sure = asker.ask(trial)
        if said is not None and not sure:
            for _ in asker.connected(trial, None):
                pass
        yield _verdict(trial, said)


def batched(
    part: Source[Any],
    key: str,
    settings: Mapping[str, Any],
    catalog: Catalog,
    ctx: Ctx,
    *,
    levels: Collection[str] | None = None,
    pairs: str | None = None,
    held: Mapping[tuple[str | None, str], Mapping[str, Any]] | None = None,
    batch: int = BATCH,
    pause: float = 1.0,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> Iterator[Asked | Verdict]:
    """The verdicts `trials()` plans (at `levels`, with the pairs of the group `pairs`), asked in
    batches: each platform call as it is made (`Asked`), each verdict once settled. What `held`
    (`held()` of the file) says passed, and any pair it holds, is not asked again; a refused
    field or preset is. Raises Stopped, or the platform's error when it is down or busy."""
    walk = _Walk(_Asker(part, key, settings, catalog, ctx, pause, sleep, clock), held or {}, batch)
    for level in _levels(catalog, levels):
        yield from walk.level(level, pairs)


def held(recorded: Mapping[str, Any], api_version: str) -> dict[tuple[str | None, str], Any]:
    """The recorded verdicts by level and trial, when they are for `api_version`."""
    if recorded.get("api_version") != api_version:
        return {}
    return {(v.get("level"), v.get("what")): v for v in recorded.get("verdicts") or []}


def held_classes(recorded: Mapping[str, Any], api_version: str) -> dict[str, Any]:
    """The recorded classes by name, when they are for `api_version`."""
    if recorded.get("api_version") != api_version:
        return {}
    return {str(c.get("name")): c for c in recorded.get("classes") or []}


def merged(
    catalog: Catalog,
    api_version: str,
    day: str,
    earlier: Mapping[str, Any],
    verdicts: Iterable[Verdict],
    found: Iterable[classify.Verdict],
) -> dict[str, Any]:
    """The verdict file's data: what `earlier` holds for `api_version`, updated with the new
    `verdicts` and classes `found` (a class without data doesn't replace one with), for what the
    catalog still has; sorted (levels in catalog order, then presets, fields and pairs by name),
    so a file doesn't change with the order things were asked in."""
    by_trial = {**held(earlier, api_version)}
    by_trial |= {(v.level, v.what): v.record() for v in verdicts}
    order = {lv.id: n for n, lv in enumerate(catalog.levels)}
    kinds = ("preset", "field", "pair")
    kept = [v for v in by_trial.values() if _offered(catalog, v.get("level"), str(v.get("what")))]
    kept.sort(
        key=lambda v: (
            order.get(v.get("level"), len(order)),
            kinds.index(str(v.get("what")).split(" ", 1)[0]),
            str(v.get("what")),
        )
    )
    # An acceptance stays while its field is refused, or has no verdict at this API version
    # yet (an upgrade's run that stopped early); it goes once the field passes everywhere.
    refused = {str(v.get("what")) for v in kept if not v.get("ok")}
    asked = {str(v.get("what")) for v in kept}
    menu = {t.what for t in trials(catalog)}
    acceptances = {
        str(k): v
        for k, v in accepted(earlier).items()
        if k in refused or (k in menu and k not in asked)
    }
    names = {*metrics(catalog), *(d.name for d in catalog.derived)}
    classes = {**held_classes(earlier, api_version)}
    for answer in found:  # no data now leaves what an earlier run found
        if answer.kind != classify.NO_DATA or classes.get(answer.name, {}).get("kind") not in FINAL:
            classes[answer.name] = answer.record()
    no_data = accepted(earlier).get(NO_DATA_ACCEPTED)
    if no_data and _all_without_data(catalog, list(classes.values())):  # goes once one has data
        acceptances[NO_DATA_ACCEPTED] = no_data
    return {
        "api_version": api_version,
        "probed": day,
        **({"accepted": acceptances} if acceptances else {}),
        "verdicts": kept,
        "classes": [classes[name] for name in sorted(classes) if name in names],
    }


def load(path: Path) -> dict[str, Any]:
    """A verdict file's data; empty when there is none."""
    if not path.exists():
        return {}
    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    return data if isinstance(data, dict) else {}


def write(path: Path, data: Mapping[str, Any]) -> None:
    """Writes the file whole or not at all: a run stopped mid-write leaves the last one."""
    text = HEADER + yaml.safe_dump(dict(data), sort_keys=False, allow_unicode=True)
    partial = path.with_name(path.name + ".partial")
    partial.write_text(text, encoding="utf-8")
    os.replace(partial, path)


# The key under `accepted` that lets a menu go without any metric classified (owner, 2026-11-24:
# LinkedIn Ads, whose test account spent on one day only; verified on a customer's account later).
NO_DATA_ACCEPTED = "classes"


def accepted(recorded: Mapping[str, Any]) -> dict[str, str]:
    """The refused menu fields accepted with a reason (owner, 2026-11-22: a field the platform
    offers only to some accounts, refused for every test account, stays on the menu): by trial,
    `field NAME`; and `classes`, a menu whose metrics had no data on any test account. A preset
    must pass, and an acceptance without a reason doesn't count."""
    found = recorded.get("accepted") or {}
    if not isinstance(found, Mapping):  # a hand-edit that isn't `field NAME: reason` lines
        return {}
    return {
        str(k): str(v).strip()
        for k, v in found.items()
        if (str(k).startswith("field ") or k == NO_DATA_ACCEPTED) and str(v or "").strip()
    }


def missing(catalog: Catalog, recorded: Mapping[str, Any], api_version: str) -> list[str]:
    """What the recorded verdicts don't cover or refuse: every preset and every menu field must
    have passed at the manifest's API version, or its refusal be accepted (`accepted`). Pairs
    are the platform's rules: not required."""
    if recorded.get("api_version") != api_version:
        return [f"verdicts are for API {recorded.get('api_version')!r}, not {api_version!r}"]
    excused = accepted(recorded)
    seen = {(v.get("level"), v.get("what")): v for v in recorded.get("verdicts") or []}
    problems = []
    for trial in trials(catalog):
        verdict = seen.get((trial.level, trial.what))
        where = f"{trial.what} at level {trial.level!r}"
        if verdict is None:
            problems.append(f"{where}: not probed")
        elif not _same_fields(verdict, trial):
            problems.append(f"{where}: probed with other fields")
        elif not verdict.get("ok") and trial.what not in excused:
            problems.append(f"{where}: refused by the platform: {verdict.get('said')}")
    return problems


def metrics(catalog: Catalog) -> dict[str, bool]:
    """The menu's numbers (a dynamic field by its `requested_as`), each with the catalog's
    `additive`."""
    found = {f.name: f.additive for f in catalog.fields if not f.always and _metric(f)}
    for d in catalog.dynamic:
        if d.requested_as and _metric(d):
            found[d.requested_as] = d.additive
    return found


def _metric(field: CatalogField | DynamicField) -> bool:
    numeric = field.type in (FieldType.INTEGER, FieldType.NUMBER)
    kind = field.kind or FieldKind.METRIC
    return numeric and kind is FieldKind.METRIC and not field.deprecated


def classes(
    part: Source[Any],
    accounts: Iterable[Mapping[str, Any]],
    catalog: Catalog,
    window: Window,
    ctx: Ctx,
    pause: float = 1.0,
    sleep: Callable[[float], None] = time.sleep,
    *,
    held: Mapping[str, Mapping[str, Any]] | None = None,
    progress: Callable[[list[classify.Verdict]], None] | None = None,
) -> list[classify.Verdict]:
    """A verdict for every metric and derived ratio of the menu, from the first of `accounts`
    (the pipeline's settings for each) whose totals have data for it. A metric `held` (by
    `held_classes()`) already classified is not asked again; `progress` gets the verdicts so far
    after each group of metrics and each account. A metric the platform refuses or fails on
    waits for the next account; the platform being busy, or failing three requests in a row,
    stops the run."""
    done = {name for name, c in (held or {}).items() if c.get("kind") in FINAL}
    wanted = {name: additive for name, additive in metrics(catalog).items() if name not in done}
    derived = [d for d in catalog.derived if not d.deprecated]
    found: dict[str, classify.Verdict] = {}  # with data: final
    no_data: dict[str, classify.Verdict] = {}  # why not yet: the next account may have data
    failures = _Failures(ctx)
    names = [*wanted, *(d.name for d in derived)]

    def so_far() -> list[classify.Verdict]:
        return [
            found.get(n) or no_data.get(n) or classify.Verdict(n, classify.NO_DATA, 0, "no data")
            for n in names
        ]

    for settings in accounts:
        pending = [name for name in wanted if name not in found]
        pending_derived = [d for d in derived if d.name not in found]
        if not pending and not pending_derived:
            break
        config = part.parse_config(settings)
        for group in _batches(part, config, pending, window, ctx, sleep, pause, failures):
            if isinstance(group, _Refused):  # not for this account: the next may give them
                for name in group.names:
                    no_data.setdefault(name, classify.Verdict(name, classify.NO_DATA, 0, group.why))
                continue
            asked, daily, whole = group
            for verdict in _additivity(catalog, asked, daily, whole):
                if verdict.kind != classify.NO_DATA:
                    found[verdict.name] = verdict
            if progress is not None:  # a run stopped by its deadline keeps what it found
                progress(so_far())
        for entry in pending_derived:
            inputs = [str(catalog.export_of(name)) for name in entry.inputs]
            failures.start()
            try:
                d_daily, d_whole = _totals(
                    part, config, [*inputs, entry.api_name], window, ctx, sleep, pause
                )
            except ConnectorError as exc:
                failures.failed(exc, alone=True)  # raises unless it is a verdict
                refused = exc.user_message or str(exc)
                no_data[entry.name] = classify.Verdict(entry.name, classify.NO_DATA, 0, refused)
                continue
            failures.ok()
            verdict = classify.ratio(entry.api_name, entry.formula, d_daily, d_whole)
            if verdict.kind == classify.NOT_RATIO:
                additive = [n for n in d_whole if n != entry.api_name]
                hints = classify.suggestions(entry.api_name, additive, d_daily, d_whole)
                verdict = classify.Verdict(
                    verdict.name, verdict.kind, verdict.days, f"{verdict.evidence}; try {hints}"
                )
            if verdict.kind == classify.NO_DATA:
                no_data[entry.name] = verdict.renamed(entry.name)
            else:
                found[entry.name] = verdict.renamed(entry.name)
        if progress is not None:
            progress(so_far())
    return so_far()


def _all_without_data(catalog: Catalog, classes: Sequence[Mapping[str, Any]]) -> bool:
    """Whether the menu has metrics and none of them had data."""
    kinds = {c.get("name"): c.get("kind") for c in classes}
    wanted = metrics(catalog)
    return bool(wanted) and all(kinds.get(name) == classify.NO_DATA for name in wanted)


def unclassified(catalog: Catalog, recorded: Mapping[str, Any]) -> list[str]:
    """Where the catalog disagrees with the platform's recorded classes: a metric declared
    additive that doesn't add up (or the other way round), a derived formula that doesn't give
    the platform's ratio or couldn't be checked. A metric or a derived entry without data keeps
    its declaration: no test account had the data (owner, 2026-11-19: not a reason to hold a
    connector back)."""
    kinds = {c.get("name"): c.get("kind") for c in recorded.get("classes") or []}
    problems = []
    without = _all_without_data(catalog, recorded.get("classes") or [])
    if without and NO_DATA_ACCEPTED not in accepted(recorded):
        problems.append(
            "no metric had data: probe accounts with activity (--all-accounts, --until)"
        )
    for name, additive in metrics(catalog).items():
        kind = kinds.get(name)
        if kind is None:
            problems.append(f"metric {name}: not classified")
        elif kind == classify.ADDITIVE and not additive:
            problems.append(f"metric {name}: the platform adds it up: drop `additive: false`")
        elif kind == classify.NOT_ADDITIVE and additive:
            problems.append(f"metric {name}: doesn't add up: declare `additive: false`")
        elif kind == classify.NO_DATA and additive and _doubtful(catalog, name):
            problems.append(
                f"metric {name}: no data to classify it, and its name says it may not add up: "
                "probe an account with data, or declare `additive: false`"
            )
    for entry in catalog.derived:
        kind = kinds.get(entry.name)
        if not entry.deprecated and kind not in (classify.RATIO, classify.NO_DATA):
            said = kind or "not checked"
            problems.append(
                f"derived {entry.name}: {said}: its formula must give {entry.api_name!r}"
            )
    return problems


# Compatibility: one call at a time --------------------------------------------------------------


class _Asker:
    """Asks `check()` one trial at a time, paced and within the deadline, and tells a refusal of
    the fields from one of the connection."""

    def __init__(
        self,
        part: Source[Any],
        key: str,
        settings: Mapping[str, Any],
        catalog: Catalog,
        ctx: Ctx,
        pause: float,
        sleep: Callable[[float], None],
        clock: Callable[[], float],
    ) -> None:
        self.part, self.key, self.settings, self.catalog = part, key, settings, catalog
        self.ctx, self.pause, self.sleep, self.clock = ctx, pause, sleep, clock
        self.calls = 0
        self.passed: Trial | None = None  # the last trial the platform took

    def ask(self, trial: Trial) -> tuple[Asked, str | None, bool]:
        """The call's log line; None when the platform took the trial, else what it said; and
        whether that is surely about the fields (`FieldsRefused`). Raises the platform's error
        for anything but a refusal."""
        if self.calls:
            self.sleep(self.pause)  # gentle with the platform's rate limits
        if self.ctx.remaining_seconds() < MARGIN:
            raise Stopped("less than a minute of the deadline is left (--deadline)")
        self.calls += 1
        schema_fields, _ = fields.stored(self.catalog, trial.level, trial.names)
        chosen = {k: v for k, v in self.settings.items() if k not in (self.key, fields.LEVEL_KEY)}
        chosen[self.key] = schema_fields
        if trial.level != self.catalog.default_level:
            chosen[fields.LEVEL_KEY] = trial.level
        chosen.update(self.part.trial_settings(self.key, trial.level, trial.names, self.ctx))
        said, sure = None, True
        started = self.clock()
        try:
            self.part.check(self.key, chosen, self.ctx)
        except FieldsRefused as exc:
            said = exc.user_message or str(exc) or "refused"
        except ConnectorError as exc:
            if exc.kind is not ErrorKind.USER_ACTION:  # not a verdict on the fields: stop
                raise
            said, sure = exc.user_message or str(exc) or "refused", False
        seconds = self.clock() - started
        if said is None:
            self.passed = trial
        return Asked(trial.level, trial.what, seconds, said is None, said or ""), said, sure

    def connected(self, refused: Trial, fallback: Trial | None) -> Iterator[Asked]:
        """After a refusal that may be the connection's (a USER_ACTION that isn't
        `FieldsRefused`): asks the last trial the platform took again, else `fallback`. Raises
        Stopped when the platform refuses that too, or when there is nothing to ask."""
        canary = self.passed or fallback
        if canary is None or canary.names == refused.names:
            raise Stopped(
                f"{refused.what} was refused and no trial has passed yet: is the connection "
                "working? (A wrong first preset is refused too: check it with the platform.)"
            )
        asked, said, _ = self.ask(Trial(canary.level, f"again: {canary.what}", canary.names))
        yield asked
        if said is not None:
            raise Stopped(f"{canary.what} passed before and is refused now: {said}")


class _Walk:
    """The trials of `batched`, level by level."""

    def __init__(
        self, asker: _Asker, held: Mapping[tuple[str | None, str], Mapping[str, Any]], batch: int
    ) -> None:
        self.asker, self.held, self.batch = asker, held, batch
        self.catalog = asker.catalog
        # Groups and kinds of fields that don't all combine (breakdowns): asked one by one.
        self.alone: set[tuple[str, FieldKind]] = set()
        # Bases asked alone in this run: None when the platform took one, else what it said.
        self.bases: dict[tuple[str | None, tuple[str, ...]], str | None] = {}

    def level(self, level: str | None, pairs: str | None) -> Iterator[Asked | Verdict]:
        presets = fields.presets(self.catalog, level)
        default = tuple(fields.preset_picks(self.catalog, presets[0])) if presets else ()
        first = Trial(level, f"preset {presets[0].name}", default) if presets else None
        for preset in presets:
            picks = tuple(fields.preset_picks(self.catalog, preset))
            trial = Trial(level, f"preset {preset.name}", picks)
            said: str | None = None
            if not self._done(trial):
                verdict = yield from self._single(trial, first)
                said = None if verdict.ok else verdict.said
            if trial == first:
                self.bases[(level, default)] = said
        menu = fields.menu(self.catalog, level)
        offered = {item.name for item in menu}
        buckets: dict[tuple[tuple[str, ...], str, FieldKind], list[str]] = {}
        for item in menu:
            if self._done(Trial(level, f"field {item.name}", ())):
                continue
            base = self.asker.part.trial_base(self.asker.key, level, item.name, self.asker.ctx)
            if base is not None and not set(base) <= offered:
                wrong = sorted(set(base) - offered)
                raise ValueError(
                    f"trial_base of {item.name!r} at {level!r}: not on its menu: {wrong}"
                )
            picks = tuple(base) if base is not None else default
            buckets.setdefault((picks, item.group, item.kind), []).append(item.name)
        for (base_, group, kind), names in buckets.items():
            pending = list(names)
            while pending:
                # A batch that passes says nothing of a field alone when one field needs another
                # (Facebook's placement, only beside its platform): the fields of the group whose
                # pairs are asked go one by one.
                one = (group, kind) in self.alone or (pairs is not None and group == pairs)
                size = 1 if one else self.batch
                chunk, pending = pending[:size], pending[size:]
                yield from self._chunk(level, base_, (group, kind), chunk, first)
        grouped = [i.name for i in menu if i.group == pairs] if pairs else []
        for a, b in itertools.combinations(grouped, 2):
            trial = Trial(level, f"pair {a}+{b}", (*default, a, b))
            if not self._done(trial):
                yield from self._single(trial, first)

    def _done(self, trial: Trial) -> bool:
        """Held as passed (a preset, with the fields it has now); a pair, held either way
        (refused pairs are the platform's rules)."""
        record = self.held.get((trial.level, trial.what))
        if record is None:
            return False
        return trial.what.startswith("pair ") or (
            bool(record.get("ok")) and _same_fields(record, trial)
        )

    def _single(
        self, trial: Trial, first: Trial | None
    ) -> Generator[Asked | Verdict, None, Verdict]:
        asked, said, sure = self.asker.ask(trial)
        yield asked
        if said is not None and not sure:
            yield from self.asker.connected(trial, first)
        verdict = _verdict(trial, said)
        yield verdict
        return verdict

    def _chunk(
        self,
        level: str | None,
        base: tuple[str, ...],
        bucket: tuple[str, FieldKind],
        names: list[str],
        first: Trial | None,
    ) -> Iterator[Asked | Verdict]:
        """Each of `names` added to `base`: one trial for all, then halves of a refused one."""
        refused_base = self.bases.get((level, base))
        if refused_base is not None:  # refused alone earlier: nothing to ask
            why = f"its trial base was refused: {refused_base}"
            yield from (Verdict(level, f"field {n}", False, why) for n in names)
            return
        trial = Trial(level, _what(names), (*base, *names))
        asked, said, sure = self.asker.ask(trial)
        yield asked
        if said is None:
            yield from (Verdict(level, f"field {n}", True) for n in names)
            return
        base_said = yield from self._base(level, base, trial, first, fresh=not sure)
        if base_said is not None:  # the base is refused alone: no verdict on these fields
            why = f"its trial base was refused: {base_said}"
            yield from (Verdict(level, f"field {n}", False, why) for n in names)
            return
        refused: list[tuple[Verdict, bool]] = []
        if len(names) == 1:  # the base passed just now or earlier: the refusal is the field's
            refused.append((Verdict(level, f"field {names[0]}", False, said), True))
        else:
            yield from self._halves(level, base, bucket, names, refused)
        if any(not certain for _, certain in refused):  # the connection may have broken since
            yield from self.asker.connected(trial, first)
        yield from (verdict for verdict, _ in refused)

    def _halves(
        self,
        level: str | None,
        base: tuple[str, ...],
        bucket: tuple[str, FieldKind],
        names: list[str],
        refused: list[tuple[Verdict, bool]],
    ) -> Iterator[Asked | Verdict]:
        """`base + names` was refused: halves of it, until each refused field stands alone (into
        `refused`, with whether that is sure). When the first half passes, the second is split
        without being asked whole: the refusal is in it. When both pass, the fields don't all
        combine: the bucket goes one by one from then on."""
        if bucket in self.alone:
            for name in names:
                yield from self._half(level, base, bucket, [name], refused)
            return
        middle = len(names) // 2
        first, second = names[:middle], names[middle:]
        took_first = yield from self._half(level, base, bucket, first, refused)
        if took_first and len(second) > 1:
            yield from self._halves(level, base, bucket, second, refused)
            return
        took_second = yield from self._half(level, base, bucket, second, refused)
        if took_first and took_second:
            self.alone.add(bucket)

    def _half(
        self,
        level: str | None,
        base: tuple[str, ...],
        bucket: tuple[str, FieldKind],
        names: list[str],
        refused: list[tuple[Verdict, bool]],
    ) -> Generator[Asked | Verdict, None, bool]:
        """Asks `base + names`; True when the platform takes it."""
        if len(names) > 1 and bucket in self.alone:  # found meanwhile: one by one
            yield from self._halves(level, base, bucket, names, refused)
            return False
        asked, said, sure = self.asker.ask(Trial(level, _what(names), (*base, *names)))
        yield asked
        if said is None:
            yield from (Verdict(level, f"field {n}", True) for n in names)
            return True
        if len(names) == 1:
            refused.append((Verdict(level, f"field {names[0]}", False, said), sure))
        else:
            yield from self._halves(level, base, bucket, names, refused)
        return False

    def _base(
        self,
        level: str | None,
        base: tuple[str, ...],
        refused: Trial,
        first: Trial | None,
        *,
        fresh: bool,
    ) -> Generator[Asked, None, str | None]:
        """Whether the platform takes `base` alone: None when it does (asked now when `fresh`,
        else when it took it earlier in this run), else what it said. Raises Stopped when the
        connection is what it refuses."""
        known = (level, base) in self.bases and self.bases[(level, base)] is None
        if known and not fresh:
            return None
        if not base:
            if fresh:
                yield from self.asker.connected(refused, first)
            return None
        asked, said, sure = self.asker.ask(Trial(level, "trial base", base))
        yield asked
        if said is not None and not sure:
            yield from self.asker.connected(refused, first)
        self.bases[(level, base)] = said
        return said


def _what(names: Sequence[str]) -> str:
    if len(names) == 1:
        return f"field {names[0]}"
    shown = ", ".join(names[:3]) + (", ..." if len(names) > 3 else "")
    return f"{len(names)} fields: {shown}"


def _levels(catalog: Catalog, chosen: Collection[str] | None) -> list[str | None]:
    """The levels to probe, in catalog order: every one offered, or those `chosen`."""
    offered: list[str | None] = [lv.id for lv in fields.levels(catalog)] or [None]
    return [level for level in offered if chosen is None or level in chosen]


def _verdict(trial: Trial, said: str | None) -> Verdict:
    """A trial's verdict: None said is a pass. A preset's keeps the fields it was asked with."""
    asked = trial.names if trial.what.startswith("preset ") else ()
    return Verdict(trial.level, trial.what, said is None, said or "", asked)


def _same_fields(record: Mapping[str, Any], trial: Trial) -> bool:
    """Whether a recorded verdict is about the trial's fields: a preset's only when it was asked
    with the fields the preset has now (one recorded without fields, as before 2026-11-19, is
    asked again); a field's or a pair's always, as the base it was asked beside is not recorded
    (a changed first preset doesn't re-ask them)."""
    if not trial.what.startswith("preset "):
        return True
    return sorted(record.get("fields") or ()) == sorted(trial.names)


def _offered(catalog: Catalog, level: str | None, what: str) -> bool:
    """Whether a recorded trial is still one the catalog has: a preset of the level, a field or
    both fields of a pair on its menu."""
    kind, _, name = what.partition(" ")
    if kind == "preset":
        return any(p.name == name for p in fields.presets(catalog, level))
    menu = {item.name for item in fields.menu(catalog, level)}
    if kind == "pair":
        return all(n in menu for n in name.split("+"))
    return kind == "field" and name in menu


# Classes: totals() -------------------------------------------------------------------------------


class _Failures:
    """Counts requests failing in a row (the platform is down) and keeps to the deadline."""

    def __init__(self, ctx: Ctx) -> None:
        self.ctx = ctx
        self.in_a_row = 0

    def start(self) -> None:
        if self.ctx.remaining_seconds() < MARGIN:
            raise Stopped("less than a minute of the deadline is left (--deadline)")

    def ok(self) -> None:
        self.in_a_row = 0

    def failed(self, exc: ConnectorError, *, alone: bool) -> None:
        """Returns when the request's metrics are to be asked alone, or given up for the
        account when it asked one (`alone`): after a refusal, or a failure the platform may not
        repeat ("reduce the amount of data"). Raises `exc` when the platform is busy, or
        failed three requests of one metric in a row: it is down."""
        if exc.kind in REFUSALS:
            self.in_a_row = 0
            return
        if exc.kind is not ErrorKind.RETRYABLE:
            raise exc
        if alone:
            self.in_a_row += 1
            if self.in_a_row >= IN_A_ROW:
                raise exc


@dataclass(frozen=True)
class _Refused:
    names: list[str]
    why: str


def _doubtful(catalog: Catalog, name: str) -> bool:
    # "shares" counts posts shared, which adds up (LinkedIn's `shares`, `viralShares`); "share"
    # alone is a proportion (impression share).
    names = f"{name} {catalog.api_name_of(name)}".lower().replace("shares", "")
    return any(word in names for word in DOUBTFUL)


def _batches(
    part: Source[Any],
    config: Any,
    names: Sequence[str],
    window: Window,
    ctx: Ctx,
    sleep: Callable[[float], None],
    pause: float,
    failures: _Failures,
) -> Iterator[tuple[list[str], list[dict[str, Any]], dict[str, Any]] | _Refused]:
    """The totals of `names`, up to 50 in one request; when the platform refuses or fails one,
    one request per name, so a metric it can't total for the account (Google's keyword-only
    Quality Score) is the only one without a verdict."""
    for start in range(0, len(names), TOTALS_BATCH):
        chunk = list(names[start : start + TOTALS_BATCH])
        try:
            failures.start()
            yield chunk, *_totals(part, config, chunk, window, ctx, sleep, pause)
            failures.ok()
            continue
        except ConnectorError as exc:
            failures.failed(exc, alone=len(chunk) == 1)
            if len(chunk) == 1:
                yield _Refused(chunk, exc.user_message or str(exc))
                continue
        for name in chunk:
            try:
                failures.start()
                yield [name], *_totals(part, config, [name], window, ctx, sleep, pause)
                failures.ok()
            except ConnectorError as exc:
                failures.failed(exc, alone=True)
                yield _Refused([name], exc.user_message or str(exc))


def _totals(
    part: Source[Any],
    config: Any,
    names: Sequence[str],
    window: Window,
    ctx: Ctx,
    sleep: Callable[[float], None],
    pause: float,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    daily = part.totals(config, names, window, ctx, daily=True)
    sleep(pause)
    whole = part.totals(config, names, window, ctx, daily=False)
    sleep(pause)
    return daily, (whole[0] if whole else {})


def _additivity(
    catalog: Catalog,
    names: Sequence[str],
    daily: Sequence[Mapping[str, Any]],
    whole: Mapping[str, Any],
) -> list[classify.Verdict]:
    """A verdict per metric; a dynamic field's from its columns (`lead.actions`, ...): additive
    when every column with data adds up."""
    patterns = {d.requested_as: d.pattern for d in catalog.dynamic if d.requested_as}
    found = []
    for name in names:
        if name not in patterns:
            found.append(classify.additivity(name, daily, whole))
            continue
        columns = sorted(
            {k for row in [*daily, whole] for k in row if re.fullmatch(patterns[name], k)}
        )
        verdicts = [classify.additivity(c, daily, whole) for c in columns]
        known = [v for v in verdicts if v.kind != classify.NO_DATA]
        if not known:
            found.append(
                classify.Verdict(
                    name, classify.NO_DATA, 0, f"{len(columns)} columns, none with data"
                )
            )
            continue
        odd = [v for v in known if v.kind == classify.NOT_ADDITIVE]
        kind = classify.NOT_ADDITIVE if odd else classify.ADDITIVE
        said = f"{len(known)} of {len(columns)} columns with data" + (
            f"; not: {[v.name for v in odd]}" if odd else ""
        )
        found.append(classify.Verdict(name, kind, max(v.days for v in known), said))
    return found
