"""Field-selection scenarios (docs/field-selection.md, "Scenarios"): selections a customer can
make, asked live in staging by `pipelinica fields scenarios`, each judged on two things:

- what the picker showed (`compatible()` and the catalog's limits: the fields it greys out
  before a tick, the ticked ones it names as clashing after one) against what the platform said
  on Continue (`check()`): the picker should keep the customer from a refusal (owner,
  2026-11-22);
- the message a refusal gives the customer: it must say something. The platform's own words are
  fine (owner, 2026-11-22: its text is the platform's to keep clear), so a message in them, its
  notation or field codes is only noted.

A connector's `tests/conformance.py` may describe its menu with `SCENARIOS` (a `Plan`): the
fields that split rows (its breakdowns), those the picker asks the platform about, and how many
report types and row lengths its API budget allows. The outcomes go to its
`tests/field_scenarios.yaml`, a refusal with the platform's answer, scrubbed, so `make check`
replays it and holds that it still says something; the release tests hold a live source to a
fresh, complete record without an unaccepted finding. The probe (connectors/probe.py) asks whether
each field works; the scenarios ask whether the picker and its messages behave."""

import contextlib
import datetime as dt
import difflib
import itertools
import json
import re
import time
import urllib.parse
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from enum import StrEnum
from pathlib import Path
from typing import Any, Literal
from unittest import mock

import requests
import requests.adapters
import yaml
from responses import _recorder

from pipelinica.connectors import cassettes, fields
from pipelinica.connectors.base import (
    PERIOD_KEY,
    Catalog,
    CatalogField,
    ConnectorError,
    Ctx,
    ErrorKind,
    FieldKind,
    FieldsRefused,
    Manifest,
    Period,
    Source,
    period_of,
)

FILE = "field_scenarios.yaml"
HEADER = (
    "# Written by `pipelinica fields scenarios` (connectors/scenarios.py). Edit only `accepted`:\n"
    "# a finding accepted with the reason, by scenario id.\n"
)
FRESH_DAYS = 30  # the release tests want every scenario asked within this many days
PAIRED = 10  # popular breakdowns whose pairs are tried
LADDER = 5  # breakdowns a ladder ticks one by one
RULES = 10  # fields with a rule of their own, tried beside the base, per report type
BUDGET = 2000  # platform requests one run makes at most
USAGE_LIMIT = 50.0  # percent of Meta's rate limits at which a run stops
IN_A_ROW = 3  # refusals in a row that aren't about the fields: the connection is broken
# Field codes and API notation customers never need to read.
CODE = re.compile(r"\b[a-z][a-z0-9]*_[a-z0-9_]+\b")
NOTATION = re.compile(r"[\[\]{}]|#\d|\bHTTP\b|\bcode \d")
OWN_WORDS = 24  # characters a message may share with the platform's answer
NO_MESSAGE = "no message"  # `unclear()`'s reason for a refusal that says nothing
USAGE_HEADERS = ("x-app-usage", "x-business-use-case-usage", "x-ad-account-usage")
# The percentages in those headers (not `reset_time_duration` or the time to regain access).
PERCENTS = frozenset({"call_count", "total_cputime", "total_time", "acc_id_util_pct"})
# Query parameters derived from a credential that the shared scrub keeps (Meta's HMAC of the
# token, which cassette replays recompute): a record replaces them, as replay ignores the query.
DERIVED = frozenset({"appsecret_proof"})


class Finding(StrEnum):
    OVER_GREYED = "over-greyed"  # the picker greyed, or named as clashing, what the platform takes
    UNCLEAR = "unclear"  # a refusal says nothing, or (noted only) not in our words
    MISSED = "missed"  # the picker let it through silently and the platform refused it
    WARNED = "warned"  # the picker named the clash after the tick; the platform refused it
    ERROR = "error"  # the picker's hint or the check failed: a defect


class Severity(StrEnum):
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"


BLOCKING = frozenset({Severity.HIGH, Severity.MEDIUM})


@dataclass(frozen=True)
class Plan:
    """How a connector's menu is tried (its `tests/conformance.py` `SCENARIOS`)."""

    # The fields that split rows (breakdowns); None: every dimension.
    splits: Callable[[CatalogField], bool] | None = None
    # The splits the picker asks the platform about (`compatible`); None: all of them.
    hinted: Callable[[CatalogField], bool] | None = None
    # Combinations at every report type, or at the default one only (presets: always all).
    levels: Literal["all", "default"] = "all"
    # Combinations also with rows of a month (a longer period changes some platforms' rules).
    longer: bool = True
    budget: int = BUDGET
    # Fields with a rule of their own (a partner they need, the action type they refuse), which
    # the connector knows: each is ticked beside the base, without what it needs.
    rules: frozenset[str] = frozenset()
    # The dimensions that fill a report to the catalog's `max_dimensions`, in order: ones known
    # to combine with the base; empty: the breakdowns, the popular ones first.
    fill: tuple[str, ...] = ()


@dataclass(frozen=True)
class Scenario:
    level: str | None
    period: Period
    # preset, pair, beside, ladder, ladder-others, rule, no-metric, every-metric, metric-cap,
    # every-dimension, dimension-cap
    kind: str
    base: tuple[str, ...]  # ticked before
    added: tuple[str, ...]  # ticked last
    label: str  # what the id names: a preset, or the breakdowns the kind is about

    @property
    def id(self) -> str:
        return f"{self.level or '-'}/{self.period.value}/{self.kind}/{self.label}"

    @property
    def names(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys((*self.base, *self.added)))


@dataclass(frozen=True)
class Outcome:
    scenario: Scenario
    taken: bool | None  # what the platform said; None: no verdict (an error)
    greyed: tuple[str, ...] = ()  # the added names the picker greyed out before the tick
    clashed: tuple[str, ...] = ()  # the ticked names it named as clashing after the tick
    # False: the customer can't get here (a ladder past a greyed or refused step, a pair whose
    # first breakdown the picker greys out on the base): only the message counts.
    reachable: bool = True
    message: str = ""  # the customer's message on a refusal
    said: str = ""  # the refusal's own text, for the record
    finding: str = ""
    severity: str = ""
    why: str = ""
    exchange: tuple[Mapping[str, Any], ...] = ()  # the platform's answer to a refusal, scrubbed
    day: str = field(default_factory=lambda: dt.date.today().isoformat())

    def record(self) -> dict[str, Any]:
        s = self.scenario
        found: dict[str, Any] = {
            "id": s.id,
            "day": self.day,
            "fields": sorted(s.names),
            "platform": {True: "took it", False: "refused", None: "no verdict"}[self.taken],
        }
        optional = {
            "greyed": list(self.greyed),
            "clashed": list(self.clashed),
            "reachable": None if self.reachable else False,
            "message": self.message,
            "said": self.said,
            "finding": str(self.finding),
            "severity": str(self.severity),
            "why": self.why,
            "exchange": [dict(e) for e in self.exchange],
        }
        found.update({k: v for k, v in optional.items() if v not in (None, "", [])})
        return found


class Stopped(Exception):
    """The run can't go on (the budget, Meta's usage, a broken connection, a platform that is
    down or busy). What was found so far stands; the next run resumes."""


# The plan --------------------------------------------------------------------------------------


def plan(catalog: Catalog, declared: Plan, periods: Sequence[Period]) -> list[Scenario]:
    """The scenarios of a menu, the same for the same catalog: every preset at every report
    type; then, at the report types `declared.levels` names and in each of `periods`: pairs of
    the popular breakdowns (of the first ones when none is popular), a breakdown of each
    category beside the first popular one, and two ladders (the popular breakdowns, then one of
    each category, ticked one by one); and with rows of a day: each field with a rule of its own
    (`declared.rules`) beside the base, the first preset without its metrics, the base with
    every metric (as many as the catalog's `max_metrics` allows) and with as many dimensions as
    its `max_dimensions` allows (`declared.fill`), and each of those limits with one field more,
    which the picker greys out. The base is the first preset without its breakdowns."""
    by_name = {f.name: f for f in catalog.fields}
    splits = _splits(catalog, declared)
    kinds = _kinds(catalog)
    levels: list[str | None] = [lv.id for lv in fields.levels(catalog)] or [None]
    combined = levels if declared.levels == "all" else levels[:1]
    found: list[Scenario] = []
    seen: set[tuple[str | None, Period, frozenset[str]]] = set()

    def add(s: Scenario) -> None:
        key = (s.level, s.period, frozenset(s.names))
        if key not in seen:
            seen.add(key)
            found.append(s)

    for level in levels:
        presets = fields.presets(catalog, level)
        for p in presets:
            add(
                Scenario(
                    level, Period.DAY, "preset", (), tuple(fields.preset_picks(catalog, p)), p.name
                )
            )
        if level not in combined or not presets:
            continue
        menu = fields.menu(catalog, level)
        split = [i for i in menu if i.name in by_name and splits(by_name[i.name])]
        names = {i.name for i in split}
        base = tuple(n for n in fields.preset_picks(catalog, presets[0]) if n not in names)
        popular = [i.name for i in split if i.popular][:PAIRED]
        paired = popular or [i.name for i in split][:PAIRED]
        others: dict[str, str] = {}
        for item in split:
            if not item.popular:
                others.setdefault(item.category, item.name)
        reps = list(others.values())
        anchor = popular[0] if popular else (reps[0] if reps else None)
        for period in periods:
            # Ladders first: a pair or a beside that repeats a ladder's step is the one dropped,
            # so the ladder still knows where the customer can't go on.
            for kind, order in (("ladder", popular), ("ladder-others", reps)):
                for k in range(1, min(LADDER, len(order)) + 1):
                    label = "+".join(order[:k])
                    add(
                        Scenario(
                            level, period, kind, (*base, *order[: k - 1]), (order[k - 1],), label
                        )
                    )
            for a, b in itertools.combinations(paired, 2):
                add(Scenario(level, period, "pair", (*base, a), (b,), f"{a}+{b}"))
            if anchor is not None:
                for rep in reps:
                    if rep != anchor:
                        add(
                            Scenario(
                                level, period, "beside", (*base, anchor), (rep,), f"{anchor}+{rep}"
                            )
                        )
        ruled = [i.name for i in menu if i.name not in base and i.name in declared.rules]
        for name in ruled[:RULES]:
            add(Scenario(level, Period.DAY, "rule", base, (name,), name))
        first = fields.preset_picks(catalog, presets[0])
        dimensions = tuple(n for n in first if kinds.get(n) is FieldKind.DIMENSION)
        if dimensions and len(dimensions) < len(first):
            add(Scenario(level, Period.DAY, "no-metric", (), dimensions, presets[0].name))
        most = fields.limits(catalog, level)
        free = max(0, fields.MAX_FIELDS - len(base))
        dimension_order = list(declared.fill) or [
            i.name for i in sorted(split, key=lambda i: not i.popular)
        ]
        for kind, order, every, cap in (
            (FieldKind.METRIC, [i.name for i in menu], "every-metric", "metric-cap"),
            (FieldKind.DIMENSION, dimension_order, "every-dimension", "dimension-cap"),
        ):
            offered = {i.name for i in menu if i.kind is kind}
            picks = [n for n in dict.fromkeys(order) if n in offered and n not in base]
            ticked = sum(1 for n in base if kinds.get(n) is kind)
            room = min(free, max(0, most[kind] - ticked)) if kind in most else free
            if picks[:room] and (kind is FieldKind.METRIC or kind in most):
                add(Scenario(level, Period.DAY, every, base, tuple(picks[:room]), "all"))
            if kind in most and room < free and len(picks) > room:
                full = (*base, *picks[:room])
                add(Scenario(level, Period.DAY, cap, full, (picks[room],), "over"))
    return found


def periods(manifest: Manifest, declared: Plan) -> list[Period]:
    """The row lengths the combinations are tried with: a day, and a month when the source offers
    it and `declared.longer`."""
    offered = manifest.incremental.periods if manifest.incremental else ()
    return [Period.DAY, *([Period.MONTH] if declared.longer and Period.MONTH in offered else [])]


def fixture_ids(settings: Mapping[str, Any], fixture: Mapping[str, Any]) -> dict[str, str]:
    """What a recorded exchange's live ids become (the connection's account in `settings` ->
    the conformance case's fixture `fixture`), so replay asks the fixture account's paths: each
    setting both have as text, its digits alone (`act_123` and `123`, `123-456-7890`), and
    its percent-encoded form (`https%3A%2F%2Fshop.com%2F`)."""
    found: dict[str, str] = {}
    for name, value in fixture.items():
        live = settings.get(name)
        if not (isinstance(value, str) and isinstance(live, str)) or live == value:
            continue
        bare = re.sub(r"\D", "", value) or value  # the fixture's digits alone
        if len(live) >= 4:
            found[live] = bare if live.isdigit() else value  # in the live id's own shape
        digits = re.sub(r"\D", "", live)
        if len(digits) >= 4 and digits != live:
            found[digits] = bare
        encoded = urllib.parse.quote(live, safe="")
        if len(live) >= 4 and encoded != live:  # in a path (Search Console's site URL)
            found[encoded] = urllib.parse.quote(value, safe="")
    return found


def hinted_names(catalog: Catalog, declared: Plan) -> frozenset[str]:
    """The breakdowns the picker asks the platform about."""
    splits = _splits(catalog, declared)
    hinted = declared.hinted or splits
    return frozenset(f.name for f in catalog.fields if splits(f) and hinted(f))


def _kinds(catalog: Catalog) -> dict[str, FieldKind]:
    """Each menu field's kind, at any report type (a catalog field may leave it to its group)."""
    levels: list[str | None] = [lv.id for lv in fields.levels(catalog)] or [None]
    return {item.name: item.kind for level in levels for item in fields.menu(catalog, level)}


def _splits(catalog: Catalog, declared: Plan) -> Callable[[CatalogField], bool]:
    if declared.splits is not None:
        return declared.splits
    kinds = _kinds(catalog)
    return lambda f: kinds.get(f.name) is FieldKind.DIMENSION and not f.always


# The judge -------------------------------------------------------------------------------------


def unclear(message: str, answer: str) -> str:
    """Why a refusal's message isn't in our words ("" when it is): no message, a field code, the
    API's notation, or a long stretch of the platform's own `answer` (its response bodies)."""
    if not message.strip():
        return NO_MESSAGE
    code = CODE.search(message)
    if code:
        return f"a field code ({code[0]})"
    notation = NOTATION.search(message)
    if notation:
        return f"the API's notation ({notation[0]})"
    if answer:
        # Case kept: our labels (Age, Country) may be the platform's names (age, country).
        match = difflib.SequenceMatcher(None, message, answer, autojunk=False).find_longest_match()
        shared = message[match.a : match.a + match.size].strip()
        if len(shared) >= OWN_WORDS:
            return f"the platform's own words ({shared!r})"
    return ""


def judge(outcome: Outcome, answer: str, hinted: frozenset[str]) -> Outcome:
    """The outcome with its finding. A refusal that says nothing is unclear first (high, or
    medium when the customer can't reach it through the picker). Otherwise what the picker
    showed comes first (owner, 2026-11-22: it should keep the customer from a refusal on
    Continue): a preset the platform refuses, or one the picker calls clashing (high); a field
    it greyed that the platform takes (over-greyed, high); a refusal it let through silently
    (missed: medium for a field it asks the platform about, low for one it doesn't by design) or
    named after the tick (warned, low). A message in the platform's own words is fine (owner,
    2026-11-22): noted as unclear, low, when nothing else is found."""
    s, taken = outcome.scenario, outcome.taken
    if outcome.finding:  # an error, judged where it happened
        return outcome
    if s.kind == "preset":
        if taken and outcome.clashed:
            why = f"the picker names {', '.join(outcome.clashed)} as clashing in a preset"
            return replace(outcome, finding=Finding.OVER_GREYED, severity=Severity.HIGH, why=why)
        if taken:
            return outcome
        if unclear(outcome.message, answer) == NO_MESSAGE:
            return replace(outcome, finding=Finding.UNCLEAR, severity=Severity.HIGH, why=NO_MESSAGE)
        return replace(
            outcome,
            finding=Finding.MISSED,
            severity=Severity.HIGH,
            why="a preset the platform refuses",
        )
    if taken:
        if outcome.greyed and outcome.reachable:
            why = f"the picker greys out {', '.join(outcome.greyed)}, which the platform takes"
            return replace(outcome, finding=Finding.OVER_GREYED, severity=Severity.HIGH, why=why)
        return outcome
    why = unclear(outcome.message, answer)
    seen = outcome.reachable and not outcome.greyed
    if why == NO_MESSAGE:
        severity = Severity.HIGH if seen else Severity.MEDIUM
        return replace(outcome, finding=Finding.UNCLEAR, severity=severity, why=why)
    if seen and outcome.clashed:
        return replace(outcome, finding=Finding.WARNED, severity=Severity.LOW)
    if seen:
        asked = any(n in hinted for n in s.added)
        severity = Severity.MEDIUM if asked else Severity.LOW
        why = (
            "the picker asks the platform about it" if asked else "the picker doesn't ask about it"
        )
        return replace(outcome, finding=Finding.MISSED, severity=severity, why=why)
    if why:  # greyed, or past a greyed step: only the message counts
        return replace(outcome, finding=Finding.UNCLEAR, severity=Severity.LOW, why=why)
    return outcome


# The run ---------------------------------------------------------------------------------------


class Meter:
    """Counts the platform requests of a run and reads Meta's usage headers (percent of its
    rate limits); `over()` says when the run must stop."""

    def __init__(self, budget: int, usage_limit: float = USAGE_LIMIT) -> None:
        self.budget, self.usage_limit = budget, usage_limit
        self.requests = 0
        self.usage = 0.0

    def seen(self, headers: Mapping[str, str]) -> None:
        """One request, with its response's headers."""
        self.requests += 1
        lowered = {str(k).lower(): v for k, v in headers.items()}
        for name in USAGE_HEADERS:
            raw = lowered.get(name)
            if raw:
                with contextlib.suppress(ValueError, TypeError):
                    self.usage = max(self.usage, _highest(json.loads(raw)))

    def over(self) -> str:
        if self.requests >= self.budget:
            return f"the budget of {self.budget} platform requests is spent"
        if self.usage >= self.usage_limit:
            return f"Meta's usage is at {self.usage:.0f}% of its limits"
        return ""


@contextlib.contextmanager
def metered(meter: Meter) -> Iterator[Meter]:
    """Every `requests` call in the block is counted by `meter` (those a `responses` recorder
    makes bypass it: the runner counts a check's from its recording)."""
    real = requests.adapters.HTTPAdapter.send

    def send(
        adapter: requests.adapters.HTTPAdapter, request: Any, *args: Any, **kwargs: Any
    ) -> Any:
        response = real(adapter, request, *args, **kwargs)
        meter.seen(response.headers)
        return response

    with mock.patch.object(requests.adapters.HTTPAdapter, "send", send):
        yield meter


class Runner:
    """Asks the scenarios of one connection, one at a time: the picker's hint before the tick,
    the check, and the hint after a refusal the hint didn't grey."""

    def __init__(
        self,
        part: Source[Any],
        key: str,
        settings: Mapping[str, Any],
        catalog: Catalog,
        declared: Plan,
        ctx: Ctx,
        *,
        meter: Meter,
        replace: Mapping[str, str] | None = None,
        pause: float = 0.5,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.part, self.key, self.catalog, self.ctx = part, key, catalog, ctx
        self.settings = {
            k: v
            for k, v in settings.items()
            if k not in (key, fields.LEVEL_KEY, PERIOD_KEY, "start_date", "end_date")
        }
        self.hinted = hinted_names(catalog, declared)
        self.meter, self.replace, self.pause, self.sleep = meter, dict(replace or {}), pause, sleep
        self.secrets = [str(v) for v in (*ctx.credentials.values(), *ctx.app_config.values()) if v]
        self.asked = 0
        self.not_fields = 0  # refusals in a row that aren't about the fields
        self.beyond: set[tuple[str | None, Period, str]] = set()  # ladders past a greyed step

    def outcome(self, s: Scenario) -> Outcome:
        stopping = self.meter.over()
        if stopping:
            raise Stopped(stopping)
        if self.asked:
            self.sleep(self.pause)
        self.asked += 1
        answered = dict(self.settings)
        if s.period is not Period.DAY:
            answered[PERIOD_KEY] = s.period.value
        ladder = (s.level, s.period, s.kind)
        reachable = not (s.kind.startswith("ladder") and ladder in self.beyond)
        try:
            before = frozenset() if s.kind == "preset" else self._hint(s.level, s.base, answered)
            if reachable and s.kind in ("pair", "beside") and s.base:
                # The pair's first breakdown, greyed out on the base: no customer gets here.
                reachable = s.base[-1] not in self._hint(s.level, s.base[:-1], answered)
        except Exception as exc:  # compatible() returns nothing when it can't ask: a defect
            return self._error(s, f"the picker's hint failed: {self._hide(repr(exc))}")
        greyed = tuple(n for n in s.added if n in before)
        taken, message, said, exchange, answer = self._check(s, answered)
        if taken is None:
            return self._error(s, message)
        clashed: tuple[str, ...] = ()
        if s.kind == "preset" or (taken is False and not greyed and reachable):
            try:
                after = self._hint(s.level, s.names, answered)
            except Exception as exc:
                return self._error(s, f"the picker's hint failed: {self._hide(repr(exc))}")
            clashed = tuple(n for n in s.names if n in after)
        if s.kind.startswith("ladder") and (greyed or not taken):
            self.beyond.add(ladder)
        outcome = Outcome(
            s,
            taken,
            greyed,
            clashed,
            reachable,
            message,
            said,
            exchange=tuple(exchange) if taken is False else (),
        )
        return judge(outcome, answer, self.hinted)

    def recall(self, s: Scenario, entry: Mapping[str, Any]) -> None:
        """A recorded outcome the run doesn't ask again: a ladder step greyed or refused ends
        what the customer can reach of that ladder."""
        if s.kind.startswith("ladder") and (
            entry.get("greyed") or entry.get("platform") != "took it"
        ):
            self.beyond.add((s.level, s.period, s.kind))

    def _hint(
        self, level: str | None, names: Sequence[str], answered: Mapping[str, Any]
    ) -> frozenset[str]:
        """What the picker greys beside `names`: the platform's hint, and the catalog's limits
        once reached."""
        if not names:
            return frozenset()
        hinted = self.part.compatible(self.key, level, list(names), answered, self.ctx)
        return frozenset(hinted) | fields.capped(self.catalog, level, names, period_of(answered))

    def _check(
        self, s: Scenario, answered: Mapping[str, Any]
    ) -> tuple[bool | None, str, str, list[dict[str, Any]], str]:
        """What the platform said: taken (True, False, or None for an error), the message, the
        refusal's text, the exchange (scrubbed) and the platform's answer (its bodies)."""
        schema_fields, _ = fields.stored(self.catalog, s.level, s.names)
        chosen = {**answered, self.key: schema_fields}
        if s.level != self.catalog.default_level:
            chosen[fields.LEVEL_KEY] = s.level
        recorder = _recorder.Recorder()
        registered: list[Any] = []
        taken: bool | None = True
        message = said = ""
        try:
            with recorder:
                try:
                    self.part.check(self.key, chosen, self.ctx)
                finally:
                    registered = list(recorder.get_registry().registered)
                    for response in registered:  # counted however the check ends
                        self.meter.seen(dict(getattr(response, "headers", None) or {}))
        except FieldsRefused as exc:
            taken, message, said = False, exc.user_message or "", str(exc)
            self.not_fields = 0
        except ConnectorError as exc:
            if exc.kind in (ErrorKind.RATE_LIMITED, ErrorKind.RETRYABLE):
                raise Stopped(f"the platform is busy or down: {self._hide(str(exc))}") from exc
            if exc.kind is ErrorKind.USER_ACTION:
                self.not_fields += 1
                if self.not_fields >= IN_A_ROW:
                    raise Stopped(
                        f"{IN_A_ROW} refusals in a row aren't about the fields: is the "
                        f"connection working? {exc.user_message or exc}"
                    ) from exc
                taken, message, said = False, exc.user_message or "", str(exc)
            else:
                return None, f"the check failed: {self._hide(str(exc))}", "", [], ""
        except Exception as exc:  # not a classified error: a defect in the connector
            failed = f"{type(exc).__name__}: {exc}"
            return None, f"the check failed: {self._hide(failed)}", "", [], ""
        else:
            self.not_fields = 0
        entries = [_entry(r) for r in registered]
        # The platform's words: its bodies, and the refusal's own text unless that is the message
        # (a connector's own sentence, raised as both).
        answer = " ".join(str(e.get("body") or "") for e in entries)
        if said and said != message:
            answer = f"{answer} {said}"

        scrubbed = cassettes.scrub({"responses": [{"response": e} for e in entries]}, self.replace)
        exchange = [
            {**e["response"], "url": scrub_derived(str(e["response"]["url"]))}
            for e in scrubbed["responses"]
        ]
        return taken, self._hide(message), self._hide(said), exchange, answer

    def _error(self, s: Scenario, why: str) -> Outcome:
        return Outcome(s, None, finding=Finding.ERROR, severity=Severity.HIGH, why=why)

    def _hide(self, text: str) -> str:
        for secret in self.secrets:
            if len(secret) >= 8:
                text = text.replace(secret, "<hidden>")
        return cassettes._replace(text, self.replace)


def scrub_derived(url: str) -> str:
    """`url` with the values derived from a credential (DERIVED) replaced by fixtures."""
    parts = urllib.parse.urlsplit(url)
    query = [
        (name, f"fixture-{name}" if name in DERIVED else value)
        for name, value in urllib.parse.parse_qsl(parts.query, keep_blank_values=True)
    ]
    return urllib.parse.urlunsplit(parts._replace(query=urllib.parse.urlencode(query)))


def leaks(data: Mapping[str, Any]) -> list[str]:
    """Credentials, and values derived from them, a record's exchanges hold without a fake
    marker: empty for a clean record."""
    found = []
    for entry in data.get("scenarios") or []:
        for response in entry.get("exchange") or []:
            url = str(response.get("url"))
            query = urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query)
            values = [*query, *cassettes._credentials(cassettes._json(response.get("body")))]
            found += [
                f"{entry['id']}: {name} is not a fake value"
                for name, value in values
                if (name in cassettes.CREDENTIAL_NAMES or name in DERIVED)
                and not any(m in str(value).lower() for m in cassettes.FAKE_MARKERS)
            ]
            if "headers" in response:
                found.append(f"{entry['id']}: response headers were kept")
    return found


def regressed(
    entry: Mapping[str, Any], message: str, answer: str, accepted: Mapping[str, Any]
) -> str:
    """Why a replayed refusal fails ("" when it doesn't): it said something when recorded and
    says nothing now. Its words may change: the platform's own are fine (owner, 2026-11-22). An
    accepted one passes."""
    if entry.get("id") in accepted or not str(entry.get("message") or "").strip():
        return ""
    if unclear(message, answer) == NO_MESSAGE:
        return f"said {entry.get('message')!r} when recorded, now nothing"
    return ""


def _entry(response: Any) -> dict[str, Any]:
    return {
        "method": response.method,
        "url": response.url,
        "body": response.body,
        "status": response.status,
        "content_type": response.content_type,
        "auto_calculate_content_length": False,
    }


def _highest(value: Any) -> float:
    """The highest percentage (PERCENTS) in one of Meta's usage headers, nested in objects and
    lists (one per business, per use case)."""
    if isinstance(value, dict):
        found = [_highest(v) for v in value.values() if isinstance(v, dict | list)]
        found += [
            float(v)
            for k, v in value.items()
            if k in PERCENTS and isinstance(v, int | float) and not isinstance(v, bool)
        ]
        return max(found or [0.0])
    if isinstance(value, list):
        return max([_highest(v) for v in value] or [0.0])
    return 0.0


# The record ------------------------------------------------------------------------------------


def load(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    # libyaml's safe loader where installed: a record runs to thousands of lines.
    loader = getattr(yaml, "CSafeLoader", yaml.SafeLoader)
    return yaml.load(path.read_text(), Loader=loader) or {}


def held(
    recorded: Mapping[str, Any], api_version: str, today: dt.date
) -> dict[str, Mapping[str, Any]]:
    """The recorded scenarios a run needn't ask again: at the API version, fresh, and without a
    finding that blocks (high or medium, not accepted), which is asked again to see a fix. A low
    or accepted finding waits until it grows stale (`--fresh` asks it sooner): asked on every
    run, it spent Facebook's budget (shared with production) on known answers."""
    if recorded.get("api_version") != api_version:
        return {}
    accepted = recorded.get("accepted") or {}
    return {
        entry["id"]: entry
        for entry in recorded.get("scenarios") or []
        if fresh(entry, today)
        and (entry.get("severity") not in BLOCKING or entry["id"] in accepted)
    }


def fresh(entry: Mapping[str, Any], today: dt.date) -> bool:
    try:
        day = dt.date.fromisoformat(str(entry.get("day")))
    except ValueError:
        return False
    return (today - day).days <= FRESH_DAYS


def same(entry: Mapping[str, Any], s: Scenario) -> bool:
    return sorted(entry.get("fields") or ()) == sorted(s.names)


def merged(
    planned: Sequence[Scenario],
    recorded: Mapping[str, Any],
    outcomes: Sequence[Outcome],
    api_version: str,
) -> dict[str, Any]:
    """The file's contents: one entry per planned scenario that has one (this run's, else the
    recorded one at the same API version and with the same fields), in plan order; acceptances
    kept for the scenarios that still have a finding."""
    new = {o.scenario.id: o.record() for o in outcomes}
    old = {}
    if recorded.get("api_version") == api_version:
        old = {e["id"]: e for e in recorded.get("scenarios") or []}
    entries = []
    for s in planned:
        entry = new.get(s.id) or old.get(s.id)
        if entry is not None and same(entry, s):
            entries.append(entry)
    findings = {e["id"] for e in entries if e.get("finding")}
    have = {e["id"] for e in entries}
    # An acceptance stays while its scenario has a finding, or has no entry at this API version
    # yet (an upgrade's run that stopped early); it goes once asked without the finding.
    planned_ids = {s.id for s in planned}
    accepted = {
        k: v
        for k, v in (recorded.get("accepted") or {}).items()
        if k in findings or (k in planned_ids and k not in have)
    }
    return {"api_version": api_version, "accepted": accepted, "scenarios": entries}


def write(path: Path, data: Mapping[str, Any]) -> None:
    path.write_text(
        HEADER + yaml.safe_dump(dict(data), sort_keys=False, allow_unicode=True, width=100)
    )


def open_findings(data: Mapping[str, Any]) -> list[Mapping[str, Any]]:
    """The recorded findings that block a release: high or medium, and not accepted."""
    accepted = data.get("accepted") or {}
    return [
        e
        for e in data.get("scenarios") or []
        if e.get("severity") in BLOCKING and e["id"] not in accepted
    ]


def missing(
    planned: Sequence[Scenario], data: Mapping[str, Any], api_version: str, today: dt.date
) -> list[str]:
    """The planned scenarios the record lacks: never asked, asked with other fields, at another
    API version, or longer ago than FRESH_DAYS."""
    if data.get("api_version") != api_version:
        return [s.id for s in planned]
    by_id = {e["id"]: e for e in data.get("scenarios") or []}
    return [
        s.id
        for s in planned
        if s.id not in by_id or not same(by_id[s.id], s) or not fresh(by_id[s.id], today)
    ]


# The replay ------------------------------------------------------------------------------------


@contextlib.contextmanager
def serving(exchange: Sequence[Mapping[str, Any]]) -> Iterator[None]:
    """Serves a recorded exchange in order, whatever the query string and body (a check asks one
    request after another): the method and the path must match."""
    import responses

    queue = list(exchange)

    def answer(request: Any) -> tuple[int, dict[str, str], str]:
        if not queue:
            raise AssertionError(f"not in the recording: {request.method} {request.url}")
        entry = queue.pop(0)
        recorded, asked = (
            urllib.parse.urlsplit(str(entry["url"])),
            urllib.parse.urlsplit(request.url),
        )
        if (entry["method"], recorded.netloc, recorded.path) != (
            request.method,
            asked.netloc,
            asked.path,
        ):
            raise AssertionError(
                f"asked {request.method} {asked.path}, recorded {entry['method']} {recorded.path}"
            )
        headers = {"Content-Type": str(entry.get("content_type") or "application/json")}
        return int(entry.get("status") or 200), headers, str(entry.get("body") or "")

    with responses.RequestsMock(assert_all_requests_are_fired=False) as served:
        for method in ("GET", "POST", "PUT", "DELETE", "PATCH"):
            served.add_callback(method, re.compile(r".*"), callback=answer)
        yield
