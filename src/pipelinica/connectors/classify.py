"""Which metrics add up, and which formulas give the platform's own ratios, as the platform's
numbers say (docs/field-selection.md). For one window, a source's `totals()` gives every metric
per day and once for the whole window:

- a metric is additive when its daily values sum to the whole window's value (impressions,
  spend); not additive when they don't (reach, frequency, CTR);
- a formula over our columns (`clicks / impressions * 100`), each name standing for its sum,
  gives a platform's ratio when it matches the platform's value for every day and for the whole
  window, up to a power of ten (percent, per mille, micros).

A metric with values on fewer than two days gets no verdict. A sum may differ from the whole
window's value by 0.1%: platforms adjust totals slightly (Facebook's 14-day impressions differed
from the sum of the days by 3 in a million), while a metric that doesn't add up differs by far
more (reach by 50%, unique clicks by 9%). A ratio is compared within half a unit of the last
digit the platform shows, and the formula within what its inputs' shown digits allow (spend
shown to the cent moves a 187-impression day's CPM by up to 0.027). `pipelinica fields probe`
records the verdicts; the contract suite holds the catalog to them, so a platform's change fails
CI instead of corrupting customers' totals."""

import itertools
import math
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

from pipelinica.connectors.base import evaluate, formula_names

ADDITIVE = "additive"
NOT_ADDITIVE = "not additive"
RATIO = "ratio"
NOT_RATIO = "not the ratio"
NO_DATA = "no data"
MIN_DAYS = 2
RELATIVE = 1e-6  # float error
NOISE = 1e-3  # how far a platform's total may be from the sum of its days

type Value = str | int | float | None
type Row = Mapping[str, Value]


@dataclass(frozen=True)
class Verdict:
    name: str
    kind: str
    days: int  # with values: what the verdict rests on
    evidence: str  # with the account's numbers: printed, never recorded

    def record(self) -> dict[str, str | int]:
        return {"name": self.name, "kind": self.kind, "days": self.days}

    def renamed(self, name: str) -> "Verdict":
        return Verdict(name, self.kind, self.days, self.evidence)


@dataclass(frozen=True)
class _Number:
    value: float
    slack: float  # half a unit of the last digit shown


def additivity(name: str, daily: Sequence[Row], whole: Row) -> Verdict:
    """Additive when the daily values of `name` sum to the whole window's."""
    days = [n for row in daily if (n := _number(row.get(name))) is not None]
    total = _number(whole.get(name))
    with_values = sum(1 for n in days if n.value)
    if total is None or with_values < MIN_DAYS:
        return Verdict(name, NO_DATA, with_values, f"values on {with_values} days")
    summed = math.fsum(n.value for n in days)
    slack = math.fsum(n.slack for n in days) + total.slack + NOISE * abs(total.value)
    kind = ADDITIVE if abs(summed - total.value) <= slack else NOT_ADDITIVE
    said = f"{with_values} days sum to {summed:.6g}; the whole window is {total.value:.6g}"
    return Verdict(name, kind, with_values, said)


def ratio(name: str, formula: str, daily: Sequence[Row], whole: Row) -> Verdict:
    """Whether `formula` gives the platform's own metric `name` every day and for the whole
    window, up to one power of ten."""
    return _ratio(name, formula, daily, whole)[0]


def suggestions(name: str, additive: Sequence[str], daily: Sequence[Row], whole: Row) -> list[str]:
    """Formulas `a / b` over additive metrics that give `name`, scaled by the power of ten
    found: for a maintainer whose formula doesn't."""
    found = []
    for a, b in itertools.permutations(additive, 2):
        verdict, scale = _ratio(name, f"{a} / {b}", daily, whole)
        if verdict.kind == RATIO and scale is not None:
            found.append(f"{a} / {b}{_scaled(scale)}")
    return found


def _scaled(scale: float) -> str:
    """A power of ten as a derived formula writes it: ` * 100`, ` / 1000000`."""
    power = round(math.log10(scale))
    if power == 0:
        return ""
    return f" * 1{'0' * power}" if power > 0 else f" / 1{'0' * -power}"


def _ratio(
    name: str, formula: str, daily: Sequence[Row], whole: Row
) -> tuple[Verdict, float | None]:
    total = _number(whole.get(name))
    ours = _evaluated(formula, whole)
    if total is None or not total.value or not ours:
        return Verdict(name, NO_DATA, 0, "no value for the whole window"), None
    scale = _scale(total, ours, _spread(formula, whole))
    if scale is None:
        said = f"the whole window: {total.value:.6g}, the formula {ours:.6g}"
        return Verdict(name, NOT_RATIO, 0, said), None
    checked = 0
    for row in daily:
        day, mine = _number(row.get(name)), _evaluated(formula, row)
        if day is None or not day.value or mine is None:
            continue
        if not _close(day, scale * mine, scale * _spread(formula, row)):
            said = f"a day: {day.value:.6g}, the formula {scale * mine:.6g}"
            return Verdict(name, NOT_RATIO, checked, said), None
        checked += 1
    if checked < MIN_DAYS:
        return Verdict(name, NO_DATA, checked, f"values on {checked} days"), None
    said = f"{checked} days and the whole window match, times {scale:g}"
    return Verdict(name, RATIO, checked, said), scale


def _evaluated(formula: str, row: Row) -> float | None:
    values = {}
    for name, raw in row.items():
        number = _number(raw)
        values[name] = number.value if number else None
    return evaluate(formula, values)


def _spread(formula: str, row: Row) -> float:
    """How far the formula's value can move while each of its inputs stays within the digits
    shown: the farthest corner of the inputs' rounding, where a ratio is at its extremes."""
    numbers = {name: _number(row.get(name)) for name in dict.fromkeys(formula_names(formula))}
    values = {name: number.value if number else None for name, number in numbers.items()}
    rounded = {name: number.slack for name, number in numbers.items() if number and number.slack}
    value = evaluate(formula, values)
    if value is None or not rounded:
        return 0.0
    spread = 0.0
    for signs in itertools.product((-1.0, 1.0), repeat=len(rounded)):
        moved = dict(values)
        for (name, slack), sign in zip(rounded.items(), signs, strict=True):
            moved[name] = (values[name] or 0.0) + sign * slack
        corner = evaluate(formula, moved)
        if corner is not None:
            spread = max(spread, abs(corner - value))
    return spread


def _scale(target: _Number, ours: float, spread: float) -> float | None:
    if target.value / ours <= 0:
        return None
    scale = 10.0 ** round(math.log10(target.value / ours))
    return scale if _close(target, scale * ours, scale * spread) else None


def _close(target: _Number, value: float, spread: float) -> bool:
    """Within the target's shown digits, plus how far `value` can move with its inputs'."""
    return abs(target.value - value) <= target.slack + spread + RELATIVE * abs(target.value)


def _number(raw: Value) -> _Number | None:
    """A platform's value: numbers as text keep their shown precision."""
    if raw is None or raw in ("", "-"):
        return None
    if isinstance(raw, str):
        try:
            value = float(raw)
        except ValueError:
            return None
        if not math.isfinite(value):
            return None
        if "." not in raw or "e" in raw.lower():
            return _Number(value, 0.0)  # a whole number, or full precision
        return _Number(value, 0.5 * 10.0 ** -len(raw.split(".", 1)[1]))
    return _Number(float(raw), 0.0) if math.isfinite(float(raw)) else None
