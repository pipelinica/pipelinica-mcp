"""The behaviour every connector must show, checked by `tests/contract` on each connector's own
test case. Test tooling: never used at run time.

A connector's `tests/conformance.py` defines `source_case()` and/or `destination_case()` (one per
role in its manifest), or `tools_case()` for a tools connector. The shared tests then run every
source on its recording, every destination on its fake backend, every tools connector's reads on
its recording, and every source into every destination through the engine
(`tests/contract/test_pairs.py`): any source must work with any destination.
"""

import contextlib
import datetime as dt
import json
from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from pipelinica.connectors.base import (
    Catalog,
    Destination,
    ErrorKind,
    FieldType,
    IncrementalSpec,
    MergeByDate,
    ReplaceAll,
    SettingKind,
    Source,
    Tools,
    Window,
    WriteMode,
)
from pipelinica.connectors.kit.reads import Read
from pipelinica.connectors.testing import FakeCtx

# Every connector must map its platform's auth and quota errors.
REQUIRED_ERROR_KINDS = frozenset({ErrorKind.USER_ACTION, ErrorKind.RATE_LIMITED})
# The column types a discovered catalog's source may yield: the catalog's own types.
FIELD_TYPES = frozenset(kind.arrow_type() for kind in FieldType)


@dataclass(frozen=True)
class SourceCase:
    """A source run the shared tests can repeat offline."""

    # Builds the source with fake waits (one per run: a sealed object keeps no state).
    make: Callable[[], Source[Any]]
    # The pipeline's step_data for this source, including `start_date` when incremental.
    step_data: Mapping[str, Any]
    credentials: Mapping[str, Any]
    app_config: Mapping[str, Any]
    # The window the recording covers (None for a source replaced on every run).
    window: Window | None
    # Serves the recorded API answers, for example `cassettes.replay(path)`.
    serve: Callable[[], AbstractContextManager[Any]]
    # Platform errors and the kind `classify` must give them.
    errors: Mapping[ErrorKind, Exception] = field(default_factory=dict)


@dataclass(frozen=True)
class DestinationCase:
    """A destination on a fake backend the shared tests can write to and read back."""

    # A destination writing to a fresh, empty fake backend, and that backend.
    make: Callable[[], tuple[Destination[Any], Any]]
    step_data: Mapping[str, Any]
    credentials: Mapping[str, Any]
    app_config: Mapping[str, Any]
    # The stored rows (header names to values) of the backend, in any order.
    read: Callable[[Any], list[dict[str, Any]]]
    errors: Mapping[ErrorKind, Exception] = field(default_factory=dict)


@dataclass(frozen=True)
class ToolsCase:
    """A tools connector's settings and reads, on recorded answers the shared tests repeat."""

    make: Callable[[], Tools[Any]]
    reads: tuple[Read[Any], ...]
    credentials: Mapping[str, Any]
    app_config: Mapping[str, Any]
    # The account's settings, as list_options gives them.
    settings: Mapping[str, str]
    # Each read's parameters, by its name: every read is run once.
    calls: Mapping[str, Mapping[str, Any]]
    serve: Callable[[], AbstractContextManager[Any]]
    errors: Mapping[ErrorKind, Exception] = field(default_factory=dict)


def check_tools(case: ToolsCase) -> None:
    """The account setting lists options, and every read answers JSON on the recording."""
    tools = case.make()
    account = next(
        s.key
        for s in tools.config_model.settings()
        if s.kind is SettingKind.CHOICE and not s.depends_on
    )
    missing = sorted({r.name for r in case.reads} - set(case.calls))
    assert not missing, f"tools_case runs no call of the reads {missing}"
    with case.serve():
        ctx = FakeCtx(credentials=dict(case.credentials), app_config=dict(case.app_config))
        options = tools.options(account, {"access_id": "conformance"}, ctx)
        assert options, f"the account setting {account!r} lists no options"
        for read in case.reads:
            answer = read.run(case.settings, read.parse(case.calls[read.name]), ctx)
            json.dumps(answer)  # JSON-able, as the MCP sends it


def source_rows(case: SourceCase, catalog: Catalog, spec: IncrementalSpec | None) -> int:
    """Fetches the recording and checks every batch against the catalog. Returns the rows."""
    source = case.make()
    ctx = FakeCtx(credentials=dict(case.credentials), app_config=dict(case.app_config))
    config = source.parse_config(case.step_data)
    rows = 0
    with case.serve():
        for batch in source.fetch(config, case.window, ctx):
            assert len(set(batch.schema.names)) == batch.num_columns, "duplicate columns"
            for name in batch.schema.names:
                actual = batch.schema.field(name).type
                if catalog.discovered:
                    assert actual in FIELD_TYPES, f"{name}: {actual} is not a catalog type"
                    continue
                expected = catalog.type_of(name)
                assert expected is not None, f"column {name!r} is not in the catalog"
                assert actual == expected.arrow_type(), f"{name}: {actual} is not {expected}"
            if spec is not None and batch.num_rows:
                assert spec.date_column in batch.schema.names, "no date column"
                dates = batch.column(spec.date_column).to_pylist()
                window = case.window
                assert window is not None, "an incremental source's case needs its window"
                assert all(window.start <= day <= window.end for day in dates), dates
            rows += batch.num_rows
    assert rows > 0, "the recording yields no rows"
    return rows


def check_errors(
    classify: Callable[[Exception], ErrorKind], errors: Mapping[ErrorKind, Exception]
) -> None:
    missing = sorted(REQUIRED_ERROR_KINDS - set(errors))
    assert not missing, f"the case shows no platform error of kind {missing}"
    for kind, exc in errors.items():
        assert classify(exc) is kind, f"{exc!r} is classified {classify(exc)}, not {kind}"


# A table every destination must store: one column of each common type.
DAY = dt.date(2026, 11, 8)


def table(days: int = 3, *, start: dt.date = DAY, clicks: int = 10) -> pa.RecordBatch:
    dates = [start + dt.timedelta(days=i) for i in range(days) for _ in range(2)]
    return pa.RecordBatch.from_pydict(
        {
            "date": pa.array(dates, pa.date32()),
            "campaign": ["Alpha", "Beta"] * days,
            "clicks": pa.array([clicks + i for i in range(2 * days)], pa.int64()),
            "spend": pa.array([1.5 + i for i in range(2 * days)], pa.float64()),
            "active": [True, False] * days,
        }
    )


class DestinationRun:
    """Writes to one fake backend as the engine does: the settings a write stores are used by
    the next one."""

    def __init__(self, case: DestinationCase) -> None:
        self.case = case
        self.destination, self.backend = case.make()
        self.step_data = dict(case.step_data)

    def ctx(self) -> FakeCtx:
        return FakeCtx(
            credentials=dict(self.case.credentials), app_config=dict(self.case.app_config)
        )

    def write(self, mode: WriteMode, *batches: pa.RecordBatch) -> None:
        ctx = self.ctx()
        config = self.destination.parse_config(self.step_data)
        with self.destination.begin(config, mode, ctx) as write:
            for batch in batches:
                write.append(batch)
            result = write.commit()
        for saved in ctx.saved_config:
            self.step_data.update(saved)
        self.step_data.update(result.config_updates)

    def aborted(self, mode: WriteMode, batch: pa.RecordBatch) -> None:
        config = self.destination.parse_config(self.step_data)
        with (
            contextlib.suppress(RuntimeError),
            self.destination.begin(config, mode, self.ctx()) as write,
        ):
            write.append(batch)
            raise RuntimeError("the source failed half way")

    def last_date(self) -> dt.date | None:
        config = self.destination.parse_config(self.step_data)
        return self.destination.last_loaded_date(config, "date", self.ctx())

    def stored(self) -> list[tuple[str, ...]]:
        return sorted(_canonical(row) for row in self.case.read(self.backend))


def expected(*batches: pa.RecordBatch) -> list[tuple[str, ...]]:
    return sorted(_canonical(row) for batch in batches for row in batch.to_pylist())


def check_destination(case: DestinationCase) -> None:
    run = DestinationRun(case)
    assert run.last_date() is None, "an empty destination has no last date"
    first = table()
    run.write(ReplaceAll(), first)
    assert run.stored() == expected(first), "a full write reads back as written"
    assert run.last_date() == DAY + dt.timedelta(days=2)

    # The last day restated and one new day: only those dates change.
    restated = table(2, start=DAY + dt.timedelta(days=2), clicks=99)
    restated_from = pa.scalar(DAY + dt.timedelta(days=2), pa.date32())
    kept = first.filter(pc.less(first.column("date"), restated_from))
    run.write(MergeByDate("date"), restated)
    after_merge = run.stored()
    assert after_merge == expected(kept, restated), "a merge replaces only its dates"
    run.write(MergeByDate("date"), restated)
    assert run.stored() == after_merge, "the same merge twice changes nothing"

    run.aborted(MergeByDate("date"), table(1, clicks=-1))
    assert run.stored() == after_merge, "an aborted write leaves the destination unchanged"


@contextlib.contextmanager
def nothing() -> Iterator[None]:
    """`serve` for a source whose case needs no recorded answers."""
    yield


def _canonical(row: Mapping[str, Any]) -> tuple[str, ...]:
    """Cell values as comparable text: destinations store dates, numbers and booleans in their
    own types (a sheet holds `2026-11-08` as text)."""
    return tuple(
        f"{name}={_text(row.get(name))}"
        for name in ("date", "campaign", "clicks", "spend", "active")
    )


def _text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, dt.datetime):
        return value.date().isoformat()
    if isinstance(value, dt.date):
        return value.isoformat()
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    text = str(value)
    return text.lower() if text.lower() in ("true", "false") else text
