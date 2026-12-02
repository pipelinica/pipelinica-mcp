"""Turns Insights rows into Arrow record batches, as legacy `pipeline_vm/facebook_ads.py` and
`formatting.format_columns` shaped them:

- A field Facebook answers per action type (the catalog's `dynamic:` entries: `actions`,
  `action_values`, `conversions`, ...) becomes one column per type, `<type>.<suffix>`
  (`lead.actions`, `lead.values`): the fields in the catalog's order, each one's columns in
  the order the types first appear. A row without that type gets 0, or stays empty for a
  non-additive one (a unique count, a ratio).
- An action's number is its `1d_click` value if present, else `value`, else 0. Results
  (`results`, `cost_per_result`) come per indicator (`actions:link_click`), one value each.
- Any other field Facebook answers as a list of entries (outbound clicks, video counts) is one
  plain column under its catalog name: the sum of the entries, each read as an action's number.
  A value that can't be summed (the average play time) must come as one entry. Missing: 0, or
  empty for a non-additive one.
- `date_start` becomes `date`; `date_stop` is dropped.
- Columns keep our catalog names; a field Facebook renamed is read under its `api_name`.
- Missing integer and number fields become 0, but a missing non-additive one (reach, frequency:
  Facebook leaves them out where it can't count them) stays empty. Missing text stays empty
  (legacy wrote "nan"); text Facebook sends as an object or a list (a creative asset) is
  written as JSON.
"""

import datetime as dt
import json
from collections.abc import Mapping, Sequence
from decimal import Decimal, InvalidOperation
from typing import Any

import pyarrow as pa

from pipelinica.connectors.base import ConnectorError, DynamicField, ErrorKind, FieldType
from pipelinica.connectors.kit.catalog import catalog_of

CATALOG = catalog_of(__file__)
# Insights request fields that expand into one column per action type, each with its catalog
# entry, and its column suffix.
DYNAMIC = {d.requested_as: d for d in CATALOG.dynamic if d.requested_as}
ACTION_FIELDS = {name: str(d.suffix) for name, d in DYNAMIC.items()}
PREFERRED_ATTRIBUTION = "1d_click"


def to_batch(
    rows: Sequence[Mapping[str, Any]], fields: Sequence[str], breakdowns: Sequence[str]
) -> pa.RecordBatch:
    plain = [f for f in fields if f not in ACTION_FIELDS]
    columns: dict[str, list[Any]] = {}
    for name in [*plain, *breakdowns]:
        key = CATALOG.api_name_of(name)
        columns[name] = [_value(row.get(key), name) for row in rows]
    columns["date"] = [dt.date.fromisoformat(str(row["date_start"])) for row in rows]
    for field, dynamic in DYNAMIC.items():
        if field not in fields:
            continue
        key = CATALOG.api_name_of(field)
        for action_type in _action_types(rows, key):
            columns[f"{action_type}.{dynamic.suffix}"] = [
                _action_value(row.get(key), action_type, dynamic) for row in rows
            ]
    schema = CATALOG.arrow_schema(list(columns))
    return pa.RecordBatch.from_pydict(columns, schema=schema)


def list_total(raw: Sequence[Mapping[str, Any]], name: str, *, summable: bool) -> Decimal | None:
    """The sum of a list field's entries (`outbound_click`, `video_view`: one each today), each
    read as an action's number; None when Facebook sent no entries. A value that can't be summed
    (an average, a ratio) must be one entry: summing two would be silently wrong."""
    if not raw:
        return None
    if not summable and len(raw) > 1:
        raise ConnectorError(ErrorKind.BUG, f"{name}: {len(raw)} entries of a value not summed")
    total = Decimal(0)
    for _, number in entries(raw, name):
        total += Decimal(str(0 if number is None else number))
    return total


def entries(raw: Sequence[Mapping[str, Any]], name: str) -> list[tuple[str, Any]]:
    """A list field's entries as (type, number): an action's `{action_type, value}` (its
    PREFERRED_ATTRIBUTION number if present), a result's `{indicator, values: [{value}]}`. The
    type is empty where Facebook sends none (an action breakdown left out)."""
    found = []
    for entry in raw:
        if "indicator" in entry:
            values = entry.get("values") or []
            if len(values) != 1:
                raise ConnectorError(ErrorKind.BUG, f"{name}: {len(values)} values of a result")
            found.append((str(entry["indicator"]), values[0].get("value")))
        else:
            number = entry.get(PREFERRED_ATTRIBUTION, entry.get("value"))
            found.append((str(entry.get("action_type", "")), number))
    return found


def _value(raw: Any, name: str) -> Any:
    field = CATALOG.get(name)
    kind = CATALOG.type_of(name)
    if isinstance(raw, list | dict) and kind not in (FieldType.INTEGER, FieldType.NUMBER):
        return json.dumps(raw, ensure_ascii=False, sort_keys=True)
    if isinstance(raw, list):
        raw = list_total(raw, name, summable=field is None or field.additive)
    if raw is None and field is not None and not field.additive:
        return None
    if kind is FieldType.INTEGER:
        return 0 if raw is None else _integer(raw, name)
    if kind is FieldType.NUMBER:
        return 0.0 if raw is None else float(raw)
    return None if raw is None else str(raw)


def _action_types(rows: Sequence[Mapping[str, Any]], field: str) -> list[str]:
    types: dict[str, None] = {}
    for row in rows:
        for action_type, _ in entries(row.get(field) or [], field):
            if not action_type:
                raise ConnectorError(ErrorKind.BUG, f"{field}: an entry without its type")
            types.setdefault(action_type, None)
    return list(types)


def _action_value(raw: Any, action_type: str, dynamic: DynamicField) -> int | float | None:
    column = f"{action_type}.{dynamic.suffix}"
    found = dict(entries(raw or [], column))
    number = found.get(action_type)
    integer = dynamic.type is FieldType.INTEGER
    if number is None:
        return (0 if integer else 0.0) if dynamic.additive else None
    if integer:
        return _integer(number, column)
    return float(number)


def _integer(raw: Any, name: str) -> int:
    try:
        value = Decimal(str(raw))
    except InvalidOperation:
        value = Decimal("NaN")
    if not value.is_finite() or value != value.to_integral_value():
        # Legacy fails the run here too (`astype(int)` on a non-integer).
        raise ConnectorError(ErrorKind.BUG, f"{name}: expected a whole number, got {raw!r}")
    return int(value)
