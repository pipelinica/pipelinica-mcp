"""The weekly API check's reader: OpenAI's public OpenAPI spec of the Ads API, whose schema of an
Insights row (`InsightItemBody`) lists every name a report returns, with its type. A name whose
description starts with "Deprecated" is flagged with those words."""

import json
from collections.abc import Mapping
from typing import Any

from pipelinica.connectors.kit import signals

SPEC = "https://developers.openai.com/ads/openapi.json"
ROW = "InsightItemBody"
# The platform's words for a flagged name, cut to this length for the report.
WORDS = 160


def names(spec: Mapping[str, Any]) -> tuple[signals.ApiName, ...]:
    """Every property of an Insights row. Raises when the schema is missing: a changed spec is
    a lost signal, not a removal."""
    properties = spec["components"]["schemas"][ROW]["properties"]
    found = tuple(_name(name, schema) for name, schema in properties.items())
    if not found:
        raise ValueError(f"{ROW} lists no properties in {SPEC}")
    return found


def _name(name: str, schema: Mapping[str, Any]) -> signals.ApiName:
    options = [schema, *schema.get("anyOf", ())]
    kinds = [str(o["type"]) for o in options if o.get("type") and o.get("type") != "null"]
    said = next((str(o["description"]) for o in options if o.get("description")), "")
    deprecated = " ".join(said.split())[:WORDS] if said.startswith("Deprecated") else ""
    return signals.ApiName(name, type="/".join(kinds) or None, deprecated=deprecated)


def watch(ctx: signals.WatchCtx) -> signals.ApiWatch:
    """What the spec lists now. OpenAI publishes no end date for v1."""
    return signals.ApiWatch(source=SPEC, names=names(json.loads(signals.fetch(ctx.http, SPEC))))
