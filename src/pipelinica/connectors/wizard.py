"""What the new app's wizard shows for a connector, built from the connector alone (its
manifest, catalog, config model and `options()`), with no platform-specific code."""

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from pipelinica.connectors.base import (
    AuthSpec,
    Ctx,
    Destination,
    Option,
    Preset,
    Role,
    Setting,
    SettingKind,
    Source,
)
from pipelinica.connectors.registry import ConnectorSpec


@dataclass(frozen=True)
class Step:
    setting: Setting
    # The rows to pick from: `options()` for a choice, the catalog's presets for a preset. The
    # chosen option's `stored` settings must be saved with its id (Google Ads' `mcc_id`).
    options: tuple[Option, ...] = ()
    presets: tuple[Preset, ...] = ()


@dataclass(frozen=True)
class Form:
    connector: str
    name: str
    role: Role
    auth: AuthSpec
    steps: tuple[Step, ...]
    # Incremental sources ask for the first day to load.
    asks_start_date: bool


def form(
    spec: ConnectorSpec,
    role: Role,
    part: Source[Any] | Destination[Any],
    ctx: Ctx | None = None,
    chosen: Mapping[str, Any] | None = None,
) -> Form:
    """The wizard for one role of a connector. With `ctx` (the customer's connection), each
    choice whose `depends_on` settings are all in `chosen` lists its options; the others wait."""
    chosen = chosen or {}
    steps = []
    for item in part.config_model.settings():
        options: tuple[Option, ...] = ()
        presets: tuple[Preset, ...] = ()
        ready = all(key in chosen for key in item.depends_on)
        if item.kind is SettingKind.CHOICE and ctx is not None and ready:
            options = tuple(part.options(item.key, chosen, ctx))
        if item.kind is SettingKind.FIELDS and spec.catalog is not None:
            presets = spec.catalog.presets
        steps.append(Step(item, options, presets))
    return Form(
        connector=spec.manifest.id,
        name=spec.manifest.name,
        role=role,
        auth=spec.manifest.auth,
        steps=tuple(steps),
        asks_start_date=role is Role.SOURCE and spec.manifest.incremental is not None,
    )
