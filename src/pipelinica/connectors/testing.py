"""Test doubles shared by connector tests. Not used at run time."""

import logging
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any


@dataclass
class FakeCtx:
    """A ``Ctx`` with fixed credentials and an adjustable deadline; records saved credentials."""

    credentials: Mapping[str, Any] = field(default_factory=dict)
    app_config: Mapping[str, Any] = field(default_factory=dict)
    seconds_left: float = 3600.0
    logger: logging.Logger = field(default_factory=lambda: logging.getLogger("pipelinica.test"))
    saved_credentials: list[dict[str, Any]] = field(default_factory=list)
    saved_config: list[dict[str, Any]] = field(default_factory=list)

    def save_credentials(self, credentials: Mapping[str, Any]) -> None:
        self.saved_credentials.append(dict(credentials))
        self.credentials = dict(credentials)

    def save_config(self, updates: Mapping[str, Any]) -> None:
        self.saved_config.append(dict(updates))

    def remaining_seconds(self) -> float:
        return self.seconds_left


class FakeSleep:
    """Records waits instead of sleeping, and moves a fake clock forward."""

    def __init__(self) -> None:
        self.waits: list[float] = []
        self.now = 0.0

    def __call__(self, seconds: float) -> None:
        self.waits.append(seconds)
        self.now += seconds

    def clock(self) -> float:
        return self.now
