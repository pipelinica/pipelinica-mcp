"""Changes an AI client may make on a platform through the MCP (docs/mcp.md, section 11): a
connector's `actions`, beside its `source` in connector.py, so one platform still lives in one
place and the MCP's generic tools (describe_actions, preview_change, apply_change) need no
platform code.

An action takes the ad account's settings (as list_options gives them: the account and what it
decides, such as Google Ads' manager account) and its own parameters (a pydantic model, whose
JSON schema the AI client reads). `plan()` reads the current state and builds the change and the
requests that make it; `check()` asks the platform to validate those requests without making
them; `apply()` sends them. One plan serves the preview and the apply, so what was checked is
what is sent. A refusal is a ConnectorError whose `user_message` says what to change."""

from abc import ABC, abstractmethod
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, ClassVar, Final, Literal

from pydantic import BaseModel, ConfigDict

from pipelinica.connectors.base import ConnectorError, Ctx, ErrorKind


class Line(BaseModel):
    """One thing the change sets: what (a campaign's status, a negative keyword), the value
    before and after ("" for none)."""

    what: str
    before: str
    after: str


# A change that spends money, goes live, or can't be undone (owner, 2026-11-27): the MCP refuses
# its apply unless the AI client says the user confirmed it (`confirmed`), after it asked them.
HIGH: Final = "high"
NORMAL: Final = "normal"


class Change(BaseModel):
    """What a change does (preview) or did (apply), in words the person reads."""

    summary: str
    lines: list[Line]
    # What the person should know first: a budget shared with other campaigns, a paused parent.
    notes: list[str] = []
    # `high`: spends money, goes live or can't be undone; `risks` say why, in words the person
    # reads. The preview tells the AI client to ask the user, and apply_change needs `confirmed`.
    risk: Literal["normal", "high"] = NORMAL
    risks: list[str] = []


@dataclass(frozen=True)
class Planned:
    """A change ready to check or send. `requests` (JSON-able, the platform's own) are what
    `check()` and `apply()` send; `state` is what the change depends on that its words don't
    show (the campaigns sharing a budget). The MCP's change id covers both, so an apply whose
    state moved since its preview is refused."""

    change: Change
    requests: Any
    state: Any = None


def high_risk(change: Change, *reasons: str) -> Change:
    """The change marked risky, with why."""
    return change.model_copy(update={"risk": HIGH, "risks": [*change.risks, *reasons]})


def risky(planned: Planned, *reasons: str) -> Planned:
    """The planned change marked risky, with why."""
    return Planned(high_risk(planned.change, *reasons), planned.requests, planned.state)


class OutcomeUnknown(ConnectorError):
    """An apply the platform didn't answer: the change may or may not be made. The MCP records
    it as such and tells the AI client to check the state before asking again."""

    def __init__(self, message: str, user_message: str) -> None:
        super().__init__(ErrorKind.USER_ACTION, message, user_message=user_message)


class Params(BaseModel):
    """An action's parameters: unknown keys are refused, so a misspelt one is no silent no-op."""

    model_config = ConfigDict(extra="forbid")


class Action[P: Params](ABC):
    """One kind of change. `name` is what the AI client passes; the docstring is what it reads,
    with the parameters' own descriptions. The account setting is used exactly as given, never
    reformatted (a dash dropped): the MCP checks the grant's level on that very value."""

    name: ClassVar[str]
    title: ClassVar[str]
    params: ClassVar[type[Params]]

    @abstractmethod
    def plan(self, settings: Mapping[str, str], params: P, ctx: Ctx) -> Planned:
        """The change from the current state; refuses one that would change nothing."""

    @abstractmethod
    def check(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> None:
        """The platform validates the planned requests without making them."""

    @abstractmethod
    def apply(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> Change:
        """Sends the planned requests once (never retried: a lost answer may hide a change
        made); answers what was done."""

    def parse(self, raw: Mapping[str, Any]) -> P:
        parsed: P = self.params.model_validate(dict(raw))  # type: ignore[assignment]
        return parsed
