"""What an AI client may read on a platform through the MCP beyond reports (docs/mcp.md, section
11): a connector's `reads`, beside its `actions`, for platforms whose data is settings rather than
rows (Google Tag Manager's tags, triggers and versions). The MCP's generic tools list them
(describe_actions) and run them (run_read) with no platform code.

A read takes the account's settings (as list_options gives them) and its own parameters (a
pydantic model whose JSON schema the AI client reads) and answers the platform's own JSON. It
never changes anything: it runs with Reporting. A refusal is a ConnectorError whose
`user_message` says what to change."""

from abc import ABC, abstractmethod
from collections.abc import Mapping
from typing import Any, ClassVar

from pipelinica.connectors.base import Ctx
from pipelinica.connectors.kit.actions import Params


class Read[P: Params](ABC):
    """One kind of read. `name` is what the AI client passes; the docstring is what it reads,
    with the parameters' own descriptions."""

    name: ClassVar[str]
    title: ClassVar[str]
    params: ClassVar[type[Params]]

    @abstractmethod
    def run(self, settings: Mapping[str, str], params: P, ctx: Ctx) -> Any:
        """The platform's answer, JSON-able (dicts, lists, text, numbers)."""

    def parse(self, raw: Mapping[str, Any]) -> P:
        parsed: P = self.params.model_validate(dict(raw))  # type: ignore[assignment]
        return parsed
