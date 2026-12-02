"""One preview tool and one change tool per kind of change, on every platform that has it: the
tools a reviewed client gets in place of describe_actions, preview_change and apply_change
(docs/mcp-listing-chatgpt.md: OpenAI's guideline 6.2b wants each operation a tool of its own).

Each pair runs the platform's own action of the same name through the same code as
preview_change and apply_change (changes.py): the same Editing checks, previews, change ids,
risks and records. A pair's `params` hold every platform's fields of that action; the fields a
call leaves empty are dropped, so each platform still validates its own (test_mcp_named.py
keeps them complete). A pair of one platform (`Pair.platform`) runs that platform's action of
another name, with only the fields and kinds it offers (owner, 2026-12-01: Google Analytics'
key events and custom definitions)."""

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Annotated, Any, Literal

from mcp.server import MCPServer
from mcp_types import CallToolResult, ToolAnnotations
from pydantic import BaseModel, ConfigDict, Field

from pipelinica.connectors.kit.actions import Change
from pipelinica.mcp import changes

READ_ONLY = ToolAnnotations(
    read_only_hint=True, destructive_hint=False, idempotent_hint=True, open_world_hint=True
)
APPLY = ToolAnnotations(
    read_only_hint=False, destructive_hint=True, idempotent_hint=False, open_world_hint=True
)
_ID = r"^[1-9][0-9]{0,19}$"


class _Fields(BaseModel):
    model_config = ConfigDict(extra="forbid")


class StatusFields(_Fields):
    level: str = Field(
        description="What to switch: campaign, ad_group or ad (Google Ads, Microsoft "
        "Advertising, ChatGPT Ads); campaign, ad_set or ad (Facebook Ads); campaign, "
        "campaign_group or creative (LinkedIn Ads)."
    )
    id: str = Field(description="The id of the campaign, ad group, ad set, ad or creative.")
    status: str = Field(
        description="ENABLED or PAUSED on Google Ads; ACTIVE or PAUSED on the other platforms."
    )
    campaign_id: str | None = Field(
        default=None, pattern=_ID, description="Microsoft Advertising: the ad group's campaign."
    )
    ad_group_id: str | None = Field(
        default=None,
        pattern=_ID,
        description="Google Ads and Microsoft Advertising: the ad's ad group (level ad).",
    )


class BudgetFields(_Fields):
    daily_budget: float | str | None = Field(
        default=None, description="The new daily budget in the account's currency."
    )
    campaign_id: str | None = Field(
        default=None,
        description="The campaign (Google Ads, Microsoft Advertising, LinkedIn Ads, ChatGPT Ads).",
    )
    level: Literal["campaign", "ad_set"] | None = Field(
        default=None, description="Facebook Ads: whose budget, the campaign's or the ad set's."
    )
    id: str | None = Field(default=None, description="Facebook Ads: the campaign or ad set id.")
    lifetime_budget: float | str | None = Field(
        default=None, description="ChatGPT Ads: a lifetime budget instead of a daily one."
    )


class Keyword(_Fields):
    text: str = Field(description="The words alone, without brackets, quotes or a minus.")
    match_type: Literal["EXACT", "PHRASE", "BROAD"] = "EXACT"


class NegativeKeywordFields(_Fields):
    keywords: list[Keyword] = Field(min_length=1)
    campaign_id: str | None = Field(
        default=None, pattern=_ID, description="Add them to this campaign."
    )
    ad_group_id: str | None = Field(default=None, pattern=_ID, description="Or to this ad group.")


class ConversionEventFields(_Fields):
    pixel_id: str = Field(description="The Facebook pixel (dataset) that receives the events.")
    events: list[dict[str, Any]] = Field(
        min_length=1, description="The events, in the Conversions API's own format."
    )
    test_event_code: str | None = Field(
        default=None,
        pattern=r"^[A-Za-z0-9]{1,32}$",
        description="Send to Events Manager's Test events only.",
    )


class AnalyticsSettingFields(_Fields):
    kind: Literal["key_events", "custom_dimensions", "custom_metrics"] = Field(
        description="What to create: a key event, a custom dimension or a custom metric."
    )
    body: dict[str, Any] = Field(
        description="The setting as the Google Analytics Admin API takes it: a key event's "
        "eventName and countingMethod; a custom dimension's parameterName, displayName and "
        "scope; a custom metric's parameterName, displayName, measurementUnit and scope. "
        "Google sets `name`."
    )


@dataclass(frozen=True)
class Pair:
    """One change's two tools: `preview_<tool>` and `<tool>`. They run `action` (default: the
    tool's name) on every platform that has it, or only on `platform`, whose tools then take no
    platform."""

    fields: type[_Fields]
    preview_title: str
    apply_title: str
    what: str
    action: str = ""
    platform: str | None = None


# The change tool's name -> its pair.
PAIRS: dict[str, Pair] = {
    "set_status": Pair(
        StatusFields,
        "Preview a status change",
        "Pause or enable",
        "Pauses or enables a campaign, ad group, ad set, ad or creative",
    ),
    "set_daily_budget": Pair(
        BudgetFields,
        "Preview a budget change",
        "Change a budget",
        "Sets a campaign's (or a Facebook ad set's) daily budget",
    ),
    "add_negative_keywords": Pair(
        NegativeKeywordFields,
        "Preview negative keywords",
        "Add negative keywords",
        "Adds negative keywords to a campaign or an ad group (Google Ads, Microsoft Advertising)",
    ),
    "send_conversion_events": Pair(
        ConversionEventFields,
        "Preview conversion events",
        "Send conversion events",
        "Sends conversion events to a Facebook pixel through the Conversions API (Facebook Ads)",
    ),
    "create_analytics_setting": Pair(
        AnalyticsSettingFields,
        "Preview a new Analytics setting",
        "Create an Analytics setting",
        "Creates a key event, custom dimension or custom metric in a Google Analytics property",
        action="create",
        platform="google_analytics",
    ),
}
NAMES = frozenset(name for tool in PAIRS for name in (f"preview_{tool}", tool))

_PLATFORM = Field(description="A platform id from list_platforms.")
_CONNECTION = Field(description="A connection id from list_platforms.")
_SETTINGS = Field(description="The ad account's `settings` from list_options.")

type Call = Callable[..., Awaitable[CallToolResult]]


def _dumped(params: object) -> dict[str, Any]:
    """The fields a call gave: the others belong to other platforms (or stay their default)."""
    assert isinstance(params, _Fields)
    return params.model_dump(exclude_none=True, mode="json")


def register(server: MCPServer[Any], call: Call) -> None:
    for tool, pair in PAIRS.items():
        if pair.platform is None:
            _pair(server, call, tool, pair)
        else:
            _fixed(server, call, tool, pair, pair.platform)


def _preview(tool: str, pair: Pair) -> dict[str, Any]:
    what = pair.what[0].lower() + pair.what[1:]
    return {
        "name": f"preview_{tool}",
        "title": pair.preview_title,
        "annotations": READ_ONLY,
        "description": "What this change would do, before and after, checked by the platform "
        f"and not made: {what}. Show it to the user, with its `notes`, and call {tool} only "
        "once they agree, passing its change_id.",
    }


def _apply(tool: str, pair: Pair) -> dict[str, Any]:
    return {
        "name": tool,
        "title": pair.apply_title,
        "annotations": APPLY,
        "description": f"{pair.what}, through the platform's own API, as preview_{tool} showed "
        "it, only once the user agreed to that preview. A high-risk change (spends money, goes "
        "live) is refused unless `confirmed` is true: ask the user first. Refused when the "
        "state moved since: preview again. The change is recorded in Pipelinica under AI "
        "access.",
    }


_CONFIRMED = Field(
    description="True only after the user said yes to a high-risk change (the preview's `risk` "
    "is `high`). Never set it without asking them."
)


def _pair(server: MCPServer[Any], call: Call, tool: str, pair: Pair) -> None:
    action = pair.action or tool

    @server.tool(**_preview(tool, pair))
    async def preview(
        platform: Annotated[str, _PLATFORM],
        connection: Annotated[str, _CONNECTION],
        settings: Annotated[dict[str, str], _SETTINGS],
        params: pair.fields,  # type: ignore[name-defined]
    ) -> Annotated[CallToolResult, changes.Preview]:
        return await call(
            changes.preview_change,
            platform=platform,
            connection=connection,
            action=action,
            settings=settings,
            params=_dumped(params),
            named=tool,
        )

    @server.tool(**_apply(tool, pair))
    async def apply(
        platform: Annotated[str, _PLATFORM],
        connection: Annotated[str, _CONNECTION],
        settings: Annotated[dict[str, str], _SETTINGS],
        params: pair.fields,  # type: ignore[name-defined]
        change_id: Annotated[str, Field(description=f"preview_{tool}'s change_id.")],
        confirmed: Annotated[bool, _CONFIRMED] = False,
    ) -> Annotated[CallToolResult, Change]:
        return await call(
            changes.apply_change,
            platform=platform,
            connection=connection,
            action=action,
            settings=settings,
            params=_dumped(params),
            change_id=change_id,
            confirmed=confirmed,
            named=tool,
        )


def _fixed(server: MCPServer[Any], call: Call, tool: str, pair: Pair, platform: str) -> None:
    """The same pair on one platform: no `platform` to pass."""
    action = pair.action or tool

    @server.tool(**_preview(tool, pair))
    async def preview(
        connection: Annotated[str, _CONNECTION],
        settings: Annotated[dict[str, str], _SETTINGS],
        params: pair.fields,  # type: ignore[name-defined]
    ) -> Annotated[CallToolResult, changes.Preview]:
        return await call(
            changes.preview_change,
            platform=platform,
            connection=connection,
            action=action,
            settings=settings,
            params=_dumped(params),
            named=tool,
        )

    @server.tool(**_apply(tool, pair))
    async def apply(
        connection: Annotated[str, _CONNECTION],
        settings: Annotated[dict[str, str], _SETTINGS],
        params: pair.fields,  # type: ignore[name-defined]
        change_id: Annotated[str, Field(description=f"preview_{tool}'s change_id.")],
        confirmed: Annotated[bool, _CONFIRMED] = False,
    ) -> Annotated[CallToolResult, Change]:
        return await call(
            changes.apply_change,
            platform=platform,
            connection=connection,
            action=action,
            settings=settings,
            params=_dumped(params),
            change_id=change_id,
            confirmed=confirmed,
            named=tool,
        )
