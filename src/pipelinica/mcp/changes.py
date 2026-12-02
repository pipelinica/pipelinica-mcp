"""The write tools (docs/mcp.md, section 11): a platform's changes (its connector's `actions`,
connectors/kit/actions.py) described, previewed and applied for one ad account, over the same
`Workspace` as the read tools; and its reads beyond reports (`reads`, connectors/kit/reads.py),
described with them and run with Reporting.

Always listed (owner, 2026-11-26): without Editing on the account they refuse, naming where the
person turns it on, so the change works in the same chat once they have. A change needs Editing
on its ad account in the grant and a team role that edits, both read at every call; a preview
changes nothing, an apply is recorded for the AI access page.

A preview answers a change id: a hash of the change's words, the requests it sends and the state
it depends on. An apply plans the change again and is refused unless the id it passes is the
same, so it sends only what the person saw, on the state they saw (a budget no longer shared, a
campaign paused meanwhile: preview again). The id authorizes nothing; Editing does."""

import hashlib
import json
import logging
from collections.abc import Mapping
from typing import Any

from pydantic import BaseModel, ValidationError

from pipelinica.connectors.base import ConnectorError
from pipelinica.connectors.kit.actions import HIGH, Action, Change, OutcomeUnknown, Planned
from pipelinica.connectors.kit.reads import Read
from pipelinica.connectors.registry import ConnectorSpec
from pipelinica.mcp.access import OFF, WRITE, account_setting
from pipelinica.mcp.tools import (
    MAX_ROW_CHARS,
    ToolError,
    Workspace,
    _connection,
    _part,
    _refusal,
    _settings,
    served,
)

logger = logging.getLogger("pipelinica.mcp")
# The tools a change's texts name: the generic pair, or the action's own (named.py).
_GENERIC = ("preview_change", "apply_change")

# A change's time on the platform: a read of the current state, then the mutate.
CHANGE_SECONDS = 60.0
# A read's time on the platform (a list pages through every item).
READ_SECONDS = 60.0
# One read's answer as compact JSON, as a report's rows (tools.MAX_ROW_CHARS): a longer one is
# cut at an item and says how many more there are.
MAX_READ_CHARS = MAX_ROW_CHARS


class ActionOut(BaseModel):
    name: str
    title: str
    description: str
    # The parameters' JSON schema.
    params: dict[str, Any]


class Preview(Change):
    # Pass it to apply_change: the change as previewed, on the state previewed.
    change_id: str
    # For a high-risk change: what to do before apply_change. Empty for any other.
    ask: str = ""


class Actions(BaseModel):
    platform: str
    # Where this AI client has Editing on the platform: all its accounts, some, or none.
    editing: str
    # What run_read reads (with Reporting), then the changes preview_change and apply_change make.
    reads: list[ActionOut]
    actions: list[ActionOut]


class ReadOut(BaseModel):
    platform: str
    read: str
    # The platform's own JSON; a list cut to fit is followed by `more_items`.
    data: Any
    more_items: int


def writable(specs: Mapping[str, ConnectorSpec]) -> frozenset[str]:
    """The platforms the MCP serves whose connector has actions: where Editing can be given."""
    return frozenset(p for p, spec in served(specs).items() if spec.load().actions)


def describe_actions(workspace: Workspace, platform: str) -> Actions:
    spec, _ = _part(workspace, platform)
    loaded = spec.load()
    actions, reads = loaded.actions, loaded.reads
    if not actions and not reads:
        raise ToolError(f"{spec.manifest.name} has no changes an AI client can make yet.")
    access = workspace.access(platform)
    if access.every == WRITE:
        editing = "all"
    elif any(level == WRITE for level in access.accounts.values()):
        editing = "some"
    else:
        editing = "none"
    return Actions(
        platform=platform,
        editing=editing,
        reads=[_described(r) for r in reads],
        actions=[_described(a) for a in actions],
    )


def _described(each: Action[Any] | Read[Any]) -> ActionOut:
    return ActionOut(
        name=each.name,
        title=each.title,
        description=" ".join((type(each).__doc__ or "").split()),
        params=each.params.model_json_schema(),
    )


def run_read(
    workspace: Workspace,
    platform: str,
    connection: str,
    read: str,
    settings: Mapping[str, Any] | None,
    params: Mapping[str, Any] | None,
) -> ReadOut:
    """One read on an account the grant reaches (Reporting is enough)."""
    spec, part = _part(workspace, platform)
    _connection(workspace, platform, connection)
    name = spec.manifest.name
    reads = spec.load().reads
    chosen = next((r for r in reads if r.name == read), None)
    if chosen is None:
        names = ", ".join(r.name for r in reads) or "none"
        raise ToolError(f"{name} has no read {read!r}. Reads: {names}. Call describe_actions.")
    data = {k: str(v) for k, v in _settings(part, settings).items() if v is not None}
    key = account_setting(part)
    account = data.get(key or "", "")
    if key is None or not account:
        raise ToolError(f"Pass the account's `settings` from list_options for {key}.")
    if workspace.access(platform).level(account) == OFF:
        raise ToolError(
            f"{key} {account!r} is not allowed for this AI client. Call list_options for {key} "
            "to see the accounts it may read; the person can change that in Pipelinica under "
            "AI access."
        )
    parsed = _params(chosen, params)
    workspace.spend()
    ctx = workspace.ctx(platform, connection, READ_SECONDS)
    try:
        answer = chosen.run(data, parsed, ctx)
    except ConnectorError as exc:
        raise _refusal(platform, f"read {chosen.name}", exc) from exc
    fitted, more = _fit(answer)
    return ReadOut(platform=platform, read=chosen.name, data=fitted, more_items=more)


def _fit(answer: Any) -> tuple[Any, int]:
    """The answer within MAX_READ_CHARS: a list (or a dict's one long list) cut at an item, with
    the count of items left out; anything else too long is refused, naming a narrower read."""
    size = len(_compact(answer))
    if size <= MAX_READ_CHARS:
        return answer, 0
    found = _longest_list(answer)
    if found is None:
        raise ToolError(
            "The answer is too long for one call: read one item at a time (a get read) instead."
        )
    key, items = found
    kept: list[Any] = []
    rest = size - len(_compact(items))
    for item in items:
        rest += len(_compact(item)) + 1
        if rest > MAX_READ_CHARS:
            break
        kept.append(item)
    fitted = kept if key is None else {**answer, key: kept}
    return fitted, len(items) - len(kept)


def _longest_list(answer: Any) -> tuple[str | None, list[Any]] | None:
    if isinstance(answer, list):
        return None, answer
    if isinstance(answer, dict):
        lists = [(k, v) for k, v in answer.items() if isinstance(v, list)]
        if lists:
            key, items = max(lists, key=lambda kv: len(_compact(kv[1])))
            return str(key), items
    return None


def _compact(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), default=str)


def preview_change(
    workspace: Workspace,
    platform: str,
    connection: str,
    action: str,
    settings: Mapping[str, Any] | None,
    params: Mapping[str, Any] | None,
    named: str | None = None,
) -> Preview:
    preview = _change(
        workspace, platform, connection, action, settings, params, change_id=None, named=named
    )
    assert isinstance(preview, Preview)
    return preview


def apply_change(
    workspace: Workspace,
    platform: str,
    connection: str,
    action: str,
    settings: Mapping[str, Any] | None,
    params: Mapping[str, Any] | None,
    change_id: str,
    confirmed: bool = False,
    named: str | None = None,
) -> Change:
    return _change(
        workspace,
        platform,
        connection,
        action,
        settings,
        params,
        change_id=change_id,
        confirmed=confirmed,
        named=named,
    )


def _change(
    workspace: Workspace,
    platform: str,
    connection: str,
    action: str,
    settings: Mapping[str, Any] | None,
    params: Mapping[str, Any] | None,
    *,
    change_id: str | None,
    confirmed: bool = False,
    named: str | None = None,
) -> Change:
    """A preview without `change_id`; else the apply of the change previewed with it. `named`:
    the change tool that called (named.py), which the texts name, with its preview tool,
    instead of preview_change and apply_change."""
    preview_tool, apply_tool = (f"preview_{named}", named) if named else _GENERIC
    spec, source = _part(workspace, platform)
    _connection(workspace, platform, connection)
    name = spec.manifest.name
    chosen = _action(name, spec.load().actions, action, named)
    data = {k: str(v) for k, v in _settings(source, settings).items() if v is not None}
    key = account_setting(source)
    account = data.get(key or "", "")
    if key is None or not account:
        raise ToolError(f"Pass the ad account's `settings` from list_options for {key}.")
    if workspace.access(platform).level(account) != WRITE:
        raise ToolError(
            f"This AI client has no Editing on {name} {key} {account!r}. The person turns it on "
            f"in Pipelinica under AI access, Edit access ({workspace.ai_access_url()}); then ask "
            "again in this chat."
        )
    if not workspace.may_change():
        raise ToolError(
            "The person who connected this AI client can only view this Pipelinica account, so "
            "it may not change platforms. An owner or editor of the account can."
        )
    allow = workspace.allow_changes_url(platform, connection)
    if allow is not None:
        raise ToolError(
            f"This {name} connection was given for reading only. The person allows changes on "
            f"it in Pipelinica ({allow}: Allow editing), where {name} asks them to agree; then "
            "ask again in this chat."
        )
    parsed = _params(chosen, params, named)
    workspace.spend()
    ctx = workspace.ctx(platform, connection, CHANGE_SECONDS)
    try:
        planned = chosen.plan(data, parsed, ctx)
        found = _id_of(platform, connection, chosen.name, data, planned)
        if change_id is None:
            chosen.check(data, planned, ctx)
            ask = _ask(planned.change, apply_tool)
            return Preview(**planned.change.model_dump(), change_id=found, ask=ask)
        if change_id != found:
            raise ToolError(
                "This is not the change that was previewed, or the state changed after the preview "
                f"(for example a status or budget changed). Call {preview_tool} again and show "
                "the user the new preview."
            )
        if planned.change.risk == HIGH and not confirmed:
            raise ToolError(
                "This change is high risk (" + " ".join(planned.change.risks) + ") and was not "
                "applied. " + _ask(planned.change, apply_tool)
            )
        if not workspace.claim_apply(found):
            raise ToolError(
                "This change was already sent once, and the platform's answer may have been lost. "
                "Check the platform before sending it again. To make the change again, ask for "
                "a new preview after you have checked."
            )
        try:
            change = chosen.apply(data, planned, ctx)
        except OutcomeUnknown:
            raise
        except ConnectorError as exc:
            if len(planned.requests) > 1:
                # An earlier request of the change may have gone through before this refusal.
                raise OutcomeUnknown(
                    str(exc),
                    user_message=(exc.user_message or str(exc))
                    + " The change is more than one request, so part of it may be made: read "
                    "the current state before asking again.",
                ) from exc
            workspace.release_apply(found)
            raise
    except OutcomeUnknown as exc:
        maybe = planned.change.model_copy(
            update={"summary": "Not confirmed by the platform: " + planned.change.summary}
        )
        _record(workspace, platform, connection, account, chosen.name, maybe)
        raise _refusal(platform, f"change {chosen.name}", exc) from exc
    except ConnectorError as exc:
        raise _refusal(platform, f"change {chosen.name}", exc) from exc
    _record(workspace, platform, connection, account, chosen.name, change)
    return change


def _ask(change: Change, apply_tool: str) -> str:
    """What the AI client does before applying a high-risk change; nothing for any other."""
    if change.risk != HIGH:
        return ""
    return (
        "High risk: " + " ".join(change.risks) + " Tell the user in plain words what this "
        "change does and why it is risky, ask whether to go ahead, and only after they say yes "
        f"call {apply_tool} with the same change_id and confirmed=true. Never set confirmed "
        "on your own."
    )


def _record(
    workspace: Workspace, platform: str, connection: str, account: str, action: str, change: Change
) -> None:
    """Records a change made; a failure to record is logged, never hides the change made."""
    try:
        workspace.record(platform, connection, account, action, change)
    except Exception:
        logger.exception("%s change %s made but not recorded", platform, action)


def _id_of(
    platform: str, connection: str, action: str, settings: Mapping[str, str], planned: Planned
) -> str:
    basis = {
        "platform": platform,
        "connection": connection,
        "action": action,
        "settings": dict(settings),
        "change": planned.change.model_dump(),
        "requests": planned.requests,
        "state": planned.state,
    }
    text = json.dumps(basis, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def _action(
    name: str, actions: tuple[Action[Any], ...], wanted: str, named: str | None = None
) -> Action[Any]:
    for each in actions:
        if each.name == wanted:
            return each
    if named:
        raise ToolError(f"{name} has no {wanted} in Pipelinica.")
    names = ", ".join(a.name for a in actions) or "none"
    raise ToolError(f"{name} has no change {wanted!r}. Changes: {names}. Call describe_actions.")


def _params(
    action: Action[Any] | Read[Any], params: Mapping[str, Any] | None, named: str | None = None
) -> Any:
    try:
        return action.parse(params or {})
    except ValidationError as exc:
        # Locations and reasons only, as the read tools answer a bad setting.
        wrong = "; ".join(
            f"{'.'.join(str(p) for p in e['loc']) or 'params'}: "
            f"{e['msg'].removeprefix('Value error, ')}"
            for e in exc.errors()
        )
        then = f"Check {named}'s parameters." if named else "Call describe_actions."
        raise ToolError(f"Parameters: {wrong}. {then}") from None
