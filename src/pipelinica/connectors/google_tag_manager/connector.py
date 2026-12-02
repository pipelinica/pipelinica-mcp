"""Google Tag Manager for AI clients (docs/mcp.md, decision 13): every part of a container read and
changed through the Tag Manager API v2, with the customer's own Google connection. A tools
connector: the MCP only, never a pipeline's side.

The account (the grant's level) is a Tag Manager account; the container is chosen with it. Reads
answer Tag Manager's own JSON. Changes take Tag Manager's own JSON too (a tag's `parameter` list,
a trigger's `filter`), so whatever the API can set, an AI client can: Google refuses a wrong body
and says why. Tag Manager has no validate-only call, so a preview reads the current state and
checks what can be checked here; nothing reaches a website until a version is published, which
is a change of its own. An update or revert passes the fingerprint the preview read, so Google
refuses it if the part changed since.

Never offered: users and permissions, account settings, deleting a container or a workspace
(scopes not asked: `tagmanager.manage.users`, `manage.accounts`, `delete.containers`); and the
methods Google marks deprecated (combining containers, moving a tag id, linking or getting a
destination; discovery revision 20261119)."""

import json
from collections.abc import Mapping
from typing import Annotated, Any, Literal

from pydantic import Field

from pipelinica.connectors.base import (
    ConnectorConfig,
    ConnectorError,
    Ctx,
    ErrorKind,
    Option,
    SettingKind,
    Tools,
    setting,
)
from pipelinica.connectors.google_tag_manager import _api
from pipelinica.connectors.google_tag_manager._api import (
    EDITED,
    GOT,
    KINDS,
    LISTED,
    REVERTED,
    Api,
    Kind,
)
from pipelinica.connectors.kit import signals
from pipelinica.connectors.kit.actions import (
    Action,
    Change,
    Line,
    OutcomeUnknown,
    Params,
    Planned,
    risky,
)
from pipelinica.connectors.kit.reads import Read

# A value in a preview line, as compact JSON: a longer one is cut (the request sends it whole).
LINE_CHARS = 400
# Keys a body may not set: Tag Manager sets them, or the path does.
_OWN = frozenset(
    {"path", "fingerprint", "accountId", "containerId", "workspaceId", "tagManagerUrl"}
)
_ID = r"^\d{1,20}$"
_UNKNOWN = (
    "Tag Manager did not answer, so the change may or may not be made. Read the current state "
    "(run_read) before asking again."
)
# The API's methods this connector calls (the weekly API check lists their changes).
USED_METHODS = (
    "tagmanager.accounts.list",
    "tagmanager.accounts.get",
    "tagmanager.accounts.containers.list",
    "tagmanager.accounts.containers.get",
    "tagmanager.accounts.containers.create",
    "tagmanager.accounts.containers.update",
    "tagmanager.accounts.containers.snippet",
    "tagmanager.accounts.containers.lookup",
    "tagmanager.accounts.containers.destinations.list",
    "tagmanager.accounts.containers.environments.list",
    "tagmanager.accounts.containers.environments.get",
    "tagmanager.accounts.containers.environments.create",
    "tagmanager.accounts.containers.environments.update",
    "tagmanager.accounts.containers.environments.delete",
    "tagmanager.accounts.containers.environments.reauthorize",
    "tagmanager.accounts.containers.version_headers.list",
    "tagmanager.accounts.containers.version_headers.latest",
    "tagmanager.accounts.containers.versions.get",
    "tagmanager.accounts.containers.versions.live",
    "tagmanager.accounts.containers.versions.update",
    "tagmanager.accounts.containers.versions.delete",
    "tagmanager.accounts.containers.versions.undelete",
    "tagmanager.accounts.containers.versions.set_latest",
    "tagmanager.accounts.containers.versions.publish",
    "tagmanager.accounts.containers.workspaces.list",
    "tagmanager.accounts.containers.workspaces.get",
    "tagmanager.accounts.containers.workspaces.create",
    "tagmanager.accounts.containers.workspaces.update",
    "tagmanager.accounts.containers.workspaces.getStatus",
    "tagmanager.accounts.containers.workspaces.sync",
    "tagmanager.accounts.containers.workspaces.resolve_conflict",
    "tagmanager.accounts.containers.workspaces.quick_preview",
    "tagmanager.accounts.containers.workspaces.create_version",
    "tagmanager.accounts.containers.workspaces.built_in_variables.list",
    "tagmanager.accounts.containers.workspaces.built_in_variables.create",
    "tagmanager.accounts.containers.workspaces.built_in_variables.delete",
    "tagmanager.accounts.containers.workspaces.folders.entities",
    "tagmanager.accounts.containers.workspaces.folders.move_entities_to_folder",
    "tagmanager.accounts.containers.workspaces.templates.import_from_gallery",
    *(
        f"tagmanager.accounts.containers.workspaces.{kind}.{verb}"
        for kind in EDITED
        for verb in ("list", "get", "create", "update", "delete")
    ),
    *(f"tagmanager.accounts.containers.workspaces.{kind}.revert" for kind in REVERTED),
)


class TagManagerConfig(ConnectorConfig):
    """The account and container a read or change works in, as list_options gives them."""

    account_id: str = Field(
        json_schema_extra=setting("Account", SettingKind.CHOICE, label_key="account_name")
    )
    container_id: str | None = Field(
        default=None,
        json_schema_extra=setting(
            "Container",
            SettingKind.CHOICE,
            label_key="container_name",
            depends_on=("account_id",),
            help="Every read and change but listing and creating containers needs one.",
        ),
    )


class TagManagerTools(Tools[TagManagerConfig]):
    """The accounts the connection can open, and each account's containers."""

    config_model = TagManagerConfig

    def __init__(self, api: Api) -> None:
        self._api = api

    def options(self, key: str, chosen: Mapping[str, Any], ctx: Ctx) -> list[Option]:
        if key == "account_id":
            found = self._api.every(ctx, "accounts", "account")
            return sorted(
                (
                    Option(
                        id=str(a.get("accountId")), label=str(a.get("name") or a.get("accountId"))
                    )
                    for a in found
                ),
                key=lambda o: (o.label.casefold(), o.id),
            )
        if key == "container_id":
            account = _api.account_path({"account_id": str(chosen.get("account_id") or "")})
            found = self._api.every(ctx, f"{account}/containers", "container")
            options = []
            for c in found:
                public = str(c.get("publicId") or "")
                name = str(c.get("name") or c.get("containerId"))
                options.append(
                    Option(
                        id=str(c.get("containerId")),
                        label=f"{name} ({public})" if public else name,
                        stored={"account_id": str(c.get("accountId") or "")},
                    )
                )
            return sorted(options, key=lambda o: (o.label.casefold(), o.id))
        return super().options(key, chosen, ctx)

    def api_watch(self, ctx: signals.WatchCtx) -> signals.ApiWatch:
        """The API's description of the methods used. Google publishes no end date for v2."""
        return signals.discovery_watch(ctx, _api.DISCOVERY, (), USED_METHODS, "Tag Manager API v2")


# Reads (Reporting).


class ListParams(Params):
    kind: Literal[LISTED] = Field(  # type: ignore[valid-type]
        description="What to list. Workspace parts (tags, triggers, variables, folders, "
        "templates, zones, clients, transformations, gtag_config, built_in_variables) need "
        "workspace_id; containers need no container_id."
    )
    workspace_id: str | None = Field(default=None, pattern=_ID, description="For workspace parts.")
    include_deleted: bool = Field(default=False, description="version_headers: deleted ones too.")


class GetParams(Params):
    kind: Literal[GOT] = Field(  # type: ignore[valid-type]
        description="What to get (versions: a whole version, every part in it)."
    )
    id: str = Field(pattern=_ID, description="Its id (the list's tagId, triggerId, ...).")
    workspace_id: str | None = Field(default=None, pattern=_ID, description="For workspace parts.")


class WorkspaceParams(Params):
    workspace_id: str = Field(pattern=_ID, description="The workspace's id.")


class NoParams(Params):
    pass


class FolderParams(Params):
    workspace_id: str = Field(pattern=_ID, description="The workspace's id.")
    folder_id: str = Field(pattern=_ID, description="The folder's id.")


class LookupParams(Params):
    destination_id: str | None = Field(
        default=None,
        max_length=64,
        description="A destination linked to a container, such as G-XXXXXXX or AW-123456.",
    )
    tag_id: str | None = Field(
        default=None, max_length=64, description="A tag id, such as GTM-XXXXXX or G-XXXXXXX."
    )


class _GtmRead[P: Params](Read[P]):
    def __init__(self, api: Api) -> None:
        self._api = api


class ListItems(_GtmRead[ListParams]):
    """Lists one kind of part of the container (or the account's containers), every page, as
    Tag Manager's own JSON: a tag with its type, parameters and firing and blocking trigger ids,
    a trigger with its filters, a variable with its parameters, versions by their headers."""

    name = "list"
    title = "List a container's parts"
    params = ListParams

    def run(self, settings: Mapping[str, str], params: ListParams, ctx: Ctx) -> Any:
        kind = KINDS[params.kind]
        parent = _api.parent_path(kind, settings, params.workspace_id)
        extra = {"includeDeleted": "true"} if params.include_deleted else {}
        items = self._api.every(ctx, f"{parent}/{kind.path}", kind.list_key, **extra)
        return {"kind": kind.path, "items": items}


class GetItem(_GtmRead[GetParams]):
    """One part, whole, as Tag Manager's own JSON; a version holds every tag, trigger and
    variable of the container as it was made."""

    name = "get"
    title = "Get one part"
    params = GetParams

    def run(self, settings: Mapping[str, str], params: GetParams, ctx: Ctx) -> Any:
        kind = KINDS[params.kind]
        return self._api.call(
            ctx, "GET", _api.item_path(kind, settings, params.id, params.workspace_id)
        )


class WorkspaceStatus(_GtmRead[WorkspaceParams]):
    """A workspace's changes not yet in a version (each part added, changed or deleted) and its
    merge conflicts with the latest version: what a version made now would hold."""

    name = "workspace_status"
    title = "A workspace's changes and conflicts"
    params = WorkspaceParams

    def run(self, settings: Mapping[str, str], params: WorkspaceParams, ctx: Ctx) -> Any:
        path = _workspace(settings, params.workspace_id)
        return self._api.call(ctx, "GET", f"{path}/status")


class LiveVersion(_GtmRead[NoParams]):
    """The version live on the website now, whole: every tag, trigger, variable, folder and
    template it publishes."""

    name = "live_version"
    title = "The live version"
    params = NoParams

    def run(self, settings: Mapping[str, str], params: NoParams, ctx: Ctx) -> Any:
        return self._api.call(ctx, "GET", f"{_api.container_path(settings)}/versions:live")


class LatestVersion(_GtmRead[NoParams]):
    """The latest version's header (its id, name and counts of parts), live or not."""

    name = "latest_version"
    title = "The latest version"
    params = NoParams

    def run(self, settings: Mapping[str, str], params: NoParams, ctx: Ctx) -> Any:
        return self._api.call(ctx, "GET", f"{_api.container_path(settings)}/version_headers:latest")


class FolderEntities(_GtmRead[FolderParams]):
    """The tags, triggers and variables in one folder."""

    name = "folder_entities"
    title = "A folder's parts"
    params = FolderParams

    def run(self, settings: Mapping[str, str], params: FolderParams, ctx: Ctx) -> Any:
        path = f"{_workspace(settings, params.workspace_id)}/folders/{params.folder_id}:entities"
        found: dict[str, list[Any]] = {"tag": [], "trigger": [], "variable": []}
        token: str | None = None
        for _ in range(1000):
            answer = self._api.call(
                ctx, "POST", path, params={"pageToken": token} if token else None
            )
            for key, items in found.items():
                items += answer.get(key) or []
            token = answer.get("nextPageToken") or None
            if not token:
                break
        return found


class Snippet(_GtmRead[NoParams]):
    """The container's install code for the website's pages (head and body snippets)."""

    name = "snippet"
    title = "The container's install code"
    params = NoParams

    def run(self, settings: Mapping[str, str], params: NoParams, ctx: Ctx) -> Any:
        return self._api.call(ctx, "GET", f"{_api.container_path(settings)}:snippet")


class LookupContainer(_GtmRead[LookupParams]):
    """The container a destination id (G-XXXXXXX) or tag id (GTM-XXXXXX) belongs to, when it is
    in the chosen account: to find where a website's tag is managed."""

    name = "lookup_container"
    title = "Find a container by id"
    params = LookupParams

    def run(self, settings: Mapping[str, str], params: LookupParams, ctx: Ctx) -> Any:
        asked = {"destinationId": params.destination_id} if params.destination_id else {}
        if params.tag_id:
            asked["tagId"] = params.tag_id
        if len(asked) != 1:
            raise _refused("pass destination_id or tag_id, one of them")
        found = self._api.call(ctx, "GET", "accounts/containers:lookup", params=asked)
        if str(found.get("accountId")) != settings.get("account_id"):
            raise _refused(
                "that container is not in the chosen Tag Manager account; choose its account"
            )
        return found


# Changes (Editing).


class _GtmAction[P: Params](Action[P]):
    """Sends its planned calls once each, in order; a later one may take an id an earlier one
    answered (none does yet). Tag Manager has no validate-only call: `check()` re-reads nothing
    more than `plan()` did, and Google refuses a wrong body at the apply, saying why."""

    def __init__(self, api: Api) -> None:
        self._api = api

    def check(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> None:
        return None

    def apply(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> Change:
        answers = []
        for request in planned.requests:
            try:
                answers.append(
                    self._api.call(
                        ctx,
                        request["method"],
                        request["path"],
                        params=request.get("params"),
                        json=request.get("json"),
                        once_only=True,
                    )
                )
            except ConnectorError as exc:
                if exc.kind is ErrorKind.RETRYABLE:
                    raise OutcomeUnknown(str(exc), user_message=_UNKNOWN) from exc
                raise
        return self.done(planned.change, answers)

    def done(self, change: Change, answers: list[Any]) -> Change:
        """What was done, with what the person (or the next call) needs of Tag Manager's
        answer: a new part's id."""
        return change


def _request(method: str, path: str, *, params: Any = None, body: Any = None) -> dict[str, Any]:
    found: dict[str, Any] = {"method": method, "path": path}
    if params:
        found["params"] = params
    if body is not None:
        found["json"] = body
    return found


class CreateParams(Params):
    kind: Literal[(*EDITED, "workspaces", "environments", "containers")] = Field(  # type: ignore[valid-type]
        description="What to create."
    )
    workspace_id: str | None = Field(default=None, pattern=_ID, description="For workspace parts.")
    body: dict[str, Any] = Field(
        description="The part as Tag Manager's API takes it (its resource's JSON): a tag's "
        "name, type, parameter list and firingTriggerId; a trigger's name, type and filters. "
        "Ids, path and fingerprint are set by Tag Manager."
    )


class CreatePart(_GtmAction[CreateParams]):
    """Creates a tag, trigger, variable, folder, custom template, zone, client, transformation
    or Google tag configuration in a workspace, or a workspace, an environment or a container.
    Nothing reaches the website until a version is published. Answers the new part's id."""

    name = "create"
    title = "Create a part"
    params = CreateParams

    def plan(self, settings: Mapping[str, str], params: CreateParams, ctx: Ctx) -> Planned:
        kind = KINDS[params.kind]
        _own_keys(kind, params.body)
        parent = _api.parent_path(kind, settings, params.workspace_id)
        name = str(params.body.get("name") or "")
        where = f" in workspace {params.workspace_id}" if kind.parent == "workspace" else ""
        lines = [
            Line(what=f"{kind.word}: {key}", before="", after=_shown(value))
            for key, value in sorted(params.body.items())
        ]
        return Planned(
            change=Change(summary=f"Create the {kind.word} {name!r}{where}", lines=lines),
            requests=[_request("POST", f"{parent}/{kind.path}", body=params.body)],
            state={"kind": kind.path},
        )

    def done(self, change: Change, answers: list[Any]) -> Change:
        made = answers[0] if answers and isinstance(answers[0], dict) else {}
        added = [
            Line(what=key, before="", after=str(made[key]))
            for key in (*(k.id_key for k in KINDS.values() if k.id_key != "type"), "publicId")
            if made.get(key)
        ]
        return change.model_copy(update={"lines": [*change.lines, *added]})


class UpdateParams(Params):
    kind: Literal[(*EDITED, "workspaces", "environments", "containers", "versions")] = Field(  # type: ignore[valid-type]
        description="What to change (versions: only their name and description)."
    )
    id: str = Field(pattern=_ID, description="Its id.")
    workspace_id: str | None = Field(default=None, pattern=_ID, description="For workspace parts.")
    changes: dict[str, Any] = Field(
        description="The top-level fields to set, as Tag Manager's API names them (a tag's "
        "`parameter` list is replaced whole: pass the full list). Fields left out stay."
    )


class UpdatePart(_GtmAction[UpdateParams]):
    """Changes fields of a part: a tag's parameters, triggers or pause, a trigger's filters, a
    variable's value, a workspace's or container's name, a version's name. The part is read
    first and the change is refused if it changed since that read."""

    name = "update"
    title = "Change a part"
    params = UpdateParams

    def plan(self, settings: Mapping[str, str], params: UpdateParams, ctx: Ctx) -> Planned:
        kind = KINDS[params.kind]
        _own_keys(kind, params.changes)
        path = _api.item_path(kind, settings, params.id, params.workspace_id)
        current = self._api.call(ctx, "GET", path)
        merged = {**current, **params.changes}
        lines = [
            Line(what=key, before=_shown(current.get(key)), after=_shown(value))
            for key, value in sorted(params.changes.items())
            if current.get(key) != value
        ]
        if not lines:
            raise _refused(f"the {kind.word} already has these values: nothing to change")
        name = str(current.get("name") or params.id)
        fingerprint = str(current.get("fingerprint") or "")
        return Planned(
            change=Change(summary=f"Change the {kind.word} {name!r}", lines=lines),
            requests=[
                _request(
                    "PUT",
                    path,
                    params={"fingerprint": fingerprint} if fingerprint else None,
                    body=merged,
                )
            ],
            state={"fingerprint": fingerprint},
        )


class ItemParams(Params):
    kind: Literal[(*EDITED, "environments", "versions")] = Field(  # type: ignore[valid-type]
        description="What to delete."
    )
    id: str = Field(pattern=_ID, description="Its id.")
    workspace_id: str | None = Field(default=None, pattern=_ID, description="For workspace parts.")


class DeletePart(_GtmAction[ItemParams]):
    """Deletes a part from a workspace (the website keeps it until a version without it is
    published), an environment, or a version (undelete_version brings a version back)."""

    name = "delete"
    title = "Delete a part"
    params = ItemParams

    def plan(self, settings: Mapping[str, str], params: ItemParams, ctx: Ctx) -> Planned:
        kind = KINDS[params.kind]
        path = _api.item_path(kind, settings, params.id, params.workspace_id)
        current = self._api.call(ctx, "GET", path)
        name = str(current.get("name") or params.id)
        notes = []
        if kind.path == "versions" and current.get("deleted"):
            raise _refused("that version is deleted already")
        if kind.path == "triggers":
            notes.append("Tags that fire on this trigger lose it.")
        return risky(
            Planned(
                change=Change(
                    summary=f"Delete the {kind.word} {name!r}",
                    lines=[Line(what=kind.word, before=name, after="")],
                    notes=notes,
                ),
                requests=[_request("DELETE", path)],
                state={"fingerprint": current.get("fingerprint")},
            ),
            "Deleting can't always be undone.",
        )


class RevertParams(Params):
    kind: Literal[REVERTED] = Field(description="What to revert.")  # type: ignore[valid-type]
    id: str = Field(pattern=_ID, description="Its id.")
    workspace_id: str = Field(pattern=_ID, description="The workspace's id.")


class RevertPart(_GtmAction[RevertParams]):
    """Undoes a workspace's changes to one part: it returns to the latest version's state (a
    part the workspace added is removed)."""

    name = "revert"
    title = "Revert a part's changes"
    params = RevertParams

    def plan(self, settings: Mapping[str, str], params: RevertParams, ctx: Ctx) -> Planned:
        kind = KINDS[params.kind]
        path = _api.item_path(kind, settings, params.id, params.workspace_id)
        current = self._api.call(ctx, "GET", path)
        name = str(current.get("name") or params.id)
        fingerprint = str(current.get("fingerprint") or "")
        return risky(
            Planned(
                change=Change(
                    summary=f"Revert the workspace's changes to the {kind.word} {name!r}",
                    lines=[Line(what=kind.word, before=name, after="as in the latest version")],
                ),
                requests=[
                    _request(
                        "POST",
                        f"{path}:revert",
                        params={"fingerprint": fingerprint} if fingerprint else None,
                    )
                ],
                state={"fingerprint": fingerprint},
            ),
            "Reverting discards the workspace's changes to it.",
        )


class BuiltInParams(Params):
    workspace_id: str = Field(pattern=_ID, description="The workspace's id.")
    enable: list[str] = Field(
        default=[], max_length=100, description="Built-in variable types to turn on (pageUrl)."
    )
    disable: list[str] = Field(default=[], max_length=100, description="Types to turn off.")
    revert: list[str] = Field(
        default=[], max_length=100, description="Types to return to the latest version's state."
    )


class SetBuiltInVariables(_GtmAction[BuiltInParams]):
    """Turns built-in variables (Page URL, Click Text, ...) on or off in a workspace, or reverts
    them, by their API type names (pageUrl, clickText)."""

    name = "set_built_in_variables"
    title = "Turn built-in variables on or off"
    params = BuiltInParams

    def plan(self, settings: Mapping[str, str], params: BuiltInParams, ctx: Ctx) -> Planned:
        path = f"{_workspace(settings, params.workspace_id)}/built_in_variables"
        enabled = {str(v.get("type")) for v in self._api.every(ctx, path, "builtInVariable")}
        turn_on = sorted(set(params.enable) - enabled)
        turn_off = sorted(set(params.disable) & enabled)
        revert = sorted(set(params.revert))
        if not (turn_on or turn_off or revert):
            raise _refused("those built-in variables are already so: nothing to change")
        lines = [
            *(Line(what=t, before="off", after="on") for t in turn_on),
            *(Line(what=t, before="on", after="off") for t in turn_off),
            *(Line(what=t, before="", after="as in the latest version") for t in revert),
        ]
        requests = []
        if turn_on:
            requests.append(_request("POST", path, params={"type": turn_on}))
        if turn_off:
            requests.append(_request("DELETE", path, params={"type": turn_off}))
        for each in revert:
            requests.append(_request("POST", f"{path}:revert", params={"type": each}))
        return Planned(
            change=Change(summary="Change the workspace's built-in variables", lines=lines),
            requests=requests,
            state={"enabled": sorted(enabled)},
        )


type _Id = Annotated[str, Field(pattern=_ID)]


class MoveParams(Params):
    workspace_id: str = Field(pattern=_ID, description="The workspace's id.")
    folder_id: str = Field(pattern=_ID, description="The folder to move them into.")
    tag_ids: list[_Id] = Field(default=[], max_length=200, description="Tag ids.")
    trigger_ids: list[_Id] = Field(default=[], max_length=200, description="Trigger ids.")
    variable_ids: list[_Id] = Field(default=[], max_length=200, description="Variable ids.")


class MoveToFolder(_GtmAction[MoveParams]):
    """Moves tags, triggers and variables into a folder."""

    name = "move_to_folder"
    title = "Move parts into a folder"
    params = MoveParams

    def plan(self, settings: Mapping[str, str], params: MoveParams, ctx: Ctx) -> Planned:
        ids = {
            "tagId": params.tag_ids,
            "triggerId": params.trigger_ids,
            "variableId": params.variable_ids,
        }
        if not any(ids.values()):
            raise _refused("name at least one tag, trigger or variable to move")
        path = f"{_workspace(settings, params.workspace_id)}/folders/{params.folder_id}"
        folder = self._api.call(ctx, "GET", path)
        name = str(folder.get("name") or params.folder_id)
        lines = [
            Line(what=f"{key.removesuffix('Id')} {value}", before="", after=f"in folder {name!r}")
            for key, values in ids.items()
            for value in values
        ]
        return Planned(
            change=Change(summary=f"Move {len(lines)} parts into the folder {name!r}", lines=lines),
            requests=[
                _request(
                    "POST",
                    f"{path}:move_entities_to_folder",
                    params={k: v for k, v in ids.items() if v},
                    body=folder,
                )
            ],
            state={"fingerprint": folder.get("fingerprint")},
        )


class _WorkspaceAction(_GtmAction[WorkspaceParams]):
    params = WorkspaceParams
    verb: str
    summary: str

    def plan(self, settings: Mapping[str, str], params: WorkspaceParams, ctx: Ctx) -> Planned:
        path = _workspace(settings, params.workspace_id)
        workspace = self._api.call(ctx, "GET", path)
        name = str(workspace.get("name") or params.workspace_id)
        return Planned(
            change=Change(
                summary=f"{self.summary} {name!r}",
                lines=[Line(what="workspace", before=name, after=self.summary.lower())],
            ),
            requests=[_request("POST", f"{path}:{self.verb}")],
            state={"fingerprint": workspace.get("fingerprint")},
        )

    def done(self, change: Change, answers: list[Any]) -> Change:
        answer = answers[0] if answers and isinstance(answers[0], dict) else {}
        notes = [*change.notes, *_outcome(answer)]
        return change.model_copy(update={"notes": notes})


class SyncWorkspace(_WorkspaceAction):
    """Brings the latest version's changes into a workspace; answers its merge conflicts (solve
    each with resolve_conflict)."""

    name = "sync_workspace"
    title = "Sync a workspace"
    verb = "sync"
    summary = "Sync the workspace"


class QuickPreview(_WorkspaceAction):
    """Compiles a workspace as a version would be, without making one: answers whether it has
    compiler errors (a tag referring to a missing variable) before a version is made."""

    name = "quick_preview"
    title = "Check a workspace compiles"
    verb = "quick_preview"
    summary = "Compile the workspace"


class ConflictParams(Params):
    workspace_id: str = Field(pattern=_ID, description="The workspace's id.")
    entity: dict[str, Any] = Field(
        description="The part as it should be, as workspace_status's mergeConflict gives it "
        '(entityInWorkspace or entityInBaseVersion, edited if needed): {"tag": {...}}.'
    )
    fingerprint: str | None = Field(
        default=None,
        max_length=64,
        description="The fingerprint of the conflict's entityInWorkspace, so a newer edit wins.",
    )


class ResolveConflict(_GtmAction[ConflictParams]):
    """Solves one merge conflict of a synced workspace with the part as it should be."""

    name = "resolve_conflict"
    title = "Resolve a merge conflict"
    params = ConflictParams

    def plan(self, settings: Mapping[str, str], params: ConflictParams, ctx: Ctx) -> Planned:
        path = _workspace(settings, params.workspace_id)
        parts = [k for k in params.entity if k != "changeStatus"]
        if len(parts) != 1:
            raise _refused('entity holds one part, such as {"tag": {...}}')
        part = params.entity[parts[0]]
        name = str(part.get("name") if isinstance(part, dict) else "") or parts[0]
        return Planned(
            change=Change(
                summary=f"Resolve the conflict over the {parts[0]} {name!r}",
                lines=[Line(what=parts[0], before="in conflict", after=_shown(part))],
            ),
            requests=[
                _request(
                    "POST",
                    f"{path}:resolve_conflict",
                    params={"fingerprint": params.fingerprint} if params.fingerprint else None,
                    body=params.entity,
                )
            ],
        )


class VersionParams(Params):
    workspace_id: str = Field(pattern=_ID, description="The workspace to make it from.")
    name: str = Field(min_length=1, max_length=200, description="The version's name.")
    notes: str = Field(default="", max_length=5000, description="Its description.")


class CreateVersion(_GtmAction[VersionParams]):
    """Makes a version of a workspace's changes (not published: publish does that). Tag Manager
    then removes the workspace and answers a new one; a version with compiler errors is not
    made."""

    name = "create_version"
    title = "Make a version"
    params = VersionParams

    def plan(self, settings: Mapping[str, str], params: VersionParams, ctx: Ctx) -> Planned:
        path = _workspace(settings, params.workspace_id)
        status = self._api.call(ctx, "GET", f"{path}/status")
        changed = status.get("workspaceChange") or []
        conflicts = status.get("mergeConflict") or []
        if conflicts:
            raise _refused(
                f"the workspace has {len(conflicts)} merge conflicts: resolve them first"
            )
        return Planned(
            change=Change(
                summary=f"Make the version {params.name!r} of {len(changed)} changes",
                lines=[
                    Line(what="version", before="", after=params.name),
                    *(_change_line(c) for c in changed),
                ],
                notes=["Tag Manager removes the workspace once the version is made."],
            ),
            requests=[
                _request(
                    "POST",
                    f"{path}:create_version",
                    body={"name": params.name, "notes": params.notes},
                )
            ],
            state={"changes": changed},
        )

    def done(self, change: Change, answers: list[Any]) -> Change:
        answer = answers[0] if answers and isinstance(answers[0], dict) else {}
        version = answer.get("containerVersion") or {}
        lines = list(change.lines)
        if version.get("containerVersionId"):
            lines.append(
                Line(what="containerVersionId", before="", after=str(version["containerVersionId"]))
            )
        notes = [*change.notes, *_outcome(answer)]
        if answer.get("newWorkspacePath"):
            notes.append(f"New workspace: {answer['newWorkspacePath']}.")
        return change.model_copy(update={"lines": lines, "notes": notes})


class VersionIdParams(Params):
    version_id: str = Field(pattern=_ID, description="The version's id (containerVersionId).")


class _VersionAction(_GtmAction[VersionIdParams]):
    params = VersionIdParams
    verb: str

    def _version(
        self, settings: Mapping[str, str], params: VersionIdParams, ctx: Ctx
    ) -> tuple[str, dict[str, Any]]:
        path = f"{_api.container_path(settings)}/versions/{params.version_id}"
        return path, self._api.call(ctx, "GET", path)


class Publish(_VersionAction):
    """Publishes a version: its tags go live on the website at once. Answers whether it had
    compiler errors (then nothing was published)."""

    name = "publish"
    title = "Publish a version"

    def plan(self, settings: Mapping[str, str], params: VersionIdParams, ctx: Ctx) -> Planned:
        path, version = self._version(settings, params, ctx)
        live = self._api.call(ctx, "GET", f"{_api.container_path(settings)}/versions:live")
        live_id = str(live.get("containerVersionId") or "")
        if live_id == params.version_id:
            raise _refused("that version is live already")
        if version.get("deleted"):
            raise _refused("that version is deleted: undelete it first")
        name = str(version.get("name") or params.version_id)
        live_name = str(live.get("name") or live_id)
        fingerprint = str(version.get("fingerprint") or "")
        return risky(
            Planned(
                change=Change(
                    summary=f"Publish the version {name!r} to the website",
                    lines=[
                        Line(
                            what="live version",
                            before=f"{live_id} {live_name}".strip(),
                            after=f"{params.version_id} {name}",
                        )
                    ],
                    notes=["Its tags run on the website's pages as soon as it is published."],
                ),
                requests=[
                    _request(
                        "POST",
                        f"{path}:publish",
                        params={"fingerprint": fingerprint} if fingerprint else None,
                    )
                ],
                state={"live": live_id, "fingerprint": fingerprint},
            ),
            "Publishing makes the version live on the website.",
        )

    def done(self, change: Change, answers: list[Any]) -> Change:
        answer = answers[0] if answers and isinstance(answers[0], dict) else {}
        return change.model_copy(update={"notes": [*change.notes, *_outcome(answer)]})


class SetLatestVersion(_VersionAction):
    """Makes a version the latest (the one new workspaces start from), without publishing it."""

    name = "set_latest_version"
    title = "Make a version the latest"

    def plan(self, settings: Mapping[str, str], params: VersionIdParams, ctx: Ctx) -> Planned:
        path, version = self._version(settings, params, ctx)
        latest = self._api.call(
            ctx, "GET", f"{_api.container_path(settings)}/version_headers:latest"
        )
        latest_id = str(latest.get("containerVersionId") or "")
        if latest_id == params.version_id:
            raise _refused("that version is the latest already")
        name = str(version.get("name") or params.version_id)
        return Planned(
            change=Change(
                summary=f"Make the version {name!r} the latest",
                lines=[Line(what="latest version", before=latest_id, after=params.version_id)],
            ),
            requests=[_request("POST", f"{path}:set_latest")],
            state={"latest": latest_id},
        )


class UndeleteVersion(_VersionAction):
    """Brings back a deleted version."""

    name = "undelete_version"
    title = "Undelete a version"

    def plan(self, settings: Mapping[str, str], params: VersionIdParams, ctx: Ctx) -> Planned:
        path, version = self._version(settings, params, ctx)
        if not version.get("deleted"):
            raise _refused("that version is not deleted")
        name = str(version.get("name") or params.version_id)
        return Planned(
            change=Change(
                summary=f"Undelete the version {name!r}",
                lines=[Line(what="version", before="deleted", after="kept")],
            ),
            requests=[_request("POST", f"{path}:undelete")],
        )


class EnvironmentParams(Params):
    environment_id: str = Field(pattern=_ID, description="The environment's id.")


class ReauthorizeEnvironment(_GtmAction[EnvironmentParams]):
    """Gives an environment a new authorization code: its old preview links stop working."""

    name = "reauthorize_environment"
    title = "Reauthorize an environment"
    params = EnvironmentParams

    def plan(self, settings: Mapping[str, str], params: EnvironmentParams, ctx: Ctx) -> Planned:
        path = f"{_api.container_path(settings)}/environments/{params.environment_id}"
        environment = self._api.call(ctx, "GET", path)
        name = str(environment.get("name") or params.environment_id)
        return Planned(
            change=Change(
                summary=f"Reauthorize the environment {name!r}",
                lines=[Line(what="authorization code", before="current", after="new")],
                notes=["Links and snippets with the old code stop working."],
            ),
            requests=[_request("POST", f"{path}:reauthorize", body=environment)],
            state={"fingerprint": environment.get("fingerprint")},
        )


class GalleryParams(Params):
    workspace_id: str = Field(pattern=_ID, description="The workspace's id.")
    gallery_owner: str = Field(min_length=1, max_length=100, description="The GitHub owner.")
    gallery_repository: str = Field(
        min_length=1, max_length=100, description="The template's GitHub repository."
    )
    gallery_sha: str | None = Field(
        default=None, max_length=64, description="A commit; default: the latest."
    )
    acknowledge_permissions: bool = Field(
        default=False,
        description="True once the user accepted the template's permissions (Google refuses "
        "a template that asks for some without it).",
    )


class ImportGalleryTemplate(_GtmAction[GalleryParams]):
    """Adds a Community Template Gallery template to a workspace."""

    name = "import_gallery_template"
    title = "Add a gallery template"
    params = GalleryParams

    def plan(self, settings: Mapping[str, str], params: GalleryParams, ctx: Ctx) -> Planned:
        path = _workspace(settings, params.workspace_id)
        source = f"{params.gallery_owner}/{params.gallery_repository}"
        query: dict[str, str] = {
            "galleryOwner": params.gallery_owner,
            "galleryRepository": params.gallery_repository,
        }
        if params.gallery_sha:
            query["gallerySha"] = params.gallery_sha
        if params.acknowledge_permissions:
            query["acknowledgePermissions"] = "true"
        return Planned(
            change=Change(
                summary=f"Add the gallery template {source}",
                lines=[Line(what="custom template", before="", after=source)],
            ),
            requests=[_request("POST", f"{path}/templates:import_from_gallery", params=query)],
        )


def _workspace(settings: Mapping[str, str], workspace_id: str) -> str:
    return _api.parent_path(KINDS["tags"], settings, workspace_id)


def _own_keys(kind: Kind, body: Mapping[str, Any]) -> None:
    taken = sorted((_OWN | {kind.id_key}) & set(body))
    if taken:
        raise _refused(f"Tag Manager sets {', '.join(taken)} itself: leave them out")


def _shown(value: Any) -> str:
    if value is None:
        return ""
    text = (
        value if isinstance(value, str) else json.dumps(value, separators=(",", ":"), default=str)
    )
    return text if len(text) <= LINE_CHARS else text[: LINE_CHARS - 1] + "…"


def _change_line(entity: Mapping[str, Any]) -> Line:
    """One workspace change (getStatus's Entity) as a line."""
    status = str(entity.get("changeStatus") or "changed")
    part = next((k for k in entity if k != "changeStatus"), "part")
    body = entity.get(part)
    name = str(body.get("name") or "") if isinstance(body, dict) else ""
    return Line(what=f"{part} {name!r}", before="", after=status)


def _outcome(answer: Mapping[str, Any]) -> list[str]:
    """Tag Manager's verdict on a compile, sync or publish, in words."""
    notes = []
    if answer.get("compilerError"):
        notes.append(
            "Tag Manager found compiler errors: nothing was made or published. Run "
            "quick_preview and fix them."
        )
    sync = answer.get("syncStatus") or {}
    if isinstance(sync, dict) and sync.get("syncError"):
        notes.append("Tag Manager could not sync the workspace.")
    if isinstance(sync, dict) and sync.get("mergeConflict"):
        notes.append(
            "The workspace has merge conflicts: read workspace_status, then resolve_conflict."
        )
    conflicts = answer.get("mergeConflict") or []
    if conflicts:
        notes.append(
            f"{len(conflicts)} merge conflicts: read workspace_status, then resolve_conflict."
        )
    return notes


def _refused(why: str) -> ConnectorError:
    return ConnectorError(ErrorKind.USER_ACTION, why, user_message=why[:1].upper() + why[1:] + ".")


api = Api()
tools = TagManagerTools(api)
reads = (
    ListItems(api),
    GetItem(api),
    WorkspaceStatus(api),
    LiveVersion(api),
    LatestVersion(api),
    FolderEntities(api),
    Snippet(api),
    LookupContainer(api),
)
actions = (
    CreatePart(api),
    UpdatePart(api),
    DeletePart(api),
    RevertPart(api),
    SetBuiltInVariables(api),
    MoveToFolder(api),
    SyncWorkspace(api),
    ResolveConflict(api),
    QuickPreview(api),
    CreateVersion(api),
    Publish(api),
    SetLatestVersion(api),
    UndeleteVersion(api),
    ReauthorizeEnvironment(api),
    ImportGalleryTemplate(api),
)
