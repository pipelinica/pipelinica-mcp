"""The Tag Manager API v2 (REST), as the reads and actions call it: the paths of every part of a
container, the calls with the connection's Google login, paging, and errors by kind.

Facts (the API's discovery document, revision 20261119, and its reference, read 2026-11-27):
- An account holds containers; a container holds workspaces, environments, versions and
  destinations; a workspace holds the parts being edited (tags, triggers, variables, folders,
  templates, zones, clients, transformations, Google tag configs, built-in variables). Changes
  are made in a workspace; a version made from it is what publishing makes live.
- A list pages with `pageToken`; its items are under the part's singular name (`tag`).
- Every part carries a `fingerprint`; an update or revert passing it is refused (409) if the
  part changed since it was read.
- Errors: `{"error": {"code", "message", "status", "errors": [{"reason"}]}}`; 403 for no access
  (or a token without a scope a method takes), 404, 400 for a body Google refuses, 409 for a
  stale fingerprint or a name already taken, 429 for the per-user quota.
"""

import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

import google.auth.exceptions
import requests

from pipelinica.connectors._google import RECONNECT, authorized_session, refresh_error, shared_error
from pipelinica.connectors.base import ConnectorError, Ctx, ErrorKind
from pipelinica.connectors.kit import http
from pipelinica.connectors.kit.pagination import paginate

BASE = "https://tagmanager.googleapis.com/tagmanager/v2"
DISCOVERY = "https://tagmanager.googleapis.com/$discovery/rest?version=v2"
NO_ACCESS = (
    "The connected Google account can't do this in this Tag Manager account or container: "
    "check its permissions in Tag Manager (Admin, User management)."
)
NO_SCOPE = (
    "The connection lacks the Tag Manager permission for this: the person allows changes on "
    f"the connection in Pipelinica, or {RECONNECT}."
)
# Tag Manager's quota is per minute and per Google login (30 calls, read 2026-11-27): a wait of a
# second or two finds it still used up, so the retries start at 4 s (4, 8, 16, 32: the tool's
# 60 s deadline ends them).
QUOTA_DELAY = 4.0
QUOTA = (
    "Tag Manager allows about 30 calls a minute for one Google login, and they are used up. "
    "Wait a minute, then continue, one container at a time."
)
STALE = (
    "It changed in Tag Manager since it was read (someone else edited it): read it again, then "
    "preview the change again."
)


@dataclass(frozen=True)
class Kind:
    """One part of a container: its path segment, the key its id and its list's items go by,
    and where it lives (`workspace`, `container` or `account`)."""

    path: str
    id_key: str
    list_key: str
    parent: str
    # Words for the person.
    word: str

    @property
    def name(self) -> str:
        return self.path


_PARTS = (
    Kind("tags", "tagId", "tag", "workspace", "tag"),
    Kind("triggers", "triggerId", "trigger", "workspace", "trigger"),
    Kind("variables", "variableId", "variable", "workspace", "variable"),
    Kind("folders", "folderId", "folder", "workspace", "folder"),
    Kind("templates", "templateId", "template", "workspace", "custom template"),
    Kind("zones", "zoneId", "zone", "workspace", "zone"),
    Kind("clients", "clientId", "client", "workspace", "client"),
    Kind("transformations", "transformationId", "transformation", "workspace", "transformation"),
    Kind("gtag_config", "gtagConfigId", "gtagConfig", "workspace", "Google tag configuration"),
    Kind("built_in_variables", "type", "builtInVariable", "workspace", "built-in variable"),
    Kind("workspaces", "workspaceId", "workspace", "container", "workspace"),
    Kind("environments", "environmentId", "environment", "container", "environment"),
    Kind("versions", "containerVersionId", "containerVersion", "container", "version"),
    Kind("version_headers", "containerVersionId", "containerVersionHeader", "container", "version"),
    Kind("destinations", "destinationId", "destination", "container", "destination"),
    Kind("containers", "containerId", "container", "account", "container"),
)
KINDS: dict[str, Kind] = {k.path: k for k in _PARTS}
# What a list read lists (versions are listed by their headers, whose list has no `get`).
LISTED = tuple(k for k in KINDS if k != "versions")
# What a get read gets (built-in variables and version headers have no `get`; a destination's
# is deprecated).
GOT = tuple(k for k in KINDS if k not in ("built_in_variables", "version_headers", "destinations"))
# Workspace parts each with create, update, delete and revert.
EDITED = (
    "tags",
    "triggers",
    "variables",
    "folders",
    "templates",
    "zones",
    "clients",
    "transformations",
    "gtag_config",
)
# Revert exists for these (gtag_config has none).
REVERTED = tuple(k for k in EDITED if k != "gtag_config")

type Session = Callable[[Ctx], requests.Session]


def api_error(response: requests.Response) -> ConnectorError:
    """A refused call in plain words; Google's own message where the AI client must correct its
    request (a body Google refuses)."""
    try:
        body: Any = response.json()
    except ValueError:
        body = None
    error = body.get("error") if isinstance(body, dict) else None
    error = error if isinstance(error, dict) else {}
    status = str(error.get("status", ""))
    message = str(error.get("message") or response.text[:300])
    detail = f"Tag Manager API {response.status_code} {status}: {message}"
    shared = shared_error(response.status_code, status, detail, response.headers)
    if shared is not None:
        if shared.kind is ErrorKind.RATE_LIMITED:
            return ConnectorError(
                ErrorKind.RATE_LIMITED, detail, user_message=QUOTA, retry_after=shared.retry_after
            )
        return shared
    reasons = {
        str(e.get("reason"))
        for e in [*(error.get("errors") or []), *(error.get("details") or [])]
        if isinstance(e, dict) and e.get("reason")
    }
    code = response.status_code
    if code == 403 and "SERVICE_DISABLED" in reasons:
        return ConnectorError(ErrorKind.BUG, detail)  # the API off in our Cloud project
    if code == 403 and ({"ACCESS_TOKEN_SCOPE_INSUFFICIENT", "insufficientPermissions"} & reasons):
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=NO_SCOPE)
    if code == 403 or status == "PERMISSION_DENIED":
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=NO_ACCESS)
    if code == 404 or status == "NOT_FOUND":
        return ConnectorError(
            ErrorKind.USER_ACTION,
            detail,
            user_message="Tag Manager has no such item here: it may be deleted. List again.",
        )
    if code == 409 and "fingerprint" in message.casefold():
        return ConnectorError(ErrorKind.USER_ACTION, detail, user_message=STALE)
    if code in (400, 409) or status in ("INVALID_ARGUMENT", "FAILED_PRECONDITION", "ABORTED"):
        return ConnectorError(
            ErrorKind.USER_ACTION, detail, user_message=f"Tag Manager refused it: {message}"
        )
    return ConnectorError(ErrorKind.BUG, detail)


class Api:
    """The calls of one connection: paths built from the account's settings only, so a read or
    change never leaves the account the grant reaches."""

    def __init__(
        self, session: Session = authorized_session, sleep: Callable[[float], None] = time.sleep
    ) -> None:
        self._session = session
        self._sleep = sleep

    def call(
        self,
        ctx: Ctx,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        json: Any = None,
        once_only: bool = False,
    ) -> Any:
        """One call; retried on a passing failure, except a change (`once_only`): a lost answer
        may hide a change made."""
        session = self._session(ctx)

        def once() -> Any:
            try:
                response = session.request(
                    method,
                    f"{BASE}/{path}",
                    params=params,
                    json=json,
                    timeout=http.REQUEST_TIMEOUT,
                )
            except google.auth.exceptions.RefreshError as exc:
                raise refresh_error(exc) from exc
            except requests.RequestException as exc:
                raise http.network_error("Tag Manager", exc) from exc
            if response.status_code >= 400:
                raise api_error(response)
            return response.json() if response.content else {}

        if once_only:
            return once()
        return http.retried(
            once, ctx, sleep=self._sleep, base_delay=QUOTA_DELAY, label="Tag Manager"
        )

    def every(self, ctx: Ctx, path: str, key: str, **params: Any) -> list[Any]:
        """Every item of a list, through its pages."""

        def page(token: str | None) -> tuple[list[Any], str | None]:
            asked = {**params, **({"pageToken": token} if token else {})}
            answer = self.call(ctx, "GET", path, params=asked)
            return list(answer.get(key) or []), answer.get("nextPageToken") or None

        return list(paginate(page))


def account_path(settings: Mapping[str, str]) -> str:
    return f"accounts/{_digits(settings.get('account_id'), 'account_id')}"


def container_path(settings: Mapping[str, str]) -> str:
    container = settings.get("container_id")
    if not container:
        raise ConnectorError(
            ErrorKind.USER_ACTION,
            "no container_id",
            user_message="Pass the container's `settings` from list_options for container_id.",
        )
    return f"{account_path(settings)}/containers/{_digits(container, 'container_id')}"


def parent_path(kind: Kind, settings: Mapping[str, str], workspace_id: str | None) -> str:
    """The path of the list `kind` lives in."""
    if kind.parent == "account":
        return account_path(settings)
    if kind.parent == "container":
        return container_path(settings)
    if not workspace_id:
        raise ConnectorError(
            ErrorKind.USER_ACTION,
            "no workspace_id",
            user_message=f"A {kind.word} lives in a workspace: pass workspace_id (list "
            "workspaces first; Tag Manager's own is named Default Workspace).",
        )
    return f"{container_path(settings)}/workspaces/{_digits(workspace_id, 'workspace_id')}"


def item_path(
    kind: Kind, settings: Mapping[str, str], item_id: str, workspace_id: str | None
) -> str:
    if kind.path == "containers":
        return f"{account_path(settings)}/containers/{_digits(item_id, 'id')}"
    return f"{parent_path(kind, settings, workspace_id)}/{kind.path}/{_digits(item_id, 'id')}"


def _digits(value: str | None, key: str) -> str:
    text = str(value or "").strip()
    if not (text.isascii() and text.isdigit()):
        raise ConnectorError(
            ErrorKind.USER_ACTION,
            f"{key} {text!r} is no id",
            user_message=f"{key} is a Tag Manager id: digits only.",
        )
    return text
