"""A GA4 property's settings for AI clients (docs/mcp.md, section 11): read with Reporting and
changed with Editing through the Admin API v1beta, beside the reports. Every write the stable API
offers on a property with `analytics.edit` (discovery revision 20261121): the property's own
settings, data retention, key events, custom dimensions and metrics, data streams and their
Measurement Protocol secrets, Google Ads and Firebase links, and the user-data acknowledgement.

The grant's account is the property, so nothing here reaches beyond it: no account settings, no
property created or deleted. Bodies are the Admin API's own JSON; an update sends only the fields
it changes (`updateMask`). GA4 has no validate-only call: a preview reads the current state, and
Google refuses a wrong body at the apply, saying why. Facts: custom dimensions and metrics are
archived, never deleted, and an archived one frees its parameter only after a while; a key event
is the event name marked as one (conversion events are the deprecated old name); a Measurement
Protocol secret's value is a credential of the stream."""

import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal

import google.auth.exceptions
import requests
from pydantic import Field

from pipelinica.connectors._google import refresh_error
from pipelinica.connectors.base import ConnectorError, Ctx, ErrorKind
from pipelinica.connectors.google_analytics._errors import api_error
from pipelinica.connectors.kit import http
from pipelinica.connectors.kit.actions import (
    Action,
    Change,
    Line,
    OutcomeUnknown,
    Params,
    Planned,
    risky,
)
from pipelinica.connectors.kit.pagination import paginate
from pipelinica.connectors.kit.reads import Read

ADMIN_URL = "https://analyticsadmin.googleapis.com/v1beta"
# The Admin API's largest page.
PAGE = 200
# A value in a preview line, as compact JSON: a longer one is cut (the request sends it whole).
LINE_CHARS = 400
_ID = r"^[A-Za-z0-9_-]{1,64}$"
_UNKNOWN = (
    "Google Analytics did not answer, so the change may or may not be made. Check the "
    "property's current state before asking again."
)
# Fields Google sets: never in a body.
_OWN = frozenset({"name", "createTime", "updateTime", "propertyType", "serviceLevel", "account"})


@dataclass(frozen=True)
class Kind:
    """One kind of setting under a property (or under one of its data streams): its path segment
    (also its list's key) and what can be done to it."""

    path: str
    verbs: frozenset[str]
    word: str
    in_stream: bool = False


KINDS = {
    "key_events": Kind(
        "keyEvents", frozenset({"list", "get", "create", "update", "delete"}), "key event"
    ),
    "custom_dimensions": Kind(
        "customDimensions",
        frozenset({"list", "get", "create", "update", "archive"}),
        "custom dimension",
    ),
    "custom_metrics": Kind(
        "customMetrics", frozenset({"list", "get", "create", "update", "archive"}), "custom metric"
    ),
    "data_streams": Kind(
        "dataStreams", frozenset({"list", "get", "create", "update", "delete"}), "data stream"
    ),
    "measurement_protocol_secrets": Kind(
        "measurementProtocolSecrets",
        frozenset({"list", "get", "create", "update", "delete"}),
        "Measurement Protocol secret",
        in_stream=True,
    ),
    "google_ads_links": Kind(
        "googleAdsLinks", frozenset({"list", "create", "update", "delete"}), "Google Ads link"
    ),
    "firebase_links": Kind(
        "firebaseLinks", frozenset({"list", "create", "delete"}), "Firebase link"
    ),
}
# The property's own settings: one of each, read and changed in place.
SINGLES = {"property": "", "data_retention_settings": "/dataRetentionSettings"}


def _with(verb: str) -> tuple[str, ...]:
    return tuple(k for k, kind in KINDS.items() if verb in kind.verbs)


def admin_error(response: requests.Response) -> ConnectorError:
    """A refused setting change: Google's own words where the AI client must correct its request
    (a body it refuses, a name taken, a limit reached), else as any GA4 call's error."""
    try:
        body: Any = response.json()
    except ValueError:
        body = None
    error = body.get("error") if isinstance(body, dict) else None
    error = error if isinstance(error, dict) else {}
    status = str(error.get("status", ""))
    message = str(error.get("message") or "")
    refused = {"INVALID_ARGUMENT", "ALREADY_EXISTS", "FAILED_PRECONDITION", "OUT_OF_RANGE"}
    if response.status_code in (400, 409) or status in refused:
        return ConnectorError(
            ErrorKind.USER_ACTION,
            f"Google Analytics Admin API {response.status_code} {status}: {message}",
            user_message=f"Google Analytics refused it: {message}",
        )
    return api_error(response)


class Admin:
    """The Admin API calls of one connection, with the source's login and waits."""

    def __init__(self, session: Callable[[Ctx], requests.Session], sleep: Callable[[float], None]):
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
        """One call, retried on a passing failure, except a change (`once_only`)."""
        session = self._session(ctx)

        def once() -> Any:
            try:
                response = session.request(
                    method,
                    f"{ADMIN_URL}/{path}",
                    params=params,
                    json=json,
                    timeout=http.REQUEST_TIMEOUT,
                )
            except google.auth.exceptions.RefreshError as exc:
                raise refresh_error(exc) from exc
            except requests.RequestException as exc:
                raise http.network_error("Google Analytics", exc) from exc
            if response.status_code >= 400:
                raise admin_error(response)
            return response.json() if response.content else {}

        return once() if once_only else http.retried(once, ctx, sleep=self._sleep)

    def every(self, ctx: Ctx, path: str, key: str) -> list[Any]:
        def page(token: str | None) -> tuple[list[Any], str | None]:
            params: dict[str, Any] = {"pageSize": PAGE, **({"pageToken": token} if token else {})}
            answer = self.call(ctx, "GET", path, params=params)
            return list(answer.get(key) or []), answer.get("nextPageToken") or None

        return list(paginate(page))


def _property(settings: Mapping[str, str]) -> str:
    found = str(settings.get("property_id") or "").removeprefix("properties/")
    if not (found.isascii() and found.isdigit()):
        raise _refused("pass the property's `settings` from list_options for property_id")
    return f"properties/{found}"


def _list_path(kind: Kind, settings: Mapping[str, str], stream: str | None) -> str:
    if not kind.in_stream:
        return f"{_property(settings)}/{kind.path}"
    if not stream:
        raise _refused(f"a {kind.word} belongs to a data stream: pass data_stream_id")
    return f"{_property(settings)}/dataStreams/{stream}/{kind.path}"


# Reads (Reporting).


class ListParams(Params):
    kind: Literal[_with("list")] = Field(  # type: ignore[valid-type]
        description="What to list (measurement_protocol_secrets: of one data stream)."
    )
    data_stream_id: str | None = Field(
        default=None, pattern=_ID, description="For measurement_protocol_secrets."
    )


class GetParams(Params):
    kind: Literal[(*_with("get"), *SINGLES)] = Field(  # type: ignore[valid-type]
        description="What to get: one setting by id, or the property itself or its data "
        "retention settings (no id)."
    )
    id: str | None = Field(default=None, pattern=_ID, description="Its id (the end of `name`).")
    data_stream_id: str | None = Field(
        default=None, pattern=_ID, description="For measurement_protocol_secrets."
    )


class AccessParams(Params):
    body: dict[str, Any] = Field(
        description="The Admin API's RunAccessReportRequest: dateRanges, dimensions (userEmail, "
        "accessedPropertyName, ...), metrics (accessCount), limit."
    )


class _AdminRead[P: Params](Read[P]):
    def __init__(self, admin: Admin) -> None:
        self._admin = admin


class ListSettings(_AdminRead[ListParams]):
    """Lists one kind of the property's settings as the Admin API gives them: key events,
    custom dimensions and metrics, data streams, Measurement Protocol secrets of a stream,
    Google Ads and Firebase links."""

    name = "list_settings"
    title = "List a property's settings"
    params = ListParams

    def run(self, settings: Mapping[str, str], params: ListParams, ctx: Ctx) -> Any:
        kind = KINDS[params.kind]
        path = _list_path(kind, settings, params.data_stream_id)
        return {"kind": params.kind, "items": self._admin.every(ctx, path, kind.path)}


class GetSetting(_AdminRead[GetParams]):
    """One of the property's settings, whole: the property itself (name, time zone, currency,
    industry), its data retention, or one key event, custom dimension, metric, data stream or
    secret."""

    name = "get_setting"
    title = "Get one setting"
    params = GetParams

    def run(self, settings: Mapping[str, str], params: GetParams, ctx: Ctx) -> Any:
        return self._admin.call(
            ctx, "GET", _item(settings, params.kind, params.id, params.data_stream_id)
        )


class AccessReport(_AdminRead[AccessParams]):
    """Who read the property's data and when (GA4's data access report)."""

    name = "access_report"
    title = "Data access report"
    params = AccessParams

    def run(self, settings: Mapping[str, str], params: AccessParams, ctx: Ctx) -> Any:
        return self._admin.call(
            ctx, "POST", f"{_property(settings)}:runAccessReport", json=params.body
        )


# Changes (Editing).


class _AdminAction[P: Params](Action[P]):
    """Sends its planned calls once each. GA4 has no validate-only call: `check()` adds nothing
    to what `plan()` read, and Google refuses a wrong body at the apply, saying why."""

    def __init__(self, admin: Admin) -> None:
        self._admin = admin

    def check(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> None:
        return None

    def apply(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> Change:
        answers = []
        for request in planned.requests:
            try:
                answers.append(
                    self._admin.call(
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
        made = answers[0] if answers and isinstance(answers[0], dict) else {}
        if made.get("name") and planned.change.summary.startswith("Create"):
            line = Line(what="name", before="", after=str(made["name"]))
            return planned.change.model_copy(update={"lines": [*planned.change.lines, line]})
        return planned.change


class CreateParams(Params):
    kind: Literal[_with("create")] = Field(description="What to create.")  # type: ignore[valid-type]
    data_stream_id: str | None = Field(
        default=None, pattern=_ID, description="For measurement_protocol_secrets."
    )
    body: dict[str, Any] = Field(
        description="The setting as the Admin API takes it: a key event's eventName and "
        "countingMethod; a custom dimension's parameterName, displayName and scope; a data "
        "stream's type and webStreamData. Google sets `name`."
    )


class CreateSetting(_AdminAction[CreateParams]):
    """Creates a key event, custom dimension or metric, data stream, Measurement Protocol
    secret, Google Ads link or Firebase link in the property. Answers its new `name`."""

    name = "create"
    title = "Create a setting"
    params = CreateParams

    def plan(self, settings: Mapping[str, str], params: CreateParams, ctx: Ctx) -> Planned:
        kind = KINDS[params.kind]
        _own_keys(params.body)
        path = _list_path(kind, settings, params.data_stream_id)
        label = _label(params.body)
        return Planned(
            change=Change(
                summary=f"Create the {kind.word} {label!r}".replace(" ''", ""),
                lines=[
                    Line(what=f"{kind.word}: {k}", before="", after=_shown(v))
                    for k, v in sorted(params.body.items())
                ],
            ),
            requests=[_request("POST", path, body=params.body)],
        )


class UpdateParams(Params):
    kind: Literal[(*_with("update"), *SINGLES)] = Field(  # type: ignore[valid-type]
        description="What to change: a setting by id, or the property itself or its data "
        "retention settings (no id)."
    )
    id: str | None = Field(default=None, pattern=_ID, description="Its id (the end of `name`).")
    data_stream_id: str | None = Field(
        default=None, pattern=_ID, description="For measurement_protocol_secrets."
    )
    changes: dict[str, Any] = Field(
        description="The top-level fields to set, as the Admin API names them (displayName, "
        "timeZone, currencyCode, eventDataRetention, countingMethod, ...). Only these change."
    )


class UpdateSetting(_AdminAction[UpdateParams]):
    """Changes fields of a setting: the property's name, time zone, currency or industry, how
    long GA4 keeps event and user data, a key event's counting method, a custom dimension's
    name or description, a data stream's name, a Google Ads link's ad personalization."""

    name = "update"
    title = "Change a setting"
    params = UpdateParams

    def plan(self, settings: Mapping[str, str], params: UpdateParams, ctx: Ctx) -> Planned:
        _own_keys(params.changes)
        path = _item(settings, params.kind, params.id, params.data_stream_id)
        current = self._current(settings, params, path, ctx)
        lines = [
            Line(what=key, before=_shown(current.get(key)), after=_shown(value))
            for key, value in sorted(params.changes.items())
            if current.get(key) != value
        ]
        if not lines:
            raise _refused("it already has these values: nothing to change")
        word = KINDS[params.kind].word if params.kind in KINDS else params.kind.replace("_", " ")
        mask = ",".join(sorted(params.changes))
        return Planned(
            change=Change(summary=f"Change the {word} {_label(current)!r}", lines=lines),
            requests=[_request("PATCH", path, params={"updateMask": mask}, body=params.changes)],
            state={k: current.get(k) for k in params.changes},
        )

    def _current(
        self, settings: Mapping[str, str], params: UpdateParams, path: str, ctx: Ctx
    ) -> dict[str, Any]:
        """The setting now; a Google Ads link (no `get`) found in its list."""
        if params.kind in KINDS and "get" not in KINDS[params.kind].verbs:
            kind = KINDS[params.kind]
            found = self._admin.every(
                ctx, _list_path(kind, settings, params.data_stream_id), kind.path
            )
            match = next((f for f in found if str(f.get("name")) == path), None)
            if match is None:
                raise _refused(f"the property has no {kind.word} {params.id}")
            return dict(match)
        return dict(self._admin.call(ctx, "GET", path))


class ItemParams(Params):
    kind: Literal[(*_with("delete"), *_with("archive"))] = Field(  # type: ignore[valid-type]
        description="What to remove: custom dimensions and metrics are archived, the rest deleted."
    )
    id: str = Field(pattern=_ID, description="Its id (the end of `name`).")
    data_stream_id: str | None = Field(
        default=None, pattern=_ID, description="For measurement_protocol_secrets."
    )


class RemoveSetting(_AdminAction[ItemParams]):
    """Deletes a key event, data stream, Measurement Protocol secret, Google Ads or Firebase
    link, or archives a custom dimension or metric (GA4 never deletes those). A deleted data
    stream stops collecting data."""

    name = "remove"
    title = "Delete or archive a setting"
    params = ItemParams

    def plan(self, settings: Mapping[str, str], params: ItemParams, ctx: Ctx) -> Planned:
        kind = KINDS[params.kind]
        path = _item(settings, params.kind, params.id, params.data_stream_id)
        if "get" in kind.verbs:
            current = dict(self._admin.call(ctx, "GET", path))
        else:
            found = self._admin.every(
                ctx, _list_path(kind, settings, params.data_stream_id), kind.path
            )
            current = next((dict(f) for f in found if str(f.get("name")) == path), {})
            if not current:
                raise _refused(f"the property has no {kind.word} {params.id}")
        archive = "archive" in kind.verbs
        notes = []
        if params.kind == "data_streams":
            notes.append("The stream stops collecting data; its past data stays in reports.")
        if archive:
            notes.append("GA4 archives it: its reports stop, and it can't be brought back.")
        label = _label(current) or params.id
        return risky(
            Planned(
                change=Change(
                    summary=f"{'Archive' if archive else 'Delete'} the {kind.word} {label!r}",
                    lines=[Line(what=kind.word, before=label, after="archived" if archive else "")],
                    notes=notes,
                ),
                requests=[
                    _request("POST", f"{path}:archive") if archive else _request("DELETE", path)
                ],
            ),
            "It can't be brought back.",
        )


class AcknowledgeParams(Params):
    acknowledgement: str = Field(
        min_length=1,
        max_length=1000,
        description="Google's exact acknowledgement text for user data collection (the Admin "
        "API reference's AcknowledgeUserDataCollectionRequest), shown to and accepted by the user.",
    )


class AcknowledgeUserDataCollection(_AdminAction[AcknowledgeParams]):
    """Acknowledges, for the user, Google's terms on collecting user data in the property
    (needed before creating some data streams). Only when the user has read and accepted the
    text."""

    name = "acknowledge_user_data_collection"
    title = "Acknowledge user data collection"
    params = AcknowledgeParams

    def plan(self, settings: Mapping[str, str], params: AcknowledgeParams, ctx: Ctx) -> Planned:
        path = f"{_property(settings)}:acknowledgeUserDataCollection"
        return Planned(
            change=Change(
                summary="Acknowledge Google's user data collection terms for the property",
                lines=[
                    Line(what="acknowledgement", before="", after=_shown(params.acknowledgement))
                ],
            ),
            requests=[_request("POST", path, body={"acknowledgement": params.acknowledgement})],
        )


def _item(
    settings: Mapping[str, str], kind_name: str, item_id: str | None, stream: str | None
) -> str:
    if kind_name in SINGLES:
        if item_id:
            raise _refused(f"{kind_name} is the property's own: pass no id")
        return _property(settings) + SINGLES[kind_name]
    if not item_id:
        raise _refused(f"pass the {KINDS[kind_name].word}'s id")
    return f"{_list_path(KINDS[kind_name], settings, stream)}/{item_id}"


def _request(method: str, path: str, *, params: Any = None, body: Any = None) -> dict[str, Any]:
    found: dict[str, Any] = {"method": method, "path": path}
    if params:
        found["params"] = params
    if body is not None:
        found["json"] = body
    return found


def _own_keys(body: Mapping[str, Any]) -> None:
    taken = sorted(_OWN & set(body))
    if taken:
        raise _refused(f"Google sets {', '.join(taken)} itself: leave them out")


def _label(body: Mapping[str, Any]) -> str:
    for key in ("displayName", "eventName", "parameterName", "customerId", "project", "name"):
        if body.get(key):
            return str(body[key])
    return ""


def _shown(value: Any) -> str:
    if value is None:
        return ""
    text = value if isinstance(value, str) else json.dumps(value, separators=(",", ":"))
    return text if len(text) <= LINE_CHARS else text[: LINE_CHARS - 1] + "…"


def _refused(why: str) -> ConnectorError:
    return ConnectorError(ErrorKind.USER_ACTION, why, user_message=why[:1].upper() + why[1:] + ".")


def build(
    session: Callable[[Ctx], requests.Session], sleep: Callable[[float], None]
) -> tuple[tuple[Read[Any], ...], tuple[Action[Any], ...]]:
    """The reads and actions over one source's login and waits."""
    admin = Admin(session, sleep)
    reads: tuple[Read[Any], ...] = (ListSettings(admin), GetSetting(admin), AccessReport(admin))
    actions: tuple[Action[Any], ...] = (
        CreateSetting(admin),
        UpdateSetting(admin),
        RemoveSetting(admin),
        AcknowledgeUserDataCollection(admin),
    )
    return reads, actions
