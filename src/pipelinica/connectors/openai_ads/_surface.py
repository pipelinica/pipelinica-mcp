"""ChatGPT Ads' whole API for AI clients (docs/mcp.md, section 11, "The whole API"; owner,
2026-11-27): `api_read` runs any read the registry has (Reporting), `api_call` any operation that
creates, updates or archives (Editing), and `list_operations` lists them. The registry is data,
`api_surface.json`, generated from OpenAI's OpenAPI description by tools/openai_ads_surface.py from
a reviewed allow-list; what it never offers is in its `denied`, with the reason, and load() checks
the registry against the deny patterns again.

Scope: a key belongs to one ad account and no path names it, and ids are not tied to an ad
account, so every call first checks that GET /ad_account is the granted account and that
GET /ad_accounts lists only that account; otherwise nothing is sent. The client names an
operation and its ids, never a path, URL or header; an id is
letters, digits, `_` and `-`; a query name or body field the operation doesn't have is refused.

Every body is canonicalised before it is judged: keys are lower-case snake, no key twice, a
status a lower-case word, budgets whole micros of at least 1,000,000.

Risk fails closed (as Microsoft's, security review rounds 3 and 4, 2026-11-27): a change is
normal only when its operation is on the registry's reviewed routine list (`"routine": true`,
from the generator's ROUTINE), every key it sets at any depth is on BENIGN below, and no
classifier fires; anything else is high risk and says which fields are not on the list. The
classifiers name the precise reason: a status other than paused, a create with a budget, any bid,
where clicks go, targeting, dates. A create without a status is made `paused`. High risk relies
on the AI client asking the user and setting confirmed=true; the server cannot verify that the
user was asked.

Every answer (a read's, and OpenAI's answer kept in an applied change's notes) goes through
`kit.surface.redact` with HIDDEN: secrets, signed addresses, conversion events' identifiers and
payloads, the actor of an audit log entry, and the keys `display_name` and `legal_name`. The ad
account's own `name` is dropped from GetAdAccount. Other columns that carry the company's name,
such as `ad_account_name` in insights, are not hidden.

Live state (2026-11-27): a PAUSED campaign create, a rename and an archive were applied on the
owner's test ad account; reads of the account, campaigns, ad groups and ads also ran live.

OpenAI has no validate-only mode and no change history: the preview is the request and what was
read, checked by OpenAI only when applied, and a budget raise is judged against the budget as it
is now (at most double, as set_daily_budget: `judge_budget`)."""

import json
import re
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pydantic import Field

from pipelinica.connectors.base import Ctx
from pipelinica.connectors.kit.actions import Change, Line, Params, Planned, risky
from pipelinica.connectors.kit.reads import Read
from pipelinica.connectors.kit.surface import Operation, Surface, redact, segment, unreviewed
from pipelinica.connectors.openai_ads._actions import (
    _ID,
    BUDGET_KEYS,
    MICROS,
    PREVIEW_NOTE,
    RAISE_NOTE,
    RAISE_RISK,
    _OpenaiAction,
    _refused,
    _Scoped,
    judge_budget,
    money,
    read_error,
    read_limits,
)

SURFACE_FILE = Path(__file__).with_name("api_surface.json")
_NAME = r"^[A-Z][A-Za-z0-9]{1,99}$"
_PATH = re.compile(r"^/[a-z_/{}]+$")
_KEY = re.compile(r"^[a-z][a-z0-9_]{0,99}$")
_WORD = re.compile(r"^[a-z_]{1,30}$")
# The generator's patterns (tools/openai_ads_surface.py; a test keeps them equal): a path that
# matches is never offered; these only read.
DENIED_PATHS = re.compile(
    r"/api_keys|/ad_account_creation_sessions|/lead_sync_subscriptions|/partner_data/|/sandbox/"
    r"|/sftp_access|^/ad_account/(?:pause|activate|brand)$"
    r"|^/ad_accounts$|^/uploads$"
)
READ_ONLY_PATHS = re.compile(
    r"^/custom_audiences|^/ad_account/(?:spend_limit_windows|daily_spend_limit)"
)
# A request body as compact JSON; far above any real request.
MAX_BODY_CHARS = 200_000
# Query values one call may send, and the characters of one.
MAX_QUERY_ITEMS = 50
# Items of a change shown one by one in the preview, and the characters of each.
ITEM_CHARS = 300
# The answer of an applied change kept in its notes.
ANSWER_CHARS = 2000
# Places a risk reason names before "and N more".
NAMED_PLACES = 10

# The keys a routine change may set (reviewed 2026-11-27): names, texts, ids, the status (judged
# by its classifier) and the budget's keys (a create with one, and a raise, are judged by theirs).
# Not here, so high risk: start_time and end_time, targeting (context_hints too), landing pages
# and target URLs, bidding, conversion_event_setting_ids, the campaign's mode, objective and feed,
# a product's price and availability (`price` sits in PatchProductFeedProducts' `products`, an
# operation off the routine list; the key is not here, so a price in any routine body is flagged).
_BENIGN_KEYS = (
    "name description status campaign_id ad_group_id "
    "creative type file_ids file_id title body image_crop x y width height "
    "countries client_type event_type custom_event_name attribution_window_days source_ids "
    "image_url purpose is_search_eligible_respected "
    "budget daily_spend_limit_micros lifetime_spend_limit_micros"
)
BENIGN = frozenset(_BENIGN_KEYS.split())
_BUDGET_OPERATIONS = frozenset({"CreateCampaign", "UpdateCampaign"})
_BID = re.compile(r"bid|multiplier|strategy|bidding|billing_event")
_REDIRECT = re.compile(r"target_url|final_url|query_string|landing_page|tracking")
_TARGETING = re.compile(r"targeting|location|audience|product_set|filters|context_hint")
_DATES = frozenset({"start_time", "end_time"})
ACTIVATES = "it sets something active (or creates it active), so it can serve and spend money."
REMOVES = "it archives, which can't be undone."
CREATES_BUDGET = "it creates a campaign with a budget: once it is on, it can spend that money."
BUDGET_ELSEWHERE = "it sets a spend limit outside a campaign's budget."
CHANGES_BID = (
    "it changes a bid, a bid multiplier or the bidding strategy (high risk whatever the amount), "
    "which can make the account spend faster."
)
REDIRECTS = (
    "it changes where clicks go (a target URL, a landing page, a query string template), which "
    "can send every click through another address."
)
WIDENS = "it adds or changes targeting or audiences, which can widen who sees the ads."
UNREVIEWED = (
    "it may spend money, serve ads, send clicks elsewhere or share data in a way no check here "
    "reads, so the user confirms it."
)
NOT_ROUTINE = "not on the reviewed list of routine changes"
OTHER_STATUS = "it sets a status other than paused, which can let something serve."
DATES = "it changes when an item serves: a later end date (or none) lets it serve and spend again."


@dataclass(frozen=True)
class Shape:
    """What the registry adds to an operation for OpenAI: its query names (and which take a
    list), the body's fields, whether a create takes an Idempotency-Key, and its risk reason."""

    query: tuple[str, ...]
    arrays: tuple[str, ...]
    body: tuple[str, ...]
    idempotent: bool = False
    risk_reason: str = ""
    # On the reviewed list of routine changes: normal when it sets only BENIGN keys.
    routine: bool = False


def load(path: Path = SURFACE_FILE) -> tuple[Surface, dict[str, Shape]]:
    """The registry, checked: every path is a lower-case path; no path the deny patterns find; a
    read is a GET or one of the two POST questions; a read-only path only reads; every archive
    and activation is high risk; a routine change is a create or update without a risk floor;
    every other change is high risk."""
    data = json.loads(path.read_text())
    operations, shapes = [], {}
    for entry in data["operations"]:
        name, kind = entry["name"], entry["kind"]
        method, where = entry["method"], entry["path"]
        if not re.fullmatch(_NAME, name) or not _PATH.fullmatch(where) or ".." in where:
            raise ValueError(f"{name}: not a name or not a path: {where!r}")
        if DENIED_PATHS.search(where) or (READ_ONLY_PATHS.search(where) and kind != "read"):
            raise ValueError(f"{name}: its path says it is never offered (denied): {where!r}")
        if kind == "read" and method not in ("GET", "POST"):
            raise ValueError(f"{name}: a read is a GET or a POST question")
        if kind == "read" and method == "POST" and name not in READ_POSTS:
            raise ValueError(f"{name}: only the reviewed POST questions are reads")
        risk = entry.get("risk", "normal")
        if (kind == "delete" or name.startswith("Activate")) and risk != "high":
            raise ValueError(f"{name}: an archive or an activation is high risk")
        routine = entry.get("routine") is True
        if routine and (kind not in ("create", "update") or risk == "high"):
            raise ValueError(f"{name}: a routine change is a create or update with no risk floor")
        if kind != "read" and not routine:
            risk = "high"
        operations.append(
            Operation(
                name=name,
                kind=kind,
                method=method,
                path=where,
                summary=entry.get("summary", ""),
                doc=entry.get("doc", ""),
                risk=risk,
            )
        )
        shapes[name] = Shape(
            query=tuple(entry["query"]),
            arrays=tuple(entry["arrays"]),
            body=tuple(entry["body"]),
            idempotent=entry.get("idempotent") is True,
            risk_reason=entry.get("risk_reason", ""),
            routine=routine,
        )
    return Surface(tuple(operations), denied=dict(data["denied"])), shapes


# The POST operations that only read: their body is the question (conversion insights, a feed's
# products query).
READ_POSTS = frozenset({"PostConversionInsights", "QueryProductFeedProducts"})
SURFACE, SHAPES = load()
# (Method, path) of every create: what an apply sends an Idempotency-Key with.
CREATES = frozenset(
    (o.method, o.path)
    for o in SURFACE.operations
    if o.kind == "create" and SHAPES[o.name].idempotent
)


def _operation(name: str) -> tuple[Operation, Shape]:
    segment(name)  # a name, never a path: it only picks an entry of the registry
    found = SURFACE.get(name)
    if found is None:
        why = SURFACE.denied.get(name)
        if why:
            raise _refused(f"{name} is never offered to AI clients: {why}.")
        raise _refused(f"ChatGPT Ads has no operation {name!r} here: list_operations lists them.")
    return found, SHAPES[name]


def resolved(operation: Operation, ids: Mapping[str, str]) -> str:
    """The operation's path with its ids put in: exactly the ones the template names, each an
    id (letters, digits, `_` and `-`)."""
    wanted = re.findall(r"\{(\w+)\}", operation.path)
    if sorted(ids) != sorted(wanted):
        takes = ", ".join(wanted) or "no ids"
        raise _refused(f"{operation.name} takes these ids: {takes} (ids: {sorted(ids)}).")
    path = operation.path
    for key, value in ids.items():
        if not isinstance(value, str) or not re.fullmatch(_ID, value):
            raise _refused(f"ids.{key} is an id of letters, digits, _ and -: {value!r}.")
        path = path.replace("{" + key + "}", segment(value))
    return path


def queried(operation: Operation, shape: Shape, query: Mapping[str, Any]) -> list[tuple[str, str]]:
    """The query as OpenAI takes it: only the operation's own names; a list is `name[]` repeated,
    an object is compact JSON text."""
    unknown = sorted(set(query) - set(shape.query))
    if unknown:
        takes = ", ".join(shape.query) or "no query"
        raise _refused(f"{operation.name} has no query {', '.join(unknown)}. It takes: {takes}.")
    sent: list[tuple[str, str]] = []
    for name, value in query.items():
        listed = value if isinstance(value, list) else [value]
        if len(listed) > MAX_QUERY_ITEMS:
            raise _refused(f"query.{name} has at most {MAX_QUERY_ITEMS} values.")
        if isinstance(value, list) and name not in shape.arrays:
            raise _refused(f"query.{name} takes one value, not a list.")
        for one in listed:
            if isinstance(one, bool):
                text = "true" if one else "false"
            elif isinstance(one, str | int | float):
                text = str(one)
            elif isinstance(one, Mapping | list):
                text = json.dumps(one, separators=(",", ":"))
            else:
                raise _refused(f"query.{name}: {one!r} is not text, a number or an object.")
            sent.append((f"{name}[]" if name in shape.arrays else name, text))
    return sent


def scoped(operation: Operation, shape: Shape, body: Mapping[str, Any]) -> dict[str, Any]:
    """The body as sent: canonical, only the request's own fields."""
    unknown = sorted(set(body) - set(shape.body))
    if unknown:
        takes = ", ".join(shape.body) or "no body"
        raise _refused(
            f"{operation.name} has no {', '.join(unknown)}. It takes: {takes} (see "
            f"{operation.doc or 'list_operations'})."
        )
    if len(json.dumps(body, separators=(",", ":"), default=str)) > MAX_BODY_CHARS:
        raise _refused(
            f"The body is too long for one call: split it into smaller {operation.name}."
        )
    canonical(body)
    return dict(body)


def canonical(value: Any, where: str = "body") -> None:
    """Refuses a body (any depth) OpenAI could read otherwise than the guards do: a key that is
    not lower-case snake case, a status that is not a lower-case word, a budget that is not whole
    micros of at least 1,000,000."""
    if isinstance(value, Mapping):
        for key, item in value.items():
            if not isinstance(key, str) or not _KEY.fullmatch(key):
                raise _refused(
                    f"{where}: {key!r} is not a field name as OpenAI's reference spells it."
                )
            if key == "status" and (not isinstance(item, str) or not _WORD.fullmatch(item)):
                raise _refused(f"{where}.status must be one of OpenAI's words, not {item!r}.")
            if key in BUDGET_KEYS and (
                not isinstance(item, int) or isinstance(item, bool) or item < MICROS
            ):
                raise _refused(
                    f"{where}.{key} is whole micros of at least {MICROS:,} (1.00 of the "
                    f"currency), not {item!r}."
                )
            canonical(item, f"{where}.{key}")
    elif isinstance(value, list):
        for n, item in enumerate(value):
            canonical(item, f"{where}[{n}]")


def risks_of(
    operation: Operation, shape: Shape, body: Mapping[str, Any], raises: Sequence[str] = ()
) -> list[str]:
    """Why a call is high risk, in words the person reads, each naming the fields; none for a
    normal one. High: any change not on the reviewed routine list, and a routine one that sets a
    key not on BENIGN (the net, naming the fields); an archive or an activation; anything set to
    (or created) active, or to any status but paused; a create with a budget; a spend limit
    outside a campaign; any bid, multiplier or bidding strategy; where clicks go; targeting or
    audiences; a start or end time; a budget raise (`raises`, judged against the budget as it is
    by the caller)."""
    found: list[str] = []
    unknown = unreviewed(body, BENIGN) if operation.kind != "read" else []
    fields = ""
    if unknown:
        more = f" and {len(unknown) - NAMED_PLACES} more" if len(unknown) > NAMED_PLACES else ""
        fields = f" (fields: {', '.join(unknown[:NAMED_PLACES])}{more})"
    if shape.risk_reason:
        found.append(f"{operation.name}: {shape.risk_reason}.")
    elif operation.kind != "read" and not shape.routine:
        found.append(f"{operation.name} is {NOT_ROUTINE}{fields}: {UNREVIEWED}")
    for why, places in _risky_places(operation, body).items():
        found.append(_reason(places, why))
    found += raises
    if shape.routine and unknown:
        found.append(f"{NOT_ROUTINE[0].upper()}{NOT_ROUTINE[1:]}{fields}: {UNREVIEWED}")
    return list(dict.fromkeys(found))


def _risky_places(operation: Operation, body: Mapping[str, Any]) -> dict[str, list[str]]:
    places: dict[str, list[str]] = {}

    def add(why: str, place: str) -> None:
        places.setdefault(why, []).append(place)

    for place, key, value in _walk(body, ""):
        if key == "status":
            if value == "active":
                add(ACTIVATES, place)
            elif value == "archived":
                add(REMOVES, place)
            elif value != "paused":
                add(OTHER_STATUS, place)
        elif key == "budget" and operation.name == "CreateCampaign":
            add(CREATES_BUDGET, place)
        elif key in BUDGET_KEYS and operation.name not in _BUDGET_OPERATIONS:
            add(BUDGET_ELSEWHERE, place)
        elif _BID.search(key):
            add(CHANGES_BID, place)
        elif key in _DATES:
            add(DATES, place)
        elif _REDIRECT.search(key):
            add(REDIRECTS, place)
        elif _TARGETING.search(key):
            add(WIDENS, place)
    return places


def _reason(places: list[str], why: str) -> str:
    named = ", ".join(places[:NAMED_PLACES])
    more = f" and {len(places) - NAMED_PLACES} more" if len(places) > NAMED_PLACES else ""
    return f"{named}{more}: {why}"


def _walk(value: Any, place: str) -> Iterator[tuple[str, str, Any]]:
    """(Place, key, value) of every field at any depth: `creative.target_url`."""
    if isinstance(value, Mapping):
        for key, item in value.items():
            here = f"{place}.{key}" if place else str(key)
            yield here, str(key), item
            yield from _walk(item, here)
    elif isinstance(value, list):
        for n, item in enumerate(value):
            yield from _walk(item, f"{place}[{n}]")


# Keys no answer returns, at any depth (kit.surface.redact): secrets and keys; signed addresses;
# the connected user's and the company's names (/me display_name, the account's legal_name); the
# actor of an audit log entry; a conversion event's identifiers and payload (the pixel it came
# from, the event's own JSON with whatever the advertiser sent, its user agent); people's contact
# data. Unambiguous words match in any case.
HIDDEN = re.compile(
    r"(?i:secret|token|password|passwd|credential|api_?key|signature|signing|display_name"
    r"|legal_name|actor_id|event_data_json|data_source_id|user_agent|e-?mail|phone(?!_verif)"
    r"|hashed|screenshot_url|changes)"
)
# A text value that is a signed address (a key not named above): replaced, never returned.
SIGNED = re.compile(
    r"(?:&amp;|[?&;])(?:sig|signature|token|access_token|x-amz-signature|x-goog-signature"
    r"|x-amz-credential|expires)=",
    re.IGNORECASE,
)
SIGNED_TEXT = "(a signed address, not shown)"


def readable(operation: Operation, answer: Mapping[str, Any]) -> dict[str, Any]:
    """A read's answer as the AI client gets it: no HIDDEN key and no signed address at any
    depth, and not the ad account's `name` (the company's legal name again; `account_name` is
    the account's own)."""
    if operation.name == "GetAdAccount":
        answer = {k: v for k, v in answer.items() if k != "name"}
    cleaned: dict[str, Any] = _clean(redact(answer, HIDDEN))
    return cleaned


def answered(answer: Any) -> Any:
    """OpenAI's answer to a change as its notes keep it: no HIDDEN key, no signed address."""
    return _clean(redact(answer, HIDDEN))


def _clean(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {k: _clean(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_clean(item) for item in value]
    if isinstance(value, str) and SIGNED.search(value):
        return SIGNED_TEXT
    return value


class ApiReadParams(Params):
    operation: str = Field(
        pattern=_NAME,
        description="A read's name from list_operations (kind read), such as ListCampaigns, "
        "GetCampaign or GetAdAccountInsights.",
    )
    ids: dict[str, str] = Field(
        default_factory=dict,
        description="The ids the operation's path names, such as {campaign_id: cmpn_...}.",
    )
    query: dict[str, Any] = Field(
        default_factory=dict,
        description="The query as OpenAI's reference shows it (the doc link of list_operations): "
        "a list for a name that takes several values, an object for a time range.",
    )
    body: dict[str, Any] = Field(
        default_factory=dict,
        description="For the two questions sent as POST (PostConversionInsights, "
        "QueryProductFeedProducts): the request's fields.",
    )


class ApiRead(_Scoped, Read[ApiReadParams]):
    """Runs any read ChatGPT Ads' API has (list_operations, kind read): campaigns, ad groups, ads,
    every insights report, conversion settings and pixels, custom audiences (list only), product
    feeds, geo lookup, a landing page's crawl, the ad account and its spend limits (read only) and
    audit logs. It never changes anything. The call stays in this ad account. Left out of the
    answer: GetAdAccount's `name`, the keys `display_name` and `legal_name`, conversion events'
    identifiers and payloads, the actor of an audit log entry, keys and signed addresses. Other
    columns with the company's name (`ad_account_name` in insights) are not hidden. Performance
    numbers for a table come from run_report."""

    name = "api_read"
    title = "Read anything in ChatGPT Ads' API"
    params = ApiReadParams

    def run(self, settings: Mapping[str, str], params: ApiReadParams, ctx: Ctx) -> Any:
        operation, shape = _operation(params.operation)
        if operation.kind != "read":
            raise _refused(
                f"{operation.name} changes the ad account, so api_read never sends it: preview it "
                "with preview_change, action api_call (Editing)."
            )
        if params.body and operation.method == "GET":
            raise _refused(f"{operation.name} takes no body: its question is the query.")
        path = resolved(operation, params.ids)
        query = queried(operation, shape, params.query)
        body = scoped(operation, shape, params.body) if operation.method == "POST" else None
        self._account(settings, ctx)
        answer = self._source._call(ctx, operation.method, path, query, body, refusal=read_error)
        return readable(operation, answer)


class ApiCallParams(Params):
    operation: str = Field(
        pattern=_NAME,
        description="An operation's name from list_operations (kind create, update or delete), "
        "such as CreateCampaign, UpdateAdGroup or PauseAd.",
    )
    ids: dict[str, str] = Field(
        default_factory=dict,
        description="The ids the operation's path names, such as {campaign_id: cmpn_...}.",
    )
    body: dict[str, Any] = Field(
        default_factory=dict,
        description="The request's fields as OpenAI's reference shows them (the doc link of "
        "list_operations). A budget is whole micros (1,000,000 is 1.00).",
    )


class ApiCall(_OpenaiAction[ApiCallParams]):
    """Makes any change ChatGPT Ads' API has (list_operations, kind create, update or delete):
    create, update, pause, turn on or archive campaigns, ad groups and ads, preview an ad, upload
    an image, and manage product feeds, pixels and conversion event settings. OpenAI has no
    validate-only mode: the preview shows the request, and OpenAI checks it only when it is
    applied, once. A create is made paused unless the body says otherwise, and carries an
    Idempotency-Key. Normal only for a routine change (pausing, names, ad text, a campaign's
    budget lowered, a feed's settings, pixels and event settings: list_operations shows every
    other change as high risk) that sets only reviewed fields. High risk, so ask the user and
    confirm: every other change, and any field not on the reviewed list; an archive; anything set
    or created active (or any status but paused); a create with a budget (a campaign always has
    one); a budget raise (at most double the budget as it is now, daily and lifetime each); any
    bid, bid multiplier or bidding strategy; where clicks go (target URLs, landing pages, query
    string templates); targeting; start and end times. The call stays in this ad account. Keys,
    account creation, pausing or rebranding the account, its spend limits, leads, audience
    members, partner uploads and a feed's SFTP access are never offered."""

    name = "api_call"
    title = "Make any change in ChatGPT Ads' API"
    params = ApiCallParams

    def plan(self, settings: Mapping[str, str], params: ApiCallParams, ctx: Ctx) -> Planned:
        operation, shape = _operation(params.operation)
        if operation.kind == "read":
            raise _refused(f"{operation.name} only reads: run it with api_read (run_read).")
        path = resolved(operation, params.ids)
        body = scoped(operation, shape, params.body)
        notes = [PREVIEW_NOTE]
        if operation.kind == "create" and "status" in shape.body and "status" not in body:
            body["status"] = "paused"
            notes.append("No status given, so it is created paused.")
        lines: list[Line] = []
        raises: list[str] = []
        state: Any = None
        currency = str(self._account(settings, ctx).get("currency_code") or "")
        if operation.name in _BUDGET_OPERATIONS and "budget" in body:
            lines, extra, raises, state = self._budget(settings, operation, path, body, ctx)
            notes += extra
        for key, value in body.items():
            if key != "budget" or operation.name not in _BUDGET_OPERATIONS:
                lines.append(
                    Line(what=key, before="", after=_cut(in_units(value, currency), ITEM_CHARS))
                )
        if not lines:
            lines.append(Line(what="Request", before="", after="(no body)"))
        planned = Planned(
            change=Change(
                summary=f"{operation.name}: {operation.summary}",
                lines=lines,
                notes=[*notes, *([f"Reference: {operation.doc}"] if operation.doc else [])],
            ),
            requests=[[operation.method, path, body or None]],
            state=state,
        )
        reasons = risks_of(operation, shape, body, raises)
        return risky(planned, *reasons) if reasons else planned

    def apply(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> Change:
        """Sends the request once. A refusal is a refusal; otherwise the change was made, and
        OpenAI's answer (without its HIDDEN keys) is in the notes."""
        (answer,) = self._send(settings, planned, ctx, creates=CREATES)
        change = planned.change
        if not answer:
            return change
        return change.model_copy(
            update={
                "notes": [
                    *change.notes,
                    "ChatGPT Ads answered: " + _cut(answered(answer), ANSWER_CHARS),
                ]
            }
        )

    def _budget(
        self,
        settings: Mapping[str, str],
        operation: Operation,
        path: str,
        body: dict[str, Any],
        ctx: Ctx,
    ) -> tuple[list[Line], list[str], list[str], Any]:
        """The campaign's budget in the body judged against the one it has now (read first; at
        most double, each limit). An update keeps the limits it doesn't change in the request,
        so no spec's reading of a partial budget can drop one. A create has none to compare."""
        asked = body["budget"]
        if not isinstance(asked, dict) or not asked or set(asked) - BUDGET_KEYS:
            raise _refused(
                f"budget takes {', '.join(sorted(BUDGET_KEYS))}, whole micros (1,000,000 is 1.00)."
            )
        if operation.name == "CreateCampaign":
            currency = str(self._account(settings, ctx).get("currency_code") or "")
            shown = _cut(in_units(asked, currency), ITEM_CHARS)
            return [Line(what="budget", before="", after=shown)], [], [], None
        campaign = self._item(settings, ctx, path, "There is no such campaign in this ad account.")
        named = f"campaign {campaign.get('name') or path.rsplit('/', 1)[-1]}"
        currency = str(self._account(settings, ctx).get("currency_code") or "")
        current = read_limits(campaign)
        sent = {k: v for k, v in current.items() if v is not None}
        lines, raised = [], False
        for key in sorted(asked):
            before = current.get(key)
            if before == asked[key]:
                raise _refused(f"The {named}'s {key} is already {_units(before, currency)}.")
            what = key.removesuffix("_spend_limit_micros") + " budget"
            raised |= judge_budget(before, asked[key], named, currency, what)
            if before is None and any(v is not None for v in current.values()):
                raised = True  # a limit the campaign has not got, set beside another one
            sent[key] = asked[key]
            lines.append(
                Line(
                    what=f"{key} of the {named}",
                    before=_units(before, currency) if before is not None else "none",
                    after=_units(asked[key], currency),
                )
            )
        body["budget"] = sent
        notes = [RAISE_NOTE] if raised else []
        state = {"before": {k: current.get(k) for k in sorted(BUDGET_KEYS)}}
        return lines, notes, ([RAISE_RISK] if raised else []), state


def _units(micros: Any, currency: str) -> str:
    """A budget limit in the account's currency (`65.00 PLN`); without a known currency, units
    with the word micros (`65.00 (from 65000000 micros)`)."""
    if not isinstance(micros, int) or isinstance(micros, bool):
        return str(micros)
    if currency:
        return money(micros, currency)
    return f"{money(micros, '')} (from {micros} micros)"


def in_units(value: Any, currency: str) -> Any:
    """The value with every budget limit (any depth) shown in currency units, for the preview
    only: the request keeps the micros."""
    if isinstance(value, Mapping):
        return {
            k: _units(v, currency) if k in BUDGET_KEYS else in_units(v, currency)
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [in_units(v, currency) for v in value]
    return value


def _cut(value: Any, chars: int) -> str:
    text = value if isinstance(value, str) else json.dumps(value, separators=(",", ":"))
    return text if len(text) <= chars else text[: chars - 1] + "…"
