"""LinkedIn Ads' whole API for AI clients (docs/mcp.md, section 11, "The whole API"; owner,
2026-11-27): `api_read` runs any read the registry has (Reporting), `api_call` any operation that
creates, updates or deletes (Editing), and `list_operations` lists them. The registry is data,
`api_surface.json`, written and reviewed by hand from LinkedIn's Marketing API pages on
learn.microsoft.com (version 202611): LinkedIn publishes no machine-readable description of it,
and the third-party OpenAPI mirror is partial and unversioned, so none is generated from. What is
never offered is in its `denied`, with the reason, and `load()` checks the registry against the
deny patterns again. Any name, path, query name or body field the registry does not list is
refused (fail closed), never passed on.

Scope: the client names an operation, its ids and its query or body, never a path, URL or header.
The granted ad account is put into the path, the query or the body by this module; every string
of the query, the body and the ids, at any depth, that names an ad account (a URN, encoded or
not) must be the granted one; a person or member URN is refused; a campaign, campaign group,
creative or brand lift test the call names is proved to belong to the ad account (read from it)
before the call is sent; a read of an item by an id that no path ties to the account has its
answer checked to name no other ad account. An id is digits (a creative's may be its URN).

Rest.li (LinkedIn's protocol 2.0): a value is encoded as Rest.li writes it (`List(...)`, objects
as `(key:value)`, reserved characters escaped), a finder's name is the registry's, a partial
update is `POST` with `X-RestLi-Method: PARTIAL_UPDATE` and `{"patch": {"$set": {...},
"$delete": [...]}}`, a delete is `DELETE` (a campaign group, campaign or creative only while DRAFT;
a saved audience template delete is always high risk), a create answers 201 with the new id in
the `x-restli-id` header.

Risk fails closed (as Microsoft's and ChatGPT Ads', security review rounds 3 and 4, 2026-11-27):
a change is normal only when its operation is on the registry's reviewed routine list
(`"routine": true`), every key it sets at any depth is on BENIGN below, and no classifier fires;
anything else is high risk and says which fields are not on the list. The classifiers name the
precise reason: ACTIVE, a status that removes (archive, pending deletion, cancel), a budget
raise, a bid or optimization goal, pacing, the LinkedIn Audience Network or audience expansion,
targeting, where clicks go, a removed setting (`$delete`) and a schedule extension. A create
that sets a budget is high risk (nothing caps it, and turning it on later shows the budget).
A create without a status is made DRAFT. High risk relies on the AI client asking the user and
setting confirmed=true; the server cannot verify that the user was asked.

Every answer (a read's, and LinkedIn's answer kept in an applied change's notes) goes through
`kit.surface.redact` with HIDDEN, and its text through `_clean`: person URNs, e-mail addresses
and signed addresses are replaced.

State: built 2026-11-27. Run live on 2026-11-28 (the test ad account, Development tier app): a
campaign group and a campaign created (201 with `x-restli-id`), partially updated
(`PARTIAL_UPDATE`) and deleted as DRAFT. Not run live: creatives, ACTIVE, budgets, the reads'
finders; their shapes come from LinkedIn's pages, and the tests use a hand-written fake. LinkedIn
has no validate-only mode and no change history: the preview is the request and what was read,
checked by LinkedIn only when applied, and a budget raise is judged against the budget as it is now
(at most double, as set_daily_budget: `judge_amount`)."""

import json
import re
import urllib.parse
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

from pydantic import Field

from pipelinica.connectors.base import Ctx
from pipelinica.connectors.kit.actions import Change, Line, Params, Planned, risky
from pipelinica.connectors.kit.reads import Read
from pipelinica.connectors.kit.surface import (
    Operation,
    Surface,
    reaches_other_accounts,
    redact,
    segment,
    unreviewed,
)
from pipelinica.connectors.linkedin_ads._actions import (
    _CREATIVE,
    ACCOUNT,
    CLEAN_AMOUNT,
    PREVIEW_NOTE,
    RAISE_NOTE,
    RAISE_RISK,
    REST,
    _LinkedinAction,
    _refused,
    _Scoped,
    amount_of,
    budget_lines,
    budget_of,
    creative_id,
    encoded_urn,
    judge_amount,
    named,
)
from pipelinica.connectors.linkedin_ads._errors import clean as _clean
from pipelinica.connectors.linkedin_ads._errors import read_error

SURFACE_FILE = Path(__file__).with_name("api_surface.json")
_NAME = r"^[A-Z][A-Za-z0-9]{1,99}$"
_PATH = re.compile(r"^/[A-Za-z0-9/{}]+$")
_PATH_ID = re.compile(r"\{(\w+)\}")
_WORD = re.compile(r"^[A-Z_]{1,30}$")
_QUERY_WORD = re.compile(r"^[A-Za-z0-9_.]{1,80}$")
_CURRENCY = re.compile(r"^[A-Z]{3}$")
SCOPES = frozenset({"path", "query", "body", "answer", "owned", "none"})
# The generator-less policy (a test keeps the registry inside it): a path that matches is never
# offered; adAccountUsers is the one read-only exception (READ_ONLY_PATHS).
DENIED_PATHS = re.compile(
    r"^/adAccounts$|^/adAccountUsers|/organization|/dmp|/conversionEvents|/leadFormResponses"
    r"|/leadNotifications|/oauth|/accessToken|/introspect|/fundingSources|/billing|/invoice"
    r"|/agency|/partner|/brandAgency|/accessControl|/memberAuthorizations|/organizationAcls"
    r"|^/adAccounts/\{account\}$",
    re.IGNORECASE,
)
READ_ONLY_PATHS = re.compile(r"^/adAccounts/\{account\}$|^/adAccountUsers")
# A request body as compact JSON; far above any real request.
MAX_BODY_CHARS = 200_000
# A query as the Rest.li text sent, and the values of one list, and the nesting of one value.
MAX_QUERY_CHARS = 8000
MAX_QUERY_ITEMS = 50
MAX_DEPTH = 10
MAX_PAGE = 1000
# Items of a change shown one by one in the preview, and the characters of each.
ITEM_CHARS = 300
# The answer of an applied change kept in its notes.
ANSWER_CHARS = 2000
# Places a risk reason names before "and N more".
NAMED_PLACES = 10
# Items a call may name that are proved to belong to the ad account (one read each).
MAX_PROOFS = 10

# The keys a routine change may set (reviewed 2026-11-27): names, ids, the status (judged by its
# classifier) and the budget's and the schedule's keys (a raise and an extension are judged by
# theirs). Not here, so high risk: unitCost, costType and the optimization goal, pacing, the
# audience network, targetingCriteria, a creative's content or call to action, any URL.
_BENIGN_KEYS = (
    "name status intendedstatus patch $set $delete account campaign campaigngroup type "
    "objectivetype country language "
    "dailybudget totalbudget amount currencycode runschedule start end allowedcampaigntypes"
)
BENIGN = frozenset(_BENIGN_KEYS.split())
# `format` (a campaign's or creative's format) is reviewed on a create only: an update that changes
# it is not on the list, so high risk. `locale` and `politicalIntent` are never on it.
_CREATE_BENIGN = BENIGN | {"format"}
_BID = re.compile(r"(?i)unitcost|bid|costtype|optimizationtarget|optimizationpreference|pacing")
_NETWORK = re.compile(r"(?i)offsite|audiencenetwork|audienceexpansion")
_TARGETING = re.compile(r"(?i)targeting|audience|segment")
_REDIRECT = re.compile(r"(?i)landingpage|url|uri|destination|redirect|privacy|link")
_STATUS_KEYS = frozenset({"status", "intendedStatus"})
MOVES_GROUP = (
    "it moves the item to another campaign group, which can turn serving on (a campaign serves "
    "with its group's status) and puts it under that group's budget."
)
ACTIVATES = "it sets something ACTIVE (or creates it ACTIVE), so it can serve and spend money."
REMOVES = (
    "it archives, cancels, completes or starts the deletion of something, which can't be undone."
)
CHANGES_BID = (
    "it changes a bid, a cost type, the optimization goal or the pacing (high risk whatever the "
    "amount), which can make the account spend faster."
)
NETWORK = (
    "it changes delivery outside LinkedIn (the LinkedIn Audience Network) or audience "
    "expansion, which can widen where and to whom ads show."
)
WIDENS = "it adds or changes targeting or audiences, which can widen who sees the ads."
REDIRECTS = (
    "it changes where clicks go (a URL, a destination or a privacy link), which can send every "
    "click through another address."
)
DELETES = "it removes a setting ($delete), such as a budget limit or an end date."
EXTENDS = (
    "it extends the schedule (a later end date, or none), which lets a campaign serve and "
    "spend longer."
)
CREATES_BUDGET = (
    "it creates something with a budget, and no limit is checked on a new budget (a later "
    "ACTIVE shows it), so the user confirms the amount."
)
UNREVIEWED = (
    "it may spend money, serve ads, send clicks elsewhere or share data in a way no check here "
    "reads, so the user confirms it."
)
NOT_ROUTINE = "not on the reviewed list of routine changes"
_ACCOUNT_URN = re.compile(r"(?i)urn(?::|%3A)li(?::|%3A)\w*account\w*(?::|%3A)(\w+)")
_PERSON_URN = re.compile(r"(?i)urn(?::|%3A)li(?::|%3A)(?:person|member|email|fsd_profile)\w*")
_OWNED_URN = re.compile(
    r"(?i)urn(?::|%3A)li(?::|%3A)(sponsoredCampaignGroup|sponsoredCampaign|sponsoredCreative"
    r"|adLiftTest)(?::|%3A)(\w+)"
)
_UNSCOPED_URN = re.compile(
    r"(?i)urn(?::|%3A)li(?::|%3A)(?:adSegment|adTargetTemplate|dmpSegment)(?::|%3A)\w+"
)
_LIFT_TEST_URN = re.compile(r"urn:li:adLiftTest:\d+")
_ACCOUNT_KEY = re.compile(
    r"(?i)^(?:account|accounts|adAccount|dscAdAccount|sponsoredAccount|accountCriteria)$"
)
_CANONICAL_TYPES = {
    "sponsoredcampaigngroup": "sponsoredCampaignGroup",
    "sponsoredcampaign": "sponsoredCampaign",
    "sponsoredcreative": "sponsoredCreative",
    "adlifttest": "adLiftTest",
}


@dataclass(frozen=True)
class Shape:
    """What the registry adds to an operation for LinkedIn: where the ad account goes (`scope`),
    the Rest.li header, finder and action, the query names (and which take a list or a projection),
    what this module injects into the query, the body's fields and, for a partial update, the
    fields `$set` and `$delete` take, and its risk reason."""

    scope: str
    restli: str = ""
    finder: str = ""
    action: str = ""
    query: tuple[str, ...] = ()
    arrays: tuple[str, ...] = ()
    projections: tuple[str, ...] = ()
    inject: Mapping[str, str] | None = None
    body: tuple[str, ...] = ()
    set: tuple[str, ...] = ()
    body_account: str = ""
    current: str = ""
    status_key: str = ""
    draft_only: bool = False
    proof: str = ""
    answer_account: bool = False
    risk_reason: str = ""
    # On the reviewed list of routine changes: normal when it sets only BENIGN keys.
    routine: bool = False


def load(path: Path = SURFACE_FILE) -> tuple[Surface, dict[str, Shape]]:
    """The registry, checked: every path is a plain path whose ids are known; no path the deny
    patterns find; a read-only path only reads; a read is a GET; a create is a POST; an update is a
    PARTIAL_UPDATE; a delete is a DELETE of a DRAFT; every scope is one this module guards; a
    routine change is a create, an update or a draft delete with no risk floor; every other change
    is high risk."""
    data = json.loads(path.read_text())
    operations, shapes = [], {}
    for entry in data["operations"]:
        name, kind = entry["name"], entry["kind"]
        method, where = entry["method"], entry["path"]
        if not re.fullmatch(_NAME, name) or not _PATH.fullmatch(where) or ".." in where:
            raise ValueError(f"{name}: not a name or not a path: {where!r}")
        if DENIED_PATHS.search(where) and not (READ_ONLY_PATHS.search(where) and kind == "read"):
            raise ValueError(f"{name}: its path says it is never offered (denied): {where!r}")
        scope = entry["scope"]
        if scope not in SCOPES:
            raise ValueError(f"{name}: unknown scope {scope!r}")
        if scope == "path" and "{account}" not in where:
            raise ValueError(f"{name}: a path scope names the ad account in the path")
        if scope == "body" and not entry.get("body_account"):
            raise ValueError(f"{name}: a body scope injects the ad account into the body")
        if scope == "query" and not entry.get("inject"):
            raise ValueError(f"{name}: a query scope injects the ad account into the query")
        if scope == "answer" and not entry.get("answer_account"):
            raise ValueError(f"{name}: an answer scope checks the answer")
        if scope == "owned" and not (entry.get("proof") or entry.get("arrays")):
            raise ValueError(f"{name}: an owned scope proves the id or the URNs it names")
        if READ_ONLY_PATHS.search(where) and kind != "read":
            raise ValueError(f"{name}: a read-only path only reads: {where!r}")
        expected = {"read": "GET", "create": "POST", "update": "POST", "delete": "DELETE"}
        if kind not in expected or method != expected[kind]:
            raise ValueError(f"{name}: a {kind} is a {expected.get(kind)}")
        if kind == "update" and entry.get("restli") != "PARTIAL_UPDATE":
            raise ValueError(f"{name}: an update is a partial update")
        if kind == "delete" and entry.get("draft_only") is not True and entry.get("routine"):
            raise ValueError(f"{name}: a delete on the routine list is of a DRAFT only")
        if kind in ("update", "delete") and not entry.get("current"):
            raise ValueError(f"{name}: an update or a delete reads the item first")
        known = {"account", "campaign", "group", "creative", "rule", "template", "test"}
        known |= {"experiment", "form"}
        if set(_PATH_ID.findall(where)) - known:
            raise ValueError(f"{name}: unknown id in {where!r}")
        routine = entry.get("routine") is True
        if routine and kind == "read":
            raise ValueError(f"{name}: a read has no routine list")
        risk: Literal["normal", "high"] = "high" if kind != "read" and not routine else "normal"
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
            scope=scope,
            restli=entry.get("restli", ""),
            finder=entry.get("finder", ""),
            action=entry.get("action", ""),
            query=tuple(entry["query"]),
            arrays=tuple(entry["arrays"]),
            projections=tuple(entry["projections"]),
            inject=dict(entry["inject"]),
            body=tuple(entry["body"]),
            set=tuple(entry["set"]),
            body_account=entry.get("body_account", ""),
            current=entry.get("current", ""),
            status_key=entry.get("status_key", ""),
            draft_only=entry.get("draft_only") is True,
            proof=entry.get("proof", ""),
            answer_account=entry.get("answer_account") is True,
            risk_reason=entry.get("risk_reason", ""),
            routine=routine,
        )
    return Surface(tuple(operations), denied=dict(data["denied"])), shapes


SURFACE, SHAPES = load()


def _operation(name: str) -> tuple[Operation, Shape]:
    segment(name)  # a name, never a path: it only picks an entry of the registry
    found = SURFACE.get(name)
    if found is None:
        why = SURFACE.denied.get(name)
        if why:
            raise _refused(f"{name} is never offered to AI clients: {why}.")
        raise _refused(f"LinkedIn Ads has no operation {name!r} here: list_operations lists them.")
    return found, SHAPES[name]


# Rest.li ----------------------------------------------------------------------------------


def restli(value: Any, depth: int = 0) -> str:
    """`value` as Rest.li 2.0 writes it in a query: a list `List(a,b)`, an object `(k:v,k:v)`,
    text with every reserved character escaped (a URN's colons too)."""
    if depth > MAX_DEPTH:
        raise _refused("A query value is nested too deep.")
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if value != value or value in (float("inf"), float("-inf")):
            raise _refused("A query number must be finite.")
        return urllib.parse.quote(repr(value), safe="")  # 1e+20 -> 1e%2B20
    if isinstance(value, str):
        if len(value) > 2000:
            raise _refused("A query text is too long.")
        return urllib.parse.quote(value, safe="")
    if isinstance(value, list | tuple):
        if len(value) > MAX_QUERY_ITEMS:
            raise _refused(f"A list in a query has at most {MAX_QUERY_ITEMS} values.")
        return "List(" + ",".join(restli(v, depth + 1) for v in value) + ")"
    if isinstance(value, Mapping):
        if len(value) > MAX_QUERY_ITEMS:
            raise _refused(f"An object in a query has at most {MAX_QUERY_ITEMS} keys.")
        parts = []
        for key, item in value.items():
            if not isinstance(key, str):
                raise _refused(f"{key!r} is not a field name.")
            parts.append(f"{urllib.parse.quote(key, safe='')}:{restli(item, depth + 1)}")
        return "(" + ",".join(parts) + ")"
    raise _refused(f"{value!r} is not text, a number, a list or an object.")


def account_urn(granted: str) -> str:
    return f"urn:li:sponsoredAccount:{granted}"


def resolved(operation: Operation, ids: Mapping[str, str], granted: str) -> str:
    """The operation's path with the granted ad account and the ids put in: exactly the ids the
    template names besides the account (never `account`), each digits (a creative's may be its
    URN, put in encoded)."""
    wanted = [w for w in _PATH_ID.findall(operation.path) if w != "account"]
    if sorted(ids) != sorted(wanted):
        takes = ", ".join(wanted) or "no ids"
        raise _refused(f"{operation.name} takes these ids: {takes} (ids: {sorted(ids)}).")
    path = operation.path.replace("{account}", granted)
    for key, value in ids.items():
        pattern = _CREATIVE if key == "creative" else ACCOUNT
        if not isinstance(value, str) or not re.fullmatch(pattern, value):
            raise _refused(
                f"ids.{key} is an id of digits (a creative's may be its URN): {value!r}."
            )
        text = (
            encoded_urn("sponsoredCreative", creative_id(value))
            if key == "creative"
            else segment(value)
        )
        path = path.replace("{" + key + "}", text)
    return path


def queried(
    operation: Operation, shape: Shape, query: Mapping[str, Any], granted: str
) -> list[tuple[str, str]]:
    """The query as LinkedIn takes it, already Rest.li encoded: the finder, what this module
    injects (the granted ad account), then the client's, only the operation's own names."""
    unknown = sorted(set(query) - set(shape.query))
    if unknown:
        takes = ", ".join(shape.query) or "no query"
        raise _refused(f"{operation.name} has no query {', '.join(unknown)}. It takes: {takes}.")
    urn = account_urn(granted)
    sent: list[tuple[str, str]] = []
    if shape.finder:
        sent.append(("q", shape.finder))
    for name, form in (shape.inject or {}).items():
        if form == "urn":
            sent.append((name, restli(urn)))
        elif form == "list":
            sent.append((name, restli([urn])))
        elif form == "owner":
            sent.append((name, restli({"sponsoredAccount": urn})))
        elif form == "account_object":
            sent.append((name, restli({"account": urn})))
        elif form == "criteria":
            asked = query.get("search") or {}
            if not isinstance(asked, Mapping):
                raise _refused("query.search is an object, such as {campaignCriteria: {...}}.")
            criteria = dict(asked)
            criteria["accountCriteria"] = {"values": [urn]}
            sent.append((name, restli(criteria)))
        else:  # pragma: no cover - the registry's forms are the ones above
            raise _refused(f"{operation.name}: unknown injection {form!r}.")
    for name, value in query.items():
        if name in (shape.inject or {}):
            if (shape.inject or {})[name] == "criteria":
                continue  # merged above
            raise _refused(f"query.{name} is set by this tool, not the client.")
        sent.append((name, _query_value(operation, shape, name, value)))
    if sum(len(n) + len(v) + 2 for n, v in sent) > MAX_QUERY_CHARS:
        raise _refused("The query is too long for one call.")
    return sent


def _query_value(operation: Operation, shape: Shape, name: str, value: Any) -> str:
    if name in shape.projections:
        names = value if isinstance(value, list) else [value]
        if not names or len(names) > 60:
            raise _refused(f"query.{name} is a list of at most 60 field names.")
        for each in names:
            if not isinstance(each, str) or not _QUERY_WORD.fullmatch(each):
                raise _refused(f"query.{name}: {each!r} is not a field name.")
        return ",".join(names)
    if name in ("pageSize", "count") and (
        not isinstance(value, int) or isinstance(value, bool) or not 1 <= value <= MAX_PAGE
    ):
        raise _refused(f"query.{name} is a whole number from 1 to {MAX_PAGE}.")
    if isinstance(value, list | tuple) and name not in shape.arrays:
        raise _refused(f"query.{name} takes one value, not a list.")
    if name in shape.arrays and not isinstance(value, list | tuple):
        value = [value]
    if shape.scope == "owned" and name in shape.arrays:
        for each in value:
            if not isinstance(each, str) or not _LIFT_TEST_URN.fullmatch(each):
                raise _refused(
                    f"query.{name}: {str(each)[:40]!r} is not a brand lift test's URN "
                    "(urn:li:adLiftTest: and its number)."
                )
    return restli(value)


# Scope ------------------------------------------------------------------------------------


def _strings(value: Any) -> Iterator[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, Mapping):
        for key, item in value.items():
            yield str(key)
            yield from _strings(item)
    elif isinstance(value, list | tuple):
        for item in value:
            yield from _strings(item)


def check_scope(value: Any, granted: str) -> None:
    """Refuses what names another ad account or a person: a URN (encoded or not) of any ad
    account but the granted one, at any depth, in a key or a value; a key that names an ad
    account (`account`, `accounts`, `dscAdAccount`, ...) with a value that is not the granted
    URN; a person or member URN."""
    for text in _strings(value):
        if _PERSON_URN.search(text):
            raise _refused(
                f"{text[:40]!r} names a person: person URNs are never passed here, a call stays in "
                "this ad account."
            )
    other = reaches_other_accounts(value, _ACCOUNT_URN, granted)
    if other:
        raise _refused(
            f"{other[0][:60]!r} names another ad account: a call here stays in this ad account."
        )
    for key, named_value in _by_key(value):
        for each in _leaves(named_value):
            match = _ACCOUNT_URN.search(each)
            if match is None or match.group(1) != granted:
                raise _refused(
                    f"{key} {each[:40]!r} is not this ad account's URN: a call here stays in "
                    "this ad account."
                )


def _leaves(value: Any) -> Iterator[str]:
    """The text values of `value` at any depth (not the keys of objects)."""
    if isinstance(value, str):
        yield value
    elif isinstance(value, Mapping):
        for item in value.values():
            yield from _leaves(item)
    elif isinstance(value, list | tuple):
        for item in value:
            yield from _leaves(item)


def _by_key(value: Any) -> Iterator[tuple[str, Any]]:
    if isinstance(value, Mapping):
        for key, item in value.items():
            if _ACCOUNT_KEY.fullmatch(str(key)):
                yield str(key), item
            yield from _by_key(item)
    elif isinstance(value, list | tuple):
        for item in value:
            yield from _by_key(item)


def _no_account_owned(*values: Any) -> None:
    """Refuses a URN of an object an ad account owns whose URN names no ad account (a matched
    audience, a targeting template) in a read the ad account does not scope: it would be sent
    with the connection's token, which may reach other ad accounts."""
    for text in _strings(values):
        found = _UNSCOPED_URN.search(text)
        if found:
            raise _refused(
                f"{found.group(0)[:60]!r} belongs to an ad account that this read cannot "
                "check, so it is not sent."
            )


def named_items(*values: Any) -> list[tuple[str, str]]:
    """The campaigns, campaign groups, creatives and brand lift tests the strings of `values`
    name, as (kind, id), each once."""
    found: dict[tuple[str, str], None] = {}
    for value in values:
        for text in _strings(value):
            for match in _OWNED_URN.finditer(text):
                found[(_CANONICAL_TYPES[match.group(1).casefold()], match.group(2))] = None
    return list(found)


def account_of(answer: Any, granted: str) -> None:
    """Refuses an answer that names another ad account, or none: an item an id picks that no
    path ties to the ad account is shown only when LinkedIn says it is the granted one's."""
    ids = {m.group(1) for text in _strings(answer) for m in _ACCOUNT_URN.finditer(text)}
    if ids == {granted}:
        return
    if not ids and isinstance(answer, Mapping) and answer.get("elements") == []:
        return
    if ids - {granted}:
        raise _refused("LinkedIn's answer is about another ad account, so it is not shown.")
    raise _refused(
        "LinkedIn's answer does not say which ad account the item belongs to, so it is not shown "
        "or changed here."
    )


class _Proving(_Scoped):
    """The reads that prove an item is the granted ad account's, before a call names it."""

    def _prove(
        self, settings: Mapping[str, str], ctx: Ctx, items: Sequence[tuple[str, str]]
    ) -> None:
        granted = self._granted(settings)
        if len(items) > MAX_PROOFS:
            raise _refused(f"A call names at most {MAX_PROOFS} campaigns, groups or creatives.")
        for kind, ident in items:
            gone = f"{ident} is not a {kind} of this ad account: a call here stays in it."
            if kind == "sponsoredCampaign":
                self._item(settings, ctx, f"/adAccounts/{granted}/adCampaigns/{ident}", gone)
            elif kind == "sponsoredCampaignGroup":
                self._item(settings, ctx, f"/adAccounts/{granted}/adCampaignGroups/{ident}", gone)
            elif kind == "sponsoredCreative":
                path = f"/adAccounts/{granted}/creatives/{encoded_urn(kind, ident)}"
                self._item(settings, ctx, path, gone)
            else:  # adLiftTest
                found = self._item(settings, ctx, f"/adLiftTests/{ident}", gone)
                account_of(found, granted)

    def _prove_id(self, settings: Mapping[str, str], ctx: Ctx, proof: str, ident: str) -> None:
        granted = self._granted(settings)
        found = self._item(
            settings,
            ctx,
            f"/adExperiments/{ident}",
            f"There is no {proof} {ident} in this ad account.",
        )
        account_of(found, granted)


# Redaction --------------------------------------------------------------------------------

# Keys no answer returns, at any depth (kit.surface.redact): secrets and tokens; people (the
# actor of a change, who created or modified something, a role's user, a lead's submitter and
# answers); e-mail and phone; signed or upload addresses. Matched in any case.
HIDDEN = re.compile(
    r"(?i:secret|token|password|passwd|credential|api_?key|signature|signing|e-?mail|phone"
    r"|first_?name|last_?name|^actor$|createdby|lastmodifiedby|^users?$|^submitter|^answers$"
    r"|formresponse|leadresponse|downloadurl|uploadurl|uploadinstructions|signedurl)"
)


def readable(answer: Mapping[str, Any]) -> dict[str, Any]:
    """A read's answer as the AI client gets it: no HIDDEN key at any depth, no person URN, no
    e-mail address and no signed address in any text."""
    cleaned: dict[str, Any] = _clean(redact(answer, HIDDEN))
    return cleaned


def answered(answer: Any) -> Any:
    """LinkedIn's answer to a change as its notes keep it, cleaned the same way."""
    return _clean(redact(answer, HIDDEN))


# Reads ------------------------------------------------------------------------------------


class ApiReadParams(Params):
    operation: str = Field(
        pattern=_NAME,
        description="A read's name from list_operations (kind read), such as ListCampaigns, "
        "GetCampaign or GetAdAnalytics.",
    )
    ids: dict[str, str] = Field(
        default_factory=dict,
        description="The ids the operation's path names besides the ad account, such as "
        "{campaign: 123456}. The ad account is the granted one.",
    )
    query: dict[str, Any] = Field(
        default_factory=dict,
        description="The query as LinkedIn's reference shows it (the doc link of "
        "list_operations), as JSON: a list for a name that takes several values, an object for "
        "`search`, `dateRange` or `targetingCriteria`. URNs are written plain "
        "(urn:li:sponsoredCampaign:123); the encoding is done here. The finder (`q`) and the "
        "ad account are set by the operation.",
    )


class ApiRead(_Proving, Read[ApiReadParams]):
    """Runs any read LinkedIn's Marketing API has (list_operations, kind read): the ad account,
    campaign groups, campaigns, creatives, performance (adAnalytics), conversion rules, the
    Insight Tag, targeting facets and entities, audience counts, forecasts, saved audience
    templates, ad previews, brand lift and A/B tests, lead form definitions and who has a role on
    the ad account. It never changes anything. The call stays in this ad account. Left out of the
    answer: person ids, e-mail addresses, lead answers, keys and signed addresses. A page of a
    long list says where the next starts (`metadata.nextPageToken`: pass it as query.pageToken).
    Performance numbers for a table come from run_report."""

    name = "api_read"
    title = "Read anything in LinkedIn Ads' API"
    params = ApiReadParams

    def run(self, settings: Mapping[str, str], params: ApiReadParams, ctx: Ctx) -> Any:
        operation, shape = _operation(params.operation)
        if operation.kind != "read":
            raise _refused(
                f"{operation.name} changes the ad account, so api_read never sends it: preview it "
                "with preview_change, action api_call (Editing)."
            )
        granted = self._granted(settings)
        path = resolved(operation, params.ids, granted)
        pairs = queried(operation, shape, params.query, granted)
        check_scope([params.query, params.ids], granted)
        if shape.scope == "none":
            _no_account_owned(params.query, params.ids)
        self._account(settings, ctx)
        self._prove(settings, ctx, named_items(params.query))
        if shape.proof:
            self._prove_id(settings, ctx, shape.proof, params.ids["experiment"])
        url = REST + path + _tail(pairs)
        headers = {"X-RestLi-Method": shape.restli} if shape.restli else None
        reply = self._source.call(ctx, "GET", url, headers=headers, refusal=read_error)
        if shape.answer_account:
            account_of(reply.body, granted)
        elif shape.scope == "owned" and shape.arrays:
            other = {
                m.group(1) for text in _strings(reply.body) for m in _ACCOUNT_URN.finditer(text)
            } - {granted}
            if other:
                raise _refused("LinkedIn's answer is about another ad account, so it is not shown.")
        return readable(reply.body)


def _tail(pairs: Sequence[tuple[str, str]]) -> str:
    return "?" + "&".join(f"{n}={v}" for n, v in pairs) if pairs else ""


# Changes ----------------------------------------------------------------------------------


class ApiCallParams(Params):
    operation: str = Field(
        pattern=_NAME,
        description="An operation's name from list_operations (kind create, update or delete), "
        "such as CreateCampaign, UpdateCampaign or DeleteCampaign.",
    )
    ids: dict[str, str] = Field(
        default_factory=dict,
        description="The ids the operation's path names besides the ad account, such as "
        "{campaign: 123456}. The ad account is the granted one.",
    )
    body: dict[str, Any] = Field(
        default_factory=dict,
        description="The request's fields as LinkedIn's reference shows them (the doc link of "
        "list_operations). An update is {patch: {$set: {...}, $delete: [...]}}. A budget is "
        "{amount: '80.50', currencyCode: 'EUR'} in the ad account's currency; a time is "
        "milliseconds since 1970. The ad account is added when the body has none.",
    )


class ApiCall(_Proving, _LinkedinAction[ApiCallParams]):
    """Makes any change LinkedIn's Marketing API has (list_operations, kind create, update or
    delete): create, update or delete campaign groups, campaigns and creatives (inline creatives
    publish a post for a page), conversion rules, saved audience templates and lead form
    definitions. LinkedIn has no validate-only mode: the preview shows the request, and LinkedIn
    checks it only when it is applied, once. A create is made DRAFT unless the body says
    otherwise; a delete of a campaign group, campaign or creative is of a DRAFT only (a later one
    is set to PENDING_DELETION with the update, high risk); a saved audience template delete is
    always high risk. Normal only for a routine change (a draft with no budget, a name, a
    campaign's budget lowered, a schedule shortened, pausing: list_operations shows every other
    change as high risk) that sets only reviewed fields. High risk, so ask the user and confirm:
    every other change, and any field not on the reviewed list; ACTIVE; anything that archives,
    cancels or starts a deletion; a create that sets a budget (not capped); a budget raise (at most
    double the budget as it is now; a budget the item does not have yet is not capped); a bid, a
    cost type, the optimization goal or the pacing; the LinkedIn Audience Network and audience
    expansion; targeting; where clicks go; a removed setting ($delete); a longer schedule. The
    call stays in this ad account. Users and roles, page roles, creating or closing ad accounts,
    billing, matched audience uploads, conversion events, lead answers and notifications and
    agency links are never offered."""

    name = "api_call"
    title = "Make any change in LinkedIn Ads' API"
    params = ApiCallParams

    def plan(self, settings: Mapping[str, str], params: ApiCallParams, ctx: Ctx) -> Planned:
        operation, shape = _operation(params.operation)
        if operation.kind == "read":
            raise _refused(f"{operation.name} only reads: run it with api_read (run_read).")
        granted = self._granted(settings)
        path = resolved(operation, params.ids, granted)
        body = scoped(operation, shape, params.body, granted)
        check_scope([body, params.ids], granted)
        account = self._account(settings, ctx)
        self._prove(settings, ctx, named_items(body))
        notes = [PREVIEW_NOTE]
        lines: list[Line] = []
        raises: list[str] = []
        state: Any = None
        item: dict[str, Any] = {}
        if shape.current:
            reading = path + _tail([p for p in _write_query(shape, granted) if p[0] != "action"])
            item = self._item(settings, ctx, reading, "There is no such item in this ad account.")
            if shape.answer_account:
                account_of(item, granted)
        label = named(
            _kind_word(operation.name), item.get("name"), creative_id("".join(params.ids.values()))
        )
        if operation.kind == "delete":
            if shape.draft_only:
                self._draft(shape, item, label)
            lines.append(Line(what=f"Delete the {label}", before="exists", after="deleted"))
        elif operation.kind == "update":
            lines, raises, state = self._update(
                shape, item, body["patch"], str(account.get("currency") or ""), label
            )
        else:
            body = self._create(shape, body, granted, str(account.get("currency") or ""), notes)
            lines = [Line(what=k, before="", after=_cut(v, ITEM_CHARS)) for k, v in body.items()]
        if raises:
            notes.append(RAISE_NOTE)
        if not lines:
            lines.append(Line(what="Request", before="", after="(no body)"))
        planned = Planned(
            change=Change(
                summary=f"{operation.name}: {operation.summary}",
                lines=lines,
                notes=[*notes, *([f"Reference: {operation.doc}"] if operation.doc else [])],
            ),
            requests=[
                [
                    operation.method,
                    path + _tail(_write_query(shape, granted)),
                    body or None,
                    _headers(shape),
                ]
            ],
            state=state,
        )
        reasons = risks_of(operation, shape, body, raises)
        return risky(planned, *reasons) if reasons else planned

    def apply(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> Change:
        """Sends the request once. A refusal is a refusal; otherwise the change was made, and
        LinkedIn's answer (the new id, without its HIDDEN keys) is in the notes."""
        ((_, headers, answer),) = self._send(settings, planned, ctx)
        change = planned.change
        extra = []
        made = headers.get("x-restli-id")
        if made:
            extra.append(f"LinkedIn made it: id {_clean(made)}.")
        if answer:
            extra.append("LinkedIn answered: " + _cut(answered(answer), ANSWER_CHARS))
        return change.model_copy(update={"notes": [*change.notes, *extra]}) if extra else change

    def _draft(self, shape: Shape, item: Mapping[str, Any], label: str) -> None:
        status = str(item.get(shape.status_key) or "")
        if status != "DRAFT":
            raise _refused(
                f"The {label} is {status.lower() or 'not a draft'}: only a DRAFT is deleted. A "
                "later one is removed by setting its status to PENDING_DELETION with the update "
                "(high risk, the user confirms), or archived with ARCHIVED."
            )

    def _create(
        self, shape: Shape, body: dict[str, Any], granted: str, currency: str, notes: list[str]
    ) -> dict[str, Any]:
        urn = account_urn(granted)
        if shape.body_account == "account":
            if "account" in body and body["account"] != urn:
                raise _refused(
                    f"account {str(body['account'])[:40]!r} is not this ad account's URN: a call "
                    "here stays in this ad account."
                )
            body.setdefault("account", urn)
        elif shape.body_account == "owner":
            if "owner" in body and body["owner"] != {"sponsoredAccount": urn}:
                raise _refused(
                    "owner must be this ad account ({sponsoredAccount: its URN}) or left out: a "
                    "call here stays in this ad account."
                )
            body.setdefault("owner", {"sponsoredAccount": urn})
        key = shape.status_key
        if key and shape.action == "createInline":
            inner = body["creative"]
            if isinstance(inner, dict) and key not in inner:
                inner[key] = "DRAFT"
                notes.append("No intended status given, so it is created as a DRAFT.")
        elif key and key not in body:
            body[key] = "DRAFT"
            notes.append("No status given, so it is created as a DRAFT.")
        for place, field, value in _walk(body, ""):
            if (
                field in _BUDGET_FIELDS
                and isinstance(value, Mapping)
                and value.get("currencyCode") != currency
            ):
                raise _refused(
                    f"{place} is in {value.get('currencyCode')}: a budget is in the ad account's "
                    f"currency ({currency or 'unknown'})."
                )
        return body

    def _update(
        self,
        shape: Shape,
        item: Mapping[str, Any],
        patch: Mapping[str, Any],
        currency: str,
        label: str,
    ) -> tuple[list[Line], list[str], Any]:
        """What a partial update sets, before and after, judged against the item as read: a
        budget at most double, a schedule not extended; a change that sets what is already so is
        refused."""
        sets = patch.get("$set") or {}
        deletes = patch.get("$delete") or []
        lines: list[Line] = []
        raises: list[str] = []
        before_state: dict[str, Any] = {}
        changed = bool(deletes)
        for key, value in sets.items():
            current = item.get(key)
            before_state[key] = current
            if current != value:
                changed = True
            if key in _BUDGET_FIELDS:
                if raises_budget(item, key, value, label, currency):
                    raises.append(RAISE_RISK)
            elif key == "campaignGroup" and current != value:
                raises.append(f"The {label}: {MOVES_GROUP}")
            elif (
                key == "runSchedule"
                and current != value
                and extends(item.get("runSchedule"), value)
            ):
                raises.append(f"The {label}: {EXTENDS}")
            lines.append(
                Line(
                    what=f"{key} of the {label}",
                    before=_shown(current),
                    after=_shown(value),
                )
            )
        for key in deletes:
            before_state[key] = item.get(key)
            lines.append(
                Line(what=f"{key} of the {label}", before=_shown(item.get(key)), after="removed")
            )
        if not changed:
            raise _refused(f"The {label} is already so: this changes nothing.")
        if any(key in _STATUS_KEYS and value == "ACTIVE" for key, value in sets.items()):
            lines += budget_lines(item, label, skip=set(sets) & _BUDGET_FIELDS)
        return lines, raises, {"before": before_state}


_BUDGET_FIELDS = frozenset({"dailyBudget", "totalBudget"})


def raises_budget(item: Mapping[str, Any], key: str, value: Any, label: str, currency: str) -> bool:
    """Whether setting budget `key` to `value` is a raise of the item's budget as read (refused
    beyond double). The amount and the currency were checked as clean by `canonical`; the
    currency must be the ad account's and the item's."""
    after = amount_of(value["amount"], key)
    if value["currencyCode"] != currency:
        raise _refused(
            f"The {key} is in {value['currencyCode']}: a budget is in the ad account's currency "
            f"({currency or 'unknown'})."
        )
    current = budget_of(item, key)
    if current is None:
        return True  # nothing to compare with (set_daily_budget refuses): high risk
    if current[1] != currency:
        raise _refused(f"The {label}'s {key} is in {current[1]}, not the ad account's currency.")
    return judge_amount(
        current[0],
        after,
        label,
        currency,
        key.removesuffix("Budget") + " budget",
    )


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def extends(current: Any, new: Any) -> bool:
    """Whether a new run schedule lets the item serve longer or sooner than the one it has: no
    end, an end later than the current one, or a start earlier than the current one. Anything
    that is not a whole number is an extension (fail closed)."""
    if not isinstance(new, Mapping):
        return True
    end = new.get("end")
    if end is None or not _is_int(end):
        return True
    old = current if isinstance(current, Mapping) else {}
    old_end = old.get("end")
    if old_end is not None and (not _is_int(old_end) or end > old_end):
        return True
    start = new.get("start")
    if start is None:
        return False
    old_start = old.get("start")
    return not _is_int(start) or not _is_int(old_start) or start < old_start


def _kind_word(operation: str) -> str:
    """`UpdateCampaignGroup` as `campaign group`."""
    words = re.findall(r"[A-Z][a-z]+", re.sub(r"^(?:Create|Update|Delete)", "", operation))
    return " ".join(w.lower() for w in words) or "item"


def _write_query(shape: Shape, granted: str) -> list[tuple[str, str]]:
    sent: list[tuple[str, str]] = []
    if shape.action:
        sent.append(("action", shape.action))
    for name, form in (shape.inject or {}).items():
        if form == "urn":
            sent.append((name, restli(account_urn(granted))))
    return sent


def _headers(shape: Shape) -> dict[str, str] | None:
    return {"X-RestLi-Method": shape.restli} if shape.restli else None


def scoped(
    operation: Operation, shape: Shape, body: Mapping[str, Any], granted: str
) -> dict[str, Any]:
    """The body as sent: canonical, only the request's own fields (an update only `patch`, with
    `$set` and `$delete` of the fields the operation lists)."""
    if operation.kind == "delete":
        if body:
            raise _refused(f"{operation.name} takes no body.")
        return {}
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
    if not body:
        raise _refused(f"{operation.name} needs a body.")
    if operation.kind == "update":
        _patch(operation, shape, body)
    canonical(body)
    copied: dict[str, Any] = json.loads(json.dumps(body))  # what is sent is what was judged
    return copied


def _patch(operation: Operation, shape: Shape, body: Mapping[str, Any]) -> None:
    patch = body.get("patch")
    if not isinstance(patch, Mapping) or not patch or set(patch) - {"$set", "$delete"}:
        raise _refused(
            f"{operation.name} takes {{patch: {{$set: {{...}}, $delete: [...]}}}}, nothing else."
        )
    sets, deletes = patch.get("$set"), patch.get("$delete")
    if "$set" in patch and (not isinstance(sets, Mapping) or not sets):
        raise _refused("patch.$set is an object of the fields to set.")
    if "$delete" in patch and (
        not isinstance(deletes, list) or not deletes or not all(isinstance(d, str) for d in deletes)
    ):
        raise _refused("patch.$delete is a list of field names.")
    names = [*(sets or {}), *(deletes or [])]
    extra = sorted(set(names) - set(shape.set))
    if extra:
        raise _refused(
            f"{operation.name} does not change {', '.join(extra)}. "
            f"It changes: {', '.join(shape.set)}."
        )
    if len(names) != len(set(names)):
        raise _refused("A field is both set and deleted, or listed twice.")


def canonical(value: Any, where: str = "body") -> None:
    """Refuses a body (any depth) LinkedIn could read otherwise than the guards do: a status that
    is not an upper-case word, a budget that is not {amount: a plain decimal text, currencyCode:
    three capitals}, a schedule time that is not whole milliseconds."""
    if isinstance(value, Mapping):
        for key, item in value.items():
            if not isinstance(key, str):
                raise _refused(f"{where}: {key!r} is not a field name.")
            if key in _STATUS_KEYS and (not isinstance(item, str) or not _WORD.fullmatch(item)):
                raise _refused(f"{where}.{key} must be one of LinkedIn's words, not {item!r}.")
            if key in _BUDGET_FIELDS or key == "unitCost":
                _money(item, f"{where}.{key}")
            if key == "runSchedule":
                _schedule(item, f"{where}.{key}")
            canonical(item, f"{where}.{key}")
    elif isinstance(value, list):
        for n, item in enumerate(value):
            canonical(item, f"{where}[{n}]")


def _money(item: Any, where: str) -> None:
    if (
        not isinstance(item, Mapping)
        or set(item) != {"amount", "currencyCode"}
        or not isinstance(item["amount"], str)
        or not CLEAN_AMOUNT.fullmatch(item["amount"])
        or not isinstance(item["currencyCode"], str)
        or not _CURRENCY.fullmatch(item["currencyCode"])
    ):
        raise _refused(
            f"{where} is {{amount: a decimal text such as '80.50', currencyCode: 'EUR'}}, "
            f"not {item!r}."
        )


def _schedule(item: Any, where: str) -> None:
    if (
        not isinstance(item, Mapping)
        or not item
        or set(item) - {"start", "end"}
        or any(not isinstance(v, int) or isinstance(v, bool) or v < 0 for v in item.values())
    ):
        raise _refused(f"{where} is {{start, end}} in whole milliseconds since 1970, not {item!r}.")


def risks_of(
    operation: Operation, shape: Shape, body: Mapping[str, Any], raises: Sequence[str] = ()
) -> list[str]:
    """Why a call is high risk, in words the person reads, each naming the fields; none for a
    normal one. High: any change not on the reviewed routine list, and a routine one that sets a
    key not on BENIGN (the net, naming the fields); anything set (or created) ACTIVE or to a
    status that removes; a bid, cost type, optimization goal or pacing; the audience network;
    targeting or audiences; where clicks go; a removed setting; a budget raise or a longer
    schedule (`raises`, judged against the item as read by the caller)."""
    found: list[str] = []
    unknown = (
        unreviewed(body, _CREATE_BENIGN if operation.kind == "create" else BENIGN)
        if operation.kind in ("create", "update")
        else []
    )
    fields = ""
    if unknown:
        more = f" and {len(unknown) - NAMED_PLACES} more" if len(unknown) > NAMED_PLACES else ""
        fields = f" (fields: {', '.join(unknown[:NAMED_PLACES])}{more})"
    if shape.risk_reason:
        found.append(f"{operation.name}: {shape.risk_reason}.")
    elif operation.kind != "read" and not shape.routine:
        found.append(f"{operation.name} is {NOT_ROUTINE}{fields}: {UNREVIEWED}")
    for why, places in _risky_places(body).items():
        found.append(_reason(places, why))
    if operation.kind == "create":
        budgets = [place for place, key, _ in _walk(body, "") if key in _BUDGET_FIELDS]
        if budgets:
            found.append(_reason(budgets, CREATES_BUDGET))
    found += raises
    if shape.routine and unknown:
        found.append(f"{NOT_ROUTINE[0].upper()}{NOT_ROUTINE[1:]}{fields}: {UNREVIEWED}")
    return list(dict.fromkeys(found))


def _risky_places(body: Mapping[str, Any]) -> dict[str, list[str]]:
    places: dict[str, list[str]] = {}

    def add(why: str, place: str) -> None:
        places.setdefault(why, []).append(place)

    for place, key, value in _walk(body, ""):
        if key in _STATUS_KEYS:
            if value == "ACTIVE":
                add(ACTIVATES, place)
            elif value not in ("DRAFT", "PAUSED"):
                add(REMOVES, place)
        elif key == "$delete":
            add(DELETES, place)
        elif _BID.search(key):
            add(CHANGES_BID, place)
        elif _NETWORK.search(key):
            add(NETWORK, place)
        elif _TARGETING.search(key):
            add(WIDENS, place)
        elif _REDIRECT.search(key):
            add(REDIRECTS, place)
    return places


def _reason(places: list[str], why: str) -> str:
    shown = ", ".join(places[:NAMED_PLACES])
    more = f" and {len(places) - NAMED_PLACES} more" if len(places) > NAMED_PLACES else ""
    return f"{shown}{more}: {why}"


def _walk(value: Any, place: str) -> Iterator[tuple[str, str, Any]]:
    """(Place, key, value) of every field at any depth: `patch.$set.status`."""
    if isinstance(value, Mapping):
        for key, item in value.items():
            here = f"{place}.{key}" if place else str(key)
            yield here, str(key), item
            yield from _walk(item, here)
    elif isinstance(value, list):
        for n, item in enumerate(value):
            yield from _walk(item, f"{place}[{n}]")


def _shown(value: Any) -> str:
    """`_show` of a value as an answer is kept: no HIDDEN key, person URN, e-mail or signed
    address."""
    return _show(_clean(redact(value, HIDDEN)))


def _show(value: Any) -> str:
    return "none" if value is None else _cut(value, ITEM_CHARS)


def _cut(value: Any, chars: int) -> str:
    text = value if isinstance(value, str) else json.dumps(value, separators=(",", ":"))
    return text if len(text) <= chars else text[: chars - 1] + "…"
