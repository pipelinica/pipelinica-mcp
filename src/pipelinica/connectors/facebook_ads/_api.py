"""Facebook Ads' whole API for AI clients (docs/mcp.md, section 11, "The whole API"; owner,
2026-11-27): `api_read` (Reporting) reads any node or edge the registry lists, `api_call` (Editing)
makes any create, update or delete it lists, and `list_operations` lists them. The registry is
`surface.json` beside this module, generated from Meta's SDK by tools/facebook_ads_surface.py:
an operation is one Graph request shape (`campaign.update` is `POST /{id}`), never a free path.

Every guard judges the canonical body and read parameters (`canonical`): text that starts with
`{` or `[` is parsed as the JSON it spells (Meta's SDK and Graph treat both the same), at any
depth, and what is sent is the parsed value; text that doesn't parse is refused.

Scope (a call never leaves the granted ad account): `{account}` is the connector's `account_id`
setting (`act_` and ASCII digits, no leading zero), never the client's; `{id}` is digits the same
way, and the object is read with `account_id` and a field only its type has before any call, then
refused unless it is in the granted account; a body or a read's parameters that name another account
(`act_...`, any key ending in `account_id(s)` or `accounts`), a business or a user, or another
account's campaign, ad set, ad, creative, audience or rule object, or another account's audience
under any key naming audiences, lookalikes or origins (`lookalike_spec.origin_ids`), are refused;
parameter names are plain names (a read's are the operation's own), and what reaches a URL has no
escapes, separators or line breaks. A field is read only if it is its type's own or an edge the
registry lists, also inside expansions, and never one about access, the business, billing, tax,
people, leads or logins (`_never.FIELD_NEVER`); items of a class the registry doesn't describe
answer only their reviewed fields (`_reviewed.ITEM_FIELDS`). Field modifiers are an allow-list
with one argument shape each (`_MODIFIERS`), no quote or bracket is taken, and the fields sent are
written from the parsed, judged entries, never the client's text; a read without fields sends a
reviewed default set, never Graph's. Answers leave out the keys `_reviewed.HIDDEN` finds and the
signed links `_reviewed.SIGNED_TEXT` finds, except a preview read's `body` when it is exactly
Meta's preview iframe (`_PREVIEW_BODY`; owner, 2026-11-27); the activity log answers only reviewed
event types and an object's edge only the granted account's rows; the people with access
(`account.users.list`, the one read `_never.ALLOWED_READS` keeps) answer id, name and tasks only
(`_reviewed.ANSWER_ONLY`). Denied operations (access, links, billing, customer lists, batches,
budget schedules) are not in the registry, and `load` refuses a registry that has one.

Risk (`risk_reasons`): a status is one of a fixed vocabulary, exactly spelt, or refused; a delete, a
status set to deleted, archived, active, enabled or inherited, pacing other than standard, a new
campaign, ad set, ad or copy not created paused, a new rule not created disabled, a rule's specs
changed unless it is and stays disabled, a budget, spend cap, minimum spend or bid raised or
changed, a start or end time, value rules, a link, tracking or an ad's creative, the operations
the registry marks high, and (the net, `_reviewed`) every change whose operation is not on ROUTINE
or that sets a key not on BENIGN are high risk: apply_change needs the user's confirmation. A
daily or lifetime budget raise is at most double the budget of 24 hours ago (the typed
set_daily_budget's own check); a budget the object doesn't have yet (moved to another level or
type), a budget inside a nested spec on an update, budget schedules and ad set budgets set on the
campaign are refused: the cap can't be checked."""

import json
import re
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from pydantic import Field

from pipelinica.connectors._meta import connect, stored_token
from pipelinica.connectors.base import Ctx, ErrorKind
from pipelinica.connectors.facebook_ads._actions import (
    MAX_RAISE,
    _Graph,
    _minor,
    _money,
    _named,
    _refused,
    _target,
    change_error,
    read_error,
)
from pipelinica.connectors.facebook_ads._never import (
    ALLOWED_READS,
    DENY_OPERATIONS,
    FIELD_NEVER,
    denied_edge,
)
from pipelinica.connectors.facebook_ads._reviewed import (
    ACTIVITY_SHOWN,
    ANSWER_ONLY,
    BENIGN,
    DEFAULT_FIELDS,
    DESCRIBED,
    HIDDEN,
    ITEM_CLASS,
    ITEM_FIELDS,
    NOT_ROUTINE,
    OPERATION_ONLY,
    ROUTINE,
    SIGNED_TEXT,
)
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
from pipelinica.connectors.kit.surface import (
    READS,
    Operation,
    Surface,
    reaches_other_accounts,
    redact,
    segment,
    unreviewed,
)

SURFACE_FILE = Path(__file__).with_name("surface.json")
_PATH = re.compile(r"^/\{(account|id)\}(/[a-z0-9_]+)?$")
# Ids are ASCII digits without a leading zero: one spelling per object (never `\d`, which
# takes any script's digits).
_ID = r"^[1-9][0-9]{0,24}$"
_NAME = re.compile(r"^[a-z][a-z0-9_]{0,63}$")
_OPERATION = r"^[a-z0-9_.]{1,120}$"
# An ad account named anywhere in what the client sends: only the granted one may be.
ACCOUNT_IN_TEXT = re.compile(r"act_(\d+)")
# Parameters the client may not pass: Graph's own switches (`method` turns a GET into a write,
# `batch` and `ids` reach other objects), the login, and what api_read and api_call set.
RESERVED = frozenset(
    {
        "access_token",
        "appsecret_proof",
        "method",
        "batch",
        "ids",
        "include_headers",
        "suppress_http_code",
        "callback",
        "redirect",
        "transport",
        "format",
        "debug",
        "pretty",
        "execution_options",
        "fields",
        "limit",
        "after",
        "before",
    }
)
# Read parameters that reach outside the ad account: refused wherever they are.
_NOT_HERE_KEYS = frozenset({"business_id", "uid"})
# What an expansion `{...}` of an object field is judged against (an edge's is its items' class,
# `_reviewed.ITEM_CLASS`). Other fields are not expanded.
_OBJECT_FIELDS = {"campaign": "campaign", "adset": "adset", "creative": "adcreative"}
_NOT_HERE_KEYS_PATTERN = re.compile(r"^(business_id|uid)$")
# In an expansion of an unknown type, the only fields naming an account: the granted one's.
_OWN_ACCOUNT_FIELDS = frozenset({"account_id", "account_name", "account_currency"})
# What a field item may hold: names, expansions `{}`, modifiers `.limit(5)`,
# `time_range({since:2026-11-01,until:2026-11-07})`. No quote, bracket or escape: what Graph
# receives is written again from the parsed and judged fields, never the client's text (security
# review, round 3: a quoted `)` had hidden fields from the parser that Graph would have read).
_FIELD = re.compile(r"^[A-Za-z0-9_.,(){}: -]{1,500}$")
# What never reaches a URL (a query value, a field, a delete's parameters).
_UNSAFE = ("://", "..", "?", "#", "%", "\\", "\r", "\n")
# A key (lowercased) naming an object the call attaches to or reads about: it must be in the
# granted account.
_OWNED = re.compile(
    r"^((source_|existing_)?(campaign|adset|ad|adgroup|creative)_ids?|campaign_group_id|"
    r"draft_adgroup_id|\w*audience_ids?)$"
)
# The same in a read's parameters, and the objects a log or history is asked about.
_OWNED_READ = re.compile(rf"{_OWNED.pattern}|^(object_id|oid|extra_oids)$")
# A key holding audiences as [{"id": ...}] (targeting's custom_audiences).
_AUDIENCE_LIST = re.compile(r"^\w*custom_audiences$")
MAX_OWNED = 20
# A key (lowercased) naming an ad account: only the granted one.
_ACCOUNT_KEY = re.compile(r"^\w*(account_ids?|accounts)$")
# Creations that can serve, and the status that keeps them from it.
_SERVING = frozenset({"campaigns", "adsets", "ads", "copies", "video_ads"})
_STATUS_KEYS = frozenset({"status", "configured_status", "status_option"})
# The only statuses a change may set, exactly so spelt: anything else is refused, not judged.
_STATUS_WORDS = frozenset(
    {"ACTIVE", "PAUSED", "DELETED", "ARCHIVED", "ENABLED", "DISABLED", "INHERITED_FROM_SOURCE"}
)
_BUDGETS = ("daily_budget", "lifetime_budget")
# Amounts in the account currency's minor unit, whole numbers.
_AMOUNTS = (
    *_BUDGETS,
    "spend_cap",
    "daily_spend_cap",
    "lifetime_spend_cap",
    "daily_min_spend_target",
    "lifetime_min_spend_target",
    "bid_amount",
)
# Keys whose cap can't be checked here: refused wherever they are.
_UNCAPPED = {
    "budget_schedule_specs": "A budget schedule raises the budget for a period past the cap "
    "Pipelinica checks: schedule it in Ads Manager.",
    "is_budget_schedule_enabled": "A budget schedule raises the budget for a period past the "
    "cap Pipelinica checks: schedule it in Ads Manager.",
    "adset_budgets": "Ad set budgets set through the campaign can't be checked against their "
    "cap: change each ad set's budget with adset.update.",
}
# A money key (lowercased): a budget, a spend cap or target, or a bid.
_MONEY_KEY = re.compile(r"budget|spend|bid")
_SPEND_CAPS = frozenset({"spend_cap", "daily_spend_cap", "lifetime_spend_cap"})
_SPEND_TARGETS = frozenset({"daily_min_spend_target", "lifetime_min_spend_target"})
_RULE_SPECS = ("evaluation_spec", "execution_spec", "schedule_spec")
# Keys that hold audiences, lookalike seeds or origins: every id under them is read with
# `account_id` and must be in the granted account (`lookalike_spec.origin[].id`, `origin_ids`).
_AUDIENCE_SCOPE = re.compile(r"\w*(audience|lookalike|origin)\w*")
_ID_KEY = re.compile(r"^(id|ids|\w*_ids?)$")
# Graph field modifiers passed on (`insights.date_preset(last_7d){spend}`), each with the one
# shape its argument may have: none names an account, an object or a person. A filter goes in the
# read's `params` (judged there), not in a modifier.
_MODIFIERS: dict[str, str] = {
    "limit": "number",
    "date_preset": "word",
    "time_increment": "word",
    "action_report_time": "word",
    "level": "word",
    "as": "word",
    "since": "date",
    "until": "date",
    "breakdowns": "words",
    "action_breakdowns": "words",
    "action_attribution_windows": "words",
    "effective_status": "words",
    "sort": "words",
    "summary": "words",
    "time_range": "range",
}
_ARGUMENT = {
    "number": re.compile(r"[0-9]{1,4}"),
    "word": re.compile(r"[A-Za-z0-9_]{1,64}"),
    "words": re.compile(r"[A-Za-z0-9_]{1,64}"),
    "date": re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}|[0-9]{1,12}"),
}
_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
# Keys (lowercased, any depth) that move when something serves: a later end lets an ended ad set
# or campaign (often still ACTIVE) spend again, an earlier start starts it now.
_SCHEDULE = re.compile(
    r"^((start|end|stop)_time|time_(start|stop)|ad_schedule_(start|end)_time|adset_schedule)$"
)
# Keys that attach value rules: bid multipliers for some people.
_VALUE_RULES = frozenset({"value_rule_set_id", "value_rules_applied"})
# Keys that change where an ad sends people or what it tracks, at any depth of any change.
_CLICK_KEYS = frozenset(
    {
        "link",
        "link_url",
        "object_url",
        "url_tags",
        "template_url",
        "deeplink_url",
        "website_url",
        "tracking_specs",
        "conversion_domain",
    }
)
# A key naming one owned object, whose value is its id or {"id": ...} (`creative: "777"`,
# `creative: {"id": "777"}`): read and checked to be in the ad account like creative_id.
_OBJECT_REF = re.compile(r"^(creative|adcreative|campaign|adset|ad|adgroup)$")
# Keys whose value is text in every Graph type, never an object: a leading `[` stays text
# (`[PL] Spring sale`). Any other text that starts with `{` or `[` is parsed as JSON.
_TEXT_KEYS = frozenset({"name", "title", "message", "description", "caption", "text"})
_LEADING_BLANKS = re.compile(r"^[\s\ufeff\u200b-\u200d\u2060]+")
MAX_DEPTH = 20
MAX_PAGE = 500
_LEFT_OUT = "(left out: it holds a login)"
_SIGNED_OUT = "(left out: a signed or expiring link)"
# A preview's `body` is an iframe with a signed link anyone can open for a while (a paused draft
# too). Answered (owner, 2026-11-27: the AI client may give the person the link to look at the ad)
# only from the three preview reads, only as a row's `body`, and only when it is exactly Meta's
# preview iframe: one src on www. or business.facebook.com/ads/api/preview_iframe.php whose query
# is `d` and optionally `t` (the parameters Meta's preview iframe shows; no `oh`, `oe`, `redirect`
# or any other), and layout attributes. Every other body is replaced by `_SIGNED_OUT`, and every
# other signed link anywhere is left out. Verified live on staging 2026-11-27: host
# business.facebook.com, parameters d and t, attributes width, height, scrolling, style, allow; a
# mismatch only hides it.
_PREVIEW_VALUE = r"[A-Za-z0-9_.~-]{1,2000}"
_PREVIEW_BODY = re.compile(
    r'<iframe src="https://(?:www|business)\.facebook\.com/ads/api/preview_iframe\.php'
    rf'\?d={_PREVIEW_VALUE}(?:&(?:amp;)?t={_PREVIEW_VALUE})?"'
    r'(?: (?:width|height|scrolling|frameborder|style|allow)="[A-Za-z0-9 :;.#-]{0,100}")*'
    r" ?> ?</iframe>"
)
_PREVIEW_HIDDEN = re.compile(r"^body$")
# Preview parameters that render an object other than the checked ad or creative (another Page's
# post, a place Page, catalog items, a dynamic creative): refused, so a preview shows only the
# granted account's own ad (owner, 2026-11-27: granted account only).
_PREVIEW_UNBOUND = frozenset(
    {"post", "place_page_id", "product_item_ids", "dynamic_creative_spec", "dynamic_customization"}
)
_PREVIEW_CREATIVE_KEYS = frozenset({"creative_id", "id"})
_NOTE_CHARS = 500
_LINE_CHARS = 300
_NO_CHECK = (
    "Facebook can't check this change without making it: the preview sent nothing, so its "
    "answer comes with the apply."
)
_NO_CHECK_DELETE = (
    "Facebook has no check-only mode for a delete: the preview sent nothing, and the apply "
    "deletes it."
)
_UNKNOWN = (
    "Facebook did not answer, so the change may or may not be made. Read the object again "
    "(api_read) before asking again."
)

type TypeName = str


@dataclass(frozen=True)
class Spec:
    """What the registry says of an operation beyond kit.surface.Operation."""

    type: TypeName
    params: tuple[str, ...] = ()
    validate_only: bool = False
    why: str = ""


@dataclass(frozen=True)
class TypeInfo:
    type_field: str
    fields: frozenset[str]


@dataclass(frozen=True)
class Registry:
    surface: Surface
    specs: Mapping[str, Spec]
    types: Mapping[TypeName, TypeInfo]


def load(path: Path = SURFACE_FILE) -> Registry:
    """The registry file, checked: a malformed one fails at import, not at a call."""
    raw = json.loads(path.read_text())
    types = {
        str(name): TypeInfo(str(info.get("type_field") or ""), frozenset(info.get("fields") or ()))
        for name, info in raw["types"].items()
    }
    operations: list[Operation] = []
    specs: dict[str, Spec] = {}
    for item in raw["operations"]:
        missing = {"name", "kind", "method", "path", "type"} - set(item)
        if missing:
            raise ValueError(f"{path.name}: {item.get('name')!r} has no {sorted(missing)}")
        operation = Operation(
            name=item["name"],
            kind=item["kind"],
            method=item["method"],
            path=item["path"],
            summary=_summary(item),
            doc=item.get("doc", ""),
            risk=item.get("risk", "normal"),
        )
        problem = _malformed(operation, item.get("type"), types) or _never_offered(operation)
        if problem:
            raise ValueError(f"{path.name}: {operation.name}: {problem}")
        operations.append(operation)
        specs[operation.name] = Spec(
            type=item["type"],
            params=tuple(item.get("params") or ()),
            validate_only=bool(item.get("validate_only")),
            why=str(item.get("why") or ""),
        )
    surface = Surface(tuple(operations), denied=dict(raw.get("denied") or {}))
    return Registry(surface, specs, types)


def _summary(item: Mapping[str, Any]) -> str:
    takes = item.get("params") or ()
    return f"{item.get('summary') or item['name']}." + (
        f" Takes: {', '.join(takes)}." if takes else ""
    )


def _never_offered(operation: Operation) -> str:
    """Why the registry must not hold `operation` (_never's lists, re-checked at load)."""
    reason = DENY_OPERATIONS.get(operation.name)
    edge = operation.path.split("/")[2:]
    allowed = (
        operation.method == "GET"
        and operation.kind == "read"
        and ALLOWED_READS.get(operation.name) == operation.path
    )
    if reason is None and edge and not allowed:
        reason = denied_edge(f"{operation.name.split('.')[0]}.{edge[0]}")
    return f"never offered: {reason}" if reason else ""


def _malformed(operation: Operation, kind: Any, types: Mapping[str, TypeInfo]) -> str:
    if operation.kind not in ("read", "create", "update", "delete", "other"):
        return f"kind {operation.kind!r}"
    if (operation.kind in READS) != (operation.method == "GET"):
        return f"a {operation.kind} with {operation.method}"
    if operation.method not in ("GET", "POST", "DELETE"):
        return f"method {operation.method!r}"
    match = _PATH.fullmatch(operation.path)
    if match is None:
        return f"path {operation.path!r}"
    if kind not in types or (kind == "account") != (match.group(1) == "account"):
        return f"type {kind!r}"
    if kind != "account" and not types[kind].type_field:
        return f"type {kind!r} has no type field"
    return ""


def risk_reasons(
    operation: Operation,
    spec: Spec,
    body: Mapping[str, Any],
    current: Mapping[str, Any] | None,
    what: str = "object",
) -> list[str]:
    """Why a call is high risk, in words the person reads, naming the item (`what`) and the
    field; empty for a normal one. `current` is the object as it is (an update's), to tell a
    raise from a lowering. Keys are judged lowercased, at any depth."""
    reasons: list[str] = []
    what = what.removeprefix("the ")  # "on the ad account", never "on the the ad account"
    if operation.risk == "high":
        reasons.append(spec.why or "It can't be undone.")
    if operation.kind == "delete":
        reasons.append("Deleting can't be undone.")
    for path, key, value in _walk(body):
        said = str(value).upper() if key in _STATUS_KEYS else ""
        if said in ("DELETED", "ARCHIVED"):
            reasons.append(f"{path} {said} on the {what}: deleting or archiving can't be undone.")
        if said in ("ACTIVE", "ENABLED", "INHERITED_FROM_SOURCE"):
            reasons.append(
                f"{path} {said} on the {what}: it lets it serve and spend money, or act on its own."
            )
        if key == "pacing_type" and value not in ("standard", ["standard"]):
            reasons.append(
                f"{path} {_text(value)} on the {what}: delivery other than standard pacing can "
                "spend the budget faster."
            )
    edge = operation.path.split("/")[2] if operation.path.count("/") == 2 else ""
    paused_create = False
    if operation.kind == "create" and edge in _SERVING:
        status = str(body.get("status") or body.get("status_option") or "").upper()
        paused_create = status == "PAUSED"
        if not paused_create:
            reasons.append(
                "Facebook starts it active unless it is created paused (status PAUSED): it may "
                "serve and spend money."
            )
    if (
        operation.kind == "create"
        and edge == "adrules_library"
        and str(body.get("status") or "").upper() != "DISABLED"
    ):
        reasons.append(
            "A new rule is enabled unless created disabled (status DISABLED): it changes ads "
            "and budgets on its own."
        )
    if operation.kind == "update" and spec.type == "adrule":
        stays_off = (
            str((current or {}).get("status") or "").upper() == "DISABLED"
            and str(body.get("status") or "DISABLED").upper() == "DISABLED"
        )
        for key in _RULE_SPECS:
            if key in body and not stays_off:
                reasons.append(
                    f"{key} of the {what}, which is or will be enabled: the rule changes ads "
                    "and budgets on its own."
                )
    reasons += _money_reasons(operation, body, current, what, paused_create)
    reasons += _delivery_reasons(operation, body, what)
    reasons += _routine_reasons(operation, spec, body)
    return list(dict.fromkeys(reasons))


def _delivery_reasons(operation: Operation, body: Mapping[str, Any], what: str) -> list[str]:
    """Why a change of when something serves, its value rules, what an ad publishes or where it
    sends people is high risk (any depth)."""
    reasons: list[str] = []
    for path, key, value in _walk(body):
        if _SCHEDULE.fullmatch(key):
            reasons.append(
                f"{path} {_text(value)} on the {what}: a new start or end can let it serve and "
                "spend money again, or start sooner."
            )
        if key in _VALUE_RULES:
            reasons.append(
                f"{path} {_text(value)} on the {what}: value rules raise bids for some people, "
                "which can raise the cost per result."
            )
        if key in _CLICK_KEYS:
            reasons.append(
                f"{path} {_text(value)} on the {what}: it changes where the ad sends people or "
                "what it tracks."
            )
        if key == "creative" and operation.kind == "update" and path == key:
            reasons.append(
                f"creative {_text(value)} on the {what}: it changes what the ad publishes and "
                "where it sends people."
            )
    return reasons


_CREATE_ONLY = frozenset({"objective", "special_ad_categories"})


def _routine_reasons(operation: Operation, spec: Spec, body: Mapping[str, Any]) -> list[str]:
    """The net under the classifiers (`_reviewed`): a change is normal only when its operation is
    on ROUTINE and every key it sets is on BENIGN. A rule's specs are judged by the rule's own
    classifier (high unless the rule is and stays disabled)."""
    if operation.kind in READS:
        return []
    reasons: list[str] = []
    if operation.name not in ROUTINE and operation.risk != "high":
        why = NOT_ROUTINE.get(operation.name, "nobody has reviewed it yet")
        reasons.append(f"{operation.name} is not on the reviewed list of routine changes: {why}.")
    rule = spec.type == "adrule" or operation.path.endswith("/adrules_library")
    judged = {k: v for k, v in body.items() if not (rule and str(k).lower() in _RULE_SPECS)}
    fields = unreviewed(judged, BENIGN)
    if operation.kind == "update":
        # a campaign's objective and special ad categories (a legal declaration) are reviewed
        # only as it is created
        fields = sorted({*fields, *(k for k in body if str(k).lower() in _CREATE_ONLY)})
    if fields:
        shown = ", ".join(fields[:12]) + (", …" if len(fields) > 12 else "")
        reasons.append(f"Not on the reviewed list of routine changes (fields: {shown}).")
    sharing = [v for k, v in body.items() if str(k).lower() == _SHARING]
    if sharing and (operation.kind != "create" or any(_on(v) for v in sharing)):
        reasons.append(
            "It turns on or changes ad set budget sharing: up to 20% of one ad set's budget can "
            "then go to another ad set of the campaign. Only off, on a new campaign, is routine."
        )
    return reasons


_SHARING = "is_adset_budget_sharing_enabled"


def _on(value: Any) -> bool:
    """Whether a flag is on: anything but false, 0 or an empty value (fail closed)."""
    return str(value).strip().lower() not in ("false", "0", "")


def _money_reasons(
    operation: Operation,
    body: Mapping[str, Any],
    current: Mapping[str, Any] | None,
    what: str,
    paused_create: bool,
) -> list[str]:
    """Why a budget, spend cap, minimum spend or bid in `body` is high risk. An update: a raise of
    a top-level amount, any other change of a money key; a creation: any money key unless it is
    a campaign, ad set or ad created paused, and any nested one."""
    reasons: list[str] = []
    now = current or {}
    for path, key, value in _walk(body):
        if not _MONEY_KEY.search(key):
            continue
        top = path == key
        if operation.kind == "create" and top and paused_create:
            continue
        if operation.kind == "update" and top:
            before, after = _minor(now.get(key)), _minor(value)
            if key in _BUDGETS or key == "bid_amount":
                if after > before:
                    gain = "pay more per result" if key == "bid_amount" else "spend more money"
                    reasons.append(f"A higher {key} lets the {what} {gain}.")
                continue
            if key in _SPEND_CAPS:
                if before and (after > before or not after):
                    reasons.append(f"A higher or removed {key} lets the {what} spend more money.")
                continue
            if key in _SPEND_TARGETS:
                if after > before:
                    reasons.append(f"A higher {key} makes the {what} spend more of its budget.")
                continue
            if key in now and now.get(key) == value:
                continue
        reasons.append(
            f"{path} changes how much the {what} spends or bids: it can spend more money."
        )
    return reasons


def _walk(value: Any, path: str = "") -> Iterable[tuple[str, str, Any]]:
    """(path, lowercased key, value) for every key at any depth, such as
    `adset_spec.daily_budget`."""
    if isinstance(value, Mapping):
        for key, item in value.items():
            where = f"{path}.{key}" if path else str(key)
            yield where, str(key).lower(), item
            yield from _walk(item, where)
    elif isinstance(value, list):
        for item in value:
            yield from _walk(item, path)


def _check_shapes(body: Mapping[str, Any], operation: Operation) -> None:
    """Refuses what the risk can't be judged on: a status that is not text, a key spelt with
    capitals where its lowercase is guarded, budget schedules and ad set budgets set through the
    campaign, a budget inside a nested spec of an update, and an amount that is not a whole
    number of minor units."""
    for path, key, value in _walk(body):
        name = path.rsplit(".", 1)[-1]
        guarded = key in _STATUS_KEYS or key in _UNCAPPED or bool(_MONEY_KEY.search(key))
        if guarded and name != key:
            raise _refused(f"{path}: write the parameter's name in lowercase ({key}).")
        if key in _STATUS_KEYS and (not isinstance(value, str) or value not in _STATUS_WORDS):
            raise _refused(
                f"{path} is a status, a word such as PAUSED, written exactly: one of "
                f"{', '.join(sorted(_STATUS_WORDS))}."
            )
        if key in _UNCAPPED:
            raise _refused(_UNCAPPED[key])
        if operation.kind == "update" and path != key and (key in _BUDGETS or key == "budget"):
            raise _refused(
                f"{path} sets a budget inside a spec, which can't be checked against its cap: "
                "set it on the campaign or ad set itself."
            )
    for key in _AMOUNTS:
        if key in body and not re.fullmatch(r"[0-9]{1,15}", str(body[key])):
            raise _refused(
                f"{key} is a whole number in the account currency's minor unit, such as "
                "5000 for 50.00 PLN or 5000 for 5,000 JPY."
            )


def _check_call_takes(operation: Operation, spec: Spec, body: Mapping[str, Any]) -> None:
    """A change's own parameters are the operation's (its Takes: list): any other is refused."""
    for key in body:
        if key not in spec.params:
            takes = [p for p in spec.params if p not in RESERVED]
            listed = (
                f": it takes {', '.join(takes)}."
                if 0 < len(takes) <= 20
                else ": list_operations names what it takes."
                if takes
                else ": it takes none."
            )
            raise _refused(f"{operation.name} takes no parameter {key}{listed}")


class ReadParams(Params):
    operation: str = Field(
        pattern=_OPERATION,
        description="A read's name from list_operations (kind read), such as account.campaigns."
        "list, campaign.get or account.insights.list.",
    )
    id: str | None = Field(
        default=None,
        pattern=_ID,
        description="The object's id (digits) for an operation on `{id}`; leave it out for one "
        "on the ad account (`{account}`).",
    )
    fields: list[str] | None = Field(
        default=None,
        max_length=200,
        description="The fields to answer, Graph's names (with expansions such as "
        "campaign{name,status} and modifiers such as insights.date_preset(last_7d){spend}, "
        ".limit(5), .breakdowns(age,gender), .time_range({since:2026-11-01,until:2026-11-07})); "
        "without them, id, name and status where the item has them.",
    )
    params: dict[str, Any] | None = Field(
        default=None,
        description="Other parameters the operation takes (its Takes: list), such as "
        "filtering, effective_status, time_range, date_preset, level or breakdowns.",
    )
    limit: int = Field(default=50, ge=1, le=MAX_PAGE, description="Items in one page of a list.")
    after: str | None = Field(
        default=None,
        pattern=r"^[A-Za-z0-9_=-]{1,1000}$",
        description="The `after` cursor of the previous page, for the next one.",
    )


class ApiRead(_Graph, Read[ReadParams]):
    """Reads anything the Facebook Marketing API shows in the ad account: one object (`.get`)
    or one page of a list (`.list`), such as campaigns with their fields, insights with
    breakdowns, creatives, audiences, rules or the activity log. Pick the operation with
    list_operations (kind read) and its reference page for the fields and parameters. A list
    answers `data` and, when there are more, `after`: pass it for the next page. When
    more_items is above 0, items of this page were left out to fit: ask again with a smaller
    limit or fewer fields. A preview (ad.previews.list, adcreative.previews.list,
    account.generatepreviews.list) answers its link to look at the ad in `body`, and
    account.users.list the names and tasks of the people with access to this ad account. Other
    logins, signed links, people's data, billing, and activity-log events about access or billing
    are left out of the answer. Never changes anything."""

    _wrap = staticmethod(read_error)

    name = "api_read"
    title = "Read anything in the Facebook Marketing API"
    params = ReadParams

    def __init__(self, registry: Registry, sleep: Callable[[float], None]) -> None:
        super().__init__(sleep)
        self._registry = registry

    def run(self, settings: Mapping[str, str], params: ReadParams, ctx: Ctx) -> Any:
        operation, spec = _operation(self._registry, params.operation)
        if operation.kind not in READS or operation.method != "GET":
            raise _refused(
                f"{operation.name} changes things: make it with api_call (it needs Editing)."
            )
        granted = _target(settings).removeprefix("act_")
        query = canonical(dict(params.params or {}))
        _check_names(query)
        fields = list(params.fields or [])
        _check_url_safe(query)
        _check_accounts({"params": query, "fields": fields}, granted)
        _check_takes(operation, spec, query)
        target = _items(operation.name)
        sent = [e.text() for e in check_fields(fields, self._registry, target)]
        sent = sent or _default_fields(self._registry, target)
        rows_checked = _rows_checked(self._registry, operation, target)
        needed = ["account_id"] if rows_checked else []
        needed += ["event_type"] if target == "AdActivity" else []
        sent += [n for n in needed if n not in sent]
        path = _path(self, self._registry, settings, operation, spec, params.id, ctx)
        _check_owned(self, settings, query, _OWNED_READ, ctx)
        if target == "AdPreview":
            _check_preview_bound(operation, query)
        query["fields"] = ",".join(sent)
        if operation.name.endswith(".list"):
            query["limit"] = params.limit
            if params.after:
                query["after"] = params.after
        answer = _rows(_paged(self._get(path, query, ctx)), target, rows_checked, granted)
        token = stored_token(ctx)
        if target == "AdPreview":
            shown = _scrubbed(redact(redact(answer, _PREVIEW_HIDDEN), HIDDEN), token)
            return _with_preview_links(answer, shown, token)
        shown = _scrubbed(redact(answer, HIDDEN), token)
        if target in ANSWER_ONLY:
            return _only(shown, ANSWER_ONLY[target])
        return shown


class CallParams(Params):
    operation: str = Field(
        pattern=_OPERATION,
        description="A change's name from list_operations (kind create, update, delete or "
        "other), such as account.campaigns.create, campaign.update or ad.delete.",
    )
    id: str | None = Field(
        default=None,
        pattern=_ID,
        description="The object's id (digits) for an operation on `{id}`; leave it out for one "
        "on the ad account (`{account}`).",
    )
    body: dict[str, Any] = Field(
        default_factory=dict,
        description="The parameters, Graph's names and values (its Takes: list), such as "
        '{"name": "Spring sale", "objective": "OUTCOME_TRAFFIC", "status": "PAUSED", '
        '"special_ad_categories": []}. Budgets are integers in the currency\'s minor unit '
        "(5000 for 50.00 PLN).",
    )


class ApiCall(_Graph, Action[CallParams]):
    """Makes any change the Facebook Marketing API allows in the ad account: create, update or
    delete campaigns, ad sets, ads, creatives, images, videos, audiences, conversions and rules,
    copy them, start an async report. Pick the operation with list_operations and its reference page
    for the body. Create campaigns, ad sets and ads with status PAUSED unless the user asked for
    them to run. Enabling, deleting, archiving, raising a budget, spend cap or bid, pacing other
    than standard, a new start or end, value rules, a new creative, link or tracking, changing an
    enabled rule, and any change that is not a reviewed routine one (renames, labels, pausing,
    lowering, paused creates and copies, image uploads, async reports) are high risk: the preview
    says so and the user must confirm. A daily or lifetime budget raise is at most double the
    budget of 24 hours ago;
    a budget the object doesn't have yet, budget schedules and ad set budgets set on the
    campaign are refused (Ads Manager does those). Never changes who has access to the account,
    its billing or its links to other accounts."""

    name = "api_call"
    title = "Make any change the Facebook Marketing API allows"
    params = CallParams

    def __init__(self, registry: Registry, sleep: Callable[[float], None]) -> None:
        super().__init__(sleep)
        self._registry = registry

    def plan(self, settings: Mapping[str, str], params: CallParams, ctx: Ctx) -> Planned:
        operation, spec = _operation(self._registry, params.operation)
        if operation.kind in READS or operation.method == "GET":
            raise _refused(f"{operation.name} only reads: use api_read.")
        granted = _target(settings).removeprefix("act_")
        body = canonical(dict(params.body))
        _check_names(body)
        if operation.method == "DELETE":
            _check_url_safe(body)  # a delete's parameters go in the URL
        else:
            _check_text(body)
        _check_accounts(body, granted)
        _check_shapes(body, operation)
        _check_call_takes(operation, spec, body)
        path = _path(self, self._registry, settings, operation, spec, params.id, ctx, check=False)
        current = self._current(settings, spec, params.id, operation, body, ctx)
        _check_owned(self, settings, body, _OWNED, ctx)
        state: dict[str, Any] = dict(current or {})
        if operation.kind == "update" and current is not None:
            state.update(self._budget_caps(settings, spec, params.id or "", body, current, ctx))
        what = (
            "the ad account"
            if params.id is None
            else _named(
                _TYPE_WORDS.get(spec.type, spec.type), (current or {}).get("name"), params.id
            )
        )
        planned = Planned(
            change=Change(
                summary=f"{_VERBS[operation.kind]} ({operation.name}) on {what}.",
                lines=_lines(operation, body, current, what),
                notes=_notes(operation, spec),
            ),
            requests={
                "operation": operation.name,
                "method": operation.method,
                "path": list(path),
                "params": body,
            },
            state=state,
        )
        reasons = risk_reasons(
            operation, spec, body, current if operation.kind == "update" else None, what
        )
        return risky(planned, *reasons) if reasons else planned

    def check(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> None:
        request = planned.requests
        spec = self._registry.specs.get(request["operation"])
        if request["method"] == "POST" and spec is not None and spec.validate_only:
            self._call(request, ctx, validate=True)

    def apply(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> Change:
        answer = self._call(planned.requests, ctx, validate=False)
        said = json.dumps(
            _scrubbed(redact(answer, HIDDEN), stored_token(ctx)), separators=(",", ":")
        )
        if len(said) > _NOTE_CHARS:
            said = said[:_NOTE_CHARS] + "…"
        notes = [n for n in planned.change.notes if n not in (_NO_CHECK, _NO_CHECK_DELETE)]
        return planned.change.model_copy(update={"notes": [*notes, f"Facebook answered: {said}"]})

    def _call(self, request: Mapping[str, Any], ctx: Ctx, *, validate: bool) -> Any:
        """One request, never retried: a lost apply may hide a change made."""
        api = connect(stored_token(ctx), ctx)
        body = dict(request["params"])
        if validate:
            body["execution_options"] = ["validate_only"]
        try:
            return api.call(request["method"], tuple(request["path"]), params=body).json()
        except Exception as exc:
            error = change_error(exc)
            if not validate and error.kind is ErrorKind.RETRYABLE:
                raise OutcomeUnknown(str(error), user_message=_UNKNOWN) from exc
            raise error from exc

    def _current(
        self,
        settings: Mapping[str, str],
        spec: Spec,
        object_id: str | None,
        operation: Operation,
        body: Mapping[str, Any],
        ctx: Ctx,
    ) -> dict[str, Any] | None:
        """The object the call names, read and checked to be in the account (None for a call on
        the account): its name and status, and the fields the body changes."""
        if object_id is None:
            return None
        info = self._registry.types[spec.type]
        wanted: list[str] = [f for f in ("name", "status") if f in info.fields]
        if operation.kind == "update":
            wanted += [k for k in body if k in info.fields and k not in wanted]
            if any(k in body for k in _BUDGETS):
                wanted += [
                    f for f in (*_BUDGETS, "updated_time") if f in info.fields and f not in wanted
                ]
        found = self._in_account(
            settings,
            object_id,
            ",".join([info.type_field, *wanted]),
            _not_here(spec.type, object_id),
            ctx,
        )
        return {k: found.get(k) for k in wanted}

    def _budget_caps(
        self,
        settings: Mapping[str, str],
        spec: Spec,
        object_id: str,
        body: Mapping[str, Any],
        current: Mapping[str, Any],
        ctx: Ctx,
    ) -> dict[str, Any]:
        """Refuses a budget raised past its cap, or one the object doesn't have yet (a budget
        moved to another level or type: its cap can't be checked); answers what the cap was
        judged on."""
        state: dict[str, Any] = {}
        named = _named(_TYPE_WORDS.get(spec.type, spec.type), current.get("name"), object_id)
        for key in _BUDGETS:
            if key not in body:
                continue
            before, after = _minor(current.get(key)), _minor(body[key])
            if after <= before:
                continue
            word = key.removesuffix("_budget")
            if not before:
                raise _refused(
                    f"The {named} has no {word} budget now, so a new one (a budget moved from "
                    "the campaign to its ad sets or back, or from daily to lifetime) can't be "
                    "checked against its cap: set it in Ads Manager."
                )
            currency = self._currency(settings, ctx)
            if key == "daily_budget":
                state["a_day_ago"] = self._capped_raise(
                    settings,
                    object_id,
                    named,
                    before,
                    after,
                    current.get("updated_time"),
                    currency,
                    ctx,
                )
                continue
            start = self._budget_a_day_ago(
                settings, object_id, before, current.get("updated_time"), ctx
            )
            if after > start * MAX_RAISE:
                raise _refused(
                    f"A change here at most doubles the lifetime budget of 24 hours ago: at most "
                    f"{_money(start * MAX_RAISE, currency)} for the {named}: it was "
                    f"{_money(start, currency)} 24 hours ago and is {_money(before, currency)} "
                    "now. Ask again tomorrow, or make a bigger raise in Ads Manager."
                )
            state["lifetime_a_day_ago"] = start
        return state

    def _currency(self, settings: Mapping[str, str], ctx: Ctx) -> str:
        return str(
            self._get((_target(settings),), {"fields": "currency"}, ctx).get("currency") or ""
        )


_TYPE_WORDS = {
    "campaign": "campaign",
    "adset": "ad set",
    "ad": "ad",
    "adcreative": "creative",
    "customaudience": "custom audience",
    "customconversion": "custom conversion",
    "adrule": "rule",
    "adreportrun": "report",
}
_VERBS: dict[str, str] = {
    "create": "Create",
    "update": "Update",
    "delete": "Delete",
    "other": "Run",
}


def _operation(registry: Registry, name: str) -> tuple[Operation, Spec]:
    reason = registry.surface.denied.get(name)
    if reason is not None:
        raise _refused(f"Pipelinica doesn't offer {name}: {reason}.")
    operation = registry.surface.get(name)
    if operation is None:
        raise _refused(
            f"Facebook Ads has no operation {name!r} here: find it with list_operations "
            "(search for a word of it)."
        )
    return operation, registry.specs[name]


def _path(
    action: _Graph,
    registry: Registry,
    settings: Mapping[str, str],
    operation: Operation,
    spec: Spec,
    object_id: str | None,
    ctx: Ctx,
    *,
    check: bool = True,
) -> tuple[str, ...]:
    """The request's path: the granted account's, or the client's object's once it is read and
    found in the account (`check`)."""
    on_account = operation.path.startswith("/{account}")
    if on_account and object_id is not None:
        raise _refused(f"{operation.name} acts on the ad account itself: leave id out.")
    if on_account:
        return (_target(settings), *_edge(operation))
    if object_id is None:
        raise _refused(f"{operation.name} acts on one object: pass its id (digits).")
    try:
        safe = segment(object_id)
    except ValueError:
        raise _refused(f"{object_id[:40]!r} is not an id (digits).") from None
    if not re.fullmatch(_ID, safe):
        raise _refused(f"{object_id[:40]!r} is not an id (digits).")
    if check:
        info = registry.types[spec.type]
        action._in_account(settings, safe, info.type_field, _not_here(spec.type, safe), ctx)
    return (safe, *_edge(operation))


def _edge(operation: Operation) -> tuple[str, ...]:
    parts = operation.path.split("/")[2:]
    return tuple(segment(p) for p in parts)


def _not_here(kind: str, object_id: str) -> str:
    return f"There is no {_TYPE_WORDS.get(kind, kind)} {object_id} in this ad account."


def _check_names(values: Mapping[str, Any]) -> None:
    for key in values:
        if not _NAME.fullmatch(str(key)):
            raise _refused(f"{str(key)[:40]!r} is not a parameter's name (lowercase, _).")
        if key in RESERVED:
            raise _refused(_reserved(str(key)))


def _reserved(key: str) -> str:
    if key in ("fields", "limit", "after"):
        return f"Pass {key} as api_read's own {key}, not in params."
    if key == "execution_options":
        return "The preview checks a change without making it: leave execution_options out."
    return f"{key} is not a parameter Pipelinica passes on."


def _items(operation_name: str) -> str | None:
    """What a read answers: the registry's type name for a class it describes, else the SDK
    class (`_reviewed.ITEM_CLASS`), judged against its reviewed field list; None for a read the
    lists don't know (it answers id only)."""
    klass = ITEM_CLASS.get(operation_name)
    return DESCRIBED.get(klass, klass) if klass else None


def _default_fields(registry: Registry, target: str | None) -> list[str]:
    """The fields sent when the client names none: never Graph's own defaults, which nothing
    judged."""
    target = target or ""
    info = registry.types.get(target)
    allowed = info.fields if info else ITEM_FIELDS.get(target, frozenset({"id"}))
    if target in DEFAULT_FIELDS:
        return list(DEFAULT_FIELDS[target])
    chosen: list[str] = [f for f in ("id", "name", "status") if f in allowed]
    return chosen or sorted(allowed)


def _rows_checked(registry: Registry, operation: Operation, target: str | None) -> bool:
    """Whether a list's rows are each checked to be the granted account's: the items of an
    object's edge that the registry describes with an account_id (an audience's ads may be other
    accounts' ads, if it is shared)."""
    info = registry.types.get(target or "")
    return (
        operation.path.startswith("/{id}/")
        and info is not None
        and target != "account"
        and "account_id" in info.fields
    )


def _rows(
    answer: dict[str, Any], target: str | None, rows_checked: bool, granted: str
) -> dict[str, Any]:
    """A list's page without the rows that may not be answered: activity-log events not on the
    reviewed list (who was given access, billing, funding, ...) and rows of another account."""
    data = answer.get("data")
    if not isinstance(data, list) or not (rows_checked or target == "AdActivity"):
        return answer

    def shown(row: Any) -> bool:
        if not isinstance(row, Mapping):
            return False
        if target == "AdActivity" and str(row.get("event_type") or "") not in ACTIVITY_SHOWN:
            return False
        return not rows_checked or str(row.get("account_id") or "") == granted

    kept = [row for row in data if shown(row)]
    if len(kept) == len(data):
        return answer
    return {
        **answer,
        "data": kept,
        "left_out": f"{len(data) - len(kept)} items of this page about access, billing or "
        "another ad account were left out.",
    }


def check_fields(fields: list[str], registry: Registry, target: str | None) -> list["_Entry"]:
    """The fields parsed and judged: each is `target`'s own, or an edge the registry lists for
    it, also inside expansions `{...}` against the expanded items; none `_never.FIELD_NEVER`
    names. Items of a class the registry doesn't describe hold the plain fields of their reviewed
    list only. What is sent is written from what this returns, never from the client's text."""
    found: list[_Entry] = []
    for item in fields:
        if not _FIELD.fullmatch(item) or any(bad in item for bad in _UNSAFE):
            raise _refused(
                f"{item[:60]!r} is not a field (a name, or an expansion such as a{{b}}; no "
                "quotes or brackets: a filter goes in params)."
            )
        try:
            entries = _FieldParser(item).parse()
        except ValueError:
            raise _refused(
                f"{item[:60]!r} is not a field (a name, or an expansion such as a{{b}}; no "
                "quotes or brackets: a filter goes in params)."
            ) from None
        _judge_fields(entries, registry, target)
        found += entries
    return found


@dataclass(frozen=True)
class _Entry:
    name: str
    # (modifier, its argument as it is sent)
    modifiers: tuple[tuple[str, str], ...]
    expansion: tuple["_Entry", ...] | None

    def text(self) -> str:
        """The entry as Graph receives it, written from the parsed parts."""
        modifiers = "".join(f".{name}({argument})" for name, argument in self.modifiers)
        inner = (
            "{" + ",".join(e.text() for e in self.expansion) + "}"
            if self.expansion is not None
            else ""
        )
        return f"{self.name}{modifiers}{inner}"


class _FieldParser:
    """Graph's field syntax: `name`, `name{a,b{c}}`, modifiers such as `.limit(5)` or
    `.date_preset(last_7d)` before or after the expansion, items separated by commas. Each
    modifier's argument has the one shape `_MODIFIERS` gives it."""

    _WORD = re.compile(r" *([A-Za-z_][A-Za-z0-9_]{0,99})")

    def __init__(self, text: str) -> None:
        self._text = text
        self._at = 0

    def parse(self) -> tuple[_Entry, ...]:
        entries = self._entries()
        self._skip()
        if self._at != len(self._text):
            raise ValueError(self._text)
        return entries

    def _entries(self) -> tuple[_Entry, ...]:
        found = [self._entry()]
        while self._peek(","):
            self._at += 1
            found.append(self._entry())
        return tuple(found)

    def _entry(self) -> _Entry:
        name = self._word()
        modifiers: list[tuple[str, str]] = []
        expansion: tuple[_Entry, ...] | None = None
        while True:
            if self._peek("."):
                self._at += 1
                modifier = self._word()
                shape = _MODIFIERS.get(modifier)
                if shape is None:
                    raise ValueError(modifier)
                modifiers.append((modifier, self._argument(shape)))
            elif self._peek("{") and expansion is None:
                self._at += 1
                expansion = self._entries()
                self._expect("}")
            else:
                return _Entry(name, tuple(modifiers), expansion)

    def _word(self) -> str:
        match = self._WORD.match(self._text, self._at)
        if match is None:
            raise ValueError(self._text)
        self._at = match.end()
        return match.group(1)

    def _argument(self, shape: str) -> str:
        """A modifier's `( ... )` of `shape`, as it is sent."""
        self._expect("(")
        if shape == "range":
            self._expect("{")
            since = self._dated("since")
            self._expect(",")
            until = self._dated("until")
            self._expect("}")
            self._expect(")")
            return json.dumps({"since": since, "until": until}, separators=(",", ":"))
        end = self._text.find(")", self._at)
        if end < 0:
            raise ValueError(self._text)
        words = [w.strip(" ") for w in self._text[self._at : end].split(",")]
        self._at = end + 1
        if (shape != "words" and len(words) != 1) or not all(
            _ARGUMENT[shape].fullmatch(w) for w in words
        ):
            raise ValueError(self._text)
        return ",".join(words)

    def _dated(self, key: str) -> str:
        if self._word() != key:
            raise ValueError(self._text)
        self._expect(":")
        self._skip()
        match = _DATE.match(self._text, self._at)
        if match is None:
            raise ValueError(self._text)
        self._at = match.end()
        return match.group(0)

    def _expect(self, char: str) -> None:
        if not self._peek(char):
            raise ValueError(self._text)
        self._at += 1

    def _peek(self, char: str) -> bool:
        self._skip()
        return self._text.startswith(char, self._at)

    def _skip(self) -> None:
        while self._at < len(self._text) and self._text[self._at] == " ":
            self._at += 1


def _judge_fields(entries: Iterable[_Entry], registry: Registry, target: str | None) -> None:
    for entry in entries:
        name = entry.name
        if FIELD_NEVER.search(name.lower()):
            raise _refused(
                f"The field {name} is not read here: it is about access, the business, billing, "
                "people or logins."
            )
        info = registry.types.get(target or "")
        if info is None:
            _judge_plain(entry, target)
            continue
        inner: str | None
        edge = f"{target}.{name}.list"
        if name in info.fields:
            inner = _OBJECT_FIELDS.get(name)
            if entry.modifiers or (entry.expansion is not None and inner is None):
                raise _refused(
                    f"{name}: only an object or an edge is expanded or takes a modifier here; "
                    f"ask for {name} whole."
                )
        elif edge in registry.specs:
            if edge in OPERATION_ONLY:
                raise _refused(f"{name} is read with the operation {edge} itself, not inside it.")
            inner = _items(edge)
        else:
            raise _refused(
                f"{name} is not a field of a {_TYPE_WORDS.get(target or '', target)} here: use "
                "the operation's reference page for its fields."
            )
        if entry.expansion is not None:
            _judge_fields(entry.expansion, registry, inner)


def _judge_plain(entry: _Entry, klass: str | None) -> None:
    """A field of an item class the registry doesn't describe: a plain field of its reviewed
    list (`_reviewed.ITEM_FIELDS`; a class not listed answers id only)."""
    name = entry.name
    if entry.expansion is not None:
        raise _refused(
            f"{name}{{...}}: inside this expansion only plain fields are read, not further "
            "expansions."
        )
    if "account" in name.lower() and name not in _OWN_ACCOUNT_FIELDS:
        raise _refused(f"The field {name} is not read here: a read stays in this ad account.")
    if entry.modifiers or name not in ITEM_FIELDS.get(klass or "", frozenset({"id"})):
        raise _refused(
            f"The field {name} is not read here: it is not on the reviewed list of this item's "
            "fields (people's data, files and signed links are left out)."
        )


def _check_takes(operation: Operation, spec: Spec, query: Mapping[str, Any]) -> None:
    """A read's parameters are the operation's own (its Takes: list), never a business or user."""
    for key in query:
        if key in _NOT_HERE_KEYS:
            raise _refused(f"{key} is not passed here: a read stays in this ad account.")
        if key not in spec.params:
            takes = ", ".join(p for p in spec.params if p not in RESERVED | _NOT_HERE_KEYS)
            raise _refused(
                f"{operation.name} takes no parameter {key}"
                + (f": it takes {takes}." if takes else ".")
            )


def _check_url_safe(value: Any) -> None:
    for text in _all_strings(value):
        if any(bad in text for bad in _UNSAFE):
            raise _refused(
                f"{text[:60]!r} can't be passed: a value here has no URL, '..', '?', '#', '%', "
                "backslash or line break."
            )


def _check_text(value: Any) -> None:
    """A body's keys at any depth are plain names (its values may hold text and links)."""
    if isinstance(value, Mapping):
        for key, item in value.items():
            if any(bad in str(key) for bad in _UNSAFE) or len(str(key)) > 100:
                raise _refused(f"{str(key)[:40]!r} is not a parameter's name.")
            _check_text(item)
    elif isinstance(value, list):
        for item in value:
            _check_text(item)


def _check_accounts(value: Any, granted: str) -> None:
    for key, _ in _values_by_key(value, _NOT_HERE_KEYS_PATTERN):
        raise _refused(f"{key} is not passed here: a call stays in this ad account.")
    for key, named in _values_by_key(value, _ACCOUNT_KEY):
        for each in named if isinstance(named, list) else [named]:
            if isinstance(each, Mapping | list) or str(each).removeprefix("act_") != granted:
                raise _refused(
                    f"{key} {str(each)[:40]!r} is another ad account: a call here stays in this "
                    "ad account."
                )
    other = reaches_other_accounts(value, ACCOUNT_IN_TEXT, granted)
    if other:
        raise _refused(
            f"{other[0][:60]!r} names another ad account: a call here stays in this ad account."
        )


def _check_owned(
    action: _Graph,
    settings: Mapping[str, str],
    value: Mapping[str, Any],
    pattern: re.Pattern[str],
    ctx: Ctx,
) -> None:
    """Every campaign, ad set, ad, creative or audience `value` names (under a key `pattern`
    matches, or in a custom_audiences list) is in the ad account."""
    named: dict[str, str] = {}
    found = [
        *_values_by_key(value, pattern),
        *(
            (key, [a.get("id") if isinstance(a, Mapping) else a for a in _listed(item)])
            for key, item in _values_by_key(value, _AUDIENCE_LIST)
        ),
        *_audience_ids(value),
        *_object_refs(value),
    ]
    for key, item in found:
        for each in _listed(item):
            text = str(each)
            if isinstance(each, Mapping | list | bool) or not re.fullmatch(_ID, text):
                raise _refused(f"{key} is an id, digits: {text[:40]!r} is not one.")
            named.setdefault(text, key)
    if len(named) > MAX_OWNED:
        raise _refused(
            f"A call here names at most {MAX_OWNED} campaigns, ad sets, ads or audiences."
        )
    for object_id, key in named.items():
        action._in_account(
            settings, object_id, "", f"{key} {object_id} is not in this ad account.", ctx
        )


def _object_refs(value: Any) -> Iterable[tuple[str, Any]]:
    """(key, id) for every object named by a key `_OBJECT_REF` matches, given as its id
    (`creative: "777"`) or as `{"id": ...}`, at any depth (security review, round 3)."""
    for key, item in _values_by_key(value, _OBJECT_REF):
        if isinstance(item, Mapping):
            if "id" in item:
                yield f"{key}.id", item["id"]
            yield from _object_refs(item)
        elif not isinstance(item, list):
            yield key, item


def _audience_ids(value: Any, inside: bool = False) -> Iterable[tuple[str, Any]]:
    """(key, value) for every id-named key (`id`, `origin_ids`) under a key naming audiences,
    lookalikes or origins, at any depth."""
    if isinstance(value, Mapping):
        for key, item in value.items():
            low = str(key).lower()
            scoped = inside or bool(_AUDIENCE_SCOPE.fullmatch(low))
            if scoped and _ID_KEY.fullmatch(low):
                yield str(key), item
            elif isinstance(item, Mapping | list):
                yield from _audience_ids(item, scoped)
    elif isinstance(value, list):
        for item in value:
            yield from _audience_ids(item, inside)


def canonical(value: Any, key: str = "", depth: int = 0) -> Any:
    """`value` as Graph reads it, so every guard judges what Facebook acts on: text that starts
    with `{` or `[` is parsed as JSON (Graph and Meta's SDK treat it as the object it spells),
    at any depth. Refused: such text that doesn't parse or repeats a key, keys that are not
    plain ASCII names, and values JSON has no word for."""
    if depth > MAX_DEPTH:
        raise _refused("A value here is nested too deep.")
    if isinstance(value, str):
        if key in _TEXT_KEYS or _LEADING_BLANKS.sub("", value)[:1] not in ("{", "["):
            return value
        try:
            parsed = json.loads(value, object_pairs_hook=_unique)
        except ValueError:
            raise _refused(
                f"{key or 'A value'} {value[:40]!r} looks like JSON but isn't: pass it as an "
                "object or a list."
            ) from None
        return canonical(parsed, key, depth + 1)
    if value is None or isinstance(value, bool | int | float):
        return value
    if isinstance(value, Mapping):
        out: dict[str, Any] = {}
        for name, item in value.items():
            if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,100}", name):
                raise _refused(f"{str(name)[:40]!r} is not a parameter's name.")
            out[name] = canonical(item, name.lower(), depth + 1)
        return out
    if isinstance(value, list):
        return [canonical(item, key, depth + 1) for item in value]
    raise _refused(f"{key or 'A value'} is not text, a number, true or false, a list or an object.")


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    keys = [k for k, _ in pairs]
    if len(set(keys)) != len(keys):
        raise ValueError("a repeated key")
    return dict(pairs)


def _listed(value: Any) -> list[Any]:
    return value if isinstance(value, list) else [value]


def _values_by_key(value: Any, pattern: re.Pattern[str]) -> Iterable[tuple[str, Any]]:
    """(key, value) for every key `pattern` matches (lowercased), at any depth."""
    if isinstance(value, Mapping):
        for key, item in value.items():
            if pattern.fullmatch(str(key).lower()):
                yield str(key), item
            elif isinstance(item, Mapping | list):
                yield from _values_by_key(item, pattern)
    elif isinstance(value, list):
        for item in value:
            yield from _values_by_key(item, pattern)


def _all_strings(value: Any) -> Iterable[str]:
    if isinstance(value, str):
        yield value
    elif isinstance(value, Mapping):
        for key, item in value.items():
            yield str(key)
            yield from _all_strings(item)
    elif isinstance(value, list):
        for item in value:
            yield from _all_strings(item)


def _paged(answer: dict[str, Any]) -> dict[str, Any]:
    """A list's page with its `after` cursor only: Graph's `next` and `previous` links carry the
    login."""
    paging = answer.get("paging")
    if not isinstance(paging, Mapping):
        return answer
    rest = {k: v for k, v in answer.items() if k != "paging"}
    after = (paging.get("cursors") or {}).get("after")
    if paging.get("next") and after:
        rest["after"] = after
    return rest


def _scrubbed(value: Any, token: str) -> Any:
    """`value` without any text that holds the login (a report's download link does) or is a
    signed or expiring link (`_reviewed.SIGNED_TEXT`), whatever key it is under."""
    if isinstance(value, str):
        if (token and token in value) or "access_token" in value:
            return _LEFT_OUT
        return _SIGNED_OUT if SIGNED_TEXT.search(value) else value
    if isinstance(value, Mapping):
        return {k: _scrubbed(v, token) for k, v in value.items()}
    if isinstance(value, list):
        return [_scrubbed(v, token) for v in value]
    return value


def _check_preview_bound(operation: Operation, query: Mapping[str, Any]) -> None:
    """A preview renders only the granted account's own ad: no parameter that renders another
    object (`_PREVIEW_UNBOUND`), and generatepreviews' `creative` is exactly {creative_id} or
    {id} (its id is then read-checked in the account like every creative id)."""
    unbound = sorted(k for k in query if k in _PREVIEW_UNBOUND)
    if unbound:
        raise _refused(
            f"{unbound[0]} renders something other than this ad account's own ad: a preview "
            "here shows only the ad or creative itself."
        )
    if operation.name != "account.generatepreviews.list":
        return
    creative = query.get("creative")
    keys = set(creative) if isinstance(creative, Mapping) else set()
    value = creative.get(next(iter(keys))) if isinstance(creative, Mapping) and keys else None
    if (
        len(keys) != 1
        or not keys <= _PREVIEW_CREATIVE_KEYS
        or isinstance(value, bool)
        or not isinstance(value, str | int)
        or not re.fullmatch(_ID, str(value))
    ):
        raise _refused(
            'creative is {"creative_id": "<id>"} of a creative in this ad account, and nothing '
            "else: a preview here shows only this ad account's own creatives."
        )


def _with_preview_links(raw: Mapping[str, Any], shown: dict[str, Any], token: str) -> Any:
    """A preview read's answer (`shown`, redacted without any `body` and scrubbed) with each
    row's `body` put back: the raw body when it is exactly Meta's preview iframe
    (`_PREVIEW_BODY`) and holds no login, else `_SIGNED_OUT`. Nothing else is put back."""
    raw_rows, rows = raw.get("data"), shown.get("data")
    if not isinstance(raw_rows, list) or not isinstance(rows, list) or len(raw_rows) != len(rows):
        return shown
    out: list[Any] = []
    for before, row in zip(raw_rows, rows, strict=True):
        if isinstance(before, Mapping) and isinstance(row, Mapping) and "body" in before:
            body = before["body"]
            shows = (
                isinstance(body, str)
                and _PREVIEW_BODY.fullmatch(body) is not None
                and "access_token" not in body
                and not (token and token in body)
            )
            row = {**row, "body": body if shows else _SIGNED_OUT}
        out.append(row)
    return {**shown, "data": out}


def _plain(value: Any) -> Any:
    """A kept value as text, or a list of texts: anything nested inside it is dropped."""
    if isinstance(value, str):
        return value
    if isinstance(value, list):
        return [item for item in value if isinstance(item, str)]
    return ""


def _only(shown: Mapping[str, Any], allowed: frozenset[str]) -> dict[str, Any]:
    """A list's page whose rows keep only `allowed` keys (`_reviewed.ANSWER_ONLY`): whatever
    else Graph answers is left out, and so is a row that is not an object."""
    rows = shown.get("data")
    kept = [
        {k: _plain(v) for k, v in row.items() if k in allowed}
        for row in (rows if isinstance(rows, list) else [])
        if isinstance(row, Mapping)
    ]
    return {
        "data": kept,
        **{k: shown[k] for k in ("after", "left_out") if k in shown},
    }


def _lines(
    operation: Operation,
    body: Mapping[str, Any],
    current: Mapping[str, Any] | None,
    what: str,
) -> list[Line]:
    lines = [
        Line(
            what=str(key),
            before=_text((current or {}).get(key)) if operation.kind == "update" else "",
            after=_text(value),
        )
        for key, value in body.items()
    ]
    if operation.kind == "delete" and not body:
        lines.append(Line(what=what[0].upper() + what[1:], before="Exists", after="Deleted"))
    return lines


def _text(value: Any) -> str:
    if value is None:
        return ""
    text = value if isinstance(value, str) else json.dumps(value, separators=(",", ":"))
    return text if len(text) <= _LINE_CHARS else text[:_LINE_CHARS] + "…"


def _notes(operation: Operation, spec: Spec) -> list[str]:
    if operation.method == "DELETE":
        return [_NO_CHECK_DELETE]
    if not spec.validate_only:
        return [_NO_CHECK]
    return []
