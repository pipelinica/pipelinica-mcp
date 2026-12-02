"""The whole Google Ads API for AI clients (docs/mcp.md section 11, "The whole API"; owner,
2026-11-27): `api_read` (Reporting) runs any read the registry has, GAQL first; `api_call`
(Editing) runs any change it has, previewed with Google's `validateOnly` where the method takes
it and sent once on apply. The registry is `api_surface.json`, generated from Google's discovery
document by tools/google_ads_surface.py; access, account links and billing are never in it.

Scope: every call is under `customers/{account}` of the connector's settings (never the
client's), with the manager header exactly as the typed actions send it; a path value the
client names is one safe segment; a body naming another customer (`customers/N`, a
`customerId`) is refused. A body is refused unless it is written as the API reference writes it
(`canonical`): only the operation's own top-level fields, every key lowerCamelCase (Google also
reads snake_case, which the checks below would not see), a status or type as a name, never a
number. Risk (`classify`): a change is routine only on the reviewed lists of `_reviewed` (its
operation, the types it changes, every key it sets); anything else needs the user's
confirmation, naming the keys nobody reviewed. On top, with their own reasons: any removal,
anything set enabled, any create that can serve unless it is created PAUSED, new start or end
dates, a budget raise, a bid, target, bidding, conversion goal or value change, settings that
widen reach, tracking templates, final URLs and phone numbers, a video's privacy, uploads, and
the registry's own high-risk operations. A raise of a daily budget keeps set_daily_budget's limit
(`capped_raise`): at most double the budget of 24 hours ago, also when a campaign moves to a
bigger budget (with the call's own raises), when an experiment graduates onto one, and refused
for a budget campaigns moved onto in the last 24 hours. Applying Google's budget
recommendations, or subscribing to them, is refused: it would bypass that limit. A lead form's
delivery (webhook URL, secret) is never set: it sends leads' personal data. GAQL never reads
access invitations, who made a change, account links, billing, or leads' and people's personal
data (the registry's `gaql_denied`), and every answer drops the keys `_reviewed.HIDDEN` finds
(secrets, signed URLs, people's contact data, billing), whatever route asked. One exception
(owner, 2026-11-27): the users of the granted account (`customer_user_access`: e-mail, role,
since when; never who invited them) are read by a query of that resource alone (`_gaql`), and
its answer keeps their e-mail key (`_users_answer`); the AI provider sees colleagues' e-mails."""

import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Any, Final
from urllib.parse import urlencode
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import requests
from pydantic import Field

from pipelinica.connectors.base import ConnectorError, Ctx, ErrorKind
from pipelinica.connectors.google_ads import _actions
from pipelinica.connectors.google_ads._actions import (
    _UNKNOWN,
    CHANGE_EVENTS,
    RAISE_WINDOW,
    _GoogleAdsAction,
    _money,
    _refused,
    _target,
    capped_raise,
    change_error,
)
from pipelinica.connectors.google_ads._errors import RATE_LIMITED, TRANSIENT, api_error, codes
from pipelinica.connectors.google_ads._errors import messages as error_messages
from pipelinica.connectors.google_ads._reviewed import BENIGN, HIDDEN, ROUTINE_OPS, ROUTINE_TYPES
from pipelinica.connectors.kit.actions import (
    Change,
    Line,
    OutcomeUnknown,
    Params,
    Planned,
    risky,
)
from pipelinica.connectors.kit.reads import Read
from pipelinica.connectors.kit.surface import Kind, Operation, Surface, redact, segment, unreviewed
from pipelinica.connectors.kit.surface import reaches_other_accounts as _other_accounts

REGISTRY = Path(__file__).with_name("api_surface.json")
SEARCH: Final = "googleAds.search"
# One read's answer, as the MCP's own limit (mcp/tools.py MAX_ROW_CHARS): GAQL pages stop there.
MAX_READ_CHARS = 30_000
# Lines a preview shows; the rest are counted in a note.
MAX_LINES = 50
_KINDS: frozenset[str] = frozenset({"read", "create", "update", "delete", "other"})
_METHODS = frozenset({"GET", "POST", "DELETE", "PATCH"})
_TEMPLATE = re.compile(r"^customers/\{account\}([/:][A-Za-z0-9_~.:{}/-]*)?$")
# Any digits (also non-ASCII ones) after customers/: anything but the granted account is refused.
_CUSTOMER = re.compile(r"customers/(\d+)")
_CUSTOMER_KEY = re.compile(r"(?i)customer_?id$")
_UNSAFE = re.compile(r"[\r\n\x00]")
# An id in a resource name as this module accepts it: ASCII digits, no leading zero.
_NUMBER = r"[1-9][0-9]*"
# A `{service}:mutate` body: Google's one call that creates, updates and removes.
_VERBS = ("create", "update", "remove")
# Creates that can't serve, or change what serves or bids, by themselves: labels, containers,
# definitions, plans, drafts and experiments (which serve only when scheduled, high risk). Any
# other create is high risk unless it is created PAUSED (Google enables what has no status), or
# is a negative criterion (which only excludes). Fails closed: a new type is high risk.
NEVER_SERVES = frozenset(
    {
        "adGroupAdLabel",
        "adGroupCriterionLabel",
        "adGroupLabel",
        "campaignLabel",
        "customerLabel",
        "label",
        "adGroupCriterionCustomizer",
        "adGroupCustomizer",
        "campaignCustomizer",
        "customerCustomizer",
        "customizerAttribute",
        "adParameter",
        "asset",
        "assetSet",
        "audience",
        "batchJob",
        "biddingStrategy",
        "campaignBudget",
        "campaignDraft",
        "campaignGroup",
        "conversionCustomVariable",
        "customAudience",
        "customInterest",
        "customerNegativeCriterion",
        "experiment",
        "experimentArm",
        "keywordPlan",
        "keywordPlanAdGroup",
        "keywordPlanAdGroupKeyword",
        "keywordPlanCampaign",
        "keywordPlanCampaignKeyword",
        "remarketingAction",
        "sharedSet",
        "userList",
        "userListCustomerType",
    }
)
STOPPED = frozenset({"PAUSED"})
_CRITERIA = frozenset({"campaignCriterion", "adGroupCriterion"})
ON = frozenset({"ENABLED", "ACTIVE"})
# Creates and updates that set what Smart Bidding bids for, or how much a conversion is worth.
VALUE_TYPES = frozenset(
    {
        "conversionAction",
        "conversionValueRule",
        "conversionValueRuleSet",
        "biddingSeasonalityAdjustment",
        "biddingDataExclusion",
        "customerConversionGoal",
        "campaignConversionGoal",
        "conversionGoalCampaignConfig",
        "customConversionGoal",
        "goal",
        "campaignGoalConfig",
    }
)
# Dates that, changed, can make an ended or scheduled item serve again.
DATES = frozenset({"startDate", "endDate", "startDateTime", "endDateTime"})
# A lead form's delivery: every later lead's name, e-mail and phone goes to the webhook URL.
LEAD_DELIVERY = frozenset({"deliveryMethods", "advertiserWebhookUrl", "googleSecret"})
OFF_FOR_GOOD = frozenset({"REMOVED", "ARCHIVED"})
# Operations in a googleAds:mutate (or a batch job) that commit spend whatever they hold.
HIGH_TYPES = {"bookCampaigns": "It books campaigns, which commits spend."}
# Names never offered (access, account links, billing, accounts), as DENY_WORDS of
# tools/google_ads_surface.py: checked again on every registry operation (`load`) and on every
# operation type in a googleAds:mutate.
_DENIED_TYPES = re.compile(
    r"(?i)(useraccess|managerlink|clientlink|accountlink|productlink|datalink|analyticslink|"
    r"billing|payment|invoice|accountbudget|incentive|identityverification|multipartyauth|"
    r"customerclient|localserviceslead|leadconversation|leadfeedback)"
)
# A body key as the API reference writes it; a status or type as an enum name.
_KEY = re.compile(r"[a-z][A-Za-z0-9]*")
_ENUM = re.compile(r"[A-Za-z][A-Za-z0-9_]*")
# Fields that set how much is spent per click, view or conversion (bids, targets, modifiers),
# and the bidding schemes (or a portfolio strategy) a campaign bids with.
_SPEND_RATE = re.compile(
    r"(?:(?:Bid|BidCeiling|Cpa|Cpc|Cpm|Cpv|Spend)Micros|[tT]argetRoas|[bB]idModifier|"
    r"locationFractionMicros|conversionRateModifier)$"
)
BIDDING = frozenset(
    {
        "biddingStrategy",
        "commission",
        "fixedCpm",
        "manualCpa",
        "manualCpc",
        "manualCpm",
        "manualCpv",
        "maximizeConversionValue",
        "maximizeConversions",
        "percentCpc",
        "targetCpa",
        "targetCpc",
        "targetCpm",
        "targetCpv",
        "targetImpressionShare",
        "targetRoas",
        "targetSpend",
    }
)
# Settings that widen where and to whom something serves, so it buys new traffic (round 3).
REACH = frozenset(
    {
        "aiMaxSetting",
        "networkSettings",
        "keywordMatchType",
        "geoTargetTypeSetting",
        "urlExpansionOptOut",
        "optimizedTargetingEnabled",
        "assetAutomationSettings",
        "targetingSetting",
    }
)
# A campaign's own conversion goal fields: what Smart Bidding optimizes for (round 3).
GOALS = frozenset({"selectiveOptimization", "biddingStrategyGoalType", "optimizationGoalSetting"})
# Where paid clicks and calls go: tracking templates, final URLs, a Smart campaign's phone.
REDIRECTS = frozenset(
    {
        "trackingUrlTemplate",
        "finalUrlSuffix",
        "urlCustomParameters",
        "finalUrls",
        "finalMobileUrls",
        "finalUrl",
        "phoneNumber",
    }
)
# Uploads of people's data or conversions: previews and records show counts, never the rows.
UPLOADS = ("customers.upload", "offlineUserDataJobs.")
# The users of the granted account (owner, 2026-11-27: e-mails and roles, the granted account
# only; Google scopes the resource to the customer the call names). A query of it names only
# these fields and FROM it alone (the inviter's e-mail, passkey and multi-party review fields, or
# a new one, are refused: the inviter may have no access to the account); only its answer keeps
# USER_EMAILS, every other answer drops them.
USERS: Final = "customer_user_access"
USER_FIELDS = frozenset(
    f"{USERS}.{field}"
    for field in (
        "resource_name",
        "user_id",
        "email_address",
        "access_role",
        "access_creation_date_time",
    )
)
USER_EMAILS = ("emailAddress",)
# A users query needs no other character: no text value, no wildcard, no LIKE pattern.
_USERS_CHARS = re.compile(r"[A-Za-z0-9_.,\s=<>()!-]*")
# What may follow the FROM resource: a clause, never a second resource.
_AFTER_FROM = frozenset({"where", "order", "limit", "parameters"})
# The undotted words a users query may hold besides the resource and enum values (written in
# capitals, such as ADMIN): GAQL's own keywords. Any other bare word is no field of it.
_USERS_WORDS = frozenset(
    {
        *("select", "from", "where", "order", "by", "limit", "parameters", "and", "or", "not"),
        *("is", "null", "asc", "desc", "in", "between", "true", "false"),
        *("include_drafts", "omit_unselected_resource_names"),
    }
)


@dataclass(frozen=True)
class Registry:
    """The registry file: the surface, and what each operation needs beyond `Operation`."""

    surface: Surface
    validates: frozenset[str]  # takes validateOnly: the preview is checked by Google
    query: Mapping[str, tuple[str, ...]]  # a GET's URL query parameters
    fields: Mapping[str, tuple[str, ...]]  # a change's top-level body fields
    gaql_resources: frozenset[str]  # GAQL resources never queried
    gaql_fields: frozenset[str]  # GAQL fields never queried
    why: Mapping[str, str]  # why a high-risk operation is high
    source: str
    left_out: Mapping[str, str]


def load(path: Path = REGISTRY) -> Registry:
    """The registry, checked: a name, kind, method and an account path for every operation, no
    name of access, links or billing, and the GAQL resources never read."""
    data = json.loads(path.read_text(encoding="utf-8"))
    operations, validates, why = [], set(), {}
    query: dict[str, tuple[str, ...]] = {}
    fields: dict[str, tuple[str, ...]] = {}
    for item in data["operations"]:
        name, kind, method, template = item["name"], item["kind"], item["method"], item["path"]
        if kind not in _KINDS or method not in _METHODS or not _TEMPLATE.fullmatch(template):
            raise ValueError(f"registry: bad operation {name!r}")
        if _DENIED_TYPES.search(name):
            raise ValueError(f"registry: {name!r} names access, account links or billing")
        if kind == "read" and (method not in ("GET", "POST") or ":mutate" in template):
            raise ValueError(f"registry: the read {name!r} would change things")
        kind_: Kind = kind
        operations.append(
            Operation(
                name=name,
                kind=kind_,
                method=method,
                path=template,
                summary=str(item.get("summary") or ""),
                doc=str(item.get("doc") or ""),
                risk="high" if item.get("risk") == "high" else "normal",
            )
        )
        if item.get("validate_only"):
            validates.add(name)
        if item.get("query"):
            query[name] = tuple(str(q) for q in item["query"])
        if item.get("why"):
            why[name] = str(item["why"])
        if kind != "read":
            fields[name] = tuple(str(f) for f in item.get("fields") or ())
    gaql = data.get("gaql_denied") or {}
    if not gaql.get("resources"):
        raise ValueError("registry: gaql_denied.resources is missing")
    surface = Surface(operations=tuple(operations), denied=dict(data.get("denied") or {}))
    return Registry(
        surface=surface,
        validates=frozenset(validates),
        query=query,
        fields=fields,
        gaql_resources=frozenset(str(r).lower() for r in gaql["resources"]),
        gaql_fields=frozenset(str(f).lower() for f in gaql.get("fields") or ()),
        why=why,
        source=f"{data['source']} (revision {data['revision']}, generated {data['generated']})",
        left_out=dict(data.get("left_out") or {}),
    )


REG = load()
SURFACE = REG.surface


@dataclass(frozen=True)
class Op:
    """One operation inside a mutate body: the resource type (`campaign`, `campaignBudget`),
    `create`, `update`, `remove` or `other`, and what it holds (a resource; a removal's name)."""

    type: str
    verb: str
    payload: Any
    mask: str = ""

    @property
    def resource(self) -> str:
        if self.verb == "remove":
            return str(self.payload)
        if isinstance(self.payload, Mapping):
            return str(self.payload.get("resourceName") or "")
        return ""


def operations_of(name: str, body: Mapping[str, Any]) -> list[Op]:
    """The create, update and remove operations of a mutate call's body; [] for any other."""
    if name in ("googleAds.mutate", "batchJobs.addOperations"):
        items = body.get("mutateOperations")
        if not isinstance(items, list) or not items:
            raise _refused(f"body.mutateOperations is the list of operations {name} makes.")
        found: list[Op] = []
        for item in items:
            if not isinstance(item, Mapping) or len(item) != 1:
                raise _refused(
                    "Each of body.mutateOperations holds one operation, such as "
                    '{"campaignOperation": {"update": {...}, "updateMask": "status"}}.'
                )
            ((key, inner),) = item.items()
            if not str(key).endswith("Operation") or not isinstance(inner, Mapping):
                raise _refused(f"{key!r} is not an operation of googleAds:mutate.")
            kind = str(key).removesuffix("Operation")
            if _DENIED_TYPES.search(kind):
                raise _refused(
                    f"{key} is never offered: an AI client doesn't change access, account "
                    "links or billing."
                )
            found += _verbs(kind, inner)
        return found
    service, _, verb = name.partition(".")
    if not verb.startswith("mutate"):
        return []
    if "operations" in body:
        items = body["operations"]
    elif "operation" in body:
        items = [body["operation"]]
    else:
        raise _refused(f"body.operations is the list of changes {name} makes.")
    if not isinstance(items, list) or not items:
        raise _refused(f"body.operations is a list of changes for {name}, at least one.")
    kind = _singular(service)
    found = []
    for item in items:
        if not isinstance(item, Mapping):
            raise _refused("Each operation is an object with create, update or remove.")
        found += _verbs(kind, item)
    return found


def _verbs(kind: str, item: Mapping[str, Any]) -> list[Op]:
    mask = str(item.get("updateMask") or "")
    found = [Op(kind, verb, item[verb], mask) for verb in _VERBS if verb in item]
    if len(found) > 1:
        raise _refused("An operation holds one of create, update or remove.")
    if not found:
        if kind in HIGH_TYPES or kind.endswith("Campaigns"):
            return [Op(kind, "other", dict(item))]
        raise _refused(f"A {kind} operation holds create, update (with updateMask) or remove.")
    return found


def _singular(service: str) -> str:
    """`campaigns` -> `campaign`, `campaignCriteria` -> `campaignCriterion`, `CustomerCustomizers`
    -> `customerCustomizer`, as googleAds:mutate names them (`campaignOperation`)."""
    word = service[:1].lower() + service[1:]
    if word.endswith("Criteria"):
        return word.removesuffix("Criteria") + "Criterion"
    if word.endswith("ies"):
        return word.removesuffix("ies") + "y"
    return word.removesuffix("s")


def canonical(operation: Operation, body: Mapping[str, Any]) -> None:
    """Refuses a body the checks could misread: a top-level field the operation doesn't take, a
    key not in lowerCamelCase (Google also reads `amount_micros`, which `amountMicros` checks
    would miss), a status or type that is not a name (Google also reads enum numbers: 2 is
    ENABLED), an updateMask that is not a string."""
    allowed = REG.fields.get(operation.name, ())
    extra = sorted(set(body) - set(allowed))
    if extra:
        raise _refused(
            f"{operation.name} takes no {extra[0][:60]!r} in its body"
            + (f": it takes {', '.join(allowed)}." if allowed else ": it takes no body.")
        )
    for key, value in _pairs(body):
        if not _KEY.fullmatch(key):
            raise _refused(
                f"{key[:60]!r} is not written as the API reference writes it: use lowerCamelCase "
                "field names, such as amountMicros or mutateOperations."
            )
        if key in ("status", "type"):
            if not isinstance(value, str) or not _ENUM.fullmatch(value):
                raise _refused(f"{key} is a name, such as PAUSED or ENABLED, not {value!r:.40}.")
        elif key.endswith(("Status", "Type")) and isinstance(value, int | float):
            if not isinstance(value, bool):
                raise _refused(f"{key} is a name, not the number {value!r:.20}.")
        elif key == "updateMask" and not isinstance(value, str):
            raise _refused('updateMask is one string of field names, such as "status,name".')


def classify(
    operation: Operation,
    ops: Sequence[Op],
    raises: Sequence[str] = (),
    body: Mapping[str, Any] | None = None,
) -> list[str]:
    """Why a call is high risk, in words the person reads; empty for a normal one. High: the
    registry's own risk (removals, bookings, promotions, uploads), any remove, any status set to
    enabled or active, any create that can serve unless it is PAUSED (NEVER_SERVES), new start
    or end dates, a budget raise (`raises`, found by reading the current budget), a bid, target
    or bidding change, conversion goals and values, a video's privacy, and spend-committing
    operations."""
    reasons: list[str] = []
    if operation.risk == "high":
        why = REG.why.get(operation.name)
        if operation.kind == "delete":
            reasons.append(f"{operation.name} removes something: it can't be brought back.")
        else:
            reasons.append(f"{operation.name} {why or 'is high risk'}.")
    removed = [o for o in ops if o.verb == "remove" or _status(o) in OFF_FOR_GOOD]
    if removed:
        kinds = ", ".join(sorted({o.type for o in removed}))
        reasons.append(
            f"It removes {len(removed)} item{'s' if len(removed) > 1 else ''} ({kinds}): "
            "Google Ads can't bring a removed one back."
        )
    enabled = sorted({o.type for o in ops if o.verb in ("create", "update") and _status(o) in ON})
    if enabled:
        reasons.append(f"It sets {', '.join(enabled)} to enabled, so it can serve and spend money.")
    restyled = sorted({o.type for o in ops if _criterion_status_changed(o)})
    if restyled:
        reasons.append(
            f"It changes the status of {', '.join(restyled)}: a targeting criterion (audience, "
            "placement, topic, location, ad schedule) restricts where it serves, so pausing the "
            "last active one lifts the restriction."
        )
    default_on = sorted({o.type for o in ops if _serves_when_created(o)})
    if default_on:
        reasons.append(
            f"It creates {', '.join(default_on)} without status PAUSED, which Google Ads enables "
            "(also with no status), so it can serve and spend at once: create it with status "
            "PAUSED where it takes one."
        )
    dated = [(o, found) for o in ops if o.verb == "update" and (found := _named(o, DATES))]
    for o, found in dated[:5]:
        reasons.append(
            f"It changes {', '.join(found)} of {o.type} {o.resource or '(new)'}: new dates can "
            "make an ended or scheduled item serve and spend again."
        )
    valued = [o for o in ops if o.verb in ("create", "update") and o.type in VALUE_TYPES]
    for o in valued[:5]:
        reasons.append(
            f"It {o.verb}s {o.type} {o.resource or '(new)'}: conversion goals, values and "
            "bidding adjustments set what Smart Bidding bids for and how much."
        )
    if len(dated) + len(valued) > 10:
        reasons.append("And more items with dates, conversion goals or values.")
    if operation.name.startswith("youTubeVideoUploads.") and body is not None:
        mask = " ".join(str(v) for k, v in _pairs(body) if k == "updateMask")
        if any(k == "videoPrivacy" for k, _ in _pairs(body)) or "video_privacy" in mask:
            reasons.append(
                "It changes the privacy of a video on the advertiser's YouTube channel: PUBLIC "
                "shows it to everyone."
            )
    for kind, why in HIGH_TYPES.items():
        if any(o.type == kind for o in ops):
            reasons.append(why)
    rated = [(o, found) for o in ops if (found := _spend_fields(o))]
    for o, found in rated[:5]:
        reasons.append(
            f"It changes {', '.join(found)} of {o.type} {o.resource or '(new)'}: bids, targets "
            "and the bidding strategy set how much it spends per click or conversion."
        )
    if len(rated) > 5:
        reasons.append(f"And {len(rated) - 5} more items with bid or bidding changes.")
    for names, why in (
        (
            REACH,
            "these settings widen where and to whom it serves (AI Max, networks, broad match, "
            "location intent, URL expansion, optimized targeting, asset automation), so it can "
            "buy new traffic.",
        ),
        (GOALS, "they set the conversions Smart Bidding optimizes for."),
        (
            REDIRECTS,
            "tracking templates, final URLs and phone numbers decide where paid clicks and calls "
            "go.",
        ),
    ):
        named = [(o, found) for o in ops if (found := _named(o, names))]
        for o, found in named[:5]:
            reasons.append(f"It sets {', '.join(found)} of {o.type} {o.resource or '(new)'}: {why}")
        if len(named) > 5:
            reasons.append(f"And {len(named) - 5} more items with such settings.")
    paced = [o for o in ops if _paced(o)]
    for o in paced[:5]:
        reasons.append(
            f"It sets deliveryMethod of {o.type} {o.resource or '(new)'}: only STANDARD on a new "
            "budget is routine; another delivery can spend the day's budget early."
        )
    reasons += raises
    reasons += not_routine(operation, ops, body, other=bool(reasons))
    return list(dict.fromkeys(reasons))


def not_routine(
    operation: Operation, ops: Sequence[Op], body: Mapping[str, Any] | None, *, other: bool
) -> list[str]:
    """The net under the classifiers above (`_reviewed`): a change is routine only when its
    operation is in ROUTINE_OPS, each type it changes in ROUTINE_TYPES, and every key it sets, at
    any depth and in an updateMask, in BENIGN. The keys nobody reviewed are always named; an
    operation or type that isn't routine is named when no other reason already makes it high."""
    source: Any = body if body is not None else [o.payload for o in ops]
    # A googleAds.mutate key such as conversionActionOperation is judged by its type, below.
    fields = set(unreviewed(source, BENIGN)) - {f"{o.type}Operation" for o in ops}
    masks = [o.mask for o in ops]
    if body is not None:
        masks += [str(v) for k, v in _pairs(body) if k == "updateMask"]
    for mask in masks:
        for path in re.split(r"[,\s]+", mask):
            fields |= {
                c for p in path.split(".") if (c := _camel(p)) and c.casefold() not in BENIGN
            }
    if fields:
        shown = sorted(fields)
        listed = ", ".join(shown[:12]) + (f" and {len(shown) - 12} more" if len(shown) > 12 else "")
        return [
            f"Not on the reviewed list of routine changes (fields: {listed}): a field nobody has "
            "reviewed may spend, serve, widen targeting, redirect clicks or share data."
        ]
    if other:
        return []
    if operation.name not in ROUTINE_OPS:
        return [
            f"{operation.name} is not on the reviewed list of routine changes: it can spend, "
            "serve, redirect clicks or share data."
        ]
    kinds = sorted({o.type for o in ops if o.type not in ROUTINE_TYPES})
    if kinds:
        return [
            f"Not on the reviewed list of routine changes (types: {', '.join(kinds)}): changes "
            "to them can spend, serve, redirect clicks or share data."
        ]
    return []


def _spend_fields(op: Op) -> list[str]:
    """The fields of a create or update that set the spend rate: a bid, a target or a bid
    modifier at any depth (or in the updateMask), and on an update a bidding scheme switch."""
    if op.verb not in ("create", "update") or not isinstance(op.payload, Mapping):
        return []
    masked = [p.strip() for p in op.mask.split(",") if p.strip()]
    found = {k for k, _ in _pairs(op.payload) if _SPEND_RATE.search(k)}
    found |= {c for p in masked for c in map(_camel, p.split(".")) if _SPEND_RATE.search(c)}
    if op.verb == "update":
        found |= {k for k in op.payload if k in BIDDING}
        found |= {c for p in masked if (c := _camel(p.split(".")[0])) in BIDDING}
    return sorted(found)


def _named(op: Op, names: frozenset[str]) -> list[str]:
    """The fields of `names` a create or update sets, at any depth or in its updateMask."""
    if op.verb not in ("create", "update"):
        return []
    found = {k for k, _ in _pairs(op.payload) if k in names}
    for path in op.mask.split(","):
        found |= {c for c in map(_camel, path.split(".")) if c in names}
    return sorted(found)


def _paced(op: Op) -> bool:
    """A create or update that sets deliveryMethod, other than STANDARD on a create."""
    if not _named(op, _DELIVERY):
        return False
    values = [str(v).upper() for k, v in _pairs(op.payload) if k == "deliveryMethod"]
    return op.verb != "create" or not values or any(v != "STANDARD" for v in values)


_DELIVERY = frozenset({"deliveryMethod"})


def _criterion_status_changed(op: Op) -> bool:
    """An update of an ad group or campaign criterion that sets its status, in the body at any
    depth or in the updateMask (also a mask with no value). Fail closed: a keyword may be paused
    safely, but a positive targeting criterion may not, and this does not read which it is."""
    if op.verb != "update" or op.type not in _CRITERIA:
        return False
    if any(k.casefold() == "status" for k, _ in _pairs(op.payload)):
        return True
    return any(
        _camel(part).casefold() == "status"
        for path in re.split(r"[,\s]+", op.mask)
        for part in path.split(".")
    )


def _serves_when_created(op: Op) -> bool:
    """A create of something that can serve, or change what serves, made without PAUSED."""
    if op.verb != "create" or op.type in NEVER_SERVES or op.type in VALUE_TYPES:
        return False
    status = _status(op)
    if status in STOPPED or status in ON:  # ON has its own reason
        return False
    payload = op.payload if isinstance(op.payload, Mapping) else {}
    return not (op.type in _CRITERIA and payload.get("negative") is True)


def no_lead_delivery(body: Mapping[str, Any]) -> None:
    """Refuses a body that sets a lead form's delivery (its webhook URL or secret), at any depth
    or in an updateMask: every later lead's name, e-mail and phone would go to that URL."""
    keys = {k for k, _ in _pairs(body)}
    masks = " ".join(str(v) for k, v in _pairs(body) if k == "updateMask")
    named = {_camel(part) for path in re.split(r"[,\s]+", masks) for part in path.split(".")}
    if (keys | named) & LEAD_DELIVERY:
        raise _refused(
            "A lead form's delivery (deliveryMethods: its webhook URL and secret) is never set "
            "by AI clients: it sends leads' names, e-mails and phone numbers. Set it in Google "
            "Ads itself."
        )


def _camel(name: str) -> str:
    """`cpc_bid_micros` -> `cpcBidMicros`, as an updateMask path names a body field."""
    head, *rest = name.strip().split("_")
    return head + "".join(part[:1].upper() + part[1:] for part in rest)


def _status(op: Op) -> str:
    if isinstance(op.payload, Mapping):
        return str(op.payload.get("status") or "").upper()
    return ""


def scope(value: Any, customer: str) -> None:
    """Refuses a body that names another Google Ads account: a resource name under another
    `customers/N`, or a customer id field with another id."""
    others = _other_accounts(value, _CUSTOMER, customer)
    if others:
        raise _refused(
            f"The call names another Google Ads account ({others[0][:80]}): a call stays in "
            f"account {customer}, whose resources are customers/{customer}/..."
        )
    for key, item in _pairs(value):
        if _CUSTOMER_KEY.search(key) and str(item).replace("-", "") != customer:
            raise _refused(
                f"{key} {str(item)[:20]!r} is another Google Ads account: a call stays in "
                f"account {customer}."
            )


def _pairs(value: Any) -> list[tuple[str, Any]]:
    found: list[tuple[str, Any]] = []
    if isinstance(value, Mapping):
        for key, item in value.items():
            found.append((str(key), item))
            found += _pairs(item)
    elif isinstance(value, list | tuple):
        for item in value:
            found += _pairs(item)
    return found


def path_of(operation: Operation, customer: str, given: Mapping[str, str]) -> str:
    """The call's path: the granted account, and each other path value the client names as one
    safe segment (no separator, dot segment, query, escape or line break)."""
    wanted = [n for n in re.findall(r"\{(\w+)\}", operation.path) if n != "account"]
    extra = sorted(set(given) - set(wanted))
    if extra:
        raise _refused(
            f"{', '.join(extra)} is not a path value of {operation.name}"
            + (f": it takes {', '.join(wanted)}." if wanted else ": it takes none.")
        )
    path = operation.path.replace("{account}", customer)
    for name in wanted:
        if name not in given:
            raise _refused(f"{operation.name} needs path.{name} (an id, from api_read).")
        try:
            value = segment(str(given[name]))
        except ValueError:
            raise _refused(
                f"path.{name} must be one id or name (letters, digits, - _ ~ .), not "
                f"{str(given[name])[:40]!r}."
            ) from None
        path = path.replace("{" + name + "}", value)
    if not re.fullmatch(rf"customers/{customer}([/:][A-Za-z0-9_~.:/-]*)?", path) or ".." in path:
        raise _refused(f"{operation.name} can't be called with these path values.")
    return "/" + path


def _operation(name: str, *, reading: bool) -> Operation:
    found = SURFACE.get(name)
    if found is None:
        if name in SURFACE.denied:
            raise _refused(f"{name} is never offered: it {SURFACE.denied[name]}.")
        raise _refused(f"Google Ads has no operation {name!r} here: call list_operations.")
    if reading and found.kind != "read":
        raise _refused(
            f"{name} changes things ({found.kind}): it is api_call's, with Editing. api_read "
            "only reads."
        )
    if not reading and found.kind == "read":
        raise _refused(f"{name} only reads: call api_read with it.")
    return found


def _short(value: Any, limit: int = 500) -> str:
    text = json.dumps(value, separators=(",", ":"), ensure_ascii=False, default=str)
    return text if len(text) <= limit else text[: limit - 1] + "…"


def read_error(response: requests.Response) -> ConnectorError:
    """A refused read: a login, quota or passing failure as any call's; else Google's words."""
    try:
        body = response.json()
    except ValueError:
        body = None
    found = codes(body)
    said = error_messages(body)
    passing = set(found.values()) & (RATE_LIMITED | TRANSIENT) or response.status_code >= 429
    if passing or not said or {"authenticationError", "authorizationError"} & set(found):
        return api_error(response)
    named = ", ".join(f"{k}.{v}" for k, v in sorted(found.items()))
    return ConnectorError(
        ErrorKind.USER_ACTION,
        f"Google Ads API {response.status_code}: {named}",
        user_message="Google Ads refused the read: " + " ".join(said),
    )


class ReadParams(Params):
    operation: str = Field(
        default=SEARCH,
        max_length=120,
        description="A read from list_operations (kind read). The default, googleAds.search, "
        "runs `query`.",
    )
    query: str | None = Field(
        default=None,
        max_length=20_000,
        description="For googleAds.search: a Google Ads Query Language query, "
        "SELECT ... FROM ... (see https://developers.google.com/google-ads/api/fields/v26/"
        "overview). It reads only; the account is the one in settings.",
    )
    path: dict[str, str] = Field(
        default_factory=dict,
        description="The operation's path values other than the account, such as "
        '{"experimentsId": "123"}.',
    )
    params: dict[str, str] = Field(
        default_factory=dict,
        description="A GET read's URL parameters, such as pageSize and pageToken.",
    )
    body: dict[str, Any] = Field(
        default_factory=dict, description="A POST read's request body, as its reference page."
    )


class ApiRead(Read[ReadParams]):
    """Reads anything the Google Ads API shows for the ad account: a GAQL query (`query`, with
    operation googleAds.search: every resource, setting and metric, such as SELECT campaign.id,
    campaign.name, campaign.status FROM campaign), or any other read list_operations names
    (keyword ideas, forecasts, recommendations, audience insights). The account's users (e-mail,
    role, since when; never who invited them) are read with a query of customer_user_access fields
    FROM customer_user_access alone. Never changes anything. A
    long answer stops at the size limit and says how many rows were left out: add a WHERE or a
    LIMIT."""

    name = "api_read"
    title = "Read anything in Google Ads"
    params = ReadParams

    def __init__(self, api: Any) -> None:
        self._api = api  # GoogleAdsSource

    def run(self, settings: Mapping[str, str], params: ReadParams, ctx: Ctx) -> Any:
        customer, manager = _target(settings)
        operation = _operation(params.operation, reading=True)
        path = path_of(operation, customer, params.path)
        scope([params.body, params.params], customer)
        session = self._api._session(ctx)
        if operation.name == SEARCH:
            if params.body or params.params:
                raise _refused("googleAds.search takes `query` alone.")
            query, users = _gaql(params.query)
            answer = self._search(ctx, session, path, query, manager)
            return _users_answer(answer) if users else redact(answer, HIDDEN)
        if params.query is not None:
            raise _refused(f"`query` is googleAds.search's; {operation.name} takes `body`.")
        if operation.method == "GET":
            if params.body:
                raise _refused(f"{operation.name} takes no body: pass `params`.")
            allowed = REG.query.get(operation.name, ())
            wrong = sorted(set(params.params) - set(allowed))
            if wrong:
                raise _refused(
                    f"{', '.join(wrong)} is not a parameter of {operation.name}"
                    + (f": it takes {', '.join(allowed)}." if allowed else ".")
                )
            if any(_UNSAFE.search(v) for v in params.params.values()):
                raise _refused("A parameter holds a line break.")
            if params.params:
                path += "?" + urlencode(sorted(params.params.items()))
            answer = self._api._call(ctx, session, "GET", path, manager=manager, refusal=read_error)
        else:
            if params.params:
                raise _refused(f"{operation.name} takes `body`, not `params`.")
            answer = self._api._call(
                ctx, session, "POST", path, json=params.body, manager=manager, refusal=read_error
            )
        return redact(answer, HIDDEN)

    def _search(
        self, ctx: Ctx, session: Any, path: str, query: str, manager: str | None
    ) -> dict[str, Any]:
        """The query's rows, page after page, up to MAX_READ_CHARS."""
        rows: list[Any] = []
        size, token, total, fields = 0, None, None, None
        while True:
            body: dict[str, Any] = {"query": query}
            if token:
                body["pageToken"] = token
            else:
                body["searchSettings"] = {"returnTotalResultsCount": True}
            answer = self._api._call(
                ctx, session, "POST", path, json=body, manager=manager, refusal=read_error
            )
            if total is None and answer.get("totalResultsCount") is not None:
                total = int(answer["totalResultsCount"])
            fields = fields or answer.get("fieldMask")
            for row in answer.get("results") or []:
                size += len(_short(row, limit=10**9)) + 1
                if size > MAX_READ_CHARS:
                    return _rows(rows, fields, total, cut=True)
                rows.append(row)
            token = answer.get("nextPageToken")
            if not token:
                return _rows(rows, fields, total, cut=False)


def _rows(rows: list[Any], fields: Any, total: int | None, *, cut: bool) -> dict[str, Any]:
    answer: dict[str, Any] = {"results": rows, "fieldMask": fields, "rows": len(rows)}
    if cut:
        left = (total - len(rows)) if total is not None else None
        answer["rows_left_out"] = left
        answer["note"] = (
            f"Cut at {len(rows)} rows to fit one answer"
            + (f"; {left} more match" if left is not None else "; more match")
            + ": narrow the query (WHERE, fewer fields) or add LIMIT."
        )
    return answer


def _gaql(query: str | None) -> tuple[str, bool]:
    """The query, checked, and whether it reads the account's users (USERS)."""
    text = (query or "").strip()
    if not re.match(r"(?is)^select\s", text):
        raise _refused(
            "googleAds.search needs `query`: a Google Ads Query Language query that starts "
            "with SELECT (it reads only)."
        )
    if "\x00" in text:
        raise _refused("The query holds a character Google Ads refuses.")
    # Every name in every clause (SELECT, FROM, WHERE, ORDER BY; string values too, which
    # fails closed), dotted paths joined across spaces.
    names = re.findall(
        r"[a-z_][a-z0-9_]*(?:\.[a-z_][a-z0-9_]*)*", re.sub(r"\s*\.\s*", ".", text.lower())
    )
    for name in names:
        parts = name.split(".")
        denied = next((p for p in parts if p in REG.gaql_resources), None)
        # A denied field, one inside it, or a message field that holds it (but not its resource).
        field = next(
            (
                f
                for f in REG.gaql_fields
                if name == f
                or name.startswith(f + ".")
                or (len(parts) > 1 and f.startswith(name + "."))
            ),
            None,
        )
        if denied or field:
            raise _refused(
                f"api_read never reads {denied or field}: access invitations, who made a change, "
                "account links, billing, leads' and people's personal data and secrets are never "
                "offered to AI clients, also not as reads."
            )
    if not any(name.split(".")[0] == USERS for name in names):
        return text, False
    # The users' answer keeps e-mails: it must hold nothing but the users' own fields. Any other
    # dotted name (a field, a dotted string value such as an e-mail) or a second FROM is refused.
    froms = [i for i, name in enumerate(names) if name == "from"]
    after = names[froms[0] + 1 : froms[0] + 3] if len(froms) == 1 else []
    other = sorted({name for name in names if "." in name and name not in USER_FIELDS})
    second = after[1] if len(after) > 1 else None
    if after[:1] != [USERS] or (second is not None and second not in _AFTER_FROM) or other:
        raise _refused(
            f"A query of {USERS} reads only its own fields ("
            + ", ".join(sorted(f.split(".", 1)[1] for f in USER_FIELDS))
            + f") FROM {USERS} alone, with no other resource and no dotted name"
            + (f": it names {', '.join(other)}." if other else ".")
        )
    # Every quoted value is refused, dotted or not (filter by access_role or user_id instead).
    if "'" in text or '"' in text:
        raise _refused(
            f"A query of {USERS} takes no text value in quotes: filter by access_role "
            "(an enum such as ADMIN) or user_id."
        )
    # An undotted word is a GAQL keyword, the resource or an enum value in capitals: any other is
    # no field of the users, so it is refused rather than guessed.
    bare = re.findall(r"(?<![\w.])[A-Za-z_]\w*(?![\w.])", re.sub(r"\s*\.\s*", ".", text))
    stray = sorted({w for w in bare if w.lower() not in _USERS_WORDS | {USERS} and not w.isupper()})
    if stray:
        raise _refused(
            f"A query of {USERS} reads only its own fields ("
            + ", ".join(sorted(f.split(".", 1)[1] for f in USER_FIELDS))
            + f") FROM {USERS} alone: the word {stray[0]!r} is none of them."
        )
    # Fail closed on anything else a users query never needs (a wildcard, a pattern, Unicode).
    if not _USERS_CHARS.fullmatch(text):
        bad = sorted({c for c in text if not _USERS_CHARS.fullmatch(c)})
        raise _refused(
            f"A query of {USERS} holds characters it never needs: {' '.join(map(repr, bad))}."
        )
    return text, True


def _users_answer(answer: Mapping[str, Any]) -> Any:
    """A users query's answer: redacted as any other, but each row's customerUserAccess keeps
    its own e-mail (owner, 2026-11-27); the inviter's e-mail stays hidden."""
    kept = redact(answer, HIDDEN)
    for row, shown in zip(answer.get("results") or [], kept.get("results") or [], strict=True):
        given = row.get("customerUserAccess") if isinstance(row, Mapping) else None
        out = shown.get("customerUserAccess") if isinstance(shown, dict) else None
        if isinstance(given, Mapping) and isinstance(out, dict):
            for key in USER_EMAILS:
                if isinstance(given.get(key), str):
                    out[key] = given[key]
    return kept


class CallParams(Params):
    operation: str = Field(
        max_length=120,
        description="A change from list_operations, such as campaigns.mutate, "
        "adGroupAds.mutate, googleAds.mutate or customers.uploadClickConversions.",
    )
    path: dict[str, str] = Field(
        default_factory=dict,
        description="The operation's path values other than the account, such as "
        '{"experimentsId": "123"}.',
    )
    body: dict[str, Any] = Field(
        default_factory=dict,
        description="The request body, as the operation's reference page (doc). A mutate "
        'takes {"operations": [{"create": {...}}, {"update": {...}, "updateMask": "status"}, '
        '{"remove": "customers/<account>/campaigns/1"}]}; resource names are under '
        "customers/<the account in settings>. Leave validateOnly out: the preview sets it.",
    )


class ApiCall(_GoogleAdsAction[CallParams]):
    """Makes any change the Google Ads API offers in the ad account: create, update or remove
    campaigns, ad groups, ads, keywords, assets, budgets, bidding strategies, conversion actions,
    audiences, labels, experiments (`{service}.mutate`, or googleAds.mutate for several at once),
    upload conversions, apply or dismiss recommendations; list_operations names them all. The
    preview asks Google to check the call without making it where Google can (validateOnly). High
    risk, so the user confirms: anything that isn't a routine change (labels, pausing, renaming,
    negative keywords, ad and asset text, a lower budget, things created PAUSED), and among them
    anything removed, anything enabled, any status change of an ad group or campaign criterion
    (pausing a targeting criterion lifts its restriction), a video's title and description,
    anything created that can serve (create it PAUSED), new
    start or end dates, a budget raise (at most double the budget of 24 hours ago), a bid,
    target or bidding strategy change, conversion goals, values and actions, settings that widen
    reach (AI Max, networks, broad match), tracking templates, final URLs, phone numbers, a
    video's privacy, conversion and customer data uploads, bookings, experiment and draft
    promotions. Attaching a label is routine, but an automated rule or script of the account may
    act on a label (enable, raise a budget), so use a label that no rule watches. Write field
    names in lowerCamelCase and statuses as names (PAUSED), as the
    reference does. Never: users' access, account links, billing, creating accounts, budget
    recommendations or subscriptions to them, a lead form's delivery (webhook), Local Services
    leads."""

    name = "api_call"
    title = "Change anything in Google Ads"
    params = CallParams

    def plan(self, settings: Mapping[str, str], params: CallParams, ctx: Ctx) -> Planned:
        customer, _ = _target(settings)
        operation = _operation(params.operation, reading=False)
        path = path_of(operation, customer, params.path)
        body = params.body
        if "validateOnly" in body:
            raise _refused("Leave validateOnly out: the preview checks, the apply makes.")
        canonical(operation, body)
        scope(body, customer)
        no_lead_delivery(body)
        ops = operations_of(operation.name, body)
        _no_budget_subscriptions(customer, ops)
        raises, before, notes, state = self._money(settings, customer, operation, ops, body, ctx)
        lines = _lines(operation, ops, body, before)
        if len(lines) > MAX_LINES:
            notes.append(f"And {len(lines) - MAX_LINES} more operations, not listed here.")
            lines = lines[:MAX_LINES]
        if operation.name not in REG.validates:
            notes.append(
                f"Google Ads has no check-only mode for {operation.name}: Google didn't check "
                "this preview, so a refusal comes when it is applied."
            )
        counts = [f"{verb} {n}" for verb in _VERBS if (n := sum(o.verb == verb for o in ops))]
        what = ", ".join(counts) if counts else operation.summary.rstrip(".").lower()
        planned = Planned(
            change=Change(
                summary=f"Google Ads {operation.name} in account {customer}: {what}.",
                lines=lines,
                notes=notes,
            ),
            requests={
                "operation": operation.name,
                "method": operation.method,
                "path": path,
                "body": body,
            },
            state=state,
        )
        reasons = classify(operation, ops, raises, body)
        return risky(planned, *reasons) if reasons else planned

    def check(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> None:
        if planned.requests["operation"] in REG.validates:
            self._request(settings, planned, ctx, validate=True)

    def apply(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> Change:
        answer = self._request(settings, planned, ctx, validate=False)
        counted = str(planned.requests["operation"]).startswith(UPLOADS)
        return planned.change.model_copy(
            update={"notes": [*planned.change.notes, *_answered(answer, counted=counted)]}
        )

    def _request(
        self, settings: Mapping[str, str], planned: Planned, ctx: Ctx, *, validate: bool
    ) -> dict[str, Any]:
        _, manager = _target(settings)
        request = planned.requests
        body = dict(request["body"])
        if validate:
            body["validateOnly"] = True
        try:
            answer: dict[str, Any] = self._api._call(
                ctx,
                self._api._session(ctx),
                request["method"],
                request["path"],
                json=body if body or request["method"] != "DELETE" else None,
                manager=manager,
                once_only=not validate,
                refusal=change_error,
            )
        except ConnectorError as exc:
            if not validate and exc.kind is ErrorKind.RETRYABLE:
                raise OutcomeUnknown(str(exc), user_message=_UNKNOWN) from exc
            raise
        return answer

    def _money(
        self,
        settings: Mapping[str, str],
        customer: str,
        operation: Operation,
        ops: Sequence[Op],
        body: Mapping[str, Any],
        ctx: Ctx,
    ) -> tuple[list[str], dict[int, str], list[str], dict[str, Any]]:
        """Budget raises (each within the 24-hour limit, else refused), the amount before of
        each budget line, notes and the state the change id covers."""

        def rows(query: str) -> list[dict[str, Any]]:
            return self._rows(settings, query, ctx)

        raises: list[str] = []
        before: dict[int, str] = {}
        notes: list[str] = []
        state: dict[str, Any] = {}
        if operation.name == "recommendations.apply":
            self._no_budget_recommendations(customer, body, rows)
        # Each budget's amount after this call's own raises (the highest, if raised twice), so a
        # campaign moved onto a budget the same call raises is capped on the raised amount.
        raised: dict[str, int] = {}
        for op in ops:
            payload = op.payload if isinstance(op.payload, Mapping) else {}
            if op.type == "campaignBudget" and op.verb == "update" and "amountMicros" in payload:
                amount = _micros(payload["amountMicros"])
                raised[op.resource] = max(raised.get(op.resource, 0), amount)
        for index, op in enumerate(ops):
            payload = op.payload if isinstance(op.payload, Mapping) else {}
            if op.type == "campaignBudget" and op.verb == "update":
                if "totalAmountMicros" in payload:
                    raises.append("It changes a total budget, which can let campaigns spend more.")
                if "amountMicros" not in payload:
                    continue
                resource = op.resource
                if not re.fullmatch(rf"customers/{customer}/campaignBudgets/{_NUMBER}", resource):
                    raise _refused("A budget update names its resourceName.")
                found = rows(_budget_query(resource))
                if not found:
                    raise _refused(f"There is no budget {resource} in this account.")
                was = int((found[0].get("campaignBudget") or {}).get("amountMicros") or 0)
                account = found[0].get("customer") or {}
                after = _micros(payload["amountMicros"])
                currency = str(account.get("currencyCode") or "")
                before[index] = _money(was, currency)
                if after > was:
                    start = capped_raise(rows, resource, was, after, account, f"budget {resource}")
                    _no_campaigns_moved_onto(rows, resource, account)
                    state[resource] = start
                    raises.append(
                        f"It raises the budget {resource} from {_money(was, currency)} to "
                        f"{_money(after, currency)} a day, so campaigns can spend more."
                    )
            elif op.type == "campaign" and op.verb == "update" and "campaignBudget" in payload:
                raises += self._moved(customer, op, ops, rows, state, raised)
            elif op.type == "campaignBudget" and op.verb == "create":
                notes.append("A new budget spends nothing until a campaign uses it.")
                temporary = _budget_id(customer, op.resource)
                if operation.name == "batchJobs.addOperations" and (temporary or 0) < 0:
                    raises.append(
                        f"It adds a new budget ({op.resource}) to a batch job: campaigns added "
                        "to the job can use it, and the batch runs it all at once."
                    )
        if operation.name == "experiments.graduateExperiment":
            raises += self._graduated(customer, body, rows, state)
        return raises, before, list(dict.fromkeys(notes)), state

    def _graduated(
        self, customer: str, body: Mapping[str, Any], rows: Any, state: dict[str, Any]
    ) -> list[str]:
        """A graduated trial campaign gets the budget its mapping names: within the same limit
        as a move, against the trial campaign's own budget."""
        mappings = body.get("campaignBudgetMappings")
        if not isinstance(mappings, list) or not mappings:
            raise _refused(
                "body.campaignBudgetMappings names each trial campaign's budget: "
                '[{"experimentCampaign": "customers/<account>/campaigns/<id>", '
                '"campaignBudget": "customers/<account>/campaignBudgets/<id>"}].'
            )
        found: list[str] = []
        for mapping in mappings:
            if not isinstance(mapping, Mapping) or set(mapping) != {
                "experimentCampaign",
                "campaignBudget",
            }:
                raise _refused(
                    "Each of campaignBudgetMappings holds experimentCampaign and campaignBudget."
                )
            moved = Op(
                "campaign",
                "update",
                {
                    "resourceName": str(mapping["experimentCampaign"]),
                    "campaignBudget": str(mapping["campaignBudget"]),
                },
            )
            found += self._moved(customer, moved, (), rows, state, {})
        return found

    def _moved(
        self,
        customer: str,
        op: Op,
        ops: Sequence[Op],
        rows: Any,
        state: dict[str, Any],
        raised: Mapping[str, int],
    ) -> list[str]:
        """A campaign moved to another budget: a bigger one is a raise, within the same limit
        as the campaign's own budget. The budget's amount counts this call's own raises; a new
        budget counts only when this call creates it with a daily amount, else it is refused."""
        campaign, target = op.resource, str(op.payload["campaignBudget"])
        if not re.fullmatch(rf"customers/{customer}/campaigns/{_NUMBER}", campaign):
            raise _refused("A campaign update names its resourceName.")
        if not re.fullmatch(rf"customers/{customer}/campaignBudgets/-?{_NUMBER}", target):
            raise _refused(
                "campaignBudget is a budget's resource name in this account: "
                f"customers/{customer}/campaignBudgets/<id>, the id without leading zeros."
            )
        found = rows(
            "SELECT campaign.resource_name, campaign.campaign_budget, "
            "campaign_budget.amount_micros, customer.currency_code, customer.time_zone "
            f"FROM campaign WHERE campaign.resource_name = '{campaign}'"
        )
        if not found:
            raise _refused(f"There is no campaign {campaign} in this account.")
        now = str((found[0].get("campaign") or {}).get("campaignBudget") or "")
        was = int((found[0].get("campaignBudget") or {}).get("amountMicros") or 0)
        account = found[0].get("customer") or {}
        number = _budget_id(customer, target)
        if number is not None and number < 0:
            # A temporary id: Google reads -01 as -1, so ids are compared as numbers.
            new = [
                o.payload
                for o in ops
                if o.type == "campaignBudget"
                and o.verb == "create"
                and _budget_id(customer, o.resource) == number
            ]
            if len(new) != 1 or not _daily(new[0]):
                raise _refused(
                    f"{campaign} moves to the new budget {target}, but this call doesn't create "
                    "it once with a daily amountMicros, so the 24-hour limit can't be checked. "
                    "Create the daily budget and move the campaign in one call."
                )
            after = _micros(new[0]["amountMicros"])
        else:
            other = rows(_budget_query(target))
            if not other:
                raise _refused(f"There is no budget {target} in this account.")
            after = int((other[0].get("campaignBudget") or {}).get("amountMicros") or 0)
            after = max(after, raised.get(target, 0))
        if after <= was or not now:
            return []
        start = capped_raise(rows, now, was, after, account, f"campaign {campaign}")
        state[now] = start
        currency = str(account.get("currencyCode") or "")
        return [
            f"It moves {campaign} to a bigger budget ({_money(was, currency)} to "
            f"{_money(after, currency)} a day), so it can spend more."
        ]

    def _no_budget_recommendations(self, customer: str, body: Mapping[str, Any], rows: Any) -> None:
        """Refuses applying a budget recommendation: it would raise a budget past the limit."""
        items = body.get("operations")
        if not isinstance(items, list) or not items:
            raise _refused("body.operations lists the recommendations to apply.")
        names = []
        for item in items:
            name = str(item.get("resourceName") or "") if isinstance(item, Mapping) else ""
            if not re.fullmatch(rf"customers/{customer}/recommendations/[A-Za-z0-9~_-]+", name):
                raise _refused("Each operation names a recommendation's resourceName.")
            if any("budget" in str(key).lower() for key in item):
                raise _refused(_BUDGET_RECOMMENDATION)
            names.append(name)
        listed = ", ".join(f"'{n}'" for n in names)
        found = rows(
            "SELECT recommendation.resource_name, recommendation.type FROM recommendation "
            f"WHERE recommendation.resource_name IN ({listed})"
        )
        if any("BUDGET" in str((r.get("recommendation") or {}).get("type")) for r in found):
            raise _refused(_BUDGET_RECOMMENDATION)


_BUDGET_RECOMMENDATION = (
    "Budget recommendations aren't applied here: they could raise a budget past double its "
    "amount of 24 hours ago. Set the budget with set_daily_budget instead."
)


def _no_budget_subscriptions(customer: str, ops: Sequence[Op]) -> None:
    """Refuses a subscription that auto-applies budget recommendations (any type naming BUDGET):
    Google would raise budgets again and again, past the limit. Others need their type."""
    for op in ops:
        if op.type != "recommendationSubscription" or op.verb == "remove":
            continue
        payload = op.payload if isinstance(op.payload, Mapping) else {}
        if op.verb == "create":
            kind = str(payload.get("type") or "")
        else:
            found = re.fullmatch(
                rf"customers/{customer}/recommendationSubscriptions/([A-Z_]+)", op.resource
            )
            if not found:
                raise _refused(
                    "A subscription update names its resourceName: customers/<account>/"
                    "recommendationSubscriptions/<TYPE>."
                )
            kind = found[1] + " " + str(payload.get("type") or "")
        if not kind.strip():
            raise _refused("A recommendation subscription names its type.")
        if "BUDGET" in kind.upper():
            raise _refused(
                "Subscriptions to budget recommendations aren't made here: Google would raise "
                "budgets past double their amount of 24 hours ago. Set a budget with "
                "set_daily_budget."
            )


def _budget_id(customer: str, resource: str) -> int | None:
    """The id of a budget's resource name in the account, as a number (a temporary one is
    negative; Google reads -01 as -1); None for anything else."""
    found = re.fullmatch(rf"customers/{customer}/campaignBudgets/(-?[0-9]{{1,19}})", resource)
    return int(found[1]) if found else None


def _daily(payload: Any) -> bool:
    """A new budget's create with a daily amount (not a total over a custom period)."""
    return (
        isinstance(payload, Mapping)
        and "amountMicros" in payload
        and "totalAmountMicros" not in payload
        and str(payload.get("period") or "DAILY") == "DAILY"
    )


def _no_campaigns_moved_onto(rows: Any, resource: str, account: Mapping[str, Any]) -> None:
    """Refuses a raise of a budget a campaign moved onto in the last 24 hours (Google's change
    history, every change made anywhere): the campaign's budget of 24 hours ago was another one,
    so a move and a raise could more than double it. A full history refuses too."""
    try:
        zone = ZoneInfo(str(account.get("timeZone") or "UTC"))
    except (ZoneInfoNotFoundError, ValueError):
        zone = ZoneInfo("UTC")
    now = _actions._now(zone)
    found = rows(
        "SELECT change_event.change_date_time, change_event.change_resource_name, "
        "change_event.old_resource, change_event.new_resource FROM change_event "
        "WHERE change_event.change_resource_type = 'CAMPAIGN' "
        f"AND change_event.change_date_time >= '{now - RAISE_WINDOW:%Y-%m-%d %H:%M:%S}' "
        f"AND change_event.change_date_time <= '{now + timedelta(days=1):%Y-%m-%d %H:%M:%S}' "
        f"ORDER BY change_event.change_date_time ASC LIMIT {CHANGE_EVENTS}"
    )
    if len(found) >= CHANGE_EVENTS:
        raise _refused(
            f"Google Ads lists {CHANGE_EVENTS:,} or more campaign changes in this account in the "
            "last 24 hours, so campaigns moved onto this budget can't be checked. Make this "
            "raise in Google Ads itself."
        )
    for row in found:
        event = row.get("changeEvent") or {}
        new = ((event.get("newResource") or {}).get("campaign") or {}).get("campaignBudget")
        old = ((event.get("oldResource") or {}).get("campaign") or {}).get("campaignBudget")
        if new == resource and old != resource:
            moved = str(event.get("changeResourceName") or "a campaign")
            raise _refused(
                f"{moved} moved onto the budget {resource} in the last 24 hours: raising it now "
                "could more than double that campaign's budget of 24 hours ago. Ask again "
                "tomorrow, or make the raise in Google Ads."
            )


def _budget_query(resource: str) -> str:
    return (
        "SELECT campaign_budget.resource_name, campaign_budget.amount_micros, "
        "customer.currency_code, customer.time_zone FROM campaign_budget "
        f"WHERE campaign_budget.resource_name = '{resource}'"
    )


def _micros(value: Any) -> int:
    text = str(value)
    if not re.fullmatch(r"[0-9]{1,18}", text):
        raise _refused("amountMicros is a whole number of millionths of the currency (digits).")
    return int(text)


def _lines(
    operation: Operation, ops: Sequence[Op], body: Mapping[str, Any], before: Mapping[int, str]
) -> list[Line]:
    if operation.name.startswith(UPLOADS):
        # People's data and click ids: counts only, never the rows.
        counts = [f"{len(v)} {k}" if isinstance(v, list) else k for k, v in sorted(body.items())]
        return [Line(what=operation.name, before="", after=", ".join(counts) or "no body")]
    if not ops:
        return [Line(what=operation.name, before="", after=_short(body))]
    lines = []
    for index, op in enumerate(ops):
        if op.verb == "remove":
            lines.append(Line(what=f"remove {op.type}", before=op.resource, after=""))
            continue
        what = " ".join(p for p in (op.verb, op.type, op.resource) if p)
        payload = op.payload if isinstance(op.payload, Mapping) else {"value": op.payload}
        shown = {k: v for k, v in payload.items() if k != "resourceName"}
        if op.mask:
            what += f" ({op.mask})"
        lines.append(Line(what=what, before=before.get(index, ""), after=_short(shown)))
    return lines


def _answered(answer: Mapping[str, Any], *, counted: bool = False) -> list[str]:
    """What Google answered, for the person: the resources made or changed, a partial failure;
    for an upload (`counted`) the number of rows, never what they hold. Keys HIDDEN finds
    (secrets, signed URLs, people's data) are dropped first."""
    answer = redact(answer, HIDDEN)
    notes = []
    if counted:
        notes.append(f"Google Ads answered for {len(answer.get('results') or [])} rows.")
        failure = answer.get("partialFailureError")
        if isinstance(failure, Mapping) and failure.get("message"):
            notes.append("Google Ads refused some rows: see the upload's diagnostics there.")
        return notes
    made = [
        str(item["resourceName"])
        for key in ("results", "mutateOperationResponses")
        for item in answer.get(key) or []
        if isinstance(item, Mapping) and item.get("resourceName")
    ]
    made += [
        str(inner["resourceName"])
        for item in answer.get("mutateOperationResponses") or []
        if isinstance(item, Mapping)
        for inner in item.values()
        if isinstance(inner, Mapping) and inner.get("resourceName")
    ]
    if made:
        shown = ", ".join(made[:20]) + (f" and {len(made) - 20} more" if len(made) > 20 else "")
        notes.append(f"Made or changed: {shown}.")
    failure = answer.get("partialFailureError")
    if isinstance(failure, Mapping) and failure.get("message"):
        notes.append(f"Google Ads refused some operations: {str(failure['message'])[:500]}")
    if not made and answer:
        notes.append(f"Google Ads answered: {_short(answer, 1000)}")
    return notes
