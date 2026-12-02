"""Microsoft Advertising's whole API for AI clients (docs/mcp.md, section 11, "The whole API";
owner, 2026-11-27): `api_read` runs any read the registry has (Reporting), `api_call` any
Campaign Management operation that creates, updates or deletes (Editing), and `list_operations`
lists them. The registry is data, `api_surface.json`, generated from Microsoft's REST SDK by
tools/microsoft_ads_surface.py from a reviewed allow-list; what it never offers is in its
`denied`, with the reason, and load() checks the registry against the deny patterns again.

Scope: a call stays in the granted ad account. The account comes from the settings, its customer
from Microsoft (GetAccount's ParentCustomerId; a settings customer_id that differs is refused).
They go in the CustomerAccountId and CustomerId headers, where Microsoft evaluates every id the
body names, and replace the body's AccountId, AccountIds and CustomerId; a top-level Scope or
SharedEntityScope is set to Account. A body that names another account or customer, any *Scope
(BidStrategyScope too) other than Account, or shares anything with other accounts (CustomerShare)
is refused. Items changed by id that live in the customer's shared library (conversion goals,
audiences and customer lists, UET tags, bid strategies, shared lists) are read first and refused
unless they are the account's own; reads leave the customer's library, billing, tax, users and
account links out. The client names an operation, never a path, URL or header.

Every body is canonicalised before it is judged: keys are PascalCase, no key twice in another
case, a guarded key (and any *Status, *Scope, *Bid) in its exact spelling, a status, action or
scope a word, an id of digits in ASCII without a leading zero.

Risk fails closed (security review, round 3, 2026-11-27): a change is normal only when its
operation is on the registry's reviewed routine list (`"routine": true`, from the generator's
ROUTINE), every key it sets at any depth is on BENIGN below, and no classifier fires; anything else
is high risk and says which fields are not on the list. The classifiers name the precise reason:
statuses, dates, bids and every bid adjustment, boost, rate or percentage, click addresses,
targeting, budgets. High risk relies on the AI client asking the user and setting confirmed=true;
the server cannot verify that the user was asked.

Every answer (a read's, and Microsoft's answer kept in an applied change's notes) goes through
`kit.surface.redact` with HIDDEN: secrets, signed or expiring addresses, people's contact data,
users and logins, billing, payment and tax.

Microsoft has no validate-only mode and no change history: the preview is the request and what
was read, checked by Microsoft only when applied, and a budget raise is judged against the budget
as it is now (at most double, as set_daily_budget: `judge_budget`)."""

import json
import re
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Literal

import requests
from pydantic import Field

from pipelinica.connectors.base import ConnectorError, Ctx, ErrorKind
from pipelinica.connectors.kit.actions import Change, Line, Params, Planned, risky
from pipelinica.connectors.kit.reads import Read
from pipelinica.connectors.kit.surface import Operation, Surface, redact, segment, unreviewed
from pipelinica.connectors.microsoft_ads._actions import (
    _CAMPAIGN_TYPES,
    _PREVIEW_NOTE,
    CAMPAIGN_URL,
    CUSTOMER_URL,
    RAISE_NOTE,
    RAISE_RISK,
    _MicrosoftAction,
    _money,
    _named,
    _refused,
    _Scoped,
    judge_budget,
    refused_by,
)
from pipelinica.connectors.microsoft_ads._errors import api_error, faults

SURFACE_FILE = Path(__file__).with_name("api_surface.json")
_BASE = {
    "campaign": ("/CampaignManagement/v13/", CAMPAIGN_URL),
    "customer": ("/CustomerManagement/v13/", CUSTOMER_URL),
}
_READ_PATH = re.compile(r"/(Query|Search|Find)\w*$")
_NAME = r"^[A-Z][A-Za-z0-9]{1,99}$"
# The generator's deny patterns (tools/microsoft_ads_surface.py; a test keeps them equal): an
# operation whose name says one of them never loads.
DENIED_WORDS = re.compile(
    r"User(?!Data)|Invitation|ClientLink|Agency|Billing|Payment|InsertionOrder|Prepay|Token|Credential|"
    r"AuthKey|Signup|Coupon|FileUrl|UploadUrl|Link(?!edIn)|Share(?!d)|Import|"
    r"^(?:Apply|Accept|Dismiss|Update|Set|Add|Delete)\w*Recommendation"
)
CAMPAIGN_DENIED_WORDS = re.compile(r"Customer(?!List|Acquisition)")
# A request body as compact JSON; Microsoft's own limits are far below (100 campaigns, 1,000
# keywords a call).
MAX_BODY_CHARS = 500_000
# Items of a change shown one by one in the preview, and the characters of each.
SHOWN_ITEMS = 50
ITEM_CHARS = 300
# The answer of an applied change kept in its notes (the new ids an Add answers).
ANSWER_CHARS = 2000
# Places a risk reason names before "and N more".
NAMED_PLACES = 10
# A bid adjustment (percent) above this more than doubles the bid: high risk.
MAX_MULTIPLIER = Decimal(100)
# Operations whose answer carries NestedPartialErrors: an item of theirs holds nested items, each
# refused or made on its own (the negative keywords of an entity).
NESTED = frozenset({"AddNegativeKeywordsToEntities", "DeleteNegativeKeywordsFromEntities"})

# Keys whose value must be the granted account, its customer, or the account's own library.
_ACCOUNT_KEYS = frozenset({"AccountId", "CustomerAccountId", "ParentAccountId"})
_ACCOUNT_LISTS = frozenset({"AccountIds"})
_CUSTOMER_KEYS = frozenset({"CustomerId", "ParentCustomerId"})
# Every key ending in Scope (Scope, SharedEntityScope, EntityScope, BidStrategyScope, ...) must be
# Account: the customer's level reaches every account of the customer.
_SCOPE = "Scope"
# Keys a guard reads: a body must spell them exactly so (Microsoft may read keys in any case).
_WORD_KEYS = frozenset({"Status", "Action", "ActionType"})
# Bids and bid strategies (review 2026-11-27, round 2: any change to them is high risk, no
# threshold); also every key whose name has bid, adjust, boost, rate or percent in it, in any case
# (round 3: AudienceAdsBidAdjustment, MultimediaAdsBidAdjustment, CommissionRate, PercentCpcBid,
# CoOpSetting's BidBoostValue and BidMaxValue, AdjustmentPercentage, ExcludeFromBidding), but not a
# Return* option, which only shapes the answer.
_BID_KEYS = frozenset(
    {"MaxCpc", "MaxCpm", "TargetCpa", "TargetRoas", "BiddingScheme", "BidStrategyId"}
)
SPEND_RATE = re.compile(r"bid|adjust|boost|rate|percent")
# Where a click goes (round 3: at any level, on any change): a landing page, a tracking template,
# a URL suffix or parameters. Compared without case.
_REDIRECT_KEYS = frozenset(
    {
        "trackingurltemplate",
        "finalurlsuffix",
        "finalurls",
        "finalmobileurls",
        "finalappurls",
        "finalurl",
        "urlcustomparameters",
        "destinationurl",
    }
)
# Who sees the ads (round 3): a network, optimized or predictive targeting, frequency caps, the
# pages a dynamic search ad may serve on. High whenever present (null removes a cap).
_TARGETING_KEYS = frozenset(
    {
        "network",
        "useoptimizedtargeting",
        "usepredictivetargeting",
        "frequencycapsettings",
        "pagefeedids",
        "targetsetting",
    }
)
# Targeting criterions: a biddable one (a location, a DSA page, an audience) serves where it says;
# a negative one only excludes, and is judged by the net.
_CRITERIONS = {
    "AddAdGroupCriterions": "AdGroupCriterions",
    "UpdateAdGroupCriterions": "AdGroupCriterions",
    "AddCampaignCriterions": "CampaignCriterions",
    "UpdateCampaignCriterions": "CampaignCriterions",
}
# The keys a routine change may set (compared without case; security review, round 3): ids and
# references (their values are still checked against the account), the lists of the routine
# operations, names and text, a status (judged by its classifier), budgets and dates (judged by
# theirs). A key not here makes any change high risk until someone reviews it.
_BENIGN_KEYS = (
    # Ids and references.
    "Id AccountId CampaignId AdGroupId BudgetId EntityId EntityType LabelId "
    "SharedEntityScope "
    # The routine operations' lists.
    "Campaigns AdGroups Ads Keywords Labels LabelAssociations EntityNegativeKeywords "
    "NegativeKeywords Budgets Experiments SharedEntities SharedList ListItems "
    # Names and text: labels, negative keywords, ad text. Not Param1-3 (round 4): an ad can use
    # them in its destination address, so a change of one can redirect clicks.
    "Name Description ColorCode Type Text MatchType Headlines "
    "Descriptions Asset PinnedField Path1 Path2 TitlePart1 TitlePart2 TitlePart3 TextPart2 "
    # Judged by their classifiers: statuses, budgets, dates.
    "Status ExperimentStatus DailyBudget Amount BudgetType TimeZone CampaignType StartDate "
    "EndDate Day Month Year "
    # A campaign's languages, on a paused create only (owner, 2026-11-28): an update can widen
    # them, so `_risky_places` makes it high.
    "Languages"
)
BENIGN = frozenset(key.casefold() for key in _BENIGN_KEYS.split())
_DATES = frozenset({"StartDate", "EndDate"})
_GUARDED = (
    _ACCOUNT_KEYS
    | _ACCOUNT_LISTS
    | _CUSTOMER_KEYS
    | _WORD_KEYS
    | _BID_KEYS
    | _DATES
    | {"Id", "DailyBudget", "Amount", "BudgetId", "BudgetType", "Multiplier", "Name"}
    | {"CustomerShare", "ExperimentStatus"}
)
_GUARDED_FOLDED = {key.casefold(): key for key in _GUARDED}
# Suffixes whose keys a guard reads by suffix: spelled exactly so too.
_SUFFIXES = ("Status", _SCOPE, "Bid")
_KEY = re.compile(r"^[A-Z][A-Za-z0-9]{0,99}$")
_WORD = re.compile(r"^[A-Za-z]{1,50}$")
# An id as Microsoft writes it: ASCII digits, no leading zero (a negative one is a reference to
# an item of the same request). A string of digits in another form ("011", Arabic-Indic digits,
# " 11") is refused: the guards compare ids as text.
ID_TEXT = re.compile(r"[1-9][0-9]{0,19}")
_ID_FORM = re.compile(r"-?(?:0|[1-9][0-9]{0,19})")

_ACTIVE = frozenset({"active", "enabled"})
# Statuses that stop an item (or leave it stopped); any other one is high risk (fail closed).
_STOPS = frozenset({"paused", "ended", "disabled", "inactive"})
_DELETING = frozenset({"deleted", "removed", "archived"})
_REMOVING = frozenset({"delete", "remove", "replace"})
# Account properties that send every click of the account through another address.
_TRACKING = frozenset({"trackingurltemplate", "finalurlsuffix"})
ACTIVATES = "it sets something Active (or creates it Active), so it can serve and spend money."
REMOVES = "it removes, deletes or replaces items, which can't be undone."
MOVES_BUDGET = "it moves a campaign onto another budget, which can let it spend more money."
RAISES_BID = "it more than doubles a bid, so the account can spend faster."
CHANGES_BID = (
    "it changes a bid, a bid adjustment, boost, rate or percentage, a bidding target or the bid "
    "strategy (high risk whatever the amount), which can make the account spend faster."
)
REDIRECTS = (
    "it changes where clicks go (a landing page, a tracking template, a URL suffix or URL "
    "parameters), which can send every click through another address."
)
WIDENS = (
    "it adds or changes targeting (a criterion, a network, languages, optimized or predictive "
    "targeting, frequency caps or DSA pages), which can widen who sees the ads and spend more."
)
UNREVIEWED = (
    "it may spend money, serve ads, send clicks elsewhere or share data in a way no check here "
    "reads, so the user confirms it."
)
NOT_ROUTINE = "not on the reviewed list of routine changes"
EXPERIMENT = (
    "it starts, graduates or promotes an experiment: a graduated experiment becomes a campaign "
    "with the base campaign's whole budget, and the base campaign gets its whole budget back, "
    "so the two can spend twice as much."
)
OTHER_STATUS = "it sets a status other than Paused or Ended, which can let something serve."
DATES = "it changes when an item serves: a later end date (or none) lets it serve and spend again."
TIME_ZONE = (
    "it changes a campaign's time zone, which moves its daily budget's day and its ad schedule."
)
TRACKS = "it sends every click of the account through this address."


@dataclass(frozen=True)
class Shape:
    """What the registry adds to an operation for Microsoft: its service, the request's fields,
    and for a create whose items serve, their list and the status an item without one gets."""

    service: Literal["campaign", "customer"]
    fields: tuple[str, ...]
    serves: str = ""
    default_status: str = ""
    risk_reason: str = ""
    nested: bool = False
    # The key an item of `serves` has its status in.
    status_key: str = "Status"
    # On the reviewed list of routine changes: normal when it sets only BENIGN keys.
    routine: bool = False


def load(path: Path = SURFACE_FILE) -> tuple[Surface, dict[str, Shape]]:
    """The registry, checked: a read is a POST to a query path; Customer Management only reads;
    every path is its service's; no name the deny patterns find; every delete and Apply* is
    high risk; a routine change is a create or update without a risk floor; every other change
    is high risk."""
    data = json.loads(path.read_text())
    operations, shapes = [], {}
    for entry in data["operations"]:
        name, service, kind = entry["name"], entry["service"], entry["kind"]
        method, where = entry["method"], entry["path"]
        prefix, _ = _BASE[service]
        if not re.fullmatch(_NAME, name) or not re.fullmatch(prefix + r"[A-Za-z0-9/]+", where):
            raise ValueError(f"{name}: not a name or not its service's path: {where!r}")
        if kind == "read" and (method != "POST" or not _READ_PATH.search(where)):
            raise ValueError(f"{name}: a read is a POST to a query path")
        if service == "customer" and kind != "read":
            raise ValueError(f"{name}: Customer Management is offered for reading only")
        if DENIED_WORDS.search(name) or (
            service == "campaign" and CAMPAIGN_DENIED_WORDS.search(name)
        ):
            raise ValueError(f"{name}: its name says it is never offered (denied)")
        risk = entry.get("risk", "normal")
        if (kind == "delete" or method == "DELETE" or name.startswith("Apply")) and risk != "high":
            raise ValueError(f"{name}: a delete or an Apply* is high risk")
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
            service=service,
            fields=tuple(entry["fields"]),
            serves=entry.get("serves", ""),
            default_status=entry.get("default_status", ""),
            risk_reason=entry.get("risk_reason", ""),
            nested=name in NESTED,
            status_key=entry.get("status_key", "Status"),
            routine=routine,
        )
    return Surface(tuple(operations), denied=dict(data["denied"])), shapes


SURFACE, SHAPES = load()
# (Method, path as sent) -> the request's shape: what an apply counts its items by.
_SHAPE_OF = {
    (o.method, o.path.removeprefix(_BASE[SHAPES[o.name].service][0])): SHAPES[o.name]
    for o in SURFACE.operations
}


def scoped(
    operation: Operation, shape: Shape, body: Mapping[str, Any], account: str, customer: str
) -> dict[str, Any]:
    """The body as sent: canonical, only the request's own fields, nothing naming another
    account, customer or the customer's library, and the granted account, its customer and the
    Account scope put in."""
    unknown = sorted(set(body) - set(shape.fields))
    if unknown:
        takes = ", ".join(shape.fields) or "no fields"
        raise _refused(
            f"{operation.name} has no {', '.join(unknown)}. It takes: {takes} (see "
            f"{operation.doc or 'list_operations'})."
        )
    if len(json.dumps(body, separators=(",", ":"), default=str)) > MAX_BODY_CHARS:
        raise _refused(
            f"The body is too long for one call: split it into smaller {operation.name}."
        )
    canonical(body)
    _lists_of_objects(operation, shape, body)
    for problem in _outside(body, account, customer):
        raise _refused(problem)
    _unique_ids(body)
    sent = dict(body)
    if "AccountId" in shape.fields:
        sent["AccountId"] = account
    if "AccountIds" in shape.fields:
        sent["AccountIds"] = [account]
    if "CustomerId" in shape.fields:
        sent["CustomerId"] = customer
    for key in ("Scope", "SharedEntityScope"):
        if key in shape.fields:
            sent[key] = "Account"
    if operation.name in _SCOPED_CREATES:
        listed = _SCOPED_CREATES[operation.name]
        sent[listed] = [
            {**item, "Scope": "Account"} if isinstance(item, Mapping) else item
            for item in sent.get(listed) or []
        ]
    return sent


# The lists of the routine operations (the item checks read them: _items sees only objects).
_ROUTINE_LISTS = frozenset(
    {
        "Campaigns",
        "AdGroups",
        "Ads",
        "Keywords",
        "Labels",
        "LabelAssociations",
        "EntityNegativeKeywords",
        "NegativeKeywords",
        "Budgets",
        "Experiments",
        "SharedEntities",
        "ListItems",
    }
)


def _lists_of_objects(operation: Operation, shape: Shape, body: Mapping[str, Any]) -> None:
    """Refuses a field the item checks read (the shape's list of items, Campaigns, Budgets,
    SharedEntities, AccountProperties, a criterions list, and every list of a routine
    operation, at any depth) that is not a list of objects, and a list inside a list at any
    depth (review 2026-11-27, round 4): _items sees only the objects of a list, so a single
    object (or a list nested in a list) that Microsoft might read as the items would pass the
    budget, budget-move and default-status checks unjudged."""
    read = {shape.serves, "Campaigns", "Budgets", "SharedEntities", "AccountProperties"}
    read.add(_CRITERIONS.get(operation.name, ""))
    read.discard("")
    if shape.routine:
        read |= _ROUTINE_LISTS
    for key in sorted(read & set(body)):
        _object_list(key, body[key])
    for place, key, item in _walk(body, ""):
        if shape.routine and key in _ROUTINE_LISTS:
            _object_list(place, item)
        if isinstance(item, list) and any(isinstance(i, list) for i in item):
            raise _refused(f"{place}: a list inside a list is not read here: send a flat list.")


def _object_list(place: str, value: Any) -> None:
    if not isinstance(value, list) or not all(isinstance(i, Mapping) for i in value):
        raise _refused(f"{place} must be a list of objects, such as [{{...}}, {{...}}].")


# Creates whose items have a Scope: set to Account, so Microsoft's default never decides.
_SCOPED_CREATES = {"AddAudiences": "Audiences", "AddConversionGoals": "ConversionGoals"}


def canonical(value: Any, where: str = "body") -> None:
    """Refuses a body (any depth) Microsoft could read otherwise than the guards do: a key that
    is not PascalCase, a key twice in another case, a guarded key not in its exact spelling, a
    status, action or scope that is not a word."""
    if isinstance(value, Mapping):
        seen: dict[str, str] = {}
        for key, item in value.items():
            if not isinstance(key, str) or not _KEY.fullmatch(key):
                raise _refused(
                    f"{where}: {key!r} is not a field name as Microsoft's reference spells it."
                )
            folded = key.casefold()
            if folded in seen:
                raise _refused(f"{where}: {seen[folded]} and {key} are the same field twice.")
            seen[folded] = key
            exact = _GUARDED_FOLDED.get(folded)
            suffix = next((x for x in _SUFFIXES if folded.endswith(x.casefold())), "")
            if (exact is not None and exact != key) or (suffix and not key.endswith(suffix)):
                raise _refused(
                    f"{where}.{key}: spell it as Microsoft's reference does ({exact or suffix})."
                )
            if (
                (key in _WORD_KEYS or key.endswith(("Status", _SCOPE)))
                and item is not None
                and (not isinstance(item, str) or not _WORD.fullmatch(item))
            ):
                raise _refused(f"{where}.{key} must be one of Microsoft's words, not {item!r}.")
            if key.endswith(("Id", "Ids")):
                for one in item if isinstance(item, list) else [item]:
                    if (
                        isinstance(one, str)
                        and re.search(r"\d", one)
                        and not re.search(r"[A-Za-z]", one)
                        and not _ID_FORM.fullmatch(one)
                    ):
                        raise _refused(
                            f"{where}.{key}: {one!r} is not an id as Microsoft writes it (ASCII "
                            "digits, no leading zero)."
                        )
            canonical(item, f"{where}.{key}")
    elif isinstance(value, list):
        for n, item in enumerate(value):
            canonical(item, f"{where}[{n}]")


def _outside(value: Any, account: str, customer: str) -> Iterator[str]:
    """Why each part of `value` (any depth) leaves the granted account, in plain words."""
    if isinstance(value, Mapping):
        for key, item in value.items():
            if key in _ACCOUNT_KEYS and _given(item) and str(item) != account:
                yield f"{key} {item} is another account: a call stays in account {account}."
            elif key in _ACCOUNT_LISTS and _given(item):
                others = [str(i) for i in item] if isinstance(item, list) else [str(item)]
                if any(i != account for i in others):
                    yield f"{key} names another account: a call stays in account {account}."
            elif key in _CUSTOMER_KEYS and _given(item) and str(item) != customer:
                yield f"{key} {item} is another customer: a call stays in this account's."
            elif key.endswith(_SCOPE) and _given(item) and str(item).casefold() != "account":
                yield (
                    f"{key} {item}: only the account's own items are reachable (Account), not "
                    "the customer's shared library."
                )
            elif key == "CustomerShare" and _given(item):
                yield (
                    "CustomerShare shares an item with other accounts, which is never offered: "
                    "share it in Microsoft Advertising."
                )
            else:
                yield from _outside(item, account, customer)
    elif isinstance(value, list):
        for item in value:
            yield from _outside(item, account, customer)


def _unique_ids(body: Mapping[str, Any]) -> None:
    """Refuses a list that names one item twice: only one of its changes would be judged."""
    for key, value in body.items():
        if not isinstance(value, list):
            continue
        seen: set[str] = set()
        for item in value:
            if isinstance(item, Mapping) and _given(item.get("Id")):
                item_id = str(item["Id"])
                if item_id in seen:
                    raise _refused(f"{key} names {item_id} twice: change each item once a call.")
                seen.add(item_id)


def _given(value: Any) -> bool:
    return value is not None and value != "" and value != []


def risks_of(
    operation: Operation, shape: Shape, body: Mapping[str, Any], raises: Sequence[str] = ()
) -> list[str]:
    """Why a call is high risk, in words the person reads, each naming the items and fields;
    none for a normal one. High: any change not on the reviewed routine list, and a routine one
    that sets a key not on BENIGN (the net, naming the fields); a delete, remove or archive (also
    a status Deleted), or an operation the registry marks so; anything set to (or created) Active
    or Enabled, or to any status but Paused or Ended; an experiment started, graduated or
    promoted; a start or end date changed; any bid, bid adjustment, boost, rate or percentage,
    bidding target, bidding scheme or bid strategy set; where clicks go; targeting widened; a
    campaign moved onto another budget; a bid adjustment above +100%; the account's tracking
    address; a budget raise (`raises`, judged against the budget as it is by the caller)."""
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
    elif operation.risk == "high":
        found.append(f"{operation.name}: Microsoft marks it high risk.")
    for why, places in _risky_places(operation, shape, body).items():
        found.append(_reason(places, why))
    found += raises
    if shape.routine and unknown:
        found.append(f"{NOT_ROUTINE[0].upper()}{NOT_ROUTINE[1:]}{fields}: {UNREVIEWED}")
    return list(dict.fromkeys(found))


def _risky_places(
    operation: Operation, shape: Shape, body: Mapping[str, Any]
) -> dict[str, list[str]]:
    """Why -> the places (`Campaigns[59].Status = Active`) that make the call high risk."""
    found: dict[str, list[str]] = {}
    for place, key, item in _walk(body, ""):
        text = str(item).casefold() if isinstance(item, str) else ""
        status = key.endswith("Status") and _given(item)
        if key == "ExperimentStatus" and status and text not in _STOPS:
            found.setdefault(EXPERIMENT, []).append(f"{place} = {item}")
        elif status and text in _ACTIVE:
            found.setdefault(ACTIVATES, []).append(f"{place} = {item}")
        elif (status and text in _DELETING) or (
            key in ("Action", "ActionType") and text in _REMOVING
        ):
            found.setdefault(REMOVES, []).append(f"{place} = {item}")
        elif status and text not in _STOPS:
            found.setdefault(OTHER_STATUS, []).append(f"{place} = {item}")
        elif key == "Multiplier" and item is not None and _number(item, place) > MAX_MULTIPLIER:
            found.setdefault(RAISES_BID, []).append(f"{place} = {item}")
        elif _bid(key, item):
            found.setdefault(CHANGES_BID, []).append(f"{place} = {_cut(item, 80)}")
        elif key in _DATES and operation.kind != "create" and _given(item):
            found.setdefault(DATES, []).append(f"{place} = {_cut(item, 80)}")
        elif key == "Languages" and operation.kind != "create":
            found.setdefault(WIDENS, []).append(f"{place} = {_cut(item, 80)}")
        elif key.casefold() == "timezone" and operation.kind != "create" and _given(item):
            found.setdefault(TIME_ZONE, []).append(f"{place} = {_cut(item, 80)}")
        elif key.casefold() in _REDIRECT_KEYS and _given(item):
            found.setdefault(REDIRECTS, []).append(f"{place} = {_cut(item, 80)}")
        elif key.casefold() in _TARGETING_KEYS:
            found.setdefault(WIDENS, []).append(f"{place} = {_cut(item, 80)}")
    listed = _CRITERIONS.get(operation.name)
    if listed:
        for n, item in _items(body, listed):
            kind = item.get("Type")
            if not (isinstance(kind, str) and kind.casefold().startswith("negative")):
                found.setdefault(WIDENS, []).append(f"{listed}[{n}] ({kind or 'no Type'})")
    if shape.serves and shape.default_status.casefold() in _ACTIVE:
        status_key = shape.status_key
        for n, item in _items(body, shape.serves):
            if not _given(item.get(status_key)):
                found.setdefault(ACTIVATES, []).append(
                    f"{shape.serves}[{n}].{status_key} not set ({shape.default_status})"
                )
    if operation.name == "UpdateCampaigns":
        for n, item in _items(body, "Campaigns"):
            if _given(item.get("BudgetId")):
                found.setdefault(MOVES_BUDGET, []).append(
                    f"Campaigns[{n}].BudgetId = {item['BudgetId']}"
                )
    if operation.name == "SetAccountProperties":
        for n, item in _items(body, "AccountProperties"):
            name = item.get("Name")
            if not isinstance(name, str):
                raise _refused(f"AccountProperties[{n}].Name must be the property's name.")
            if name.casefold() in _TRACKING:
                found.setdefault(TRACKS, []).append(
                    f"AccountProperties[{n}] {name} = {item.get('Value')}"
                )
    return found


def _bid(key: str, item: Any) -> bool:
    """Whether a field sets a bid, a bid adjustment, boost, rate or percentage, a bidding target,
    a bidding scheme or a bid strategy (any key whose name says so, in any case). A list of items
    (BidStrategies) is not one: its items' fields are judged one by one."""
    if not _given(item) or key.startswith("Return"):
        return False
    if isinstance(item, list) and all(isinstance(i, Mapping) for i in item):
        return False
    return key in _BID_KEYS or bool(SPEND_RATE.search(key.casefold()))


def _reason(places: list[str], why: str) -> str:
    named = ", ".join(places[:NAMED_PLACES])
    more = f" and {len(places) - NAMED_PLACES} more" if len(places) > NAMED_PLACES else ""
    return f"{named}{more}: {why}"


def _walk(value: Any, place: str) -> Iterator[tuple[str, str, Any]]:
    """(Place, key, value) of every field at any depth: `Campaigns[0].Status`."""
    if isinstance(value, Mapping):
        for key, item in value.items():
            here = f"{place}.{key}" if place else str(key)
            yield here, str(key), item
            yield from _walk(item, here)
    elif isinstance(value, list):
        for n, item in enumerate(value):
            yield from _walk(item, f"{place}[{n}]")


def _number(value: Any, place: str) -> Decimal:
    if isinstance(value, bool):
        raise _refused(f"{place} must be a number.")
    try:
        return Decimal(str(value))
    except InvalidOperation:
        raise _refused(f"{place} must be a number.") from None


def _items(body: Mapping[str, Any], key: str) -> list[tuple[int, Mapping[str, Any]]]:
    found = body.get(key)
    if not isinstance(found, list):
        return []
    return [(n, i) for n, i in enumerate(found) if isinstance(i, Mapping)]


def _operation(name: str) -> tuple[Operation, Shape]:
    segment(name)  # a name, never a path: it only picks an entry of the registry
    found = SURFACE.get(name)
    if found is None:
        why = SURFACE.denied.get(name)
        if why:
            raise _refused(f"{name} is never offered to AI clients: {why}.")
        raise _refused(
            f"Microsoft Advertising has no operation {name!r} here: run_read list_operations "
            "lists them."
        )
    return found, SHAPES[name]


def read_error(response: requests.Response) -> ConnectorError:
    """A refused read: a login, quota or passing failure as any call's; else Microsoft's own
    reason, in its words."""
    error = api_error(response)
    try:
        said = [str(i.get("Message") or "") for i in faults(response.json())]
    except ValueError:
        said = []
    if error.kind is ErrorKind.BUG and any(said):
        return ConnectorError(
            ErrorKind.USER_ACTION,
            str(error),
            user_message="Microsoft Advertising refused the read: "
            + " ".join(s for s in said if s),
        )
    return error


# What a read of the account or its customer returns: no billing, payment, tax, address, users
# or linked agencies (owner, 2026-11-27).
_ACCOUNT_FIELDS = frozenset(
    {
        "Id",
        "Name",
        "Number",
        "CurrencyCode",
        "TimeZone",
        "Language",
        "AccountLifeCycleStatus",
        "PauseReason",
        "ParentCustomerId",
        "AccountMode",
        "AutoTagType",
        "LastModifiedTime",
    }
)
_CUSTOMER_FIELDS = frozenset(
    {
        "Id",
        "Name",
        "Number",
        "MarketCountry",
        "MarketLanguage",
        "Industry",
        "ServiceLevel",
        "CustomerLifeCycleStatus",
        "LastModifiedTime",
    }
)
# Keys no answer returns, at any depth (kit.surface.redact; security review, round 3): secrets
# and credentials; signed or expiring addresses (GetOfflineConversionReports' FileUrl and
# FileUrlExpiryTimeUtc, an ErrorLogUrl, any download, upload or report address); webhooks;
# people's e-mail, phone, names, addresses and hashed contact data (consumers, leads, contacts,
# callers, customer-list user data); users and logins (CreatedByUser*, Google*); billing, payment,
# invoices and tax; other accounts an item is shared with and linked agencies. Unambiguous words
# match in any case; short ones (Tax, User, Lead, Contact, Address, Person) as a PascalCase word.
HIDDEN = re.compile(
    r"(?i:secret|token|password|passwd|credential|auth\w*key|apikey|signature|fileurl|downloadurl"
    r"|uploadurl|errorlogurl|reporturl|expir|webhook|e-?mail|phone|consumer|login|billing|billto"
    r"|payment|invoice|hashed|customershare|linkedagenc|google|createdby|lastmodifiedby|caller"
    r"|firstname|lastname|fullname|username)"
    r"|Tax(?:es)?(?![a-z])|Users?(?![a-z])|Leads?(?![a-z])|Contacts?(?![a-z])"
    r"|(?<!Ip)Address(?:es)?(?![a-z])|Persons?(?![a-z])|People(?![a-z])"
)
# A text value that is a signed address (a key not named above): replaced, never returned.
SIGNED = re.compile(
    r"(?:&amp;|[?&;])(?:sig|signature|token|access_token|code|key-pair-id|x-amz-signature"
    r"|x-goog-signature|x-amz-credential)=",
    re.IGNORECASE,
)
SIGNED_TEXT = "(a signed address, not shown)"
LEFT_OUT = (
    "{count} items of the customer's shared library (Scope Customer) are left out: only this "
    "account's own items are offered."
)


def readable(operation: Operation, answer: Mapping[str, Any]) -> dict[str, Any]:
    """A read's answer as the AI client gets it: the account and its customer by allow-list,
    no HIDDEN key and no signed address at any depth, and no item of the customer's shared
    library."""
    shown: dict[str, Any] = {}
    for key, value in answer.items():
        if operation.name == "GetAccount" and isinstance(value, Mapping):
            value = {k: v for k, v in value.items() if k in _ACCOUNT_FIELDS}
        elif operation.name in ("GetCustomer", "GetAccessibleCustomer") and isinstance(
            value, Mapping
        ):
            value = {k: v for k, v in value.items() if k in _CUSTOMER_FIELDS}
        shown[key] = value
    left_out = [0]
    cleaned: dict[str, Any] = _clean(redact(shown, HIDDEN), left_out)
    if left_out[0]:
        cleaned["LeftOut"] = LEFT_OUT.format(count=left_out[0])
    return cleaned


def answered(answer: Any) -> Any:
    """Microsoft's answer to a change as its notes keep it: no HIDDEN key, no signed address."""
    return _clean(redact(answer, HIDDEN), [0])


def _clean(value: Any, left_out: list[int]) -> Any:
    """`value` without the customer's shared items (counted in `left_out`) and with every signed
    address replaced."""
    if isinstance(value, Mapping):
        return {k: _clean(v, left_out) for k, v in value.items()}
    if isinstance(value, list):
        kept = []
        for item in value:
            if isinstance(item, Mapping) and str(item.get("Scope") or "").casefold() == "customer":
                left_out[0] += 1
                continue
            kept.append(_clean(item, left_out))
        return kept
    if isinstance(value, str) and SIGNED.search(value):
        return SIGNED_TEXT
    return value


class ApiReadParams(Params):
    operation: str = Field(
        pattern=_NAME,
        description="A read's name from list_operations (kind read), such as "
        "GetCampaignsByAccountId or GetKeywordsByAdGroupId.",
    )
    body: dict[str, Any] = Field(
        default_factory=dict,
        description="The request's fields as Microsoft's reference shows them (the doc link of "
        "list_operations). AccountId and CustomerId are filled in with this account's.",
    )


class ApiRead(_Scoped, Read[ApiReadParams]):
    """Runs any read Microsoft Advertising's API has (list_operations, kind read): campaigns, ad
    groups, ads, keywords, extensions, audiences, budgets, bid strategies, labels, conversion
    goals, UET tags, experiments, and the account itself. It never changes anything. The call
    stays in this account: AccountId and CustomerId are filled in, a body naming another account
    or the customer's shared library is refused, and the customer's shared items, billing, tax,
    linked accounts, secrets, signed download addresses and people's contact data (e-mail, phone,
    names, users) are left out of the answer. Performance numbers come from run_report."""

    name = "api_read"
    title = "Read anything in Microsoft Advertising's API"
    params = ApiReadParams

    def run(self, settings: Mapping[str, str], params: ApiReadParams, ctx: Ctx) -> Any:
        operation, shape = _operation(params.operation)
        if operation.kind != "read":
            raise _refused(
                f"{operation.name} changes the account, so api_read never sends it: preview it "
                "with preview_change, action api_call (Editing)."
            )
        account, customer = self._target(settings, ctx)
        body = scoped(operation, shape, params.body, account, customer)
        prefix, base = _BASE[shape.service]
        answer = self._source._api(ctx).post(
            f"{base}/{operation.path.removeprefix(prefix)}",
            body,
            customer_id=customer,
            account_id=account,
            method=operation.method,
            refusal=read_error,
        )
        return readable(operation, answer)


class ApiCallParams(Params):
    operation: str = Field(
        pattern=_NAME,
        description="An operation's name from list_operations (kind create, update, delete or "
        "other), such as AddCampaigns, UpdateAdGroups or DeleteKeywords.",
    )
    body: dict[str, Any] = Field(
        default_factory=dict,
        description="The request's fields as Microsoft's reference shows them (the doc link of "
        "list_operations). AccountId is filled in with this account's.",
    )


@dataclass(frozen=True)
class _Library:
    """An operation that names items of a kind the customer's shared library holds too: where
    their ids are in the body, and how to read them in the account's own scope."""

    listed: str
    kind: str
    path: str
    asked: Callable[[list[str]], dict[str, Any]]
    answered: str
    # The id's key when `listed` is one object (CustomerListAudience.Id), not a list.
    one: str = ""


_GOAL_TYPES = (
    "Url,Duration,PagesViewedPerVisit,Event,AppInstall,OfflineConversion,InStoreTransaction"
)
_AUDIENCE_TYPES = (
    "RemarketingList,Custom,InMarket,Product,SimilarRemarketingList,CombinedList,CustomerList,"
    "ImpressionBasedRemarketingList"
)


def _goals(ids: list[str]) -> dict[str, Any]:
    return {"ConversionGoalIds": ids, "ConversionGoalTypes": _GOAL_TYPES}


def _tags(ids: list[str]) -> dict[str, Any]:
    return {"TagIds": ids, "ReturnAdditionalFields": "CustomerShare"}


def _audiences(ids: list[str]) -> dict[str, Any]:
    return {"AudienceIds": ids, "Type": _AUDIENCE_TYPES}


def _strategies(ids: list[str]) -> dict[str, Any]:
    return {"BidStrategyIds": ids, "Scope": "Account"}


_LIBRARIES = {
    "UpdateConversionGoals": _Library(
        "ConversionGoals",
        "conversion goal",
        "ConversionGoals/QueryByIds",
        _goals,
        "ConversionGoals",
    ),
    "UpdateUetTags": _Library("UetTags", "UET tag", "UetTags/QueryByIds", _tags, "UetTags"),
    "UpdateAudiences": _Library(
        "Audiences", "audience", "Audiences/QueryByIds", _audiences, "Audiences"
    ),
    "DeleteAudiences": _Library(
        "AudienceIds", "audience", "Audiences/QueryByIds", _audiences, "Audiences"
    ),
    "UpdateBidStrategies": _Library(
        "BidStrategies", "bid strategy", "BidStrategies/QueryByIds", _strategies, "BidStrategies"
    ),
    "DeleteBidStrategies": _Library(
        "BidStrategyIds", "bid strategy", "BidStrategies/QueryByIds", _strategies, "BidStrategies"
    ),
    # Review 2026-11-27, round 2 (High): a customer list of the customer's level is every
    # account's.
    "ApplyCustomerListItems": _Library(
        "CustomerListAudience",
        "customer list",
        "Audiences/QueryByIds",
        _audiences,
        "Audiences",
        one="Id",
    ),
    "ApplyCustomerListUserData": _Library(
        "CustomerListUserData",
        "customer list",
        "Audiences/QueryByIds",
        _audiences,
        "Audiences",
        one="AudienceId",
    ),
}


class ApiCall(_MicrosoftAction[ApiCallParams]):
    """Makes any change Microsoft Advertising's Campaign Management API has (list_operations,
    kind create, update, delete or other): add, update or delete campaigns, ad groups, ads,
    keywords, extensions, audiences, budgets, labels, conversion goals and the rest. Microsoft
    has no validate-only mode: the preview shows the request, and Microsoft checks it only when
    it is applied, once. Normal only for a routine change (labels, negative keywords, names, ad
    text, pausing, campaigns, ad groups and keywords created Paused, budgets created or lowered:
    list_operations shows every other change as high risk) that sets only reviewed fields. High
    risk, so ask the user and confirm: every other change, and any field not on the reviewed list;
    a delete (also a status set to Deleted), anything set or created Active (or any status but
    Paused or Ended), an experiment started, graduated or promoted, a start or end date changed,
    any bid, bid adjustment, boost, rate or percentage, bidding target or bid strategy set, Smart
    Bidding's inputs (seasonality, value rules, conversion goals), where clicks go (final URLs,
    tracking templates, URL suffixes and parameters) at any level, targeting (criterions,
    networks, optimized targeting, frequency caps), a budget raise (at most double the budget as
    it is now), a campaign moved onto another budget, and changes that can't be taken back. A
    budget's type is never changed here. The call stays in this account:
    AccountId is filled in, and a body naming another account, sharing with one, or changing
    the customer's shared library is refused. Users, access, account links and billing are
    never offered."""

    name = "api_call"
    title = "Make any change in Microsoft Advertising's API"
    params = ApiCallParams

    def plan(self, settings: Mapping[str, str], params: ApiCallParams, ctx: Ctx) -> Planned:
        operation, shape = _operation(params.operation)
        if operation.kind == "read" or shape.service != "campaign":
            raise _refused(f"{operation.name} only reads: run it with run_read, read api_read.")
        account, customer = self._target(settings, ctx)
        body = scoped(operation, shape, params.body, account, customer)
        _no_budget_type_change(operation, body)
        self._own_library(settings, operation, body, ctx)
        lines, notes, raises, before = self._budgets(settings, operation, body, ctx)
        if operation.name == "UpdateCampaigns":
            more = self._moves(settings, body, ctx)
            lines += more[0]
            notes += [n for n in more[1] if n not in notes]
            raises += more[2]
            before |= more[3]
        prefix, _ = _BASE[shape.service]
        places = _risky_places(operation, shape, body)
        listed, items = _main_list(shape, body)
        risky_items = {
            int(found[1])
            for found in (
                re.match(re.escape(listed) + r"\[(\d+)\]", place)
                for each in places.values()
                for place in each
            )
            if found
        }
        shown = sorted(set(range(min(len(items), SHOWN_ITEMS))) | risky_items)
        for n in shown:
            lines.append(Line(what=f"{listed}[{n}]", before="", after=_cut(items[n], ITEM_CHARS)))
        rest = {
            k: v for k, v in body.items() if k not in ("AccountId", "AccountIds") and k != listed
        }
        if rest or not items:
            lines.append(Line(what="Request", before="", after=_cut(rest, ITEM_CHARS * 3)))
        if len(items) > len(shown):
            notes.append(f"And {len(items) - len(shown)} more {listed} not shown here.")
        planned = Planned(
            change=Change(
                summary=f"{operation.name}: {operation.summary}",
                lines=lines,
                notes=[_PREVIEW_NOTE, *notes]
                + ([f"Reference: {operation.doc}"] if operation.doc else []),
            ),
            requests=[[operation.method, operation.path.removeprefix(prefix), body]],
            state={"before": before} if before else None,
        )
        reasons = risks_of(operation, shape, body, raises)
        return risky(planned, *reasons) if reasons else planned

    def apply(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> Change:
        """Sends the request once. A refusal of the whole request, or of every item it names
        (nested items counted one by one), is a refusal; otherwise the change was made, in part
        when Microsoft refused some items, and says so."""
        (answer,) = self._send(settings, planned, ctx)
        change = planned.change
        found = refused_by(answer)
        if found is None:
            return change.model_copy(
                update={
                    "notes": [
                        *change.notes,
                        "Microsoft Advertising answered: " + _cut(answered(answer), ANSWER_CHARS),
                    ]
                }
            )
        method, path, body = planned.requests[0]
        refused, total = _refused_units(_SHAPE_OF.get((method, path)), body, answer)
        if total <= 1 or (refused is not None and refused >= total):
            raise found
        said = (
            f"{refused} of {total} items were refused"
            if refused is not None
            else "Microsoft Advertising refused part of it without saying which"
        )
        return change.model_copy(
            update={
                "summary": "Partly made: " + change.summary,
                "notes": [
                    *change.notes,
                    f"{found.user_message} ({said}.) The rest was made: check with api_read "
                    "before asking again.",
                    "Microsoft Advertising answered: " + _cut(answered(answer), ANSWER_CHARS),
                ],
            }
        )

    def _own_library(
        self, settings: Mapping[str, str], operation: Operation, body: Mapping[str, Any], ctx: Ctx
    ) -> None:
        """Refuses items the operation names by id that are not the account's own: the
        customer's shared library (Scope Customer, or shared with other accounts) changes every
        account of the customer. Read in the account's own scope first."""
        if operation.name == "UpdateSharedEntities":
            self._own_lists(settings, body, ctx)
            return
        rule = _LIBRARIES.get(operation.name)
        if rule is None:
            return
        ids = _one_id(body, rule) if rule.one else _ids(body, rule.listed, rule.kind)
        if not ids:
            return
        found = self._read(
            settings,
            ctx,
            rule.path,
            rule.asked(ids),
            rule.answered,
            gone=f"A {rule.kind} named is not in this account.",
        )
        own = {str(item.get("Id")) for item in found if _own(item)}
        others = [i for i in ids if i not in own]
        if others:
            raise _refused(
                f"{rule.kind} {', '.join(others)}: not this account's own (the customer's shared "
                "library, shared with other accounts, or not found), so a call here can't change "
                "it. Change it in Microsoft Advertising."
            )

    def _own_lists(self, settings: Mapping[str, str], body: Mapping[str, Any], ctx: Ctx) -> None:
        by_type: dict[str, list[str]] = {}
        for n, item in _items(body, "SharedEntities"):
            kind = item.get("Type")
            if not isinstance(kind, str) or not _WORD.fullmatch(kind):
                raise _refused(f"SharedEntities[{n}] needs its Type (such as NegativeKeywordList).")
            by_type.setdefault(kind, []).extend(_ids({"x": [item]}, "x", "shared list"))
        for kind, ids in by_type.items():
            found = self._read(
                settings,
                ctx,
                "SharedEntities/Query",
                {"SharedEntityType": kind, "SharedEntityScope": "Account"},
                "SharedEntities",
                gone="A shared list named is not in this account.",
            )
            own = {str(item.get("Id")) for item in found if _own(item)}
            others = [i for i in ids if i not in own]
            if others:
                raise _refused(
                    f"shared list {', '.join(others)}: not this account's own (the customer's "
                    "shared library, or not found), so a call here can't change it."
                )

    def _budgets(
        self, settings: Mapping[str, str], operation: Operation, body: Mapping[str, Any], ctx: Ctx
    ) -> tuple[list[Line], list[str], list[str], dict[str, str]]:
        """A daily budget an update sets: its line, and a raise judged as set_daily_budget does
        (at most double the budget as it is now, high risk)."""
        if operation.name == "UpdateCampaigns":
            listed, key, kind = "Campaigns", "DailyBudget", "campaign"
        elif operation.name == "UpdateBudgets":
            listed, key, kind = "Budgets", "Amount", "shared budget"
        else:
            return [], [], [], {}
        wanted = _amounts(_items(body, listed), key, kind)
        if not wanted:
            return [], [], [], {}
        if kind == "campaign":
            found = self._campaigns(settings, list(wanted), ctx)
        else:
            found = self._shared(settings, list(wanted), ctx)
        currency = self._currency(settings, ctx)
        lines: list[Line] = []
        notes: list[str] = []
        raises: list[str] = []
        before: dict[str, str] = {}
        for item_id, (n, after) in wanted.items():
            item = found.get(item_id)
            if item is None:
                raise _refused(f"There is no {kind} {item_id} in this account.")
            named = _named(kind, item.get("Name"), item_id)
            if kind == "campaign" and str(item.get("BudgetId") or "") not in ("", "0"):
                raise _refused(
                    f"The {named} uses a shared budget: change it with UpdateBudgets (or "
                    "set_daily_budget)."
                )
            now = item.get(key)
            if now is None:
                raise _refused(f"The {named} has no daily budget to set.")
            was = Decimal(str(now)).quantize(Decimal("0.01"), ROUND_HALF_UP)
            if judge_budget(was, after, named, currency):
                raises.append(
                    f"{listed}[{n}].{key} = {after} (the {named}, now "
                    f"{_money(was, currency)}): {RAISE_RISK}"
                )
                notes.append(RAISE_NOTE)
            before[item_id] = str(was)
            lines.append(
                Line(
                    what=f"Daily budget of the {named}",
                    before=_money(was, currency),
                    after=_money(after, currency),
                )
            )
        return lines, list(dict.fromkeys(notes)), raises, before

    def _moves(
        self, settings: Mapping[str, str], body: Mapping[str, Any], ctx: Ctx
    ) -> tuple[list[Line], list[str], list[str], dict[str, str]]:
        """Campaigns moved onto another budget: the new budget's amount judged against the
        campaign's budget as it is now, as a raise is (at most double, high risk)."""
        moves: dict[str, tuple[int, str]] = {}
        for n, item in _items(body, "Campaigns"):
            if not _given(item.get("BudgetId")):
                continue
            item_id, budget_id = str(item.get("Id") or ""), str(item["BudgetId"])
            if not ID_TEXT.fullmatch(item_id) or not ID_TEXT.fullmatch(budget_id):
                raise _refused(
                    f"Campaigns[{n}]: a campaign moved to a budget needs both ids (digits)."
                )
            if _given(item.get("DailyBudget")):
                raise _refused(f"Campaigns[{n}]: set its BudgetId or its DailyBudget, not both.")
            moves[item_id] = (n, budget_id)
        if not moves:
            return [], [], [], {}
        found = self._campaigns(settings, list(moves), ctx)
        shared_ids = {b for _, b in moves.values()} | {
            str(c.get("BudgetId"))
            for c in found.values()
            if str(c.get("BudgetId") or "") not in ("", "0")
        }
        shared = self._shared(settings, sorted(shared_ids), ctx)
        currency = self._currency(settings, ctx)
        lines: list[Line] = []
        raises: list[str] = []
        before: dict[str, str] = {}
        for item_id, (n, budget_id) in moves.items():
            campaign = found.get(item_id)
            if campaign is None:
                raise _refused(f"There is no campaign {item_id} in this account.")
            named = _named("campaign", campaign.get("Name"), item_id)
            own = str(campaign.get("BudgetId") or "") in ("", "0")
            now = (
                campaign.get("DailyBudget")
                if own
                else (shared.get(str(campaign["BudgetId"])) or {}).get("Amount")
            )
            target = shared.get(budget_id)
            if now is None or target is None or target.get("Amount") is None:
                raise _refused(
                    f"The budget of the {named} or budget {budget_id} can't be read, so the move "
                    "can't be checked: make it in Microsoft Advertising."
                )
            was = Decimal(str(now)).quantize(Decimal("0.01"), ROUND_HALF_UP)
            after = Decimal(str(target["Amount"])).quantize(Decimal("0.01"), ROUND_HALF_UP)
            if judge_budget(was, after, named, currency):
                raises.append(
                    f"Campaigns[{n}].BudgetId = {budget_id} (the {named}, now "
                    f"{_money(was, currency)}, onto {_money(after, currency)}): {RAISE_RISK}"
                )
            before[item_id] = str(was)
            lines.append(
                Line(
                    what=f"Daily budget of the {named}",
                    before=_money(was, currency),
                    after=f"{_money(after, currency)} (budget {budget_id})",
                )
            )
        return lines, [RAISE_NOTE] if raises else [], raises, before

    def _campaigns(
        self, settings: Mapping[str, str], ids: list[str], ctx: Ctx
    ) -> dict[str, dict[str, Any]]:
        account, _ = self._target(settings, ctx)
        found = self._read(
            settings,
            ctx,
            "Campaigns/QueryByIds",
            {"AccountId": account, "CampaignIds": ids, "CampaignType": _CAMPAIGN_TYPES},
            "Campaigns",
            gone="A campaign named is not in this account.",
        )
        return {str(c.get("Id")): c for c in found}

    def _shared(
        self, settings: Mapping[str, str], ids: list[str], ctx: Ctx
    ) -> dict[str, dict[str, Any]]:
        found = self._read(
            settings,
            ctx,
            "Budgets/QueryByIds",
            {"BudgetIds": ids},
            "Budgets",
            gone="A budget named is not in this account.",
        )
        return {str(b.get("Id")): b for b in found}


def _no_budget_type_change(operation: Operation, body: Mapping[str, Any]) -> None:
    """Refuses a budget type set by a change of an existing item (review 2026-11-27, round 2):
    a lifetime budget switched to a daily one makes its whole amount a day's, which no check
    here can judge. A create sets its type freely: what it creates is judged as created."""
    if operation.kind == "create":
        return
    for place, key, item in _walk(body, ""):
        if key == "BudgetType" and _given(item):
            raise _refused(
                f"{place}: a budget's type (daily or lifetime) is not changed here, because the "
                "amount would then mean something else. Change it in Microsoft Advertising."
            )


def _own(item: Mapping[str, Any]) -> bool:
    """An item of the account's own: not the customer's scope, not shared with other accounts."""
    return str(item.get("Scope") or "").casefold() != "customer" and not _given(
        item.get("CustomerShare")
    )


def _one_id(body: Mapping[str, Any], rule: _Library) -> list[str]:
    """The id of the one item `rule.listed` names; refused when it can't be read."""
    value = body.get(rule.listed)
    item_id = str(value.get(rule.one) or "") if isinstance(value, Mapping) else ""
    if not ID_TEXT.fullmatch(item_id):
        raise _refused(f"{rule.listed} needs its {rule.one} (digits): the {rule.kind} it changes.")
    return [item_id]


def _ids(body: Mapping[str, Any], listed: str, kind: str) -> list[str]:
    """The ids `listed` names: its items' Id, or the ids themselves; digits each."""
    value = body.get(listed)
    if value is None:
        return []
    if not isinstance(value, list):
        raise _refused(f"{listed} is a list of {kind}s.")
    ids = [str(i.get("Id") or "") if isinstance(i, Mapping) else str(i) for i in value]
    for item_id in ids:
        if not ID_TEXT.fullmatch(item_id):
            raise _refused(f"Each {kind} in {listed} needs its Id (digits).")
    return ids


def _amounts(
    items: list[tuple[int, Mapping[str, Any]]], key: str, kind: str
) -> dict[str, tuple[int, Decimal]]:
    """Id -> the place and the new amount of every item that sets `key`."""
    found: dict[str, tuple[int, Decimal]] = {}
    for n, item in items:
        if not _given(item.get(key)):
            continue
        item_id = str(item.get("Id") or "")
        if not ID_TEXT.fullmatch(item_id):
            raise _refused(f"Each {kind} whose {key} is set needs its Id (digits).")
        if isinstance(item[key], bool):
            raise _refused(f"{key} of {kind} {item_id} is not an amount.")
        try:
            amount = Decimal(str(item[key])).quantize(Decimal("0.01"), ROUND_HALF_UP)
        except InvalidOperation:
            raise _refused(f"{key} of {kind} {item_id} is not an amount.") from None
        if not amount.is_finite() or amount <= 0:
            raise _refused(f"{key} of {kind} {item_id} must be above zero.")
        if item_id in found:
            raise _refused(f"{kind} {item_id} is named twice: change each item once a call.")
        found[item_id] = (n, amount)
    return found


def _refused_units(
    shape: Shape | None, body: Mapping[str, Any], answer: Mapping[str, Any]
) -> tuple[int | None, int]:
    """How many items Microsoft refused (None: it did not say which) of how many the request
    names. In an operation whose answer carries NestedPartialErrors (NESTED), a nested item (a
    negative keyword of an entity) is one item: an entity whose own error has no nested index is
    all of its items. Elsewhere each item of the request's list is one."""
    if shape is not None:
        _, parents = _main_list(shape, body)
    else:
        lists = [v for k, v in body.items() if isinstance(v, list) and v and k != "AccountIds"]
        parents = lists[0] if lists else []
    nested = shape is not None and shape.nested
    sizes = [_nested_size(item) if nested else 1 for item in parents] or [1]
    total = sum(sizes)
    refused: set[tuple[int, int]] = set()
    unknown = False
    for error in answer.get("PartialErrors") or []:
        if not isinstance(error, Mapping):
            continue
        index = error.get("Index")
        if isinstance(index, int) and 0 <= index < len(sizes):
            refused |= {(index, j) for j in range(sizes[index])}
        else:
            unknown = True
    for error in answer.get("NestedPartialErrors") or []:
        if not isinstance(error, Mapping):
            continue
        index = error.get("Index")
        if not (isinstance(index, int) and 0 <= index < len(sizes)):
            unknown = True
            continue
        batch = [b for b in error.get("BatchErrors") or [] if isinstance(b, Mapping)]
        if not batch:
            refused |= {(index, j) for j in range(sizes[index])}
        for item in batch:
            j = item.get("Index")
            if isinstance(j, int) and 0 <= j < sizes[index]:
                refused.add((index, j))
            else:
                unknown = True
    if unknown and len(refused) < total:
        return None, total
    return len(refused), total


def _nested_size(item: Any) -> int:
    if isinstance(item, Mapping):
        return max((len(v) for v in item.values() if isinstance(v, list) and v), default=1)
    return 1


def _main_list(shape: Shape, body: Mapping[str, Any]) -> tuple[str, list[Any]]:
    """The request's list of items (Campaigns, KeywordIds, ...): what the preview shows one by
    one. None for a request without one."""
    for key in shape.fields:
        value = body.get(key)
        if key not in ("AccountIds",) and isinstance(value, list) and value:
            return key, value
    return "", []


def _cut(value: Any, chars: int) -> str:
    text = value if isinstance(value, str) else json.dumps(value, separators=(",", ":"))
    return text if len(text) <= chars else text[: chars - 1] + "…"
