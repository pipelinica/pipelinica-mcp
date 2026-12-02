"""What Facebook Ads' whole API never offers (docs/mcp.md, section 11, "Never offered"), as data
shared by the registry's generator (tools/facebook_ads_surface.py) and the runtime (`_api.load`,
`_api.check_fields`): a registry that offers a denied operation fails at load, and a field that
names one is never read."""

import re

_ACCESS = "it shows or changes who has access to the ad account (users, permissions, agencies)"
_LINKS = (
    "it links or shares the ad account or its audiences with other accounts, businesses or apps"
)
_MONEY = "it is about billing, payment methods or funding sources"
_PEOPLE = "it uploads or removes people's personal data in a customer list: do that in Ads Manager"
_LEADS = (
    "it reads leads' personal data (names, e-mails, phone numbers): Pipelinica never gives it to "
    "AI clients"
)
_UNCAPPED = (
    "it raises a budget for a period past the cap Pipelinica checks (double the budget of 24 "
    "hours ago): schedule it in Ads Manager"
)

# Edges never offered, matched against `<type>.<edge>`: the first match decides (a new edge Meta
# adds with such a name is denied too). Access, links and billing would let an AI client give
# itself or others access to the money or the account.
DENY_EDGES: tuple[tuple[str, str], ...] = (
    (r"\.leads$|leadgen", _LEADS),
    (r"^customaudience\.(users|usersreplace|salts|sessions)$|usersofanyaudience", _PEOPLE),
    (r"user|permission|assigned|agenc|onbehalf", _ACCESS),
    (r"business|owner|partner|adaccounts|shared|subscribed_apps", _LINKS),
    (r"funding|billing|payment|invoice|spend_cap|credit", _MONEY),
    (r"token|credential|password|secret", "it is about logins and credentials"),
    (r"account_creation|\.adaccount$", "it creates or closes ad accounts"),
    (r"\.async_batch_requests$|\.batch$", "a batch carries requests the registry can't check"),
    (r"customaudiencestos", "it accepts Meta's terms for the business: the person does that"),
)
# Operations never offered by name, whatever their edge.
DENY_OPERATIONS: dict[str, str] = {
    "account.update": "it changes the ad account's own settings (its spending limit, currency, "
    "time zone, business details): the person does that in Ads Manager",
    "campaign.budget_schedules.create": _UNCAPPED,
    "adset.budget_schedules.create": _UNCAPPED,
}
# Reads offered though an edge pattern above denies them, each with the one path it may have
# (owner, 2026-11-27): the people with access to the granted ad account, as Graph's AdAccountUser
# gives them (id, name, tasks; it has no e-mail). Only this GET: inviting, removing or changing a
# role stays denied, and so does `assigned_users`, which needs a Business Manager (`business`) and
# reads that business's people.
ALLOWED_READS: dict[str, str] = {"account.users.list": "/{account}/users"}

# A field never read, in any type or expansion (searched in its lowercase name): who has access
# or made a change (actor, creator, updated_by: people), the business and its links to other
# accounts, billing (balance), tax and payment details, people's data (leads and their
# field_data), logins and shareable links, and who pays for or benefits from the ads (dsa_payor,
# dsa_beneficiary, end_advertiser_name, the verified payer identities: possibly a private person;
# every field with "dsa_" is left out). A creative's actor_id (its Page) is caught
# too: fail closed.
FIELD_NEVER = re.compile(
    r"user|permission|assigned|agenc|onbehalf|business|owner|partner|adaccount|shared|"
    r"subscribed|funding|billing|payment|invoice|credit|tax_|address|io_number|prepay|token|"
    r"credential|password|secret|salts|sessions|list_of_accounts|created_by|email|shareable|"
    r"leads|leadgen|field_data|actor|creator|updated_by|(^|_)balance|payor|payer|beneficiary|dsa_|"
    r"regional_regulation_identities|end_advertiser"
)


def denied_edge(name: str) -> str | None:
    """Why `<type>.<edge>` is never offered, or None."""
    for pattern, reason in DENY_EDGES:
        if re.search(pattern, name):
            return reason
    return None
