"""What one AI client may do (docs/mcp.md, sections 1 and 5): per platform, a level for all its
accounts, new ones included, and the accounts with a level of their own (owner, 2026-11-26).

A level is Off, Reporting (`read`) or Editing (`write`). An account's own level wins over the
platform's; an account without one, as a new account, takes the platform's. A platform the grant
doesn't name, as one connected after it, is read on all its accounts (`LATER`; owner,
2026-11-26), so the grant names every platform it was given, Off ones too. An account is the
value of the source's account setting (`account_setting`): its first choice, which depends on
no other (Facebook's ad account, Google Analytics' property, RTB House's advertiser)."""

import re
import urllib.parse
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

from pipelinica.connectors.base import SettingKind, Source, Tools

OFF = "off"
READ = "read"
WRITE = "write"
LEVELS = (OFF, READ, WRITE)
# The order of the levels, to compare them.
_RANK = {OFF: 0, READ: 1, WRITE: 2}


@dataclass(frozen=True)
class PlatformAccess:
    """One platform's access: `every` for all accounts (new ones included), `accounts` for the
    accounts with a level of their own."""

    every: str = READ
    accounts: Mapping[str, str] = field(default_factory=dict)

    def level(self, account: str) -> str:
        """The level on `account`. An id written another way (a leading zero, dashes, other
        letter case) is the same account to the platform, so it gets the account's own level, not
        `every`; a character outside ASCII is no account of any platform: Off."""
        if not account.isascii():
            return OFF
        if account in self.accounts:
            return self.accounts[account]
        wanted = _same(account)
        own = [level for key, level in self.accounts.items() if _same(key) == wanted]
        return min(own, key=_RANK.__getitem__) if own else self.every

    def reaches(self) -> bool:
        """True when it reaches at least one account."""
        return self.every != OFF or any(level != OFF for level in self.accounts.values())

    def stored(self) -> dict[str, Any]:
        return {"all": self.every, "accounts": dict(self.accounts)}


def _same(account: str) -> str:
    """The account as every way of writing it shares: no dashes, spaces, underscores or case, no
    zeros after a letter prefix or at the start ('act_0123', '0123' and '123' alike). A site
    (Search Console's `https://my-shop.com/`, `sc-domain:my-shop.com`) as Google reads it: the
    scheme and host in any case, the bare host with or without its slash (both seen answered as
    one site, 2026-12-01); a dash, or a path's case, names another site."""
    site = _site(account)
    if site is not None:
        return site
    plain = re.sub(r"[\s_-]", "", account.casefold())
    return re.sub(r"^([a-z]*)0+(?=[0-9])", r"\1", plain)


def _site(account: str) -> str | None:
    """A Search Console site's one spelling, or None for any other account."""
    lowered = account.casefold()
    if lowered.startswith("sc-domain:"):
        return "sc-domain:" + lowered.removeprefix("sc-domain:").strip().rstrip(".")
    if not lowered.startswith(("http://", "https://")):
        return None
    parts = urllib.parse.urlsplit(account.strip())
    path = parts.path or "/"
    return urllib.parse.urlunsplit(
        (parts.scheme.lower(), parts.netloc.lower(), path, parts.query, "")
    )


type Access = Mapping[str, PlatformAccess]

# A platform the grant doesn't name, as one connected after it: Reporting on all its accounts
# (owner, 2026-11-26).
LATER = PlatformAccess(READ)


def parse(raw: Any) -> dict[str, PlatformAccess]:
    """A grant's `platforms`: a map of platform to {all, accounts}, or, from a grant made before
    2026-11-26, a list of platforms, each read on every account. Anything unknown is left out."""
    if isinstance(raw, list | tuple):
        return {str(p): PlatformAccess(READ) for p in raw if isinstance(p, str)}
    if not isinstance(raw, Mapping):
        return {}
    found = {}
    for platform, value in raw.items():
        if not isinstance(value, Mapping):
            continue
        every = value.get("all")
        accounts = value.get("accounts")
        own = accounts if isinstance(accounts, Mapping) else {}
        found[str(platform)] = PlatformAccess(
            every if every in LEVELS else OFF,
            {str(a): level for a, level in own.items() if level in LEVELS},
        )
    return found


def stored(access: Access) -> dict[str, dict[str, Any]]:
    """The grant's `platforms` field: every platform, Off ones too (one left out gets `LATER`)."""
    return {platform: each.stored() for platform, each in access.items()}


def higher(level: str, than: str) -> bool:
    return _RANK[level] > _RANK[than]


def account_setting(source: Source[Any] | Tools[Any]) -> str | None:
    """The key of the source's (or tools part's) account setting: its first choice that depends
    on no other."""
    for each in source.config_model.settings():
        if each.kind is SettingKind.CHOICE and not each.depends_on:
            return str(each.key)
    return None


def pipelines_level(raw: Any) -> str:
    """A grant's `pipelines` row (docs/mcp.md, decision 14): Off, View (`read`) or Manage
    (`write`). A grant made before the row existed views them (View is the default)."""
    if raw is None:
        return READ
    return raw if raw in LEVELS else OFF
