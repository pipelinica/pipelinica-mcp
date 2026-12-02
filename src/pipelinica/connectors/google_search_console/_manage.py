"""A site's Search Console data and settings for AI clients (docs/mcp.md, section 11): read with
Reporting (`webmasters.readonly`), changed with Editing (`webmasters`). Every change the API
offers (discovery revision 20261130): submit and delete a sitemap, add and delete a site
(owner, 2026-12-01; both deletes high risk).

The grant's account is the site (`site_url`), so a change reaches that site only; adding a site
needs a grant that reaches every site at Editing. The API has no validate-only call: a preview
reads the current state, and Google refuses a wrong request at the apply, saying why. Facts: a
site added through the API stays unverified (`siteUnverifiedUser`) until its owner verifies it
in Search Console, which the Site Verification API would need its own scope for; deleting a site
takes it from this Google account's Search Console only (other users keep it, its data stays
with Google); a sitemap submitted again asks Google to read it again."""

from collections.abc import Callable, Mapping
from typing import Any
from urllib.parse import quote

import google.auth.exceptions
import requests
from pydantic import Field, field_validator

from pipelinica.connectors._google import refresh_error
from pipelinica.connectors.base import ConnectorError, Ctx, ErrorKind
from pipelinica.connectors.google_search_console._errors import api_error, body_error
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
from pipelinica.connectors.kit.reads import Read

API_URL = "https://searchconsole.googleapis.com/webmasters/v3"
INSPECT_URL = "https://searchconsole.googleapis.com/v1/urlInspection/index:inspect"
UNVERIFIED = "siteUnverifiedUser"
_UNKNOWN = (
    "Search Console did not answer, so the change may or may not be made. Read the current "
    "state (run_read) before asking again."
)


def manage_error(response: requests.Response) -> ConnectorError:
    """A refused request: Google's own words where the AI client must correct it (a body or
    URL it refuses), else as any Search Console call's error."""
    error = body_error(response)
    message = str(error.get("message") or "")
    if response.status_code in (400, 409) or error.get("status") == "INVALID_ARGUMENT":
        return ConnectorError(
            ErrorKind.USER_ACTION,
            f"Search Console API {response.status_code}: {message}",
            user_message=f"Search Console refused it: {message}",
        )
    return api_error(response)


class Api:
    """The calls of one connection, with the source's login and waits."""

    def __init__(self, session: Callable[[Ctx], requests.Session], sleep: Callable[[float], None]):
        self._session = session
        self._sleep = sleep

    def call(
        self,
        ctx: Ctx,
        method: str,
        url: str,
        *,
        json: Any = None,
        once_only: bool = False,
        missing_ok: bool = False,
    ) -> Any:
        """One call, retried on a passing failure, except a change (`once_only`). With
        `missing_ok`, a 404 answers None (a sitemap or site not there)."""
        session = self._session(ctx)

        def once() -> Any:
            try:
                response = session.request(method, url, json=json, timeout=http.REQUEST_TIMEOUT)
            except google.auth.exceptions.RefreshError as exc:
                raise refresh_error(exc) from exc
            except requests.RequestException as exc:
                raise http.network_error("Search Console", exc) from exc
            if missing_ok and response.status_code == 404:
                return None
            if response.status_code >= 400:
                raise manage_error(response)
            return response.json() if response.content else {}

        return once() if once_only else http.retried(once, ctx, sleep=self._sleep)


def _site(settings: Mapping[str, str]) -> str:
    found = str(settings.get("site_url") or "").strip()
    if not found.startswith(("http://", "https://", "sc-domain:")) or not found.isascii():
        raise _refused("pass the site's `settings` from list_options for site_url")
    return found


def _site_url(settings: Mapping[str, str]) -> str:
    return f"{API_URL}/sites/{quote(_site(settings), safe='')}"


def _sitemap_url(settings: Mapping[str, str], feedpath: str) -> str:
    return f"{_site_url(settings)}/sitemaps/{quote(feedpath, safe='')}"


class SitemapParams(Params):
    feedpath: str = Field(
        min_length=8,
        max_length=2048,
        description="The sitemap's full URL, as Search Console lists it "
        "(https://example.com/sitemap.xml).",
    )

    @field_validator("feedpath")
    @classmethod
    def _url(cls, value: str) -> str:
        if not value.startswith(("http://", "https://")) or not value.isascii():
            raise ValueError("a sitemap is a full http(s) URL")
        return value


class ListSitemapsParams(Params):
    sitemap_index: str | None = Field(
        default=None,
        max_length=2048,
        description="A sitemap index's URL: list the sitemaps in it. None: every sitemap "
        "submitted for the site.",
    )


class InspectParams(Params):
    url: str = Field(
        min_length=8,
        max_length=2048,
        description="The page's full URL; it must belong to the site.",
    )
    language_code: str = Field(
        default="en-US", max_length=35, description="The language of the issue messages."
    )


class QueryParams(Params):
    body: dict[str, Any] = Field(
        description="The Search Console API's searchAnalytics.query body: startDate, endDate "
        "(YYYY-MM-DD, Pacific Time), dimensions (date, query, page, country, device, "
        "searchAppearance), type (WEB, IMAGE, VIDEO, NEWS, DISCOVER, GOOGLE_NEWS), "
        "dimensionFilterGroups (filters such as query contains a word, or a regex), "
        "aggregationType, dataState, rowLimit (at most 25000), startRow."
    )


class NoParams(Params):
    pass


class _Read[P: Params](Read[P]):
    def __init__(self, api: Api) -> None:
        self._api = api


class GetSite(_Read[NoParams]):
    """The site as Search Console lists it for the connected account: its URL and the
    account's permission level (owner, full, restricted or unverified)."""

    name = "get_site"
    title = "Get the site"
    params = NoParams

    def run(self, settings: Mapping[str, str], params: NoParams, ctx: Ctx) -> Any:
        return self._api.call(ctx, "GET", _site_url(settings))


class ListSitemaps(_Read[ListSitemapsParams]):
    """The site's submitted sitemaps (or those in one sitemap index): each one's URL, when it
    was submitted and last downloaded, whether Google is still processing it, its errors,
    warnings and URL counts by content type."""

    name = "list_sitemaps"
    title = "List sitemaps"
    params = ListSitemapsParams

    def run(self, settings: Mapping[str, str], params: ListSitemapsParams, ctx: Ctx) -> Any:
        url = f"{_site_url(settings)}/sitemaps"
        if params.sitemap_index:
            url += f"?sitemapIndex={quote(params.sitemap_index, safe='')}"
        return self._api.call(ctx, "GET", url)


class GetSitemap(_Read[SitemapParams]):
    """One submitted sitemap, whole."""

    name = "get_sitemap"
    title = "Get a sitemap"
    params = SitemapParams

    def run(self, settings: Mapping[str, str], params: SitemapParams, ctx: Ctx) -> Any:
        return self._api.call(ctx, "GET", _sitemap_url(settings, params.feedpath))


class InspectUrl(_Read[InspectParams]):
    """What Google's index knows about one page of the site (URL Inspection): whether it is
    indexed and why not, the canonical Google chose, the last crawl, mobile usability, AMP
    and rich results."""

    name = "inspect_url"
    title = "Inspect a URL"
    params = InspectParams

    def run(self, settings: Mapping[str, str], params: InspectParams, ctx: Ctx) -> Any:
        body = {
            "inspectionUrl": params.url,
            "siteUrl": _site(settings),
            "languageCode": params.language_code,
        }
        return self._api.call(ctx, "POST", INSPECT_URL, json=body)


class QuerySearchAnalytics(_Read[QueryParams]):
    """A Search Analytics query with every option the API takes, filters included (queries
    containing a word, pages matching a regex): the rows as Google gives them."""

    name = "query_search_analytics"
    title = "Query Search Analytics"
    params = QueryParams

    def run(self, settings: Mapping[str, str], params: QueryParams, ctx: Ctx) -> Any:
        url = f"{_site_url(settings)}/searchAnalytics/query"
        return self._api.call(ctx, "POST", url, json=params.body)


# Changes (Editing).


class _Action[P: Params](Action[P]):
    """Sends its planned call once. The API has no validate-only call: `check()` adds nothing
    to what `plan()` read, and Google refuses a wrong request at the apply, saying why."""

    def __init__(self, api: Api) -> None:
        self._api = api

    def check(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> None:
        return None

    def apply(self, settings: Mapping[str, str], planned: Planned, ctx: Ctx) -> Change:
        for request in planned.requests:
            try:
                self._api.call(ctx, request["method"], request["url"], once_only=True)
            except ConnectorError as exc:
                if exc.kind is ErrorKind.RETRYABLE:
                    raise OutcomeUnknown(str(exc), user_message=_UNKNOWN) from exc
                raise
        return planned.change


class SubmitSitemap(_Action[SitemapParams]):
    """Submits a sitemap of the site, or submits it again so Google reads it again."""

    name = "submit_sitemap"
    title = "Submit a sitemap"
    params = SitemapParams

    def plan(self, settings: Mapping[str, str], params: SitemapParams, ctx: Ctx) -> Planned:
        url = _sitemap_url(settings, params.feedpath)
        current = self._api.call(ctx, "GET", url, missing_ok=True)
        notes = []
        if current:
            when = str(current.get("lastSubmitted") or "")
            notes.append(
                f"Already submitted{' on ' + when if when else ''}: Google reads it again."
            )
        return Planned(
            change=Change(
                summary=f"Submit the sitemap {params.feedpath}",
                lines=[
                    Line(
                        what="sitemap",
                        before=params.feedpath if current else "",
                        after=params.feedpath,
                    )
                ],
                notes=notes,
            ),
            requests=[{"method": "PUT", "url": url}],
            state=_state(current),
        )


class DeleteSitemap(_Action[SitemapParams]):
    """Deletes a sitemap from the site's Search Console list. Google may keep crawling the
    URLs in it; the sitemap can be submitted again."""

    name = "delete_sitemap"
    title = "Delete a sitemap"
    params = SitemapParams

    def plan(self, settings: Mapping[str, str], params: SitemapParams, ctx: Ctx) -> Planned:
        url = _sitemap_url(settings, params.feedpath)
        current = self._api.call(ctx, "GET", url, missing_ok=True)
        if not current:
            raise _refused(f"the site has no sitemap {params.feedpath}")
        return risky(
            Planned(
                change=Change(
                    summary=f"Delete the sitemap {params.feedpath}",
                    lines=[Line(what="sitemap", before=params.feedpath, after="")],
                    notes=["Search Console stops reporting on it; it can be submitted again."],
                ),
                requests=[{"method": "DELETE", "url": url}],
                state=_state(current),
            ),
            "It removes the sitemap from Search Console.",
        )


class AddSite(_Action[NoParams]):
    """Adds the site (`site_url` in settings: a URL prefix or sc-domain:<domain>) to the
    connected account's Search Console. It stays unverified, with no data, until its owner
    verifies it in Search Console."""

    name = "add_site"
    title = "Add a site"
    params = NoParams

    def plan(self, settings: Mapping[str, str], params: NoParams, ctx: Ctx) -> Planned:
        site = _site(settings)
        current = self._api.call(ctx, "GET", _site_url(settings), missing_ok=True)
        if current and current.get("permissionLevel") != UNVERIFIED:
            raise _refused(f"{site} is already in this account's Search Console")
        return Planned(
            change=Change(
                summary=f"Add the site {site} to Search Console",
                lines=[Line(what="site", before="", after=site)],
                notes=[
                    "Search Console adds it unverified: its owner verifies it in Search Console "
                    "before any data shows."
                ],
            ),
            requests=[{"method": "PUT", "url": _site_url(settings)}],
            state=_state(current),
        )


class DeleteSite(_Action[NoParams]):
    """Removes the site from the connected account's Search Console. Other users of the site
    keep it; adding it back needs its ownership verified again."""

    name = "delete_site"
    title = "Delete a site"
    params = NoParams

    def plan(self, settings: Mapping[str, str], params: NoParams, ctx: Ctx) -> Planned:
        site = _site(settings)
        current = self._api.call(ctx, "GET", _site_url(settings), missing_ok=True)
        if not current:
            raise _refused(f"{site} is not in this account's Search Console")
        return risky(
            Planned(
                change=Change(
                    summary=f"Delete the site {site} from Search Console",
                    lines=[Line(what="site", before=site, after="")],
                    notes=[
                        "Other users of the site keep it. Pipelines reading it stop working "
                        "for this connection."
                    ],
                ),
                requests=[{"method": "DELETE", "url": _site_url(settings)}],
                state=_state(current),
            ),
            "Adding the site back needs its ownership verified again.",
        )


def _state(current: Any) -> str:
    """What the change depends on: whether the item was there, and a site's permission level
    (a sitemap's download times move on their own, so they are left out)."""
    if not current:
        return ""
    return (
        str(current.get("permissionLevel") or "listed") if isinstance(current, dict) else "listed"
    )


def _refused(why: str) -> ConnectorError:
    return ConnectorError(ErrorKind.USER_ACTION, why, user_message=why[:1].upper() + why[1:] + ".")


def build(
    session: Callable[[Ctx], requests.Session], sleep: Callable[[float], None]
) -> tuple[tuple[Read[Any], ...], tuple[Action[Any], ...]]:
    """The reads and actions over one source's login and waits."""
    api = Api(session, sleep)
    reads: tuple[Read[Any], ...] = (
        GetSite(api),
        ListSitemaps(api),
        GetSitemap(api),
        InspectUrl(api),
        QuerySearchAnalytics(api),
    )
    actions: tuple[Action[Any], ...] = (
        SubmitSitemap(api),
        DeleteSitemap(api),
        AddSite(api),
        DeleteSite(api),
    )
    return reads, actions
