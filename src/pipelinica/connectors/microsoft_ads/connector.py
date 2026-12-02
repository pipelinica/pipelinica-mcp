"""Microsoft Advertising source: daily rows of a report level (campaigns, ad groups, ads, keywords
or search terms; the pipeline's `level`, campaigns when it has none) from Microsoft Advertising's
Reporting API (v13, REST), read with the customer's own Microsoft connection. The wizard's
`check()` asks Microsoft for the run's own report of yesterday.

Facts from Microsoft's documentation and its REST SDK (msads 13.0.31), 2026-11-20; not yet seen
from the real API, so check them on the first staging runs:
- every call sends the developer token of Pipelinica's Microsoft Advertising account and an
  access token of the customer's Microsoft account, from the stored refresh token. Microsoft may
  answer a refresh with a new refresh token: it is stored, the old one stays valid.
- a report is submitted, polled until ready and downloaded as a ZIP holding one CSV (download
  links last 5 minutes). A report without data is ready with no link.
- the report's end day may not be after today in its time zone; London's never trails UTC, the
  engine's day. Rows only exist for days with activity.
- FormatVersion 2.0 drops the thousands commas; "--" is a score Microsoft did not compute.
- the attributes picked group the rows: the level's ids are always asked for, so a row is one day
  of one campaign, ad group, ad, keyword or search term, split by what else is picked.
"""

import csv
import datetime as dt
import io
import re
import tempfile
import time
import zipfile
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import IO, Any

import pyarrow as pa
import requests
from pydantic import BaseModel, ConfigDict, Field, field_validator

from pipelinica.connectors.base import (
    ConnectorConfig,
    ConnectorError,
    Ctx,
    ErrorKind,
    FieldKind,
    FieldsRefused,
    FieldType,
    Option,
    Period,
    SettingKind,
    Source,
    Window,
    check_window,
    setting,
)
from pipelinica.connectors.kit import http, signals
from pipelinica.connectors.kit.catalog import catalog_of
from pipelinica.connectors.kit.pagination import paginate
from pipelinica.connectors.kit.polling import poll_until
from pipelinica.connectors.kit.surface import ListOperations
from pipelinica.connectors.kit.windows import split_window
from pipelinica.connectors.microsoft_ads._actions import (
    AddNegativeKeywords,
    SetDailyBudget,
    SetStatus,
)
from pipelinica.connectors.microsoft_ads._errors import (
    NO_MEASURE,
    RECONNECT,
    ReportRefused,
    api_error,
    token_error,
)
from pipelinica.connectors.microsoft_ads._surface import SURFACE, ApiCall, ApiRead

TOKEN_URL = "https://login.microsoftonline.com/common/oauth2/v2.0/token"
SCOPE = "https://ads.microsoft.com/msads.manage offline_access"
CUSTOMER_URL = "https://clientcenter.api.bingads.microsoft.com/CustomerManagement/v13"
REPORTING_URL = "https://reporting.api.bingads.microsoft.com/Reporting/v13"
# Where `api_watch()` reads each level's columns: the enums of Microsoft's REST SDK.
WATCH_REPO = "BingAds/BingAds-Python-SDK"
WATCH_PATH = "openapi_client/models/reporting/{}_report_column.py"
CATALOG = catalog_of(__file__)
KNOWN = frozenset(f.name for f in CATALOG.fields)
DATE = "date"  # the catalog's row day (the report's TimePeriod)
LEVELS = tuple(level.id for level in CATALOG.levels)
# A level's own name for a column the catalog names otherwise: ad group reports call the ad
# group's status `Status`.
LEVEL_COLUMNS: Mapping[str, Mapping[str, str]] = {"ad_group": {"AdGroupStatus": "Status"}}
# 'Today' for the report's dates: London's date is never behind UTC's.
REPORT_TIME_ZONE = "GreenwichMeanTimeDublinEdinburghLisbonLondon"
# One report per quarter: a daily run's 90-day reload is one report, a 3-year first load 12.
# A window of longer periods splits between whole periods (Microsoft widens a range that cuts
# one), so a chunk is at least one period, however long.
CHUNK_DAYS = 92
# The report's Aggregation for each period.
AGGREGATION = {
    Period.DAY: "Daily",
    Period.WEEK: "WeeklyStartingMonday",
    Period.MONTH: "Monthly",
    Period.YEAR: "Yearly",
    # The whole range as one row per object: no time period column.
    Period.RANGE: "Summary",
}
ACCOUNTS_PAGE = 1000  # SearchAccounts' largest page
REPORT_TIMEOUT = 1800.0
# The wizard waits this long for its one-day report to say whether Microsoft can build it.
CHECK_SECONDS = 20.0
BATCH_ROWS = 10_000
SPOOL_BYTES = 16 * 1024 * 1024  # a downloaded report beyond this waits on disk
# Refresh the access token this long before Microsoft says it expires.
TOKEN_MARGIN = 300.0
NOT_COMPUTED = "--"
Session = Callable[[], requests.Session]


class SchemaFields(BaseModel):
    """The fields a preset (or the customer) picks, after the level's ids and `date`."""

    model_config = ConfigDict(extra="ignore", frozen=True)

    fields: list[str] = Field(min_length=1)

    @field_validator("fields")
    @classmethod
    def _known(cls, value: list[str]) -> list[str]:
        unknown = sorted(set(value) - KNOWN)
        if unknown:
            raise ValueError(f"unknown Microsoft Advertising fields: {unknown}")
        return value


class MicrosoftAdsSourceConfig(ConnectorConfig):
    """`pipelines/{id}.source.microsoft_ads`."""

    account_id: str = Field(
        json_schema_extra=setting("Account", SettingKind.CHOICE, label_key="account_name")
    )
    # The customer (manager) the account belongs to, stored with the account choice: every
    # report request names it (`CustomerId`).
    customer_id: str | None = None
    schema_fields: SchemaFields = Field(
        json_schema_extra=setting("Fields", SettingKind.FIELDS, label_key="schema_name")
    )
    # The report level (the catalog's), stored by the wizard when it is not `campaign`.
    level: str = LEVELS[0]

    @field_validator("level")
    @classmethod
    def _known_level(cls, value: str) -> str:
        if value not in LEVELS:
            raise ValueError(f"unknown level {value!r}")
        return value

    @field_validator("account_id", "customer_id", mode="before")
    @classmethod
    def _digits(cls, value: Any) -> Any:
        if value is None or value == "":
            return None
        text = str(value).strip()
        if not re.fullmatch(r"[1-9][0-9]{0,19}", text):  # ASCII digits, no leading zero
            raise ValueError("a Microsoft Advertising id has digits only, without a leading zero")
        return text


@dataclass(frozen=True)
class _Ready:
    """A report Microsoft finished: its download link, None when it has no data."""

    url: str | None


class _ReportFailed(ConnectorError):
    """Microsoft ended a report with `Error` instead of building it."""

    def __init__(self, status: object) -> None:
        super().__init__(ErrorKind.RETRYABLE, f"Microsoft Advertising report ended with {status!r}")


class _Api:
    """One run's calls: its session, the access token (refreshed before it expires), the
    deadline and the waits. Made per run: the source object is shared and keeps no state."""

    def __init__(
        self,
        ctx: Ctx,
        session: requests.Session,
        sleep: Callable[[float], None],
        clock: Callable[[], float],
    ) -> None:
        self.ctx, self.session, self.sleep, self.clock = ctx, session, sleep, clock
        self._token = ""
        self._renew_at = 0.0

    def headers(self, customer_id: str | None, account_id: str | None) -> dict[str, str]:
        if not self._token or self.clock() >= self._renew_at:
            self._token, lifetime = refresh(self.ctx, self.session, self.sleep)
            self._renew_at = self.clock() + max(lifetime - TOKEN_MARGIN, 0.0)
        found = {
            "Authorization": f"Bearer {self._token}",
            "DeveloperToken": str(self.ctx.app_config["developer_token"]),
        }
        if customer_id:
            found["CustomerId"] = customer_id
        if account_id:
            found["CustomerAccountId"] = account_id
        return found

    def post(
        self,
        url: str,
        body: Mapping[str, Any],
        *,
        customer_id: str | None = None,
        account_id: str | None = None,
        method: str = "POST",
        once_only: bool = False,
        refusal: Callable[[requests.Response], ConnectorError] = api_error,
    ) -> dict[str, Any]:
        """One call (`method` is PUT for an update). `once_only`: a change, sent once and never
        retried: a lost answer may hide a change made. `refusal` words an error answer."""

        def once() -> dict[str, Any]:
            headers = self.headers(customer_id, account_id)
            try:
                response = self.session.request(
                    method, url, json=body, headers=headers, timeout=http.REQUEST_TIMEOUT
                )
            except requests.RequestException as exc:
                raise http.network_error("Microsoft Advertising", exc) from exc
            if response.status_code >= 400:
                raise refusal(response)
            try:
                answer = response.json()
            except ValueError as exc:
                raise ConnectorError(
                    ErrorKind.RETRYABLE,
                    f"Microsoft Advertising answered HTTP {response.status_code} without JSON",
                ) from exc
            return answer if isinstance(answer, dict) else {}

        if once_only:
            return once()
        return http.retried(once, self.ctx, sleep=self.sleep)

    def download(self, url: str) -> IO[bytes]:
        """The report file, spooled: in memory while small, on disk beyond that. The link
        signs the request itself, and is never put in an error (it holds that signature)."""
        spool = tempfile.SpooledTemporaryFile(max_size=SPOOL_BYTES)  # noqa: SIM115

        def once() -> None:
            spool.seek(0)
            spool.truncate()
            try:
                with self.session.get(url, stream=True, timeout=http.REQUEST_TIMEOUT) as response:
                    if response.status_code >= 400:
                        detail = (
                            f"Microsoft Advertising report download: HTTP {response.status_code}"
                        )
                        raise http.transient_error(
                            response.status_code, detail, response.headers
                        ) or ConnectorError(ErrorKind.BUG, detail)
                    for block in response.iter_content(1 << 20):
                        spool.write(block)
            except requests.RequestException as exc:
                raise http.network_error("Microsoft Advertising report download", exc) from exc

        try:
            http.retried(once, self.ctx, sleep=self.sleep)
        except BaseException:
            spool.close()
            raise
        spool.seek(0)
        return spool


def refresh(
    ctx: Ctx, session: requests.Session, sleep: Callable[[float], None]
) -> tuple[str, float]:
    """A new access token and its lifetime in seconds, from the stored refresh token. A new
    refresh token in the answer is stored in place of the old one."""
    stored = str(ctx.credentials.get("refresh_token") or "")
    if not stored:
        raise ConnectorError(
            ErrorKind.USER_ACTION, "no Microsoft refresh token stored", user_message=RECONNECT
        )
    app = ctx.app_config
    form = {
        "client_id": str(app["client_id"]),
        "client_secret": str(app["client_secret"]),
        "grant_type": "refresh_token",
        "refresh_token": stored,
        "scope": SCOPE,
    }

    def once() -> dict[str, Any]:
        try:
            response = session.post(TOKEN_URL, data=form, timeout=http.REQUEST_TIMEOUT)
        except requests.RequestException as exc:
            raise http.network_error("Microsoft sign-in", exc) from exc
        if response.status_code >= 400:
            raise token_error(response)
        try:
            answer = response.json()
        except ValueError as exc:
            raise ConnectorError(
                ErrorKind.RETRYABLE, "Microsoft sign-in answered without JSON"
            ) from exc
        if not isinstance(answer, dict) or not answer.get("access_token"):
            raise ConnectorError(ErrorKind.RETRYABLE, "Microsoft sign-in gave no access token")
        return answer

    answer = http.retried(once, ctx, sleep=sleep)
    fresh = str(answer.get("refresh_token") or "")
    if fresh and fresh != stored:
        ctx.save_credentials({**ctx.credentials, "refresh_token": fresh})
    return str(answer["access_token"]), float(answer.get("expires_in") or 3600)


class MicrosoftAdsSource(Source[MicrosoftAdsSourceConfig]):
    config_model = MicrosoftAdsSourceConfig

    def __init__(
        self,
        session: Session = requests.Session,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._session = session
        self._sleep = sleep
        self._clock = clock

    def _api(self, ctx: Ctx) -> _Api:
        return _Api(ctx, self._session(), self._sleep, self._clock)

    def options(self, key: str, chosen: Mapping[str, Any], ctx: Ctx) -> list[Option]:
        """Every account the connected user can reach (its own customers', and those linked
        to it as an agency), each with the customer it belongs to. Draft accounts have no data
        and are left out."""
        if key != "account_id":
            return super().options(key, chosen, ctx)
        api = self._api(ctx)
        user = api.post(f"{CUSTOMER_URL}/User/Query", {"UserId": None}).get("User") or {}
        user_id = str(user.get("Id") or "") if isinstance(user, dict) else ""
        if not user_id:
            raise ConnectorError(
                ErrorKind.USER_ACTION,
                "GetUser named no Microsoft Advertising user",
                user_message="The connected Microsoft account has no Microsoft Advertising access",
            )

        def page(index: int | None) -> tuple[list[Any], int | None]:
            at = index or 0
            body = {
                "Predicates": [{"Field": "UserId", "Operator": "Equals", "Value": user_id}],
                "Ordering": None,
                "PageInfo": {"Index": at, "Size": ACCOUNTS_PAGE},
            }
            found = api.post(f"{CUSTOMER_URL}/Accounts/Search", body).get("Accounts") or []
            return list(found), at + 1 if len(found) == ACCOUNTS_PAGE else None

        options = {
            str(account["Id"]): _option(account)
            for account in paginate(page)
            if isinstance(account, dict)
            and account.get("Id")
            and account.get("AccountLifeCycleStatus") != "Draft"
        }
        return sorted(options.values(), key=lambda o: (o.label.casefold(), o.id))

    def check(self, key: str, chosen: Mapping[str, Any], ctx: Ctx) -> Mapping[str, Any]:
        """Asks Microsoft for the run's own report of yesterday: it refuses columns it doesn't
        offer at the level or won't combine, when the report is submitted or while it is built.
        A report still in the making after a few seconds counts as taken."""
        if key != "schema_fields":
            return super().check(key, chosen, ctx)
        config = self.parse_config(chosen)
        day = dt.datetime.now(dt.UTC).date() - dt.timedelta(days=1)
        api = self._api(ctx)
        try:
            window = check_window(chosen, day)  # the report of the row's period, as a run asks it
            report_id = self._submit(api, config, _level_request(config, window))
        except ReportRefused as exc:
            said = " ".join(_labelled(m, config.level) for m in exc.messages if m)
            # Without Microsoft's reason, no guess at one ("not together" may be untrue).
            refused = (
                _NO_MEASURE_SAID
                if NO_MEASURE in exc.codes
                else f"Microsoft Advertising refused these fields: {said}"
                if said
                else "Microsoft Advertising refused this choice of fields. "
                "Remove some fields and try again."
            )
            raise FieldsRefused(str(exc), user_message=refused) from exc
        try:
            self._wait(api, config, report_id, min(CHECK_SECONDS, ctx.remaining_seconds()))
        except _ReportFailed as exc:
            raise FieldsRefused(
                str(exc),
                user_message="Microsoft Advertising could not build a report of these fields.",
            ) from exc
        except ConnectorError as exc:
            if exc.kind is not ErrorKind.RETRYABLE:
                raise
            ctx.logger.info(
                "Microsoft Advertising took the fields; its report is not ready: %s", exc
            )
        return {}

    def fetch(
        self, config: MicrosoftAdsSourceConfig, window: Window | None, ctx: Ctx
    ) -> Iterator[pa.RecordBatch]:
        if window is None:
            raise ConnectorError(
                ErrorKind.BUG, "the Microsoft Advertising source is incremental: no window"
            )
        names = _names(config)
        api = self._api(ctx)
        for chunk in split_window(window, CHUNK_DAYS):
            report_id = self._submit(api, config, _level_request(config, chunk))
            url = self._wait(api, config, report_id, min(REPORT_TIMEOUT, ctx.remaining_seconds()))
            if url is None:
                continue
            with api.download(url) as file:
                yield from _batches(_csv(file), config.level, names, chunk)

    def totals(
        self,
        config: MicrosoftAdsSourceConfig,
        names: Sequence[str],
        window: Window,
        ctx: Ctx,
        *,
        daily: bool,
    ) -> list[dict[str, str | float | None]]:
        """The account's totals (its account performance report): catalog metrics, and any
        other name as a report column (`Ctr`), as Microsoft gives them (text)."""
        columns = {name: CATALOG.api_name_of(name) if name in KNOWN else name for name in names}
        asked = list(dict.fromkeys(["AccountId", *columns.values()]))
        if daily:
            asked.insert(1, "TimePeriod")
        request = _request(
            "AccountPerformanceReportRequest",
            str(config.account_id),
            asked,
            window,
            "Daily" if daily else "Summary",
        )
        api = self._api(ctx)
        report_id = self._submit(api, config, request)
        url = self._wait(api, config, report_id, min(REPORT_TIMEOUT, ctx.remaining_seconds()))
        if url is None:
            return []
        with api.download(url) as file:
            rows = _csv(file)
            header = next(rows, None) or []
            found = [dict(zip(header, row, strict=False)) for row in rows if any(row)]
        return [
            {name: _total(row.get(column)) for name, column in columns.items()} for row in found
        ]

    def api_watch(self, ctx: signals.WatchCtx) -> signals.ApiWatch:
        """Each level's columns, as the enums of Microsoft's REST SDK list them (in the
        catalog's notation: an ad group report's `Status` is `AdGroupStatus`)."""
        names: list[signals.ApiName] = []
        read: list[str] = []
        for level in CATALOG.levels:
            path = WATCH_PATH.format(_snake(CATALOG.level_api_name(level.id)))
            text = signals.github_raw(ctx.http, WATCH_REPO, path)
            found: list[str] = re.findall(
                r"^    [A-Z0-9_]+ = '([A-Za-z0-9]+)'$", text, re.MULTILINE
            )
            if not found:
                raise ValueError(f"no columns in {path}: has its layout changed?")
            ours = {theirs: name for name, theirs in LEVEL_COLUMNS.get(level.id, {}).items()}
            names += [signals.ApiName(ours.get(n) or n, level=level.id) for n in found]
            read.append(f"{signals.GITHUB_RAW}/{WATCH_REPO}/main/{path}")
        return signals.ApiWatch(source=", ".join(read), names=tuple(names))

    def _submit(
        self, api: _Api, config: MicrosoftAdsSourceConfig, request: Mapping[str, Any]
    ) -> str:
        answer = api.post(
            f"{REPORTING_URL}/GenerateReport/Submit",
            {"ReportRequest": request},
            customer_id=config.customer_id,
            account_id=config.account_id,
        )
        report_id = str(answer.get("ReportRequestId") or "")
        if not report_id:
            raise ConnectorError(ErrorKind.RETRYABLE, "Microsoft Advertising gave the report no id")
        return report_id

    def _wait(
        self, api: _Api, config: MicrosoftAdsSourceConfig, report_id: str, timeout: float
    ) -> str | None:
        """The report's download link once Microsoft built it; None when it has no data."""

        def status() -> _Ready | None:
            answer = api.post(
                f"{REPORTING_URL}/GenerateReport/Poll",
                {"ReportRequestId": report_id},
                customer_id=config.customer_id,
                account_id=config.account_id,
            )
            state = answer.get("ReportRequestStatus") or {}
            state = state if isinstance(state, dict) else {}
            if state.get("Status") == "Pending":
                return None
            if state.get("Status") != "Success":
                raise _ReportFailed(state.get("Status"))
            return _Ready(str(state.get("ReportDownloadUrl") or "") or None)

        ready = poll_until(
            status,
            interval=2.0,
            timeout=timeout,
            max_interval=30.0,
            sleep=self._sleep,
            clock=self._clock,
        )
        return ready.url


def _option(account: Mapping[str, Any]) -> Option:
    account_id = str(account["Id"])
    name = str(account.get("Name") or "").strip()
    shown = str(account.get("Number") or account_id)
    customer = str(account.get("ParentCustomerId") or "")
    return Option(
        id=account_id,
        label=f"{name} ({shown})" if name else shown,
        stored={"customer_id": customer} if customer else {},
    )


def _names(config: MicrosoftAdsSourceConfig) -> list[str]:
    """The level's ids (and `date`), then the picked fields."""
    ids = [
        f.name for f in CATALOG.fields if f.always and (not f.levels or config.level in f.levels)
    ]
    return list(dict.fromkeys([*ids, *config.schema_fields.fields]))


def _column(level: str, name: str) -> str:
    """The report column of a catalog field at a level."""
    api = CATALOG.api_name_of(name)
    return LEVEL_COLUMNS.get(level, {}).get(api, api)


def _level_request(config: MicrosoftAdsSourceConfig, window: Window) -> dict[str, Any]:
    # A Summary report has no TimePeriod column: the rows' date is the range's first day.
    columns = [
        _column(config.level, name)
        for name in _names(config)
        if not (window.period is Period.RANGE and name == DATE)
    ]
    report_type = CATALOG.level_api_name(config.level)
    return _request(report_type, config.account_id, columns, window, AGGREGATION[window.period])


def _request(
    report_type: str, account_id: str, columns: list[str], window: Window, aggregation: str
) -> dict[str, Any]:
    """A report request of one account (REST: the type named in `Type`)."""
    return {
        "Type": report_type,
        "ReportName": "Pipelinica",
        "Format": "Csv",
        "FormatVersion": "2.0",
        "ReturnOnlyCompleteData": False,
        "ExcludeReportHeader": True,
        "ExcludeReportFooter": True,
        "ExcludeColumnHeaders": False,
        "Aggregation": aggregation,
        "Columns": columns,
        "Scope": {"AccountIds": [account_id]},
        "Time": {
            "CustomDateRangeStart": _date(window.start),
            "CustomDateRangeEnd": _date(window.end),
            "ReportTimeZone": REPORT_TIME_ZONE,
        },
    }


def _date(day: dt.date) -> dict[str, int]:
    return {"Day": day.day, "Month": day.month, "Year": day.year}


def _csv(file: IO[bytes]) -> Iterator[list[str]]:
    """The rows of the report's CSV, its header first."""
    try:
        with zipfile.ZipFile(file) as archive:
            members = [m for m in archive.infolist() if not m.is_dir()]
            if len(members) != 1:
                raise ConnectorError(
                    ErrorKind.BUG, f"the Microsoft Advertising report holds {len(members)} files"
                )
            with archive.open(members[0]) as raw:
                yield from csv.reader(io.TextIOWrapper(raw, encoding="utf-8-sig", newline=""))
    except zipfile.BadZipFile as exc:
        raise ConnectorError(
            ErrorKind.RETRYABLE, "the Microsoft Advertising report is no ZIP"
        ) from exc


def _batches(
    rows: Iterator[list[str]], level: str, names: list[str], window: Window | None = None
) -> Iterator[pa.RecordBatch]:
    """The report's rows as batches of the catalog fields `names`. A range's report has no date
    column: its rows are dated by the range's first day."""
    ranged = window is not None and window.period is Period.RANGE
    header = next(rows, None)
    if header is None:
        return
    at = {column: index for index, column in enumerate(header)}
    read = [name for name in names if not (ranged and name == DATE)]
    missing = [name for name in read if _column(level, name) not in at]
    if missing:
        raise ConnectorError(ErrorKind.BUG, f"the Microsoft Advertising report lacks {missing}")
    positions = {name: at[_column(level, name)] for name in read}
    first_day = window.start.isoformat() if ranged and window is not None else ""
    pending: list[list[str]] = []
    for row in rows:
        if not any(cell.strip() for cell in row):
            continue
        if len(row) != len(header):
            raise ConnectorError(
                ErrorKind.BUG,
                f"a Microsoft Advertising report row has {len(row)} cells"
                f" under {len(header)} columns",
            )
        pending.append([row[positions[name]] if name in positions else first_day for name in names])
        if len(pending) >= BATCH_ROWS:
            yield to_batch(pending, names)
            pending = []
    if pending:
        yield to_batch(pending, names)


def to_batch(rows: Iterable[Sequence[str]], names: list[str]) -> pa.RecordBatch:
    """Report cells (one list per row, in the order of `names`) as a batch of those fields."""
    columns: dict[str, list[Any]] = {name: [] for name in names}
    for row in rows:
        for name, raw in zip(names, row, strict=True):
            columns[name].append(_value(raw, name))
    return pa.RecordBatch.from_pydict(columns, schema=CATALOG.arrow_schema(names))


def _value(raw: str, name: str) -> Any:
    """A report cell as the catalog field's type. An empty cell (or a score not computed) of an
    additive metric is 0; of anything else, empty: 0 would be false."""
    field = CATALOG.get(name)
    if field is None:
        raise ConnectorError(ErrorKind.BUG, f"{name!r} is not in the catalog")
    text = raw.strip()
    numeric = field.type in (FieldType.INTEGER, FieldType.NUMBER)
    if text in ("", NOT_COMPUTED):
        if field.type is FieldType.DATE:
            raise ConnectorError(ErrorKind.BUG, f"a Microsoft Advertising report row has no {name}")
        metric = (field.kind or FieldKind.METRIC) is FieldKind.METRIC
        if not (numeric and metric and field.additive):
            return None
        return 0 if field.type is FieldType.INTEGER else 0.0
    if field.type is FieldType.DATE:
        return _day(text, name)
    if numeric:
        number = _decimal(text, name)
        if field.type is FieldType.NUMBER:
            return float(number)
        if number != number.to_integral_value():
            raise ConnectorError(ErrorKind.BUG, f"Microsoft Advertising gave {name} a fraction")
        return int(number)
    return text


def _decimal(text: str, name: str) -> Decimal:
    """A number as the report writes it: a percentage with or without its sign, and no
    thousands commas (FormatVersion 2.0; dropped here too, should one come)."""
    try:
        return Decimal(text.replace(",", "").removesuffix("%"))
    except InvalidOperation:
        raise ConnectorError(
            ErrorKind.BUG, f"Microsoft Advertising gave {name} a non-number"
        ) from None


def _day(text: str, name: str) -> dt.date:
    """The report day: yyyy-mm-dd (FormatVersion 2.0), or m/d/yyyy; a yearly report's period is
    a bare yyyy, its first day."""
    try:
        if len(text) == 4:
            return dt.date(int(text), 1, 1)
        if "/" in text:
            return dt.datetime.strptime(text, "%m/%d/%Y").date()
        return dt.date.fromisoformat(text)
    except ValueError:
        raise ConnectorError(
            ErrorKind.BUG, f"Microsoft Advertising gave {name} a non-date"
        ) from None


def _total(raw: str | None) -> str | None:
    """A totals cell as text the probe reads as a number."""
    text = (raw or "").strip()
    if text in ("", NOT_COMPUTED):
        return None
    return text.replace(",", "").removesuffix("%")


_NO_MEASURE_SAID = (
    f"Pick at least one metric such as {CATALOG.label_of('impressions')}, "
    f"{CATALOG.label_of('clicks')} or {CATALOG.label_of('spend')}: "
    "names alone make no report."
)


def _labelled(message: str, level: str) -> str:
    """Microsoft's message with each report column it names in our label."""
    labels = {
        _column(level, f.name): CATALOG.label_of(f.name)
        for f in CATALOG.fields
        if not f.levels or level in f.levels
    }
    return re.sub(
        r"\b[A-Z][A-Za-z0-9]+\b",
        lambda word: f'"{labels[word[0]]}"' if word[0] in labels else word[0],
        message,
    )


def _snake(report_type: str) -> str:
    """`CampaignPerformanceReportRequest` -> `campaign_performance`: the SDK's file name."""
    stem = report_type.removesuffix("ReportRequest")
    return re.sub(r"(?<!^)(?=[A-Z])", "_", stem).lower()


source = MicrosoftAdsSource()
# The whole API for AI clients (docs/mcp.md section 11): the registry's reads, and its changes
# beside the typed ones.
reads = (ListOperations(SURFACE), ApiRead(source))
actions = (
    SetStatus(source),
    SetDailyBudget(source),
    AddNegativeKeywords(source),
    ApiCall(source),
)
