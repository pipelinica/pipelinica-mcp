"""Recorded API responses ("cassettes") for connector tests: record a real run, scrub it, replay
it. Test tooling: never used at run time.

Record with internal accounts or, with the owner's consent (docs/decision.md, "Tests on customer
data"), a customer's stored connection, read-only:

    with recording(Path(".../tests/cassettes/report.yaml"), replace={"act_123": "act_1"}):
        list(source.fetch(config, window, ctx))
"""

import contextlib
import datetime as dt
import json
import urllib.parse
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

import responses
import yaml
from responses import _recorder

# Query parameters and JSON keys whose values are credentials. Not `appsecret_proof`: a one-way
# HMAC of the token, which replay needs to match the fixture token, so Meta recordings recompute
# it from the fixtures instead (see facebook_ads' cassette).
CREDENTIAL_NAMES = frozenset(
    {
        "access_token",
        "refresh_token",
        "id_token",
        "client_secret",
        "secret",
        "fb_exchange_token",
        "auth_code",
        "password",
        "api_key",
        "key",
        "token",
    }
)
FAKE_MARKERS = ("fixture", "fake", "example")


@contextlib.contextmanager
def recording(path: Path, *, replace: Mapping[str, str] | None = None) -> Iterator[None]:
    """Records every `requests` call made in the block, then writes it scrubbed to `path`:
    credentials become `fixture-<name>`, each `replace` key (ids, names, e-mails, figures)
    becomes its value, and response headers are dropped."""
    recorder = _recorder.Recorder()
    with recorder:
        yield
        registered = recorder.get_registry().registered
    entries = [
        {
            "response": {
                "method": response.method,
                "url": response.url,
                "body": response.body,
                "status": response.status,
                "content_type": response.content_type,
                "auto_calculate_content_length": False,
            }
        }
        for response in registered
    ]
    data = scrub({"responses": entries}, replace or {})
    header = (
        f"# Recorded from the real API on {dt.date.today()} and scrubbed by "
        "pipelinica.connectors.cassettes\n# (credentials, the listed ids and names, response "
        "headers). Regenerate only with the owner's approval.\n"
    )
    path.write_text(header + yaml.safe_dump(data, sort_keys=False, allow_unicode=True))


def scrub(data: Mapping[str, Any], replace: Mapping[str, str]) -> dict[str, Any]:
    """A cassette with credentials and the `replace` texts replaced and response headers
    dropped. The same recording always scrubs to the same file."""
    entries = []
    for entry in data["responses"]:
        response = {k: v for k, v in entry["response"].items() if k != "headers"}
        response["url"] = _replace(_scrub_url(str(response["url"])), replace)
        if isinstance(response.get("body"), str):
            response["body"] = _replace(_scrub_body(response["body"]), replace)
        entries.append({"response": response})
    return {"responses": entries}


@contextlib.contextmanager
def replay(path: Path) -> Iterator[responses.RequestsMock]:
    """Serves the cassette's responses in order; every one of them must be requested."""
    with responses.RequestsMock(assert_all_requests_are_fired=True) as mock:
        mock._add_from_file(path)
        yield mock


def leaks(path: Path) -> list[str]:
    """Credential values in a cassette that carry no fake marker. Empty for a clean cassette."""
    found = []
    for entry in yaml.safe_load(path.read_text())["responses"]:
        response = entry["response"]
        query = urllib.parse.urlsplit(str(response["url"])).query
        values = [(name, value) for name, value in urllib.parse.parse_qsl(query)]
        values += _credentials(_json(response.get("body")))
        if "headers" in response:
            found.append(f"{response['url']}: response headers were kept")
        found += [
            f"{response['url']}: {name} is not a fake value"
            for name, value in values
            if name in CREDENTIAL_NAMES and not any(m in value.lower() for m in FAKE_MARKERS)
        ]
    return found


def _scrub_url(url: str) -> str:
    parts = urllib.parse.urlsplit(url)
    query = [
        (name, f"fixture-{name}" if name in CREDENTIAL_NAMES else value)
        for name, value in urllib.parse.parse_qsl(parts.query, keep_blank_values=True)
    ]
    return urllib.parse.urlunsplit(parts._replace(query=urllib.parse.urlencode(query)))


def _scrub_body(body: str) -> str:
    parsed = _json(body)
    if parsed is None:
        return body

    def walk(value: Any) -> Any:
        if isinstance(value, dict):
            return {
                k: f"fixture-{k}" if k in CREDENTIAL_NAMES and isinstance(v, str) else walk(v)
                for k, v in value.items()
            }
        if isinstance(value, list):
            return [walk(item) for item in value]
        return value

    return json.dumps(walk(parsed), separators=(",", ":"), ensure_ascii=False)


def _replace(text: str, replace: Mapping[str, str]) -> str:
    # Longest first, so a text that contains another is replaced whole.
    for old in sorted(replace, key=len, reverse=True):
        text = text.replace(old, replace[old])
    return text


def _json(body: Any) -> Any:
    if not isinstance(body, str):
        return None
    try:
        return json.loads(body)
    except ValueError:
        return None


def _credentials(value: Any) -> list[tuple[str, str]]:
    if isinstance(value, dict):
        own = [(k, v) for k, v in value.items() if isinstance(v, str)]
        return own + [pair for v in value.values() for pair in _credentials(v)]
    if isinstance(value, list):
        return [pair for item in value for pair in _credentials(item)]
    return []
