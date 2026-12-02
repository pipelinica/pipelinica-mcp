"""The MCP server on your own computer: your platform apps and logins in one local YAML file,
served over stdio or HTTP. The hosted Pipelinica keeps them in its
database instead; the tools are the same.

The file (`pipelinica-mcp.yaml`):

    # HTTP only: the bearer token clients send. Stdio needs none.
    token: a-long-random-value
    # true: AI clients may make changes (each one previewed first). Default false: reports only.
    editing: false
    # Each platform app's settings, under the name its manifest's `app_config_secret` gives.
    apps:
      google-oauth-client: {client_id: ..., client_secret: ...}
    # Your logins, per platform and connection id: the label shown to the AI client and what
    # the platform's login gave (a Google refresh token, a Meta access token, an API key).
    connections:
      google_ads:
        main:
          label: My Google Ads
          credentials: {refresh_token: ...}

A refreshed login is written back to the file, since some platforms (Microsoft, LinkedIn,
TikTok) replace the refresh token when they refresh it."""

import argparse
import datetime as dt
import hmac
import logging
import os
import tempfile
import threading
import time
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import yaml
from mcp.server.auth.middleware.auth_context import auth_context_var
from mcp.server.auth.middleware.bearer_auth import AuthenticatedUser
from mcp.server.auth.provider import AccessToken
from mcp.server.mcpserver import MCPServer
from starlette.applications import Starlette

from pipelinica.connectors.base import Ctx
from pipelinica.connectors.kit.actions import Change
from pipelinica.connectors.registry import ConnectorSpec, connectors
from pipelinica.mcp import server, tools
from pipelinica.mcp.access import READ, WRITE, PlatformAccess
from pipelinica.mcp.tools import Connection, Report

CLIENT = "local"
# The HTTP bearer token: anyone who has it reads the file's platforms.
MIN_TOKEN = 32
logger = logging.getLogger("pipelinica.mcp.selfhost")


class ConfigFile:
    """The YAML file: read once, written back whole when a login is refreshed."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._lock = threading.Lock()
        # No file yet: no platforms, but the server starts and lists its tools.
        text = path.read_text(encoding="utf-8") if path.exists() else ""
        raw = yaml.safe_load(text) or {}
        if not isinstance(raw, dict):
            raise ValueError(f"{path}: expected a mapping at the top")
        self.data: dict[str, Any] = raw

    def section(self, name: str) -> dict[str, Any]:
        found = self.data.get(name)
        return found if isinstance(found, dict) else {}

    def save_credentials(
        self, platform: str, connection: str, credentials: Mapping[str, Any]
    ) -> None:
        with self._lock:
            self.section("connections")[platform][connection]["credentials"] = dict(credentials)
            # A new file beside the old one, then a rename: a crash never leaves half a file.
            handle, name = tempfile.mkstemp(dir=self.path.parent, prefix=".pipelinica-mcp-")
            with os.fdopen(handle, "w", encoding="utf-8") as out:
                yaml.safe_dump(self.data, out, sort_keys=False, allow_unicode=True)
            os.chmod(name, 0o600)
            os.replace(name, self.path)


class LocalCtx:
    """A connector context for one connection of the file (pipelinica.connectors.base.Ctx)."""

    def __init__(
        self,
        credentials: Mapping[str, Any],
        app_config: Mapping[str, Any],
        save: Callable[[Mapping[str, Any]], None],
        seconds: float,
    ) -> None:
        self.credentials: Mapping[str, Any] = dict(credentials)
        self.app_config: Mapping[str, Any] = dict(app_config)
        self.logger = logger
        self._save = save
        self._deadline = time.monotonic() + seconds

    def save_credentials(self, credentials: Mapping[str, Any]) -> None:
        self._save(credentials)
        self.credentials = dict(credentials)

    def save_config(self, updates: Mapping[str, Any]) -> None:
        raise NotImplementedError("a source stores no settings")

    def remaining_seconds(self) -> float:
        return max(0.0, self._deadline - time.monotonic())


class LocalWorkspace:
    """The file's connections as the MCP tools' workspace (pipelinica.mcp.tools.Workspace): no
    allowance, no shared report cache, no list of changes beyond the log."""

    def __init__(self, config: ConfigFile) -> None:
        self._config = config
        self._applying: set[str] = set()
        self._lock = threading.Lock()

    def sources(self) -> Mapping[str, ConnectorSpec]:
        listed = self._config.section("connections")
        return {
            platform: spec
            for platform, spec in tools.served(connectors().connectors).items()
            if self.connections(platform) and platform in listed
        }

    def connections(self, platform: str) -> list[Connection]:
        found = self._config.section("connections").get(platform)
        if not isinstance(found, dict):
            return []
        return [
            Connection(id=str(key), label=str(entry.get("label") or key))
            for key, entry in sorted(found.items())
            if isinstance(entry, dict)
        ]

    def access(self, platform: str) -> PlatformAccess:
        return PlatformAccess(WRITE if self._config.data.get("editing") is True else READ)

    def ctx(self, platform: str, connection: str, seconds: float) -> Ctx:
        entry = self._config.section("connections")[platform][connection]
        spec = connectors().connectors[platform]
        name = spec.manifest.app_config_secret
        app = self._config.section("apps").get(name) if name else None

        def save(credentials: Mapping[str, Any]) -> None:
            self._config.save_credentials(platform, connection, credentials)

        return LocalCtx(entry.get("credentials") or {}, app or {}, save, seconds)

    def today(self) -> dt.date:
        return dt.date.today()

    def spend(self) -> None:
        return None

    def remember(self, key: str, report: Callable[[], Report]) -> Report:
        return report()

    def may_change(self) -> bool:
        return self._config.data.get("editing") is True

    def ai_access_url(self) -> str:
        return f"{self._config.path}: set `editing: true`"

    def allow_changes_url(self, platform: str, connection: str) -> str | None:
        return None

    def claim_apply(self, change_id: str) -> bool:
        with self._lock:
            if change_id in self._applying:
                return False
            self._applying.add(change_id)
            return True

    def release_apply(self, change_id: str) -> None:
        with self._lock:
            self._applying.discard(change_id)

    def record(
        self, platform: str, connection: str, account: str, action: str, change: Change
    ) -> None:
        logger.info("changed %s %s: %s", platform, account, change.summary)


class FileToken:
    """HTTP: the one bearer token of the file, for the resource at `resource`."""

    def __init__(self, token: str, resource: str) -> None:
        self._token = token
        self._resource = resource

    async def verify_token(self, token: str) -> AccessToken | None:
        if not self._token or not hmac.compare_digest(token.encode(), self._token.encode()):
            return None
        return local_token(self._resource)


def local_token(resource: str) -> AccessToken:
    return AccessToken(token="local", client_id=CLIENT, scopes=[server.READ], resource=resource)


def build(config: ConfigFile, origin: str) -> MCPServer[Any]:
    resource = origin.rstrip("/") + server.PATH
    token = str(config.data.get("token") or "")
    workspace = LocalWorkspace(config)
    return server.build(origin, FileToken(token, resource), lambda _: workspace)


def http_app(config: ConfigFile, origin: str) -> Starlette:
    token = str(config.data.get("token") or "")
    if len(token) < MIN_TOKEN or token.startswith("replace-with"):
        raise ValueError(f"{config.path}: set `token` to a random value of {MIN_TOKEN}+ characters")
    built = build(config, origin)
    app = server.http_app(built, origin)

    @asynccontextmanager
    async def lifespan(_: Starlette) -> AsyncIterator[None]:
        async with built.session_manager.run():
            yield

    app.router.lifespan_context = lifespan
    return app


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="pipelinica-mcp", description="Pipelinica MCP on your own computer."
    )
    parser.add_argument("--config", type=Path, default=Path("pipelinica-mcp.yaml"))
    parser.add_argument("--http", action="store_true", help="serve over HTTP instead of stdio")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s: %(message)s")
    config = ConfigFile(args.config)
    origin = f"http://{args.host}:{args.port}"
    if args.http:
        import uvicorn

        uvicorn.run(http_app(config, origin), host=args.host, port=args.port)
        return
    # Stdio has no bearer token: the person who started the process is the one signed in.
    auth_context_var.set(AuthenticatedUser(local_token(origin + server.PATH)))
    build(config, origin).run("stdio")


if __name__ == "__main__":
    main()
