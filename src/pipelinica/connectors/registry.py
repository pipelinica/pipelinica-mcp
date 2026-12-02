"""Finds connector folders and loads them lazily.

Reading manifests never imports connector code, so one broken connector cannot break the others.
"""

import functools
import importlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml
from pydantic import ValidationError

from pipelinica.connectors.base import Catalog, Destination, Manifest, Source, Tools
from pipelinica.connectors.kit.actions import Action
from pipelinica.connectors.kit.reads import Read

CONNECTORS_PACKAGE = "pipelinica.connectors"
# Framework folders inside the connectors package. Folders starting with "_" are skipped too.
RESERVED = frozenset({"kit"})


@dataclass(frozen=True)
class LoadedConnector:
    source: Source[Any] | None
    destination: Destination[Any] | None
    # The changes AI clients may make (connectors/kit/actions.py); none on most platforms.
    actions: tuple[Action[Any], ...] = ()
    # A tools connector's settings and options (Role.TOOLS): the MCP's platform without rows.
    tools: Tools[Any] | None = None
    # What AI clients may read beyond reports (connectors/kit/reads.py).
    reads: tuple[Read[Any], ...] = ()


@dataclass(frozen=True)
class ConnectorSpec:
    """A connector folder whose manifest (and catalog) parsed. Its code is not imported yet."""

    package: str
    path: Path
    manifest: Manifest
    catalog: Catalog | None

    def load(self) -> LoadedConnector:
        """The connector's objects, sealed (read-only): the engine shares them between runs."""
        module = importlib.import_module(f"{self.package}.connector")
        loaded = LoadedConnector(
            source=getattr(module, "source", None),
            destination=getattr(module, "destination", None),
            actions=tuple(getattr(module, "actions", ())),
            tools=getattr(module, "tools", None),
            reads=tuple(getattr(module, "reads", ())),
        )
        for part in (loaded.source, loaded.destination, loaded.tools):
            if isinstance(
                part, Source | Destination | Tools
            ):  # anything else fails the contract tests
                part.seal()
        return loaded


@dataclass(frozen=True)
class Discovery:
    # Folder name -> connector.
    connectors: dict[str, ConnectorSpec] = field(default_factory=dict)
    # Folder name -> why the folder could not be read.
    errors: dict[str, str] = field(default_factory=dict)


def discover(package: str = CONNECTORS_PACKAGE) -> Discovery:
    """Reads every connector folder in ``package``."""
    root = Path(next(iter(importlib.import_module(package).__path__)))
    found = Discovery()
    for folder in sorted(p for p in root.iterdir() if p.is_dir()):
        if folder.name.startswith(("_", ".")) or folder.name in RESERVED:
            continue
        manifest_path = folder / "manifest.yaml"
        if not manifest_path.exists():
            if (folder / "connector.py").exists():
                found.errors[folder.name] = "connector.py without manifest.yaml"
            continue
        try:
            manifest = Manifest.model_validate(_read_yaml(manifest_path))
            catalog_path = folder / "catalog.yaml"
            catalog = read_catalog(catalog_path) if catalog_path.exists() else None
        except (OSError, yaml.YAMLError, ValidationError) as exc:
            found.errors[folder.name] = str(exc)
            continue
        found.connectors[folder.name] = ConnectorSpec(
            package=f"{package}.{folder.name}", path=folder, manifest=manifest, catalog=catalog
        )
    return found


@functools.cache
def connectors() -> Discovery:
    """Every connector of this package, read once per process: the web app, the site and the
    connectors' own code share it, and the service reads it at start (web/main.py), so no request
    parses YAML. `discover()` reads the folders again."""
    return discover()


def read_catalog(path: Path) -> Catalog:
    return Catalog.model_validate(_read_yaml(path))


def _read_yaml(path: Path) -> Any:
    # libyaml's parser: about 9 times faster than PyYAML's pure-Python one on the catalogs.
    with path.open(encoding="utf-8") as f:
        return yaml.load(f, Loader=yaml.CSafeLoader)
