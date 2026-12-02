"""The public copy runs alone: every connector loads, and the server builds and answers."""

import asyncio
import importlib
import pkgutil
from pathlib import Path

import yaml

import pipelinica
from pipelinica.connectors.registry import discover
from pipelinica.mcp import selfhost

EXAMPLE = Path(__file__).resolve().parents[1] / "pipelinica-mcp.example.yaml"


def test_every_module_imports() -> None:
    for module in pkgutil.walk_packages(pipelinica.__path__, "pipelinica."):
        importlib.import_module(module.name)


def test_every_connector_reads_and_loads() -> None:
    found = discover()
    assert found.errors == {}
    assert len(found.connectors) >= 10
    for spec in found.connectors.values():
        spec.load()


def test_the_example_file_serves_its_platforms(tmp_path: Path) -> None:
    path = tmp_path / "pipelinica-mcp.yaml"
    path.write_text(EXAMPLE.read_text(encoding="utf-8"), encoding="utf-8")
    config = selfhost.ConfigFile(path)
    assert list(selfhost.LocalWorkspace(config).sources()) == ["facebook_ads", "google_ads"]
    server = selfhost.build(config, "http://127.0.0.1:8000")
    names = [tool.name for tool in asyncio.run(server.list_tools())]
    assert {"list_platforms", "run_report", "preview_change", "apply_change"} <= set(names)
    assert yaml.safe_load(EXAMPLE.read_text(encoding="utf-8"))["editing"] is False
