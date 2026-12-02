"""Creates a new connector folder: manifest, code skeleton, catalog, copy and failing tests.

The generated code passes lint, type checks and the contract suite. The generated tests fail
with a TODO until the connector really works, so an unfinished connector cannot go unnoticed.
"""

import re
from collections.abc import Collection
from pathlib import Path
from string import Template

from pipelinica.connectors.base import Role
from pipelinica.connectors.registry import RESERVED

DEFAULT_ROOT = Path(__file__).parent
TEMPLATES = Path(__file__).parent / "_scaffold"
ID_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")


def create_connector(
    connector_id: str,
    roles: Collection[Role],
    *,
    name: str | None = None,
    root: Path | None = None,
) -> Path:
    """Creates ``<root>/<connector_id>/`` and returns its path.

    ``connector_id`` must be the legacy platform key (for example ``tiktok_ads``), because
    pipeline and user documents in Firestore use it.
    """
    if not ID_PATTERN.match(connector_id) or connector_id in RESERVED:
        raise ValueError(f"invalid connector id {connector_id!r}: use lower_snake_case")
    if not roles:
        raise ValueError("a connector needs at least one role")
    folder = (root or DEFAULT_ROOT) / connector_id
    if folder.exists():
        raise FileExistsError(f"{folder} already exists")

    ordered = [r for r in Role if r in roles]
    values = {
        "id": connector_id,
        "name": name or connector_id.replace("_", " ").title(),
        "class_name": "".join(part.capitalize() for part in connector_id.split("_")),
        "roles": ", ".join(ordered),
    }
    files = {
        "__init__.py": "",
        "manifest.yaml": _render("manifest.yaml", values),
        "connector.py": _connector_module(ordered, values),
        "content.md": _render("content.md", values),
        f"tests/test_{connector_id}.py": _render("test_header.py", values)
        + "".join(_render(f"test_{role}.py", values) for role in ordered),
        "tests/conformance.py": _render("conformance_header.py", values)
        + "".join(_render(f"conformance_{role}.py", values) for role in ordered),
    }
    if Role.SOURCE in ordered:
        files["catalog.yaml"] = _render("catalog.yaml", values)

    for relative, text in files.items():
        path = folder / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text, encoding="utf-8")
    return folder


def _connector_module(roles: list[Role], values: dict[str, str]) -> str:
    imports = {"ConnectorConfig", "Ctx"}
    stdlib = []
    if Role.SOURCE in roles:
        imports |= {"Source", "Window"}
        stdlib.append("from collections.abc import Iterator")
    if Role.DESTINATION in roles:
        imports |= {"Destination", "WriteMode", "WriteTransaction"}
        stdlib.insert(0, "import datetime as dt")
    header = _render("connector_header.py", values)
    third_party = ["", "import pyarrow as pa"] if Role.SOURCE in roles else []
    import_block = "\n".join(
        [
            *stdlib,
            *third_party,
            "",
            "from pipelinica.connectors.base import (",
            *(f"    {name}," for name in sorted(imports)),
            ")",
        ]
    )
    parts = [_render(f"connector_{role}.py", values) for role in roles]
    return header + import_block + "\n" + "".join(parts)


def _render(template: str, values: dict[str, str]) -> str:
    text = (TEMPLATES / f"{template}.tmpl").read_text(encoding="utf-8")
    return Template(text).substitute(values)
