"""A connector's own catalog, for its code: `CATALOG = catalog_of(__file__)`."""

from pathlib import Path

from pipelinica.connectors.base import Catalog
from pipelinica.connectors.registry import connectors, read_catalog


def catalog_of(module_file: str) -> Catalog:
    """The `catalog.yaml` next to a connector's module (pass `__file__`): the copy `connectors()`
    read at start, so importing a connector parses no YAML; read here for a folder outside the
    connectors package (a test's)."""
    folder = Path(module_file).resolve().parent
    spec = connectors().connectors.get(folder.name)
    if spec is not None and spec.catalog is not None and spec.path.resolve() == folder:
        return spec.catalog
    return read_catalog(folder / "catalog.yaml")
