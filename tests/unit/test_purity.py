"""P2 (functional core, imperative shell), checked mechanically.

DESIGN §10 calls for an import-linter contract in CI. It is not set up yet; until it is,
this test enforces the same rule by reading each pure module's imports.
"""

import ast
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parents[2] / "src" / "darkwake"
PURE = ["domain", "tracking", "detectors"]
FORBIDDEN = {
    "darkwake.stream",
    "darkwake.db",
    "darkwake.api",
    "darkwake.services",
    "darkwake.ingest",
}
# Third-party packages that do I/O or need a running service.
FORBIDDEN_THIRD_PARTY = {"redis", "sqlalchemy", "asyncpg", "fastapi", "asyncio", "socket", "time"}


def imports(path: Path) -> set[str]:
    found: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            found |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.add(node.module)
    return found


@pytest.mark.parametrize("package", PURE)
def test_pure_packages_import_no_io_and_no_shell_code(package: str) -> None:
    files = sorted((SRC / package).glob("*.py"))
    assert files  # the glob found the package
    for file in files:
        for module in imports(file):
            assert not any(module == f or module.startswith(f + ".") for f in FORBIDDEN), (
                file.name,
                module,
            )
            assert module.split(".")[0] not in FORBIDDEN_THIRD_PARTY, (file.name, module)
