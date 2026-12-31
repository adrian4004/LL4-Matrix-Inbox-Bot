"""Every runtime dependency in uv.lock is credited in THIRD_PARTY_NOTICES.md."""

from __future__ import annotations

import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
PROJECT = "matrix-inbox-bot"


def _runtime_packages() -> dict[str, str]:
    """Return name -> version of the project's runtime dependency closure from uv.lock."""
    lock = tomllib.loads((ROOT / "uv.lock").read_text(encoding="utf-8"))
    packages = {p["name"]: p for p in lock["package"]}
    found: dict[str, str] = {}
    todo = [d["name"] for d in packages[PROJECT].get("dependencies", [])]
    while todo:
        name = todo.pop()
        if name in found:
            continue
        found[name] = packages[name]["version"]
        todo.extend(d["name"] for d in packages[name].get("dependencies", []))
    return found


def _normalize(name: str) -> str:
    return name.lower().replace("_", "-").replace(".", "-")


def test_every_runtime_dependency_is_credited_with_its_locked_version() -> None:
    """A new or bumped dependency must be added to the notices table (name and version)."""
    rows = {}
    for line in (ROOT / "THIRD_PARTY_NOTICES.md").read_text(encoding="utf-8").splitlines():
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if len(cells) == 5 and cells[1][:1].isdigit():
            rows[_normalize(cells[0].split(" (")[0])] = cells[1]
    packages = _runtime_packages()
    assert packages, "dependency closure is empty, uv.lock parsing is broken"
    expected = {_normalize(n): v for n, v in packages.items()}
    assert rows == expected
