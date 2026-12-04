"""Every image copies the whole shared/ package but installs only its own requirements.lock. A
shared module that imports a third-party package therefore needs that package in the lock of every
service whose code reaches it, or the import fails at runtime in that image only (chat-export-worker:
shared/storage/seaweedfs.py -> shared.provider_runtime -> shared.provider_read -> httpx, so every
chat export on a SeaweedFS/Wasabi backend failed with "No module named 'httpx'")."""
import ast
import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SERVICES = sorted(p.parent for p in [*ROOT.glob("services/*/requirements.lock"),
                                    *ROOT.glob("workers/*/requirements.lock")])
# import name -> distribution name in the lock. Extend when another shared dependency bites.
CHECKED = {"httpx": "httpx"}


def _shared_file(dotted):
    path = ROOT.joinpath(*dotted.split("."))
    for f in (path.with_suffix(".py"), path / "__init__.py"):
        if f.is_file():
            return f
    return None


def _third_party_imports(service_dir):
    """Top-level names imported anywhere in the service's own code or any shared module it reaches
    (lazy function-level imports included: they run in production too)."""
    todo = [f for f in service_dir.rglob("*.py") if "tests" not in f.parts]
    seen, names = set(), set()
    while todo:
        f = todo.pop()
        if f in seen:
            continue
        seen.add(f)
        pkg = ".".join(f.relative_to(ROOT).with_suffix("").parts[:-1]) if ROOT in f.parents else ""
        for node in ast.walk(ast.parse(f.read_text())):
            if isinstance(node, ast.Import):
                mods = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom):
                base = node.module or ""
                if node.level:
                    parts = pkg.split(".")[: len(pkg.split(".")) - node.level + 1]
                    base = ".".join([*parts, base]) if base else ".".join(parts)
                mods = [base] + [f"{base}.{a.name}" for a in node.names]
            else:
                continue
            for m in mods:
                if m.split(".")[0] == "shared":
                    parts = m.split(".")
                    todo += [s for i in range(1, len(parts) + 1) if (s := _shared_file(".".join(parts[:i])))]
                elif m:
                    names.add(m.split(".")[0])
    return names


@pytest.mark.parametrize("service_dir", SERVICES, ids=lambda p: p.name)
def test_lock_installs_what_its_shared_imports_need(service_dir):
    locked = {re.split(r"[=<>\[ ]", line, maxsplit=1)[0].lower()
              for line in (service_dir / "requirements.lock").read_text().splitlines()
              if line and not line.startswith((" ", "#"))}
    missing = sorted(dist for name, dist in CHECKED.items()
                     if name in _third_party_imports(service_dir) and dist not in locked)
    assert missing == [], f"{service_dir.relative_to(ROOT)}/requirements.lock lacks {missing}"
