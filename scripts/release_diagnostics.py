"""Check local release inputs, optionally comparing the two branches with origin."""
import argparse
import ast
import hashlib
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]


def migration_head(folder):
    """Validate the project's linear Alembic history without executing migrations."""
    parents = {}
    for path in sorted(folder.glob("*.py")):
        if path.name == "__init__.py":
            continue
        values = {}
        for node in ast.parse(path.read_text()).body:
            if isinstance(node, ast.AnnAssign):
                target = node.target
            elif isinstance(node, ast.Assign) and len(node.targets) == 1:
                target = node.targets[0]
            else:
                continue
            if isinstance(target, ast.Name) and target.id in {"revision", "down_revision"}:
                values[target.id] = ast.literal_eval(node.value)
        revision = values.get("revision")
        if not isinstance(revision, str) or not revision or revision in parents:
            raise ValueError("missing or duplicate revision")
        parent = values["down_revision"]
        if parent is not None and not isinstance(parent, str):
            raise ValueError("expected a linear migration chain")
        parents[revision] = parent
    heads = parents.keys() - set(parents.values())
    if len(heads) != 1:
        raise ValueError("expected one head")
    head = cursor = heads.pop()
    while cursor is not None:
        if cursor not in parents:
            raise ValueError("broken migration chain")
        cursor = parents.pop(cursor)
    if parents:
        raise ValueError("unreachable migration")
    return head


def checkout(repo):
    def git(*args):
        return subprocess.check_output(
            ["git", "-C", str(repo), *args], text=True, stderr=subprocess.DEVNULL,
        ).strip()

    if Path(git("rev-parse", "--show-toplevel")).resolve() != repo.resolve():
        raise ValueError("expected repository root")
    return {"commit": git("rev-parse", "HEAD"), "branch": git("branch", "--show-current"),
            "clean": not git("status", "--porcelain", "--untracked-files=normal")}


def remote_state(repo, state):
    """Read advertised refs directly. Never fetch, merge, check out or push."""
    output = subprocess.check_output(
        ["git", "-C", str(repo), "ls-remote", "--refs", "origin",
         "refs/heads/dev-ak", "refs/heads/master"],
        text=True, stderr=subprocess.DEVNULL, timeout=30,
    )
    refs = {ref: sha for sha, ref in (row.split() for row in output.splitlines())}
    dev = refs["refs/heads/dev-ak"]
    master = refs["refs/heads/master"]
    if any(len(sha) not in (40, 64) or any(c not in "0123456789abcdef" for c in sha)
           for sha in (dev, master)):
        raise ValueError("invalid remote object ID")
    ancestor = subprocess.run(
        ["git", "-C", str(repo), "merge-base", "--is-ancestor", master, state["commit"]],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    return {"dev_ak": dev, "master": master,
            "on_published_dev_ak": state["branch"] == "dev-ak" and state["commit"] == dev,
            "contains_master": ancestor.returncode == 0,
            "ancestry_known": ancestor.returncode in (0, 1)}


def frontend_lock(repo):
    package = json.loads((repo / "package.json").read_text())
    lock = json.loads((repo / "package-lock.json").read_text())["packages"][""]
    return all(package.get(key) == lock.get(key)
               for key in ("name", "version", "dependencies", "devDependencies", "optionalDependencies"))


def diagnostics(backend, frontend, *, check_origin=False):
    report = {"scope": "offline source checks", "checks": {}, "failed": []}

    if check_origin:
        report["scope"] = "source and origin branch checks"

    def check(name, read, valid=bool):
        try:
            value = read()
            report["checks"][name] = value
            if valid(value):
                return
        except (OSError, SyntaxError, ValueError, KeyError, TypeError, subprocess.SubprocessError) as exc:
            # Never echo arbitrary file contents, command output or exception messages.
            report["checks"][name] = {"error": type(exc).__name__}
        report["failed"].append(name)

    for name, repo in (("backend", backend), ("frontend", frontend)):
        check(name, lambda: checkout(repo), lambda state: state["clean"])
        if check_origin:
            check(name + "_origin", lambda: remote_state(repo, report["checks"][name]),
                  lambda remote: remote["on_published_dev_ak"] and remote["contains_master"])
    check("migration_head", lambda: migration_head(backend / "alembic/versions"))
    check("frontend_lock_matches", lambda: frontend_lock(frontend))
    for name, path in (("backend_runtime", backend / "requirements.base.lock"),
                       ("backend_tests", backend / "requirements-test.lock"),
                       ("frontend", frontend / "package-lock.json")):
        check(name + "_sha256", lambda: hashlib.sha256(path.read_bytes()).hexdigest() if path.stat().st_size else None)
    check("recovery_contract_matches", lambda:
          json.loads((backend / "tests/fixtures/recovery.contract.json").read_text()) ==
          json.loads((frontend / "src/services/recovery.contract.json").read_text()))
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--frontend", type=Path, default=ROOT.parent / "tm_vault")
    parser.add_argument("--check-origin", action="store_true",
                        help="Check published dev-ak tips and master ancestry via git ls-remote")
    args = parser.parse_args()
    result = diagnostics(ROOT, args.frontend.resolve(), check_origin=args.check_origin)
    print(json.dumps(result, indent=2, sort_keys=True))
    sys.exit(int(bool(result["failed"])))
