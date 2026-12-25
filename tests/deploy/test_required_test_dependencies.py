"""Exercise pytest's real skip reports and exit codes in a minimal suite."""
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest


def run_suite(tmp_path, source, *, allow="", ci=""):
    shutil.copy(Path(__file__).resolve().parents[2] / "conftest.py", tmp_path)
    (tmp_path / "test_pass.py").write_text("def test_ok(): pass\n")
    (tmp_path / "test_dependency.py").write_text("import pytest\n" + source)
    return subprocess.run(
        [sys.executable, "-m", "pytest", "-q"], cwd=tmp_path,
        env={"PATH": os.environ["PATH"], "HOME": str(tmp_path),
             "PYTEST_DISABLE_PLUGIN_AUTOLOAD": "1", "CI": ci,
             "TMVAULT_ALLOW_MISSING_TEST_DEPS": allow},
        capture_output=True, text=True, timeout=20,
    )


@pytest.mark.parametrize("source", [
    "pytest.importorskip('tmvault_absent_package')",
    "def test_runtime(): pytest.importorskip('tmvault_absent_package')",
    "@pytest.fixture\ndef setup(): pytest.skip('worker failed to import: broken')\ndef test_run(setup): pass",
    "def test_pst(): pytest.skip('cmake not available to build vendor/pstwriter')",
])
def test_required_skip_fails_even_with_a_passing_test(tmp_path, source):
    result = run_suite(tmp_path, source)
    assert result.returncode == 1, result.stdout
    assert "FAILING RUN" in result.stdout


@pytest.mark.parametrize(("allow", "ci", "code"), [("1", "", 0), ("0", "", 1), ("1", "true", 1)])
def test_bypass_requires_deliberate_local_opt_in(tmp_path, allow, ci, code):
    result = run_suite(tmp_path, "pytest.importorskip('tmvault_absent_package')", allow=allow, ci=ci)
    assert result.returncode == code, result.stdout


def test_optional_infrastructure_skip_is_preserved(tmp_path):
    result = run_suite(tmp_path, "def test_db(): pytest.skip('requires disposable PostgreSQL')")
    assert result.returncode == 0, result.stdout
