"""Build one shared PST converter per worker test session."""
import os
import pathlib
import shutil
import subprocess

import pytest

_REPO = pathlib.Path(__file__).resolve().parents[2]
_VENDOR = _REPO / "vendor" / "pstwriter"


@pytest.fixture(scope="session")
def pst_convert(tmp_path_factory) -> str:
    override = os.environ.get("PSTWRITER_CLI", "").strip()
    if override:
        return override
    if not shutil.which("cmake"):
        pytest.skip("cmake not available to build vendor/pstwriter")
    build = tmp_path_factory.mktemp("pstbuild")
    subprocess.run(["cmake", "-S", str(_VENDOR), "-B", str(build), "-DCMAKE_BUILD_TYPE=Release"],
                   check=True, text=True)
    subprocess.run(["cmake", "--build", str(build), "--target", "pst_convert", "-j", "8"],
                   check=True, text=True)
    return str(build / "bin" / "pst_convert")


@pytest.fixture(autouse=True)
def reset_bound_restore_job():
    # Synchronous tests can bind a job outside asyncio.run. That context
    # otherwise leaks to the next event loop and activates real receipts.
    from shared import restore_passes

    restore_passes.bind_job(None, None)
    yield
    restore_passes.bind_job(None, None)
