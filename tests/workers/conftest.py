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
