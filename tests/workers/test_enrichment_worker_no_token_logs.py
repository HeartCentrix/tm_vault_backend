"""enrichment-worker logged every Exchange importItem URL at INFO via httpx, and those URLs carry
`authtoken=` (real tenant 2026-12-08: 155 token-bearing lines). Request lines must stay out of logs.
Runs the module in a fresh interpreter: pytest's own log handlers would mask basicConfig."""
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def test_httpx_request_lines_are_not_logged():
    code = (
        "import importlib.util, logging\n"
        f"spec = importlib.util.spec_from_file_location('m', {str(ROOT / 'workers/enrichment-worker/main.py')!r})\n"
        "spec.loader.exec_module(importlib.util.module_from_spec(spec))\n"
        "print(logging.getLogger('httpx').isEnabledFor(logging.INFO))\n"
    )
    env = {**os.environ, "ALLOW_DEV_JWT_SECRETS": "true", "JWT_SECRET": "test_secret_for_unit_tests_only_x",
           "DATABASE_URL": "postgresql+asyncpg://fake:fake@localhost/fake", "PYTHONPATH": str(ROOT)}
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=env, cwd=ROOT)
    assert out.stdout.strip().splitlines()[-1] == "False", out.stderr[-800:]
