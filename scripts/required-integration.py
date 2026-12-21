"""Run an explicit integration gate. Skipped dependencies must fail CI."""
from pathlib import Path
import sys

import pytest


class Required:
    def pytest_sessionfinish(self, session, exitstatus):
        reporter = session.config.pluginmanager.get_plugin("terminalreporter")
        if exitstatus == 0 and reporter.stats.get("skipped"):
            reporter.write_line("Required integration checks were skipped.", red=True)
            session.exitstatus = pytest.ExitCode.TESTS_FAILED


if __name__ == "__main__":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    if len(sys.argv) < 2:
        raise SystemExit("Pass the required integration test paths.")
    sys.exit(pytest.main(["-q", "-rs", "--tb=short", "-m", "integration", *sys.argv[1:]],
                         plugins=[Required()]))
