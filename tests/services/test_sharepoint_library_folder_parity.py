"""Migration 0048 stores legacy SharePoint library files under the folder the Site view maps them to on
read (snapshot-service _sharepoint_library_folder). The migration carries its own copy of that mapping
(a migration must not import app code); this pins the two to the same answers."""
import importlib.util
import os
import pathlib
import sys
from types import SimpleNamespace

import pytest

os.environ.setdefault("ALLOW_DEV_JWT_SECRETS", "true")
os.environ.setdefault("JWT_SECRET", "unit-test-only-not-a-real-secret")
_ROOT = pathlib.Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))


def _load(name, rel):
    spec = importlib.util.spec_from_file_location(name, _ROOT / rel)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


_ss = _load("ss_main_sp_parity", "services/snapshot-service/main.py")
_m = _load("m0048_parity", "alembic/versions/0048_sharepoint_library_folder_paths.py")

LIB = "https://t.sharepoint.com/sites/D/Shared Documents"
LIBRARIES = sorted([(LIB, "Documents", "Donor Desk"), (LIB + "/General/Deep Lib", "Deep", None),
                    ("https://t.sharepoint.com/sites/D/Lists/x", "X", "Donor Desk")],
                   key=lambda lib: len(lib[0]), reverse=True)


@pytest.mark.parametrize("folder,web_url,label", [
    ("/drives/b!x/root:/General", LIB.replace(" ", "%20") + "/General/a.docx", "Donor Desk"),
    ("/drives/b!x/root:", LIB.upper() + "/a.docx", None),
    ("/drives/b!x/root:/General/Deep Lib/y", LIB + "/General/Deep Lib/y/a.docx", None),
    ("/drives/b!x/root:/General/Deep Lib/y", LIB + "/General/Deep Lib/y/a.docx", "Donor Desk"),
    ("/drives/b!x/root:", "https://elsewhere/a.docx", "Donor Desk"),
    ("/drives/b!x/root:", None, "Donor Desk"),
    ("/drives/b!x/root:", LIB + "", "Donor Desk"),
    ("Donor Desk/lists/Documents", LIB + "/a.docx", "Donor Desk"),
    (None, LIB + "/a.docx", "Donor Desk"),
])
def test_migration_maps_exactly_like_the_site_view(folder, web_url, label):
    item = SimpleNamespace(folder_path=folder, extra_data={"structured": {"web_url": web_url, "site_label": label}})
    assert _m.display_folder(folder, web_url, label, LIBRARIES) == _ss._sharepoint_library_folder(item, LIBRARIES)
