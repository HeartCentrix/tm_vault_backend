"""TM caps restore/export/discovery workers like backup-worker (2 CPU / 8Gi): at 1 CPU / 1Gi a
large PST export or restore could be killed at TM after passing on uncapped test VMs."""
from pathlib import Path

import yaml

_K8S = Path(__file__).resolve().parents[2] / "deploy/taylor-morrison/k8s"


def _limits():
    out = {}
    for d in yaml.safe_load_all((_K8S / "50-workers.yaml").read_text()):
        if d and d.get("kind") == "Deployment":
            c = d["spec"]["template"]["spec"]["containers"][0]
            out[d["metadata"]["name"]] = c["resources"]["limits"]
    return out


def _gi(v):
    return float(v[:-2]) if v.endswith("Gi") else float(v[:-2]) / 1024


def test_every_worker_gets_at_least_backup_worker_limits():
    lim = _limits()
    base = lim["backup-worker"]
    for name, l in lim.items():
        assert float(l["cpu"]) >= float(base["cpu"]), name
        assert _gi(l["memory"]) >= _gi(base["memory"]), name
