"""Keep the standalone search service out of default deployment paths."""
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
K8S = ROOT / "deploy/taylor-morrison/k8s"


def test_scoped_search_deployments_only():
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text())["services"]
    manifests = list(yaml.safe_load_all((K8S / "40-services.yaml").read_text()))
    for names in [set(compose)] + [
        {doc["metadata"]["name"] for doc in manifests if doc and doc["kind"] == kind}
        for kind in ("Service", "Deployment")
    ]:
        assert {"resource-service", "snapshot-service"} <= names
        assert "search-service" not in names
    assert "services/search-service/" not in (K8S / "build-images.sh").read_text()
    assert "search-service" not in (K8S / "monitoring/prometheusrule-tmvault.yaml").read_text()
