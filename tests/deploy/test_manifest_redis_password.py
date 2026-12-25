"""Every service pod gets REDIS_PASSWORD, because every one of them is told to use Redis.

10-configmap.yaml sets REDIS_ENABLED=true for all pods and 21-redis.yaml runs --requirepass.
Services enumerate secretKeyRef (only workers use envFrom/secretRef), and REDIS_PASSWORD was
enumerated for just auth-service, job-service, graph-proxy and delta-token. tenant-service then
connected without a password, every Graph call failed in graph_rate_limiter
("coordinator_unavailable") and Backup-now skipped mail/OneDrive/calendar (TM test 2026-12-08).
Not optional: Redis itself cannot start without the key, so a missing key must fail loudly.
"""
from __future__ import annotations

from pathlib import Path

import yaml

_K8S = Path(__file__).resolve().parents[2] / "deploy" / "taylor-morrison" / "k8s"
_REF = {"name": "tmvault-secrets", "key": "REDIS_PASSWORD"}


def _service_containers():
    docs = [d for d in yaml.safe_load_all((_K8S / "40-services.yaml").read_text()) if d]
    return {c["name"]: c for d in docs if d.get("kind") == "Deployment"
            for c in d["spec"]["template"]["spec"]["containers"]}


def test_configmap_enables_redis_for_every_pod():
    """The premise: services read REDIS_ENABLED from the shared ConfigMap."""
    cm = yaml.safe_load((_K8S / "10-configmap.yaml").read_text())
    assert cm["data"]["REDIS_ENABLED"] == "true"


def test_every_service_gets_redis_password_from_the_secret():
    containers = _service_containers()
    assert {
        "alert-service", "api-gateway", "audit-service", "auth-service",
        "backup-scheduler", "dashboard-service", "delta-token", "graph-proxy",
        "job-service", "progress-tracker", "report-service", "resource-service",
        "snapshot-service", "tenant-service",
    } <= containers.keys()
    for name, c in containers.items():
        env = {e["name"]: e for e in c.get("env") or []}
        assert "REDIS_PASSWORD" in env, f"{name} would connect to Redis without the password"
        assert env["REDIS_PASSWORD"]["valueFrom"]["secretKeyRef"] == _REF, (name, env["REDIS_PASSWORD"])


def test_every_deployment_inherits_the_whole_secret():
    """Services too, like workers: a key added to the Secret (APP_2_*, SHAREPOINT_CERT_PEM_B64,
    BACKUP_ENCRYPTION_*) reaches every pod without a per-service edit."""
    for f in ("40-services.yaml", "50-workers.yaml"):
        docs = [d for d in yaml.safe_load_all((_K8S / f).read_text()) if d and d.get("kind") == "Deployment"]
        assert docs, f
        for d in docs:
            for c in d["spec"]["template"]["spec"]["containers"]:
                refs = [e.get("secretRef") for e in c.get("envFrom") or []]
                assert {"name": "tmvault-secrets"} in refs, (f, c["name"])
