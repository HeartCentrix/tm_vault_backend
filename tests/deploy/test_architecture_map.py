"""Check labels against source declarations without starting the application."""
import ast
import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def test_architecture_shows_gateway_targets_and_declared_workers():
    document = (ROOT / "engineering/dev-architecture.md").read_text()
    diagrams = re.findall(r"```mermaid\n(.*?)```", document, re.S)
    assert len(diagrams) == 2
    labels = set()
    for diagram in diagrams:
        header, *lines = diagram.splitlines()
        assert header == "flowchart LR"
        known = set()
        for line in lines:
            for node in line.strip().split(" --> "):
                match = re.fullmatch(r'(\w+)(?:\["([^"]+)"\])?', node)
                assert match, node
                name, label = match.groups()
                if label:
                    known.add(name)
                    labels.add(label)
                assert name in known

    config = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
    deployed = set(config["services"])
    tree = ast.parse((ROOT / "api-gateway/main.py").read_text())
    targets = {
        node.args[0].value for node in ast.walk(tree)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
        and node.func.id == "proxy_request" and isinstance(node.args[0], ast.Constant)
    }
    required = {"progress-tracker" if key == "progress" else key + "-service" for key in targets}
    required.update(path.parent.name for path in (ROOT / "workers").glob("*/main.py"))
    required.update({"api-gateway", "backup-scheduler", "postgres", "rabbitmq", "redis"})
    assert required <= labels
    assert required <= deployed
    assert "search-service" not in labels
