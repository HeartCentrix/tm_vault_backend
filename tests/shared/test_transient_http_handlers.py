"""A handler that retries some httpx network errors must retry all of them.

tmv-a 2026-12-10: SharePoint and OneDrive files failed their backup on one ConnectTimeout because
their retry tuples listed ReadTimeout/ConnectError but not ConnectTimeout/PoolTimeout; graph_client
had eight more such tuples (token fetch, legacy paging, download stream, file versions, upload
chunks). Retry sets name the base classes (or shared.graph_client._TRANSIENT_HTTP) instead."""
import ast
import pathlib

ROOT = pathlib.Path(__file__).resolve().parents[2]
COVER = {
    "ConnectError": {"ConnectError", "NetworkError", "TransportError", "RequestError", "_TRANSIENT_HTTP"},
    "ConnectTimeout": {"ConnectTimeout", "TimeoutException", "TransportError", "RequestError", "_TRANSIENT_HTTP"},
    "PoolTimeout": {"PoolTimeout", "TimeoutException", "TransportError", "RequestError", "_TRANSIENT_HTTP"},
    "ReadError": {"ReadError", "NetworkError", "TransportError", "RequestError", "_TRANSIENT_HTTP"},
    "ReadTimeout": {"ReadTimeout", "TimeoutException", "TransportError", "RequestError", "_TRANSIENT_HTTP"},
    "RemoteProtocolError": {"RemoteProtocolError", "ProtocolError", "TransportError", "RequestError", "_TRANSIENT_HTTP"},
}
ANY = set().union(*COVER.values())


def _names(node):
    for e in (node.elts if isinstance(node, ast.Tuple) else [node]):
        yield e.attr if isinstance(e, ast.Attribute) else getattr(e, "id", "")


def test_every_network_retry_covers_every_transient_error():
    gaps = []
    for path in [*ROOT.glob("shared/*.py"), *ROOT.glob("workers/*/*.py"), *ROOT.glob("services/*/*.py")]:
        for node in ast.walk(ast.parse(path.read_text())):
            if not isinstance(node, ast.Try):
                continue
            names = {n for h in node.handlers for n in (_names(h.type) if h.type is not None else ["Exception"])}
            if not names & ANY or names & {"Exception", "BaseException"}:
                continue
            missing = [k for k, s in COVER.items() if not names & s]
            if missing:
                gaps.append(f"{path.relative_to(ROOT)}:{node.lineno} missing {missing}")
    assert gaps == []
