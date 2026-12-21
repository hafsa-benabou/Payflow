"""SchemaRegistry (payflow.common.schema_registry) against a local fake registry.

A real HTTP server on 127.0.0.1 (random port, thread) answers like Schema Registry:
no network access outside this machine, no Docker.
"""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from payflow.common.schema_registry import SchemaRegistry, SchemaRegistryError

SCHEMAS = {1: '{"type":"string"}', 2: '{"type":"long"}'}
# subject -> {version: schema id}
SUBJECTS = {"transactions-value": {1: 1, 2: 2}}


class FakeRegistry(BaseHTTPRequestHandler):
    calls: list[str] = []

    def do_GET(self):  # noqa: N802 (http.server API)
        FakeRegistry.calls.append(self.path)
        parts = self.path.strip("/").split("/")
        body = None
        if parts[:1] == ["subjects"] and len(parts) == 3 and parts[2] == "versions":
            versions = SUBJECTS.get(parts[1])
            body = None if versions is None else sorted(versions)
        elif parts[:1] == ["subjects"] and len(parts) == 4 and parts[2] == "versions":
            versions = SUBJECTS.get(parts[1], {})
            version = max(versions) if parts[3] == "latest" and versions else int(parts[3]) if parts[3].isdigit() else None
            if version in versions:
                body = {"subject": parts[1], "version": version, "id": versions[version],
                        "schema": SCHEMAS[versions[version]]}
        if body is None:
            self.send_response(404)
            self.end_headers()
            return
        data = json.dumps(body).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/vnd.schemaregistry.v1+json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *args):  # keep the test output clean
        pass


@pytest.fixture(scope="module")
def registry_url():
    server = ThreadingHTTPServer(("127.0.0.1", 0), FakeRegistry)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()
    server.server_close()


def test_subject_versions_lists_every_version_oldest_first(registry_url):
    registry = SchemaRegistry(registry_url)
    versions = registry.subject_versions("transactions-value")
    assert [(v.version, v.schema_id, v.schema) for v in versions] == [(1, 1, SCHEMAS[1]), (2, 2, SCHEMAS[2])]
    # the writer schemas are cached: decoding asks for them by id without another call
    FakeRegistry.calls.clear()
    assert registry.schema_by_id(1) == SCHEMAS[1] and registry.schema_by_id(2) == SCHEMAS[2]
    assert FakeRegistry.calls == []


def test_latest_is_the_last_of_the_versions(registry_url):
    registry = SchemaRegistry(registry_url)
    latest = registry.latest("transactions-value")
    assert (latest.version, latest.schema_id) == (2, 2)
    assert registry.subject_versions("transactions-value")[-1] == latest


def test_unknown_subject_fails_loudly(registry_url):
    with pytest.raises(SchemaRegistryError, match="not found"):
        SchemaRegistry(registry_url).subject_versions("fraud-alerts-value")
    assert SchemaRegistry(registry_url).schema_by_id(99) is None  # unknown id: None, cached
