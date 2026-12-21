"""Minimal Schema Registry client (standard library only), with a cache.

Spark's from_avro() needs the WRITER schema of each message: the Confluent header
only carries its id, so the schema text is fetched once per id from
GET /schemas/ids/{id}. Unknown ids (HTTP 404) are cached too, as None.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from dataclasses import dataclass


class SchemaRegistryError(RuntimeError):
    pass


@dataclass(frozen=True)
class RegisteredSchema:
    schema_id: int
    version: int
    schema: str


class SchemaRegistry:
    def __init__(self, url: str, timeout_s: float = 10.0) -> None:
        self.url = url.rstrip("/")
        self.timeout_s = timeout_s
        self._by_id: dict[int, str | None] = {}

    def _get(self, path: str) -> dict | None:
        """GET <url><path> as JSON; None on HTTP 404."""
        request = urllib.request.Request(self.url + path, headers={"Accept": "application/vnd.schemaregistry.v1+json"})
        try:
            with urllib.request.urlopen(request, timeout=self.timeout_s) as response:
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            raise SchemaRegistryError(f"GET {path}: HTTP {exc.code}") from exc
        except (urllib.error.URLError, TimeoutError) as exc:
            raise SchemaRegistryError(f"Schema Registry unreachable at {self.url} ({exc})") from exc

    def schema_by_id(self, schema_id: int) -> str | None:
        """Writer schema text of an id, or None if the registry does not know it."""
        if schema_id not in self._by_id:
            body = self._get(f"/schemas/ids/{int(schema_id)}")
            self._by_id[schema_id] = None if body is None else body["schema"]
        return self._by_id[schema_id]

    def latest(self, subject: str) -> RegisteredSchema:
        """Latest version of a subject (the reader schema of the jobs)."""
        body = self._get(f"/subjects/{subject}/versions/latest")
        if body is None:
            raise SchemaRegistryError(f"subject '{subject}' not found: run .\\pf.ps1 register first")
        self._by_id[int(body["id"])] = body["schema"]
        return RegisteredSchema(schema_id=int(body["id"]), version=int(body["version"]), schema=body["schema"])

    def subject_versions(self, subject: str) -> list[RegisteredSchema]:
        """Every version of a subject, oldest first (GET /subjects/{s}/versions, then
        each version). Their ids are the writer ids a streaming job pre-loads: it
        cannot look at its input to find them (decode_kafka_values(schema_ids=...))."""
        versions = self._get(f"/subjects/{subject}/versions")
        if versions is None:
            raise SchemaRegistryError(f"subject '{subject}' not found: run .\\pf.ps1 register first")
        found = []
        for version in sorted(int(v) for v in versions):
            body = self._get(f"/subjects/{subject}/versions/{version}")
            if body is None:  # deleted between the two calls
                raise SchemaRegistryError(f"subject '{subject}' version {version} disappeared while reading it")
            self._by_id[int(body["id"])] = body["schema"]
            found.append(RegisteredSchema(schema_id=int(body["id"]), version=int(body["version"]), schema=body["schema"]))
        return found
