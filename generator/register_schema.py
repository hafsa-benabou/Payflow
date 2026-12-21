"""Schema Registry tool for one subject (TopicNameStrategy: "<topic>-value").

The subject is "transactions-value" by default (step 2); --subject selects another
one, e.g. "fraud-alerts-value" for the alerts of the fraud engine (step 5).

Examples (PowerShell, repository root):
  .\\.venv\\Scripts\\python -m generator.register_schema --set-compatibility --schema schemas/transaction_v1.avsc
  .\\.venv\\Scripts\\python -m generator.register_schema --schema schemas/examples/transaction_v2_incompatible.avsc --check-only
  .\\.venv\\Scripts\\python -m generator.register_schema --schema schemas/transaction_v2.avsc
  .\\.venv\\Scripts\\python -m generator.register_schema --subject fraud-alerts-value --set-compatibility --schema schemas/fraud_alert_v1.avsc

--subject NAME       subject to work on (default: transactions-value)
--set-compatibility  sets the compatibility level of the subject (BACKWARD by default);
                     allowed before the first version of a new subject
--schema FILE        tests FILE against the latest registered version, prints OK or KO,
                     and registers it only if it is compatible
--check-only         with --schema: compatibility test only, nothing is registered

Registering a schema that is already registered is a no-op: the registry returns the
same id and version (idempotent). Exit code: 0 OK, 1 incompatible, 2 error.
Console output is ASCII only (Windows console).
"""

from __future__ import annotations

import argparse
import json
import sys
import urllib.parse
import urllib.request
from pathlib import Path

from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.error import SchemaRegistryError

from generator.config import REPO_ROOT, add_connection_args, load_settings

COMPATIBILITY_LEVELS = ("BACKWARD", "BACKWARD_TRANSITIVE", "FORWARD", "FORWARD_TRANSITIVE",
                        "FULL", "FULL_TRANSITIVE", "NONE")
SUBJECT_NOT_FOUND = 40401
SCHEMA_NOT_FOUND = 40403


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="python -m generator.register_schema", description=__doc__.split("\n\n")[0])
    parser.add_argument("--schema", help="path of the .avsc file to test and register")
    parser.add_argument("--set-compatibility", action="store_true", help="set the compatibility level of the subject")
    parser.add_argument("--compatibility", choices=COMPATIBILITY_LEVELS, default="BACKWARD",
                        help="level used by --set-compatibility (default BACKWARD)")
    parser.add_argument("--check-only", action="store_true", help="with --schema: test compatibility, register nothing")
    parser.add_argument("--subject", help="subject name (default <topic>-value)")
    add_connection_args(parser)
    args = parser.parse_args(argv)
    if not args.schema and not args.set_compatibility:
        parser.error("nothing to do: give --schema and/or --set-compatibility")
    if args.check_only and not args.schema:
        parser.error("--check-only needs --schema")
    return args


def out(text: str) -> None:
    sys.stdout.write(text.encode("ascii", "replace").decode("ascii") + "\n")


def compatibility_messages(registry_url: str, subject: str, schema_text: str) -> list[str]:
    """Why the registry refuses a schema. SchemaRegistryClient.test_compatibility() returns
    only a boolean (even with verbose=True), so the explanation is fetched directly from the
    REST API: POST /compatibility/subjects/<subject>/versions/latest?verbose=true"""
    url = (f"{registry_url}/compatibility/subjects/{urllib.parse.quote(subject, safe='')}"
           f"/versions/latest?verbose=true")
    request = urllib.request.Request(
        url,
        data=json.dumps({"schema": schema_text}).encode("utf-8"),
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        body = json.load(response)
    # The answer also repeats the whole old schema: not useful on a console.
    return [m for m in body.get("messages", []) if not m.startswith("{oldSchema:")]


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    settings = load_settings(args)
    subject = args.subject or settings.value_subject
    registry = SchemaRegistryClient({"url": settings.schema_registry_url})
    out(f"subject             : {subject} ({settings.schema_registry_url})")
    try:
        if args.set_compatibility:
            answer = registry.set_compatibility(subject_name=subject, level=args.compatibility)
            # The client returns the JSON answer of the registry: {"compatibility": "BACKWARD"}.
            level = answer.get("compatibility", answer) if isinstance(answer, dict) else answer
            out(f"compatibility       : {level} (set on the subject)")

        if not args.schema:
            return 0
        path = Path(args.schema)
        if not path.is_absolute() and not path.exists():
            path = REPO_ROOT / path
        schema_text = path.read_text(encoding="utf-8")
        json.loads(schema_text)  # clear error on a JSON syntax mistake
        schema = Schema(schema_text, "AVRO")
        out(f"schema file         : {args.schema}")

        # 1) Compatibility with the latest registered version.
        try:
            latest = registry.get_latest_version(subject)
        except SchemaRegistryError as exc:
            if exc.error_code != SUBJECT_NOT_FOUND:
                raise
            latest = None
        if latest is None:
            out("compatibility check : OK (no version registered yet: nothing to be compatible with)")
        elif registry.test_compatibility(subject, schema):
            out(f"compatibility check : OK with the latest version (version {latest.version}, id {latest.schema_id})")
        else:
            out(f"compatibility check : KO with the latest version (version {latest.version}, id {latest.schema_id})")
            for message in compatibility_messages(settings.schema_registry_url, subject, schema_text):
                out(f"  registry says     : {message}")
            out("not registered: the schema would break the existing consumers")
            return 1

        if args.check_only:
            out("check only          : nothing registered")
            return 0

        # 2) Registration (idempotent: same schema -> same id and version).
        try:
            existing = registry.lookup_schema(subject, schema)
        except SchemaRegistryError as exc:
            if exc.error_code not in (SUBJECT_NOT_FOUND, SCHEMA_NOT_FOUND):
                raise
            existing = None
        schema_id = registry.register_schema(subject, schema)
        registered = registry.lookup_schema(subject, schema)
        note = "already registered: same id, nothing changed" if existing is not None else "new version"
        out(f"registered          : id={schema_id} version={registered.version} ({note})")
        return 0
    except SchemaRegistryError as exc:
        out(f"ERROR: Schema Registry answered HTTP {exc.http_status_code} / code {exc.error_code}: {exc.error_message}")
        return 2
    except OSError as exc:  # file not found, connection refused (urllib)...
        out(f"ERROR: {exc}")
        return 2
    except Exception as exc:  # connection errors raised by the HTTP client of the registry
        out(f"ERROR: Schema Registry unreachable at {settings.schema_registry_url}? {type(exc).__name__}: {exc}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
