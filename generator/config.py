"""Connection settings shared by the producer, the consumer and register_schema.

Priority, from lowest to highest:
  1. built-in defaults (local platform started with .\\pf.ps1 up),
  2. the .env file at the repository root,
  3. environment variables of the current process,
  4. command-line arguments (--bootstrap-servers, --schema-registry-url, --topic).

Only the three keys below are read from .env: the other entries (passwords, salt)
are never loaded into this process.
"""

from __future__ import annotations

import argparse
import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import dotenv_values

REPO_ROOT = Path(__file__).resolve().parent.parent
ENV_FILE = REPO_ROOT / ".env"
SCHEMAS_DIR = REPO_ROOT / "schemas"
SCHEMA_FILES = {
    "v1": SCHEMAS_DIR / "transaction_v1.avsc",
    "v2": SCHEMAS_DIR / "transaction_v2.avsc",
}

# Clients running on Windows reach Kafka through the PLAINTEXT_HOST listener.
DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092"
DEFAULT_SCHEMA_REGISTRY_URL = "http://localhost:8081"
DEFAULT_TOPIC = "transactions"

# Docker publishes Kafka on 127.0.0.1 only (IPv4). On Windows "localhost" resolves to
# ::1 (IPv6) first: librdkafka would waste 2 s per attempt on ::1 and log FAIL lines
# before falling back to IPv4. Every Kafka client of this package uses IPv4 only.
KAFKA_CLIENT_DEFAULTS = {"broker.address.family": "v4"}

ENV_BOOTSTRAP_SERVERS = "KAFKA_BOOTSTRAP_SERVERS"
ENV_SCHEMA_REGISTRY_URL = "SCHEMA_REGISTRY_URL"
ENV_TOPIC = "KAFKA_TOPIC_TRANSACTIONS"


@dataclass(frozen=True)
class Settings:
    bootstrap_servers: str
    schema_registry_url: str
    topic: str

    @property
    def value_subject(self) -> str:
        """Subject of the value schema (TopicNameStrategy: <topic>-value)."""
        return f"{self.topic}-value"


def add_connection_args(parser: argparse.ArgumentParser) -> None:
    """Adds the optional overrides of the connection settings."""
    group = parser.add_argument_group("connection (defaults: .env, then local platform)")
    group.add_argument("--bootstrap-servers", help=f"Kafka bootstrap servers (default {DEFAULT_BOOTSTRAP_SERVERS})")
    group.add_argument("--schema-registry-url", help=f"Schema Registry URL (default {DEFAULT_SCHEMA_REGISTRY_URL})")
    group.add_argument("--topic", help=f"transactions topic (default {DEFAULT_TOPIC})")


def load_settings(args: argparse.Namespace | None = None) -> Settings:
    file_values = dotenv_values(ENV_FILE) if ENV_FILE.exists() else {}

    def pick(cli_value: str | None, env_key: str, default: str) -> str:
        if cli_value:
            return cli_value
        return os.environ.get(env_key) or file_values.get(env_key) or default

    return Settings(
        bootstrap_servers=pick(getattr(args, "bootstrap_servers", None), ENV_BOOTSTRAP_SERVERS, DEFAULT_BOOTSTRAP_SERVERS),
        schema_registry_url=pick(getattr(args, "schema_registry_url", None), ENV_SCHEMA_REGISTRY_URL, DEFAULT_SCHEMA_REGISTRY_URL).rstrip("/"),
        topic=pick(getattr(args, "topic", None), ENV_TOPIC, DEFAULT_TOPIC),
    )


def read_schema_text(version_or_path: str) -> str:
    """Returns the Avro schema text for "v1", "v2" or a path to an .avsc file."""
    path = SCHEMA_FILES.get(version_or_path, Path(version_or_path))
    if not path.is_absolute() and not path.exists():
        path = REPO_ROOT / path
    return path.read_text(encoding="utf-8")
