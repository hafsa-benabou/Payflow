"""Delta tables read with delta-rs (the Rust implementation of Delta, no JVM).

Why delta-rs and not Spark: the quality jobs only READ a few columns of small
tables (65 000 rows); a pandas DataFrame built by delta-rs costs a few hundred MB,
a Spark driver more than 1 GB (step 3 measures). delta-rs reads the tables
written by Delta Spark 3.3.3 because they use the basic protocol (reader version
1, no deletion vectors, no column mapping): checked by `.\\pf.ps1 lake` and by
payflow.quality.probe.

Paths: the s3a:// paths of settings (Hadoop connector name) become s3:// URIs;
any other path (/tmp/... of the fault drill) is a local Delta table.
"""

from __future__ import annotations

import resource
import sys
from dataclasses import dataclass
from typing import Iterable

from payflow.common import settings


@dataclass
class TableRead:
    name: str
    uri: str
    version: int
    frame: object                 # pandas.DataFrame
    string_columns: tuple[str, ...]


def open_table(path: str, version: int | None = None):
    """DeltaTable at its latest version (or at `version`). MinIO credentials only for
    s3:// URIs; a local path needs none."""
    from deltalake import DeltaTable

    uri = settings.delta_rs_uri(path)
    options = settings.s3_storage_options() if uri.startswith("s3://") else None
    return DeltaTable(uri, version=version, storage_options=options)


def table_exists(path: str) -> bool:
    from deltalake.exceptions import TableNotFoundError

    try:
        open_table(path)
    except TableNotFoundError:
        return False
    return True


def field_type_name(field) -> str:
    """Delta type of a schema field as text ('string', 'long', 'decimal(12,2)', ...)."""
    dtype = field.type
    return str(getattr(dtype, "type", dtype)).lower()


def string_columns(table) -> tuple[str, ...]:
    """Names of the string columns of a DeltaTable (the columns a clear PAN could hide in)."""
    return tuple(f.name for f in table.schema().fields if field_type_name(f) == "string")


def read_table(name: str, path: str, columns: Iterable[str], *, with_strings: bool = False,
               version: int | None = None) -> TableRead:
    """Read ONLY the given columns (plus every string column if with_strings) into
    pandas. Columns missing from the table are an error (no silent gap)."""
    table = open_table(path, version)
    available = [f.name for f in table.schema().fields]
    wanted = list(dict.fromkeys(list(columns) + (list(string_columns(table)) if with_strings else [])))
    missing = [c for c in wanted if c not in available]
    if missing:
        raise KeyError(f"{name}: columns {missing} not found in {settings.delta_rs_uri(path)}")
    frame = table.to_pandas(columns=wanted)
    strings = tuple(c for c in string_columns(table) if c in wanted)
    return TableRead(name=name, uri=settings.delta_rs_uri(path), version=table.version(), frame=frame,
                     string_columns=strings)


def read_first_rows(path: str, rows: int, columns: list[str] | None = None):
    """First `rows` rows of a Delta table (all columns, or only `columns`) as a
    pyarrow Table, taken from a COMPLETE scan.

    Why not to_pyarrow_dataset().head(rows): head() stops the scan before its end,
    while Arrow's read-ahead threads (C++, calling back the Python file system of
    delta-rs) may still run; on 2026-12-19 the probe then crashed intermittently
    at interpreter exit (code 139, "terminate called without an active
    exception"). to_table() runs the scan to its end, like to_pandas() in
    read_table, which never crashed. Cost: the selected columns of the whole table
    are in memory while the slice is used (Silver: 65 330 rows, a few tens of MiB).
    The explicit chain is the one deltalake documents for to_pyarrow_table, minus
    its DeprecationWarning on the pyarrow engine.
    """
    table = open_table(path)
    return table.to_pyarrow_dataset().to_table(columns=columns).slice(0, rows)


def protocol_info(table) -> dict:
    """Reader/writer protocol and deletion-vector setting of a DeltaTable."""
    protocol = table.protocol()
    configuration = table.metadata().configuration or {}
    return {
        "min_reader_version": protocol.min_reader_version,
        "min_writer_version": protocol.min_writer_version,
        "reader_features": list(protocol.reader_features or []),
        "writer_features": list(protocol.writer_features or []),
        "deletion_vectors": configuration.get("delta.enableDeletionVectors", "not set (false)"),
    }


def peak_rss_mib() -> float:
    """Peak resident memory of this process (getrusage: KiB on Linux)."""
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def log_peak(job: str) -> float:
    peak = peak_rss_mib()
    print(f"{job}: peak memory of the process (getrusage ru_maxrss): {peak:.0f} MiB", flush=True)
    sys.stdout.flush()
    return peak
