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

import os
import resource
import sys
from dataclasses import dataclass
from typing import Iterable, NoReturn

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


def exit_process(code: int) -> NoReturn:
    """End a quality command WITHOUT the shutdown of the Python interpreter: flush
    the console, then os._exit(code).

    Called only from the `if __name__ == "__main__":` block of probe, run,
    conservation, rates and fault_drill (`python -m payflow.quality.<module>`, as
    pf.ps1 and the Makefile run them). pytest never gets there: no test runs a
    module as __main__, and tests/quality/test_quality_exit.py calls this function
    in a child process only.

    Why: on 2026-12-19 quality-probe ended 2 times out of 3 with code 139 and
    "terminate called without an active exception" AFTER main() had returned and
    printed "RESULT: OK", i.e. during the interpreter shutdown; reading tables to
    their end instead of head() did not help. Probable cause (not proven): a native
    Arrow thread, which calls the Python file system of delta-rs
    (pyarrow.fs.PyFileSystem) and so takes the GIL, asks for it while Python 3.11
    is finalizing; Python ends such a thread with pthread_exit, and its unwinding
    through a noexcept C++ frame calls std::terminate. os._exit ends the process at
    once: no finalization, so no thread can be caught in it.

    What is skipped, and why it is safe (checked on the image on 2026-12-19):
    - every output is complete before this call: reports and proofs are written by
      Path.write_text (file closed on return), the console is flushed below;
    - logging.shutdown, the only atexit hook that can still write something (log
      handlers), is called below;
    - the other hooks only release what the end of the process releases anyway:
      weakref finalizers (temporary files, in a --rm container), joins of
      concurrent.futures / multiprocessing workers (main() is over, the work is
      done), pyarrow's S3 finalizer (pyarrow's own S3 client, unused: delta-rs has
      its own), certifi's temporary cacert.pem (zipped installs only), tqdm's
      monitor thread (progress bars are disabled). deltalake registers one only
      after deltalake.init_tracing(), never called here.
    test_quality_exit.py fails if a run registers any other hook.

    Limit: an exception that escapes main() still goes through the normal shutdown
    (traceback, then code 1, or 139 if the crash happens there).
    """
    if "logging" in sys.modules:
        import logging

        logging.shutdown()  # what its atexit hook would do: flush and close the log handlers
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.flush()  # a pipe (docker run -T) is block-buffered: os._exit would drop the rest
        except (OSError, ValueError):  # broken pipe or closed stream: nothing more can be written
            pass
    os._exit(int(code))
