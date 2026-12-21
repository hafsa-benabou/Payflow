"""lake_io.exit_process: the end of every quality command (flush, then os._exit).

Both tests run it in a CHILD process: os._exit in the pytest process would end
pytest itself. This is also why pytest is not affected by exit_process: it is only
called from the `if __name__ == "__main__":` blocks, and no test runs a module
as __main__.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

from payflow.quality import lake_io

SRC_DIR = Path(lake_io.__file__).resolve().parents[2]   # .../src
TESTS_DIR = Path(__file__).resolve().parent             # quality_builders.py lives here

# atexit hooks a quality command may register, all skipped by os._exit, and why
# that is harmless (see lake_io.exit_process). Any other hook fails the test: it
# must be reviewed before trusting os._exit.
KNOWN_HOOKS = {
    "logging.shutdown": "flushes the log handlers: exit_process calls it itself",
    "weakref.finalize._exitfunc": "pending weakref finalizers (temporary files): the container is --rm",
    "concurrent.futures.thread._python_exit": "joins idle worker threads: main() is over",
    "concurrent.futures.process._python_exit": "joins idle worker processes: main() is over",
    "multiprocessing.util._exit_function": "stops child processes: none is started",
    # Registered by pyarrow.fs at import, but defined in the compiled module
    # pyarrow._s3fs: the name is the defining module's.
    "pyarrow._s3fs.ensure_s3_finalized": "pyarrow's own S3 client: unused, delta-rs has its own",
    "certifi.core.exit_cacert_ctx": "temporary cacert.pem: zipped installs only",
    "tqdm._monitor.TMonitor._atexit_signal": "tqdm monitor thread: progress bars are disabled",
    "deltalake._shutdown_tracing": "only after deltalake.init_tracing(), never called",
}

# Child script: record every atexit hook (atexit.register and threading's private
# equivalent, used by concurrent.futures) BEFORE any import, then do what the
# commands do without MinIO: import the five modules (and the two fraud commands of
# step 5 that run in this container), run a GX suite, write and read a local Delta
# table through lake_io and through the reader of fraud-eval.
SPY_SCRIPT = r"""
import atexit, json, sys, tempfile, threading

hooks = []

def name_of(func):
    return f"{getattr(func, '__module__', '?')}.{getattr(func, '__qualname__', repr(func))}"

def spy(register):
    def wrapper(func, *args, **kwargs):
        hooks.append(name_of(func))
        return register(func, *args, **kwargs)
    return wrapper

atexit.register = spy(atexit.register)
threading._register_atexit = spy(threading._register_atexit)

import pyarrow as pa
from deltalake import write_deltalake
from quality_builders import SILVER_TEXT, prepared_silver, silver_rows

from payflow.fraud import evaluate as fraud_evaluate, fault_drill as fraud_fault_drill
from payflow.quality import conservation, fault_drill, lake_io, probe, rates, run, suites
from payflow.quality.params import load_params

result = suites.run_suite(suites.silver_suite(prepared_silver(silver_rows(), "OK", None), load_params(), SILVER_TEXT))
assert result.results, "the suite ran no expectation"

path = tempfile.mkdtemp(prefix="payflow-exit-test-") + "/table"
write_deltalake(path, pa.table({"bronze_record_id": ["transactions-0-1", "transactions-0-2"], "city": ["Paris", "Lyon"]}))
assert len(lake_io.read_table("local", path, ["bronze_record_id", "city"]).frame) == 2
assert lake_io.read_first_rows(path, 1).num_rows == 1
assert len(fraud_evaluate.read_rows(path, ["bronze_record_id", "city"])[0]) == 2

print(json.dumps(sorted(set(hooks))))
# End like the commands do: a normal shutdown after a delta-rs read could hit the
# very crash exit_process avoids (code 139) and make this test flaky.
lake_io.exit_process(0)
"""


def run_child(code: str) -> subprocess.CompletedProcess:
    env = dict(os.environ)
    env["PYTHONPATH"] = os.pathsep.join([str(SRC_DIR), str(TESTS_DIR), env.get("PYTHONPATH", "")])
    return subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, env=env, timeout=300)


def test_exit_process_flushes_the_console_and_keeps_the_code():
    # Without the flush, os._exit would drop both texts: stdout is block-buffered on
    # a pipe, and stderr is line-buffered (no newline here).
    child = run_child("import sys\n"
                      "from payflow.quality import lake_io\n"
                      "print('last line', end='')\n"
                      "sys.stderr.write('last error')\n"
                      "lake_io.exit_process(3)\n"
                      "print('never printed')\n")
    assert child.returncode == 3
    assert child.stdout == "last line"
    assert child.stderr == "last error"


def test_atexit_hooks_skipped_by_exit_process_are_all_known():
    child = run_child(SPY_SCRIPT)
    assert child.returncode == 0, child.stderr[-2000:]
    hooks = set(json.loads(child.stdout.strip().splitlines()[-1]))
    unknown = hooks - set(KNOWN_HOOKS)
    assert not unknown, f"atexit hooks to review before trusting os._exit: {sorted(unknown)}"
