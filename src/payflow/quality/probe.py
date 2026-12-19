"""`.\\pf.ps1 quality-probe`: can delta-rs read the tables written by Delta Spark?

Decides option A (delta-rs + GX in the light quality container) vs option B (GX
inside the Spark container, toPandas). For every table of settings.TABLES:
version, protocol (reader/writer versions and features), deletion vectors; then a
real read of the columns the suites use, the pandas dtypes they get, and the
amount range of Silver (to check quality.amount_max of the YAML). Read only.
"""

from __future__ import annotations

import time

from payflow.common import settings
from payflow.quality import lake_io
from payflow.quality.suites import SILVER_READ


def main() -> int:
    t0 = time.monotonic()
    import deltalake
    import pandas as pd
    import pyarrow as pa

    print(f"PayFlow - etape 4 - sonde delta-rs (deltalake {deltalake.__version__}, pyarrow {pa.__version__}, "
          f"pandas {pd.__version__})")
    failures = 0
    for name, path in settings.TABLES.items():
        try:
            table = lake_io.open_table(path)
        except Exception as error:  # missing table or unsupported protocol: reported, not fatal
            print(f"  {name:<36} NOT READABLE: {type(error).__name__}: {str(error)[:160]}")
            failures += name in ("bronze.transactions", "silver.transactions")
            continue
        info = lake_io.protocol_info(table)
        print(f"  {name:<36} v{table.version():<4} reader {info['min_reader_version']} writer "
              f"{info['min_writer_version']} | reader features {info['reader_features'] or '-'} | writer features "
              f"{info['writer_features'] or '-'} | deletion vectors: {info['deletion_vectors']}")

    print("Real read of the Silver columns used by the suites:")
    silver = lake_io.read_table("silver.transactions", settings.SILVER_TRANSACTIONS, SILVER_READ, with_strings=True)
    frame = silver.frame
    print(f"  rows {len(frame)} | columns {len(frame.columns)} | pandas memory "
          f"{frame.memory_usage(deep=True).sum() / 2**20:.1f} MiB")
    for column, dtype in frame.dtypes.items():
        print(f"    {column:<24} {dtype}")
    amounts = frame["amount"].dropna().map(float)
    print(f"  amount: min {amounts.min():.2f} | max {amounts.max():.2f} | "
          f"rows above 10 000: {(amounts > 10_000).sum()} | above 100 000: {(amounts > 100_000).sum()}")
    print(f"  string columns (scanned for a clear PAN): {', '.join(silver.string_columns)}")

    print("Bronze read (key + decode_status):")
    bronze = lake_io.read_table("bronze.transactions", settings.BRONZE_TRANSACTIONS,
                                ["kafka_topic", "kafka_partition", "kafka_offset", "decode_status", "kafka_key"])
    by_status = bronze.frame["decode_status"].value_counts().to_dict()
    poison = int((bronze.frame["kafka_key"] == "poison").sum())
    print(f"  rows {len(bronze.frame)} | by decode_status {by_status} | kafka_key 'poison': {poison}")

    # Same read path as the fault drill (complete scan, then slice), limited to the
    # key and the two columns the drill alters: enough to prove the path works.
    first = lake_io.read_first_rows(settings.SILVER_TRANSACTIONS, 5, columns=["bronze_record_id", "amount", "city"])
    print(f"complete scan then slice (used by the fault drill): {first.num_rows} rows, {first.num_columns} columns")
    lake_io.log_peak("quality-probe")
    print(f"duration: {time.monotonic() - t0:.1f} s")
    print("RESULT: OK - delta-rs reads Bronze and Silver" if not failures
          else "RESULT: FAILED - delta-rs cannot read Bronze or Silver (option B)")
    return 0 if not failures else 1


if __name__ == "__main__":
    # Flush, then os._exit (no interpreter shutdown): see lake_io.exit_process
    # (code 139 during the interpreter shutdown, 2026-12-19).
    from payflow.quality.lake_io import exit_process

    exit_process(main())
