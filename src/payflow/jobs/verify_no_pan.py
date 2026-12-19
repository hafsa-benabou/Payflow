"""Verifiable proof that no card number (PAN) reached the lake.

Exit code: 0 = OK, 1 = a PAN was found (or the token is inconsistent),
           2 = the detector is broken or the check could not run.

1. Positive controls: each detector must find a PAN planted in a synthetic row,
   otherwise a "0 found" would prove nothing (exit 2). The planted PAN is always the
   public test number 4111111111111111; for the ground-truth search it is added to a
   COPY of the real PAN set, so no real PAN ever becomes a literal of a Spark plan.
2. Column names: no column (or nested field) named pan, card_pan, card_number,
   value or payload in the Delta tables of settings.TABLES (8 since step 4: the two
   quarantine tables included).
3. Luhn scan: every column of these tables turned into text (strings as they are,
   binary columns decoded as UTF-8, arrays and other types cast to string); digit
   runs of 13 to 19 digits that do not touch a letter or a digit (a 64-char hex hash
   often contains 13+ digits in a row: 1 run in 10 would pass Luhn by chance)
   -> Luhn-valid count = 0.
4. Ground truth: the topic is read in batch and the PANs are decoded IN MEMORY only
   (collected into the driver, never written, no shuffle). No value of the tables,
   of the _delta_log files (JSON commits with min/max statistics, checkpoints) or of
   the streaming checkpoint contains one of them, even written with spaces or dashes.
5. Token: on 1,000 records, sha256(salt + PAN from Kafka) == pan_token in Bronze,
   and one PAN always gives one token (and one token one PAN).
6. Report without sensitive data (counts, 3 pan_masked), printed and written to
   docs/preuves/etape4_verify_no_pan.txt (the step 3 report stays as it was).
"""

from __future__ import annotations

import random
import sys
from datetime import datetime, timezone

from payflow.common import settings
from payflow.common.avro_decode import decode_kafka_values
from payflow.common.lake import glob_exists, is_delta_table
from payflow.common.pii import digits_only, luhn_valid_sql, pan_token
from payflow.common.schema_registry import SchemaRegistry
from payflow.common.spark_session import create_spark, log

EXIT_OK, EXIT_PAN_FOUND, EXIT_BROKEN = 0, 1, 2
LUHN_RUN = r"(?<![0-9A-Za-z])[0-9]{13,19}(?![0-9A-Za-z])"
LONG_RUN = r"[0-9]{13,}"
CONTROL_PAN = "4111111111111111"  # public test number (Visa), Luhn-valid
TOKEN_SAMPLE = 1000
REPORT_FILE = settings.PROOFS_DIR / "etape4_verify_no_pan.txt"


class Report:
    def __init__(self) -> None:
        self.lines: list[str] = []

    def add(self, line: str = "") -> None:
        self.lines.append(line)
        log(line)

    def write(self) -> None:
        settings.PROOFS_DIR.mkdir(parents=True, exist_ok=True)
        REPORT_FILE.write_text("\n".join(self.lines) + "\n", encoding="ascii", errors="replace")


def as_text(frame):
    """One string per row: every column turned into text, joined with ' | '.
    Binary columns are DECODED as UTF-8 (a PAN written as bytes becomes visible);
    no table stores the raw Kafka message today, the rule protects the future."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import BinaryType

    def text(field):
        column = F.col(f"`{field.name}`")
        return F.decode(column, "UTF-8") if isinstance(field.dataType, BinaryType) else column.cast("string")

    return frame.select(F.concat_ws(" | ", *[text(f) for f in frame.schema.fields]).alias("text"))


def luhn_hits(text_frame) -> tuple[int, int]:
    """(candidate runs, Luhn-valid runs) in a one-column 'text' frame."""
    from pyspark.sql import functions as F

    runs = text_frame.select(F.explode(F.regexp_extract_all("text", F.lit(LUHN_RUN), F.lit(0))).alias("run"))
    row = runs.agg(
        F.count(F.lit(1)).alias("candidates"),
        F.sum(F.expr(luhn_valid_sql("run")).cast("int")).alias("luhn"),
    ).collect()[0]
    return int(row["candidates"]), int(row["luhn"] or 0)


def ground_truth_hits(text_frame, pans: set[str], lengths: set[int]) -> tuple[int, int]:
    """(windows checked, windows equal to a real PAN). Separators (space, dash) are
    removed first; every window of each PAN length is compared on the DRIVER with
    the in-memory PAN set: the PANs never enter a Spark plan or a file."""
    from pyspark.sql import functions as F

    runs = (text_frame.select(F.regexp_replace("text", "[ -]", "").alias("text"))
            .select(F.explode(F.regexp_extract_all("text", F.lit(LONG_RUN), F.lit(0))).alias("run")))
    windows = None
    for size in sorted(lengths):
        part = (runs.where(F.length("run") >= size)
                .select(F.explode(F.expr(f"transform(sequence(1, length(run) - {size} + 1), p -> substring(run, p, {size}))"))
                        .alias("window")))
        windows = part if windows is None else windows.unionByName(part)
    if windows is None:
        return 0, 0
    distinct_windows = [r["window"] for r in windows.distinct().collect()]
    return len(distinct_windows), sum(1 for w in distinct_windows if w in pans)


def forbidden_names(schema, prefix: str = "") -> list[str]:
    """Forbidden column or nested field names, recursively."""
    from pyspark.sql.types import ArrayType, StructType

    found = []
    for field in schema.fields:
        name = f"{prefix}{field.name}"
        if field.name.lower() in settings.FORBIDDEN_COLUMNS:
            found.append(name)
        dtype = field.dataType.elementType if isinstance(field.dataType, ArrayType) else field.dataType
        if isinstance(dtype, StructType):
            found += forbidden_names(dtype, f"{name}.")
    return found


def lake_log_frames(spark, name: str, path: str):
    """Text frames of the _delta_log of a table: text files (JSON commits with their
    min/max statistics, .crc checksums, _last_checkpoint) and parquet checkpoints."""
    from pyspark.sql import functions as F

    frames = []
    text_files = f"{path}/_delta_log/{{*.json,*.crc,_last_checkpoint}}"
    if glob_exists(spark, text_files):
        frames.append((f"{name} _delta_log json/crc", spark.read.text(text_files).select(F.col("value").alias("text"))))
    if glob_exists(spark, f"{path}/_delta_log/*.checkpoint*.parquet"):
        checkpoint = spark.read.parquet(f"{path}/_delta_log/*.checkpoint*.parquet")
        frames.append((f"{name} _delta_log checkpoints",
                       checkpoint.select(F.to_json(F.struct(*checkpoint.columns)).alias("text"))))
    return frames


def run_checks(spark, salt: str, report: Report) -> int:
    from pyspark.sql import functions as F

    report.add("PayFlow - etape 4 - verification 'aucun PAN dans le lac' (quarantaine comprise)")
    report.add(f"generated : {datetime.now(timezone.utc):%Y-%m-%dT%H:%M:%SZ}")
    report.add("")
    verdict = EXIT_OK

    # ---- 1. positive controls -------------------------------------------------
    report.add("1. Positive controls (a detector that finds nothing must prove it can find something)")
    planted = spark.range(1).select(F.lit(f"txn 42 | card {CONTROL_PAN} | ok").alias("text"))
    hex_like = spark.range(1).select(F.lit(f"a{CONTROL_PAN}f").alias("text"))
    # Same number stored as BYTES in a binary column: proves that as_text decodes them.
    planted_bytes = spark.range(1).select(F.lit(bytearray(f"raw {CONTROL_PAN} end".encode("ascii"))).alias("raw"))
    _, found = luhn_hits(planted)
    _, ignored = luhn_hits(hex_like)
    _, found_bytes = luhn_hits(as_text(planted_bytes))
    report.add(f"   luhn scan, synthetic row containing {CONTROL_PAN}   : found {found} (expected 1)")
    report.add(f"   luhn scan, same digits inside a hex token 'a...f'  : found {ignored} (expected 0, boundary rule)")
    report.add(f"   luhn scan, same number in a BINARY column (decoded) : found {found_bytes} (expected 1)")
    if found != 1 or ignored != 0 or found_bytes != 1:
        report.add("   -> DETECTOR BROKEN")
        return EXIT_BROKEN

    # ---- ground truth from Kafka, in memory only ------------------------------
    registry = SchemaRegistry(settings.SCHEMA_REGISTRY_URL)
    latest = registry.latest(settings.VALUE_SUBJECT)
    kafka = (spark.read.format("kafka")
             .option("kafka.bootstrap.servers", settings.KAFKA_BOOTSTRAP)
             .option("subscribe", settings.TOPIC)
             .option("startingOffsets", "earliest").option("endingOffsets", "latest")
             .load())
    decoded, _ = decode_kafka_values(kafka, registry, latest.schema)
    truth_rows = (decoded.where(F.col("data").isNotNull())
                  .select("partition", "offset", F.col(f"data.{settings.PAN_FIELD}").alias("pan"))
                  .collect())
    by_record = {(r["partition"], r["offset"]): digits_only(r["pan"]) for r in truth_rows}
    pans = {pan for pan in by_record.values() if pan}
    lengths = {len(pan) for pan in pans}
    del truth_rows
    if not pans:
        report.add("   no PAN could be decoded from Kafka: the ground truth is empty -> nothing can be concluded")
        return EXIT_BROKEN

    # Ground-truth control: the public test number is added to a COPY of the real PAN
    # set (the real set stays untouched for the search of step 4), then searched with
    # the real mechanism in a planted row where it is written with a space and a dash.
    # Only this public number is a literal of the Spark plan: the real PANs are compared
    # on the driver only and never enter a plan.
    control_pans = set(pans)
    control_pans.add(CONTROL_PAN)
    control_lengths = lengths | {len(CONTROL_PAN)}
    spaced = f"{CONTROL_PAN[:4]} {CONTROL_PAN[4:8]}-{CONTROL_PAN[8:12]} {CONTROL_PAN[12:]}"
    planted_spaced = spark.range(1).select(F.lit(f"note: card {spaced} seen").alias("text"))
    _, spaced_found = ground_truth_hits(planted_spaced, control_pans, control_lengths)
    report.add(f"   ground truth, real PAN set + control, row with '{spaced}' : found {spaced_found} (expected 1)")
    if spaced_found != 1:
        report.add("   -> DETECTOR BROKEN")
        return EXIT_BROKEN
    report.add("")

    # ---- tables present ---------------------------------------------------------
    tables = {}
    for name, path in settings.TABLES.items():
        if not is_delta_table(spark, path):
            report.add(f"table missing: {name} ({path}) -> run .\\pf.ps1 pipeline (or quarantine-backfill) first")
            return EXIT_BROKEN
        tables[name] = (path, spark.read.format("delta").load(path))

    # ---- 2. column names --------------------------------------------------------
    report.add(f"2. Column names (forbidden: {', '.join(sorted(settings.FORBIDDEN_COLUMNS))}, nested fields included)")
    for name, (_, frame) in tables.items():
        bad = forbidden_names(frame.schema)
        report.add(f"   {name:<30} {len(frame.columns):>3} columns, forbidden: {', '.join(bad) if bad else 'none'}")
        if bad:
            verdict = EXIT_PAN_FOUND
    report.add("")

    # ---- 3. Luhn scan -----------------------------------------------------------
    report.add("3. Luhn scan of every column cast to string (runs of 13-19 digits not touching a letter or digit)")
    report.add(f"   {'table':<30} {'rows':>7} {'candidates':>10} {'luhn_valid':>10}")
    for name, (_, frame) in tables.items():
        candidates, valid = luhn_hits(as_text(frame))
        report.add(f"   {name:<30} {frame.count():>7} {candidates:>10} {valid:>10}")
        if valid:
            verdict = EXIT_PAN_FOUND
    report.add("")

    # ---- 4. ground truth ----------------------------------------------------------
    report.add(f"4. Ground truth: {len(by_record)} Kafka messages decoded in memory, {len(pans)} distinct PANs "
               f"(lengths {sorted(lengths)}), separators removed before the search")
    report.add(f"   {'scope':<44} {'windows':>9} {'matches':>8}")
    scopes = [(name, as_text(frame)) for name, (_, frame) in tables.items()]
    for name, (path, _) in tables.items():
        scopes += lake_log_frames(spark, name, path)
    scopes.append(("bronze streaming checkpoint",
                   spark.read.option("recursiveFileLookup", "true").text(settings.BRONZE_CHECKPOINT)
                   .select(F.col("value").alias("text"))))
    for scope, text_frame in scopes:
        windows, matches = ground_truth_hits(text_frame, pans, lengths)
        report.add(f"   {scope:<44} {windows:>9} {matches:>8}")
        if matches:
            verdict = EXIT_PAN_FOUND
    report.add("")

    # ---- 5. token consistency -----------------------------------------------------
    bronze = tables["bronze.transactions"][1]
    tokens = {(r["kafka_partition"], r["kafka_offset"]): r["pan_token"]
              for r in bronze.where("decode_status = 'OK'").select("kafka_partition", "kafka_offset", "pan_token").collect()}
    common = sorted(set(tokens) & set(by_record))
    sample = random.Random(20261218).sample(common, min(TOKEN_SAMPLE, len(common)))
    equal = sum(1 for key in sample if pan_token(by_record[key], salt) == tokens[key])
    tokens_of_pan: dict[str, set[str]] = {}
    pans_of_token: dict[str, set[str]] = {}
    for key in common:
        tokens_of_pan.setdefault(by_record[key], set()).add(tokens[key])
        pans_of_token.setdefault(tokens[key], set()).add(by_record[key])
    unstable = sum(1 for values in tokens_of_pan.values() if len(values) > 1)
    collisions = sum(1 for values in pans_of_token.values() if len(values) > 1)
    share = 100.0 * equal / len(sample) if sample else 0.0
    report.add("5. Token consistency (salt from the environment, never printed)")
    report.add(f"   records in both Kafka and Bronze             : {len(common)}")
    report.add(f"   sample: sha256(salt + PAN from Kafka) == pan_token in Bronze : {equal}/{len(sample)} ({share:.2f} %)")
    report.add(f"   PANs with more than one token                 : {unstable} of {len(tokens_of_pan)}")
    report.add(f"   tokens shared by several PANs                 : {collisions} of {len(pans_of_token)}")
    if not sample or equal != len(sample) or unstable or collisions:
        verdict = max(verdict, EXIT_PAN_FOUND)
    report.add("")

    # ---- 6. examples ------------------------------------------------------------
    examples = [r["pan_masked"] for r in bronze.where("pan_masked IS NOT NULL").select("pan_masked").distinct().limit(3).collect()]
    report.add(f"6. Examples of pan_masked in Bronze: {', '.join(examples)}")
    return verdict


def main() -> None:
    spark, salt = create_spark("payflow-verify-no-pan")
    report = Report()
    try:
        verdict = run_checks(spark, salt, report)
    except Exception as exc:  # the check could not run: never conclude "no PAN"
        report.add(f"ERROR: verification could not run: {type(exc).__name__}: {str(exc).splitlines()[0] if str(exc) else ''}")
        verdict = EXIT_BROKEN
    labels = {EXIT_OK: "OK - no PAN in the lake", EXIT_PAN_FOUND: "FAILED - PAN found or token inconsistent",
              EXIT_BROKEN: "DETECTOR BROKEN or check impossible - nothing can be concluded"}
    report.add("")
    report.add(f"RESULT: exit code {verdict} = {labels[verdict]}")
    report.write()
    log(f"report written to docs/preuves/{REPORT_FILE.name}")
    spark.stop()
    sys.exit(verdict)


if __name__ == "__main__":
    main()
