"""Great Expectations suites of PayFlow (GX Core 1.x API only), defined in Python.

Three suites, one per table checked:
    silver_transactions     s3a://silver/transactions
    quarantine_rejected     s3a://quarantine/transactions_rejected (two parts: the
                            rows, and one row per rejection reason)
    quarantine_duplicates   s3a://quarantine/transactions_duplicates

Why Python and an EPHEMERAL context (gx.get_context(mode="ephemeral")): the
parameters come from config/silver_rules.yaml at every run, so a versioned gx/
folder (JSON suites) would be a second copy of the rules that drifts. Nothing is
written by GX itself; run.py writes the results.

Every expectation carries meta = {name, severity, sensitive}:
    name       stable identifier used in the reports and in the tests
               ("silver.amount_range", "silver.no_clear_pan[city]", ...)
    severity   "critical" (a failure blocks the pipeline: gold is not run) or
               "warning" (reported only). Kept in meta, not in the GX severity
               field: meta exists in every 1.x version.
    sensitive  the failing values could be a clear PAN: they are never printed nor
               written (only their count).

Regular expressions: GX runs them with pandas .str.contains; with pandas 3 the
text columns are Arrow strings, whose regex engine (RE2) has no look-around. The
patterns below are therefore written without look-around, and they mean exactly
what the look-around pattern of verify_no_pan means.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Iterable

import pandas as pd

from payflow.quality.params import QualityParams

CRITICAL = "critical"
WARNING = "warning"

# A run of 13 to 19 digits that does not touch another digit or a letter: the
# length of a card number (ISO/IEC 7812). verify_no_pan writes it with look-around:
#   (?<![0-9A-Za-z])[0-9]{13,19}(?![0-9A-Za-z])
# Bounding by letters too keeps the hex tokens (pan_token, sha256) out: a run of
# digits inside "a1f...e9" touches letters. A plain \d{13,19} would flag them.
# No look-around here: pandas 3 strings are Arrow strings, matched by RE2, which
# has none. The groups are NON-capturing (?:...): the match is the same, but
# pandas str.contains (used by GX) warns "has match groups" on every capturing
# pattern; test_no_clear_pan_regex_* pins the meaning and the absence of warning.
NO_CLEAR_PAN_REGEX = r"(?:^|[^0-9A-Za-z])[0-9]{13,19}(?:[^0-9A-Za-z]|$)"
# PAN masked 6+4 (pii.mask_pan): 6 digits (BIN), at least one '*', 4 digits.
PAN_MASKED_REGEX = r"^[0-9]{6}\*+[0-9]{4}$"
# At least one non-blank character (MERCHANT_MISSING also rejects '' and '   ').
NOT_BLANK_REGEX = r"\S"

# Silver columns that may never be null: the key, the time columns and every
# column a Silver rule or the Gold aggregates rely on.
SILVER_NOT_NULL = (
    "transaction_id", "bronze_record_id", "event_time", "event_date", "kafka_timestamp", "ingestion_timestamp",
    "customer_id", "merchant_id", "pan_masked", "pan_token", "amount", "currency", "country", "channel", "status",
)
# Columns read from silver/transactions (the string columns are added by lake_io).
SILVER_READ = SILVER_NOT_NULL
REJECTED_READ = ("bronze_record_id", "kafka_topic", "kafka_partition", "kafka_offset", "decode_status",
                 "rejection_reasons", "rejection_stage", "pan_masked")
DUPLICATES_READ = ("bronze_record_id", "transaction_id", "duplicate_of", "reason", "pan_masked")


@dataclass
class Check:
    name: str
    severity: str
    expectation: Any
    sensitive: bool = False


@dataclass
class SuitePart:
    """One GX ExpectationSuite run on one DataFrame."""
    gx_name: str
    frame: pd.DataFrame
    checks: list[Check]


@dataclass
class SuiteSpec:
    name: str
    parts: list[SuitePart]
    table_version: int | None = None
    table_uri: str = ""


@dataclass
class CheckResult:
    suite: str
    name: str
    expectation_type: str
    severity: str
    success: bool
    element_count: int | None
    unexpected_count: int | None
    unexpected_percent: float | None
    observed_value: Any
    sample: list | None          # sanitized partial unexpected list (None if sensitive)
    error: str | None            # exception raised by GX, sanitized

    @property
    def blocking(self) -> bool:
        return self.severity == CRITICAL and not self.success


# ---------------------------------------------------------------------------
# Redaction of every text that leaves the process (console, JSON reports)
# ---------------------------------------------------------------------------
# 13 to 19 digits, optionally separated by spaces or dashes ("4111 1111 1111 1111").
# Broader than NO_CLEAR_PAN_REGEX on purpose: a report must never carry a card number,
# even a badly formatted one. It may also hide other long numbers (epoch in ms).
_PAN_LIKE = re.compile(r"(?<![0-9])(?:[0-9][ -]?){12,18}[0-9](?![0-9])")
REDACTED = "[REDACTED]"
SENSITIVE_RESULT_KEYS = ("partial_unexpected_list", "partial_unexpected_counts", "unexpected_list",
                         "unexpected_index_query", "partial_unexpected_index_list", "unexpected_index_list")


def redact(value: Any) -> Any:
    """Copy of value (JSON-like structure) with every PAN-like digit run replaced."""
    if isinstance(value, str):
        return _PAN_LIKE.sub(REDACTED, value)
    if isinstance(value, dict):
        return {str(k): redact(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [redact(v) for v in value]
    if value is None or isinstance(value, (bool, int, float)):
        return value
    return redact(str(value))


# ---------------------------------------------------------------------------
# Check builders
# ---------------------------------------------------------------------------
def _meta(name: str, severity: str, sensitive: bool) -> dict:
    return {"name": name, "severity": severity, "sensitive": sensitive}


def _check(name: str, expectation_class, *, severity: str = CRITICAL, sensitive: bool = False, **kwargs) -> Check:
    return Check(name=name, severity=severity, sensitive=sensitive,
                 expectation=expectation_class(meta=_meta(name, severity, sensitive), **kwargs))


def _no_clear_pan_checks(prefix: str, text_columns: Iterable[str]) -> list[Check]:
    import great_expectations.expectations as gxe

    return [_check(f"{prefix}.no_clear_pan[{column}]", gxe.ExpectColumnValuesToNotMatchRegex, sensitive=True,
                   column=column, regex=NO_CLEAR_PAN_REGEX)
            for column in text_columns]


def silver_checks(params: QualityParams, text_columns: Iterable[str]) -> list[Check]:
    import great_expectations.expectations as gxe

    checks = [_check(f"silver.not_null[{c}]", gxe.ExpectColumnValuesToNotBeNull, column=c) for c in SILVER_NOT_NULL]
    checks += [
        _check("silver.unique[transaction_id]", gxe.ExpectColumnValuesToBeUnique, column="transaction_id"),
        # Composite Bronze key (topic, partition, offset), split from bronze_record_id.
        _check("silver.unique[bronze_key]", gxe.ExpectCompoundColumnsToBeUnique,
               column_list=["key_topic", "key_partition", "key_offset"]),
        # Silver rule: amount > min_exclusive (strict). Upper bound: plausibility
        # ceiling of the quality section of the YAML (not a Silver rule).
        _check("silver.amount_range", gxe.ExpectColumnValuesToBeBetween, column="amount_num",
               min_value=params.amount_min_exclusive, strict_min=True, max_value=params.amount_max),
        _check("silver.in_set[currency]", gxe.ExpectColumnValuesToBeInSet, column="currency",
               value_set=list(params.currencies)),
        _check("silver.in_set[country]", gxe.ExpectColumnValuesToBeInSet, column="country",
               value_set=list(params.countries)),
        _check("silver.in_set[channel]", gxe.ExpectColumnValuesToBeInSet, column="channel",
               value_set=list(params.channels)),
        _check("silver.in_set[status]", gxe.ExpectColumnValuesToBeInSet, column="status",
               value_set=list(params.statuses)),
        _check("silver.merchant_not_blank", gxe.ExpectColumnValuesToMatchRegex, column="merchant_id",
               regex=NOT_BLANK_REGEX),
        _check("silver.pan_masked_format", gxe.ExpectColumnValuesToMatchRegex, column="pan_masked",
               regex=PAN_MASKED_REGEX, sensitive=True),
        # event_time - kafka_timestamp <= tolerance (same rule as EVENT_TIME_IN_FUTURE).
        _check("silver.future_delta_s", gxe.ExpectColumnValuesToBeBetween, column="future_delta_s",
               max_value=params.future_tolerance_s),
        # decode_status READ from Bronze for the same key: only decoded messages in Silver.
        _check("silver.decode_status_ok", gxe.ExpectColumnValuesToBeInSet, column="decode_status",
               value_set=["OK"]),
        _check("silver.row_count", gxe.ExpectTableRowCountToBeBetween, severity=WARNING, min_value=1),
    ]
    return checks + _no_clear_pan_checks("silver", text_columns)


def rejected_checks(text_columns: Iterable[str]) -> list[Check]:
    import great_expectations.expectations as gxe

    key = ("bronze_record_id", "kafka_topic", "kafka_partition", "kafka_offset")
    checks = [_check(f"quarantine_rejected.not_null[{c}]", gxe.ExpectColumnValuesToNotBeNull, column=c) for c in key]
    checks += [
        _check("quarantine_rejected.unique[bronze_record_id]", gxe.ExpectColumnValuesToBeUnique,
               column="bronze_record_id"),
        _check("quarantine_rejected.reasons_len", gxe.ExpectColumnValuesToBeBetween, column="reasons_len",
               min_value=1),
        _check("quarantine_rejected.decode_consistent", gxe.ExpectColumnValuesToBeInSet,
               column="decode_consistent", value_set=[True]),
        _check("quarantine_rejected.rejection_stage", gxe.ExpectColumnValuesToBeInSet, column="rejection_stage",
               value_set=["SILVER_RULES"]),
        _check("quarantine_rejected.pan_masked_format", gxe.ExpectColumnValuesToMatchRegex, column="pan_masked",
               regex=PAN_MASKED_REGEX, sensitive=True),
    ]
    columns = list(dict.fromkeys([*text_columns, "reasons_text"]))
    return checks + _no_clear_pan_checks("quarantine_rejected", columns)


def reason_checks(params: QualityParams) -> list[Check]:
    import great_expectations.expectations as gxe

    return [_check("quarantine_rejected.reason_in_codes", gxe.ExpectColumnValuesToBeInSet, column="reason",
                   value_set=list(params.rejection_codes))]


def duplicate_checks(text_columns: Iterable[str]) -> list[Check]:
    import great_expectations.expectations as gxe

    checks = [_check(f"quarantine_duplicates.not_null[{c}]", gxe.ExpectColumnValuesToNotBeNull, column=c)
              for c in ("bronze_record_id", "transaction_id", "duplicate_of")]
    checks += [
        _check("quarantine_duplicates.unique[bronze_record_id]", gxe.ExpectColumnValuesToBeUnique,
               column="bronze_record_id"),
        _check("quarantine_duplicates.reason", gxe.ExpectColumnValuesToBeInSet, column="reason",
               value_set=["DUPLICATE"]),
        _check("quarantine_duplicates.pan_masked_format", gxe.ExpectColumnValuesToMatchRegex, column="pan_masked",
               regex=PAN_MASKED_REGEX, sensitive=True),
    ]
    return checks + _no_clear_pan_checks("quarantine_duplicates", text_columns)


# ---------------------------------------------------------------------------
# Suite specs (prepared frames + checks)
# ---------------------------------------------------------------------------
def silver_suite(frame: pd.DataFrame, params: QualityParams, text_columns: Iterable[str]) -> SuiteSpec:
    return SuiteSpec("silver_transactions", [SuitePart("silver_transactions", frame, silver_checks(params, text_columns))])


def rejected_suite(frame: pd.DataFrame, reasons: pd.DataFrame, params: QualityParams,
                   text_columns: Iterable[str]) -> SuiteSpec:
    return SuiteSpec("quarantine_rejected", [
        SuitePart("quarantine_rejected", frame, rejected_checks(text_columns)),
        SuitePart("quarantine_rejected_reasons", reasons, reason_checks(params)),
    ])


def duplicates_suite(frame: pd.DataFrame, text_columns: Iterable[str]) -> SuiteSpec:
    return SuiteSpec("quarantine_duplicates",
                     [SuitePart("quarantine_duplicates", frame, duplicate_checks(text_columns))])


# ---------------------------------------------------------------------------
# Execution
# ---------------------------------------------------------------------------
def new_context():
    """Ephemeral GX context (in memory, nothing written) without progress bars:
    tqdm bars are not ASCII and would flood the logs."""
    import great_expectations as gx

    context = gx.get_context(mode="ephemeral")
    try:
        from great_expectations.data_context.types.base import ProgressBarsConfig

        context.variables.progress_bars = ProgressBarsConfig(globally=False, metric_calculations=False)
    except Exception as error:  # cosmetic only: the validation itself does not depend on it
        print(f"note: could not disable the GX progress bars ({type(error).__name__})")
    return context


@dataclass
class SuiteRun:
    spec: SuiteSpec
    results: list[CheckResult] = field(default_factory=list)
    raw: list[dict] = field(default_factory=list)  # sanitized GX JSON of each part


def _sanitized_raw(raw: dict, sensitive_names: set[str]) -> dict:
    for item in raw.get("results", []):
        meta = (item.get("expectation_config") or {}).get("meta") or {}
        if meta.get("name") in sensitive_names:
            for key in SENSITIVE_RESULT_KEYS:
                (item.get("result") or {}).pop(key, None)
    return redact(raw)


def run_suite(spec: SuiteSpec, context=None) -> SuiteRun:
    """Run every part of the suite through a ValidationDefinition (GX 1.x) and map
    each expectation result back to its Check by meta['name']."""
    import great_expectations as gx

    context = context or new_context()
    run = SuiteRun(spec)
    for part in spec.parts:
        source = context.data_sources.add_pandas(name=f"payflow_{part.gx_name}")
        asset = source.add_dataframe_asset(name=part.gx_name)
        batch_definition = asset.add_batch_definition_whole_dataframe(name=f"{part.gx_name}_whole")
        suite = context.suites.add(gx.ExpectationSuite(name=part.gx_name))
        for check in part.checks:
            suite.add_expectation(check.expectation)
        validation = context.validation_definitions.add(
            gx.ValidationDefinition(name=f"{part.gx_name}_validation", data=batch_definition, suite=suite))
        # SUMMARY: counts plus a partial list of failing values (dropped for the
        # sensitive checks); COMPLETE would copy every failing value.
        outcome = validation.run(batch_parameters={"dataframe": part.frame}, result_format="SUMMARY")

        by_name = {check.name: check for check in part.checks}
        seen = set()
        for item in outcome.results:
            meta = item.expectation_config.meta or {}
            check = by_name[meta["name"]]
            seen.add(check.name)
            result = item.result or {}
            exception = item.exception_info or {}
            raised = bool(exception.get("raised_exception")) if isinstance(exception, dict) else False
            run.results.append(CheckResult(
                suite=spec.name, name=check.name, expectation_type=item.expectation_config.type,
                severity=check.severity, success=bool(item.success) and not raised,
                element_count=result.get("element_count"), unexpected_count=result.get("unexpected_count"),
                unexpected_percent=result.get("unexpected_percent"),
                observed_value=redact(result.get("observed_value")),
                sample=None if check.sensitive else redact(result.get("partial_unexpected_list")),
                error=redact(exception.get("exception_message")) if raised else None,
            ))
        missing = set(by_name) - seen
        if missing:  # an expectation GX did not run is a failure, never a silent pass
            for name in sorted(missing):
                check = by_name[name]
                run.results.append(CheckResult(spec.name, name, type(check.expectation).__name__, check.severity,
                                               False, None, None, None, None, None, "not evaluated by GX"))
        sensitive = {c.name for c in part.checks if c.sensitive}
        run.raw.append(_sanitized_raw(outcome.to_json_dict(), sensitive))
    return run


def exceptions_of(result: CheckResult) -> int:
    """Number of failing rows (1 for a failed table-level check without a row count)."""
    if result.unexpected_count is not None:
        return int(result.unexpected_count)
    return 0 if result.success else 1
