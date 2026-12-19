"""Conservation law: the checks catch a lost key, a key counted twice, an
invented key, a null key and an orphan duplicate_of."""

from __future__ import annotations

import pandas as pd

from payflow.quality.conservation import check_conservation

S, R, D = "silver.transactions", "quarantine.transactions_rejected", "quarantine.transactions_duplicates"


def keys(*values):
    return pd.Series(list(values), dtype="object")


def verdicts(bronze, silver, rejected, duplicates, duplicate_of):
    result = check_conservation(keys(*bronze), {S: keys(*silver), R: keys(*rejected), D: keys(*duplicates)},
                                keys(*duplicate_of))
    return {v.name: v for v in result}


def failing(result):
    return {name for name, v in result.items() if not v.ok}


BRONZE = ("k1", "k2", "k3", "k4", "k5")


def test_balanced_lake_passes():
    result = verdicts(BRONZE, ["k1", "k2", "k3"], ["k4"], ["k5"], ["k1"])
    assert failing(result) == set()
    assert result["count"].count == 0


def test_missing_key_is_detected():
    result = verdicts(BRONZE, ["k1", "k2", "k3"], [], ["k5"], ["k1"])
    assert failing(result) == {"count", "missing_in_tables"}
    assert result["missing_in_tables"].sample == ["k4"]


def test_key_counted_twice_is_detected():
    result = verdicts(BRONZE, ["k1", "k2", "k3", "k4"], ["k4"], ["k5"], ["k1"])
    assert failing(result) == {"count", f"disjoint[{S},{R}]"}
    assert result[f"disjoint[{S},{R}]"].sample == ["k4"]


def test_key_twice_in_one_table_is_detected():
    result = verdicts(BRONZE, ["k1", "k2", "k3", "k3"], ["k4"], ["k5"], ["k1"])
    assert f"unique_key[{S}]" in failing(result)
    assert result[f"unique_key[{S}]"].sample == ["k3"]


def test_orphan_duplicate_of_is_detected():
    result = verdicts(BRONZE, ["k1", "k2", "k3"], ["k4"], ["k5"], ["k9"])
    assert failing(result) == {"duplicate_of_valid"}
    assert result["duplicate_of_valid"].sample == ["k9"]


def test_null_duplicate_of_is_an_orphan():
    result = verdicts(BRONZE, ["k1", "k2", "k3"], ["k4"], ["k5"], [None])
    assert failing(result) == {"duplicate_of_valid"}


def test_key_unknown_to_bronze_is_detected():
    result = verdicts(BRONZE, ["k1", "k2", "k3", "k6"], ["k4"], ["k5"], ["k1"])
    assert failing(result) == {"count", "unknown_in_bronze"}
    assert result["unknown_in_bronze"].sample == ["k6"]


def test_null_key_is_detected():
    result = verdicts(BRONZE, ["k1", "k2", "k3", None], ["k4"], ["k5"], ["k1"])
    assert f"no_null_key[{S}]" in failing(result)
