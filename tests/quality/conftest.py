"""Fixtures of the quality tests (quality container only: .\\pf.ps1 quality-test).
The frames themselves are built by quality_builders.py."""

from __future__ import annotations

import pytest

from payflow.quality.params import load_params


@pytest.fixture(scope="session")
def params():
    """Parameters read from the real config/silver_rules.yaml (mounted read-only)."""
    return load_params()
