"""Great-circle distance and implied speed (GEO_IMPOSSIBLE rule).

Same formula as generator/reference_data.haversine_km (Earth radius 6371 km): the
generator plans its trips with it, so the engine measures what the generator built.
The generator package is not mounted in the Spark container, hence this copy;
tests/fraud/test_fraud_config.py checks that both give the same distances.
"""

from __future__ import annotations

import math

EARTH_RADIUS_KM = 6371.0
US_PER_HOUR = 3_600_000_000


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance between two points, in km (haversine formula)."""
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    d_phi = phi2 - phi1
    d_lambda = math.radians(lon2 - lon1)
    a = math.sin(d_phi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(min(1.0, a)))


def implied_speed_kmh(distance_km: float, t1_us: int, t2_us: int, min_delta_us: int) -> float:
    """distance / max(|t2 - t1|, min_delta): |dt| so that a late event (event_time in
    the past) is compared at its real distance in time; the floor turns two payments
    at the same instant into a finite (huge) speed instead of a division by zero."""
    delta_us = max(abs(t2_us - t1_us), min_delta_us)
    return distance_km / (delta_us / US_PER_HOUR)
