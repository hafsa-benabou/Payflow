"""Reference data of the simulator: closed lists, cities, currencies, thresholds.

docs/modele_donnees.md is the source of truth for names, closed lists and the fraud and
anomaly types: this module mirrors it. Change both together.
"""

from __future__ import annotations

import math
from dataclasses import dataclass

# ---------------------------------------------------------------------------
# Cities and countries
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class City:
    name: str
    country: str  # ISO 3166-1 alpha-2
    latitude: float
    longitude: float


# The 8 Moroccan cities of the data model (unchanged) + 6 foreign cities added at step 2
# for customers living abroad and for geo-impossibility. Names with accents use \u escapes
# to keep this file ASCII: Fes, Laayoune and Dubai carry their accents in the data.
CITIES: tuple[City, ...] = (
    City("Casablanca", "MA", 33.5731, -7.5898),
    City("Rabat", "MA", 34.0209, -6.8416),
    City("Marrakech", "MA", 31.6295, -7.9811),
    City("F\u00e8s", "MA", 34.0181, -5.0078),
    City("Tanger", "MA", 35.7595, -5.8340),
    City("Agadir", "MA", 30.4278, -9.5981),
    City("Oujda", "MA", 34.6814, -1.9086),
    City("La\u00e2youne", "MA", 27.1253, -13.1625),
    City("Paris", "FR", 48.8566, 2.3522),
    City("Madrid", "ES", 40.4168, -3.7038),
    City("Bruxelles", "BE", 50.8503, 4.3517),
    City("Londres", "GB", 51.5074, -0.1278),
    City("New York", "US", 40.7128, -74.0060),
    City("Duba\u00ef", "AE", 25.2048, 55.2708),
)
CITY_INDEX = {city.name: index for index, city in enumerate(CITIES)}

# The currency always follows the country where the payment happens.
COUNTRY_CURRENCY = {"MA": "MAD", "FR": "EUR", "ES": "EUR", "BE": "EUR", "GB": "GBP", "US": "USD", "AE": "AED"}
VALID_COUNTRIES = frozenset(COUNTRY_CURRENCY)
VALID_CURRENCIES = frozenset(COUNTRY_CURRENCY.values())

# Approximate exchange rates to MAD, FIXED on purpose (simulation constants, not market
# data). Customer spending profiles are expressed in MAD and converted to the local
# currency when the payment happens abroad; step 5 must use the same table to compare
# amounts of one customer across currencies.
FX_TO_MAD = {"MAD": 1.0, "EUR": 10.8, "GBP": 12.6, "USD": 9.3, "AED": 2.5}

# Where customers live (Morocco is the majority) ...
RESIDENCE_COUNTRY_WEIGHTS = {"MA": 85, "FR": 5, "ES": 3, "BE": 2, "GB": 2, "US": 2, "AE": 1}
# ... and, inside Morocco, in which city.
MOROCCAN_CITY_WEIGHTS = {
    "Casablanca": 35, "Rabat": 15, "Marrakech": 12, "F\u00e8s": 12,
    "Tanger": 10, "Agadir": 8, "Oujda": 5, "La\u00e2youne": 3,
}

# Merchants per (city, MCC). At least 4 everywhere: a VELOCITY burst needs up to 8
# distinct online merchants (MCC 5732 + 4722) in the same city.
MERCHANTS_PER_MCC = {
    "Casablanca": 12, "Rabat": 8, "Marrakech": 8, "F\u00e8s": 6,
    "Tanger": 6, "Agadir": 5, "Oujda": 4, "La\u00e2youne": 4,
}
DEFAULT_MERCHANTS_PER_MCC = 4  # foreign cities

# ---------------------------------------------------------------------------
# Merchant categories, channels, statuses (closed lists of the data model)
# ---------------------------------------------------------------------------
CHANNELS = ("POS", "ECOM", "ATM")
PHYSICAL_CHANNELS = ("POS", "ATM")  # the geo-impossibility rule ignores ECOM
STATUSES = ("APPROVED", "DECLINED")


@dataclass(frozen=True)
class MerchantCategory:
    mcc: str
    label: str
    channels: tuple[str, ...]  # channels this kind of merchant accepts
    weight: int  # relative share in the normal flow


MERCHANT_CATEGORIES: tuple[MerchantCategory, ...] = (
    MerchantCategory("5411", "Grocery stores, supermarkets", ("POS",), 30),
    MerchantCategory("5812", "Restaurants", ("POS",), 22),
    MerchantCategory("5541", "Service stations", ("POS",), 14),
    MerchantCategory("5732", "Electronics stores", ("POS", "ECOM"), 10),
    MerchantCategory("4722", "Travel agencies", ("ECOM",), 6),
    MerchantCategory("6011", "Cash withdrawal", ("ATM",), 18),
)
CATEGORY_BY_MCC = {category.mcc: category for category in MERCHANT_CATEGORIES}

# ---------------------------------------------------------------------------
# Labels (ground truth)
# ---------------------------------------------------------------------------
FRAUD_TYPES = ("VELOCITY", "AMOUNT_OUTLIER", "GEO_IMPOSSIBLE")
ANOMALY_TYPES = (
    "NON_POSITIVE_AMOUNT",  # amount <= 0 ("Montant negatif ou nul")
    "INVALID_CURRENCY",
    "INVALID_COUNTRY",
    "MISSING_MERCHANT",  # merchant_id null ("Champ nul")
    "FUTURE_TIMESTAMP",
    "DUPLICATE",
    "LATE_EVENT",  # valid but late: must NOT be rejected in step 4
)
# "XYZ" (example of the data model) is not an ISO 4217 code. "XXX" is avoided on purpose:
# it IS a real ISO 4217 code ("no currency"). Lower case and country codes are classic slips.
INVALID_CURRENCY_VALUES = ("XYZ", "mad", "eur", "MA")
# "ZZ" is unassigned, "MAR" is alpha-3, the others are formatting slips.
INVALID_COUNTRY_VALUES = ("ZZ", "MAR", "ma", "Maroc")

# ---------------------------------------------------------------------------
# Business thresholds (aligned with the detection rules of the data model, step 5)
# ---------------------------------------------------------------------------
# Velocity rule: >= 5 transactions on the same card within 10 minutes.
VELOCITY_MIN_COUNT = 5
VELOCITY_WINDOW_SECONDS = 600
# Normal flow: at least 3 minutes between two payments of a customer, so that 5 payments
# always span 12 minutes or more (> 10 min window): no false velocity alert.
MIN_GAP_SECONDS = 180
# Injected bursts: 5 to 8 payments in less than 60 seconds.
VELOCITY_BURST_SIZE = (5, 8)
VELOCITY_BURST_MAX_SPAN_SECONDS = 60

# Geo rule: implied speed > 500 km/h between two consecutive POS/ATM payments.
NORMAL_MAX_SPEED_KMH = 500.0  # the normal flow always stays strictly below
TRAVEL_SPEED_KMH = 450.0  # planning speed of normal trips (margin for merchant spread)
GEO_FRAUD_MIN_SPEED_KMH = 900.0  # injected GEO_IMPOSSIBLE events are always above
GEO_MAX_GAP_SECONDS = 3600  # ... and less than one hour after the previous payment
GEO_MIN_DISTANCE_KM = 1500.0  # destination of a GEO_IMPOSSIBLE event: another, far country

# Amount rule: z-score > 3 for customers with at least 10 past transactions.
AMOUNT_NORMAL_MAX_SIGMA = 3.0  # normal amounts are capped at mean + 3 sigma (profile)
AMOUNT_OUTLIER_SIGMA = (6.0, 10.0)  # injected outliers: mean + 6 to 10 sigma
AMOUNT_HISTORY_MIN = 10
MIN_AMOUNT_MAD = 1.0

# Normal customers occasionally move to another city (if reachable in time).
TRAVEL_PROBABILITY = 0.03
NORMAL_APPROVAL_RATE = 0.95
FRAUD_APPROVAL_RATE = 0.85

# Anomaly shifts of event_time.
FUTURE_SHIFT_HOURS = (1, 24)
LATE_SHIFT_HOURS = (2, 6)

# ---------------------------------------------------------------------------
# Geography helpers
# ---------------------------------------------------------------------------
EARTH_RADIUS_KM = 6371.0


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance between two points, in km (haversine formula)."""
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    d_phi = phi2 - phi1
    d_lambda = math.radians(lon2 - lon1)
    a = math.sin(d_phi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2) ** 2
    return 2 * EARTH_RADIUS_KM * math.asin(math.sqrt(min(1.0, a)))


def speed_kmh(lat1: float, lon1: float, t1_ms: int, lat2: float, lon2: float, t2_ms: int) -> float:
    """Implied speed between two payments; infinite if they are simultaneous but apart."""
    distance = haversine_km(lat1, lon1, lat2, lon2)
    hours = abs(t2_ms - t1_ms) / 3_600_000
    if hours == 0:
        return math.inf if distance > 0 else 0.0
    return distance / hours
