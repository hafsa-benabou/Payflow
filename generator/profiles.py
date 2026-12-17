"""Pre-generated pools of customers and merchants: the simulated "world".

Built ONCE at start-up; nothing here runs per event (Faker is only used to name the
merchants, a few hundred calls). The world depends only on WORLD_SEED, not on the --seed
of a run: customer C000042 always lives in the same city, with the same card and the same
spending profile, run after run. Later steps rely on it (hashed PAN in Bronze, customer
history in the fraud engine). --seed only drives the sequence of events.

Customers are generated sequentially from one random stream, so the first N customers are
identical whatever the pool size: a run at 1000 tx/s (300 000 customers) contains the
5000 customers of a run at 10 tx/s, unchanged.
"""

from __future__ import annotations

import hashlib
import math
import random
from array import array
from dataclasses import dataclass
from itertools import accumulate

from faker import Faker

from generator import reference_data as ref
from generator.pan import TEST_BIN_PREFIXES, synthetic_pan

WORLD_SEED = 20261217

MIN_POOL_SIZE = 5000
POOL_SECONDS_PER_RATE = 300
MAX_POOL_SIZE = 999_999  # customer_id = C + 6 digits


def default_pool_size(rate: float) -> int:
    """max(5000, rate x 300) customers.

    With this size an average customer pays about every 300 s, well above the 180 s minimum
    gap: the normal flow always finds customers allowed to pay, at any rate.
    """
    return min(MAX_POOL_SIZE, max(MIN_POOL_SIZE, math.ceil(rate * POOL_SECONDS_PER_RATE)))


@dataclass(frozen=True)
class CustomerProfile:
    """Read-only view of one customer (built on demand, for tests and debugging)."""

    index: int
    customer_id: str
    card_pan: str
    device_id: str
    home_city: str
    amount_mean_mad: float
    amount_std_mad: float


class CustomerPool:
    """Customers stored column by column (typed arrays): about 40 bytes per customer, so a
    pool of 300 000 customers stays around 12 MB. Identifiers, PAN and device id are derived
    from the index on demand instead of being stored."""

    def __init__(self, size: int, world_seed: int = WORLD_SEED) -> None:
        if not 1 <= size <= MAX_POOL_SIZE:
            raise ValueError(f"pool size must be between 1 and {MAX_POOL_SIZE}, got {size}")
        self.size = size
        self.world_seed = world_seed
        rng = random.Random(world_seed)

        countries = list(ref.RESIDENCE_COUNTRY_WEIGHTS)
        country_cum = list(accumulate(ref.RESIDENCE_COUNTRY_WEIGHTS.values()))
        ma_cities = [ref.CITY_INDEX[name] for name in ref.MOROCCAN_CITY_WEIGHTS]
        ma_city_cum = list(accumulate(ref.MOROCCAN_CITY_WEIGHTS.values()))
        foreign_city = {city.country: index for index, city in enumerate(ref.CITIES) if city.country != "MA"}

        self.home_city = array("B")
        self.mean = array("d")  # mean amount, in MAD
        self.std = array("d")  # standard deviation of the amount, in MAD
        self.mu_ln = array("d")  # parameters of the log-normal distribution
        self.sigma_ln = array("d")
        self.bin_index = array("B")

        for _ in range(size):
            country = rng.choices(countries, cum_weights=country_cum)[0]
            if country == "MA":
                city = rng.choices(ma_cities, cum_weights=ma_city_cum)[0]
            else:
                city = foreign_city[country]
            # Average basket of the customer: log-normal around 250 MAD, between 30 and 4000.
            mean = min(4000.0, max(30.0, rng.lognormvariate(math.log(250.0), 0.7)))
            # Dispersion: coefficient of variation between 0.3 and 0.6.
            cv = rng.uniform(0.3, 0.6)
            # Log-normal parameters giving exactly this mean and standard deviation.
            sigma_ln = math.sqrt(math.log(1.0 + cv * cv))
            self.home_city.append(city)
            self.mean.append(mean)
            self.std.append(mean * cv)
            self.mu_ln.append(math.log(mean) - sigma_ln * sigma_ln / 2.0)
            self.sigma_ln.append(sigma_ln)
            self.bin_index.append(rng.randrange(len(TEST_BIN_PREFIXES)))

    @staticmethod
    def customer_id(index: int) -> str:
        return f"C{index:06d}"

    @staticmethod
    def index_of(customer_id: str) -> int:
        return int(customer_id[1:])

    def pan(self, index: int) -> str:
        return synthetic_pan(index, TEST_BIN_PREFIXES[self.bin_index[index]])

    def device_id(self, index: int) -> str:
        digest = hashlib.blake2b(f"{self.world_seed}:{index}".encode("ascii"), digest_size=6).hexdigest()
        return f"dev-{digest}"

    def profile(self, index: int) -> CustomerProfile:
        return CustomerProfile(
            index=index,
            customer_id=self.customer_id(index),
            card_pan=self.pan(index),
            device_id=self.device_id(index),
            home_city=ref.CITIES[self.home_city[index]].name,
            amount_mean_mad=self.mean[index],
            amount_std_mad=self.std[index],
        )


@dataclass(frozen=True)
class Merchant:
    merchant_id: str
    name: str
    mcc: str
    city_index: int
    latitude: float
    longitude: float


# Merchants are spread around the city centre (+/- 0.03 degree, about 3 km).
MERCHANT_SPREAD_DEG = 0.03


class MerchantDirectory:
    """All merchants, indexed by (city, MCC). Names come from Faker (fr_FR, seeded): they are
    not part of the Kafka message but give a readable merchant reference for later steps."""

    def __init__(self, world_seed: int = WORLD_SEED) -> None:
        rng = random.Random(world_seed + 1)
        fake = Faker("fr_FR")
        fake.seed_instance(world_seed)

        self.all: list[Merchant] = []
        self.by_city_mcc: dict[tuple[int, str], tuple[Merchant, ...]] = {}
        number = 0
        for city_index, city in enumerate(ref.CITIES):
            per_mcc = ref.MERCHANTS_PER_MCC.get(city.name, ref.DEFAULT_MERCHANTS_PER_MCC)
            for category in ref.MERCHANT_CATEGORIES:
                bucket = []
                for _ in range(per_mcc):
                    number += 1
                    name = fake.company()
                    merchant = Merchant(
                        merchant_id=f"M{number:04d}",
                        name=f"{name} (ATM)" if category.mcc == "6011" else name,
                        mcc=category.mcc,
                        city_index=city_index,
                        latitude=round(city.latitude + rng.uniform(-MERCHANT_SPREAD_DEG, MERCHANT_SPREAD_DEG), 5),
                        longitude=round(city.longitude + rng.uniform(-MERCHANT_SPREAD_DEG, MERCHANT_SPREAD_DEG), 5),
                    )
                    bucket.append(merchant)
                    self.all.append(merchant)
                self.by_city_mcc[(city_index, category.mcc)] = tuple(bucket)

        # Merchants that accept online payments, per city (used by VELOCITY bursts).
        self.online_by_city: dict[int, tuple[Merchant, ...]] = {
            city_index: tuple(
                m for m in self.all
                if m.city_index == city_index and "ECOM" in ref.CATEGORY_BY_MCC[m.mcc].channels
            )
            for city_index in range(len(ref.CITIES))
        }
