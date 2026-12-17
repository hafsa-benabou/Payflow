"""Synthetic card numbers (PAN) and Luhn check.

The simulator never uses real card numbers: every PAN starts with a test prefix
(4000 for Visa-like cards, 5100 for Mastercard-like cards) and carries a valid Luhn
check digit, like the test cards published by payment providers.
"""

from __future__ import annotations

TEST_BIN_PREFIXES = ("4000", "5100")
PAN_LENGTH = 16
_ACCOUNT_DIGITS = PAN_LENGTH - 4 - 1  # 4-digit prefix + 11-digit account + 1 check digit
_ACCOUNT_SPACE = 10**_ACCOUNT_DIGITS
# index -> (index * MULTIPLIER + OFFSET) mod 10^11 is a bijection because MULTIPLIER is
# coprime with 10: two customers never share a PAN, and consecutive customers do not get
# consecutive card numbers.
_MULTIPLIER = 6_364_136_223
_OFFSET = 1_442_695_040


def luhn_check_digit(partial_number: str) -> str:
    """Check digit to append to `partial_number` so that the result passes Luhn."""
    total = 0
    # The check digit will be appended on the right, so the rightmost digit of the
    # partial number is the first one to be doubled.
    for position, char in enumerate(reversed(partial_number)):
        digit = int(char)
        if position % 2 == 0:
            digit *= 2
            if digit > 9:
                digit -= 9
        total += digit
    return str((10 - total % 10) % 10)


def is_luhn_valid(number: str) -> bool:
    """True if `number` (digits only) passes the Luhn (mod 10) check."""
    if not number or any(char not in "0123456789" for char in number):
        return False
    total = 0
    for position, char in enumerate(reversed(number)):
        digit = int(char)
        if position % 2 == 1:
            digit *= 2
            if digit > 9:
                digit -= 9
        total += digit
    return total % 10 == 0


def synthetic_pan(index: int, prefix: str) -> str:
    """Deterministic, unique, Luhn-valid 16-digit PAN for customer number `index`."""
    if prefix not in TEST_BIN_PREFIXES:
        raise ValueError(f"not a test BIN prefix: {prefix}")
    account = (index * _MULTIPLIER + _OFFSET) % _ACCOUNT_SPACE
    partial = f"{prefix}{account:0{_ACCOUNT_DIGITS}d}"
    return partial + luhn_check_digit(partial)
