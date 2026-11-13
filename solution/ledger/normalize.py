"""Pure value normalisers. No I/O, no database: every rule from the spec that is
"most likely to break" lives here so it can be unit-tested in isolation.

Every normaliser returns the canonical value, or ``None`` when the input is
present but invalid. Callers decide whether ``None`` means "reject the row" or
"store null and warn".
"""
from __future__ import annotations

import re
from functools import lru_cache
from datetime import date, datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

IST = timezone(timedelta(hours=5, minutes=30))

# --------------------------------------------------------------------------- headers

_HEADER_SEP = re.compile(r"[\s_]+")


def normalize_header(header: str) -> str:
    """lower-case, trim, collapse every run of '_' / whitespace to one space."""
    return _HEADER_SEP.sub(" ", header.lower().strip())


# --------------------------------------------------------------------------- phone

_NON_DIGIT = re.compile(r"[^0-9]")  # ASCII only: \D would let Devanagari digits through
_VALID_MOBILE = re.compile(r"[6-9][0-9]{9}")


def normalize_phone(raw: str | None) -> str | None:
    """Indian mobile -> '+91XXXXXXXXXX', or None if invalid/missing."""
    if raw is None:
        return None
    digits = _NON_DIGIT.sub("", str(raw))
    if len(digits) == 12 and digits.startswith("91"):
        digits = digits[2:]
    elif len(digits) == 11 and digits.startswith("0"):
        digits = digits[1:]
    if not _VALID_MOBILE.fullmatch(digits):
        return None
    return "+91" + digits


def mask_phone(last4: str) -> str:
    return "+91******" + last4


# --------------------------------------------------------------------------- date

_MONTHS = {m: i for i, m in enumerate(
    ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"], start=1)}
_ISO_DATE = re.compile(r"(\d{4})-(\d{2})-(\d{2})", re.ASCII)
# DD/MM/YYYY or DD-MM-YYYY (both separators must match)
_DMY_NUM = re.compile(r"(\d{2})([/-])(\d{2})\2(\d{4})", re.ASCII)
_DMY_MON = re.compile(r"(\d{2})-([A-Za-z]{3})-(\d{4})", re.ASCII)


def normalize_date(raw: str) -> str | None:
    """Accepts YYYY-MM-DD, DD/MM/YYYY, DD-MM-YYYY, DD-Mon-YYYY. Returns ISO date or None."""
    s = raw.strip()
    try:
        if m := _ISO_DATE.fullmatch(s):
            y, mo, d = int(m[1]), int(m[2]), int(m[3])
        elif m := _DMY_NUM.fullmatch(s):
            d, mo, y = int(m[1]), int(m[3]), int(m[4])
        elif m := _DMY_MON.fullmatch(s):
            mo = _MONTHS.get(m[2].lower())
            if mo is None:
                return None
            d, y = int(m[1]), int(m[3])
        else:
            return None
        return date(y, mo, d).isoformat()  # raises on impossible dates (31/02, month 13)
    except ValueError:
        return None


# --------------------------------------------------------------------------- decimal

# optional currency prefix, optional single space, digits with comma thousands separators,
# optional fraction. Commas must sit between digits; grouping width is not enforced so that
# Indian lakh grouping (1,23,456) is accepted as well as western (123,456).
_DECIMAL = re.compile(r"(?:₹|rs\.?|inr)?\s?(\d+(?:,\d+)*(?:\.\d+)?)", re.IGNORECASE | re.ASCII)
_CENT = Decimal("0.01")


def normalize_decimal(raw: str) -> str | None:
    """Returns a 2-dp decimal string ('12345.60'), or None if invalid or negative."""
    m = _DECIMAL.fullmatch(raw.strip())
    if not m:
        return None  # covers negatives too: a leading '-' never matches
    try:
        value = Decimal(m[1].replace(",", ""))
    except InvalidOperation:  # pragma: no cover - regex already guarantees a number
        return None
    if value < 0:
        return None
    return str(value.quantize(_CENT, rounding=ROUND_HALF_UP))


# --------------------------------------------------------------------------- enum

def normalize_enum(raw: str, allowed: list[str]) -> str | None:
    v = raw.strip().lower()
    return v if v in {a.lower() for a in allowed} else None


# --------------------------------------------------------------------------- timestamps

_TS = re.compile(
    r"(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,6}))?"
    r"(Z|[+-]\d{2}:?\d{2})?",
    re.IGNORECASE | re.ASCII,
)
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
_EPOCH_DATE = date(1970, 1, 1)
IST_OFFSET_SECONDS = 19800


@lru_cache(maxsize=8192)
def _epoch_days(y: int, mo: int, d: int) -> int | None:
    try:
        return (date(y, mo, d) - _EPOCH_DATE).days
    except ValueError:
        return None


def parse_timestamp_us(raw) -> int | None:
    """UTC ('...Z'), offset ('...+05:30') or naive (= IST) -> UTC epoch microseconds, or None.

    Hand-rolled instead of datetime.fromisoformat because that function's accepted
    grammar differs between Python 3.10 and 3.11+; computing the epoch directly (with
    the calendar check memoised per date) is also ~4x faster on 600k events.
    """
    if not isinstance(raw, str):
        return None
    m = _TS.fullmatch(raw.strip())
    if not m:
        return None
    days = _epoch_days(int(m[1]), int(m[2]), int(m[3]))
    hh, mi, ss = int(m[4]), int(m[5]), int(m[6])
    if days is None or hh > 23 or mi > 59 or ss > 59:
        return None
    tz_s = m[8]
    if tz_s is None:
        offset = IST_OFFSET_SECONDS
    elif tz_s in ("Z", "z"):
        offset = 0
    else:
        digits = tz_s[1:].replace(":", "")
        off_h, off_m = int(digits[:2]), int(digits[2:])
        if off_h > 23 or off_m > 59:
            return None
        offset = (-1 if tz_s[0] == "-" else 1) * (off_h * 3600 + off_m * 60)
    micro = int(m[7].ljust(6, "0")) if m[7] else 0
    return (days * 86400 + hh * 3600 + mi * 60 + ss - offset) * 1_000_000 + micro


def parse_timestamp(raw) -> datetime | None:
    """As parse_timestamp_us, but returns an aware UTC datetime."""
    us = parse_timestamp_us(raw)
    return None if us is None else _EPOCH + timedelta(microseconds=us)


def to_epoch_us(dt: datetime) -> int:
    delta = dt - _EPOCH
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


def epoch_us_to_ist_iso(us: int) -> str:
    dt = (_EPOCH + timedelta(microseconds=us)).astimezone(IST)
    return dt.isoformat(timespec="microseconds" if dt.microsecond else "seconds")
