from datetime import timezone

import pytest

from ledger.normalize import (epoch_us_to_ist_iso, mask_phone, normalize_date, normalize_decimal,
                              normalize_enum, normalize_header, normalize_phone, parse_timestamp,
                              to_epoch_us)


@pytest.mark.parametrize("raw,expected", [
    ("customer_name", "customer name"),
    ("  Insured   Name ", "insured name"),
    ("Mobile__No", "mobile no"),
    ("PHONE_ \t_NUMBER", "phone number"),
    ("agent_notes", "agent notes"),
])
def test_header_normalisation(raw, expected):
    assert normalize_header(raw) == expected


class TestPhone:
    # the six formats the generator emits, plus a few more
    @pytest.mark.parametrize("raw", [
        "9876543210", "+91 98765 43210", "09876543210", "91-98765-43210", "(+91) 9876543210",
        "+919876543210", "919876543210", " 98765-43210 ", "+91-987-654-3210",
    ])
    def test_valid_formats_canonicalise(self, raw):
        assert normalize_phone(raw) == "+919876543210"

    @pytest.mark.parametrize("first", "6789")
    def test_valid_leading_digits(self, first):
        assert normalize_phone(first + "123456789") == f"+91{first}123456789"

    @pytest.mark.parametrize("raw", [
        "987654321",          # 9 digits
        "5876543210",         # bad leading digit
        "022-2345-6789",      # landline: 11 digits with 0 -> 2223456789 -> starts with 2
        "N/A", "", "   ",
        "+1 415 555 0134",    # 11 digits but starts with 1
        "+91 0 98765 43210",  # 13 digits: rules are applied once, not repeatedly
        "9191987654321",
        "98765432101",        # 11 digits not starting with 0
        "१२३४५६७८९०",          # Devanagari digits are not ASCII digits
    ])
    def test_invalid(self, raw):
        assert normalize_phone(raw) is None

    def test_mask(self):
        assert mask_phone("3210") == "+91******3210"


class TestDate:
    @pytest.mark.parametrize("raw", ["2026-12-01", "01/12/2026", "01-12-2026", "01-Dec-2026",
                                     "01-dec-2026", "01-DEC-2026", " 2026-12-01 "])
    def test_formats_are_day_first(self, raw):
        assert normalize_date(raw) == "2026-12-01"

    @pytest.mark.parametrize("raw", [
        "31/02/2026",     # impossible date
        "29/02/2026",     # not a leap year
        "2026-13-01",     # month 13
        "00/01/2026",
        "soon", "TBD", "",
        "01/12-2026",     # mixed separators
        "12/31/2026",     # month-first is not accepted (day 12, month 31)
        "01-Foo-2026",
        "2026/12/01",
    ])
    def test_invalid(self, raw):
        assert normalize_date(raw) is None

    def test_leap_day(self):
        assert normalize_date("29/02/2028") == "2028-02-29"


class TestDecimal:
    @pytest.mark.parametrize("raw,expected", [
        ("27554", "27554.00"),
        ("4737.14", "4737.14"),
        ("₹27,554", "27554.00"),
        ("₹ 27,554", "27554.00"),
        ("Rs. 24787", "24787.00"),
        ("rs.24787", "24787.00"),
        ("Rs 100", "100.00"),
        ("RS100", "100.00"),
        ("INR 25301.4", "25301.40"),
        ("inr25301.4", "25301.40"),
        ("1,23,456.789", "123456.79"),   # Indian grouping accepted
        ("0.005", "0.01"),               # rounds half up
        ("0.004", "0.00"),
        ("0", "0.00"),
    ])
    def test_valid(self, raw, expected):
        assert normalize_decimal(raw) == expected

    @pytest.mark.parametrize("raw", ["-5", "₹-5", "N/A", "-", "twelve thousand", "", "Rs  100",
                                     ",100", "100,", "1,,000", "1.2.3", "$100", ".5"])
    def test_invalid(self, raw):
        assert normalize_decimal(raw) is None


@pytest.mark.parametrize("raw,expected", [("en", "en"), ("HI", "hi"), (" ta ", "ta"),
                                          ("Hindi", None), ("english", None)])
def test_enum(raw, expected):
    assert normalize_enum(raw, ["en", "hi", "ta"]) == expected


class TestTimestamps:
    def test_three_forms_same_instant(self):
        a = parse_timestamp("2026-10-05T07:50:21Z")
        b = parse_timestamp("2026-10-05T13:20:21+05:30")
        c = parse_timestamp("2026-10-05 13:20:21")  # naive = IST
        assert a == b == c
        assert to_epoch_us(a) == to_epoch_us(c)

    def test_ist_date_crosses_midnight(self):
        us = to_epoch_us(parse_timestamp("2026-10-05T20:00:00Z"))
        assert epoch_us_to_ist_iso(us) == "2026-10-06T01:30:00+05:30"

    def test_other_offsets_and_fractions(self):
        assert parse_timestamp("2026-10-05T02:20:21-05:00") == parse_timestamp("2026-10-05T07:20:21Z")
        dt = parse_timestamp("2026-10-05T07:20:21.5Z")
        assert dt.microsecond == 500000 and dt.tzinfo == timezone.utc

    @pytest.mark.parametrize("raw", [None, 123, "", "yesterday", "2026-02-30T10:00:00Z",
                                     "2026-10-05T25:00:00Z", "2026-10-05"])
    def test_invalid(self, raw):
        assert parse_timestamp(raw) is None
