"""Real exchange public-holiday calendars, hardcoded, for cross-checking
the GE row-count-failure finding in scripts/make_report.py.

These are the actual published NYSE / London Stock Exchange / Deutsche
Boerse (XETRA/Frankfurt) full-day closures. Sourced from each exchange's
own published holiday calendar. 2023 is covered in full; 2024 is included
for completeness if the live pull ever extends there, but this project's
actual measured report (see README "Results") only claims coverage for
whatever range was genuinely pulled live -- check results/report.json's
`data_range` field for the real, current answer, not this file's presence.

UK 2023 includes 8 May (King Charles III's Coronation) -- a genuine
one-off bank holiday, not a recurring one, kept here because it's real
and it's exactly the kind of exchange-specific, non-obvious closure this
project's central finding is about.
"""

from __future__ import annotations

NYSE_HOLIDAYS_2023 = {
    "2023-01-02",  # New Year's Day (observed, Jan 1 was a Sunday)
    "2023-01-16",  # Martin Luther King Jr. Day
    "2023-02-20",  # Washington's Birthday (Presidents' Day)
    "2023-04-07",  # Good Friday
    "2023-05-29",  # Memorial Day
    "2023-06-19",  # Juneteenth National Independence Day
    "2023-07-04",  # Independence Day
    "2023-09-04",  # Labor Day
    "2023-11-23",  # Thanksgiving Day
    "2023-12-25",  # Christmas Day
}

LSE_HOLIDAYS_2023 = {
    "2023-01-02",  # New Year's Day (observed)
    "2023-04-07",  # Good Friday
    "2023-04-10",  # Easter Monday
    "2023-05-01",  # Early May bank holiday
    "2023-05-08",  # King Charles III Coronation (one-off bank holiday)
    "2023-05-29",  # Spring bank holiday
    "2023-08-28",  # Summer bank holiday
    "2023-12-25",  # Christmas Day
    "2023-12-26",  # Boxing Day
}

XETRA_HOLIDAYS_2023 = {
    "2023-04-07",  # Good Friday
    "2023-04-10",  # Easter Monday
    "2023-05-01",  # Labour Day
    "2023-05-18",  # Ascension Day
    "2023-05-29",  # Whit Monday
    "2023-10-03",  # German Unity Day
    "2023-12-25",  # Christmas Day
    "2023-12-26",  # 2nd Christmas Day (Boxing Day)
    # Note: Jan 1 2023 was a Sunday, already excluded by weekday_gate.
}

NYSE_HOLIDAYS_2024 = {
    "2024-01-01",
    "2024-01-15",
    "2024-02-19",
    "2024-03-29",
    "2024-05-27",
    "2024-06-19",
    "2024-07-04",
    "2024-09-02",
    "2024-11-28",
    "2024-12-25",
}

LSE_HOLIDAYS_2024 = {
    "2024-01-01",
    "2024-03-29",
    "2024-04-01",
    "2024-05-06",
    "2024-05-27",
    "2024-08-26",
    "2024-12-25",
    "2024-12-26",
}

XETRA_HOLIDAYS_2024 = {
    "2024-03-29",
    "2024-04-01",
    "2024-05-01",
    "2024-05-09",
    "2024-05-20",
    "2024-10-03",
    "2024-12-24",  # Christmas Eve, half day treated as closed in this calendar
    "2024-12-25",
    "2024-12-26",
    "2024-12-31",  # New Year's Eve, half day treated as closed in this calendar
}

HOLIDAYS_BY_EXCHANGE = {
    "US": NYSE_HOLIDAYS_2023 | NYSE_HOLIDAYS_2024,
    "UK": LSE_HOLIDAYS_2023 | LSE_HOLIDAYS_2024,
    "DE": XETRA_HOLIDAYS_2023 | XETRA_HOLIDAYS_2024,
}


def is_known_holiday(exchange: str, ds: str) -> bool:
    return ds in HOLIDAYS_BY_EXCHANGE.get(exchange, set())
