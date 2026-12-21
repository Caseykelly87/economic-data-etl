"""The business clock. Knot Shore's stores are in America/Chicago, so a
date or a time that names "today" is taken there, on both the grocery and
the macro side, whatever the local clock of the machine running the job."""

from datetime import datetime
from zoneinfo import ZoneInfo

BUSINESS_TIMEZONE = ZoneInfo("America/Chicago")


def business_now() -> datetime:
    """The current time in America/Chicago, with its UTC offset."""
    return datetime.now(BUSINESS_TIMEZONE)
