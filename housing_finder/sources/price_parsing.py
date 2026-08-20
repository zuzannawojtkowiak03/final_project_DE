import re
from typing import Optional

_PRICE_RE = re.compile(r"([\d.,]+)")


def parse_dutch_price(text: str) -> Optional[int]:
    """Parse a Dutch-formatted price string (e.g. '€ 1.500 per maand') to whole euros.

    Dutch number formatting uses '.' as the thousands separator and ',' as
    the decimal separator (the opposite of US formatting). Cents are
    dropped since rent is quoted in whole euros almost everywhere.
    """
    match = _PRICE_RE.search(text)
    if not match:
        return None
    raw = match.group(1)
    if "," in raw:
        raw = raw.split(",")[0]
    digits = raw.replace(".", "")
    return int(digits) if digits.isdigit() else None
