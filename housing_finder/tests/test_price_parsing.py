import pytest

from housing_finder.sources.price_parsing import parse_dutch_price


@pytest.mark.parametrize(
    "text,expected",
    [
        ("€ 1.500 per maand", 1500),
        ("€1.250,00", 1250),
        ("950", 950),
        ("€ 2.000", 2000),
        ("no price listed", None),
        ("", None),
    ],
)
def test_parse_dutch_price(text, expected):
    assert parse_dutch_price(text) == expected
