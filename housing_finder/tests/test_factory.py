from housing_finder.config import Settings
from housing_finder.sources.factory import build_source
from housing_finder.sources.funda import FundaSource
from housing_finder.sources.housinganywhere import HousingAnywhereSource
from housing_finder.sources.kamernet import KamernetSource
from housing_finder.sources.multi import MultiSource
from housing_finder.sources.pararius import ParariusSource


def make_settings(**overrides):
    defaults = dict(telegram_bot_token="t", telegram_chat_id="c")
    defaults.update(overrides)
    return Settings(**defaults)


def test_builds_all_sources_by_default():
    source = build_source(make_settings())
    assert isinstance(source, MultiSource)
    assert len(source.sources) == 5


def test_respects_enabled_sources_subset():
    source = build_source(make_settings(enabled_sources=["pararius", "funda"]))
    assert [type(s) for s in source.sources] == [ParariusSource, FundaSource]


def test_geo_settings_propagate_to_each_source():
    settings = make_settings(
        enabled_sources=["kamernet", "housinganywhere"],
        target_lat=52.0,
        target_lon=4.0,
        radius_km=5.0,
        require_geo=True,
    )
    source = build_source(settings)
    for sub in source.sources:
        assert sub.target_lat == 52.0
        assert sub.target_lon == 4.0
        assert sub.radius_km == 5.0
        assert sub.require_geo is True
