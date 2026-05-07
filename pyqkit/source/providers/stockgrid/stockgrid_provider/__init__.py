"""stockgrid provider module."""

from dangdatastream.source.core.abstract.provider import Provider
from .models.short_volume import StockgridShortVolumeFetcher

provider = Provider(
    name="stockgrid",
    website="https://www.stockgrid.io",
    description="""Stockgrid gives you a detailed view of what smart money is doing.
Get in depth data about large option blocks being traded, including
the sentiment score, size, volume and order type. Stop guessing and
build a strategy around the number 1 factor moving the market: money.""",
    fetcher_dict={
        "ShortVolume": StockgridShortVolumeFetcher,
    },
    repr_name="Stockgrid",
)
