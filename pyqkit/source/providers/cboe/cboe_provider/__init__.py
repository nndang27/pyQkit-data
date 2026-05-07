"""Cboe provider module."""

from .models.available_indices import CboeAvailableIndicesFetcher
from .models.equity_historical import CboeEquityHistoricalFetcher
from .models.equity_quote import CboeEquityQuoteFetcher
from .models.equity_search import CboeEquitySearchFetcher
from .models.futures_curve import CboeFuturesCurveFetcher
from .models.index_constituents import (
    CboeIndexConstituentsFetcher,
)
from .models.index_historical import (
    CboeIndexHistoricalFetcher,
)
from .models.index_search import CboeIndexSearchFetcher
from .models.index_snapshots import CboeIndexSnapshotsFetcher
from .models.options_chains import CboeOptionsChainsFetcher
from dangdatastream.source.core.abstract.provider import Provider

provider = Provider(
    name="cboe",
    website="https://www.cboe.com",
    description="""Cboe is the world's go-to derivatives and exchange network,
delivering cutting-edge trading, clearing and investment solutions to people
around the world.""",
    credentials=None,
    fetcher_dict={
        "AvailableIndices": CboeAvailableIndicesFetcher,
        "EquityHistorical": CboeEquityHistoricalFetcher,
        "EquityQuote": CboeEquityQuoteFetcher,
        "EquitySearch": CboeEquitySearchFetcher,
        "EtfHistorical": CboeEquityHistoricalFetcher,
        "IndexConstituents": CboeIndexConstituentsFetcher,
        "FuturesCurve": CboeFuturesCurveFetcher,
        "IndexHistorical": CboeIndexHistoricalFetcher,
        "IndexSearch": CboeIndexSearchFetcher,
        "IndexSnapshots": CboeIndexSnapshotsFetcher,
        "OptionsChains": CboeOptionsChainsFetcher,
    },
    repr_name="Chicago Board Options Exchange (CBOE)",
)
