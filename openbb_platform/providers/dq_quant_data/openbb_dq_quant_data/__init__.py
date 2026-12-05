"""OpenBB provider registration for dq-quant-invest-data."""

from openbb_core.provider.abstract.provider import Provider

from openbb_dq_quant_data.daily_bars import DQIndexHistoricalFetcher
from openbb_dq_quant_data.futures_curve import DQFuturesCurveFetcher
from openbb_dq_quant_data.models import (
    DQCalendarDividendFetcher,
    DQCalendarSplitsFetcher,
    DQCompanyFilingsFetcher,
    DQEquityHistoricalFetcher,
    DQEquityInfoFetcher,
    DQEquitySearchFetcher,
    DQEtfHistoricalFetcher,
    DQFredSeriesFetcher,
)
from openbb_dq_quant_data.options_chains import DQOptionsChainsFetcher

dq_quant_data_provider = Provider(
    name="dq_quant_data",
    website="https://github.com/dqlab/dq-quant-invest-data",
    description="Canonical and native market data from dq-quant-invest-data.",
    credentials=["api_url", "api_key", "api_ca_file", "v2_url", "api_token"],
    fetcher_dict={
        "OptionsChains": DQOptionsChainsFetcher,
        "FuturesCurve": DQFuturesCurveFetcher,
        "EquityHistorical": DQEquityHistoricalFetcher,
        "EtfHistorical": DQEtfHistoricalFetcher,
        "IndexHistorical": DQIndexHistoricalFetcher,
        "EquitySearch": DQEquitySearchFetcher,
        "EquityInfo": DQEquityInfoFetcher,
        "CalendarDividend": DQCalendarDividendFetcher,
        "CalendarSplits": DQCalendarSplitsFetcher,
        "CompanyFilings": DQCompanyFilingsFetcher,
        "FredSeries": DQFredSeriesFetcher,
    },
)

__all__ = ["dq_quant_data_provider"]
