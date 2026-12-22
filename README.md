# databento-python

[![test](https://github.com/databento/databento-python/actions/workflows/test.yml/badge.svg?branch=dev)](https://github.com/databento/databento-python/actions/workflows/test.yml)
![python](https://img.shields.io/pypi/pyversions/databento.svg)
[![pypi-version](https://img.shields.io/pypi/v/databento)](https://pypi.org/project/databento)
[![license](https://img.shields.io/github/license/databento/databento-python?color=blue)](./LICENSE)
[![code-style: black](https://img.shields.io/badge/code%20style-black-000000.svg)](https://github.com/psf/black)
[![Slack](https://img.shields.io/badge/join_Slack-community-darkblue.svg?logo=slack)](https://to.dbn.to/slack)

The official Python client library for [Databento](https://databento.com).
Key features include:

- Licensed distributor of market data from [70+ markets](https://databento.com/venues).
- Fast, lightweight access to both live and historical data.
- [Multiple schemas](https://databento.com/docs/schemas) such as MBO, MBP, top of book, OHLCV, last sale, and more.
- [Fully normalized](https://databento.com/docs/conventions/normalization?lang=python), i.e. identical message schemas for live and historical data, across multiple asset classes.
- Mappings between different symbology systems, including [smart symbology](https://databento.com/docs/conventions/symbology?lang=python) for futures rollovers.
- [Point-in-time](https://databento.com/docs/schemas/instrument-definitions) instrument definitions, free of look-ahead bias and retroactive adjustments.
- Reads and stores market data in an extremely efficient file format using [Databento Binary Encoding](https://databento.com/docs/conventions/databento-binary-encoding).
- Event-driven [market replay](https://databento.com/docs/api-historical/helpers/dbn-store-replay?lang=python), including at high-frequency order book granularity.
- [PTP timestamps](https://databento.com/docs/conventions/common-fields-enums-types#timestamps) with sub-microsecond synchronization across venues.
- Support for [batch download](https://databento.com/docs/api-historical/batch?lang=python) of flat files.
- [Reference data](https://databento.com/docs/api-reference-data?lang=python) including corporate actions, adjustment factors, and security master.
- Support for [pandas](https://databento.com/docs/api-historical/helpers/dbn-store-to-df?lang=python), [Polars](https://databento.com/docs/api-historical/helpers/dbn-store-to-pl?lang=python), [Parquet](https://databento.com/docs/api-historical/helpers/dbn-store-to-parquet?lang=python), CSV, and JSON.

## Documentation

The best place to begin is with our [Getting started](https://databento.com/docs/quickstart?lang=python) guide.

You can find our full client API reference on the [Historical Reference](https://databento.com/docs/api-historical?lang=python) and
[Live Reference](https://databento.com/docs/api-live?lang=python) sections of our documentation. See also the
[Examples](https://databento.com/docs/examples?lang=python) section for various tutorials and code samples.

## Resources

Quick links to guides and examples on the [Databento docs site](https://databento.com/docs/?lang=python):

| Data formats | Frequency | Futures | Options | Equities | API features |
| --- | --- | --- | --- | --- | --- |
| [L3: Full order book](https://databento.com/docs/schemas/mbo) | [Tick-by-tick](https://databento.com/docs/schemas/trades) | [Continuous contracts](https://databento.com/docs/examples/symbology/continuous) | [Stock options](https://databento.com/docs/examples/options/equity-options-introduction#opra) | [Stocks](https://databento.com/docs/examples/equities/equities-introduction#finding-an-equities-dataset) | [Flat files](https://databento.com/docs/portal/batch-download) |
| [L2: Market depth](https://databento.com/docs/schemas/mbp-10) | [Second](https://databento.com/docs/schemas/ohlcv) | [Front month](https://databento.com/docs/examples/symbology/continuous) | [ETF options](https://databento.com/docs/examples/options/equity-options-introduction#opra) | [ETFs](https://databento.com/docs/examples/equities/equities-introduction#finding-an-equities-dataset) | [DBN](https://databento.com/docs/examples/basics-historical/encodings) |
| [L1: Top of book](https://databento.com/docs/schemas/mbp-1) | [Minute](https://databento.com/docs/schemas/ohlcv) | [Back months](https://databento.com/docs/examples/symbology/parent-symbology) | [Index options](https://databento.com/docs/examples/options/zero-dte-options) | [NBBO](https://databento.com/docs/examples/equities/consolidated-bbo) | [CSV](https://databento.com/docs/examples/basics-historical/encodings) |
| [Trades](https://databento.com/docs/schemas/trades) | [Hourly](https://databento.com/docs/schemas/ohlcv) | [Open interest](https://databento.com/docs/examples/futures/retrieving-oi-and-settlement-prices) | [Option chains](https://databento.com/docs/examples/options/equity-options-introduction#using-parent-symbology-to-fetch-an-option-chain) | [Closing prices](https://databento.com/docs/examples/equities/closing-prices) | [JSON](https://databento.com/docs/examples/basics-historical/encodings) |
| [Quotes](https://databento.com/docs/schemas/bbo) | [Daily](https://databento.com/docs/schemas/ohlcv) | [Settlement prices](https://databento.com/docs/examples/futures/retrieving-oi-and-settlement-prices) | [Expirations](https://databento.com/docs/examples/options/equity-options-introduction#using-instrument-definitions-to-get-symbols-strike-prices-and-expirations) | [Auction imbalance](https://databento.com/docs/examples/equities/auction-imbalance) | [Parquet](https://databento.com/docs/examples/basics-historical/encodings) |
| [BBO](https://databento.com/docs/schemas/bbo) | [End of day](https://databento.com/docs/schemas/ohlcv) | [Cleared volume](https://databento.com/docs/examples/futures/retrieving-oi-and-settlement-prices) | [Strikes](https://databento.com/docs/examples/options/equity-options-introduction#using-instrument-definitions-to-get-symbols-strike-prices-and-expirations) | [Pre-market](https://databento.com/docs/examples/equities/equities-premarket-movers) | [Write to disk](https://databento.com/docs/examples/basics-historical/encodings) |
| [OHLCV](https://databento.com/docs/schemas/ohlcv) |  | [Expirations](https://databento.com/docs/examples/futures/futures-introduction) | [0DTE](https://databento.com/docs/examples/options/zero-dte-options) | [Dividends](https://databento.com/docs/examples/corporate-actions/dividends) | [Read from disk](https://databento.com/docs/examples/basics-historical/encodings) |
| [Statistics](https://databento.com/docs/schemas/statistics) |  | [Tick size](https://databento.com/blog/tick-sizes-and-values) | [Underlying prices](https://databento.com/docs/examples/options/options-and-futures) | [Splits](https://databento.com/docs/examples/corporate-actions/splits-and-reverse-splits) | [Snapshots](https://databento.com/docs/conventions/mbo-snapshot) |
| [Market status](https://databento.com/docs/schemas/status) |  | [Spreads](https://databento.com/docs/examples/symbology/parent-symbology) | [Open interest](https://databento.com/docs/examples/options/equity-open-interest) | [LULD](https://databento.com/docs/datasets/equs-sip#limit-up-limit-down-luld-price-bands) | [Market replay](https://databento.com/docs/api-live/basics/intraday-replay) |
| [Trading halts](https://databento.com/docs/examples/basics-historical/halts) |  | [User defined instruments](https://databento.com/docs/examples/symbology/parent-symbology) | [Volume](https://databento.com/docs/examples/options/equity-open-interest) | [Circuit breakers](https://databento.com/docs/datasets/equs-sip#market-wide-circuit-breaker-mwcb-levels) | [Timestamping](https://databento.com/docs/architecture/timestamping-guide) |
| [Trading hours](https://databento.com/docs/examples/futures/trading-hours) |  | [Options on futures](https://databento.com/docs/examples/options/options-with-underlying) | [Implied volatility](https://databento.com/docs/examples/options/estimating-implied-volatility) |  | [Performance optimization](https://databento.com/docs/architecture/performance-optimization) |
| [Instrument definitions](https://databento.com/docs/schemas/instrument-definitions) |  |  | [Greeks](https://databento.com/blog/option-greeks) | **Indices** | [Latency](https://databento.com/docs/architecture/architecture-diagram) |
|  |  |  |  | [Spot indices](https://databento.com/docs/examples/indices/indices-introduction) | [Cloud interconnects](https://databento.com/docs/architecture/dedicated-connectivity-guide) |
|  |  |  |  | [Implied indices](https://databento.com/docs/examples/indices/implied-spx-index) | [Cross-connects](https://databento.com/docs/architecture/dedicated-connectivity-guide) |
|  |  |  |  | [Moneyness](https://databento.com/docs/examples/indices/option-moneyness) | [Raw PCAP files](https://databento.com/blog/download-and-merge-pcaps-with-databento-for-market-replay) |
|  |  |  |  | [VIX and SPX](https://databento.com/docs/examples/indices/spx-and-the-vix) |  |

## Using with AI agents

Point your coding agent or LLM at [`llms.txt`](https://databento.com/docs/llms.txt), a machine-readable index of the Databento docs.

## Requirements

The library is fully compatible with distributions of Anaconda 2023.x and above.
The minimum dependencies as found in the `pyproject.toml` are also listed below:
- python >= 3.11
- aiohttp >= 3.8.3
- databento-dbn ~= 0.77.0
- numpy >= 1.23.5
- pandas >= 1.5.3
- pip-system-certs >= 4.0 (Windows only)
- pyarrow >= 13.0.0
- requests >= 2.27.0
- zstandard >= 0.21.0 (Python < 3.14 only)

The following dependencies are optional:
- polars >= 1.4.0 (required for `DBNStore.to_pl()`)

## Installation

To install the latest stable version of the package from PyPI:

    pip install -U databento

[Polars](https://docs.pola.rs/) support is optional and is not installed by default.
To use `DBNStore.to_pl()`, install the package with the `polars` extra:

    pip install -U "databento[polars]"

## Building from source

Building this project requires [uv](https://docs.astral.sh/uv/); no other Python tooling is
needed, as uv provisions the interpreter and virtual environment for you.

```bash
git clone https://github.com/databento/databento-python.git
cd databento-python
scripts/build.sh
```

This creates a `.venv` in the project directory containing the `dev` dependency group and an
editable install of the package. From there:

```bash
scripts/test.sh     # run the test suite
scripts/lint.sh     # type check with mypy
uv run python       # start a REPL in the environment
```

To produce a wheel and source distribution under `dist/`:

```bash
uv build
```

## Usage

The library needs to be configured with an API key from your account.
[Sign up](https://databento.com/signup) for free and you will automatically
receive a set of API keys to start with. Each API key is a 32-character
string starting with `db-`, that can be found on the API Keys page of your [Databento user portal](https://databento.com/portal/keys).

A simple Databento application looks like this:

```python
import databento as db

client = db.Historical('YOUR_API_KEY')
data = client.timeseries.get_range(
    dataset='GLBX.MDP3',
    symbols='ES.FUT',
    stype_in='parent',
    start='2022-06-10T14:30',
    end='2022-06-10T14:40',
)

data.replay(callback=print)  # market replay, with `print` as event handler
```

Replace `YOUR_API_KEY` with an actual API key, then run this program.

This uses `.replay()` to access the entire block of data
and dispatch each data event to an event handler. You can also use
`.to_df()` or `.to_ndarray()` to cast the data into a Pandas `DataFrame` or numpy `ndarray`:

```python
df = data.to_df()  # to DataFrame
array = data.to_ndarray()  # to ndarray
```

With the optional `polars` extra installed, `.to_pl()` casts the data into a Polars `DataFrame`:

```python
df = data.to_pl()  # to Polars DataFrame
```

Note that the API key was also passed as a parameter, which is
[not recommended for production applications](https://databento.com/docs/portal/api-keys?lang=python).
Instead, you can leave out this parameter to pass your API key via the `DATABENTO_API_KEY` environment variable:

```python
import databento as db

# Pass as parameter
client = db.Historical('YOUR_API_KEY')

# Or, pass as `DATABENTO_API_KEY` environment variable
client = db.Historical()
```

## Contributing

We welcome feedback through GitHub issues and discussions, as well as our [community Slack](https://to.dbn.to/slack).
This repository is a mirror of our internal codebase, so we don't merge pull requests directly,
but we can commit changes upstream with the original author credited.
See [CONTRIBUTING.md](./CONTRIBUTING.md) for details.

## License

Distributed under the [Apache 2.0 License](https://www.apache.org/licenses/LICENSE-2.0.html).
