import collections
import datetime as dt
import decimal
import sys
import zoneinfo
from collections.abc import Callable
from io import BytesIO
from pathlib import Path
from typing import Any
from typing import Literal
from unittest.mock import MagicMock
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import polars as pl
import polars.testing
import pyarrow.parquet as pq
import pytest
from databento_dbn import UNDEF_PRICE
from databento_dbn import UNDEF_TIMESTAMP
from databento_dbn import Action
from databento_dbn import CMBP1Msg
from databento_dbn import Compression
from databento_dbn import DBNRecord
from databento_dbn import MBOMsg
from databento_dbn import Metadata
from databento_dbn import RType
from databento_dbn import Schema
from databento_dbn import Side
from databento_dbn import SType

import databento
import databento.common.dbnstore
from databento.common import zstd
from databento.common.constants import SCHEMA_STRUCT_MAP
from databento.common.dbnstore import DBNStore
from databento.common.error import BentoError
from databento.common.error import BentoWarning
from databento.common.publishers import Dataset


def test_from_file_when_not_exists_raises_expected_exception() -> None:
    # Arrange, Act, Assert
    with pytest.raises(FileNotFoundError):
        DBNStore.from_file("my_data.dbn")


def test_from_file_when_file_empty_raises_expected_exception(
    tmp_path: Path,
) -> None:
    """
    Test that creating a DBNStore from an empty file raises a ValueError.
    """
    # Arrange
    path = tmp_path / "test.dbn"
    path.touch()

    # Act, Assert
    with pytest.raises(ValueError):
        DBNStore.from_file(path)


def test_from_file_when_buffer_corrupted_raises_expected_exception(
    tmp_path: Path,
) -> None:
    """
    Test that creating a DBNStore from an invalid DBN file raises a BentoError.
    """
    # Arrange
    path = tmp_path / "corrupted.dbn"
    path.write_text("this is a test")

    # Act, Assert
    with pytest.raises(BentoError):
        DBNStore.from_file(path)


def test_from_bytes_when_buffer_empty_raises_expected_exception() -> None:
    """
    Test that creating a DBNStore from an empty buffer raises a ValueError.
    """
    # Arrange, Act, Assert
    with pytest.raises(ValueError):
        DBNStore.from_bytes(BytesIO())


def test_from_bytes_when_buffer_corrupted_raises_expected_exception() -> None:
    """
    Test that creating a DBNStore from an invalid DBN stream raises a
    BentoError.
    """
    # Arrange, Act, Assert
    with pytest.raises(ValueError):
        DBNStore.from_bytes(BytesIO())


def test_sources_metadata_returns_expected_json_as_dict(
    test_data: Callable[[Dataset, Schema], bytes],
) -> None:
    # Arrange, Act
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)
    dbnstore = DBNStore.from_bytes(data=stub_data)

    # Assert
    assert dbnstore.metadata.version == 3
    assert dbnstore.metadata.dataset == "GLBX.MDP3"
    assert dbnstore.metadata.schema == Schema.MBO
    assert dbnstore.metadata.stype_in == SType.RAW_SYMBOL
    assert dbnstore.metadata.stype_out == SType.INSTRUMENT_ID
    assert dbnstore.metadata.start == 1609113600000000000
    assert dbnstore.metadata.end == 1609200000000000000
    assert dbnstore.metadata.limit == 4
    assert dbnstore.metadata.symbols == ["ESH1"]
    assert dbnstore.metadata.ts_out is False
    assert dbnstore.metadata.partial == []
    assert dbnstore.metadata.not_found == []
    assert dbnstore.metadata.mappings == {
        "ESH1": [
            {
                "start_date": dt.date(2020, 12, 28),
                "end_date": dt.date(2020, 12, 29),
                "symbol": "5482",
            },
        ],
    }


def test_dbnstore_given_initial_nbytes_returns_expected_metadata(
    test_data: Callable[[Dataset, Schema], bytes],
) -> None:
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)

    # Act
    dbnstore = DBNStore.from_bytes(data=stub_data)

    # Assert
    assert dbnstore.nbytes == 191
    assert dbnstore.dataset == "GLBX.MDP3"
    assert dbnstore.schema == Schema.MBO
    assert dbnstore.symbols == ["ESH1"]
    assert dbnstore.stype_in == SType.RAW_SYMBOL
    assert dbnstore.stype_out == SType.INSTRUMENT_ID
    assert dbnstore.start == pd.Timestamp("2020-12-28 00:00:00+0000", tz="UTC")
    assert dbnstore.end == pd.Timestamp("2020-12-29 00:00:00+0000", tz="UTC")
    assert dbnstore.limit == 4
    assert len(dbnstore.to_ndarray()) == 4
    assert dbnstore.mappings == {
        "ESH1": [
            {
                "symbol": "5482",
                "start_date": dt.date(2020, 12, 28),
                "end_date": dt.date(2020, 12, 29),
            },
        ],
    }
    assert dbnstore.symbology == {
        "symbols": ["ESH1"],
        "stype_in": "raw_symbol",
        "stype_out": "instrument_id",
        "start_date": "2020-12-28",
        "end_date": "2020-12-29",
        "not_found": [],
        "partial": [],
        "mappings": {
            "ESH1": [
                {
                    "symbol": "5482",
                    "start_date": dt.date(2020, 12, 28),
                    "end_date": dt.date(2020, 12, 29),
                },
            ],
        },
    }


def test_file_dbnstore_given_valid_path_initialized_expected_data(
    test_data_path: Callable[[Dataset, Schema], Path],
) -> None:
    # Arrange, Act
    path = test_data_path(Dataset.GLBX_MDP3, Schema.MBO)
    dbnstore = DBNStore.from_file(path=path)

    # Assert
    assert dbnstore.dataset == "GLBX.MDP3"
    assert dbnstore.nbytes == 191


@pytest.mark.parametrize(
    "schema,expected_size",
    [
        (Schema.MBO, 191),
        (Schema.DEFINITION, 288),
    ],
)
def test_to_file_persists_to_disk(
    test_data: Callable[[Dataset, Schema], bytes],
    tmp_path: Path,
    schema: Schema,
    expected_size: int,
) -> None:
    """
    Test the DBNStore.to_file writes files to disk.
    """
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, schema)
    dbnstore = DBNStore.from_bytes(data=stub_data)

    # Act
    dbn_path = tmp_path / "my_test.dbn"
    dbnstore.to_file(path=dbn_path)

    # Assert
    assert dbn_path.exists()
    assert dbn_path.stat().st_size == expected_size


def test_to_file_overwrite(
    test_data: Callable[[Dataset, Schema], bytes],
    tmp_path: Path,
) -> None:
    """
    Test that the default write mode allows files to be overwritten.
    """
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)
    dbnstore = DBNStore.from_bytes(data=stub_data)
    dbn_path = tmp_path / "my_test.dbn"
    dbnstore.to_file(path=dbn_path)
    assert dbn_path.stat().st_size == 191

    # Act
    dbnstore.to_file(path=dbn_path)

    # Assert
    assert dbn_path.exists()
    assert dbn_path.stat().st_size == 191


def test_to_file_exclusive(
    test_data: Callable[[Dataset, Schema], bytes],
    tmp_path: Path,
) -> None:
    """
    Test that the exclusive write mode correctly rejects an existing file path.
    """
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)
    dbnstore = DBNStore.from_bytes(data=stub_data)
    dbn_path = tmp_path / "my_test.dbn"
    dbnstore.to_file(path=dbn_path)

    # Act, Assert
    with pytest.raises(FileExistsError):
        dbnstore.to_file(path=dbn_path, mode="x")


@pytest.mark.parametrize(
    "compression",
    [
        Compression.NONE,
        Compression.ZSTD,
    ],
)
def test_to_file_compression(
    test_data: Callable[[Dataset, Schema], bytes],
    tmp_path: Path,
    compression: Compression,
) -> None:
    """
    Test that specifying a compression for DBNStore.to_file writes the desired
    compression mode.
    """
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)
    dbnstore = DBNStore.from_bytes(data=stub_data)
    dbn_path = tmp_path / "my_test.dbn"
    dbnstore.to_file(
        path=dbn_path,
        compression=compression,
    )

    # Act, Assert
    new_store = databento.read_dbn(dbn_path)
    assert new_store.compression == compression


def test_to_csv_overwrite(
    test_data: Callable[[Dataset, Schema], bytes],
    tmp_path: Path,
) -> None:
    """
    Test that the default write mode allows files to be overwritten.
    """
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)
    dbnstore = DBNStore.from_bytes(data=stub_data)
    csv_path = tmp_path / "my_test.csv"
    dbnstore.to_csv(path=csv_path)
    assert csv_path.stat().st_size == 623

    # Act
    dbnstore.to_csv(path=csv_path)

    # Assert
    assert csv_path.exists()
    assert csv_path.stat().st_size == 623


def test_to_csv_exclusive(
    test_data: Callable[[Dataset, Schema], bytes],
    tmp_path: Path,
) -> None:
    """
    Test that the exclusive write mode correctly rejects an existing file path.
    """
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)
    dbnstore = DBNStore.from_bytes(data=stub_data)
    csv_path = tmp_path / "my_test.csv"
    dbnstore.to_csv(path=csv_path)

    # Act, Assert
    with pytest.raises(FileExistsError):
        dbnstore.to_csv(path=csv_path, mode="x")


def test_to_json_overwrite(
    test_data: Callable[[Dataset, Schema], bytes],
    tmp_path: Path,
) -> None:
    """
    Test that the default write mode allows files to be overwritten.
    """
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)
    dbnstore = DBNStore.from_bytes(data=stub_data)
    json_path = tmp_path / "my_test.json"
    dbnstore.to_json(path=json_path)
    assert json_path.stat().st_size == 1216

    # Act
    dbnstore.to_json(path=json_path)

    # Assert
    assert json_path.exists()
    assert json_path.stat().st_size == 1216


def test_to_json_exclusive(
    test_data: Callable[[Dataset, Schema], bytes],
    tmp_path: Path,
) -> None:
    """
    Test that the exclusive write mode correctly rejects an existing file path.
    """
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)
    dbnstore = DBNStore.from_bytes(data=stub_data)
    json_path = tmp_path / "my_test.json"
    dbnstore.to_json(path=json_path)

    # Act, Assert
    with pytest.raises(FileExistsError):
        dbnstore.to_json(path=json_path, mode="x")


def test_to_parquet_overwrite(
    test_data: Callable[[Dataset, Schema], bytes],
    tmp_path: Path,
) -> None:
    """
    Test that the default write mode allows files to be overwritten.
    """
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)
    dbnstore = DBNStore.from_bytes(data=stub_data)
    parquet_path = tmp_path / "my_test.parquet"
    dbnstore.to_parquet(path=parquet_path)
    parquet_size = parquet_path.stat().st_size

    # Act
    dbnstore.to_parquet(path=parquet_path)

    # Assert
    assert parquet_size > 0  # Should be about ~9000 bytes
    assert parquet_path.exists()
    assert parquet_path.stat().st_size == parquet_size


def test_to_parquet_exclusive(
    test_data: Callable[[Dataset, Schema], bytes],
    tmp_path: Path,
) -> None:
    """
    Test that the exclusive write mode correctly rejects an existing file path.
    """
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)
    dbnstore = DBNStore.from_bytes(data=stub_data)
    parquet_path = tmp_path / "my_test.parquet"
    dbnstore.to_parquet(path=parquet_path)

    # Act, Assert
    with pytest.raises(FileExistsError):
        dbnstore.to_parquet(path=parquet_path, mode="x")


def test_to_ndarray_with_stub_data_returns_expected_array(
    test_data: Callable[[Dataset, Schema], bytes],
) -> None:
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)
    data = DBNStore.from_bytes(data=stub_data)

    # Act
    array = data.to_ndarray()

    # Assert
    assert isinstance(array, np.ndarray)
    assert str(array) == (
        "[(14, 160, 1, 5482, 1609099225061045683, 647784248135, 3675750000000, 2, 40, 0, b'A', b'B', 1609113600000000000, 0, 1180)\n"
        " (14, 160, 1, 5482, 1609099225061045683, 647782686353, 3675500000000, 1, 40, 0, b'A', b'B', 1609113600000000000, 0, 1160)\n"
        " (14, 160, 1, 5482, 1609099225061045683, 647782884482, 3675250000000, 1, 40, 0, b'A', b'B', 1609113600000000000, 0, 1166)\n"
        " (14, 160, 1, 5482, 1609099225061045683, 647782912367, 3675000000000, 1, 40, 0, b'A', b'B', 1609113600000000000, 0, 1166)]"
    )


def test_iterator_produces_expected_data(
    test_data: Callable[[Dataset, Schema], bytes],
) -> None:
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)
    data = DBNStore.from_bytes(data=stub_data)

    # Act (consume iterator)
    handler = collections.deque(data)

    # Assert
    assert len(handler) == 4


def test_replay_with_stub_data_record_passes_to_callback(
    test_data: Callable[[Dataset, Schema], bytes],
) -> None:
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)
    data = DBNStore.from_bytes(data=stub_data)

    handler: list[DBNRecord] = []

    # Act
    data.replay(callback=handler.append)
    record: DBNRecord = handler[0]

    # Assert
    assert isinstance(record, MBOMsg)
    assert record.rtype == 160
    assert record.rtype == 160
    assert record.publisher_id == 1
    assert record.instrument_id == 5482
    assert record.ts_event == 1609099225061045683
    assert record.order_id == 647784248135
    assert record.price == 3675750000000
    assert record.size == 2
    assert record.flags == 40
    assert record.channel_id == 0
    assert record.action == "A"
    assert record.side == "B"
    assert record.ts_recv == 1609113600000000000
    assert record.ts_in_delta == 0
    assert record.sequence == 1180


@pytest.mark.parametrize(
    "schema",
    [
        s
        for s in Schema.variants()
        if s
        not in (
            Schema.OHLCV_1H,
            Schema.OHLCV_1D,
            Schema.DEFINITION,
            Schema.STATISTICS,
        )
    ],
)
def test_to_df_across_schemas_returns_identical_dimension_dfs(
    test_data: Callable[[Dataset, Schema], bytes],
    schema: Schema,
) -> None:
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, schema)
    data = DBNStore.from_bytes(data=stub_data)

    # Act
    df = data.to_df()

    # Assert
    assert list(df.columns) == list(df.columns)
    assert len(df) == 4


def test_to_df_with_mbo_data_returns_expected_record(
    test_data: Callable[[Dataset, Schema], bytes],
) -> None:
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)
    data = DBNStore.from_bytes(data=stub_data)

    # Act
    df = data.to_df(
        pretty_ts=False,
        price_type="fixed",
        map_symbols=False,
    )

    # Assert
    assert len(df) == 4
    assert df.index.name == "ts_recv"
    assert df.index.values[0] == 1609113600000000000
    assert df.iloc[0]["ts_event"] == 1609099225061045683
    assert df.iloc[0]["rtype"] == 160
    assert df.iloc[0]["publisher_id"] == 1
    assert df.iloc[0]["instrument_id"] == 5482
    assert df.iloc[0]["action"] == "A"
    assert df.iloc[0]["side"] == "B"
    assert df.iloc[0]["price"] == 3675750000000
    assert df.iloc[0]["size"] == 2
    assert df.iloc[0]["order_id"] == 647784248135
    assert df.iloc[0]["flags"] == 40
    assert df.iloc[0]["ts_in_delta"] == 0
    assert df.iloc[0]["sequence"] == 1180


def test_to_df_with_stub_ohlcv_data_returns_expected_record(
    test_data: Callable[[Dataset, Schema], bytes],
) -> None:
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.OHLCV_1M)
    data = DBNStore.from_bytes(data=stub_data)

    # Act
    df = data.to_df(
        pretty_ts=False,
        price_type="fixed",
        map_symbols=False,
    )

    # Assert
    assert len(df) == 4
    assert df.index.name == "ts_event"
    assert df.index.values[0] == 1609113600000000000
    assert df.iloc[0]["instrument_id"] == 5482
    assert df.iloc[0]["open"] == 3_702_750_000_000
    assert df.iloc[0]["high"] == 3_704_750_000_000
    assert df.iloc[0]["low"] == 3_702_500_000_000
    assert df.iloc[0]["close"] == 3_704_750_000_000
    assert df.iloc[0]["volume"] == 306


def test_to_df_with_pretty_ts_converts_timestamps_as_expected(
    test_data: Callable[[Dataset, Schema], bytes],
) -> None:
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)
    data = DBNStore.from_bytes(data=stub_data)

    # Act
    df = data.to_df(pretty_ts=True)

    # Assert
    index0 = df.index[0]
    event0 = df["ts_event"].iloc[0]
    assert isinstance(index0, pd.Timestamp)
    assert isinstance(event0, pd.Timestamp)
    assert index0 == pd.Timestamp("2020-12-28 00:00:00.000000000+0000", tz="UTC")
    assert event0 == pd.Timestamp("2020-12-27 20:00:25.061045683+0000", tz="UTC")
    assert len(df) == 4


@pytest.mark.parametrize(
    "schema,columns",
    [
        [Schema.MBO, ["price"]],
        [Schema.TBBO, ["price", "bid_px_00", "ask_px_00"]],
        [Schema.TRADES, ["price"]],
        [Schema.MBP_1, ["price", "bid_px_00", "ask_px_00"]],
        [
            Schema.MBP_10,
            [
                "price",
                "bid_px_00",
                "bid_px_01",
                "bid_px_02",
                "bid_px_03",
                "bid_px_04",
                "bid_px_05",
                "bid_px_06",
                "bid_px_07",
                "bid_px_08",
                "bid_px_09",
                "ask_px_00",
                "ask_px_01",
                "ask_px_02",
                "ask_px_03",
                "ask_px_04",
                "ask_px_05",
                "ask_px_06",
                "ask_px_07",
                "ask_px_08",
                "ask_px_09",
            ],
        ],
    ],
)
@pytest.mark.parametrize(
    "price_type, expected_type",
    [
        ("fixed", np.integer),
        ("decimal", decimal.Decimal),
        ("float", np.floating),
    ],
)
def test_to_df_with_price_type_with_various_schemas_converts_prices_as_expected(
    test_data: Callable[[Dataset, Schema], bytes],
    schema: Schema,
    columns: list[str],
    price_type: Literal["float", "decimal"],
    expected_type: type,
) -> None:
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, schema)
    data = DBNStore.from_bytes(data=stub_data)

    # Act
    df = data.to_df(price_type=price_type)

    # Assert
    assert len(df) == 4
    for column in columns:
        assert isinstance(df[column].iloc(0)[1], expected_type)


def test_to_df_with_price_type_handles_null(
    test_data: Callable[[Dataset, Schema], bytes],
) -> None:
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.DEFINITION)
    data = DBNStore.from_bytes(data=stub_data)

    # Act
    df_plain = data.to_df(price_type="fixed")
    df_pretty = data.to_df(price_type="float")

    # Assert
    assert all(df_plain["strike_price"] == 9223372036854775807)
    assert all(np.isnan(df_pretty["strike_price"]))


def test_to_df_with_price_type_invalid(
    test_data: Callable[[Dataset, Schema], bytes],
) -> None:
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.DEFINITION)
    data = DBNStore.from_bytes(data=stub_data)

    # Act, Assert
    with pytest.raises(ValueError):
        data.to_df(price_type="US/Eastern")


@pytest.mark.parametrize(
    "dataset",
    [
        Dataset.GLBX_MDP3,
        Dataset.XNAS_ITCH,
        Dataset.OPRA_PILLAR,
        Dataset.EQUS_MINI,
        Dataset.IFEU_IMPACT,
        Dataset.NDEX_IMPACT,
    ],
)
@pytest.mark.parametrize(
    "schema",
    [pytest.param(schema, id=str(schema)) for schema in Schema.variants()],
)
@pytest.mark.parametrize(
    "price_type",
    [
        "fixed",
        "float",
    ],
)
@pytest.mark.parametrize(
    "map_symbols",
    [
        True,
        False,
    ],
)
def test_to_parquet(
    tmp_path: Path,
    test_data: Callable[[Dataset, Schema], bytes],
    dataset: Dataset,
    schema: Schema,
    price_type: Literal["fixed", "float"],
    map_symbols: bool,
) -> None:
    # Arrange
    stub_data = test_data(dataset, schema)
    data = DBNStore.from_bytes(data=stub_data)
    parquet_file = tmp_path / "test.parquet"

    # Act
    expected = data.to_df(
        price_type=price_type,
        map_symbols=map_symbols,
    )
    data.to_parquet(
        parquet_file,
        price_type=price_type,
        map_symbols=map_symbols,
    )
    actual = pd.read_parquet(parquet_file)

    # Assert
    # Undefined fixed prices are null in parquet and UNDEF_PRICE in `to_df`
    price_fields = SCHEMA_STRUCT_MAP[schema]._price_fields
    expected[price_fields] = expected[price_fields].replace(UNDEF_PRICE, np.nan)
    pd.testing.assert_frame_equal(actual, expected)


@pytest.mark.parametrize(
    "dataset",
    [
        Dataset.GLBX_MDP3,
        Dataset.XNAS_ITCH,
        Dataset.OPRA_PILLAR,
        Dataset.EQUS_MINI,
        Dataset.IFEU_IMPACT,
        Dataset.NDEX_IMPACT,
    ],
)
@pytest.mark.parametrize(
    "schema",
    [pytest.param(schema, id=str(schema)) for schema in Schema.variants()],
)
@pytest.mark.parametrize(
    "price_type",
    [
        "fixed",
        "float",
    ],
)
@pytest.mark.parametrize(
    "map_symbols",
    [
        True,
        False,
    ],
)
def test_to_parquet_read_with_polars(
    tmp_path: Path,
    test_data: Callable[[Dataset, Schema], bytes],
    dataset: Dataset,
    schema: Schema,
    price_type: Literal["fixed", "float"],
    map_symbols: bool,
) -> None:
    # Arrange
    stub_data = test_data(dataset, schema)
    data = DBNStore.from_bytes(data=stub_data)
    parquet_file = tmp_path / "test.parquet"

    # Act
    expected = data.to_pl(
        price_type=price_type,
        map_symbols=map_symbols,
    )
    data.to_parquet(
        parquet_file,
        price_type=price_type,
        map_symbols=map_symbols,
    )
    actual = pl.read_parquet(parquet_file)

    # Assert
    polars.testing.assert_frame_equal(actual, expected)


def test_to_parquet_writes_zstd_with_dbn_metadata(
    tmp_path: Path,
    test_data: Callable[[Dataset, Schema], bytes],
) -> None:
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)
    data = DBNStore.from_bytes(data=stub_data)
    parquet_file = tmp_path / "test.parquet"

    # Act
    data.to_parquet(parquet_file)

    # Assert
    parquet = pq.ParquetFile(parquet_file)
    assert parquet.schema_arrow.names[0] == "ts_recv"
    assert b"databento:metadata" in parquet.schema_arrow.metadata
    assert parquet.metadata.row_group(0).column(0).compression == "ZSTD"


def test_to_parquet_pretty_ts_false_raises(
    tmp_path: Path,
    test_data: Callable[[Dataset, Schema], bytes],
) -> None:
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)
    data = DBNStore.from_bytes(data=stub_data)

    # Act, Assert
    with pytest.raises(ValueError, match="pretty_ts"):
        data.to_parquet(tmp_path / "test.parquet", pretty_ts=False)


def test_to_parquet_kwargs_raises(
    tmp_path: Path,
    test_data: Callable[[Dataset, Schema], bytes],
) -> None:
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)
    data = DBNStore.from_bytes(data=stub_data)

    # Act, Assert
    with pytest.raises(TypeError):
        data.to_parquet(  # type: ignore [call-arg]
            tmp_path / "test.parquet",
            compression="zstd",
        )


def _to_df_as_polars(df: pd.DataFrame, schema: Schema) -> pl.DataFrame:
    # `to_df` marks undefined values with NaN or sentinels where `to_pl` uses null
    struct = SCHEMA_STRUCT_MAP[schema]
    frame = pl.from_pandas(df.reset_index(), nan_to_null=True)
    prices = pl.col(struct._price_fields)
    timestamps = pl.col(
        [name for name in struct._timestamp_fields if frame.schema[name] == pl.UInt64],
    )
    return frame.with_columns(
        pl.when(prices != UNDEF_PRICE).then(prices),
        pl.when(timestamps != UNDEF_TIMESTAMP).then(timestamps),
    )


@pytest.mark.parametrize(
    "dataset",
    [
        Dataset.GLBX_MDP3,
        Dataset.XNAS_ITCH,
        Dataset.OPRA_PILLAR,
        Dataset.EQUS_MINI,
        Dataset.IFEU_IMPACT,
        Dataset.NDEX_IMPACT,
    ],
)
@pytest.mark.parametrize(
    "schema",
    [pytest.param(schema, id=str(schema)) for schema in Schema.variants()],
)
@pytest.mark.parametrize(
    "price_type",
    [
        "fixed",
        "float",
    ],
)
@pytest.mark.parametrize(
    "pretty_ts",
    [
        True,
        False,
    ],
)
@pytest.mark.parametrize(
    "map_symbols",
    [
        True,
        False,
    ],
)
def test_to_pl_matches_to_df(
    test_data: Callable[[Dataset, Schema], bytes],
    dataset: Dataset,
    schema: Schema,
    price_type: Literal["fixed", "float"],
    pretty_ts: bool,
    map_symbols: bool,
) -> None:
    # Arrange
    stub_data = test_data(dataset, schema)
    data = DBNStore.from_bytes(data=stub_data)

    # Act
    expected = data.to_df(
        price_type=price_type,
        pretty_ts=pretty_ts,
        map_symbols=map_symbols,
    )
    actual = data.to_pl(
        price_type=price_type,
        pretty_ts=pretty_ts,
        map_symbols=map_symbols,
    )

    # Assert
    polars.testing.assert_frame_equal(actual, _to_df_as_polars(expected, schema))


@pytest.mark.parametrize(
    "dataset",
    [
        Dataset.GLBX_MDP3,
        Dataset.XNAS_ITCH,
        Dataset.OPRA_PILLAR,
        Dataset.EQUS_MINI,
        Dataset.IFEU_IMPACT,
        Dataset.NDEX_IMPACT,
    ],
)
@pytest.mark.parametrize(
    "schema",
    [pytest.param(schema, id=str(schema)) for schema in Schema.variants()],
)
def test_to_pl_decimal_matches_to_df(
    test_data: Callable[[Dataset, Schema], bytes],
    dataset: Dataset,
    schema: Schema,
) -> None:
    # Arrange
    stub_data = test_data(dataset, schema)
    data = DBNStore.from_bytes(data=stub_data)

    # Act
    expected = data.to_df(price_type="decimal").reset_index()
    actual = data.to_pl(price_type="decimal")

    # Assert
    assert actual.columns == list(expected.columns)
    for column in actual.select(pl.col(pl.Decimal)).columns:
        assert actual[column].to_list() == [
            None if value.is_nan() else value for value in expected[column]
        ]


@pytest.mark.parametrize(
    "timezone",
    [
        "US/Central",
        ZoneInfo("Asia/Dubai"),
        dt.UTC,
    ],
)
def test_to_pl_with_timezone(
    test_data_path: Callable[[Dataset, Schema], Path],
    timezone: str | dt.tzinfo,
) -> None:
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, Schema.DEFINITION))

    # Act
    df = dbnstore.to_pl(tz=timezone)

    # Assert
    expected = dbnstore.to_df(tz=timezone).reset_index()
    for field in SCHEMA_STRUCT_MAP[Schema.DEFINITION]._timestamp_fields:
        polars.testing.assert_series_equal(df[field], pl.from_pandas(expected[field]))


@pytest.mark.parametrize(
    "schema",
    [pytest.param(schema, id=str(schema)) for schema in Schema.variants()],
)
@pytest.mark.parametrize(
    "count",
    [
        1,
        2,
        3,
    ],
)
def test_to_pl_with_count(
    schema: Schema,
    test_data_path: Callable[[Dataset, Schema], Path],
    count: int,
) -> None:
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, schema))

    # Act
    expected = dbnstore.to_pl()
    frames = list(dbnstore.to_pl(count=count))

    # Assert
    assert [len(frame) for frame in frames[:-1]] == [count] * (len(frames) - 1)
    assert 0 < len(frames[-1]) <= count
    polars.testing.assert_frame_equal(pl.concat(frames), expected)


def test_to_pl_with_schema_live(
    live_test_data_path: Path,
) -> None:
    # Arrange
    dbnstore = DBNStore.from_file(path=live_test_data_path)

    # Act
    df = dbnstore.to_pl(schema=Schema.STATISTICS)

    # Assert
    assert len(df) == len(dbnstore.to_df(schema=Schema.STATISTICS))


@pytest.mark.parametrize(
    "schema",
    [pytest.param(schema, id=str(schema)) for schema in Schema.variants()],
)
@pytest.mark.parametrize(
    "from_bytes",
    [
        True,
        False,
    ],
)
def test_to_pl_lazy_matches_eager(
    test_data_path: Callable[[Dataset, Schema], Path],
    schema: Schema,
    from_bytes: bool,
) -> None:
    # Arrange
    path = test_data_path(Dataset.GLBX_MDP3, schema)
    dbnstore = (
        DBNStore.from_bytes(data=path.read_bytes()) if from_bytes else DBNStore.from_file(path=path)
    )
    expected = dbnstore.to_pl()

    # Act
    lf = dbnstore.to_pl(lazy=True)

    # Assert
    assert lf.collect_schema() == expected.schema
    polars.testing.assert_frame_equal(lf.collect(), expected)
    polars.testing.assert_frame_equal(lf.collect(), expected)


def test_to_pl_lazy_applies_query(
    test_data_path: Callable[[Dataset, Schema], Path],
) -> None:
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, Schema.MBO))
    expected = dbnstore.to_pl()

    def query(df: pl.LazyFrame) -> pl.LazyFrame:
        return df.filter(pl.col("price") < 3675.5).select("side", "size").head(1)

    # Act
    actual = query(dbnstore.to_pl(lazy=True)).collect()

    # Assert
    assert len(actual) == 1
    polars.testing.assert_frame_equal(actual, query(expected.lazy()).collect())


def test_to_pl_lazy_concurrent_scans(
    test_data_path: Callable[[Dataset, Schema], Path],
) -> None:
    # Arrange
    compressed = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, Schema.MBO))
    dbnstore = DBNStore.from_bytes(data=compressed.reader.read())
    expected = dbnstore.to_pl()
    lf = dbnstore.to_pl(lazy=True)

    # Act
    # The scans race, so a single collect only catches shared-reader corruption some of the time
    actuals = [pl.concat([lf.head(2), lf.tail(2)]).collect() for _ in range(20)]

    # Assert
    for actual in actuals:
        polars.testing.assert_frame_equal(actual, pl.concat([expected.head(2), expected.tail(2)]))


def test_to_pl_lazy_with_count_raises(
    test_data_path: Callable[[Dataset, Schema], Path],
) -> None:
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, Schema.MBO))

    # Act, Assert
    with pytest.raises(ValueError, match="cannot be combined"):
        dbnstore.to_pl(count=1, lazy=True)  # type: ignore[call-overload]


def test_to_pl_without_polars_raises(
    monkeypatch: pytest.MonkeyPatch,
    test_data_path: Callable[[Dataset, Schema], Path],
) -> None:
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, Schema.MBO))
    monkeypatch.setitem(sys.modules, "polars", None)

    # Act, Assert
    with pytest.raises(ImportError, match=r"pip install databento\[polars\]"):
        dbnstore.to_pl()


@pytest.mark.parametrize(
    "expected_schema",
    [pytest.param(schema, id=str(schema)) for schema in Schema.variants()],
)
def test_from_file_given_various_paths_returns_expected_metadata(
    test_data_path: Callable[[Dataset, Schema], Path],
    expected_schema: Schema,
) -> None:
    # Arrange
    path = test_data_path(Dataset.GLBX_MDP3, expected_schema)

    # Act
    data = DBNStore.from_file(path=path)

    # Assert
    assert data.schema == expected_schema


def test_read_dbn_alias(
    test_data_path: Callable[[Dataset, Schema], Path],
) -> None:
    # Arrange
    path = test_data_path(Dataset.GLBX_MDP3, Schema.MBO)

    # Act
    data = databento.read_dbn(path=path)

    # Assert
    assert data.schema == Schema.MBO
    assert len(data.to_ndarray()) == 4


def test_mbo_to_csv_writes_expected_file_to_disk(
    test_data_path: Callable[[Dataset, Schema], Path],
    tmp_path: Path,
) -> None:
    # Arrange
    data = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, Schema.MBO))

    path = tmp_path / "test.my_mbo.csv"

    # Act
    data.to_csv(
        path,
        pretty_ts=False,
        pretty_px=False,
        map_symbols=False,
    )

    # Assert
    written = path.read_text()
    expected = (
        "ts_recv,ts_event,rtype,publisher_id,instrument_id,action,side,price,size,channel_id,order_id,flags,ts_in_delta,sequence\n"
        "1609113600000000000,1609099225061045683,160,1,5482,A,B,3675750000000,2,0,647784248135,40,0,1180\n"
        "1609113600000000000,1609099225061045683,160,1,5482,A,B,3675500000000,1,0,647782686353,40,0,1160\n"
        "1609113600000000000,1609099225061045683,160,1,5482,A,B,3675250000000,1,0,647782884482,40,0,1166\n"
        "1609113600000000000,1609099225061045683,160,1,5482,A,B,3675000000000,1,0,647782912367,40,0,1166\n"
    )

    assert written == expected


def test_mbp_1_to_csv_with_no_options_writes_expected_file_to_disk(
    test_data_path: Callable[[Dataset, Schema], Path],
    tmp_path: Path,
) -> None:
    # Arrange
    data = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, Schema.MBP_1))

    path = tmp_path / "test.my_mbo.csv"

    # Act
    data.to_csv(
        path,
        pretty_ts=False,
        pretty_px=False,
        map_symbols=False,
    )

    # Assert
    written = path.read_text()
    expected = (
        "ts_recv,ts_event,rtype,publisher_id,instrument_id,action,side,depth,price,size,flags,ts_in_delta,sequence,bid_px_00,ask_px_00,bid_sz_00,ask_sz_00,bid_ct_00,ask_ct_00\n"
        "1609113600006150193,1609113600005871213,1,1,5482,A,B,0,3702250000000,1,130,26128,145805,3702250000000,3702750000000,19,13,11,13\n"
        "1609113600062687776,1609113600062570311,1,1,5482,A,B,0,3702250000000,1,130,17256,145827,3702250000000,3702750000000,20,13,12,13\n"
        "1609113600076130343,1609113600076022275,1,1,5482,A,A,0,3702750000000,1,130,17470,145852,3702250000000,3702750000000,20,14,12,14\n"
        "1609113600076436915,1609113600076339855,1,1,5482,A,B,0,3702250000000,1,130,17409,145853,3702250000000,3702750000000,21,14,13,14\n"
    )

    assert written == expected


def test_mbp_1_to_csv_with_all_options_writes_expected_file_to_disk(
    test_data_path: Callable[[Dataset, Schema], Path],
    tmp_path: Path,
) -> None:
    # Arrange
    data = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, Schema.MBP_1))

    path = tmp_path / "test.my_mbo.csv"

    # Act
    data.to_csv(
        path,
        pretty_ts=True,
        pretty_px=True,
        map_symbols=True,
    )

    # Assert
    written = path.read_text()
    expected = (
        "ts_recv,ts_event,rtype,publisher_id,instrument_id,action,side,depth,price,size,flags,ts_in_delta,sequence,bid_px_00,ask_px_00,bid_sz_00,ask_sz_00,bid_ct_00,ask_ct_00,symbol\n"
        "2020-12-28T00:00:00.006150193Z,2020-12-28T00:00:00.005871213Z,1,1,5482,A,B,0,3702.250000000,1,130,26128,145805,3702.250000000,3702.750000000,19,13,11,13,ESH1\n"
        "2020-12-28T00:00:00.062687776Z,2020-12-28T00:00:00.062570311Z,1,1,5482,A,B,0,3702.250000000,1,130,17256,145827,3702.250000000,3702.750000000,20,13,12,13,ESH1\n"
        "2020-12-28T00:00:00.076130343Z,2020-12-28T00:00:00.076022275Z,1,1,5482,A,A,0,3702.750000000,1,130,17470,145852,3702.250000000,3702.750000000,20,14,12,14,ESH1\n"
        "2020-12-28T00:00:00.076436915Z,2020-12-28T00:00:00.076339855Z,1,1,5482,A,B,0,3702.250000000,1,130,17409,145853,3702.250000000,3702.750000000,21,14,13,14,ESH1\n"
    )

    assert written == expected


def test_mbo_to_json_with_no_options_writes_expected_file_to_disk(
    test_data_path: Callable[[Dataset, Schema], Path],
    tmp_path: Path,
) -> None:
    # Arrange
    data = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, Schema.MBO))

    path = tmp_path / "test.my_mbo.json"

    # Act
    data.to_json(
        path,
        pretty_ts=False,
        pretty_px=False,
        map_symbols=False,
    )

    # Assert
    written = path.read_text()
    expected = (
        '{"ts_recv":"1609113600000000000","hd":{"ts_event":"1609099225061045683","rtype":160,"publisher_id":1,"instrument_id":5482},"action":"A","side":"B","price":"3675750000000","size":2,"channel_id":0,"order_id":"647784248135","flags":40,"ts_in_delta":0,"sequence":1180}\n'
        '{"ts_recv":"1609113600000000000","hd":{"ts_event":"1609099225061045683","rtype":160,"publisher_id":1,"instrument_id":5482},"action":"A","side":"B","price":"3675500000000","size":1,"channel_id":0,"order_id":"647782686353","flags":40,"ts_in_delta":0,"sequence":1160}\n'
        '{"ts_recv":"1609113600000000000","hd":{"ts_event":"1609099225061045683","rtype":160,"publisher_id":1,"instrument_id":5482},"action":"A","side":"B","price":"3675250000000","size":1,"channel_id":0,"order_id":"647782884482","flags":40,"ts_in_delta":0,"sequence":1166}\n'
        '{"ts_recv":"1609113600000000000","hd":{"ts_event":"1609099225061045683","rtype":160,"publisher_id":1,"instrument_id":5482},"action":"A","side":"B","price":"3675000000000","size":1,"channel_id":0,"order_id":"647782912367","flags":40,"ts_in_delta":0,"sequence":1166}\n'
    )

    assert written == expected


def test_mbo_to_json_with_all_options_writes_expected_file_to_disk(
    test_data_path: Callable[[Dataset, Schema], Path],
    tmp_path: Path,
) -> None:
    # Arrange
    data = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, Schema.MBO))

    path = tmp_path / "test.my_mbo.json"

    # Act
    data.to_json(
        path,
        pretty_ts=True,
        pretty_px=True,
        map_symbols=True,
    )

    # Assert
    written = path.read_text()
    expected = (
        '{"ts_recv":"2020-12-28T00:00:00.000000000Z","hd":{"ts_event":"2020-12-27T20:00:25.061045683Z","rtype":160,"publisher_id":1,"instrument_id":5482},"action":"A","side":"B","price":"3675.750000000","size":2,"channel_id":0,"order_id":"647784248135","flags":40,"ts_in_delta":0,"sequence":1180,"symbol":"ESH1"}\n'
        '{"ts_recv":"2020-12-28T00:00:00.000000000Z","hd":{"ts_event":"2020-12-27T20:00:25.061045683Z","rtype":160,"publisher_id":1,"instrument_id":5482},"action":"A","side":"B","price":"3675.500000000","size":1,"channel_id":0,"order_id":"647782686353","flags":40,"ts_in_delta":0,"sequence":1160,"symbol":"ESH1"}\n'
        '{"ts_recv":"2020-12-28T00:00:00.000000000Z","hd":{"ts_event":"2020-12-27T20:00:25.061045683Z","rtype":160,"publisher_id":1,"instrument_id":5482},"action":"A","side":"B","price":"3675.250000000","size":1,"channel_id":0,"order_id":"647782884482","flags":40,"ts_in_delta":0,"sequence":1166,"symbol":"ESH1"}\n'
        '{"ts_recv":"2020-12-28T00:00:00.000000000Z","hd":{"ts_event":"2020-12-27T20:00:25.061045683Z","rtype":160,"publisher_id":1,"instrument_id":5482},"action":"A","side":"B","price":"3675.000000000","size":1,"channel_id":0,"order_id":"647782912367","flags":40,"ts_in_delta":0,"sequence":1166,"symbol":"ESH1"}\n'
    )
    assert written == expected


def test_mbp_1_to_json_with_no_options_writes_expected_file_to_disk(
    test_data_path: Callable[[Dataset, Schema], Path],
    tmp_path: Path,
) -> None:
    # Arrange
    data = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, Schema.MBP_1))

    path = tmp_path / "test.my_mbo.json"

    # Act
    data.to_json(
        path,
        pretty_ts=False,
        pretty_px=False,
        map_symbols=False,
    )

    # Assert
    written = path.read_text()
    expected = (
        '{"ts_recv":"1609113600006150193","hd":{"ts_event":"1609113600005871213","rtype":1,"publisher_id":1,"instrument_id":5482},"action":"A","side":"B","depth":0,"price":"3702250000000","size":1,"flags":130,"ts_in_delta":26128,"sequence":145805,"levels":[{"bid_px":"3702250000000","ask_px":"3702750000000","bid_sz":19,"ask_sz":13,"bid_ct":11,"ask_ct":13}]}\n'
        '{"ts_recv":"1609113600062687776","hd":{"ts_event":"1609113600062570311","rtype":1,"publisher_id":1,"instrument_id":5482},"action":"A","side":"B","depth":0,"price":"3702250000000","size":1,"flags":130,"ts_in_delta":17256,"sequence":145827,"levels":[{"bid_px":"3702250000000","ask_px":"3702750000000","bid_sz":20,"ask_sz":13,"bid_ct":12,"ask_ct":13}]}\n'
        '{"ts_recv":"1609113600076130343","hd":{"ts_event":"1609113600076022275","rtype":1,"publisher_id":1,"instrument_id":5482},"action":"A","side":"A","depth":0,"price":"3702750000000","size":1,"flags":130,"ts_in_delta":17470,"sequence":145852,"levels":[{"bid_px":"3702250000000","ask_px":"3702750000000","bid_sz":20,"ask_sz":14,"bid_ct":12,"ask_ct":14}]}\n'
        '{"ts_recv":"1609113600076436915","hd":{"ts_event":"1609113600076339855","rtype":1,"publisher_id":1,"instrument_id":5482},"action":"A","side":"B","depth":0,"price":"3702250000000","size":1,"flags":130,"ts_in_delta":17409,"sequence":145853,"levels":[{"bid_px":"3702250000000","ask_px":"3702750000000","bid_sz":21,"ask_sz":14,"bid_ct":13,"ask_ct":14}]}\n'
    )

    assert written == expected


def test_mbp_1_to_json_with_all_options_writes_expected_file_to_disk(
    test_data_path: Callable[[Dataset, Schema], Path],
    tmp_path: Path,
) -> None:
    # Arrange
    data = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, Schema.MBP_1))

    path = tmp_path / "test.my_mbo.json"

    # Act
    data.to_json(
        path,
        pretty_ts=True,
        pretty_px=True,
        map_symbols=True,
    )

    # Assert
    written = path.read_text()
    expected = (
        '{"ts_recv":"2020-12-28T00:00:00.006150193Z","hd":{"ts_event":"2020-12-28T00:00:00.005871213Z","rtype":1,"publisher_id":1,"instrument_id":5482},"action":"A","side":"B","depth":0,"price":"3702.250000000","size":1,"flags":130,"ts_in_delta":26128,"sequence":145805,"levels":[{"bid_px":"3702.250000000","ask_px":"3702.750000000","bid_sz":19,"ask_sz":13,"bid_ct":11,"ask_ct":13}],"symbol":"ESH1"}\n'
        '{"ts_recv":"2020-12-28T00:00:00.062687776Z","hd":{"ts_event":"2020-12-28T00:00:00.062570311Z","rtype":1,"publisher_id":1,"instrument_id":5482},"action":"A","side":"B","depth":0,"price":"3702.250000000","size":1,"flags":130,"ts_in_delta":17256,"sequence":145827,"levels":[{"bid_px":"3702.250000000","ask_px":"3702.750000000","bid_sz":20,"ask_sz":13,"bid_ct":12,"ask_ct":13}],"symbol":"ESH1"}\n'
        '{"ts_recv":"2020-12-28T00:00:00.076130343Z","hd":{"ts_event":"2020-12-28T00:00:00.076022275Z","rtype":1,"publisher_id":1,"instrument_id":5482},"action":"A","side":"A","depth":0,"price":"3702.750000000","size":1,"flags":130,"ts_in_delta":17470,"sequence":145852,"levels":[{"bid_px":"3702.250000000","ask_px":"3702.750000000","bid_sz":20,"ask_sz":14,"bid_ct":12,"ask_ct":14}],"symbol":"ESH1"}\n'
        '{"ts_recv":"2020-12-28T00:00:00.076436915Z","hd":{"ts_event":"2020-12-28T00:00:00.076339855Z","rtype":1,"publisher_id":1,"instrument_id":5482},"action":"A","side":"B","depth":0,"price":"3702.250000000","size":1,"flags":130,"ts_in_delta":17409,"sequence":145853,"levels":[{"bid_px":"3702.250000000","ask_px":"3702.750000000","bid_sz":21,"ask_sz":14,"bid_ct":13,"ask_ct":14}],"symbol":"ESH1"}\n'
    )

    assert written == expected


@pytest.mark.parametrize(
    "schema",
    [pytest.param(schema, id=str(schema)) for schema in Schema.variants()],
)
def test_dbnstore_repr(
    test_data: Callable[[Dataset, Schema], bytes],
    schema: Schema,
) -> None:
    """
    Check that a more meaningful string is returned when calling `repr()` on a
    DBNStore.
    """
    # Arrange
    stub_data = test_data(Dataset.GLBX_MDP3, schema)

    # Act
    dbnstore = DBNStore.from_bytes(data=stub_data)

    # Assert
    assert repr(dbnstore) == f"<DBNStore(schema={schema})>"


def test_dbnstore_iterable(
    test_data: Callable[[Dataset, Schema], bytes],
) -> None:
    """
    Tests the DBNStore iterable implementation to ensure records can be
    accessed by iteration.
    """
    # Arrange, Act
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)
    dbnstore = DBNStore.from_bytes(data=stub_data)

    record_list: list[DBNRecord] = list(dbnstore)
    first: MBOMsg = record_list[0]  # type: ignore [assignment]
    second: MBOMsg = record_list[1]  # type: ignore [assignment]

    # Assert
    assert first.rtype == 160
    assert first.rtype == 160
    assert first.publisher_id == 1
    assert first.instrument_id == 5482
    assert first.ts_event == 1609099225061045683
    assert first.order_id == 647784248135
    assert first.price == 3675750000000
    assert first.size == 2
    assert first.flags == 40
    assert first.channel_id == 0
    assert first.action == "A"
    assert first.side == "B"
    assert first.ts_recv == 1609113600000000000
    assert first.ts_in_delta == 0
    assert first.sequence == 1180

    assert second.rtype == 160
    assert second.rtype == 160
    assert second.publisher_id == 1
    assert second.instrument_id == 5482
    assert second.ts_event == 1609099225061045683
    assert second.order_id == 647782686353
    assert second.price == 3675500000000
    assert second.size == 1
    assert second.flags == 40
    assert second.channel_id == 0
    assert second.action == "A"
    assert second.side == "B"
    assert second.ts_recv == 1609113600000000000
    assert second.ts_in_delta == 0
    assert second.sequence == 1160


def test_dbnstore_iterable_parallel(
    test_data: Callable[[Dataset, Schema], bytes],
) -> None:
    """
    Tests the DBNStore iterable implementation to ensure iterators are not
    stateful.

    For example, calling next() on one iterator does not affect another.

    """
    # Arrange, Act
    stub_data = test_data(Dataset.GLBX_MDP3, Schema.MBO)
    dbnstore = DBNStore.from_bytes(data=stub_data)

    first = iter(dbnstore)
    second = iter(dbnstore)

    # Assert
    assert next(first) == next(second)
    assert next(first) == next(second)


@pytest.mark.parametrize(
    "schema",
    [pytest.param(schema, id=str(schema)) for schema in Schema.variants()],
)
def test_dbnstore_compression_equality(
    test_data: Callable[[Dataset, Schema], bytes],
    schema: Schema,
) -> None:
    """
    Test that a DBNStore constructed from compressed data contains the same
    records as an uncompressed version.

    Note that stub data is compressed with zstandard by default.

    """
    # Arrange
    zstd_stub_data = test_data(Dataset.GLBX_MDP3, schema)
    dbn_stub_data = zstd.decompress(zstd_stub_data)

    # Act
    zstd_dbnstore = DBNStore.from_bytes(zstd_stub_data)
    dbn_dbnstore = DBNStore.from_bytes(dbn_stub_data)

    # Assert
    assert len(zstd_dbnstore.to_ndarray()) == len(dbn_dbnstore.to_ndarray())
    assert zstd_dbnstore.metadata == dbn_dbnstore.metadata
    assert zstd_dbnstore.reader.read() == dbn_dbnstore.reader.read()


def test_dbnstore_buffer_short(
    test_data: Callable[[Dataset, Schema], bytes],
    tmp_path: Path,
) -> None:
    """
    Test that creating a DBNStore with missing bytes emits a BentoWarning when
    decoding.
    """
    # Arrange
    dbn_stub_data = zstd.decompress(test_data(Dataset.GLBX_MDP3, Schema.MBO))

    # Act
    dbnstore = DBNStore.from_bytes(data=dbn_stub_data[:-2])

    # Assert
    with pytest.warns(BentoWarning):
        list(dbnstore)

    with pytest.warns(BentoWarning):
        dbnstore.to_ndarray()

    with pytest.warns(BentoWarning):
        dbnstore.to_df()

    with pytest.warns(BentoWarning):
        dbnstore.to_csv(tmp_path / "test.csv")

    with pytest.warns(BentoWarning):
        dbnstore.to_json(tmp_path / "test.json")

    with pytest.warns(BentoWarning):
        dbnstore.to_parquet(tmp_path / "test.parquet")


def test_dbnstore_buffer_long(
    test_data: Callable[[Dataset, Schema], bytes],
    tmp_path: Path,
) -> None:
    """
    Test that creating a DBNStore with excess bytes emits a BentoWarning when
    decoding.
    """
    # Arrange
    dbn_stub_data = zstd.decompress(test_data(Dataset.GLBX_MDP3, Schema.MBO))

    # Act
    dbn_stub_data += b"\xf0\xff"
    dbnstore = DBNStore.from_bytes(data=dbn_stub_data)

    # Assert
    with pytest.warns(BentoWarning):
        list(dbnstore)

    with pytest.warns(BentoWarning):
        dbnstore.to_ndarray()

    with pytest.warns(BentoWarning):
        dbnstore.to_df()

    with pytest.warns(BentoWarning):
        dbnstore.to_csv(tmp_path / "test.csv")

    with pytest.warns(BentoWarning):
        dbnstore.to_json(tmp_path / "test.json")

    with pytest.warns(BentoWarning):
        dbnstore.to_parquet(tmp_path / "test.parquet")


def test_dbnstore_buffer_rewind(
    test_data: Callable[[Dataset, Schema], bytes],
    tmp_path: Path,
) -> None:
    """
    Test that creating a DBNStore from a seekable buffer will rewind.
    """
    # Arrange
    dbn_stub_data = zstd.decompress(test_data(Dataset.GLBX_MDP3, Schema.MBO))

    # Act
    dbn_bytes = BytesIO()
    dbn_bytes.write(dbn_stub_data)
    dbnstore = DBNStore.from_bytes(data=dbn_bytes)

    # Assert
    assert len(dbnstore.to_df()) == 4


@pytest.mark.parametrize(
    "schema",
    [pytest.param(schema, id=str(schema)) for schema in Schema.variants()],
)
@pytest.mark.parametrize(
    "count",
    [
        1,
        2,
        3,
    ],
)
def test_dbnstore_to_ndarray_with_count(
    schema: Schema,
    test_data_path: Callable[[Dataset, Schema], Path],
    count: int,
) -> None:
    """
    Test that calling to_ndarray with count produces an identical result to
    without.
    """
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, schema))

    # Act
    expected = dbnstore.to_ndarray()
    nd_iter = dbnstore.to_ndarray(count=count)

    # Assert
    aggregator: list[np.ndarray[Any, Any]] = []
    for batch in nd_iter:
        assert len(batch) <= count
        aggregator.append(batch)

    assert np.array_equal(expected, np.concatenate(aggregator))


@pytest.mark.parametrize(
    "schema",
    [
        Schema.MBO,
        Schema.MBP_1,
        Schema.MBP_10,
        Schema.TRADES,
        Schema.OHLCV_1S,
        Schema.OHLCV_1M,
        Schema.OHLCV_1H,
        Schema.OHLCV_1D,
        Schema.DEFINITION,
        Schema.STATISTICS,
    ],
)
@pytest.mark.parametrize(
    "count",
    [
        1,
        2,
        3,
    ],
)
def test_dbnstore_to_ndarray_with_count_live(
    schema: Schema,
    live_test_data_path: Path,
    count: int,
) -> None:
    """
    Test that calling to_ndarray with count produces an identical result to
    without.
    """
    # Arrange
    dbnstore = DBNStore.from_file(live_test_data_path)

    # Act
    expected = dbnstore.to_ndarray(schema=schema)
    nd_iter = dbnstore.to_ndarray(schema=schema, count=count)

    # Assert
    aggregator: list[np.ndarray[Any, Any]] = []

    for batch in nd_iter:
        assert len(batch) <= count
        aggregator.append(batch)

    assert np.array_equal(expected, np.concatenate(aggregator))


@pytest.mark.parametrize(
    "schema",
    [pytest.param(schema, id=str(schema)) for schema in Schema.variants()],
)
def test_dbnstore_to_ndarray_with_schema(
    schema: Schema,
    test_data_path: Callable[[Dataset, Schema], Path],
) -> None:
    """
    Test that calling to_ndarray with schema produces an identical result to
    without.
    """
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, schema))

    # Act
    expected = dbnstore.to_ndarray()
    actual = dbnstore.to_ndarray(schema=schema)

    # Assert
    for i, row in enumerate(actual):
        assert row == expected[i]


def test_dbnstore_to_ndarray_tcbbo() -> None:
    """
    Test that to_ndarray uses the CMBP1Msg layout for TCBBO data.
    """
    # Arrange
    metadata = Metadata(
        dataset=Dataset.GLBX_MDP3,
        schema=Schema.TCBBO,
        start=1_764_288_000_000_000_000,
        stype_in=SType.RAW_SYMBOL,
        stype_out=SType.INSTRUMENT_ID,
        symbols=[],
        partial=[],
        not_found=[],
        mappings=[],
    )
    record = CMBP1Msg(
        rtype=RType.TCBBO,
        publisher_id=1,
        instrument_id=1,
        ts_event=1_764_288_000_000_000_000,
        price=1_000_000_000_000,
        size=1,
        action=Action.TRADE,
        side=Side.BID,
        ts_recv=1_764_288_000_000_000_000,
        ts_in_delta=25_000,
    )
    dbnstore = DBNStore.from_bytes(bytes(metadata.encode()) + bytes(record))

    # Act
    array = dbnstore.to_ndarray()

    # Assert
    assert array["action"][0] == b"T"
    assert array["ts_in_delta"][0] == 25_000


def test_dbnstore_to_ndarray_with_count_schema_mismatch(
    test_data_path: Callable[[Dataset, Schema], Path],
) -> None:
    """
    Test that calling to_ndarray with count set and a schema other than the
    schema of the DBNStore raises a ValueError.
    """
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, Schema.TRADES))

    # Act, Assert
    with pytest.raises(ValueError, match="cannot convert `trades` DBN data"):
        dbnstore.to_ndarray(
            schema=Schema.MBO,
            count=10,
        )


@pytest.mark.parametrize(
    "schema, expected_count",
    [
        (Schema.MBO, 5),
        (Schema.MBP_1, 2),
        (Schema.MBP_10, 2),
        (Schema.TRADES, 2),
        (Schema.OHLCV_1S, 2),
        (Schema.OHLCV_1M, 2),
        (Schema.OHLCV_1H, 0),
        (Schema.OHLCV_1D, 0),
        (Schema.DEFINITION, 2),
        (Schema.STATISTICS, 9),
    ],
)
def test_dbnstore_to_ndarray_with_schema_live(
    live_test_data_path: Path,
    schema: Schema,
    expected_count: int,
) -> None:
    # Arrange
    dbnstore = DBNStore.from_file(live_test_data_path)

    # Act
    array = dbnstore.to_ndarray(schema=schema)

    # Assert
    assert len(array) == expected_count


@pytest.mark.parametrize(
    "data_schema, schema",
    [
        pytest.param(Schema.TRADES, Schema.MBO, id="different_record_type"),
        pytest.param(Schema.OHLCV_1S, Schema.OHLCV_1M, id="same_record_type"),
    ],
)
def test_dbnstore_to_ndarray_with_schema_mismatch(
    test_data_path: Callable[[Dataset, Schema], Path],
    data_schema: Schema,
    schema: Schema,
) -> None:
    """
    Test that calling to_ndarray with a schema other than the schema of the
    DBNStore raises a ValueError.
    """
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, data_schema))

    # Act, Assert
    with pytest.raises(ValueError, match=f"cannot convert `{data_schema}` DBN data"):
        dbnstore.to_ndarray(schema=schema)


def test_dbnstore_to_ndarray_with_matching_schema(
    test_data_path: Callable[[Dataset, Schema], Path],
) -> None:
    """
    Test that calling to_ndarray with the schema of the DBNStore produces an
    identical result to without.
    """
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, Schema.TRADES))

    # Act
    array = dbnstore.to_ndarray(schema=Schema.TRADES)

    # Assert
    np.testing.assert_array_equal(array, dbnstore.to_ndarray())


def test_dbnstore_to_ndarray_with_schema_empty_live(
    live_test_data_path: Path,
) -> None:
    """
    Test that a schema must be specified for live data.
    """
    # Arrange
    dbnstore = DBNStore.from_file(path=live_test_data_path)

    # Act, Assert
    with pytest.raises(ValueError):
        dbnstore.to_ndarray()


@pytest.mark.parametrize(
    "schema",
    [pytest.param(schema, id=str(schema)) for schema in Schema.variants()],
)
@pytest.mark.parametrize(
    "count",
    [
        1,
        2,
        3,
    ],
)
def test_dbnstore_to_df_with_count(
    schema: Schema,
    test_data_path: Callable[[Dataset, Schema], Path],
    count: int,
) -> None:
    """
    Test that calling to_df with count produces an identical result to without.
    """
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, schema))

    # Act
    expected = dbnstore.to_df()
    df_iter = dbnstore.to_df(count=count)

    # Assert
    aggregator: list[pd.DataFrame] = []
    for batch in df_iter:
        assert len(batch) <= count
        aggregator.append(batch)

    pd.testing.assert_frame_equal(
        pd.concat(aggregator),
        expected,
        check_dtype=False,
    )


@pytest.mark.parametrize(
    "schema, expected_count",
    [
        (Schema.MBO, 5),
        (Schema.MBP_1, 2),
        (Schema.MBP_10, 2),
        (Schema.TRADES, 2),
        (Schema.OHLCV_1S, 2),
        (Schema.OHLCV_1M, 2),
        (Schema.OHLCV_1H, 0),
        (Schema.OHLCV_1D, 0),
        (Schema.DEFINITION, 2),
        (Schema.STATISTICS, 9),
    ],
)
def test_dbnstore_to_df_with_schema_live(
    schema: Schema,
    live_test_data_path: Path,
    expected_count: int,
) -> None:
    """
    Test that calling to_df with schema produces a DataFrame for live data.
    """
    # Arrange
    dbnstore = DBNStore.from_file(path=live_test_data_path)

    # Act
    df = dbnstore.to_df(schema=schema)

    # Assert
    assert len(df) == expected_count


@pytest.mark.parametrize(
    "data_schema, schema",
    [
        pytest.param(Schema.TRADES, Schema.MBO, id="different_record_type"),
        pytest.param(Schema.OHLCV_1S, Schema.OHLCV_1M, id="same_record_type"),
    ],
)
def test_dbnstore_to_df_with_schema_mismatch(
    test_data_path: Callable[[Dataset, Schema], Path],
    data_schema: Schema,
    schema: Schema,
) -> None:
    """
    Test that calling to_df with a schema other than the schema of the DBNStore
    raises a ValueError.
    """
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, data_schema))

    # Act, Assert
    with pytest.raises(ValueError, match=f"cannot convert `{data_schema}` DBN data"):
        dbnstore.to_df(schema=schema)


def test_dbnstore_to_df_with_count_schema_mismatch(
    test_data_path: Callable[[Dataset, Schema], Path],
) -> None:
    """
    Test that calling to_df with count set and a schema other than the schema
    of the DBNStore raises a ValueError.
    """
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, Schema.TRADES))

    # Act, Assert
    with pytest.raises(ValueError, match="cannot convert `trades` DBN data"):
        dbnstore.to_df(
            schema=Schema.MBO,
            count=10,
        )


def test_dbnstore_to_df_with_matching_schema(
    test_data_path: Callable[[Dataset, Schema], Path],
) -> None:
    """
    Test that calling to_df with the schema of the DBNStore produces an
    identical result to without.
    """
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, Schema.TRADES))

    # Act
    df = dbnstore.to_df(schema=Schema.TRADES)

    # Assert
    pd.testing.assert_frame_equal(df, dbnstore.to_df())


@pytest.mark.parametrize(
    "method, extension",
    [
        ("to_csv", "csv"),
        ("to_json", "json"),
        ("to_parquet", "parquet"),
    ],
)
def test_dbnstore_to_file_format_with_schema_mismatch(
    test_data_path: Callable[[Dataset, Schema], Path],
    tmp_path: Path,
    method: str,
    extension: str,
) -> None:
    """
    Test that writing a DBNStore to a file with a schema other than the schema
    of the DBNStore raises a ValueError.
    """
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, Schema.TRADES))
    path = tmp_path / f"test.{extension}"

    # Act, Assert
    with pytest.raises(ValueError, match="cannot convert `trades` DBN data"):
        getattr(dbnstore, method)(path, schema=Schema.MBO)
    assert not path.exists()


def test_dbnstore_to_pl_with_schema_mismatch(
    test_data_path: Callable[[Dataset, Schema], Path],
) -> None:
    """
    Test that calling to_pl with a schema other than the schema of the DBNStore
    raises a ValueError.
    """
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, Schema.TRADES))

    # Act, Assert
    with pytest.raises(ValueError, match="cannot convert `trades` DBN data"):
        dbnstore.to_pl(schema=Schema.MBO)


def test_dbnstore_to_df_cannot_map_symbols_default_to_false(
    test_data_path: Callable[[Dataset, Schema], Path],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """
    Test that calling to_df with on a DBNStore with a stype_out other than
    'instrument_id' won't raise a ValueError if `map_symbols` is not explicitly
    set.
    """
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, Schema.TRADES))
    monkeypatch.setattr(DBNStore, "stype_out", MagicMock(return_type=SType.RAW_SYMBOL))

    # Act
    df_iter = dbnstore.to_df()

    # Assert
    assert len(df_iter) == 4


@pytest.mark.parametrize(
    "timezone",
    [
        "US/Central",
        "US/Eastern",
        "Europe/Vienna",
        "Asia/Dubai",
        "UTC",
    ],
)
@pytest.mark.parametrize(
    "schema",
    [pytest.param(schema, id=str(schema)) for schema in Schema.variants()],
)
def test_dbnstore_to_df_with_timezone(
    test_data_path: Callable[[Dataset, Schema], Path],
    schema: Schema,
    timezone: str,
) -> None:
    """
    Test that setting the `tz` parameter in `DBNStore.to_df` converts all
    timestamp fields into the specified timezone.
    """
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, schema))

    # Act
    df = dbnstore.to_df(tz=timezone)
    df = df.reset_index()

    # Assert
    expected_timezone = zoneinfo.ZoneInfo(timezone).utcoffset(None)
    failures = []
    struct = SCHEMA_STRUCT_MAP[schema]
    for field in struct._timestamp_fields:
        if df[field].dt.tz.utcoffset(None) != expected_timezone:
            failures.append(field)

    assert not failures


@pytest.mark.parametrize(
    "timezone",
    [
        ZoneInfo("US/Central"),
        ZoneInfo("US/Eastern"),
        ZoneInfo("Europe/Vienna"),
        ZoneInfo("Asia/Dubai"),
        ZoneInfo("UTC"),
    ],
)
@pytest.mark.parametrize(
    "schema",
    [pytest.param(schema, id=str(schema)) for schema in Schema.variants()],
)
def test_dbnstore_to_df_with_zoneinfo(
    test_data_path: Callable[[Dataset, Schema], Path],
    schema: Schema,
    timezone: ZoneInfo,
) -> None:
    """
    Test that setting the `tz` parameter in `DBNStore.to_df` accepts `ZoneInfo`
    timezone objects.
    """
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, schema))

    # Act
    df = dbnstore.to_df(tz=timezone)
    df = df.reset_index()

    # Assert
    failures = []
    struct = SCHEMA_STRUCT_MAP[schema]
    for field in struct._timestamp_fields:
        if df[field].dt.tz != timezone:
            failures.append(field)

    assert not failures


def test_dbnstore_to_df_with_timezone_pretty_ts_error(
    test_data_path: Callable[[Dataset, Schema], Path],
) -> None:
    """
    Test that setting the `tz` parameter in `DBNStore.to_df` when `pretty_ts`
    is `False` causes an error.
    """
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, Schema.MBO))

    # Act, Assert
    with pytest.raises(ValueError):
        dbnstore.to_df(
            pretty_ts=False,
            tz=zoneinfo.ZoneInfo("UTC"),
        )


@pytest.mark.parametrize(
    "schema",
    [pytest.param(schema, id=str(schema)) for schema in Schema.variants()],
)
def test_dbnstore_to_df_with_timezone_map_symbols(
    test_data_path: Callable[[Dataset, Schema], Path],
    schema: Schema,
) -> None:
    """
    Test that setting the `tz` parameter in `DBNStore.to_df` does not affect
    symbol mappings.

    This test relies on the offset of 'Pacific/Midway' being large
    enough to push records into the previous day which will be outside
    the symbology mappings.

    """
    # Arrange
    dbnstore = DBNStore.from_file(path=test_data_path(Dataset.GLBX_MDP3, schema))

    # Act
    df = dbnstore.to_df(tz="Pacific/Midway")

    # Assert
    assert df["symbol"].notna().all()


def test_dbnstore_iterate_truncated_dbn(
    test_data: Callable[[Dataset, Schema], bytes],
    tmp_path: Path,
) -> None:
    """
    Test that the DBNStore makes a "best-effort" attempt to iterate a DBN
    stream, even if it is corrupted/truncated.
    """
    # Arrange
    dbn_stub_data = zstd.decompress(test_data(Dataset.GLBX_MDP3, Schema.MBO))
    truncated = tmp_path / "truncated.dbn"
    truncated.write_bytes(dbn_stub_data[:-8])  # leave out 8 bytes of data

    # Act
    complete_store = DBNStore.from_bytes(dbn_stub_data)
    complete_records = list(complete_store)
    truncated_store = DBNStore.from_file(path=truncated)

    # Assert
    with pytest.warns(BentoWarning):
        truncated_records = list(truncated_store)

    assert len(truncated_records) == len(complete_records) - 1


def test_dbnstore_iterate_truncated_live_dbn(
    live_test_data: bytes,
    tmp_path: Path,
) -> None:
    """
    Test that the DBNStore makes a "best-effort" attempt to iterate a live DBN
    stream, even if it is corrupted/truncated.
    """
    # Arrange
    dbn_stub_data = zstd.decompress(live_test_data)
    truncated = tmp_path / "truncated.dbn"
    truncated.write_bytes(dbn_stub_data[:-8])  # leave out 8 bytes of data

    # Act
    complete_store = DBNStore.from_bytes(dbn_stub_data)
    complete_records = list(complete_store)
    truncated_store = DBNStore.from_file(path=truncated)

    # Assert
    with pytest.warns(BentoWarning):
        truncated_records = list(truncated_store)

    assert len(truncated_records) == len(complete_records) - 1


def test_dbnstore_to_df_truncated_dbn(
    test_data: Callable[[Dataset, Schema], bytes],
    tmp_path: Path,
) -> None:
    """
    Test that the DBNStore makes a "best-effort" attempt to create a DataFrame
    from a DBN stream, even if it is corrupted/truncated.
    """
    # Arrange
    dbn_stub_data = zstd.decompress(test_data(Dataset.GLBX_MDP3, Schema.MBO))
    truncated = tmp_path / "truncated.dbn"
    truncated.write_bytes(dbn_stub_data[:-8])  # leave out 8 bytes of data

    # Act
    complete_store = DBNStore.from_bytes(dbn_stub_data)
    complete_df = complete_store.to_df()
    truncated_store = DBNStore.from_file(path=truncated)

    # Assert
    with pytest.warns(BentoWarning):
        truncated_df = truncated_store.to_df()

    assert len(truncated_df) == len(complete_df) - 1


def test_dbnstore_to_df_truncated_live_dbn(
    live_test_data: bytes,
    tmp_path: Path,
) -> None:
    """
    Test that the DBNStore makes a "best-effort" attempt to create a DataFrame
    from a live DBN stream, even if it is corrupted/truncated.
    """
    # Arrange
    dbn_stub_data = zstd.decompress(live_test_data)
    truncated = tmp_path / "truncated.dbn"
    truncated.write_bytes(dbn_stub_data[:-8])  # leave out 8 bytes of data

    # Act
    complete_store = DBNStore.from_bytes(dbn_stub_data)
    complete_df = complete_store.to_df(
        schema=Schema.STATISTICS,
    )  # Statistics is required because it is the last record
    truncated_store = DBNStore.from_file(path=truncated)

    # Assert
    with pytest.warns(BentoWarning):
        truncated_df = truncated_store.to_df(schema=Schema.STATISTICS)

    assert len(truncated_df) == len(complete_df) - 1


def test_dbnstore_transcode_truncated_dbn(
    test_data: Callable[[Dataset, Schema], bytes],
    tmp_path: Path,
) -> None:
    """
    Test that the DBNStore makes a "best-effort" attempt to transocode from DBN
    data, even if it is corrupted/truncated.
    """
    # Arrange
    dbn_stub_data = zstd.decompress(test_data(Dataset.GLBX_MDP3, Schema.MBO))
    truncated = tmp_path / "truncated.dbn"
    truncated.write_bytes(dbn_stub_data[:-8])  # leave out 8 bytes of data

    # Act
    truncated_store = DBNStore.from_file(path=truncated)

    # Assert
    with pytest.warns(BentoWarning):
        truncated_store.to_csv(tmp_path / "truncated.csv")

    with pytest.warns(BentoWarning):
        truncated_store.to_json(tmp_path / "truncated.json")

    with pytest.warns(BentoWarning):
        truncated_store.to_parquet(tmp_path / "truncated.parquet")


def test_dbnstore_transcode_truncated_live_dbn(
    live_test_data: bytes,
    tmp_path: Path,
) -> None:
    """
    Test that the DBNStore makes a "best-effort" attempt to transocode from
    live DBN data, even if it is corrupted/truncated.
    """
    # Arrange
    dbn_stub_data = zstd.decompress(live_test_data)
    truncated = tmp_path / "truncated.dbn"
    truncated.write_bytes(dbn_stub_data[:-8])  # leave out 8 bytes of data

    # Act
    truncated_store = DBNStore.from_file(path=truncated)

    # Assert
    with pytest.warns(BentoWarning):
        truncated_store.to_csv(tmp_path / "truncated.csv", schema=Schema.STATISTICS)

    with pytest.warns(BentoWarning):
        truncated_store.to_json(tmp_path / "truncated.json", schema=Schema.STATISTICS)

    with pytest.warns(BentoWarning):
        truncated_store.to_parquet(tmp_path / "truncated.parquet", schema=Schema.STATISTICS)
