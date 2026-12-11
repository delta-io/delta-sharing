#
# Copyright (C) 2021 The Delta Lake Project Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
from contextlib import contextmanager
import json
from urllib.parse import parse_qs, urlparse

import pytest

from datetime import date
from pathlib import Path
import tempfile
from typing import List, Optional, Sequence, Tuple

import pandas as pd
import numpy as np
import pyarrow as pa
from requests.models import Response

from delta_sharing.protocol import (
    AddFile,
    AddCdcFile,
    CdfOptions,
    Metadata,
    Protocol,
    RemoveFile,
    Table,
)
from delta_sharing.reader import DeltaSharingReader
from delta_sharing.rest_client import (
    ListFilesInTableResponse,
    ListTableChangesResponse,
    DataSharingRestClient,
    DeltaSharingServerError,
)
from delta_sharing.tests.conftest import ENABLE_INTEGRATION, SKIP_MESSAGE

_TEST_TABLE = Table("table_name", "share_name", "schema_name")
_SCHEMA_A = (
    '{"type":"struct","fields":[' '{"metadata":{},"name":"a","nullable":true,"type":"long"}]}'
)


def _single_add_cdf_delta_lines(parquet_file) -> List[str]:
    escaped_schema_string = _SCHEMA_A.replace('"', '\\"')
    return [
        # CDF scans require a protocol whose writer features include changeDataFeed.
        (
            '{"protocol":{"deltaProtocol":{'
            '"minReaderVersion":3,'
            '"minWriterVersion":7,'
            '"readerFeatures":[],'
            '"writerFeatures":["changeDataFeed"]'
            "}}}"
        ),
        (
            '{"metaData":{'
            '"version":0,'
            '"deltaMetadata":{'
            '"id":"id",'
            '"format":{"provider":"parquet","options":{}},'
            f'"schemaString":"{escaped_schema_string}",'
            '"partitionColumns":[],'
            '"configuration":{"delta.enableChangeDataFeed":"true"}'
            "}}}"
        ),
        (
            '{"file":{'
            '"id":"change",'
            '"version":0,'
            '"timestamp":1000,'
            '"deltaSingleAction":{'
            '"add":{'
            f'"path":"{parquet_file}",'
            '"partitionValues":{},'
            '"modificationTime":1000,'
            '"dataChange":true,'
            '"size":0'
            "}}}}"
        ),
    ]


class _ListFilesRestClient:
    def __init__(self, response):
        self._response = response

    def list_files_in_table(
        self,
        table: Table,
        *,
        predicateHints: Optional[Sequence[str]] = None,
        jsonPredicateHints: Optional[str] = None,
        limitHint: Optional[int] = None,
        version: Optional[int] = None,
        timestamp: Optional[int] = None,
    ) -> ListFilesInTableResponse:
        assert table == _TEST_TABLE
        return self._response


def _assert_snapshot_materializers(
    reader: DeltaSharingReader,
    expected: pd.DataFrame,
    *,
    expected_arrow_pdf: Optional[pd.DataFrame] = None,
    check_arrow_dtype: bool = True,
) -> Tuple[pd.DataFrame, pa.Table]:
    pdf = reader.to_pandas()
    pd.testing.assert_frame_equal(pdf, expected)

    arrow_table = reader.to_arrow()
    pd.testing.assert_frame_equal(
        arrow_table.to_pandas(),
        pdf if expected_arrow_pdf is None else expected_arrow_pdf,
        check_dtype=check_arrow_dtype,
    )
    return pdf, arrow_table


@pytest.mark.parametrize("materializer", ["to_pandas", "to_record_batches"])
def test_delta_format_removes_header_after_failure(materializer):
    class RestClientMock:
        delta_format_removed = False

        def set_delta_format_header(self, for_cdf=False):
            return

        def list_files_in_table(
            self,
            table: Table,
            *,
            predicateHints: Optional[Sequence[str]] = None,
            jsonPredicateHints: Optional[str] = None,
            limitHint: Optional[int] = None,
            version: Optional[int] = None,
            timestamp: Optional[int] = None,
        ) -> ListFilesInTableResponse:
            assert table == _TEST_TABLE
            raise RuntimeError("list files failed")

        def remove_delta_format_header(self):
            self.delta_format_removed = True

    rest_client = RestClientMock()
    reader = DeltaSharingReader(
        _TEST_TABLE,
        rest_client,
        use_delta_format=True,
    )

    with pytest.raises(RuntimeError, match="list files failed"):
        getattr(reader, materializer)()

    assert rest_client.delta_format_removed


def test_to_record_batches_delta_format_removes_header_before_consumption():
    escaped_schema_string = _SCHEMA_A.replace('"', '\\"')
    lines = [
        '{"protocol":{"deltaProtocol":{"minReaderVersion":1,"minWriterVersion":2}}}',
        (
            '{"metaData":{"deltaMetadata":{'
            '"id":"id",'
            '"format":{"provider":"parquet","options":{}},'
            f'"schemaString":"{escaped_schema_string}",'
            '"partitionColumns":[],'
            '"configuration":{}'
            "}}}"
        ),
    ]

    class RestClientMock:
        delta_format_removed = False

        def set_delta_format_header(self, for_cdf=False):
            assert not for_cdf

        def list_files_in_table(
            self,
            table: Table,
            *,
            predicateHints: Optional[Sequence[str]] = None,
            jsonPredicateHints: Optional[str] = None,
            limitHint: Optional[int] = None,
            version: Optional[int] = None,
            timestamp: Optional[int] = None,
        ) -> ListFilesInTableResponse:
            assert table == _TEST_TABLE
            return ListFilesInTableResponse(
                delta_table_version=0,
                protocol=Protocol(1),
                metadata=Metadata(schema_string=_SCHEMA_A),
                add_files=[],
                lines=list(lines),
            )

        def remove_delta_format_header(self):
            self.delta_format_removed = True

    rest_client = RestClientMock()
    reader = DeltaSharingReader(
        _TEST_TABLE,
        rest_client,
        use_delta_format=True,
    )

    batches = reader.to_record_batches()

    assert rest_client.delta_format_removed
    assert list(batches) == []


@pytest.mark.parametrize("stream_type", ["iterator", "reader", "c_stream"])
@pytest.mark.parametrize("stage", ["unstarted", "partial", "exhausted"])
def test_snapshot_delta_format_stream_lifecycle_and_limit(
    tmp_path, monkeypatch, stream_type, stage
):
    parquet_file = tmp_path / "data.parquet"
    pd.DataFrame({"a": [1, 2, 3]}).to_parquet(parquet_file)

    escaped_schema_string = _SCHEMA_A.replace('"', '\\"')
    lines = [
        '{"protocol":{"deltaProtocol":{"minReaderVersion":1,"minWriterVersion":2}}}',
        (
            '{"metaData":{"deltaMetadata":{'
            '"id":"id",'
            '"format":{"provider":"parquet","options":{}},'
            f'"schemaString":"{escaped_schema_string}",'
            '"partitionColumns":[],'
            '"configuration":{}'
            "}}}"
        ),
        (
            '{"file":{"deltaSingleAction":{'
            '"add":{'
            f'"path":"{parquet_file}",'
            '"partitionValues":{},'
            '"modificationTime":1000,'
            '"dataChange":true,'
            '"size":0'
            "}}}}"
        ),
    ]

    class RestClientMock:
        def set_delta_format_header(self, for_cdf=False):
            assert not for_cdf

        def list_files_in_table(
            self,
            table: Table,
            *,
            predicateHints: Optional[Sequence[str]] = None,
            jsonPredicateHints: Optional[str] = None,
            limitHint: Optional[int] = None,
            version: Optional[int] = None,
            timestamp: Optional[int] = None,
        ) -> ListFilesInTableResponse:
            assert table == _TEST_TABLE
            assert limitHint == 2
            return ListFilesInTableResponse(
                delta_table_version=0,
                protocol=Protocol(1),
                metadata=Metadata(schema_string=_SCHEMA_A),
                add_files=[],
                lines=list(lines),
            )

        def remove_delta_format_header(self):
            return

    reader = DeltaSharingReader(
        _TEST_TABLE,
        RestClientMock(),
        limit=2,
        use_delta_format=True,
    )

    temp_paths = []
    temporary_directory = tempfile.TemporaryDirectory

    def track_temp_dir():
        directory = temporary_directory(dir=tmp_path)
        temp_paths.append(Path(directory.name))
        return directory

    monkeypatch.setattr("delta_sharing.reader.tempfile.TemporaryDirectory", track_temp_dir)
    if stream_type == "iterator":
        stream = reader.to_record_batches()
    else:
        stream = reader.to_record_batch_reader()
        if stream_type == "c_stream":
            stream = pa.RecordBatchReader.from_stream(stream)

    assert len(temp_paths) == 1 and temp_paths[0].exists()
    if stage != "unstarted":
        batches = [next(stream)] if stage == "partial" else list(stream)
        result = pa.Table.from_batches(batches)
        assert result.column("a").to_pylist() == [1, 2]
        if stage == "exhausted":
            assert not temp_paths[0].exists()
    stream.close()
    stream.close()
    # Retain the closed stream to verify cleanup does not depend on its destruction.
    assert not temp_paths[0].exists()


def test_to_arrow_naive_timestamps_normalized_to_utc(tmp_path):
    pdf1 = pd.DataFrame({"a": [1, 2], "ts": pd.to_datetime(["2024-01-01", "2024-01-02"])})
    pdf2 = pd.DataFrame({"a": [3, 4]})
    schema_string = (
        '{"fields":['
        '{"metadata":{},"name":"a","nullable":true,"type":"long"},'
        '{"metadata":{},"name":"ts","nullable":true,"type":"timestamp"}'
        "],"
        '"type":"struct"}'
    )

    pdf1.to_parquet(tmp_path / "pdf1.parquet")
    pdf2.to_parquet(tmp_path / "pdf2.parquet")

    response = ListFilesInTableResponse(
        delta_table_version=1,
        protocol=None,
        metadata=Metadata(schema_string=schema_string),
        add_files=[
            AddFile(
                url=str(tmp_path / "pdf1.parquet"),
                id="pdf1",
                partition_values={},
                size=0,
                stats="",
            ),
            AddFile(
                url=str(tmp_path / "pdf2.parquet"),
                id="pdf2",
                partition_values={"ts": "2024-01-03"},
                size=0,
                stats="",
            ),
        ],
        lines=[],
    )

    reader = DeltaSharingReader(
        _TEST_TABLE,
        _ListFilesRestClient(response),
        use_delta_format=False,
    )
    result = reader.to_arrow()

    assert result.schema.field("ts").type == pa.timestamp("us", tz="UTC")
    assert result.column("ts").to_pylist() == list(pdf1["ts"].dt.tz_localize("UTC")) + [
        pd.Timestamp("2024-01-03", tz="UTC")
    ] * len(pdf2)


def test_snapshot_non_partitioned(tmp_path):
    pdf1 = pd.DataFrame({"a": [1, 2, 3], "b": ["a", "b", "c"]})
    pdf2 = pd.DataFrame({"a": [4, 5, 6], "b": ["d", "e", "f"]})

    pdf1.to_parquet(tmp_path / "pdf1.parquet")
    pdf2.to_parquet(tmp_path / "pdf2.parquet")

    class RestClientMock:
        def list_files_in_table(
            self,
            table: Table,
            *,
            predicateHints: Optional[Sequence[str]] = None,
            jsonPredicateHints: Optional[str] = None,
            limitHint: Optional[int] = None,
            version: Optional[int] = None,
            timestamp: Optional[int] = None,
        ) -> ListFilesInTableResponse:
            assert table == Table("table_name", "share_name", "schema_name")

            metadata = Metadata(
                schema_string=(
                    '{"fields":['
                    '{"metadata":{},"name":"a","nullable":true,"type":"long"},'
                    '{"metadata":{},"name":"b","nullable":true,"type":"string"}'
                    '],"type":"struct"}'
                )
            )
            add_file1 = AddFile(
                url=str(tmp_path / "pdf1.parquet"),
                id="pdf1",
                partition_values={},
                size=0,
                stats="",
            )
            add_file2 = AddFile(
                url=str(tmp_path / "pdf2.parquet"),
                id="pdf2",
                partition_values={},
                size=0,
                stats="",
            )

            add_files = [add_file1, add_file2]

            if jsonPredicateHints is not None:
                add_files = [add_file1]
            elif predicateHints is not None:
                add_files = [add_file2]

            return ListFilesInTableResponse(
                delta_table_version=1,
                protocol=None,
                metadata=metadata,
                add_files=add_files,
                lines=[],
            )

        def autoresolve_query_format(self, table: Table):
            return "parquet"

    reader = DeltaSharingReader(Table("table_name", "share_name", "schema_name"), RestClientMock())
    expected = pd.concat([pdf1, pdf2]).reset_index(drop=True)
    _assert_snapshot_materializers(reader, expected)

    reader = DeltaSharingReader(
        Table("table_name", "share_name", "schema_name"), RestClientMock(), convert_in_batches=True
    )
    pdf = reader.to_pandas()
    pd.testing.assert_frame_equal(pdf, expected)

    reader = DeltaSharingReader(
        Table("table_name", "share_name", "schema_name"),
        RestClientMock(),
        jsonPredicateHints="dummy_hints",
    )
    expected = pd.concat([pdf1]).reset_index(drop=True)
    _assert_snapshot_materializers(reader, expected)

    reader = DeltaSharingReader(
        Table("table_name", "share_name", "schema_name"),
        RestClientMock(),
        predicateHints="dummy_hints",
    )
    expected = pd.concat([pdf2]).reset_index(drop=True)
    _assert_snapshot_materializers(reader, expected)


def test_snapshot_partitioned(tmp_path):
    pdf1 = pd.DataFrame({"a": [1, 2, 3]})
    pdf2 = pd.DataFrame({"a": [4, 5, 6]})

    pdf1.to_parquet(tmp_path / "pdf1.parquet")
    pdf2.to_parquet(tmp_path / "pdf2.parquet")

    class RestClientMock:
        def list_files_in_table(
            self,
            table: Table,
            *,
            predicateHints: Optional[Sequence[str]] = None,
            jsonPredicateHints: Optional[str] = None,
            limitHint: Optional[int] = None,
            version: Optional[int] = None,
            timestamp: Optional[int] = None,
        ) -> ListFilesInTableResponse:
            assert table == Table("table_name", "share_name", "schema_name")

            metadata = Metadata(
                schema_string=(
                    '{"fields":['
                    '{"metadata":{},"name":"A","nullable":true,"type":"long"},'
                    '{"metadata":{},"name":"B","nullable":true,"type":"string"}'
                    '],"type":"struct"}'
                )
            )
            add_files = [
                AddFile(
                    url=str(tmp_path / "pdf1.parquet"),
                    id="pdf1",
                    partition_values={"B": "x"},
                    size=0,
                    stats="",
                ),
                AddFile(
                    url=str(tmp_path / "pdf2.parquet"),
                    id="pdf2",
                    partition_values={"B": "y"},
                    size=0,
                    stats="",
                ),
            ]
            return ListFilesInTableResponse(
                delta_table_version=1,
                protocol=None,
                metadata=metadata,
                add_files=add_files,
                lines=[],
            )

        def autoresolve_query_format(self, table: Table):
            return "parquet"

    reader = DeltaSharingReader(Table("table_name", "share_name", "schema_name"), RestClientMock())

    expected1 = pdf1.copy()
    expected1["B"] = "x"
    expected2 = pdf2.copy()
    expected2["B"] = "y"
    expected = pd.concat([expected1, expected2]).reset_index(drop=True)

    _assert_snapshot_materializers(
        reader,
        expected,
        expected_arrow_pdf=expected.rename(columns={"a": "A"}),
    )

    reader = DeltaSharingReader(
        Table("table_name", "share_name", "schema_name"), RestClientMock(), convert_in_batches=True
    )
    pdf = reader.to_pandas()
    pd.testing.assert_frame_equal(pdf, expected)


def test_snapshot_partitioned_different_schemas(tmp_path):
    pdf1 = pd.DataFrame({"a": [1, 2, 3]})
    pdf2 = pd.DataFrame({"a": [4.0, 5.0, 6.0], "b": ["d", "e", "f"]})

    pdf1.to_parquet(tmp_path / "pdf1.parquet")
    pdf2.to_parquet(tmp_path / "pdf2.parquet")

    class RestClientMock:
        def list_files_in_table(
            self,
            table: Table,
            *,
            predicateHints: Optional[Sequence[str]] = None,
            jsonPredicateHints: Optional[str] = None,
            limitHint: Optional[int] = None,
            version: Optional[int] = None,
            timestamp: Optional[int] = None,
        ) -> ListFilesInTableResponse:
            assert table == Table("table_name", "share_name", "schema_name")

            metadata = Metadata(
                schema_string=(
                    '{"fields":['
                    '{"metadata":{},"name":"a","nullable":true,"type":"long"},'
                    '{"metadata":{},"name":"c","nullable":true,"type":"date"},'
                    '{"metadata":{},"name":"b","nullable":true,"type":"string"},'
                    '{"metadata":{},"name":"d","nullable":true,"type":"integer"}'
                    '],"type":"struct"}'
                )
            )
            add_files = [
                AddFile(
                    url=str(tmp_path / "pdf1.parquet"),
                    id="pdf1",
                    partition_values={"c": "2021-01-01", "d": "1"},
                    size=0,
                    stats="",
                ),
                AddFile(
                    url=str(tmp_path / "pdf2.parquet"),
                    id="pdf2",
                    partition_values={"c": "2021-01-02", "d": "2"},
                    size=0,
                    stats="",
                ),
            ]
            return ListFilesInTableResponse(
                delta_table_version=1,
                protocol=None,
                metadata=metadata,
                add_files=add_files,
                lines=[],
            )

        def autoresolve_query_format(self, table: Table):
            return "parquet"

    reader = DeltaSharingReader(Table("table_name", "share_name", "schema_name"), RestClientMock())

    expected1 = pdf1.copy()
    expected1["c"] = date(2021, 1, 1)
    expected1["d"] = np.int32(1)
    expected2 = pdf2.copy()
    expected2["c"] = date(2021, 1, 2)
    expected2["d"] = np.int32(2)
    expected = pd.concat([expected1, expected2])[["a", "c", "b", "d"]].reset_index(drop=True)
    expected["b"] = expected["b"].astype(object).where(expected["b"].notna(), None)

    expected_arrow_pdf = expected.copy()
    expected_arrow_pdf["a"] = expected_arrow_pdf["a"].astype("int64")
    # Arrow's to_pandas picks pandas' default string dtype (str on pandas 3), unlike the reader's
    # object-typed partition columns.
    expected_arrow_pdf["b"] = pa.array(expected["b"].tolist(), pa.string()).to_pandas()
    _, arrow_table = _assert_snapshot_materializers(
        reader,
        expected,
        expected_arrow_pdf=expected_arrow_pdf,
    )
    assert arrow_table.schema == pa.schema(
        [
            pa.field("a", pa.int64()),
            pa.field("c", pa.date32()),
            pa.field("b", pa.string()),
            pa.field("d", pa.int32()),
        ]
    )

    reader = DeltaSharingReader(
        Table("table_name", "share_name", "schema_name"), RestClientMock(), convert_in_batches=True
    )
    pdf = reader.to_pandas()
    pd.testing.assert_frame_equal(pdf, expected)


def test_snapshot_large_table(tmp_path):
    pdf1 = pd.DataFrame(
        np.random.randint(0, 100, size=(200000, 4), dtype=np.int32), columns=list("abcd")
    )
    pdf2 = pd.DataFrame(
        np.random.randint(0, 100, size=(200000, 4), dtype=np.int32), columns=list("abcd")
    )

    pdf1.to_parquet(tmp_path / "pdf1.parquet")
    pdf2.to_parquet(tmp_path / "pdf2.parquet")

    class RestClientMock:
        def list_files_in_table(
            self,
            table: Table,
            *,
            predicateHints: Optional[Sequence[str]] = None,
            jsonPredicateHints: Optional[str] = None,
            limitHint: Optional[int] = None,
            version: Optional[int] = None,
            timestamp: Optional[int] = None,
        ) -> ListFilesInTableResponse:
            assert table == Table("table_name", "share_name", "schema_name")

            metadata = Metadata(
                schema_string=(
                    '{"fields":['
                    '{"metadata":{},"name":"a","nullable":true,"type":"integer"},'
                    '{"metadata":{},"name":"b","nullable":true,"type":"integer"},'
                    '{"metadata":{},"name":"c","nullable":true,"type":"integer"},'
                    '{"metadata":{},"name":"d","nullable":true,"type":"integer"}'
                    '],"type":"struct"}'
                )
            )
            add_file1 = AddFile(
                url=str(tmp_path / "pdf1.parquet"),
                id="pdf1",
                partition_values={},
                size=0,
                stats="",
            )
            add_file2 = AddFile(
                url=str(tmp_path / "pdf2.parquet"),
                id="pdf2",
                partition_values={},
                size=0,
                stats="",
            )

            add_files = [add_file1, add_file2]
            return ListFilesInTableResponse(
                delta_table_version=1,
                protocol=None,
                metadata=metadata,
                add_files=add_files,
                lines=[],
            )

        def autoresolve_query_format(self, table: Table):
            return "parquet"

    expected = pd.concat([pdf1, pdf2]).reset_index(drop=True)
    expected_100k = pdf1.head(100000)
    expected_300k = pd.concat([pdf1, pdf2.head(100000)]).reset_index(drop=True)

    reader = DeltaSharingReader(Table("table_name", "share_name", "schema_name"), RestClientMock())
    _assert_snapshot_materializers(reader, expected)

    reader = DeltaSharingReader(
        Table("table_name", "share_name", "schema_name"), RestClientMock(), limit=100000
    )
    _assert_snapshot_materializers(reader, expected_100k)

    reader = DeltaSharingReader(
        Table("table_name", "share_name", "schema_name"), RestClientMock(), limit=300000
    )
    _assert_snapshot_materializers(reader, expected_300k)

    reader = DeltaSharingReader(
        Table("table_name", "share_name", "schema_name"), RestClientMock(), convert_in_batches=True
    )
    pdf = reader.to_pandas()
    pd.testing.assert_frame_equal(pdf, expected)

    reader = DeltaSharingReader(
        Table("table_name", "share_name", "schema_name"),
        RestClientMock(),
        limit=100000,
        convert_in_batches=True,
    )
    pdf = reader.to_pandas()
    pd.testing.assert_frame_equal(pdf, expected_100k)

    reader = DeltaSharingReader(
        Table("table_name", "share_name", "schema_name"),
        RestClientMock(),
        limit=300000,
        convert_in_batches=True,
    )
    pdf = reader.to_pandas()
    pd.testing.assert_frame_equal(pdf, expected_300k)


@pytest.mark.skipif(not ENABLE_INTEGRATION, reason=SKIP_MESSAGE)
def test_snapshot_empty(rest_client: DataSharingRestClient):
    class RestClientMock:
        def list_files_in_table(
            self,
            table: Table,
            *,
            predicateHints: Optional[Sequence[str]] = None,
            jsonPredicateHints: Optional[str] = None,
            limitHint: Optional[int] = None,
            version: Optional[int] = None,
            timestamp: Optional[int] = None,
        ) -> ListFilesInTableResponse:
            assert table == Table("table_name", "share_name", "schema_name")

            metadata = Metadata(
                schema_string=(
                    '{"fields":['
                    '{"metadata":{},"name":"a","nullable":true,"type":"boolean"},'
                    '{"metadata":{},"name":"b","nullable":true,"type":"byte"},'
                    '{"metadata":{},"name":"c","nullable":true,"type":"short"},'
                    '{"metadata":{},"name":"d","nullable":true,"type":"integer"},'
                    '{"metadata":{},"name":"e","nullable":true,"type":"long"},'
                    '{"metadata":{},"name":"f","nullable":true,"type":"float"},'
                    '{"metadata":{},"name":"g","nullable":true,"type":"double"},'
                    '{"metadata":{},"name":"h","nullable":true,"type":"decimal(5,2)"},'
                    '{"metadata":{},"name":"i","nullable":true,"type":"string"},'
                    '{"metadata":{},"name":"j","nullable":true,"type":"binary"},'
                    '{"metadata":{},"name":"k","nullable":true,"type":"timestamp"},'
                    '{"metadata":{},"name":"l","nullable":true,"type":"date"},'
                    '{"metadata":{},"name":"m","nullable":true,"type":{"type":"array",'
                    '"elementType":"string","containsNull":true}},'
                    '{"metadata":{},"name":"n","nullable":true,"type":{"type":"struct","fields":'
                    '[{"name":"foo","type":"string","nullable":true,"metadata":{}},'
                    '{"name":"bar","type":"integer","nullable":true,"metadata":{}}]}},'
                    '{"metadata":{},"name":"o","nullable":true,"type":{"type":"map",'
                    '"keyType":"string","valueType":"integer","valueContainsNull":true}}'
                    '],"type":"struct"}'
                )
            )
            add_files: Sequence[AddFile] = []
            return ListFilesInTableResponse(
                delta_table_version=1,
                protocol=None,
                metadata=metadata,
                add_files=add_files,
                lines=[],
            )

        def autoresolve_query_format(self, table: Table):
            return "parquet"

    reader = DeltaSharingReader(Table(name="table7", share="share1", schema="default"), rest_client)
    expected = reader.to_pandas().iloc[0:0]
    # Empty tables are built with object-typed string columns, whereas non-empty reads use
    # pandas' default string dtype (str on pandas 3).
    expected["i"] = expected["i"].astype(object)

    reader = DeltaSharingReader(
        Table("table_name", "share_name", "schema_name"), RestClientMock()  # type: ignore
    )
    _, arrow_table = _assert_snapshot_materializers(
        reader,
        expected,
        check_arrow_dtype=False,
    )
    assert arrow_table.num_rows == 0
    assert arrow_table.schema.names == list(expected.columns)


@pytest.mark.parametrize("has_change_type_column", [False, True])
def test_table_changes_non_partitioned(tmp_path, has_change_type_column):
    # Create basic data frame.
    pdf1 = pd.DataFrame({"a": [1, 2, 3], "b": ["a", "b", "c"]})
    pdf2 = pd.DataFrame({"a": [4, 5, 6], "b": ["d", "e", "f"]})
    pdf3 = pd.DataFrame({"a": [7, 8, 9], "b": ["x", "y", "z"]})
    pdf4 = pd.DataFrame({"a": [7, 8, 9], "b": ["x", "y", "z"]})

    # Add change type (which is present in the parquet files).
    pdf3[DeltaSharingReader._change_type_col_name()] = "update_preimage"
    pdf4[DeltaSharingReader._change_type_col_name()] = "update_postimage"

    if has_change_type_column:
        pdf1[DeltaSharingReader._change_type_col_name()] = [None, "delete", "update_preimage"]
        pdf2[DeltaSharingReader._change_type_col_name()] = [None, "insert", "update_postimage"]

    # Save.
    pdf1.to_parquet(tmp_path / "pdf1.parquet")
    pdf2.to_parquet(tmp_path / "pdf2.parquet")
    pdf3.to_parquet(tmp_path / "pdf3.parquet")
    pdf4.to_parquet(tmp_path / "pdf4.parquet")

    # Version and timestamp are not in the parquet files; but are expected by the conversion.
    timestamp1 = 1652110000000
    timestamp2 = 1652120000000
    timestamp3 = 1652130000000
    timestamp4 = 1652140000000

    version1 = 1
    version2 = 2
    version3 = 3
    version4 = 4

    # The change type is also expected for add/remove actions.
    pdf1[DeltaSharingReader._change_type_col_name()] = "insert"
    pdf2[DeltaSharingReader._change_type_col_name()] = "delete"

    pdf1[DeltaSharingReader._commit_version_col_name()] = version1
    pdf2[DeltaSharingReader._commit_version_col_name()] = version2
    pdf3[DeltaSharingReader._commit_version_col_name()] = version3
    pdf4[DeltaSharingReader._commit_version_col_name()] = version4

    pdf1[DeltaSharingReader._commit_timestamp_col_name()] = timestamp1
    pdf2[DeltaSharingReader._commit_timestamp_col_name()] = timestamp2
    pdf3[DeltaSharingReader._commit_timestamp_col_name()] = timestamp3
    pdf4[DeltaSharingReader._commit_timestamp_col_name()] = timestamp4

    class RestClientMock:
        def list_table_changes(
            self, table: Table, cdfOptions: CdfOptions
        ) -> ListTableChangesResponse:
            assert table == Table("table_name", "share_name", "schema_name")

            metadata = Metadata(
                schema_string=(
                    '{"fields":['
                    '{"metadata":{},"name":"a","nullable":true,"type":"long"},'
                    '{"metadata":{},"name":"b","nullable":true,"type":"string"}'
                    '],"type":"struct"}'
                )
            )
            actions = [
                AddFile(
                    url=str(tmp_path / "pdf1.parquet"),
                    id="pdf1",
                    partition_values={},
                    size=0,
                    stats="",
                    timestamp=timestamp1,
                    version=version1,
                ),
                RemoveFile(
                    url=str(tmp_path / "pdf2.parquet"),
                    id="pdf2",
                    partition_values={},
                    size=0,
                    timestamp=timestamp2,
                    version=version2,
                ),
                AddCdcFile(
                    url=str(tmp_path / "pdf3.parquet"),
                    id="pdf3",
                    partition_values={},
                    size=0,
                    timestamp=timestamp3,
                    version=version3,
                ),
                AddCdcFile(
                    url=str(tmp_path / "pdf4.parquet"),
                    id="pdf4",
                    partition_values={},
                    size=0,
                    timestamp=timestamp4,
                    version=version4,
                ),
            ]
            return ListTableChangesResponse(
                protocol=None, metadata=metadata, actions=actions, lines=None
            )

        def autoresolve_query_format(self, table: Table, for_cdf: bool = False, **kwargs):
            return "parquet"

    reader = DeltaSharingReader(Table("table_name", "share_name", "schema_name"), RestClientMock())
    pdf = reader.table_changes_to_pandas(CdfOptions())

    expected = pd.concat([pdf1, pdf2, pdf3, pdf4]).reset_index(drop=True)
    pd.testing.assert_frame_equal(pdf, expected)
    pd.testing.assert_frame_equal(reader.table_changes_to_arrow(CdfOptions()).to_pandas(), pdf)

    reader = DeltaSharingReader(
        Table("table_name", "share_name", "schema_name"), RestClientMock(), convert_in_batches=True
    )
    pdf = reader.table_changes_to_pandas(CdfOptions())
    pd.testing.assert_frame_equal(pdf, expected)
    pd.testing.assert_frame_equal(reader.table_changes_to_arrow(CdfOptions()).to_pandas(), pdf)


def test_table_changes_partitioned(tmp_path):
    pdf1 = pd.DataFrame({"a": [1, 2, 3]})
    pdf2 = pd.DataFrame({"a": [4, 5, 6]})

    pdf1[DeltaSharingReader._change_type_col_name()] = "update_preimage"
    pdf2[DeltaSharingReader._change_type_col_name()] = "update_postimage"

    pdf1.to_parquet(tmp_path / "pdf1.parquet")
    pdf2.to_parquet(tmp_path / "pdf2.parquet")

    # Version, timestamp, and partition are not in the parquet files; but will be populated.
    timestamp = 1652140000000
    version = 10
    pdf1["b"] = "x"
    pdf2["b"] = "x"
    pdf1[DeltaSharingReader._commit_version_col_name()] = version
    pdf2[DeltaSharingReader._commit_version_col_name()] = version
    pdf1[DeltaSharingReader._commit_timestamp_col_name()] = timestamp
    pdf2[DeltaSharingReader._commit_timestamp_col_name()] = timestamp

    class RestClientMock:
        def list_table_changes(
            self,
            table: Table,
            cdfOptions: CdfOptions,
        ) -> ListTableChangesResponse:
            assert table == Table("table_name", "share_name", "schema_name")

            metadata = Metadata(
                schema_string=(
                    '{"fields":['
                    '{"metadata":{},"name":"a","nullable":true,"type":"long"},'
                    '{"metadata":{},"name":"b","nullable":true,"type":"string"}'
                    '],"type":"struct"}'
                )
            )
            actions = [
                AddCdcFile(
                    url=str(tmp_path / "pdf1.parquet"),
                    id="pdf1",
                    partition_values={"b": "x"},
                    size=0,
                    timestamp=timestamp,
                    version=version,
                ),
                AddCdcFile(
                    url=str(tmp_path / "pdf2.parquet"),
                    id="pdf2",
                    partition_values={"b": "x"},
                    size=0,
                    timestamp=timestamp,
                    version=version,
                ),
            ]
            return ListTableChangesResponse(
                protocol=None, metadata=metadata, actions=actions, lines=None
            )

        def autoresolve_query_format(self, table: Table, for_cdf: bool = False, **kwargs):
            return "parquet"

    reader = DeltaSharingReader(Table("table_name", "share_name", "schema_name"), RestClientMock())
    pdf = reader.table_changes_to_pandas(CdfOptions())

    expected = pd.concat([pdf1, pdf2]).reset_index(drop=True)
    expected = expected[
        [
            "a",
            "b",
            DeltaSharingReader._change_type_col_name(),
            DeltaSharingReader._commit_version_col_name(),
            DeltaSharingReader._commit_timestamp_col_name(),
        ]
    ]
    pd.testing.assert_frame_equal(pdf, expected)
    arrow_table = reader.table_changes_to_record_batch_reader(CdfOptions()).read_all()
    pd.testing.assert_frame_equal(arrow_table.to_pandas(), pdf)

    reader = DeltaSharingReader(
        Table("table_name", "share_name", "schema_name"), RestClientMock(), convert_in_batches=True
    )
    pdf = reader.table_changes_to_pandas(CdfOptions())
    pd.testing.assert_frame_equal(pdf, expected)
    pd.testing.assert_frame_equal(reader.table_changes_to_arrow(CdfOptions()).to_pandas(), pdf)


def test_table_changes_empty(tmp_path):
    class RestClientMock:
        def list_table_changes(
            self, table: Table, cdfOptions: CdfOptions
        ) -> ListTableChangesResponse:
            assert table == Table("table_name", "share_name", "schema_name")

            metadata = Metadata(
                schema_string=(
                    '{"fields":['
                    '{"metadata":{},"name":"a","nullable":true,"type":"long"},'
                    '{"metadata":{},"name":"b","nullable":true,"type":"string"}'
                    '],"type":"struct"}'
                )
            )
            return ListTableChangesResponse(
                protocol=None, metadata=metadata, actions=[], lines=None
            )

        def autoresolve_query_format(self, table: Table, for_cdf: bool = False, **kwargs):
            return "parquet"

    def validate_pdf(pdf):
        assert pdf.empty
        assert pdf.columns.values.size == 5
        assert pdf.columns.values[0] == "a"
        assert pdf.columns.values[1] == "b"
        assert pdf.columns.values[2] == DeltaSharingReader._change_type_col_name()
        assert pdf.columns.values[3] == DeltaSharingReader._commit_version_col_name()
        assert pdf.columns.values[4] == DeltaSharingReader._commit_timestamp_col_name()

    reader = DeltaSharingReader(Table("table_name", "share_name", "schema_name"), RestClientMock())

    pdf = reader.table_changes_to_pandas(CdfOptions())
    validate_pdf(pdf)
    arrow_pdf = reader.table_changes_to_arrow(CdfOptions()).to_pandas()
    validate_pdf(arrow_pdf)
    pd.testing.assert_frame_equal(arrow_pdf, pdf, check_dtype=False)
    batches = reader.table_changes_to_record_batches(CdfOptions())
    assert list(batches) == []
    batches.close()

    reader = DeltaSharingReader(
        Table("table_name", "share_name", "schema_name"), RestClientMock(), convert_in_batches=True
    )
    pdf = reader.table_changes_to_pandas(CdfOptions())
    validate_pdf(pdf)
    pd.testing.assert_frame_equal(
        reader.table_changes_to_arrow(CdfOptions()).to_pandas(), pdf, check_dtype=False
    )


def test_add_special_cdf_schema_does_not_mutate_input():
    schema_json = {
        "type": "struct",
        "fields": [
            {"metadata": {}, "name": "a", "nullable": True, "type": "long"},
            {"metadata": {}, "name": "b", "nullable": True, "type": "string"},
        ],
    }
    original_fields = list(schema_json["fields"])

    schema_with_cdf = DeltaSharingReader._add_special_cdf_schema(schema_json)

    assert schema_json["fields"] == original_fields
    assert schema_with_cdf["fields"] == original_fields + [
        {"name": DeltaSharingReader._change_type_col_name(), "type": "string"},
        {"name": DeltaSharingReader._commit_version_col_name(), "type": "long"},
        {"name": DeltaSharingReader._commit_timestamp_col_name(), "type": "long"},
    ]


def test_table_changes_to_record_batches_delta_format_removes_header_after_failure():
    class RestClientMock:
        delta_format_removed = False

        def set_delta_format_header(self, for_cdf=False):
            assert for_cdf

        def list_table_changes(
            self, table: Table, cdfOptions: CdfOptions
        ) -> ListTableChangesResponse:
            assert table == _TEST_TABLE
            raise RuntimeError("list changes failed")

        def remove_delta_format_header(self):
            self.delta_format_removed = True

    rest_client = RestClientMock()
    reader = DeltaSharingReader(
        _TEST_TABLE,
        rest_client,
        use_delta_format=True,
    )

    with pytest.raises(RuntimeError, match="list changes failed"):
        reader.table_changes_to_record_batches(CdfOptions())

    assert rest_client.delta_format_removed


@pytest.mark.parametrize("stream_type", ["iterator", "reader", "c_stream"])
@pytest.mark.parametrize("stage", ["unstarted", "partial", "exhausted"])
def test_table_changes_delta_format_stream_lifecycle(
    tmp_path, monkeypatch, capsys, stream_type, stage
):
    parquet_file = tmp_path / "change.parquet"
    pd.DataFrame({"a": [1]}).to_parquet(parquet_file)

    lines = _single_add_cdf_delta_lines(parquet_file)

    class RestClientMock:
        delta_format_removed = False

        def set_delta_format_header(self, for_cdf=False):
            assert for_cdf

        def list_table_changes(
            self, table: Table, cdfOptions: CdfOptions
        ) -> ListTableChangesResponse:
            assert table == _TEST_TABLE
            return ListTableChangesResponse(
                protocol=None, metadata=None, actions=None, lines=list(lines)
            )

        def remove_delta_format_header(self):
            self.delta_format_removed = True

    rest_client = RestClientMock()
    reader = DeltaSharingReader(
        _TEST_TABLE,
        rest_client,
        use_delta_format=True,
    )

    temp_paths = []
    temporary_directory = tempfile.TemporaryDirectory

    def track_temp_dir():
        directory = temporary_directory(dir=tmp_path)
        temp_paths.append(Path(directory.name))
        return directory

    monkeypatch.setattr("delta_sharing.reader.tempfile.TemporaryDirectory", track_temp_dir)
    if stream_type == "iterator":
        stream = reader.table_changes_to_record_batches(CdfOptions())
    else:
        stream = reader.table_changes_to_record_batch_reader(CdfOptions())
        if stream_type == "c_stream":
            stream = pa.RecordBatchReader.from_stream(stream)

    assert "table_changes stats:" in capsys.readouterr().out
    assert rest_client.delta_format_removed
    assert len(temp_paths) == 1 and temp_paths[0].exists()
    if stage != "unstarted":
        batches = [next(stream)] if stage == "partial" else list(stream)
        result = pa.Table.from_batches(batches)
        assert result.column("a").to_pylist() == [1]
        assert result.column(DeltaSharingReader._change_type_col_name()).to_pylist() == ["insert"]
        if stage == "exhausted":
            assert not temp_paths[0].exists()
    stream.close()
    stream.close()
    # Retain the closed stream to verify cleanup does not depend on its destruction.
    assert not temp_paths[0].exists()


@pytest.mark.parametrize("use_delta_format", [False, True])
@pytest.mark.parametrize("empty", [False, True])
@pytest.mark.parametrize("convert_in_batches", [False, True])
@pytest.mark.parametrize("wrapper_metadata", [False, True])
@pytest.mark.parametrize("materializer", ["pandas", "arrow", "record_batch_reader"])
def test_view_changes_preserve_physical_cdf_columns(
    tmp_path,
    rest_client,
    monkeypatch,
    use_delta_format,
    empty,
    convert_in_batches,
    wrapper_metadata,
    materializer,
):
    change_file = tmp_path / "view-changes.parquet"
    change_data = pd.DataFrame(
        {
            "a": [1, 2, 3, 4],
            "_change_type": ["insert", "delete", "update_preimage", "update_postimage"],
            "_commit_timestamp": pd.to_datetime(["2022-05-09T12:00:00", "2022-05-09T13:00:00"] * 2),
        }
    )
    column_types = [
        ("a", "long"),
        ("region", "string"),
        ("_change_type", "string"),
        ("_commit_timestamp", "timestamp"),
    ]
    physical_names = {name: f"physical-{i}" for i, (name, _) in enumerate(column_types, 1)}
    if use_delta_format:
        change_data.rename(columns=physical_names).to_parquet(change_file)
        partition_values = {physical_names["region"]: "west"}
    else:
        change_data.to_parquet(change_file)
        partition_values = {"region": "west"}
    schema_string = json.dumps(
        {
            "type": "struct",
            "fields": [
                {
                    "name": name,
                    "type": data_type,
                    "nullable": True,
                    "metadata": (
                        {
                            "delta.columnMapping.id": i,
                            "delta.columnMapping.physicalName": physical_names[name],
                        }
                        if use_delta_format
                        else {}
                    ),
                }
                for i, (name, data_type) in enumerate(column_types, 1)
            ],
        }
    )
    metadata = {
        "id": "view-id",
        "format": {"provider": "parquet", "options": {}},
        "schemaString": schema_string,
        "partitionColumns": ["region"],
        "configuration": (
            {
                "delta.columnMapping.mode": "name",
                "delta.columnMapping.maxColumnId": "4",
            }
            if use_delta_format
            else {}
        ),
    }
    file = {"id": "view-changes"}
    if wrapper_metadata:
        file.update(version=99, timestamp=9999)
    if use_delta_format:
        protocol = {
            "deltaProtocol": {
                "minReaderVersion": 3,
                "minWriterVersion": 7,
                "readerFeatures": ["columnMapping"],
                "writerFeatures": ["columnMapping"],
            }
        }
        metadata = {"deltaMetadata": metadata}
        file["deltaSingleAction"] = {
            "add": {
                "path": str(change_file),
                "partitionValues": partition_values,
                "size": change_file.stat().st_size,
                "modificationTime": 1234,
                "dataChange": True,
            }
        }
    else:
        protocol = {"minReaderVersion": 1}
        file.update(
            url=str(change_file), partitionValues=partition_values, size=change_file.stat().st_size
        )
    actions = [{"protocol": protocol}, {"metaData": metadata}]
    if not empty:
        actions.append({"file": file})
    lines = [json.dumps(action) for action in actions]
    cdf_requests = []

    @contextmanager
    def get_internal(target, **kwargs):
        assert urlparse(target).path == "/shares/share/schemas/schema/tables/view/changes"
        assert parse_qs(urlparse(target).query) == {
            "startingTimestamp": ["2022-05-09T00:00:00Z"],
            "endingTimestamp": ["2022-05-10T00:00:00Z"],
        }
        assert (
            "versionlesscdf=true"
            in rest_client._session.headers[DataSharingRestClient.CAPABILITIES_HEADER]
        )
        cdf_requests.append(target)
        response_format = "delta" if use_delta_format else "parquet"
        capabilities = f"responseformat={response_format};versionlesscdf=true"
        yield {DataSharingRestClient.CAPABILITIES_HEADER: capabilities}, iter(lines)

    monkeypatch.setattr(rest_client, "_get_internal", get_internal)
    reader = DeltaSharingReader(
        Table("view", "share", "schema"),
        rest_client,
        use_delta_format=use_delta_format,
        convert_in_batches=convert_in_batches,
    )
    result = getattr(reader, f"table_changes_to_{materializer}")(
        CdfOptions(
            starting_timestamp="2022-05-09T00:00:00Z",
            ending_timestamp="2022-05-10T00:00:00Z",
        )
    )

    if isinstance(result, pa.RecordBatchReader):
        with result:
            result = result.read_all()
    if isinstance(result, pa.Table):
        result = result.to_pandas()
        # Arrow timestamps carry UTC timezone information.
        result["_commit_timestamp"] = pd.to_datetime(
            result["_commit_timestamp"], utc=True
        ).dt.tz_localize(None)

    assert len(cdf_requests) == 1
    assert (
        rest_client._session.headers[DataSharingRestClient.CAPABILITIES_HEADER]
        == DataSharingRestClient.VERSIONLESS_CDF
    )
    assert result.columns.tolist() == ["a", "region", "_change_type", "_commit_timestamp"]
    assert "_commit_version" not in result
    if empty:
        assert result.empty
    else:
        expected = change_data.copy()
        expected.insert(1, "region", "west")
        pd.testing.assert_frame_equal(result, expected, check_dtype=False)


@pytest.mark.parametrize("convert_in_batches", [False, True])
def test_table_changes_to_pandas_non_partitioned_delta(tmp_path, convert_in_batches):
    # Create basic data frame.
    pdf1 = pd.DataFrame({"a": [1, 2, 3], "b": ["a", "b", "c"]})
    pdf2 = pd.DataFrame({"a": [4, 5, 6], "b": ["d", "e", "f"]})
    pdf3 = pd.DataFrame({"a": [7, 8, 9], "b": ["x", "y", "z"]})
    pdf4 = pd.DataFrame({"a": [7, 8, 9], "b": ["x", "y", "z"]})

    # Add change type (which is present in the parquet files).
    pdf3[DeltaSharingReader._change_type_col_name()] = "update_preimage"
    pdf4[DeltaSharingReader._change_type_col_name()] = "update_postimage"

    # Save.
    pdf1.to_parquet(tmp_path / "pdf1.parquet")
    pdf2.to_parquet(tmp_path / "pdf2.parquet")
    pdf3.to_parquet(tmp_path / "pdf3.parquet")
    pdf4.to_parquet(tmp_path / "pdf4.parquet")

    # Version and timestamp are not in the parquet files; but are expected by the conversion.
    timestamp1 = 1652110000000
    timestamp2 = 1652120000000
    timestamp3 = 1652130000000
    timestamp4 = 1652140000000

    version1 = 1
    version2 = 2
    version3 = 3
    version4 = 4

    # The change type is also expected for add/remove actions.
    pdf1[DeltaSharingReader._change_type_col_name()] = "insert"
    pdf2[DeltaSharingReader._change_type_col_name()] = "delete"

    pdf1[DeltaSharingReader._commit_version_col_name()] = version1
    pdf2[DeltaSharingReader._commit_version_col_name()] = version2
    pdf3[DeltaSharingReader._commit_version_col_name()] = version3
    pdf4[DeltaSharingReader._commit_version_col_name()] = version4

    pdf1[DeltaSharingReader._commit_timestamp_col_name()] = timestamp1
    pdf2[DeltaSharingReader._commit_timestamp_col_name()] = timestamp2
    pdf3[DeltaSharingReader._commit_timestamp_col_name()] = timestamp3
    pdf4[DeltaSharingReader._commit_timestamp_col_name()] = timestamp4

    class RestClientMock:
        def list_table_changes(
            self, table: Table, cdfOptions: CdfOptions
        ) -> ListTableChangesResponse:
            assert table == Table("table_name", "share_name", "schema_name")

            schema_string = (
                '{"fields":['
                '{"metadata":{},"name":"a","nullable":true,"type":"long"},'
                '{"metadata":{},"name":"b","nullable":true,"type":"string"}'
                '],"type":"struct"}'
            ).replace('"', r"\"")
            lines = [
                f"""{{
                    "protocol": {{
                        "deltaProtocol": {{
                            "minReaderVersion": 3,
                            "minWriterVersion": 7,
                            "readerFeatures": ["deletionVectors"],
                            "writerFeatures":
                                ["deletionVectors", "changeDataFeed"]
                        }}
                    }}
                }}""",
                f"""{{
                    "metaData":{{
                        "version":0,
                        "deltaMetadata":{{
                            "id":"some-table-id",
                            "format": {{
                                "provider": "parquet",
                                "options": {{}}
                            }},
                            "schemaString":"{schema_string}",
                            "partitionColumns":[],
                            "configuration":{{
                                "delta.enableChangeDataFeed": "true"
                            }}
                        }}
                    }}
                }}""",
                f"""{{
                    "file":{{
                        "id":"pdf1",
                        "version":{version1},
                        "timestamp":{timestamp1},
                        "deltaSingleAction":{{
                            "add":{{
                                "path":"{str(tmp_path / "pdf1.parquet")}",
                                "partitionValues":{{}},
                                "modificationTime":{timestamp1},
                                "dataChange": true,
                                "size":0
                            }}
                        }}
                    }}
                }}""",
                f"""{{
                    "file":{{
                        "id":"pdf2",
                        "version":{version2},
                        "timestamp":{timestamp2},
                        "deltaSingleAction":{{
                            "remove":{{
                                "path":"{str(tmp_path / "pdf2.parquet")}",
                                "partitionValues":{{}},
                                "dataChange": true,
                                "size":0
                            }}
                        }}
                    }}
                }}""",
                f"""{{
                    "file":{{
                        "id":"pdf3",
                        "version":{version3},
                        "timestamp":{timestamp3},
                        "deltaSingleAction":{{
                            "cdc":{{
                                "path":"{str(tmp_path / "pdf3.parquet")}",
                                "partitionValues":{{}},
                                "dataChange": false,
                                "size":0
                            }}
                        }}
                    }}
                }}""",
                f"""{{
                    "file":{{
                        "id":"pdf4",
                        "version":{version4},
                        "timestamp":{timestamp4},
                        "deltaSingleAction":{{
                            "cdc":{{
                                "path":"{str(tmp_path / "pdf4.parquet")}",
                                "partitionValues":{{}},
                                "dataChange": false,
                                "size":0
                            }}
                        }}
                    }}
                }}""",
            ]
            return ListTableChangesResponse(protocol=None, metadata=None, actions=None, lines=lines)

        def set_delta_format_header(self, for_cdf=False):
            return

        def remove_delta_format_header(self):
            return

    reader = DeltaSharingReader(
        Table("table_name", "share_name", "schema_name"),
        RestClientMock(),
        use_delta_format=True,
        convert_in_batches=convert_in_batches,
    )
    pdf = reader.table_changes_to_pandas(CdfOptions())
    pd.testing.assert_frame_equal(reader.table_changes_to_arrow(CdfOptions()).to_pandas(), pdf)
    pdf["_commit_timestamp"] = pdf["_commit_timestamp"].astype("int") // 1000

    expected = pd.concat([pdf1, pdf2, pdf3, pdf4]).reset_index(drop=True)

    pd.testing.assert_frame_equal(pdf, expected)


class _AutoresolveCdfRestClient:
    def __init__(self, resolved_format, parquet_file):
        self.resolved_format = resolved_format
        self.parquet_file = parquet_file
        self.autoresolve_calls = []
        self.autoresolve_pins = []
        self.cdf_options = []
        self.delta_format_header_set = False

    def autoresolve_query_format(
        self,
        table: Table,
        for_cdf: bool = False,
        version: Optional[int] = None,
        timestamp: Optional[str] = None,
    ):
        self.autoresolve_calls.append((table, for_cdf))
        self.autoresolve_pins.append((version, timestamp))
        return self.resolved_format

    def set_delta_format_header(self, for_cdf=False):
        assert for_cdf
        self.delta_format_header_set = True

    def remove_delta_format_header(self):
        return

    def list_table_changes(self, table: Table, cdfOptions: CdfOptions) -> ListTableChangesResponse:
        self.cdf_options.append(cdfOptions)
        if self.delta_format_header_set:
            return ListTableChangesResponse(
                protocol=None,
                metadata=None,
                actions=None,
                lines=_single_add_cdf_delta_lines(self.parquet_file),
            )
        return ListTableChangesResponse(
            protocol=None,
            metadata=Metadata(schema_string=_SCHEMA_A),
            actions=[
                AddFile(
                    url=str(self.parquet_file),
                    id="change",
                    partition_values={},
                    size=0,
                    stats="",
                    timestamp=1000,
                    version=0,
                )
            ],
            lines=None,
        )


@pytest.mark.parametrize(
    "resolved_format,expected_historical_metadata",
    [("delta", True), ("parquet", None)],
)
def test_table_changes_to_pandas_autoresolves_format(
    tmp_path, resolved_format, expected_historical_metadata
):
    parquet_file = tmp_path / "change.parquet"
    pd.DataFrame({"a": [1]}).to_parquet(parquet_file)
    rest_client = _AutoresolveCdfRestClient(resolved_format, parquet_file)

    pdf = DeltaSharingReader(_TEST_TABLE, rest_client).table_changes_to_pandas(
        CdfOptions(starting_version=0)
    )

    assert rest_client.autoresolve_calls == [(_TEST_TABLE, True)]
    assert rest_client.autoresolve_pins == [(None, None)]
    assert rest_client.delta_format_header_set == (resolved_format == "delta")
    assert rest_client.cdf_options == [
        CdfOptions(starting_version=0, include_historical_metadata=expected_historical_metadata)
    ]
    assert pdf["a"].tolist() == [1]
    assert pdf[DeltaSharingReader._change_type_col_name()].tolist() == ["insert"]
    assert pdf[DeltaSharingReader._commit_version_col_name()].tolist() == [0]


@pytest.mark.parametrize(
    "cdf_options,expected_pin",
    [
        (CdfOptions(starting_version=0, ending_version=5), (5, None)),
        (
            CdfOptions(starting_version=0, ending_timestamp="2024-01-01T00:00:00Z"),
            (None, "2024-01-01T00:00:00Z"),
        ),
        # ending_version is preferred when both are set
        (
            CdfOptions(
                starting_version=0, ending_version=5, ending_timestamp="2024-01-01T00:00:00Z"
            ),
            (5, None),
        ),
        # starting bounds alone do not pin the probe
        (CdfOptions(starting_timestamp="2023-01-01T00:00:00Z"), (None, None)),
    ],
)
def test_table_changes_to_pandas_autoresolve_pins_to_cdf_range_end(
    tmp_path, cdf_options, expected_pin
):
    parquet_file = tmp_path / "change.parquet"
    pd.DataFrame({"a": [1]}).to_parquet(parquet_file)
    rest_client = _AutoresolveCdfRestClient("parquet", parquet_file)

    DeltaSharingReader(_TEST_TABLE, rest_client).table_changes_to_pandas(cdf_options)

    assert rest_client.autoresolve_pins == [expected_pin]


def test_table_changes_to_pandas_autoresolve_keeps_caller_historical_metadata(tmp_path):
    parquet_file = tmp_path / "change.parquet"
    pd.DataFrame({"a": [1]}).to_parquet(parquet_file)
    rest_client = _AutoresolveCdfRestClient("delta", parquet_file)

    DeltaSharingReader(_TEST_TABLE, rest_client).table_changes_to_pandas(
        CdfOptions(starting_version=0, include_historical_metadata=False)
    )

    assert rest_client.cdf_options == [
        CdfOptions(starting_version=0, include_historical_metadata=False)
    ]


@pytest.mark.parametrize("use_delta_format", [False, True])
def test_table_changes_to_pandas_explicit_format_skips_autoresolve(tmp_path, use_delta_format):
    parquet_file = tmp_path / "change.parquet"
    pd.DataFrame({"a": [1]}).to_parquet(parquet_file)
    # The resolved format would contradict the explicit choice if it were consulted.
    rest_client = _AutoresolveCdfRestClient(
        "parquet" if use_delta_format else "delta", parquet_file
    )

    pdf = DeltaSharingReader(
        _TEST_TABLE, rest_client, use_delta_format=use_delta_format
    ).table_changes_to_pandas(CdfOptions(starting_version=0))

    assert rest_client.autoresolve_calls == []
    assert rest_client.delta_format_header_set == use_delta_format
    assert rest_client.cdf_options == [CdfOptions(starting_version=0)]
    assert pdf["a"].tolist() == [1]


@pytest.mark.parametrize("use_delta_format", [False, True])
@pytest.mark.parametrize("query_type", ["snapshot", "cdf"])
def test_end_stream_action_error_surfaces_to_user(
    rest_client, monkeypatch, use_delta_format, query_type
):
    if use_delta_format:
        protocol = {"deltaProtocol": {"minReaderVersion": 1, "minWriterVersion": 2}}
        metadata = {
            "deltaMetadata": {
                "id": "table-id",
                "format": {"provider": "parquet", "options": {}},
                "schemaString": _SCHEMA_A,
                "partitionColumns": [],
                "configuration": {},
            }
        }
    else:
        protocol = {"minReaderVersion": 1}
        metadata = {
            "id": "table-id",
            "format": {"provider": "parquet", "options": {}},
            "schemaString": _SCHEMA_A,
            "partitionColumns": [],
        }
    error = {
        "endStreamAction": {
            "errorMessage": "UNSUPPORTED_TABLE_FEATURES: deletionVectors",
            "httpStatusErrorCode": 400,
        }
    }
    lines = [json.dumps(action) for action in [{"protocol": protocol}, {"metaData": metadata}]]
    lines.append(json.dumps(error))

    sent_capabilities = []

    def send(request, **_kwargs):
        sent_capabilities.append(request.headers[DataSharingRestClient.CAPABILITIES_HEADER])
        response = Response()
        response._content_consumed = True
        response.encoding = "utf-8"
        response.status_code = 200
        response_format = "delta" if use_delta_format else "parquet"
        response.headers[DataSharingRestClient.CAPABILITIES_HEADER] = (
            f"responseformat={response_format};includeendstreamaction=true"
        )
        response.headers[DataSharingRestClient.DELTA_TABLE_VERSION_HEADER] = "3"
        response._content = "\n".join(lines).encode()
        return response

    monkeypatch.setattr(rest_client._session, "send", send)
    reader = DeltaSharingReader(_TEST_TABLE, rest_client, use_delta_format=use_delta_format)

    with pytest.raises(DeltaSharingServerError) as e:
        if query_type == "snapshot":
            reader.to_pandas()
        else:
            reader.table_changes_to_pandas(CdfOptions(starting_version=1))
    assert str(e.value) == "Server Exception[400]: UNSUPPORTED_TABLE_FEATURES: deletionVectors"
    assert len(sent_capabilities) == 1
    assert sent_capabilities[0].endswith(";includeendstreamaction=true")
