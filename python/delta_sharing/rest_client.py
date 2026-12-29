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
import collections
from contextlib import contextmanager
from dataclasses import dataclass
import json
from typing import Any, ClassVar, Dict, Iterable, List, Mapping, Optional, Sequence
from urllib.parse import quote, urlparse
import time
import logging
import pprint

import requests
from requests.exceptions import HTTPError, ConnectionError

from delta_sharing.protocol import (
    AddFile,
    FileAction,
    CdfOptions,
    DeltaSharingProfile,
    Metadata,
    Protocol,
    Share,
    Schema,
    Table,
)

from delta_sharing._internal_auth import AuthCredentialProviderFactory


class DeltaSharingServerError(Exception):
    """
    Raised when the server reports an error inside a streamed response. Errors that happen after
    the server has sent HTTP 200 cannot change the status code, so the server returns them in an
    EndStreamAction at the end of the response instead.
    """

    def __init__(self, message: str, status_code: Optional[int] = None):
        prefix = "Server Exception" if status_code is None else f"Server Exception[{status_code}]"
        super().__init__(f"{prefix}: {message}")
        self.status_code = status_code


class MissingEndStreamActionError(Exception):
    """
    Raised when the server promised an EndStreamAction at the end of the response, but the last
    line is not one. This usually means the response was truncated.
    """


@dataclass(frozen=True)
class ListSharesResponse:
    shares: Sequence[Share]
    next_page_token: Optional[str]


@dataclass(frozen=True)
class ListSchemasResponse:
    schemas: Sequence[Schema]
    next_page_token: Optional[str]


@dataclass(frozen=True)
class ListTablesResponse:
    tables: Sequence[Table]
    next_page_token: Optional[str]


@dataclass(frozen=True)
class ListAllTablesResponse:
    tables: Sequence[Table]
    next_page_token: Optional[str]


@dataclass(frozen=True)
class QueryTableMetadataResponse:
    delta_table_version: int
    protocol: Protocol
    metadata: Metadata


@dataclass(frozen=True)
class QueryTableVersionResponse:
    delta_table_version: int


@dataclass(frozen=True)
class ListFilesInTableResponse:
    delta_table_version: int
    protocol: Protocol
    metadata: Metadata
    add_files: Sequence[AddFile]
    lines: Sequence[str]


@dataclass(frozen=True)
class ListTableChangesResponse:
    """Delta responses retain raw lines for Kernel; parsed fields are Parquet-only."""

    protocol: Protocol
    metadata: Metadata
    actions: Sequence[FileAction]
    lines: Sequence[str]
    is_versionless_cdf: bool = False


def retry_with_exponential_backoff(func):
    def func_with_retry(self, *arg, **kwargs):
        times_retried = 0
        sleep_ms = 100
        while True:
            times_retried += 1
            try:
                return func(self, *arg, **kwargs)
            except Exception as e:
                if self._should_retry(e) and times_retried <= self._num_retries:
                    status = None
                    if isinstance(e, HTTPError) and e.response is not None:
                        status = e.response.status_code
                    elif isinstance(e, DeltaSharingServerError):
                        status = e.status_code
                    logging.info(
                        "Sleeping %s ms to retry after %s (HTTP status: %s)",
                        sleep_ms,
                        type(e).__name__,
                        status,
                    )
                    self._sleeper(sleep_ms)
                    sleep_ms *= 2
                elif self._error_on_expired_token(e):
                    raise HTTPError(
                        "It may be caused by an expired token as it has expired at "
                        + f"{self._profile.expiration_time}"
                    ) from e
                else:
                    raise e

    return func_with_retry


def _client_user_agent() -> str:
    try:
        from delta_sharing.version import __version__
        import pandas
        import pyarrow
        import platform

        return (
            f"Delta-Sharing-Python/{__version__}"
            + f" pandas/{pandas.__version__}"
            + f" PyArrow/{pyarrow.__version__}"
            + f" Python/{platform.python_version()}"
            + f" System/{platform.platform()}"
        )
    except Exception as e:
        logging.warning(
            f"Unable to load version information for Delta Sharing because of error {e}"
        )
        return "Delta-Sharing-Python/<unknown>"


class DataSharingRestClient:
    USER_AGENT: ClassVar[str] = _client_user_agent()
    DELTA_RESPONSE_FORMAT = "responseformat=delta"
    DELTA_AND_PARQUET_RESPONSE_FORMAT = "responseformat=delta,parquet"
    DELTA_SNAPSHOT_READER_FEATURES = "readerfeatures=deletionvectors,columnmapping,timestampntz"
    DELTA_CDF_READER_FEATURES = "readerfeatures=deletionvectors,columnmapping"
    CAPABILITIES_HEADER = "delta-sharing-capabilities"
    VERSIONLESS_CDF = "versionlesscdf=true"
    INCLUDE_END_STREAM_ACTION = "includeendstreamaction=true"
    DELTA_TABLE_VERSION_HEADER = "delta-table-version"
    DELTA_FORMAT = "delta"
    PARQUET_FORMAT = "parquet"

    def __init__(self, profile: DeltaSharingProfile, num_retries=10):
        self._profile = profile
        self._num_retries = num_retries
        self._sleeper = lambda sleep_ms: time.sleep(sleep_ms / 1000)
        self.__auth_session(profile)

        self._session.headers.update(
            {
                "User-Agent": DataSharingRestClient.USER_AGENT,
            }
        )
        self.__set_capabilities_header()

    def __auth_session(self, profile):
        self._session = requests.Session()
        self._auth_credential_provider = (
            AuthCredentialProviderFactory.create_auth_credential_provider(profile)
        )
        if urlparse(profile.endpoint).hostname == "localhost":
            self._session.verify = False

    def __get_reader_features(self, for_cdf):
        if for_cdf:
            return DataSharingRestClient.DELTA_CDF_READER_FEATURES
        else:
            return DataSharingRestClient.DELTA_SNAPSHOT_READER_FEATURES

    def __set_capabilities_header(self, response_format=None, for_cdf=False):
        if response_format is None:
            self._session.headers.pop(DataSharingRestClient.CAPABILITIES_HEADER, None)
        else:
            self._session.headers[DataSharingRestClient.CAPABILITIES_HEADER] = ";".join(
                [response_format, self.__get_reader_features(for_cdf)]
            )

    def set_sharing_capabilities_header(self, for_cdf=False):
        self.__set_capabilities_header(
            DataSharingRestClient.DELTA_AND_PARQUET_RESPONSE_FORMAT, for_cdf
        )

    def remove_sharing_capabilities_header(self):
        self.__set_capabilities_header()

    def set_delta_format_header(self, for_cdf=False):
        self.__set_capabilities_header(DataSharingRestClient.DELTA_RESPONSE_FORMAT, for_cdf)

    def remove_delta_format_header(self):
        self.__set_capabilities_header()

    def __request_capabilities_headers(self, *capabilities: str) -> Dict[str, str]:
        # Some capabilities only apply to specific endpoints, so they are added per request rather
        # than to the session headers: only queryTable and queryTableChanges return
        # EndStreamAction, and only queryTableChanges can return versionless CDF.
        session_capabilities = self._session.headers.get(DataSharingRestClient.CAPABILITIES_HEADER)
        all_capabilities = ([session_capabilities] if session_capabilities else []) + list(
            capabilities
        )
        return {DataSharingRestClient.CAPABILITIES_HEADER: ";".join(all_capabilities)}

    @staticmethod
    def _response_capability_values(headers: Mapping[str, str], name: str) -> List[str]:
        """
        Returns the values of capability `name` in the response capabilities header, one per
        occurrence, stripped and lowercased. The header has the form "key1=value1;key2=v2,v3" and
        capability names are case-insensitive.
        """
        capabilities = headers.get(DataSharingRestClient.CAPABILITIES_HEADER, "")
        values = []
        for capability in capabilities.split(";"):
            key, _, value = capability.partition("=")
            if key.strip().lower() == name:
                values.append(value.strip().lower())
        return values

    @staticmethod
    def _response_includes_end_stream_action(headers: Mapping[str, str]) -> bool:
        return "true" in DataSharingRestClient._response_capability_values(
            headers, "includeendstreamaction"
        )

    @staticmethod
    def _read_lines_and_check_end_stream_action(
        headers: Mapping[str, str], lines: Iterable[str]
    ) -> List[str]:
        """
        Reads all response lines and handles the EndStreamAction the server may append. Returns
        the lines without the EndStreamAction, so callers can parse them as before.
        """
        all_lines = list(lines)
        last_line = all_lines[-1] if all_lines else None

        if not DataSharingRestClient._response_includes_end_stream_action(headers):
            # Servers that don't send EndStreamAction report errors after HTTP 200 by writing an
            # invalid JSON line that contains the error, so the client fails instead of returning
            # partial results.
            if last_line:
                try:
                    json.loads(last_line)
                except ValueError:
                    raise DeltaSharingServerError(
                        f"Invalid JSON in the last line of the response: {last_line}"
                    ) from None
            return all_lines
        else:
            end_stream_action = None
            if last_line is not None:
                try:
                    end_stream_action = json.loads(last_line).get("endStreamAction")
                except (ValueError, AttributeError):
                    pass

            if end_stream_action is None:
                raise MissingEndStreamActionError(
                    "The server responded with includeendstreamaction=true but the last line of "
                    f"the response ({len(all_lines)} lines) is not an EndStreamAction: {last_line}"
                )
            elif end_stream_action.get("errorMessage") is not None:
                raise DeltaSharingServerError(
                    end_stream_action["errorMessage"], end_stream_action.get("httpStatusErrorCode")
                )
            else:
                return all_lines[:-1]

    @staticmethod
    def _response_has_versionless_cdf(headers: Mapping[str, str]) -> bool:
        return "true" in DataSharingRestClient._response_capability_values(
            headers, "versionlesscdf"
        )

    @staticmethod
    def _response_uses_delta_format(headers: Mapping[str, str]) -> bool:
        return any(
            "delta" in {response_format.strip() for response_format in value.split(",")}
            for value in DataSharingRestClient._response_capability_values(
                headers, "responseformat"
            )
        )

    @staticmethod
    def _validate_cdf_actions(actions, is_versionless_cdf: bool):
        if any(action is None for action in actions):
            raise ValueError("CDF response contains an unknown file action")
        if is_versionless_cdf:
            if any(not isinstance(action, AddFile) for action in actions):
                raise ValueError("View CDF responses must contain only add file actions")
            return
        if any(action.timestamp is None for action in actions):
            raise ValueError("CDF file actions must include a timestamp")
        if any(action.version is None for action in actions):
            raise ValueError("Table CDF file actions must include a version")

    @retry_with_exponential_backoff
    def list_shares(
        self, *, max_results: Optional[int] = None, page_token: Optional[str] = None
    ) -> ListSharesResponse:
        data: Dict = {}
        if max_results is not None:
            data["maxResults"] = max_results
        if page_token is not None:
            data["pageToken"] = page_token

        with self._get_internal("/shares", data) as lines:
            shares_json = json.loads(next(lines))
            return ListSharesResponse(
                shares=[Share.from_json(share_json) for share_json in shares_json.get("items", [])],
                next_page_token=shares_json.get("nextPageToken", None),
            )

    @retry_with_exponential_backoff
    def list_schemas(
        self, share: Share, *, max_results: Optional[int] = None, page_token: Optional[str] = None
    ) -> ListSchemasResponse:
        data: Dict = {}
        if max_results is not None:
            data["maxResults"] = max_results
        if page_token is not None:
            data["pageToken"] = page_token

        with self._get_internal(f"/shares/{share.name}/schemas", data) as lines:
            schemas_json = json.loads(next(lines))
            return ListSchemasResponse(
                schemas=[
                    Schema.from_json(schema_json) for schema_json in schemas_json.get("items", [])
                ],
                next_page_token=schemas_json.get("nextPageToken", None),
            )

    @retry_with_exponential_backoff
    def list_tables(
        self, schema: Schema, *, max_results: Optional[int] = None, page_token: Optional[str] = None
    ) -> ListTablesResponse:
        data: Dict = {}
        if max_results is not None:
            data["maxResults"] = max_results
        if page_token is not None:
            data["pageToken"] = page_token

        with self._get_internal(
            f"/shares/{schema.share}/schemas/{schema.name}/tables", data
        ) as lines:
            tables_json = json.loads(next(lines))
            return ListTablesResponse(
                tables=[Table.from_json(table_json) for table_json in tables_json.get("items", [])],
                next_page_token=tables_json.get("nextPageToken", None),
            )

    @retry_with_exponential_backoff
    def list_all_tables(
        self, share: Share, *, max_results: Optional[int] = None, page_token: Optional[str] = None
    ) -> ListAllTablesResponse:
        data: Dict = {}
        if max_results is not None:
            data["maxResults"] = max_results
        if page_token is not None:
            data["pageToken"] = page_token

        with self._get_internal(f"/shares/{share.name}/all-tables", data) as lines:
            tables_json = json.loads(next(lines))
            return ListAllTablesResponse(
                tables=[Table.from_json(table_json) for table_json in tables_json.get("items", [])],
                next_page_token=tables_json.get("nextPageToken", None),
            )

    @retry_with_exponential_backoff
    def query_table_metadata(self, table: Table) -> QueryTableMetadataResponse:
        with self._get_internal(
            f"/shares/{table.share}/schemas/{table.schema}/tables/{table.name}/metadata",
            return_headers=True,
        ) as values:
            headers = values[0]
            # it's a bug in the server if it doesn't return delta-table-version in the header
            if DataSharingRestClient.DELTA_TABLE_VERSION_HEADER not in headers:
                raise LookupError("Missing delta-table-version header")
            lines = values[1]
            protocol_json = json.loads(next(lines))
            metadata_json = json.loads(next(lines))
            return QueryTableMetadataResponse(
                delta_table_version=int(
                    headers.get(DataSharingRestClient.DELTA_TABLE_VERSION_HEADER)
                ),
                protocol=Protocol.from_json(protocol_json["protocol"]),
                metadata=Metadata.from_json(metadata_json["metaData"]),
            )

    @staticmethod
    def _change_data_feed_enabled(lines) -> bool:
        """Reads delta.enableChangeDataFeed from the metaData action of a metadata response."""
        for line in lines:
            action = json.loads(line)
            if "metaData" in action:
                metadata = action["metaData"]
                metadata = metadata.get("deltaMetadata", metadata)
                configuration = metadata.get("configuration") or {}
                enabled = configuration.get("delta.enableChangeDataFeed", "false")
                return str(enabled).lower() == "true"
        return False

    @retry_with_exponential_backoff
    def autoresolve_query_format(
        self,
        table: Table,
        for_cdf: bool = False,
        version: Optional[int] = None,
        timestamp: Optional[str] = None,
    ):
        """
        This function determines the query format for the table (parquet or delta).
        It sends a query table metadata request with capabilities set to parquet and delta
        and uses what the server responds to use in the header.
        Set for_cdf to advertise the reader features the CDF delta path supports. For CDF, delta
        is only used when the table doesn't have change data feed enabled, i.e. when the parquet
        CDF path can't serve the query.
        For CDF, pass the end of the range as version or timestamp so the format matches the
        snapshot at the end of the CDF range, consistent with the Spark connector.
        """
        self.set_sharing_capabilities_header(for_cdf)

        data: Dict = {}
        if version is not None:
            data["version"] = version
        elif timestamp is not None:
            data["timestamp"] = timestamp

        try:
            with self._get_internal(
                f"/shares/{table.share}/schemas/{table.schema}/tables/{table.name}/metadata",
                data or None,
                return_headers=True,
            ) as values:
                headers = values[0]
                # it's a bug in the server if it doesn't return delta-table-version in the header
                if DataSharingRestClient.DELTA_TABLE_VERSION_HEADER not in headers:
                    raise LookupError("Missing delta-table-version header")
                if DataSharingRestClient.CAPABILITIES_HEADER not in headers:
                    return DataSharingRestClient.PARQUET_FORMAT

                # the response_format will either be responseformat=delta or responseformat=parquet
                response_format = headers[DataSharingRestClient.CAPABILITIES_HEADER]

                # we now parse it to get either "delta" or "parquet"
                if DataSharingRestClient.DELTA_FORMAT not in response_format:
                    return DataSharingRestClient.PARQUET_FORMAT
                # The parquet CDF path already serves tables with change data feed enabled, while
                # the delta CDF path can't yet read ranges that contain schema changes. Keep those
                # tables on parquet so CDF queries that work today don't change paths.
                if for_cdf and DataSharingRestClient._change_data_feed_enabled(values[1]):
                    return DataSharingRestClient.PARQUET_FORMAT
                return DataSharingRestClient.DELTA_FORMAT
        finally:
            # removing the client-reader-features that were set to avoid diverging standard codepath
            self.remove_sharing_capabilities_header()

    @retry_with_exponential_backoff
    def query_table_version(
        self,
        table: Table,
        starting_timestamp: Optional[str] = None,
    ) -> QueryTableVersionResponse:
        query_str = f"/shares/{table.share}/schemas/{table.schema}/tables/{table.name}/version"
        if starting_timestamp is not None:
            query_str += f"?startingTimestamp={quote(starting_timestamp)}"
        with self._get_internal(query_str, return_headers=True) as values:
            headers = values[0]

            # it's a bug in the server if it doesn't return delta-table-version in the header
            if DataSharingRestClient.DELTA_TABLE_VERSION_HEADER not in headers:
                raise LookupError("Missing delta-table-version header")

            table_version = int(headers.get(DataSharingRestClient.DELTA_TABLE_VERSION_HEADER))
            return QueryTableVersionResponse(delta_table_version=table_version)

    @retry_with_exponential_backoff
    def list_files_in_table(
        self,
        table: Table,
        *,
        predicateHints: Optional[Sequence[str]] = None,
        jsonPredicateHints: Optional[str] = None,
        limitHint: Optional[int] = None,
        version: Optional[int] = None,
        timestamp: Optional[str] = None,
    ) -> ListFilesInTableResponse:
        data: Dict = {}
        if predicateHints is not None:
            data["predicateHints"] = predicateHints
        if jsonPredicateHints is not None:
            data["jsonPredicateHints"] = jsonPredicateHints
        if limitHint is not None:
            data["limitHint"] = limitHint
        if version is not None:
            data["version"] = version
        if timestamp is not None:
            data["timestamp"] = timestamp

        with self._post_internal(
            f"/shares/{table.share}/schemas/{table.schema}/tables/{table.name}/query",
            data=data,
            return_headers=True,
            headers=self.__request_capabilities_headers(
                DataSharingRestClient.INCLUDE_END_STREAM_ACTION
            ),
        ) as values:
            headers = values[0]
            # it's a bug in the server if it doesn't return delta-table-version in the header
            if DataSharingRestClient.DELTA_TABLE_VERSION_HEADER not in headers:
                raise LookupError("Missing delta-table-version header")

            all_lines = self._read_lines_and_check_end_stream_action(headers, values[1])

            if self._response_uses_delta_format(headers):
                return ListFilesInTableResponse(
                    delta_table_version=int(
                        headers.get(DataSharingRestClient.DELTA_TABLE_VERSION_HEADER)
                    ),
                    protocol=None,
                    metadata=None,
                    add_files=[],
                    lines=all_lines,
                )
            else:
                lines = iter(all_lines)
                protocol_json = json.loads(next(lines))
                metadata_json = json.loads(next(lines))

                return ListFilesInTableResponse(
                    delta_table_version=int(headers.get("delta-table-version")),
                    protocol=Protocol.from_json(protocol_json["protocol"]),
                    metadata=Metadata.from_json(metadata_json["metaData"]),
                    add_files=[AddFile.from_json(json.loads(file)["file"]) for file in lines],
                    lines=[],
                )

    @retry_with_exponential_backoff
    def list_table_changes(self, table: Table, cdfOptions: CdfOptions) -> ListTableChangesResponse:
        query_str = f"/shares/{table.share}/schemas/{table.schema}/tables/{table.name}/changes?"

        # Add cdf options.
        # We do not validate the CDF options here since the server will perform validations anyways.
        params = []
        if cdfOptions.starting_version is not None:
            params.append(f"startingVersion={cdfOptions.starting_version}")
        if cdfOptions.starting_timestamp is not None:
            params.append(f"startingTimestamp={quote(cdfOptions.starting_timestamp)}")
        if cdfOptions.ending_version is not None:
            params.append(f"endingVersion={cdfOptions.ending_version}")
        if cdfOptions.ending_timestamp is not None:
            params.append(f"endingTimestamp={quote(cdfOptions.ending_timestamp)}")
        if cdfOptions.include_historical_metadata is not None:
            params.append(f"includeHistoricalMetadata={cdfOptions.include_historical_metadata}")
        query_str += "&".join(params)

        with self._get_internal(
            query_str,
            return_headers=True,
            headers=self.__request_capabilities_headers(
                DataSharingRestClient.VERSIONLESS_CDF,
                DataSharingRestClient.INCLUDE_END_STREAM_ACTION,
            ),
        ) as (headers, response_lines):
            has_table_version = DataSharingRestClient.DELTA_TABLE_VERSION_HEADER in headers
            is_versionless_cdf = self._response_has_versionless_cdf(headers)
            if is_versionless_cdf and has_table_version:
                raise LookupError("View CDF response must not include delta-table-version header")
            if not is_versionless_cdf and not has_table_version:
                raise LookupError(
                    "Missing delta-table-version header and versionlesscdf=true response capability"
                )
            all_lines = self._read_lines_and_check_end_stream_action(headers, response_lines)
            if self._response_uses_delta_format(headers):
                return ListTableChangesResponse(
                    protocol=None,
                    metadata=None,
                    actions=None,
                    lines=all_lines,
                    is_versionless_cdf=is_versionless_cdf,
                )
            else:
                lines = iter(all_lines)
                protocol_json = json.loads(next(lines))
                metadata_json = json.loads(next(lines))
                actions: List[FileAction] = []
                for line in lines:
                    actions.append(FileAction.from_json(json.loads(line)))
                self._validate_cdf_actions(actions, is_versionless_cdf)

                return ListTableChangesResponse(
                    protocol=Protocol.from_json(protocol_json["protocol"]),
                    metadata=Metadata.from_json(metadata_json["metaData"]),
                    actions=actions,
                    lines=None,
                    is_versionless_cdf=is_versionless_cdf,
                )

    def close(self):
        self._session.close()

    def _get_internal(
        self,
        target: str,
        data: Optional[Dict[str, Any]] = None,
        return_headers: bool = False,
        headers: Optional[Dict[str, str]] = None,
    ):
        return self._request_internal(
            request=self._session.get,
            return_headers=return_headers,
            target=target,
            params=data,
            headers=headers,
        )

    def _post_internal(
        self,
        target: str,
        data: Optional[Dict[str, Any]] = None,
        return_headers: bool = False,
        headers: Optional[Dict[str, str]] = None,
    ):
        return self._request_internal(
            request=self._session.post,
            return_headers=return_headers,
            target=target,
            json=data,
            headers=headers,
        )

    @contextmanager
    def _request_internal(
        self,
        request,
        return_headers,
        target: str,
        **kwargs,
    ):
        assert target.startswith("/"), "Targets should start with '/'"
        self._auth_credential_provider.add_auth_header(self._session)
        response = request(f"{self._profile.endpoint}{target}", **kwargs)
        try:
            response.raise_for_status()
            lines = response.iter_lines(decode_unicode=True)
            try:
                if return_headers:
                    yield response.headers, lines
                else:
                    yield lines
            finally:
                collections.deque(lines, maxlen=0)
        except HTTPError as e:
            message = e.args[0]
            try:
                reason = pprint.pformat(json.loads(response.text), indent=2)
                message += "\n Response from server: \n {}".format(reason)
            except ValueError:
                pass
            raise HTTPError(message, response=e.response) from None
        finally:
            response.close()

    def _should_retry(self, error):
        if isinstance(error, HTTPError):
            error_code = error.response.status_code
            if error_code == 429:  # Too Many Requests
                return True
            elif 500 <= error_code < 600:  # Internal Error
                return True
            else:
                return False
        elif isinstance(error, DeltaSharingServerError):
            status_code = error.status_code
            return status_code is not None and (status_code == 429 or 500 <= status_code < 600)
        elif isinstance(error, MissingEndStreamActionError):  # Response was likely truncated
            return True
        elif isinstance(error, ConnectionError):  # Unable to connect to service
            return True
        else:
            return False

    def _error_on_expired_token(self, error):
        if isinstance(error, HTTPError) and error.response.status_code == 401:
            try:
                self._auth_credential_provider.is_expired()
            except Exception:
                return False
        else:
            return False
