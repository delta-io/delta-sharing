/*
 * Copyright (2021) The Delta Lake Project Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.delta.sharing.client

import java.sql.Timestamp
import java.util.Locale

import org.apache.hadoop.conf.Configuration
import org.apache.http.HttpHeaders
import org.apache.http.client.methods.{HttpGet, HttpPost, HttpRequestBase}

import io.delta.sharing.client.model.{
  AddCDCFile,
  AddFile,
  AddFileForCDF,
  AwsTempCredentials,
  AzureUserDelegationSas,
  Credentials,
  DeltaTableFiles,
  DeltaTableMetadata,
  EndStreamAction,
  Format,
  GcpOauthToken,
  Metadata,
  Protocol,
  RemoveFile,
  Table,
  TemporaryCredentials
}
import io.delta.sharing.client.util.ConfUtils
import io.delta.sharing.client.util.JsonUtils
import io.delta.sharing.client.util.UnexpectedHttpStatus
import io.delta.sharing.spark.{DeltaSharingConnectionException, DeltaSharingOptions, DeltaSharingServerException, MissingEndStreamActionException, RemoteDeltaLog}

// scalastyle:off maxLineLength
class DeltaSharingRestClientSuite extends DeltaSharingIntegrationTest {

  import DeltaSharingRestClient._

  private val unitTestProfileProvider = new DeltaSharingProfileProvider {
    override def getProfile: DeltaSharingProfile = BearerTokenDeltaSharingProfile(
      shareCredentialsVersion = Some(1),
      endpoint = "http://localhost",
      bearerToken = "token")
  }

  private var spark: org.apache.spark.sql.SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark = org.apache.spark.sql.SparkSession.builder()
      .master("local[1]")
      .appName("DeltaSharingRestClientSuite")
      .getOrCreate()
  }

  override def afterAll(): Unit = {
    try {
      if (spark != null) {
        spark.stop()
        spark = null
      }
    } finally {
      super.afterAll()
    }
  }

  test("parsePath") {
    val emptyShareCredentialsOptions: Map[String, String] = Map.empty
    val testShareCredentialsOptions: Map[String, String] = Map("key" -> "value")

    assert(
      DeltaSharingRestClient.parsePath("file:///foo/bar#a.b.c", emptyShareCredentialsOptions) ==
      ParsedDeltaSharingTablePath("file:///foo/bar", "a", "b", "c"))
    assert(DeltaSharingRestClient.parsePath("file:///foo/bar#bar#a.b.c", emptyShareCredentialsOptions) ==
      ParsedDeltaSharingTablePath("file:///foo/bar#bar", "a", "b", "c"))
    assert(DeltaSharingRestClient.parsePath("file:///foo/bar#bar#a.b.c ", emptyShareCredentialsOptions) ==
      ParsedDeltaSharingTablePath("file:///foo/bar#bar", "a", "b", "c "))
    assert(DeltaSharingRestClient.parsePath("a.b.c", testShareCredentialsOptions) ==
      ParsedDeltaSharingTablePath("", "a", "b", "c"))
    intercept[IllegalArgumentException] {
      DeltaSharingRestClient.parsePath("file:///foo/barr#a.b.c ", testShareCredentialsOptions)
    }
    intercept[IllegalArgumentException] {
      DeltaSharingRestClient.parsePath("file:///foo/bar", emptyShareCredentialsOptions)
    }
    intercept[IllegalArgumentException] {
      DeltaSharingRestClient.parsePath("file:///foo/bar#a.b", emptyShareCredentialsOptions)
    }
    intercept[IllegalArgumentException] {
      DeltaSharingRestClient.parsePath("file:///foo/bar#a.b.c.d", emptyShareCredentialsOptions)
    }
    intercept[IllegalArgumentException] {
      DeltaSharingRestClient.parsePath("#a.b.c", emptyShareCredentialsOptions)
    }
    intercept[IllegalArgumentException] {
      DeltaSharingRestClient.parsePath("foo#a.b.", emptyShareCredentialsOptions)
    }
    intercept[IllegalArgumentException] {
      DeltaSharingRestClient.parsePath("foo#a.b.c.", emptyShareCredentialsOptions)
    }

    // Backtick-quoted share/schema/table names may contain dots (issue #646). The surrounding
    // backticks are stripped and doubled backticks are unescaped.
    assert(
      DeltaSharingRestClient.parsePath("file:///foo/bar#`a.b`.`c.d`.`e.f`", emptyShareCredentialsOptions) ==
      ParsedDeltaSharingTablePath("file:///foo/bar", "a.b", "c.d", "e.f"))
    assert(
      DeltaSharingRestClient.parsePath("`a.b`.`c.d`.`e.f`", testShareCredentialsOptions) ==
      ParsedDeltaSharingTablePath("", "a.b", "c.d", "e.f"))
    // Quoted and unquoted parts can be mixed.
    assert(
      DeltaSharingRestClient.parsePath("file:///foo/bar#`my.share`.schema.table", emptyShareCredentialsOptions) ==
      ParsedDeltaSharingTablePath("file:///foo/bar", "my.share", "schema", "table"))
    // A backtick inside a quoted name is escaped by doubling it.
    assert(
      DeltaSharingRestClient.parsePath("file:///foo/bar#`a``b`.c.d", emptyShareCredentialsOptions) ==
      ParsedDeltaSharingTablePath("file:///foo/bar", "a`b", "c", "d"))
    // An unterminated quote is not a valid path.
    intercept[IllegalArgumentException] {
      DeltaSharingRestClient.parsePath("file:///foo/bar#`a.b.c", emptyShareCredentialsOptions)
    }
    // Characters outside a closing backtick are not a valid path.
    intercept[IllegalArgumentException] {
      DeltaSharingRestClient.parsePath("file:///foo/bar#`a`x.b.c", emptyShareCredentialsOptions)
    }
    // A quoted empty name is still empty and therefore invalid.
    intercept[IllegalArgumentException] {
      DeltaSharingRestClient.parsePath("file:///foo/bar#``.b.c", emptyShareCredentialsOptions)
    }
  }

  private def versionlessCDFLines(responseFormat: String): Seq[String] = {
    val metadata = JsonUtils.toJson(Metadata(
      id = "view-id",
      schemaString = """{"type":"struct","fields":[{"name":"id","type":"integer"},{"name":"_change_type","type":"string"},{"name":"_commit_timestamp","type":"timestamp"}]}""",
      configuration = Map("delta.enableChangeDataFeed" -> "false")))
    if (responseFormat == RESPONSE_FORMAT_DELTA) {
      Seq(
        """{"protocol":{"deltaProtocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":["deletionVectors"],"writerFeatures":["deletionVectors"]}}}""",
        s"""{"metaData":{"deltaMetadata":$metadata}}""",
        """{"file":{"id":"change","deltaSingleAction":{"add":{"path":"https://example.com/change.parquet","partitionValues":{},"size":10,"modificationTime":0,"dataChange":true,"stats":"{\"numRecords\":2}","deletionVector":{"storageType":"p","pathOrInlineDv":"https://example.com/dv.bin","offset":0,"sizeInBytes":16,"cardinality":1}}}}}"""
      )
    } else {
      Seq(
        """{"protocol":{"minReaderVersion":1}}""",
        s"""{"metaData":$metadata}""",
        """{"file":{"url":"https://example.com/change.parquet","id":"change","partitionValues":{},"size":10,"stats":"{\"numRecords\":2}"}}"""
      )
    }
  }

  private def cdfResponse(
      responseFormat: String,
      lines: Seq[String],
      isVersionlessCDF: Boolean = true,
      version: Option[Long] = None): ParsedDeltaSharingResponse = {
    ParsedDeltaSharingResponse(
      version = version,
      respondedFormat = responseFormat,
      lines = lines,
      capabilitiesMap = Map(RESPONSE_FORMAT -> responseFormat) ++
        (if (isVersionlessCDF) Map(VERSIONLESS_CDF -> "true") else Map.empty))
  }

  private def withCDFResponses(
      responseFormat: String,
      responses: Seq[ParsedDeltaSharingResponse],
      paginationEnabled: Boolean = false)(f: DeltaSharingRestClient => Unit): Unit = {
    var requestIndex = 0
    val client = new DeltaSharingRestClient(
      profileProvider = unitTestProfileProvider,
      responseFormat = responseFormat,
      queryTablePaginationEnabled = paginationEnabled,
      maxFilesPerReq = 1) {
      override def getNDJson(
          target: String,
          requireVersion: Boolean,
          setIncludeEndStreamAction: Boolean,
          requestFileIdHash: Option[String] = None,
          setVersionlessCDF: Boolean = false): ParsedDeltaSharingResponse = {
        assert(!requireVersion)
        // Every queryTableChanges request, including later pages, must ask for versionless CDF.
        val request = prepareHeaders(
          new HttpGet(target), setIncludeEndStreamAction, requestFileIdHash, setVersionlessCDF)
        assert(request.getFirstHeader(DELTA_SHARING_CAPABILITIES_HEADER).getValue
          .contains(s"$VERSIONLESS_CDF=true"))
        if (paginationEnabled) {
          assert(target.contains("maxFiles=1"))
          assert(target.contains("pageToken=next-page") == (requestIndex > 0))
        }
        val response = responses(requestIndex)
        requestIndex += 1
        response
      }
    }
    try {
      f(client)
      assert(requestIndex == responses.size)
    } finally {
      client.close()
    }
  }

  private def getViewCDF(client: DeltaSharingRestClient): DeltaTableFiles = {
    client.getCDFFiles(
      Table("view", "schema", "share"),
      Map("startingTimestamp" -> "2026-01-01T00:00:00Z"),
      includeHistoricalMetadata = false,
      fileIdHash = None)
  }

  private def assertNoVersionedCDFActions(result: DeltaTableFiles): Unit = {
    assert(result.addFiles.isEmpty)
    assert(result.cdfFiles.isEmpty)
    assert(result.removeFiles.isEmpty)
    assert(result.additionalMetadatas.isEmpty)
  }

  test("parse missing and present table-version headers") {
    Seq(None, Some(0L), Some(123L)).foreach { tableVersion =>
      val client = new DeltaSharingRestClient(unitTestProfileProvider) {
        override private[client] def getResponse(
            httpRequest: HttpRequestBase,
            allowNoContent: Boolean,
            fetchAsOneString: Boolean,
            setIncludeEndStreamAction: Boolean,
            requestFileIdHash: Option[String],
            setVersionlessCDF: Boolean
        ): (Option[Long], Map[String, String], Seq[String], Option[String]) = {
          (tableVersion, Map.empty, Nil, None)
        }
      }
      try {
        val response = client.getNDJson("http://localhost",
          requireVersion = false, setIncludeEndStreamAction = false)
        assert(response.version == tableVersion)
        if (tableVersion.isEmpty) {
          val getError = intercept[IllegalStateException] {
            client.getNDJson("http://localhost",
              requireVersion = true, setIncludeEndStreamAction = false)
          }
          val postError = intercept[IllegalStateException] {
            client.getNDJsonPost("http://localhost",
              Map.empty[String, String], setIncludeEndStreamAction = false)
          }
          Seq(getError, postError).foreach { error =>
            assert(error.getMessage.contains("Cannot find Delta-Table-Version in the header"))
          }
        } else {
          assert(client.getNDJson("http://localhost",
            requireVersion = true, setIncludeEndStreamAction = false).version == tableVersion)
          assert(client.getNDJsonPost("http://localhost",
            Map.empty[String, String], setIncludeEndStreamAction = false).version == tableVersion)
        }
      } finally {
        client.close()
      }
    }
  }

  test("metadata reports CDF versioning without changing the snapshot schema or version") {
    val metadata = Metadata(id = "view-id",
      schemaString = """{"type":"struct","fields":[{"name":"id","type":"integer"}]}""")
    for {
      responseFormat <- Seq(RESPONSE_FORMAT_PARQUET, RESPONSE_FORMAT_DELTA)
      capability <- Seq(None, Some("false"), Some("true"), Some("invalid"))
    } {
      val lines = if (responseFormat == RESPONSE_FORMAT_DELTA) {
        Seq(
          """{"protocol":{"deltaProtocol":{"minReaderVersion":1,"minWriterVersion":2}}}""",
          s"""{"metaData":{"deltaMetadata":${JsonUtils.toJson(metadata)}}}""")
      } else {
        Seq("""{"protocol":{"minReaderVersion":1}}""",
          s"""{"metaData":${JsonUtils.toJson(metadata)}}""")
      }
      var requests = 0
      val client = new DeltaSharingRestClient(unitTestProfileProvider,
        responseFormat = responseFormat) {
        override private[client] def getResponse(
            httpRequest: HttpRequestBase,
            allowNoContent: Boolean,
            fetchAsOneString: Boolean,
            setIncludeEndStreamAction: Boolean,
            requestFileIdHash: Option[String],
            setVersionlessCDF: Boolean
        ): (Option[Long], Map[String, String], Seq[String], Option[String]) = {
          assert(httpRequest.getURI.getPath.endsWith("/metadata"))
          requests += 1
          val capabilities = Map(RESPONSE_FORMAT -> responseFormat) ++
            capability.map(VERSIONLESS_CDF -> _)
          (Some(7L), capabilities, lines, None)
        }
      }
      try {
        val result = client.getMetadata(Table("view", "schema", "share"))
        assert(result.version == 7L)
        assert(result.isVersionlessCDF == capability.contains("true"))
        assert(result.respondedFormat == responseFormat)
        if (responseFormat == RESPONSE_FORMAT_DELTA) {
          assert(result.lines == lines)
          assert(result.metadata == null)
        } else {
          assert(result.metadata == metadata)
          assert(result.protocol == Protocol(1))
        }
        assert(requests == 1)
      } finally {
        client.close()
      }
    }
  }

  test("versionless metadata still requires a snapshot version header") {
    for (responseFormat <- Seq(RESPONSE_FORMAT_PARQUET, RESPONSE_FORMAT_DELTA)) {
      val client = new DeltaSharingRestClient(unitTestProfileProvider,
        responseFormat = responseFormat) {
        override private[client] def getResponse(
            httpRequest: HttpRequestBase,
            allowNoContent: Boolean,
            fetchAsOneString: Boolean,
            setIncludeEndStreamAction: Boolean,
            requestFileIdHash: Option[String],
            setVersionlessCDF: Boolean
        ): (Option[Long], Map[String, String], Seq[String], Option[String]) = {
          (None, Map(RESPONSE_FORMAT -> responseFormat, VERSIONLESS_CDF -> "true"), Nil, None)
        }
      }
      try {
        val error = intercept[IllegalStateException] {
          client.getMetadata(Table("view", "schema", "share"))
        }
        assert(error.getMessage.contains("Cannot find Delta-Table-Version in the header"))
      } finally {
        client.close()
      }
    }
  }

  test("advertise versionless CDF capability only on batch queryTableChanges requests") {
    val table = Table(name = "view", schema = "schema", share = "share")
    for {
      forStreaming <- Seq(false, true)
      responseFormat <- Seq(RESPONSE_FORMAT_PARQUET, RESPONSE_FORMAT_DELTA)
      paginationEnabled <- Seq(false, true)
    } {
      val capabilitiesByEndpoint = scala.collection.mutable.Map[String, String]()
      val client = new DeltaSharingRestClient(
        unitTestProfileProvider,
        forStreaming = forStreaming,
        responseFormat = responseFormat,
        queryTablePaginationEnabled = paginationEnabled) {
        // Capture the headers each API sends, then abort before any network call.
        override private[client] def getResponse(
            httpRequest: HttpRequestBase,
            allowNoContent: Boolean,
            fetchAsOneString: Boolean,
            setIncludeEndStreamAction: Boolean,
            requestFileIdHash: Option[String],
            setVersionlessCDF: Boolean
        ): (Option[Long], Map[String, String], Seq[String], Option[String]) = {
          prepareHeaders(
            httpRequest, setIncludeEndStreamAction, requestFileIdHash, setVersionlessCDF)
          capabilitiesByEndpoint(httpRequest.getURI.getPath.split("/").last) =
            httpRequest.getFirstHeader(DELTA_SHARING_CAPABILITIES_HEADER).getValue
          throw new IllegalStateException("request captured")
        }
      }
      try {
        Seq[() => Any](
          () => client.listAllTables(),
          () => client.getMetadata(table),
          () => client.getTableVersion(table),
          () => client.getFiles(table, Nil, None, None, None, None, None, None),
          () => client.getFiles(table, 0L, None, None),
          () => client.getCDFFiles(
            table, Map(DeltaSharingOptions.CDF_START_VERSION -> "0"), false, None)
        ).foreach(call => intercept[IllegalStateException](call()))
        assert(capabilitiesByEndpoint.keySet ==
          Set("shares", "metadata", "version", "query", "changes"))
        capabilitiesByEndpoint.foreach { case (endpoint, capabilities) =>
          assert(capabilities.toLowerCase(Locale.ROOT).contains(s"$VERSIONLESS_CDF=true") ==
            (endpoint == "changes" && !forStreaming),
            s"$endpoint (forStreaming=$forStreaming, paginationEnabled=$paginationEnabled)")
        }
      } finally {
        client.close()
      }
    }
  }

  test("parse versionless Parquet CDF responses without wrapper commit metadata") {
    Seq(false, true).foreach { empty =>
      val lines = versionlessCDFLines(RESPONSE_FORMAT_PARQUET).take(if (empty) 2 else 3)
      withCDFResponses(RESPONSE_FORMAT_PARQUET,
        Seq(cdfResponse(RESPONSE_FORMAT_PARQUET, lines))) { client =>
        val result = getViewCDF(client)
        assert(result.isVersionlessCDF)
        assert(result.version == 0L)
        assert(result.protocol == Protocol(1))
        assert(result.metadata.id == "view-id")
        assert(result.metadata.schemaString.contains("_change_type"))
        assert(result.metadata.schemaString.contains("_commit_timestamp"))
        assert(!result.metadata.schemaString.contains("_commit_version"))
        assert(result.metadata.configuration("delta.enableChangeDataFeed") == "false")
        val expectedFiles = if (empty) Nil else Seq(AddFile(
          "https://example.com/change.parquet", "change", Map.empty, 10L,
          stats = "{\"numRecords\":2}"))
        assert(result.files == expectedFiles)
        assert(result.files.forall(_.getPartitionValuesInDF().isEmpty))
        assert(result.lines.isEmpty)
        assertNoVersionedCDFActions(result)
      }
    }
  }

  test("preserve raw versionless Delta CDF actions and reader features") {
    Seq(false, true).foreach { empty =>
      val lines = versionlessCDFLines(RESPONSE_FORMAT_DELTA).take(if (empty) 2 else 3)
      withCDFResponses(RESPONSE_FORMAT_DELTA,
        Seq(cdfResponse(RESPONSE_FORMAT_DELTA, lines))) { client =>
        val result = getViewCDF(client)
        assert(result.isVersionlessCDF)
        assert(result.version == 0L)
        assert(result.lines == lines)
        assert(result.protocol == null)
        assert(result.metadata == null)
        assert(result.files.isEmpty)
        assertNoVersionedCDFActions(result)
      }
    }
  }

  test("tolerate optional materialization metadata in versionless CDF file wrappers") {
    Seq(RESPONSE_FORMAT_PARQUET, RESPONSE_FORMAT_DELTA).foreach { responseFormat =>
      val baseLines = versionlessCDFLines(responseFormat)
      val file = baseLines.last.replace("\"id\":\"change\"",
        "\"id\":\"change\",\"version\":99,\"timestamp\":9999")
      val lines = baseLines.init :+ file
      withCDFResponses(responseFormat, Seq(cdfResponse(responseFormat, lines))) { client =>
        val result = getViewCDF(client)
        assert(result.isVersionlessCDF)
        assertNoVersionedCDFActions(result)
        if (responseFormat == RESPONSE_FORMAT_DELTA) {
          assert(result.lines == lines)
          assert(result.files.isEmpty)
        } else {
          assert(result.files.head.version == 99L)
          assert(result.files.head.timestamp == 9999L)
          assert(result.files.head.getPartitionValuesInDF().isEmpty)
        }
      }
    }
  }

  test("preserve raw versioned Delta CDF responses") {
    val lines = versionlessCDFLines(RESPONSE_FORMAT_DELTA)
    withCDFResponses(RESPONSE_FORMAT_DELTA, Seq(cdfResponse(
      RESPONSE_FORMAT_DELTA, lines, isVersionlessCDF = false,
      version = Some(123L)))) { client =>
      val result = getViewCDF(client)
      assert(!result.isVersionlessCDF)
      assert(result.version == 123L)
      assert(result.lines == lines)
      assert(result.protocol == null)
      assert(result.metadata == null)
      assert(result.files.isEmpty)
      assertNoVersionedCDFActions(result)
    }
  }

  test("parse paginated versionless CDF responses in both formats") {
    Seq(RESPONSE_FORMAT_PARQUET, RESPONSE_FORMAT_DELTA).foreach { responseFormat =>
      val baseLines = versionlessCDFLines(responseFormat)
      val files = Seq("first", "second").map(baseLines.last.replace("change", _))
      val pages = files.zipWithIndex.map { case (file, index) =>
        val nextPageToken = if (index == 0) "next-page" else null
        val endStream = JsonUtils.toJson(EndStreamAction(null, nextPageToken, null).wrap)
        cdfResponse(responseFormat, baseLines.take(2) ++ Seq(file, endStream))
      }
      withCDFResponses(responseFormat, pages, paginationEnabled = true) { client =>
        val result = getViewCDF(client)
        assert(result.isVersionlessCDF)
        assert(result.version == 0L)
        assertNoVersionedCDFActions(result)
        if (responseFormat == RESPONSE_FORMAT_DELTA) {
          assert(result.lines == baseLines.take(2) ++ files)
          assert(result.protocol == null)
          assert(result.metadata == null)
          assert(result.files.isEmpty)
        } else {
          assert(result.files.map(_.id) == Seq("first", "second"))
          assert(result.files.forall(file => file.version == null && file.timestamp == null))
        }
      }
    }
  }

  test("reject inconsistent versionless CDF responses across pages") {
    for {
      responseFormat <- Seq(RESPONSE_FORMAT_PARQUET, RESPONSE_FORMAT_DELTA)
      mismatch <- Seq("capability", "header", "format", "protocol", "metadata")
    } {
      val lines = versionlessCDFLines(responseFormat)
      val endStream = JsonUtils.toJson(EndStreamAction(null, "next-page", null).wrap)
      val firstPage = cdfResponse(responseFormat, lines :+ endStream)
      val nextLines = mismatch match {
        case "protocol" => lines.updated(0, lines.head.replace("minReaderVersion", "changedVersion"))
        case "metadata" => lines.updated(1, lines(1).replace("view-id", "different-view"))
        case _ => lines
      }
      val nextFormat = if (mismatch == "format") {
        if (responseFormat == RESPONSE_FORMAT_PARQUET) RESPONSE_FORMAT_DELTA else RESPONSE_FORMAT_PARQUET
      } else {
        responseFormat
      }
      val nextPage = cdfResponse(
        nextFormat, nextLines,
        isVersionlessCDF = mismatch != "capability",
        version = if (mismatch == "header") Some(0L) else None)
      withCDFResponses(responseFormat, Seq(firstPage, nextPage), paginationEnabled = true) { client =>
        val error = intercept[IllegalStateException] { getViewCDF(client) }
        assert(error.getMessage.contains("inconsistent version/format/protocol/metadata"), mismatch)
      }
    }
  }

  test("reject inconsistent table CDF versions across pages") {
    for {
      responseFormat <- Seq(RESPONSE_FORMAT_PARQUET, RESPONSE_FORMAT_DELTA)
      (firstVersion, nextVersion) <- Seq((Some(123L), Some(124L)), (Some(0L), None))
    } {
      val lines = versionlessCDFLines(responseFormat).take(2)
      val firstPageEndStream = JsonUtils.toJson(EndStreamAction(null, "next-page", null).wrap)
      val lastPageEndStream = JsonUtils.toJson(EndStreamAction(null, null, null).wrap)
      val pages = Seq(
        cdfResponse(responseFormat, lines :+ firstPageEndStream,
          isVersionlessCDF = false, version = firstVersion),
        cdfResponse(responseFormat, lines :+ lastPageEndStream,
          isVersionlessCDF = false, version = nextVersion))
      withCDFResponses(responseFormat, pages, paginationEnabled = true) { client =>
        val error = intercept[IllegalStateException] {
          client.getCDFFiles(
            Table("table", "schema", "share"),
            Map("startingVersion" -> "0"),
            includeHistoricalMetadata = false,
            fileIdHash = None)
        }
        assert(error.getMessage.contains("inconsistent version/format/protocol/metadata"))
      }
    }
  }

  test("reject missing or conflicting version headers for versionless CDF") {
    for {
      responseFormat <- Seq(RESPONSE_FORMAT_PARQUET, RESPONSE_FORMAT_DELTA)
      hasTableVersion <- Seq(false, true)
    } {
      val response = cdfResponse(responseFormat, versionlessCDFLines(responseFormat),
        isVersionlessCDF = hasTableVersion, version = if (hasTableVersion) Some(0L) else None)
      withCDFResponses(responseFormat, Seq(response)) { client =>
        val error = intercept[IllegalStateException] { getViewCDF(client) }
        val expected = if (hasTableVersion) {
          "View CDF response must not include Delta-Table-Version"
        } else {
          "Cannot find Delta-Table-Version or versionlesscdf=true"
        }
        assert(error.getMessage.contains(expected))
      }
    }
  }

  test("preserve table CDF version zero with and without pagination") {
    for {
      responseFormat <- Seq(RESPONSE_FORMAT_PARQUET, RESPONSE_FORMAT_DELTA)
      paginationEnabled <- Seq(false, true)
    } {
      val lines = versionlessCDFLines(responseFormat).take(2)
      val pages = if (paginationEnabled) {
        Seq("next-page", null).map { nextPageToken =>
          val endStream = JsonUtils.toJson(EndStreamAction(null, nextPageToken, null).wrap)
          cdfResponse(responseFormat, lines :+ endStream,
            isVersionlessCDF = false, version = Some(0L))
        }
      } else {
        Seq(cdfResponse(responseFormat, lines, isVersionlessCDF = false, version = Some(0L)))
      }
      withCDFResponses(responseFormat, pages, paginationEnabled) { client =>
        val result = getViewCDF(client)
        assert(!result.isVersionlessCDF)
        assert(result.version == 0L)
      }
    }
  }

  test("reject versioned actions after the initial versionless CDF metadata") {
    val lines = versionlessCDFLines(RESPONSE_FORMAT_PARQUET)
    val unexpectedActions = Seq(
      AddCDCFile("https://example.com/cdf", "cdf", Map.empty, 1L, 1L, 1L).wrap,
      AddFileForCDF("https://example.com/add", "add", Map.empty, 1L, 1L, 1L).wrap,
      RemoveFile("https://example.com/remove", "remove", Map.empty, 1L, 1L, 1L).wrap)
      .map(JsonUtils.toJson(_)) :+ lines(1)
    unexpectedActions.foreach { action =>
      withCDFResponses(RESPONSE_FORMAT_PARQUET,
        Seq(cdfResponse(RESPONSE_FORMAT_PARQUET, lines :+ action))) { client =>
        val error = intercept[IllegalStateException] { getViewCDF(client) }
        assert(error.getMessage.contains("file actions after the initial protocol and metadata"))
        assert(error.getMessage.contains("isVersionlessCDF=true"))
      }
    }
  }

  test("parsePath with optionsProfileProvider disabled") {
    spark.conf.set(ConfUtils.OPTIONS_PROFILE_PROVIDER_ENABLED_CONF, "false")

    val emptyShareCredentialsOptions: Map[String, String] = Map.empty
    val testShareCredentialsOptions: Map[String, String] = Map("key" -> "value")

    // Should work fine with profile file format when options are empty
    assert(
      DeltaSharingRestClient.parsePath("file:///foo/bar#a.b.c", emptyShareCredentialsOptions) ==
      ParsedDeltaSharingTablePath("file:///foo/bar", "a", "b", "c"))

    // Should fail when shareCredentialsOptions is non-empty
    val e1 = intercept[IllegalArgumentException] {
      DeltaSharingRestClient.parsePath("a.b.c", testShareCredentialsOptions)
    }
    assert(e1.getMessage.contains("DeltaSharingOptionsProfileProvider is disabled"))
    assert(e1.getMessage.contains(ConfUtils.OPTIONS_PROFILE_PROVIDER_ENABLED_CONF))

    // Should fail when path has no profile file (shapeIndex < 0) even with empty options
    val e2 = intercept[IllegalArgumentException] {
      DeltaSharingRestClient.parsePath("a.b.c", emptyShareCredentialsOptions)
    }
    assert(e2.getMessage.contains("you must provide a profile file path"))
    assert(e2.getMessage.contains("profile_file#share.schema.table"))

    // Reset config for other tests
    spark.conf.set(ConfUtils.OPTIONS_PROFILE_PROVIDER_ENABLED_CONF, "true")
  }

  test("DeltaSharingRestClient.apply with optionsProfileProvider disabled") {
    spark.conf.set(ConfUtils.OPTIONS_PROFILE_PROVIDER_ENABLED_CONF, "false")

    val testShareCredentialsOptions: Map[String, String] = Map(
      "shareCredentialsVersion" -> "1",
      "endpoint" -> "https://example.com",
      "bearerToken" -> "test-token"
    )

    // Should fail when trying to create client with shareCredentialsOptions when flag is disabled
    val e = intercept[IllegalArgumentException] {
      DeltaSharingRestClient("", testShareCredentialsOptions)
    }
    assert(e.getMessage.contains("DeltaSharingOptionsProfileProvider is disabled"))
    assert(e.getMessage.contains(ConfUtils.OPTIONS_PROFILE_PROVIDER_ENABLED_CONF))

    // Reset config for other tests
    spark.conf.set(ConfUtils.OPTIONS_PROFILE_PROVIDER_ENABLED_CONF, "true")
  }

  test("Check headers") {
    val httpRequest = new HttpGet("random_url")

    def checkUserAgent(request: HttpRequestBase, containsStreaming: Boolean): Unit = {
      val h = request.getFirstHeader(HttpHeaders.USER_AGENT).getValue
      if (containsStreaming) {
        assert(h.contains(SPARK_STRUCTURED_STREAMING) == containsStreaming)
      } else {
        assert(!h.contains(SPARK_STRUCTURED_STREAMING))
        assert(h.contains("Delta-Sharing-Spark"))
      }

      assert(h.contains(" QueryId-"))
      assert(h.contains(" Hadoop/"))
      assert(h.contains(" Linux/"))
      assert(h.contains(" java/"))
    }

    def getEndStreamActionHeader(endStreamActionEnabled: Boolean): String = {
      if (endStreamActionEnabled) {
        s";$DELTA_SHARING_INCLUDE_END_STREAM_ACTION=true"
      } else {
        ""
      }
    }

    def checkHeaders(
      client: DeltaSharingRestClient,
      responseFormat: String,
      readerFeatures: String,
      endStreamActionEnabled: Boolean,
      forStreaming: Boolean): Unit = {
      try {
        val request = client.prepareHeaders(httpRequest,
          setIncludeEndStreamAction = endStreamActionEnabled)
        checkUserAgent(request, forStreaming)
        val expected = s"${RESPONSE_FORMAT}=$responseFormat$readerFeatures" +
          getEndStreamActionHeader(endStreamActionEnabled)
        val h = request.getFirstHeader(DELTA_SHARING_CAPABILITIES_HEADER)
        assert(h.getValue == expected)

        // Only queryTableChanges requests of a batch client advertise versionless CDF.
        val changesRequest = client.prepareHeaders(
          new HttpGet("random_url"),
          setIncludeEndStreamAction = endStreamActionEnabled,
          setVersionlessCDF = true)
        val versionlessCDF = if (forStreaming) "" else s";$VERSIONLESS_CDF=true"
        val expectedForChanges =
          s"${RESPONSE_FORMAT}=$responseFormat$versionlessCDF$readerFeatures" +
          getEndStreamActionHeader(endStreamActionEnabled)
        assert(changesRequest.getFirstHeader(DELTA_SHARING_CAPABILITIES_HEADER).getValue ==
          expectedForChanges)
      } finally {
        client.close()
      }
    }

    Seq(
      (true, true),
      (true, false),
      (false, true),
      (false, false)
    ).foreach { case (forStreaming, endStreamActionEnabled) =>
      val parquetClient = new DeltaSharingRestClient(
        unitTestProfileProvider,
        forStreaming = forStreaming,
        endStreamActionEnabled = endStreamActionEnabled,
        readerFeatures = "willBeIgnored")
      checkHeaders(parquetClient, "parquet", "", endStreamActionEnabled, forStreaming)

      val readerFeatures = "deletionVectors,columnMapping,timestampNTZ"
      val deltaClient = new DeltaSharingRestClient(
        unitTestProfileProvider,
        forStreaming = forStreaming,
        endStreamActionEnabled = endStreamActionEnabled,
        responseFormat = RESPONSE_FORMAT_DELTA,
        readerFeatures = readerFeatures)
      checkHeaders(
        deltaClient, "delta", s";$READER_FEATURES=$readerFeatures", endStreamActionEnabled, forStreaming
      )

      val fallbackClient = new DeltaSharingRestClient(
        unitTestProfileProvider,
        forStreaming = forStreaming,
        endStreamActionEnabled = endStreamActionEnabled,
        responseFormat = s"$RESPONSE_FORMAT_DELTA,$RESPONSE_FORMAT_PARQUET",
        readerFeatures = readerFeatures)
      checkHeaders(
        fallbackClient, s"delta,parquet", s";$READER_FEATURES=$readerFeatures",
        endStreamActionEnabled, forStreaming
      )
    }
  }

  test("RemoteDeltaLog passes callerOrg option to request header") {
    // Same path as DeltaSharingDataSource: options -> RemoteDeltaLog.apply(..., callerOrg) -> client.
    // Assert the client sends callerOrg in the User-Agent header.
    val options = new DeltaSharingOptions(Map(
      "path" -> "share1.default.table1",
      DeltaSharingOptions.CALLER_ORG_OPTION -> "adobe",
      "endpoint" -> s"https://localhost:$TEST_PORT/delta-sharing",
      "bearerToken" -> "token",
      "shareCredentialsVersion" -> "1"
    ))
    val deltaLog = RemoteDeltaLog(
      "share1.default.table1",
      options.shareCredentialsOptions,
      forStreaming = false,
      options.responseFormat,
      callerOrg = options.callerOrg
    )
    val client = deltaLog.client.asInstanceOf[DeltaSharingRestClient]
    val httpRequest = new HttpGet("random_url")
    val request = client.prepareHeaders(httpRequest, setIncludeEndStreamAction = false)
    val userAgentHeader = request.getFirstHeader(HttpHeaders.USER_AGENT).getValue
    assert(userAgentHeader.contains(" callerOrg-adobe"), s"User-Agent should contain 'callerOrg-adobe': $userAgentHeader")
    assert(userAgentHeader.contains(" QueryId-"), "User-Agent should contain QueryId")
    val queryIdPos = userAgentHeader.indexOf(" QueryId-")
    val callerOrgPos = userAgentHeader.indexOf(" callerOrg-adobe")
    val hadoopPos = userAgentHeader.indexOf(" Hadoop/")
    assert(
      queryIdPos < callerOrgPos && callerOrgPos < hadoopPos,
      s"callerOrg should appear after QueryId and before Hadoop: $userAgentHeader"
    )
  }

  integrationTest("listAllTables") {
    val client = new DeltaSharingRestClient(testProfileProvider, sslTrustAll = true)
    try {
      val expected = Set(
        Table(name = "table1", schema = "default", share = "share1"),
        Table(name = "table2", schema = "default", share = "share2"),
        Table(name = "table3", schema = "default", share = "share1"),
        Table(name = "table4", schema = "default", share = "share3"),
        Table(name = "table5", schema = "default", share = "share3"),
        Table(name = "table7", schema = "default", share = "share1"),
        Table(name = "table_temp_cred", schema = "default", share = "share1"),
        Table(name = "table8", schema = "schema1", share = "share7"),
        Table(name = "table9", schema = "schema2", share = "share7"),
        Table(name = "cdf_table_cdf_enabled", schema = "default", share = "share8"),
        Table(name = "cdf_table_with_partition", schema = "default", share = "share8"),
        Table(name = "cdf_table_with_vacuum", schema = "default", share = "share8"),
        Table(name = "cdf_table_missing_log", schema = "default", share = "share8"),
        Table(name = "streaming_table_with_optimize", schema = "default", share = "share8"),
        Table(name = "streaming_table_metadata_protocol", schema = "default", share = "share8"),
        Table(name = "streaming_notnull_to_null", schema = "default", share = "share8"),
        Table(name = "streaming_null_to_notnull", schema = "default", share = "share8"),
        Table(name = "streaming_cdf_null_to_notnull", schema = "default", share = "share8"),
        Table(name = "streaming_cdf_table", schema = "default", share = "share8"),
        Table(name = "table_reader_version_increased", schema = "default", share = "share8"),
        Table(name = "table_with_no_metadata", schema = "default", share = "share8"),
        Table(name = "table_data_loss_with_checkpoint", schema = "default", share = "share8"),
        Table(name = "table_data_loss_no_checkpoint", schema = "default", share = "share8"),
        Table(name = "test_gzip", schema = "default", share = "share4"),
        Table(name = "table_wasb", schema = "default", share = "share_azure"),
        Table(name = "table_abfs", schema = "default", share = "share_azure"),
        Table(name = "table_temp_cred_abfs", schema = "default", share = "share_azure"),
        Table(name = "table_wasb_change_query_id", schema = "default", share = "share_azure"),
        Table(name = "table_wasb_change_query_id_to_be_null", schema = "default", share = "share_azure"),
        Table(name = "table_wasb_bad_table", schema = "default", share = "share_azure"),
        Table(name = "table_gcs", schema = "default", share = "share_gcp"),
        Table(name = "table_temp_cred_gcs", schema = "default", share = "share_gcp"),
        Table(name = "table_with_cm_name", schema = "default", share = "share8"),
        Table(name = "table_with_cm_id", schema = "default", share = "share8"),
        Table(name = "deletion_vectors_with_dvs_dv_property_on", schema = "default", share = "share8"),
        Table(name = "dv_and_cm_table", schema = "default", share = "share8"),
        Table(name = "timestampntz_cdf_table", schema = "default", share = "share8"),
        Table(name = "12k_rows", schema = "default", share = "share8"),
        Table(name = "timestampntz_cdf_table", schema = "default", share = "share8"),
        Table(name = "add_columns_non_partitioned_cdf", schema = "default", share = "share8"),
        Table(name = "add_columns_partitioned_cdf", schema = "default", share = "share8")
      )
      assert(expected == client.listAllTables().toSet)
    } finally {
      client.close()
    }
  }

  integrationTest("getTableVersion - success") {
    val client = new DeltaSharingRestClient(testProfileProvider, sslTrustAll = true)
    try {
      assert(client.getTableVersion(Table(name = "table2", schema = "default", share = "share2")) == 2)
      assert(client.getTableVersion(Table(name = "table1", schema = "default", share = "share1")) == 2)
      assert(client.getTableVersion(Table(name = "table3", schema = "default", share = "share1")) == 4)
      assert(client.getTableVersion(Table(name = "cdf_table_cdf_enabled", schema = "default", share = "share8"),
        startingTimestamp = Some("2020-01-01T00:00:00Z")) == 0)
    } finally {
      client.close()
    }
  }

  integrationTest("getTableVersion - exceptions") {
    Seq(
      DeltaSharingRestClient.RESPONSE_FORMAT_DELTA, DeltaSharingRestClient.RESPONSE_FORMAT_PARQUET
    ).foreach {
      responseFormat =>
        val client = new DeltaSharingRestClient(
          testProfileProvider,
          sslTrustAll = true,
          responseFormat = responseFormat
        )
        try {
          // OpenSharing always shares history, so a well-formed startingTimestamp is accepted;
          // only a malformed one is rejected.
          val errorMessage = intercept[UnexpectedHttpStatus] {
            client.getTableVersion(Table(name = "table1", schema = "default", share = "share1"),
              startingTimestamp = Some("random_timestamp"))
          }.getMessage
          assert(errorMessage.contains("400 Bad Request"))
        } finally {
          client.close()
        }
    }
  }

  integrationTest("getMetadata") {
    // The response is always in parquet format, because the client allows parquet and the
    // table is a basic table.
    Seq(
      RESPONSE_FORMAT_PARQUET,
      s"${RESPONSE_FORMAT_DELTA},${RESPONSE_FORMAT_PARQUET}",
      s"${RESPONSE_FORMAT_PARQUET},${RESPONSE_FORMAT_DELTA}"
    ).foreach { responseFormat =>
      val client = new DeltaSharingRestClient(
        testProfileProvider,
        sslTrustAll = true,
        responseFormat = responseFormat
      )
      try {
        val tableMatadata =
          client.getMetadata(Table(name = "table2", schema = "default", share = "share2"))
        assert(Protocol(minReaderVersion = 1) == tableMatadata.protocol)
        val expectedMetadata = Metadata(
          id = "f8d5c169-3d01-4ca3-ad9e-7dc3355aedb2",
          format = Format(),
          schemaString = """{"type":"struct","fields":[{"name":"eventTime","type":"timestamp","nullable":true,"metadata":{}},{"name":"date","type":"date","nullable":true,"metadata":{}}]}""",
          partitionColumns = Seq("date"))
        assert(expectedMetadata == tableMatadata.metadata)
      } finally {
        client.close()
      }
    }
  }

  integrationTest("getMetadata with configuration") {
    val client = new DeltaSharingRestClient(testProfileProvider, sslTrustAll = true)
    try {
      val tableMatadata =
        client.getMetadata(Table(name = "cdf_table_cdf_enabled", schema = "default", share = "share8"))
      assert(Protocol(minReaderVersion = 1) == tableMatadata.protocol)
      // metaData carries size and numFiles from the table's
      // checksum file.
      val expectedMetadata = Metadata(
        id = "16736144-3306-4577-807a-d3f899b77670",
        format = Format(),
        schemaString = """{"type":"struct","fields":[{"name":"name","type":"string","nullable":true,"metadata":{}},{"name":"age","type":"integer","nullable":true,"metadata":{}},{"name":"birthday","type":"date","nullable":true,"metadata":{}}]}""",
        configuration = Map("enableChangeDataFeed" -> "true"),
        partitionColumns = Nil,
        size = 2277,
        numFiles = 2)
      assert(expectedMetadata == tableMatadata.metadata)
    } finally {
      client.close()
    }
  }

  integrationTest("getMetadata with parameters") {
    val client = new DeltaSharingRestClient(testProfileProvider, sslTrustAll = true)
    try {
      // metaData carries no version, and the size and numFiles of the version's checksum file.
      val metadataV0 = Metadata(
        id = "1e2201ff-12ad-4c3b-a539-4d34e9e36680",
        format = Format(),
        schemaString = """{"type":"struct","fields":[{"name":"name","type":"string","nullable":false,"metadata":{}}]}""",
        configuration = Map("enableChangeDataFeed" -> "true"),
        partitionColumns = Nil,
        size = 0,
        numFiles = 0
      )
      val responseV0 = client.getMetadata(
        Table(name = "streaming_notnull_to_null", schema = "default", share = "share8"),
        versionAsOf = Some(0)
      )
      assert(Protocol(minReaderVersion = 1) == responseV0.protocol)
      assert(metadataV0 == responseV0.metadata)

      // Version 2 has a checksum file of its own.
      val metadataV2 = metadataV0.copy(
        schemaString = """{"type":"struct","fields":[{"name":"name","type":"string","nullable":true,"metadata":{}}]}""",
        size = 568,
        numFiles = 1
      )
      val responseV2 = client.getMetadata(
        Table(name = "streaming_notnull_to_null", schema = "default", share = "share8"),
        versionAsOf = Some(2)
      )
      assert(Protocol(minReaderVersion = 1) == responseV0.protocol)
      assert(metadataV2 == responseV2.metadata)

      val responseTimestamp = client.getMetadata(
        Table(name = "streaming_notnull_to_null", schema = "default", share = "share8"),
        timestampAsOf = Some("2022-11-13T08:10:50Z")
      )
      assert(Protocol(minReaderVersion = 1) == responseV0.protocol)
      // The timestamp resolves to version 3, whose checksum file has its own size and numFiles.
      assert(metadataV2.copy(size = 1136, numFiles = 2) == responseTimestamp.metadata)
    } finally {
      client.close()
    }
  }

  integrationTest("getMetadata with parameters - exceptions") {
    val client = new DeltaSharingRestClient(testProfileProvider, sslTrustAll = true)
    var errorMessage = intercept[UnexpectedHttpStatus] {
      client.getMetadata(
        Table(name = "streaming_notnull_to_null", schema = "default", share = "share8"),
        versionAsOf = Some(6)
      )
    }.getMessage
    assert(errorMessage.contains("Cannot load table version 6"))

    errorMessage = intercept[UnexpectedHttpStatus] {
      client.getMetadata(
        Table(name = "streaming_notnull_to_null", schema = "default", share = "share8"),
        timestampAsOf = Some("2021-01-01T00:00:00Z")
      )
    }.getMessage
    assert(errorMessage.contains("is before the earliest available version "))
  }

  integrationTest("getFiles using async api error handling") {
    val client = new DeltaSharingRestClient(
      testProfileProvider,
      sslTrustAll = true,
      queryTablePaginationEnabled = true,
      maxFilesPerReq = 1,
      responseFormat = RESPONSE_FORMAT_PARQUET,
      enableAsyncQuery = true
    )
    val table = Table(name = "tableWithAsyncQueryError", schema = "default", share = "share1")

    val errorMessage = intercept[UnexpectedHttpStatus] {
      client.getFiles(
        table,
        predicates = Nil,
        limit = None,
        versionAsOf = None,
        timestampAsOf = None,
        jsonPredicateHints = None,
        refreshToken = None,
        fileIdHash = None
      )
    }.getMessage

    assert(errorMessage.contains("expected error"))
  }

  integrationTest("getFiles using async api") {
    def verifyTableFiles(tableFiles: DeltaTableFiles): Unit = {
      assert(tableFiles.version == 2)
      assert(Protocol(minReaderVersion = 1) == tableFiles.protocol)
      val expectedMetadata = Metadata(
        id = "f8d5c169-3d01-4ca3-ad9e-7dc3355aedb2",
        format = Format(),
        schemaString =
          """{"type":"struct","fields":[{"name":"eventTime","type":"timestamp","nullable":true,"metadata":{}},{"name":"date","type":"date","nullable":true,"metadata":{}}]}""",
        partitionColumns = Seq("date")
      )
      assert(expectedMetadata == tableFiles.metadata)
      assert(tableFiles.files.size == 2)
      val expectedFiles = Seq(
        AddFile(
          url = tableFiles.files(0).url,
          expirationTimestamp = tableFiles.files(0).expirationTimestamp,
          id = "9f1a49539c5cffe1ea7f9e055d5c003c",
          partitionValues = Map("date" -> "2021-04-28"),
          size = 573,
          stats =
            """{"numRecords":1,"minValues":{"eventTime":"2021-04-28T23:33:57.955Z"},"maxValues":{"eventTime":"2021-04-28T23:33:57.955Z"},"nullCount":{"eventTime":0}}"""
        ),
        AddFile(
          url = tableFiles.files(1).url,
          expirationTimestamp = tableFiles.files(1).expirationTimestamp,
          id = "cd2209b32f5ed5305922dd50f5908a75",
          partitionValues = Map("date" -> "2021-04-28"),
          size = 573,
          stats =
            """{"numRecords":1,"minValues":{"eventTime":"2021-04-28T23:33:48.719Z"},"maxValues":{"eventTime":"2021-04-28T23:33:48.719Z"},"nullCount":{"eventTime":0}}"""
        )
      )
      assert(expectedFiles == tableFiles.files.toList)
      assert(tableFiles.files(0).expirationTimestamp > System.currentTimeMillis())
    }

    Seq(false, true).foreach { paginationEnabled => {
      val client = new DeltaSharingRestClient(
        testProfileProvider,
        sslTrustAll = true,
        queryTablePaginationEnabled = paginationEnabled,
        maxFilesPerReq = 1,
        responseFormat = RESPONSE_FORMAT_PARQUET,
        enableAsyncQuery = true
      )
      val table = Table(name = "table2", schema = "default", share = "share2")
      val tableFiles =
        client.getFiles(
          table,
          predicates = Nil,
          limit = None,
          versionAsOf = None,
          timestampAsOf = None,
          jsonPredicateHints = None,
          refreshToken = None,
          fileIdHash = None
        )
      verifyTableFiles(tableFiles)
    }
    }
  }

  integrationTest("getFiles with sync api") {
    def verifyTableFiles(tableFiles: DeltaTableFiles): Unit = {
      assert(tableFiles.version == 2)
      assert(Protocol(minReaderVersion = 1) == tableFiles.protocol)
      val expectedMetadata = Metadata(
        id = "f8d5c169-3d01-4ca3-ad9e-7dc3355aedb2",
        format = Format(),
        schemaString =
          """{"type":"struct","fields":[{"name":"eventTime","type":"timestamp","nullable":true,"metadata":{}},{"name":"date","type":"date","nullable":true,"metadata":{}}]}""",
        partitionColumns = Seq("date")
      )
      assert(expectedMetadata == tableFiles.metadata)
      assert(tableFiles.files.size == 2)
      val expectedFiles = Seq(
        AddFile(
          url = tableFiles.files(0).url,
          expirationTimestamp = tableFiles.files(0).expirationTimestamp,
          id = "9f1a49539c5cffe1ea7f9e055d5c003c",
          partitionValues = Map("date" -> "2021-04-28"),
          size = 573,
          stats =
            """{"numRecords":1,"minValues":{"eventTime":"2021-04-28T23:33:57.955Z"},"maxValues":{"eventTime":"2021-04-28T23:33:57.955Z"},"nullCount":{"eventTime":0}}"""
        ),
        AddFile(
          url = tableFiles.files(1).url,
          expirationTimestamp = tableFiles.files(1).expirationTimestamp,
          id = "cd2209b32f5ed5305922dd50f5908a75",
          partitionValues = Map("date" -> "2021-04-28"),
          size = 573,
          stats =
            """{"numRecords":1,"minValues":{"eventTime":"2021-04-28T23:33:48.719Z"},"maxValues":{"eventTime":"2021-04-28T23:33:48.719Z"},"nullCount":{"eventTime":0}}"""
        )
      )
      assert(expectedFiles == tableFiles.files.toList)
      assert(tableFiles.files(0).expirationTimestamp > System.currentTimeMillis())
      // Refresh token should be returned in latest snapshot query
      assert(tableFiles.refreshToken.nonEmpty)
      assert(tableFiles.refreshToken.get.nonEmpty)
    }

    // The response is always in parquet format, because the client allows parquet and the
    // table is a basic table.
    Seq(
      RESPONSE_FORMAT_PARQUET,
      s"${RESPONSE_FORMAT_DELTA},${RESPONSE_FORMAT_PARQUET}",
      s"${RESPONSE_FORMAT_PARQUET},${RESPONSE_FORMAT_DELTA}"
    ).foreach { responseFormat =>
      Seq(true, false).foreach { paginationEnabled => {
        val client = new DeltaSharingRestClient(
          testProfileProvider,
          sslTrustAll = true,
          queryTablePaginationEnabled = paginationEnabled,
          maxFilesPerReq = 1,
          responseFormat = responseFormat,
          enableAsyncQuery = false
        )
        val table = Table(name = "table2", schema = "default", share = "share2")
        try {
          val tableFiles =
            client.getFiles(
              table,
              predicates = Nil,
              limit = None,
              versionAsOf = None,
              timestampAsOf = None,
              jsonPredicateHints = None,
              refreshToken = None,
              fileIdHash = None
            )
          verifyTableFiles(tableFiles)

          if (tableFiles.refreshToken.isDefined) {
            val refreshedTableFiles =
              client.getFiles(
                table,
                predicates = Nil,
                limit = None,
                versionAsOf = None,
                timestampAsOf = None,
                jsonPredicateHints = None,
                refreshToken = tableFiles.refreshToken,
                fileIdHash = None
              )
            verifyTableFiles(refreshedTableFiles)
          }
        } finally {
          client.close()
        }
      }
      }
    }
  }

  integrationTest("getFiles with version") {
    val client = new DeltaSharingRestClient(testProfileProvider, sslTrustAll = true)
    try {
      val tableFiles = client.getFiles(
        table = Table(name = "cdf_table_cdf_enabled", schema = "default", share = "share8"),
        predicates = Nil,
        limit = None,
        versionAsOf = Some(1L),
        timestampAsOf = None,
        jsonPredicateHints = None,
        refreshToken = None,
        fileIdHash = None
      )
      assert(tableFiles.version == 1)
      assert(tableFiles.files.size == 3)
      // files read as of a version or timestamp carry that
      // version's commit timestamp.
      val expectedFiles = Seq(
        AddFile(
          url = tableFiles.files(0).url,
          expirationTimestamp = tableFiles.files(0).expirationTimestamp,
          id = "60d0cf57f3e4367db154aa2c36152a1f",
          partitionValues = Map.empty,
          size = 1030,
          version = 1,
          timestamp = 1651272635000L,
          stats = """{"numRecords":1,"minValues":{"name":"1","age":1,"birthday":"2020-01-01"},"maxValues":{"name":"1","age":1,"birthday":"2020-01-01"},"nullCount":{"name":0,"age":0,"birthday":0}}"""
        ),
        AddFile(
          url = tableFiles.files(1).url,
          expirationTimestamp = tableFiles.files(1).expirationTimestamp,
          id = "a6dc5694a4ebcc9a067b19c348526ad6",
          partitionValues = Map.empty,
          size = 1030,
          version = 1,
          timestamp = 1651272635000L,
          stats = """{"numRecords":1,"minValues":{"name":"2","age":2,"birthday":"2020-01-01"},"maxValues":{"name":"2","age":2,"birthday":"2020-01-01"},"nullCount":{"name":0,"age":0,"birthday":0}}"""
        ),
        AddFile(
          url = tableFiles.files(2).url,
          expirationTimestamp = tableFiles.files(2).expirationTimestamp,
          id = "d7ed708546dd70fdff9191b3e3d6448b",
          partitionValues = Map.empty,
          size = 1030,
          version = 1,
          timestamp = 1651272635000L,
          stats = """{"numRecords":1,"minValues":{"name":"3","age":3,"birthday":"2020-01-01"},"maxValues":{"name":"3","age":3,"birthday":"2020-01-01"},"nullCount":{"name":0,"age":0,"birthday":0}}"""
        )
      )
      assert(expectedFiles == tableFiles.files.toList)
      assert(tableFiles.files(0).expirationTimestamp > System.currentTimeMillis())
      // Refresh token shouldn't be returned in version query
      assert(tableFiles.refreshToken.isEmpty)
    } finally {
      client.close()
    }
  }

  integrationTest("getFiles with version exception") {
    Seq(
      DeltaSharingRestClient.RESPONSE_FORMAT_DELTA, DeltaSharingRestClient.RESPONSE_FORMAT_PARQUET
    ).foreach {
      responseFormat =>
        val client = new DeltaSharingRestClient(
          testProfileProvider,
          sslTrustAll = true,
          responseFormat = responseFormat
        )
        try {
          // OpenSharing always shares history, so reading table1 as of a version is allowed; a
          // version after the latest is still rejected.
          val errorMessage = intercept[UnexpectedHttpStatus] {
            client.getFiles(
              table = Table(name = "table1", schema = "default", share = "share1"),
              predicates = Nil,
              limit = None,
              versionAsOf = Some(999999L),
              timestampAsOf = None,
              jsonPredicateHints = None,
              refreshToken = None,
              fileIdHash = None
            )
          }.getMessage
          assert(errorMessage.contains("Cannot load table version 999999"))
        } finally {
          client.close()
        }
    }
  }

  integrationTest("getFiles with timestamp parsed, but too early") {
    Seq(
      DeltaSharingRestClient.RESPONSE_FORMAT_DELTA, DeltaSharingRestClient.RESPONSE_FORMAT_PARQUET
    ).foreach {
      responseFormat =>
        val client = new DeltaSharingRestClient(
          testProfileProvider,
          sslTrustAll = true,
          responseFormat = responseFormat
        )
        try {
          // This is to test that timestamp is correctly passed to the server and parsed.
          // The error message is expected as we are using a timestamp much smaller than the earliest
          // version of the table.
          // Because with undecided timezone, the timestamp string can be mapped to different versions
          val errorMessage = intercept[UnexpectedHttpStatus] {
            client.getFiles(
              table = Table(name = "cdf_table_cdf_enabled", schema = "default", share = "share8"),
              predicates = Nil,
              limit = None,
              versionAsOf = None,
              timestampAsOf = Some("2000-01-01T00:00:00Z"),
              jsonPredicateHints = None,
              refreshToken = None,
              fileIdHash = None
            )
          }.getMessage
          assert(errorMessage.contains("The provided timestamp"))
        } finally {
          client.close()
        }
    }
  }

  integrationTest("getFiles with malformed timestamp on table1") {
    Seq(
      DeltaSharingRestClient.RESPONSE_FORMAT_DELTA, DeltaSharingRestClient.RESPONSE_FORMAT_PARQUET
    ).foreach {
      responseFormat =>
        val client = new DeltaSharingRestClient(
          testProfileProvider,
          sslTrustAll = true,
          responseFormat = responseFormat
        )
        try {
          // OpenSharing always shares history, so a well-formed timestamp is accepted; only a
          // malformed one is rejected.
          val errorMessage = intercept[UnexpectedHttpStatus] {
            client.getFiles(
              table = Table(name = "table1", schema = "default", share = "share1"),
              predicates = Nil,
              limit = None,
              versionAsOf = None,
              timestampAsOf = Some("abc"),
              jsonPredicateHints = None,
              refreshToken = None,
              fileIdHash = None
            )
          }.getMessage
          assert(errorMessage.contains("400 Bad Request"))
        } finally {
          client.close()
        }
    }
  }

  integrationTest("getFiles with startingVersion - success") {
    Seq(true, false).foreach { paginationEnabled =>
      val client = new DeltaSharingRestClient(
        testProfileProvider,
        sslTrustAll = true,
        queryTablePaginationEnabled = paginationEnabled,
        maxFilesPerReq = 1
      )
      try {
        val tableFiles = client.getFiles(
          Table(name = "cdf_table_cdf_enabled", schema = "default", share = "share8"),
          1L,
          None,
          None
        )
        assert(tableFiles.version == 1)
        assert(tableFiles.addFiles.size == 4)
        val expectedAddFiles = Seq(
          AddFileForCDF(
            url = tableFiles.addFiles(0).url,
            expirationTimestamp = tableFiles.addFiles(0).expirationTimestamp,
            id = "60d0cf57f3e4367db154aa2c36152a1f",
            partitionValues = Map.empty,
            size = 1030,
            stats =
              """{"numRecords":1,"minValues":{"name":"1","age":1,"birthday":"2020-01-01"},"maxValues":{"name":"1","age":1,"birthday":"2020-01-01"},"nullCount":{"name":0,"age":0,"birthday":0}}""",
            version = 1,
            timestamp = 1651272635000L
          ),
          AddFileForCDF(
            url = tableFiles.addFiles(1).url,
            expirationTimestamp = tableFiles.addFiles(1).expirationTimestamp,
            id = "a6dc5694a4ebcc9a067b19c348526ad6",
            partitionValues = Map.empty,
            size = 1030,
            stats =
              """{"numRecords":1,"minValues":{"name":"2","age":2,"birthday":"2020-01-01"},"maxValues":{"name":"2","age":2,"birthday":"2020-01-01"},"nullCount":{"name":0,"age":0,"birthday":0}}""",
            version = 1,
            timestamp = 1651272635000L
          ),
          AddFileForCDF(
            url = tableFiles.addFiles(2).url,
            expirationTimestamp = tableFiles.addFiles(2).expirationTimestamp,
            id = "d7ed708546dd70fdff9191b3e3d6448b",
            partitionValues = Map.empty,
            size = 1030,
            stats =
              """{"numRecords":1,"minValues":{"name":"3","age":3,"birthday":"2020-01-01"},"maxValues":{"name":"3","age":3,"birthday":"2020-01-01"},"nullCount":{"name":0,"age":0,"birthday":0}}""",
            version = 1,
            timestamp = 1651272635000L
          ),
          AddFileForCDF(
            url = tableFiles.addFiles(3).url,
            expirationTimestamp = tableFiles.addFiles(3).expirationTimestamp,
            id = "b875623be22c1fa1dfdeb0480fae6117",
            partitionValues = Map.empty,
            size = 1247,
            stats =
              """{"numRecords":1,"minValues":{"name":"2","age":2,"birthday":"2020-02-02"},"maxValues":{"name":"2","age":2,"birthday":"2020-02-02"},"nullCount":{"name":0,"age":0,"birthday":0,"_change_type":1}}""",
            version = 3,
            timestamp = 1651272660000L
          )
        )
        assert(expectedAddFiles == tableFiles.addFiles.toList)
        assert(tableFiles.addFiles(0).expirationTimestamp > System.currentTimeMillis())

        assert(tableFiles.removeFiles.size == 2)
        val expectedRemoveFiles = Seq(
          RemoveFile(
            url = tableFiles.removeFiles(0).url,
            expirationTimestamp = tableFiles.removeFiles(0).expirationTimestamp,
            id = "d7ed708546dd70fdff9191b3e3d6448b",
            partitionValues = Map.empty,
            size = 1030,
            version = 2,
            timestamp = 1651272655000L
          ),
          RemoveFile(
            url = tableFiles.removeFiles(1).url,
            expirationTimestamp = tableFiles.removeFiles(1).expirationTimestamp,
            id = "a6dc5694a4ebcc9a067b19c348526ad6",
            partitionValues = Map.empty,
            size = 1030,
            version = 3,
            timestamp = 1651272660000L
          )
        )
        assert(expectedRemoveFiles == tableFiles.removeFiles.toList)
        assert(tableFiles.removeFiles(0).expirationTimestamp > System.currentTimeMillis())

        assert(tableFiles.additionalMetadatas.size == 2)
        val v4Metadata = Metadata(
          id = "16736144-3306-4577-807a-d3f899b77670",
          format = Format(),
          schemaString =
            """{"type":"struct","fields":[{"name":"name","type":"string","nullable":true,"metadata":{}},{"name":"age","type":"integer","nullable":true,"metadata":{}},{"name":"birthday","type":"date","nullable":true,"metadata":{}}]}""",
          configuration = Map.empty,
          partitionColumns = Nil,
          version = 4
        )
        assert(v4Metadata == tableFiles.additionalMetadatas(0))

        val v5Metadata = v4Metadata.copy(
          configuration = Map("enableChangeDataFeed" -> "true"),
          version = 5
        )
        assert(v5Metadata == tableFiles.additionalMetadatas(1))
      } finally {
        client.close()
      }
    }
  }

  integrationTest("getFiles with startingVersion/endingVersion - success 1") {
    val client = new DeltaSharingRestClient(testProfileProvider, sslTrustAll = true)
    try {
      val tableFiles = client.getFiles(
        Table(name = "cdf_table_cdf_enabled", schema = "default", share = "share8"), 1L, Some(1L), None
      )
      assert(tableFiles.version == 1)
      assert(tableFiles.addFiles.size == 3)
      val expectedAddFiles = Seq(
        AddFileForCDF(
          url = tableFiles.addFiles(0).url,
          expirationTimestamp = tableFiles.addFiles(0).expirationTimestamp,
          id = "60d0cf57f3e4367db154aa2c36152a1f",
          partitionValues = Map.empty,
          size = 1030,
          stats = """{"numRecords":1,"minValues":{"name":"1","age":1,"birthday":"2020-01-01"},"maxValues":{"name":"1","age":1,"birthday":"2020-01-01"},"nullCount":{"name":0,"age":0,"birthday":0}}""",
          version = 1,
          timestamp = 1651272635000L
        ),
        AddFileForCDF(
          url = tableFiles.addFiles(1).url,
          expirationTimestamp = tableFiles.addFiles(1).expirationTimestamp,
          id = "a6dc5694a4ebcc9a067b19c348526ad6",
          partitionValues = Map.empty,
          size = 1030,
          stats = """{"numRecords":1,"minValues":{"name":"2","age":2,"birthday":"2020-01-01"},"maxValues":{"name":"2","age":2,"birthday":"2020-01-01"},"nullCount":{"name":0,"age":0,"birthday":0}}""",
          version = 1,
          timestamp = 1651272635000L
        ),
        AddFileForCDF(
          url = tableFiles.addFiles(2).url,
          expirationTimestamp = tableFiles.addFiles(2).expirationTimestamp,
          id = "d7ed708546dd70fdff9191b3e3d6448b",
          partitionValues = Map.empty,
          size = 1030,
          stats = """{"numRecords":1,"minValues":{"name":"3","age":3,"birthday":"2020-01-01"},"maxValues":{"name":"3","age":3,"birthday":"2020-01-01"},"nullCount":{"name":0,"age":0,"birthday":0}}""",
          version = 1,
          timestamp = 1651272635000L
        )
      )
      assert(expectedAddFiles == tableFiles.addFiles.toList)
    } finally {
      client.close()
    }
  }

  integrationTest("getFiles with startingVersion/endingVersion - success 2") {
    val client = new DeltaSharingRestClient(testProfileProvider, sslTrustAll = true)
    try {
      val tableFiles = client.getFiles(
        Table(name = "cdf_table_cdf_enabled", schema = "default", share = "share8"), 2L, Some(3L), None
      )
      assert(tableFiles.version == 2)
      assert(tableFiles.addFiles.size == 1)
      val expectedAddFiles = Seq(
        AddFileForCDF(
          url = tableFiles.addFiles(0).url,
          expirationTimestamp = tableFiles.addFiles(0).expirationTimestamp,
          id = "b875623be22c1fa1dfdeb0480fae6117",
          partitionValues = Map.empty,
          size = 1247,
          stats = """{"numRecords":1,"minValues":{"name":"2","age":2,"birthday":"2020-02-02"},"maxValues":{"name":"2","age":2,"birthday":"2020-02-02"},"nullCount":{"name":0,"age":0,"birthday":0,"_change_type":1}}""",
          version = 3,
          timestamp = 1651272660000L
        )
      )
      assert(expectedAddFiles == tableFiles.addFiles.toList)

      assert(tableFiles.removeFiles.size == 2)
      val expectedRemoveFiles = Seq(
        RemoveFile(
          url = tableFiles.removeFiles(0).url,
          expirationTimestamp = tableFiles.removeFiles(0).expirationTimestamp,
          id = "d7ed708546dd70fdff9191b3e3d6448b",
          partitionValues = Map.empty,
          size = 1030,
          version = 2,
          timestamp = 1651272655000L
        ),
        RemoveFile(
          url = tableFiles.removeFiles(1).url,
          expirationTimestamp = tableFiles.removeFiles(1).expirationTimestamp,
          id = "a6dc5694a4ebcc9a067b19c348526ad6",
          partitionValues = Map.empty,
          size = 1030,
          version = 3,
          timestamp = 1651272660000L
        )
      )
      assert(expectedRemoveFiles == tableFiles.removeFiles.toList)
    } finally {
      client.close()
    }
  }

  integrationTest("getFiles with startingVersion/endingVersion - success 3") {
    val client = new DeltaSharingRestClient(testProfileProvider, sslTrustAll = true)
    try {
      val tableFiles = client.getFiles(
        Table(name = "cdf_table_cdf_enabled", schema = "default", share = "share8"), 4L, Some(5L), None
      )
      assert(tableFiles.version == 4)
      assert(tableFiles.addFiles.size == 0)
      assert(tableFiles.removeFiles.size == 0)

      assert(tableFiles.additionalMetadatas.size == 1)
      val v5Metadata = Metadata(
        id = "16736144-3306-4577-807a-d3f899b77670",
        format = Format(),
        schemaString = """{"type":"struct","fields":[{"name":"name","type":"string","nullable":true,"metadata":{}},{"name":"age","type":"integer","nullable":true,"metadata":{}},{"name":"birthday","type":"date","nullable":true,"metadata":{}}]}""",
        configuration = Map("enableChangeDataFeed" -> "true"),
        partitionColumns = Nil,
        version = 5)
      assert(v5Metadata == tableFiles.additionalMetadatas(0))
    } finally {
      client.close()
    }
  }

  integrationTest("getFiles with startingVersion/endingVersion - exception") {
    Seq(
      DeltaSharingRestClient.RESPONSE_FORMAT_DELTA, DeltaSharingRestClient.RESPONSE_FORMAT_PARQUET
    ).foreach {
      responseFormat =>
        val client = new DeltaSharingRestClient(
          testProfileProvider,
          sslTrustAll = true,
          responseFormat = responseFormat
        )
        try {
          // OpenSharing always shares history, so reading table1 from a startingVersion is
          // allowed and no longer rejected here.
          var errorMessage = intercept[UnexpectedHttpStatus] {
            client.getFiles(
              Table(name = "cdf_table_cdf_enabled", schema = "default", share = "share8"),
              -1,
              None,
              None
            )
          }.getMessage
          assert(errorMessage.contains("startingVersion cannot be negative"))

          errorMessage = intercept[UnexpectedHttpStatus] {
            client.getFiles(
              Table(name = "cdf_table_cdf_enabled", schema = "default", share = "share8"),
              2,
              Some(1),
              None
            )
          }.getMessage
          assert(errorMessage.contains("startingVersion(2) must be smaller than or equal to " +
            "endingVersion(1)"))
        } finally {
          client.close()
        }
    }
  }

  integrationTest("getCDFFiles") {
    // The response is always in parquet format, because the client allows parquet and the
    // table is a basic table.
    Seq(
      RESPONSE_FORMAT_PARQUET,
      s"${RESPONSE_FORMAT_DELTA},${RESPONSE_FORMAT_PARQUET}",
      s"${RESPONSE_FORMAT_PARQUET},${RESPONSE_FORMAT_DELTA}"
    ).foreach { responseFormat =>
      Seq(true, false).foreach { paginationEnabled =>
        val client = new DeltaSharingRestClient(
          testProfileProvider,
          sslTrustAll = true,
          queryTablePaginationEnabled = paginationEnabled,
          maxFilesPerReq = 1
        )
        try {
          val cdfOptions = Map("startingVersion" -> "0", "endingVersion" -> "3")
          val tableFiles = client.getCDFFiles(
            Table(name = "cdf_table_cdf_enabled", schema = "default", share = "share8"),
            cdfOptions,
            false,
            None
          )
          assert(tableFiles.version == 0)
          assert(Protocol(minReaderVersion = 1) == tableFiles.protocol)
          val expectedMetadata = Metadata(
            id = "16736144-3306-4577-807a-d3f899b77670",
            format = Format(),
            schemaString =
              """{"type":"struct","fields":[{"name":"name","type":"string","nullable":true,"metadata":{}},{"name":"age","type":"integer","nullable":true,"metadata":{}},{"name":"birthday","type":"date","nullable":true,"metadata":{}}]}""",
            configuration = Map("enableChangeDataFeed" -> "true"),
            partitionColumns = Nil
            // a Change Data Feed response's leading metaData
            // carries no version unless includeHistoricalMetadata pins it to the start version.
          )
          assert(expectedMetadata == tableFiles.metadata)
          assert(tableFiles.cdfFiles.size == 2)
          val expectedCdfFiles = Seq(
            AddCDCFile(
              url = tableFiles.cdfFiles(0).url,
              expirationTimestamp = tableFiles.cdfFiles(0).expirationTimestamp,
              id = "6521ba910108d4b54d27beaa9fc2373f",
              partitionValues = Map.empty,
              size = 1301,
              version = 2,
              timestamp = 1651272655000L
            ),
            AddCDCFile(
              url = tableFiles.cdfFiles(1).url,
              expirationTimestamp = tableFiles.cdfFiles(1).expirationTimestamp,
              id = "2508998dce55bd726369e53761c4bc3f",
              partitionValues = Map.empty,
              size = 1416,
              version = 3,
              timestamp = 1651272660000L
            )
          )
          assert(expectedCdfFiles == tableFiles.cdfFiles.toList)
          assert(tableFiles.cdfFiles(1).expirationTimestamp > System.currentTimeMillis())

          assert(tableFiles.addFiles.size == 3)
          val expectedAddFiles = Seq(
            AddFileForCDF(
              url = tableFiles.addFiles(0).url,
              expirationTimestamp = tableFiles.addFiles(0).expirationTimestamp,
              id = "60d0cf57f3e4367db154aa2c36152a1f",
              partitionValues = Map.empty,
              size = 1030,
              stats =
                """{"numRecords":1,"minValues":{"name":"1","age":1,"birthday":"2020-01-01"},"maxValues":{"name":"1","age":1,"birthday":"2020-01-01"},"nullCount":{"name":0,"age":0,"birthday":0}}""",
              version = 1,
              timestamp = 1651272635000L
            ),
            AddFileForCDF(
              url = tableFiles.addFiles(1).url,
              expirationTimestamp = tableFiles.addFiles(1).expirationTimestamp,
              id = "a6dc5694a4ebcc9a067b19c348526ad6",
              partitionValues = Map.empty,
              size = 1030,
              stats =
                """{"numRecords":1,"minValues":{"name":"2","age":2,"birthday":"2020-01-01"},"maxValues":{"name":"2","age":2,"birthday":"2020-01-01"},"nullCount":{"name":0,"age":0,"birthday":0}}""",
              version = 1,
              timestamp = 1651272635000L
            ),
            AddFileForCDF(
              url = tableFiles.addFiles(2).url,
              expirationTimestamp = tableFiles.addFiles(2).expirationTimestamp,
              id = "d7ed708546dd70fdff9191b3e3d6448b",
              partitionValues = Map.empty,
              size = 1030,
              stats =
                """{"numRecords":1,"minValues":{"name":"3","age":3,"birthday":"2020-01-01"},"maxValues":{"name":"3","age":3,"birthday":"2020-01-01"},"nullCount":{"name":0,"age":0,"birthday":0}}""",
              version = 1,
              timestamp = 1651272635000L
            )
          )
          assert(expectedAddFiles == tableFiles.addFiles.toList)
          assert(tableFiles.addFiles(0).expirationTimestamp > System.currentTimeMillis())
        } finally {
          client.close()
        }
      }
    }
  }

  integrationTest("getCDFFiles - more metadatas returned for includeHistoricalMetadata=true") {
    val client = new DeltaSharingRestClient(
      testProfileProvider,
      sslTrustAll = true
    )
    try {
      val cdfOptions = Map("startingVersion" -> "0")
      val tableFiles = client.getCDFFiles(
        Table(name = "streaming_notnull_to_null", schema = "default", share = "share8"),
        cdfOptions,
        includeHistoricalMetadata = true,
        fileIdHash = None
      )
      assert(tableFiles.version == 0)
      assert(Protocol(minReaderVersion = 1) == tableFiles.protocol)
      val expectedMetadata = Metadata(
        id = "1e2201ff-12ad-4c3b-a539-4d34e9e36680",
        format = Format(),
        schemaString = """{"type":"struct","fields":[{"name":"name","type":"string","nullable":false,"metadata":{}}]}""",
        configuration = Map("enableChangeDataFeed" -> "true"),
        partitionColumns = Nil,
        version = 0)
      assert(expectedMetadata == tableFiles.metadata)

      assert(tableFiles.addFiles.size == 2)
      assert(tableFiles.cdfFiles.size == 0)
      assert(tableFiles.removeFiles.size == 0)
      assert(tableFiles.additionalMetadatas.size == 1)

    } finally {
      client.close()
    }
  }

  integrationTest("getCDFFiles - no additional metadatas returned for includeHistoricalMetadata=false") {
    val client = new DeltaSharingRestClient(
      testProfileProvider,
      sslTrustAll = true
    )
    try {
      val cdfOptions = Map("startingVersion" -> "0")
      val tableFiles = client.getCDFFiles(
        Table(name = "streaming_notnull_to_null", schema = "default", share = "share8"),
        cdfOptions,
        includeHistoricalMetadata = false,
        fileIdHash = None
      )
      assert(tableFiles.version == 0)
      assert(Protocol(minReaderVersion = 1) == tableFiles.protocol)
      val expectedMetadata = Metadata(
        id = "1e2201ff-12ad-4c3b-a539-4d34e9e36680",
        format = Format(),
        schemaString = """{"type":"struct","fields":[{"name":"name","type":"string","nullable":true,"metadata":{}}]}""",
        configuration = Map("enableChangeDataFeed" -> "true"),
        partitionColumns = Nil
        // a Change Data Feed response's leading metaData
        // carries no version unless includeHistoricalMetadata pins it to the start version.
      )
      assert(expectedMetadata == tableFiles.metadata)

      assert(tableFiles.addFiles.size == 2)
      assert(tableFiles.cdfFiles.size == 0)
      assert(tableFiles.removeFiles.size == 0)
      assert(tableFiles.additionalMetadatas.size == 0)

    } finally {
      client.close()
    }
  }

  integrationTest("getCDFFiles: cdf_table_with_vacuum") {
    val client = new DeltaSharingRestClient(testProfileProvider, sslTrustAll = true)
    try {
      val cdfOptions = Map("startingVersion" -> "0")
      val tableFiles = client.getCDFFiles(
        Table(name = "cdf_table_with_vacuum", schema = "default", share = "share8"),
        cdfOptions,
        false,
        None
      )
      assert(tableFiles.version == 0)
      assert(Protocol(minReaderVersion = 1) == tableFiles.protocol)
      assert(tableFiles.addFiles.size == 4)
      assert(tableFiles.cdfFiles.size == 2)
      assert(tableFiles.removeFiles.size == 0)
    } finally {
      client.close()
    }
  }

  integrationTest("getCDFFiles: cdf_table_missing_log") {
    Seq(
      DeltaSharingRestClient.RESPONSE_FORMAT_DELTA, DeltaSharingRestClient.RESPONSE_FORMAT_PARQUET
    ).foreach {
      responseFormat =>
        val client = new DeltaSharingRestClient(
          testProfileProvider,
          sslTrustAll = true,
          responseFormat = responseFormat
        )
        try {
          val errorMessage = intercept[UnexpectedHttpStatus] {
            val cdfOptions = Map("startingVersion" -> "1")
            client.getCDFFiles(
              Table(name = "cdf_table_missing_log", schema = "default", share = "share8"),
              cdfOptions,
              false,
              None
            )
          }.getMessage
          assert(errorMessage.contains("""400 Bad Request for query"""))
          assert(errorMessage.contains("""{"errorCode":"BAD_REQUEST""""))
          assert(errorMessage.contains("Cannot compute snapshot. Missing delta file version 0"))
        } finally {
          client.close()
        }
    }
  }

  integrationTest("getCDFFiles with startingTimestamp") {
    Seq(
      DeltaSharingRestClient.RESPONSE_FORMAT_DELTA, DeltaSharingRestClient.RESPONSE_FORMAT_PARQUET
    ).foreach {
      responseFormat =>
        // This is to test that timestamp is correctly passed to the server and parsed.
        // A timestamp before the first commit resolves to version 0, which records change data;
        // the table stops recording it at version 4, so the server fails the stream there.
        val cdfOptions = Map("startingTimestamp" -> "2000-01-01T00:00:00Z")
        val table = Table(name = "cdf_table_cdf_enabled", schema = "default", share = "share8")

        // Without the end stream action, the failure is an invalid JSON line that fails parsing.
        val client = new DeltaSharingRestClient(
          testProfileProvider,
          sslTrustAll = true,
          responseFormat = responseFormat
        )
        try {
          val errorMessage = intercept[Exception] {
            client.getCDFFiles(table, cdfOptions, false, None)
          }.getMessage
          assert(errorMessage.contains("Forcing_invalid_json_to_fail_streaming_rpc_due_to_error"))
        } finally {
          client.close()
        }

        // With the end stream action, the last line carries the error.
        val endStreamClient = new DeltaSharingRestClient(
          testProfileProvider,
          sslTrustAll = true,
          responseFormat = responseFormat,
          endStreamActionEnabled = true
        )
        try {
          val errorMessage = intercept[DeltaSharingServerException] {
            endStreamClient.getCDFFiles(table, cdfOptions, false, None)
          }.getMessage
          assert(errorMessage.contains("[403]"))
          assert(errorMessage.contains(
            "Unable to access change data feed for share8.default.cdf_table_cdf_enabled. " +
              "CDF is not enabled on the original delta table for version 4."))
        } finally {
          endStreamClient.close()
        }
    }
  }

  integrationTest("getCDFFiles with endingTimestamp") {
    Seq(
      DeltaSharingRestClient.RESPONSE_FORMAT_DELTA, DeltaSharingRestClient.RESPONSE_FORMAT_PARQUET
    ).foreach {
      responseFormat =>
        val client = new DeltaSharingRestClient(
          testProfileProvider,
          sslTrustAll = true,
          responseFormat = responseFormat
        )
        try {
          // This is to test that timestamp is correctly passed to the server and parsed.
          // The error message is expected as we are using a timestamp much larger than the latest
          // version of the table.
          val cdfOptions = Map("startingVersion" -> "0", "endingTimestamp" -> "2100-01-01T00:00:00Z")
          val errorMessage = intercept[UnexpectedHttpStatus] {
            val tableFiles = client.getCDFFiles(
              Table(name = "cdf_table_cdf_enabled", schema = "default", share = "share8"),
              cdfOptions,
              false,
              None
            )
          }.getMessage
          assert(errorMessage.contains("Please use a timestamp less than or equal to"))
        } finally {
          client.close()
        }
    }
  }

  integrationTest("getCDFFiles_exceptions") {
    Seq(
      DeltaSharingRestClient.RESPONSE_FORMAT_DELTA, DeltaSharingRestClient.RESPONSE_FORMAT_PARQUET
    ).foreach {
      responseFormat =>
        val client = new DeltaSharingRestClient(
          testProfileProvider,
          sslTrustAll = true,
          responseFormat = responseFormat
        )
        try {
          val cdfOptions = Map("startingVersion" -> "0")
          val errorMessage = intercept[UnexpectedHttpStatus] {
            client.getCDFFiles(
              Table(name = "table1", schema = "default", share = "share1"),
              cdfOptions,
              false,
              None
            )
          }.getMessage
          // OpenSharing always shares history; table1 has CDF disabled as a table property, so
          // the request is rejected because change data is not enabled at that version.
          assert(errorMessage.contains(""""errorCode":"PERMISSION_DENIED""""))
          assert(errorMessage.contains(
            "Unable to access change data feed for share1.default.table1. " +
              "CDF is not enabled on the original delta table for version 0."))
        } finally {
          client.close()
        }
    }
  }

  val fakeAddFileStr = JsonUtils.toJson(AddFile(
    url = "https://unused-url",
    expirationTimestamp = 12345,
    id = "random-id",
    partitionValues = Map.empty,
    size = 123,
    stats = """{"numRecords":1,"minValues":{"age":"1"},"maxValues":{"age":"3"},"nullCount":{"age":0}}"""
  ).wrap)
  val fakeEndStreamActionStr = JsonUtils.toJson(EndStreamAction(
    refreshToken = "random-refresh",
    nextPageToken = "random-next",
    minUrlExpirationTimestamp = 0
  ).wrap)
  val fakeEndStreamActionErrorStr = JsonUtils.toJson(EndStreamAction(
    refreshToken = null,
    nextPageToken = null,
    minUrlExpirationTimestamp = null,
    errorMessage = "BAD REQUEST: Error Occurred During Streaming"
  ).wrap)
  val fakeEndStreamActionStrWithErrorMsgAndCode = JsonUtils.toJson(EndStreamAction(
      refreshToken = null,
      nextPageToken = null,
      minUrlExpirationTimestamp = null,
      errorMessage = "BAD REQUEST: Error Occurred During Streaming",
      httpStatusErrorCode = 400
    ).wrap)

  test("checkEndStreamAction succeeded") {
    // DELTA_SHARING_INCLUDE_END_STREAM_ACTION=true
    // Succeeded because the responded header is true, and EndStreamAction exists
    checkEndStreamAction(
      Some(s"$DELTA_SHARING_INCLUDE_END_STREAM_ACTION=true"),
      Map(DELTA_SHARING_INCLUDE_END_STREAM_ACTION -> "true"),
      Seq(fakeAddFileStr, fakeEndStreamActionStr),
      "random-query-id"
    )

    // DELTA_SHARING_INCLUDE_END_STREAM_ACTION=false
    // Succeeded even though the last line is not EndStreamAction
    checkEndStreamAction(
      Some(s"$DELTA_SHARING_INCLUDE_END_STREAM_ACTION=false"),
      Map(DELTA_SHARING_INCLUDE_END_STREAM_ACTION -> "false"),
      Seq(fakeAddFileStr),
      "random-query-id"
    )
    // Succeeded even though the lines are empty.
    checkEndStreamAction(
      Some(s"$DELTA_SHARING_INCLUDE_END_STREAM_ACTION=false"),
      Map(DELTA_SHARING_INCLUDE_END_STREAM_ACTION -> "false"),
      Seq.empty,
      "random-query-id"
    )
    // Succeeded even though the last line cannot be parsed.
    checkEndStreamAction(
      Some(s"$DELTA_SHARING_INCLUDE_END_STREAM_ACTION=false"),
      Map(DELTA_SHARING_INCLUDE_END_STREAM_ACTION -> "false"),
      Seq("random-string-server-error"),
      "random-query-id"
    )

    // DELTA_SHARING_INCLUDE_END_STREAM_ACTION not in header
    // Succeeded even though the last line is not EndStreamAction
    checkEndStreamAction(None, Map.empty, Seq(fakeAddFileStr), "random-query-id")
    // Succeeded even though the lines are empty.
    checkEndStreamAction(None, Map.empty, Seq.empty, "random-query-id")
    // Succeeded even though the last line cannot be parsed.
    checkEndStreamAction(None, Map.empty, Seq("random-string-server-error"), "random-query-id")
  }

  test("checkEndStreamAction failed") {
    def checkErrorMessage(
        e: MissingEndStreamActionException,
        additionalErrorMsg: String): Unit = {
      val commonErrorMsg = "Client sets includeendstreamaction=true random-query-id, " +
      "server responded with the header set to true(Some(includeendstreamaction=true)) and"
      assert(e.getMessage.contains(commonErrorMsg))

      assert(e.getMessage.contains(additionalErrorMsg))
    }

    // Failed because the last line is not EndStreamAction.
    var e = intercept[MissingEndStreamActionException] {
      checkEndStreamAction(
        Some(s"$DELTA_SHARING_INCLUDE_END_STREAM_ACTION=true"),
        Map(DELTA_SHARING_INCLUDE_END_STREAM_ACTION -> "true"),
        Seq(fakeAddFileStr),
        "random-query-id"
      )
    }
    checkErrorMessage(e, s"and 1 lines, and last line as [$fakeAddFileStr].")

    // Failed because the last line cannot be parsed.
    e = intercept[MissingEndStreamActionException] {
      checkEndStreamAction(
        Some(s"$DELTA_SHARING_INCLUDE_END_STREAM_ACTION=true"),
        Map(DELTA_SHARING_INCLUDE_END_STREAM_ACTION -> "true"),
        Seq("random-string-server-error"),
        "random-query-id"
      )
    }
    checkErrorMessage(e, s"and 1 lines, and last line as [random-string-server-error].")

    // Failed because the responded lines are empty.
    e = intercept[MissingEndStreamActionException] {
      checkEndStreamAction(
        Some(s"$DELTA_SHARING_INCLUDE_END_STREAM_ACTION=true"),
        Map(DELTA_SHARING_INCLUDE_END_STREAM_ACTION -> "true"),
        Seq.empty,
        "random-query-id"
      )
    }
    checkErrorMessage(e, s"and 0 lines, and last line as [Empty_Seq_in_checkEndStreamAction].")
  }

  test("checkEndStreamAction with error message throws streaming error") {
    def checkErrorMessage(
        e: DeltaSharingServerException,
        additionalErrorMsg: String,
        errorCodeOpt: Option[Int] = None): Unit = {
      val commonErrorMsg = s"Server Exception[${errorCodeOpt.getOrElse("")}]"
      assert(e.getMessage.contains(commonErrorMsg))
      // null/non-existent httpStatusErrorCode in endStreamAction json string defaults to e.statusCodeOpt=None
      assert(e.statusCodeOpt == errorCodeOpt)

      assert(e.getMessage.contains(additionalErrorMsg))
    }

    // checkEndStreamAction throws error if the last line is EndStreamAction with error message
    var e = intercept[DeltaSharingServerException] {
      checkEndStreamAction(
        Some(s"$DELTA_SHARING_INCLUDE_END_STREAM_ACTION=true"),
        Map(DELTA_SHARING_INCLUDE_END_STREAM_ACTION -> "true"),
        Seq(fakeAddFileStr, fakeEndStreamActionErrorStr),
        "random-query-id"
      )
    }
    checkErrorMessage(e, "BAD REQUEST: Error Occurred During Streaming")

    // checkEndStreamAction throws error if the last line is EndStreamAction with error message
    e = intercept[DeltaSharingServerException] {
      checkEndStreamAction(
        Some(s"$DELTA_SHARING_INCLUDE_END_STREAM_ACTION=true"),
        Map(DELTA_SHARING_INCLUDE_END_STREAM_ACTION -> "true"),
        Seq(fakeAddFileStr, fakeEndStreamActionStrWithErrorMsgAndCode),
        "random-query-id"
      )
    }
    checkErrorMessage(e, "BAD REQUEST: Error Occurred During Streaming", Some(400))

    // checkEndStreamAction throws error if the only line is EndStreamAction with error message & errorCode
    e = intercept[DeltaSharingServerException] {
      checkEndStreamAction(
        Some(s"$DELTA_SHARING_INCLUDE_END_STREAM_ACTION=true"),
        Map(DELTA_SHARING_INCLUDE_END_STREAM_ACTION -> "true"),
        Seq(fakeEndStreamActionErrorStr),
        "random-query-id"
      )
    }
    checkErrorMessage(e, "BAD REQUEST: Error Occurred During Streaming")
  }

  class TestProfileProvider(isMSTQuery: Boolean = false) extends DeltaSharingProfileProvider {
    override def getProfile: DeltaSharingProfile = DeltaSharingProfile(
      shareCredentialsVersion = Some(1),
      endpoint = "http://localhost:12345",
      bearerToken = "test-bearer-token"
    )
    override def isMSTQuery(): Boolean = isMSTQuery
  }

  test("generateTemporaryTableCredential - parse responses") {
    val testCases = Seq(
      (
        """{"credentials":{"location":"s3://some/path/to/table","awsTempCredentials":{"accessKeyId":"some-access-key-id","secretAccessKey":"some-secret-access-key","sessionToken":"some-session-token"},"expirationTime":1}}""",
        TemporaryCredentials(
          credentials = Credentials(
            location = "s3://some/path/to/table",
            awsTempCredentials = AwsTempCredentials(
              accessKeyId = "some-access-key-id",
              secretAccessKey = "some-secret-access-key",
              sessionToken = "some-session-token"
            ),
            expirationTime = 1L
          )
        )
      ),
      (
        """{"credentials":{"location":"abfss://my-container@mystorage.dfs.core.windows.net/some/path/to/table","azureUserDelegationSas":{"sasToken":"some-sas-token"},"expirationTime":1}}""",
        TemporaryCredentials(
          credentials = Credentials(
            location = "abfss://my-container@mystorage.dfs.core.windows.net/some/path/to/table",
            azureUserDelegationSas = AzureUserDelegationSas(
              sasToken = "some-sas-token"
            ),
            expirationTime = 1L
          )
        )
      ),
      (
        """{"credentials":{"location":"gs://my-bucket/some/path/to/table","gcpOauthToken":{"oauthToken":"some-oauth-token"},"expirationTime":1}}""",
        TemporaryCredentials(
          credentials = Credentials(
            location = "gs://my-bucket/some/path/to/table",
            gcpOauthToken = GcpOauthToken(
              oauthToken = "some-oauth-token"
            ),
            expirationTime = 1L
          )
        )
      )
    )

    testCases.foreach { case (jsonResponse, expectedCredentials) =>
      // Create a client that overrides getResponse to return a mocked response
      val client = new DeltaSharingRestClient(
        profileProvider = new TestProfileProvider,
        sslTrustAll = true
      ) {
        override private[client] def getResponse(
          httpRequest: HttpRequestBase,
          allowNoContent: Boolean = false,
          fetchAsOneString: Boolean = false,
          setIncludeEndStreamAction: Boolean = false,
          requestFileIdHash: Option[String],
          setVersionlessCDF: Boolean
        ): (Option[Long], Map[String, String], Seq[String], Option[String]) = {
          // Return a mock response with the test JSON
          (
            None,
            Map.empty,
            Seq(jsonResponse),
            None
          )
        }
      }

      try {
        val table = Table(name = "test_table", schema = "test_schema", share = "test_share")
        val result = client.generateTemporaryTableCredential(table)

        // Verify the result matches the expected credentials
        assert(result == expectedCredentials)
        assert(result.credentials.location == expectedCredentials.credentials.location)
        assert(result.credentials.expirationTime == expectedCredentials.credentials.expirationTime)

        // Verify AWS credentials if present
        if (expectedCredentials.credentials.awsTempCredentials != null) {
          assert(result.credentials.awsTempCredentials != null)
          assert(result.credentials.awsTempCredentials.accessKeyId ==
            expectedCredentials.credentials.awsTempCredentials.accessKeyId)
          assert(result.credentials.awsTempCredentials.secretAccessKey ==
            expectedCredentials.credentials.awsTempCredentials.secretAccessKey)
          assert(result.credentials.awsTempCredentials.sessionToken ==
            expectedCredentials.credentials.awsTempCredentials.sessionToken)
        }

        // Verify Azure credentials if present
        if (expectedCredentials.credentials.azureUserDelegationSas != null) {
          assert(result.credentials.azureUserDelegationSas != null)
          assert(result.credentials.azureUserDelegationSas.sasToken ==
            expectedCredentials.credentials.azureUserDelegationSas.sasToken)
        }

        // Verify GCP credentials if present
        if (expectedCredentials.credentials.gcpOauthToken != null) {
          assert(result.credentials.gcpOauthToken != null)
          assert(result.credentials.gcpOauthToken.oauthToken ==
            expectedCredentials.credentials.gcpOauthToken.oauthToken)
        }
      } finally {
        client.close()
      }
    }
  }

  test("generateTemporaryTableCredential - with location parameter") {
    var capturedRequest: Option[HttpRequestBase] = None

    val client = new DeltaSharingRestClient(
      profileProvider = new TestProfileProvider,
      sslTrustAll = true
    ) {
      override private[client] def getResponse(
        httpRequest: HttpRequestBase,
        allowNoContent: Boolean = false,
        fetchAsOneString: Boolean = false,
        setIncludeEndStreamAction: Boolean = false,
        requestFileIdHash: Option[String],
        setVersionlessCDF: Boolean
      ): (Option[Long], Map[String, String], Seq[String], Option[String]) = {
        capturedRequest = Some(httpRequest)
        // Return a mock response
        (
          None,
          Map.empty,
          Seq("""{"credentials":{"location":"s3://custom/location/path","awsTempCredentials":{"accessKeyId":"test-key","secretAccessKey":"test-secret","sessionToken":"test-token"},"expirationTime":1}}"""),
          None
        )
      }
    }

    try {
      val table = Table(name = "test_table", schema = "test_schema", share = "test_share")
      val customLocation = "s3://custom/location/path"

      // Test with location parameter
      val result = client.generateTemporaryTableCredential(table, Some(customLocation))

      // Verify the request was captured
      assert(capturedRequest.isDefined)
      val httpRequest = capturedRequest.get

      // Verify it's a POST request
      assert(httpRequest.isInstanceOf[HttpPost])
      val httpPost = httpRequest.asInstanceOf[HttpPost]

      // Verify the request has the correct content-type header
      assert(httpPost.getFirstHeader("Content-type").getValue == "application/json")

      // Verify the request body contains the location
      val entity = httpPost.getEntity
      assert(entity != null)
      val content = scala.io.Source.fromInputStream(entity.getContent).mkString
      assert(content.contains(customLocation))
      assert(content.contains("\"location\""))

      // Verify the response is parsed correctly
      assert(result.credentials.location == customLocation)
    } finally {
      client.close()
    }

    // Test without location parameter (location = None)
    capturedRequest = None
    val client2 = new DeltaSharingRestClient(
      profileProvider = new TestProfileProvider,
      sslTrustAll = true
    ) {
      override private[client] def getResponse(
        httpRequest: HttpRequestBase,
        allowNoContent: Boolean = false,
        fetchAsOneString: Boolean = false,
        setIncludeEndStreamAction: Boolean = false,
        requestFileIdHash: Option[String],
        setVersionlessCDF: Boolean
      ): (Option[Long], Map[String, String], Seq[String], Option[String]) = {
        capturedRequest = Some(httpRequest)
        (
          None,
          Map.empty,
          Seq("""{"credentials":{"location":"s3://default/path","awsTempCredentials":{"accessKeyId":"test-key","secretAccessKey":"test-secret","sessionToken":"test-token"},"expirationTime":1}}"""),
          None
        )
      }
    }

    try {
      val table = Table(name = "test_table", schema = "test_schema", share = "test_share")

      // Test without location parameter
      val result = client2.generateTemporaryTableCredential(table, None)

      // Verify the request was captured
      assert(capturedRequest.isDefined)
      val httpRequest = capturedRequest.get

      // Verify it's a POST request
      assert(httpRequest.isInstanceOf[HttpPost])
      val httpPost = httpRequest.asInstanceOf[HttpPost]

      // Verify the request has no entity (no body) when location is None
      val entity = httpPost.getEntity
      assert(entity == null || {
        val content = scala.io.Source.fromInputStream(entity.getContent).mkString
        content.isEmpty
      })
    } finally {
      client2.close()
    }
  }

  test("generateTemporaryTableCredential - error on not one-line response") {
    // Test with more than 1 line in response
    val client = new DeltaSharingRestClient(
      profileProvider = new TestProfileProvider,
      sslTrustAll = true
    ) {
      override private[client] def getResponse(
        httpRequest: HttpRequestBase,
        allowNoContent: Boolean = false,
        fetchAsOneString: Boolean = false,
        setIncludeEndStreamAction: Boolean = false,
        requestFileIdHash: Option[String],
        setVersionlessCDF: Boolean
      ): (Option[Long], Map[String, String], Seq[String], Option[String]) = {
        // Return a mock response with multiple lines (invalid for this endpoint)
        (
          None,
          Map.empty,
          Seq(
            """{"credentials":{"location":"s3://some/path/to/table","awsTempCredentials":{"accessKeyId":"some-access-key-id","secretAccessKey":"some-secret-access-key","sessionToken":"some-session-token"},"expirationTime":1}}""",
            """{"extraLine":"this should not be here"}"""
          ),
          None
        )
      }
    }

    try {
      val table = Table(name = "test_table", schema = "test_schema", share = "test_share")
      val exception = intercept[IllegalStateException] {
        client.generateTemporaryTableCredential(table)
      }
      assert(exception.getMessage.contains("Unexpected response"))
      assert(exception.getMessage.contains("response="))
    } finally {
      client.close()
    }

    // Test with 0 lines in response
    val client2 = new DeltaSharingRestClient(
      profileProvider = new TestProfileProvider,
      sslTrustAll = true
    ) {
      override private[client] def getResponse(
        httpRequest: HttpRequestBase,
        allowNoContent: Boolean = false,
        fetchAsOneString: Boolean = false,
        setIncludeEndStreamAction: Boolean = false,
        requestFileIdHash: Option[String],
        setVersionlessCDF: Boolean
      ): (Option[Long], Map[String, String], Seq[String], Option[String]) = {
        // Return a mock response with no lines (invalid)
        (
          None,
          Map.empty,
          Seq.empty,
          None
        )
      }
    }

    try {
      val table = Table(name = "test_table", schema = "test_schema", share = "test_share")
      val exception = intercept[IllegalStateException] {
        client2.generateTemporaryTableCredential(table)
      }
      assert(exception.getMessage.contains("Unexpected response"))
    } finally {
      client2.close()
    }
  }

  test("generateTemporaryTableCredential - malformed response handling") {
    // Test with malformed JSON
    val malformedJsonClient = new DeltaSharingRestClient(
      profileProvider = new TestProfileProvider,
      sslTrustAll = true
    ) {
      override private[client] def getResponse(
        httpRequest: HttpRequestBase,
        allowNoContent: Boolean = false,
        fetchAsOneString: Boolean = false,
        setIncludeEndStreamAction: Boolean = false,
        requestFileIdHash: Option[String],
        setVersionlessCDF: Boolean
      ): (Option[Long], Map[String, String], Seq[String], Option[String]) = {
        (
          None,
          Map.empty,
          Seq("""{"credentials":{"location":"s3://path","invalid-json"""),
          None
        )
      }
    }

    try {
      val table = Table(name = "test_table", schema = "test_schema", share = "test_share")
      val exception = intercept[Exception] {
        malformedJsonClient.generateTemporaryTableCredential(table)
      }
      // Should throw a JSON parsing exception
      assert(exception != null)
    } finally {
      malformedJsonClient.close()
    }

    // Test with missing required fields (no credentials types set)
    val missingFieldsClient = new DeltaSharingRestClient(
      profileProvider = new TestProfileProvider,
      sslTrustAll = true
    ) {
      override private[client] def getResponse(
        httpRequest: HttpRequestBase,
        allowNoContent: Boolean = false,
        fetchAsOneString: Boolean = false,
        setIncludeEndStreamAction: Boolean = false,
        requestFileIdHash: Option[String],
        setVersionlessCDF: Boolean
      ): (Option[Long], Map[String, String], Seq[String], Option[String]) = {
        (
          None,
          Map.empty,
          Seq("""{"credentials":{"location":"s3://path","expirationTime":1}}"""),
          None
        )
      }
    }

    try {
      val table = Table(name = "test_table", schema = "test_schema", share = "test_share")
      // This should throw an exception because no credential types are set
      val exception = intercept[IllegalStateException] {
        missingFieldsClient.generateTemporaryTableCredential(table)
      }
      assert(exception.getMessage.contains("No valid credentials found in response"))
      assert(exception.getMessage.contains("awsTempCredentials, azureUserDelegationSas, or gcpOauthToken"))
    } finally {
      missingFieldsClient.close()
    }

    // Test with null credentials
    val nullCredentialsClient = new DeltaSharingRestClient(
      profileProvider = new TestProfileProvider,
      sslTrustAll = true
    ) {
      override private[client] def getResponse(
        httpRequest: HttpRequestBase,
        allowNoContent: Boolean = false,
        fetchAsOneString: Boolean = false,
        setIncludeEndStreamAction: Boolean = false,
        requestFileIdHash: Option[String],
        setVersionlessCDF: Boolean
      ): (Option[Long], Map[String, String], Seq[String], Option[String]) = {
        (
          None,
          Map.empty,
          Seq("""{"credentials":null}"""),
          None
        )
      }
    }

    try {
      val table = Table(name = "test_table", schema = "test_schema", share = "test_share")
      // This should throw an exception because credentials object is null
      val exception = intercept[IllegalStateException] {
        nullCredentialsClient.generateTemporaryTableCredential(table)
      }
      assert(exception.getMessage.contains("Credentials object is null"))
    } finally {
      nullCredentialsClient.close()
    }

    // Test with completely invalid JSON structure
    val invalidStructureClient = new DeltaSharingRestClient(
      profileProvider = new TestProfileProvider,
      sslTrustAll = true
    ) {
      override private[client] def getResponse(
        httpRequest: HttpRequestBase,
        allowNoContent: Boolean = false,
        fetchAsOneString: Boolean = false,
        setIncludeEndStreamAction: Boolean = false,
        requestFileIdHash: Option[String],
        setVersionlessCDF: Boolean
      ): (Option[Long], Map[String, String], Seq[String], Option[String]) = {
        (
          None,
          Map.empty,
          Seq("""["this", "is", "an", "array"]"""),
          None
        )
      }
    }

    try {
      val table = Table(name = "test_table", schema = "test_schema", share = "test_share")
      val exception = intercept[Exception] {
        invalidStructureClient.generateTemporaryTableCredential(table)
      }
      assert(exception != null)
    } finally {
      invalidStructureClient.close()
    }

    // Test with empty JSON object
    val emptyJsonClient = new DeltaSharingRestClient(
      profileProvider = new TestProfileProvider,
      sslTrustAll = true
    ) {
      override private[client] def getResponse(
        httpRequest: HttpRequestBase,
        allowNoContent: Boolean = false,
        fetchAsOneString: Boolean = false,
        setIncludeEndStreamAction: Boolean = false,
        requestFileIdHash: Option[String],
        setVersionlessCDF: Boolean
      ): (Option[Long], Map[String, String], Seq[String], Option[String]) = {
        (
          None,
          Map.empty,
          Seq("""{}"""),
          None
        )
      }
    }

    try {
      val table = Table(name = "test_table", schema = "test_schema", share = "test_share")
      // This should throw an exception because credentials object is missing
      val exception = intercept[IllegalStateException] {
        emptyJsonClient.generateTemporaryTableCredential(table)
      }
      assert(exception.getMessage.contains("Credentials object is null"))
    } finally {
      emptyJsonClient.close()
    }
  }

  test("version mismatch check - getMetadata with mocked response") {
    Seq(true, false).foreach { isMSTQueryFlag =>
      val requestedVersion = 5L
      val returnedVersion = 10L

      // Create a client that overrides getNDJson to return a mocked response
      val client = new DeltaSharingRestClient(
        profileProvider = new TestProfileProvider(isMSTQueryFlag)
      ) {
        override def getNDJson(
            target: String,
            requireVersion: Boolean,
            setIncludeEndStreamAction: Boolean,
            requestFileIdHash: Option[String],
            setVersionlessCDF: Boolean
        ): ParsedDeltaSharingResponse = {
          // Return a mock response with a different version than requested
          ParsedDeltaSharingResponse(
            version = Some(returnedVersion),
            respondedFormat = RESPONSE_FORMAT_PARQUET,
            lines = Seq(
              """{"protocol":{"minReaderVersion":1}}""",
              """{"metaData":{"id":"test-id","format":{"provider":"parquet"},"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[]}}"""
            ),
            capabilitiesMap = Map.empty
          )
        }
      }

      try {
        val table = Table(name = "test_table", schema = "test_schema", share = "test_share")

        if (isMSTQueryFlag) {
          // For MST queries, should throw exception when versions don't match
          val exception = intercept[IllegalArgumentException] {
            client.getMetadata(table, versionAsOf = Some(requestedVersion), timestampAsOf = None)
          }
          assert(exception.getMessage.contains(
            s"The returned table version $returnedVersion does not match the requested versionAsOf $requestedVersion"
          ))
          assert(exception.getMessage.contains("in getMetadata"))
        } else {
          // For non-MST queries, should succeed and return the server's version
          val metadata = client.getMetadata(table, versionAsOf = Some(requestedVersion), timestampAsOf = None)
          assert(metadata.version == returnedVersion)
        }
      } finally {
        client.close()
      }
    }
  }

  test("version mismatch check - getFiles with mocked response") {
    // Test delta format where version validation is controlled by isMSTQuery
    Seq(true, false).foreach { isMSTQueryFlag =>
      val requestedVersion = 15L
      val returnedVersion = 20L

      // Create a client that overrides getNDJsonPost to return a mocked delta format response
      val client = new DeltaSharingRestClient(
        profileProvider = new TestProfileProvider(isMSTQueryFlag),
        responseFormat = RESPONSE_FORMAT_DELTA
      ) {
        override def getNDJsonPost[T: Manifest](
            target: String,
            data: T,
            setIncludeEndStreamAction: Boolean,
            requestFileIdHash: Option[String]
        ): ParsedDeltaSharingResponse = {
          // Return a mock delta format response with a different version than requested
          ParsedDeltaSharingResponse(
            version = Some(returnedVersion),
            respondedFormat = RESPONSE_FORMAT_DELTA,
            lines = Seq(
              """{"protocol":{"minReaderVersion":1}}""",
              """{"metaData":{"id":"test-id","format":{"provider":"parquet"},"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[]}}"""
            ),
            capabilitiesMap = Map.empty
          )
        }
      }

      try {
        val table = Table(name = "test_table", schema = "test_schema", share = "test_share")

        if (isMSTQueryFlag) {
          // For MST queries, should throw exception when versions don't match
          val exception = intercept[IllegalArgumentException] {
            client.getFiles(table, Nil, None, Some(requestedVersion), None, None, None, None)
          }
          assert(exception.getMessage.contains(
            s"The returned table version $returnedVersion does not match the requested versionAsOf $requestedVersion"
          ))
          assert(exception.getMessage.contains("in getFiles"))
        } else {
          // For non-MST queries, should succeed and return the server's version
          val files = client.getFiles(table, Nil, None, Some(requestedVersion), None, None, None, None)
          assert(files.version == returnedVersion)
        }
      } finally {
        client.close()
      }
    }
  }

  test("fileIdHash - getFiles with valid value and server echoes same") {
    val client = new DeltaSharingRestClient(
      profileProvider = new TestProfileProvider(false),
      responseFormat = RESPONSE_FORMAT_DELTA
    ) {
      override def getNDJsonPost[T: Manifest](
          target: String,
          data: T,
          setIncludeEndStreamAction: Boolean,
          requestFileIdHash: Option[String]
      ): ParsedDeltaSharingResponse = {
        ParsedDeltaSharingResponse(
          version = Some(1L),
          respondedFormat = RESPONSE_FORMAT_DELTA,
          lines = Seq(
            """{"protocol":{"minReaderVersion":1}}""",
            """{"metaData":{"id":"test-id","format":{"provider":"parquet"},"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[]}}"""
          ),
          capabilitiesMap = Map.empty,
          fileIdHash = Some("parquet")
        )
      }
    }
    try {
      val table = Table(name = "t", schema = "s", share = "sh")
      val files = client.getFiles(table, Nil, None, None, None, None, None, Some("parquet"))
      assert(files.version == 1L)
    } finally {
      client.close()
    }
  }

  test("fileIdHash - getFiles case-insensitive verification (client sends PARQUET, server echoes parquet)") {
    val client = new DeltaSharingRestClient(
      profileProvider = new TestProfileProvider(false),
      responseFormat = RESPONSE_FORMAT_DELTA
    ) {
      override def getNDJsonPost[T: Manifest](
          target: String,
          data: T,
          setIncludeEndStreamAction: Boolean,
          requestFileIdHash: Option[String]
      ): ParsedDeltaSharingResponse = {
        ParsedDeltaSharingResponse(
          version = Some(1L),
          respondedFormat = RESPONSE_FORMAT_DELTA,
          lines = Seq(
            """{"protocol":{"minReaderVersion":1}}""",
            """{"metaData":{"id":"test-id","format":{"provider":"parquet"},"schemaString":"{}","partitionColumns":[]}}"""
          ),
          capabilitiesMap = Map.empty,
          fileIdHash = Some("parquet")
        )
      }
    }
    try {
      val table = Table(name = "t", schema = "s", share = "sh")
      val files = client.getFiles(table, Nil, None, None, None, None, None, Some("PARQUET"))
      assert(files.version == 1L)
    } finally {
      client.close()
    }
  }

  test("fileIdHash - getFiles fails when client sends header but server does not return it") {
    val client = new DeltaSharingRestClient(
      profileProvider = new TestProfileProvider(false),
      responseFormat = RESPONSE_FORMAT_DELTA
    ) {
      override def getNDJsonPost[T: Manifest](
          target: String,
          data: T,
          setIncludeEndStreamAction: Boolean,
          requestFileIdHash: Option[String]
      ): ParsedDeltaSharingResponse = {
        ParsedDeltaSharingResponse(
          version = Some(1L),
          respondedFormat = RESPONSE_FORMAT_DELTA,
          lines = Seq(
            """{"protocol":{"minReaderVersion":1}}""",
            """{"metaData":{"id":"test-id","format":{"provider":"parquet"},"schemaString":"{}","partitionColumns":[]}}"""
          ),
          capabilitiesMap = Map.empty,
          fileIdHash = None
        )
      }
    }
    try {
      val table = Table(name = "t", schema = "s", share = "sh")
      val e = intercept[IllegalStateException] {
        client.getFiles(table, Nil, None, None, None, None, None, Some("parquet"))
      }
      assert(e.getMessage.contains("fileidhash"))
      assert(e.getMessage.contains("did not return"))
    } finally {
      client.close()
    }
  }

  test("fileIdHash - getFiles fails when server returns different value than client sent") {
    val client = new DeltaSharingRestClient(
      profileProvider = new TestProfileProvider(false),
      responseFormat = RESPONSE_FORMAT_DELTA
    ) {
      override def getNDJsonPost[T: Manifest](
          target: String,
          data: T,
          setIncludeEndStreamAction: Boolean,
          requestFileIdHash: Option[String]
      ): ParsedDeltaSharingResponse = {
        ParsedDeltaSharingResponse(
          version = Some(1L),
          respondedFormat = RESPONSE_FORMAT_DELTA,
          lines = Seq(
            """{"protocol":{"minReaderVersion":1}}""",
            """{"metaData":{"id":"test-id","format":{"provider":"parquet"},"schemaString":"{}","partitionColumns":[]}}"""
          ),
          capabilitiesMap = Map.empty,
          fileIdHash = Some("delta")
        )
      }
    }
    try {
      val table = Table(name = "t", schema = "s", share = "sh")
      val e = intercept[IllegalStateException] {
        client.getFiles(table, Nil, None, None, None, None, None, Some("parquet"))
      }
      assert(e.getMessage.contains("fileidhash"))
      assert(e.getMessage.contains("delta"))
      assert(e.getMessage.contains("parquet"))
    } finally {
      client.close()
    }
  }

  test("fileIdHash - getFiles rejects invalid value") {
    val client = new DeltaSharingRestClient(
      profileProvider = new TestProfileProvider(false),
      responseFormat = RESPONSE_FORMAT_DELTA
    )
    try {
      val table = Table(name = "t", schema = "s", share = "sh")
      val e = intercept[IllegalArgumentException] {
        client.getFiles(table, Nil, None, None, None, None, None, Some("invalid"))
      }
      assert(e.getMessage.contains("fileidhash"))
      assert(e.getMessage.contains("must be one of"))
      assert(e.getMessage.contains("parquet"))
      assert(e.getMessage.contains("delta"))
    } finally {
      client.close()
    }
  }

  test("fileIdHash - skipFileIdHashVerification=true skips verification when server does not echo") {
    val client = new DeltaSharingRestClient(
      profileProvider = new TestProfileProvider(false),
      responseFormat = RESPONSE_FORMAT_DELTA,
      skipFileIdHashVerification = true
    ) {
      override def getNDJsonPost[T: Manifest](
          target: String,
          data: T,
          setIncludeEndStreamAction: Boolean,
          requestFileIdHash: Option[String]
      ): ParsedDeltaSharingResponse = {
        ParsedDeltaSharingResponse(
          version = Some(1L),
          respondedFormat = RESPONSE_FORMAT_DELTA,
          lines = Seq(
            """{"protocol":{"minReaderVersion":1}}""",
            """{"metaData":{"id":"test-id","format":{"provider":"parquet"},"schemaString":"{}","partitionColumns":[]}}"""
          ),
          capabilitiesMap = Map.empty,
          fileIdHash = None
        )
      }
    }
    try {
      val table = Table(name = "t", schema = "s", share = "sh")
      val files = client.getFiles(table, Nil, None, None, None, None, None, Some("parquet"))
      assert(files.version == 1L)
    } finally {
      client.close()
    }
  }

  // Captures the URL passed to getNDJson so we can assert the URL query string the client built
  // for getCDFFiles. Returns a minimal ndjson body in the format the client is configured for
  // so the call succeeds end-to-end.
  private class UrlCapturingRestClient(
      profileProvider: TestProfileProvider,
      responseFormat: String = RESPONSE_FORMAT_DELTA)
    extends DeltaSharingRestClient(
      profileProvider = profileProvider,
      responseFormat = responseFormat
    ) {
    var capturedTarget: String = _

    override def getNDJson(
        target: String,
        requireVersion: Boolean,
        setIncludeEndStreamAction: Boolean,
        requestFileIdHash: Option[String] = None,
        setVersionlessCDF: Boolean = false): ParsedDeltaSharingResponse = {
      capturedTarget = target
      val (respondedFormat, lines) = if (responseFormat == RESPONSE_FORMAT_DELTA) {
        (RESPONSE_FORMAT_DELTA, Seq(
          """{"protocol":{"deltaProtocol":{"minReaderVersion":1,"minWriterVersion":2}}}""",
          """{"metaData":{"deltaMetadata":{"id":"id","format":{"provider":"parquet"},""" +
            """"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[]}}}"""
        ))
      } else {
        (RESPONSE_FORMAT_PARQUET, Seq(
          """{"protocol":{"minReaderVersion":1}}""",
          """{"metaData":{"id":"id","format":{"provider":"parquet"},""" +
            """"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[]}}"""
        ))
      }
      ParsedDeltaSharingResponse(
        version = Some(0L),
        respondedFormat = respondedFormat,
        lines = lines,
        capabilitiesMap = Map.empty,
        fileIdHash = None
      )
    }
  }

  test("getCDFFiles - includeHistoricalProtocol=true sends URL param to server") {
    val client = new UrlCapturingRestClient(new TestProfileProvider(false))
    try {
      val table = Table(name = "t", schema = "s", share = "sh")
      client.getCDFFiles(
        table,
        cdfOptions = Map("startingVersion" -> "0"),
        includeHistoricalMetadata = false,
        fileIdHash = None,
        includeHistoricalProtocol = true
      )
      assert(
        client.capturedTarget != null && client.capturedTarget.contains("includeHistoricalProtocol=true"),
        s"expected URL to contain includeHistoricalProtocol=true, got: ${client.capturedTarget}"
      )
    } finally {
      client.close()
    }
  }

  test("getCDFFiles - includeHistoricalProtocol is absent by default") {
    val client = new UrlCapturingRestClient(new TestProfileProvider(false))
    try {
      val table = Table(name = "t", schema = "s", share = "sh")
      client.getCDFFiles(
        table,
        cdfOptions = Map("startingVersion" -> "0"),
        includeHistoricalMetadata = true,
        fileIdHash = None
      )
      assert(client.capturedTarget != null)
      assert(
        !client.capturedTarget.contains("includeHistoricalProtocol"),
        s"expected URL not to contain includeHistoricalProtocol, got: ${client.capturedTarget}"
      )
      assert(
        client.capturedTarget.contains("includeHistoricalMetadata=true"),
        s"expected URL to contain includeHistoricalMetadata=true, got: ${client.capturedTarget}"
      )
    } finally {
      client.close()
    }
  }

  // Captures both the target URL and the serialized POST body for the streaming `getFiles`
  // overload so tests can assert on whichever transport (URL vs body) a given parameter rides
  // on. Returns a minimal ndjson body in the format the client is configured for so the call
  // succeeds end-to-end.
  private class PostUrlCapturingRestClient(
      profileProvider: TestProfileProvider,
      responseFormat: String = RESPONSE_FORMAT_DELTA)
    extends DeltaSharingRestClient(
      profileProvider = profileProvider,
      responseFormat = responseFormat
    ) {
    var capturedTarget: String = _
    var capturedBodyJson: String = _

    override def getNDJsonPost[T: Manifest](
        target: String,
        data: T,
        setIncludeEndStreamAction: Boolean,
        requestFileIdHash: Option[String]
    ): ParsedDeltaSharingResponse = {
      capturedTarget = target
      capturedBodyJson = JsonUtils.toJson(data)
      val (respondedFormat, lines) = if (responseFormat == RESPONSE_FORMAT_DELTA) {
        (RESPONSE_FORMAT_DELTA, Seq(
          """{"protocol":{"deltaProtocol":{"minReaderVersion":1,"minWriterVersion":2}}}""",
          """{"metaData":{"deltaMetadata":{"id":"id","format":{"provider":"parquet"},""" +
            """"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[]}}}"""
        ))
      } else {
        (RESPONSE_FORMAT_PARQUET, Seq(
          """{"protocol":{"minReaderVersion":1}}""",
          """{"metaData":{"id":"id","format":{"provider":"parquet"},""" +
            """"schemaString":"{\"type\":\"struct\",\"fields\":[]}","partitionColumns":[]}}"""
        ))
      }
      ParsedDeltaSharingResponse(
        version = Some(0L),
        respondedFormat = respondedFormat,
        lines = lines,
        capabilitiesMap = Map.empty,
        fileIdHash = None
      )
    }
  }

  test("getFiles(startingVersion, ...) - includeHistoricalProtocol=true is added to request body") {
    val client = new PostUrlCapturingRestClient(new TestProfileProvider(false))
    try {
      val table = Table(name = "t", schema = "s", share = "sh")
      client.getFiles(
        table,
        startingVersion = 0L,
        endingVersion = Some(5L),
        fileIdHash = None,
        includeHistoricalProtocol = true
      )
      assert(client.capturedBodyJson != null)
      assert(
        client.capturedBodyJson.contains("\"includeHistoricalProtocol\":true"),
        s"expected request body to contain includeHistoricalProtocol=true, got: " +
          client.capturedBodyJson
      )
      // The flag rides on the body for the streaming /query endpoint, not the URL.
      assert(
        !client.capturedTarget.contains("includeHistoricalProtocol"),
        s"expected URL not to mention includeHistoricalProtocol, got: ${client.capturedTarget}"
      )
    } finally {
      client.close()
    }
  }

  test("getFiles(startingVersion, ...) - includeHistoricalProtocol is absent by default") {
    val client = new PostUrlCapturingRestClient(new TestProfileProvider(false))
    try {
      val table = Table(name = "t", schema = "s", share = "sh")
      client.getFiles(
        table,
        startingVersion = 0L,
        endingVersion = Some(5L),
        fileIdHash = None
      )
      assert(client.capturedBodyJson != null)
      assert(
        !client.capturedBodyJson.contains("includeHistoricalProtocol"),
        s"expected request body not to mention includeHistoricalProtocol, got: " +
          client.capturedBodyJson
      )
      assert(
        !client.capturedTarget.contains("includeHistoricalProtocol"),
        s"expected URL not to mention includeHistoricalProtocol, got: ${client.capturedTarget}"
      )
    } finally {
      client.close()
    }
  }

  // For parquet-only clients the flag is a no-op on the server (the parquet response returns
  // the same single Protocol regardless), so the client must suppress the flag (whether it's
  // carried in the URL on `/changes` or in the request body on `/query`) even when the caller
  // sets `includeHistoricalProtocol = true`, to keep parquet-format requests unchanged.
  test("getCDFFiles - includeHistoricalProtocol is suppressed when responseFormat=parquet " +
      "even if caller asks for it") {
    val client = new UrlCapturingRestClient(
      new TestProfileProvider(false), responseFormat = RESPONSE_FORMAT_PARQUET)
    try {
      val table = Table(name = "t", schema = "s", share = "sh")
      client.getCDFFiles(
        table,
        cdfOptions = Map("startingVersion" -> "0"),
        includeHistoricalMetadata = false,
        fileIdHash = None,
        includeHistoricalProtocol = true
      )
      assert(client.capturedTarget != null)
      assert(
        !client.capturedTarget.contains("includeHistoricalProtocol"),
        s"expected URL not to contain includeHistoricalProtocol for parquet-only client, " +
          s"got: ${client.capturedTarget}"
      )
    } finally {
      client.close()
    }
  }

  test("getFiles(startingVersion, ...) - includeHistoricalProtocol is suppressed when " +
      "responseFormat=parquet even if caller asks for it") {
    val client = new PostUrlCapturingRestClient(
      new TestProfileProvider(false), responseFormat = RESPONSE_FORMAT_PARQUET)
    try {
      val table = Table(name = "t", schema = "s", share = "sh")
      client.getFiles(
        table,
        startingVersion = 0L,
        endingVersion = Some(5L),
        fileIdHash = None,
        includeHistoricalProtocol = true
      )
      assert(client.capturedBodyJson != null)
      assert(
        !client.capturedBodyJson.contains("includeHistoricalProtocol"),
        s"expected request body not to mention includeHistoricalProtocol for parquet-only " +
          s"client, got: ${client.capturedBodyJson}"
      )
      assert(
        !client.capturedTarget.contains("includeHistoricalProtocol"),
        s"expected URL not to mention includeHistoricalProtocol, got: ${client.capturedTarget}"
      )
    } finally {
      client.close()
    }
  }

  // When the client is configured for both parquet *and* delta (e.g. responseFormat=parquet,delta
  // for negotiation), the caller's `includeHistoricalProtocol=true` should still be forwarded
  // because the server can pick the delta-format response and inline historical Protocol actions.
  test("getCDFFiles - includeHistoricalProtocol is forwarded when responseFormat includes delta " +
      "alongside parquet") {
    val client = new UrlCapturingRestClient(
      new TestProfileProvider(false),
      responseFormat = s"$RESPONSE_FORMAT_PARQUET,$RESPONSE_FORMAT_DELTA")
    try {
      val table = Table(name = "t", schema = "s", share = "sh")
      client.getCDFFiles(
        table,
        cdfOptions = Map("startingVersion" -> "0"),
        includeHistoricalMetadata = false,
        fileIdHash = None,
        includeHistoricalProtocol = true
      )
      assert(
        client.capturedTarget != null &&
          client.capturedTarget.contains("includeHistoricalProtocol=true"),
        s"expected URL to contain includeHistoricalProtocol=true when delta is in " +
          s"responseFormat, got: ${client.capturedTarget}"
      )
    } finally {
      client.close()
    }
  }

  test("getResponse wraps connection-establishment failures in " +
      "DeltaSharingConnectionException") {
    // Each of these is thrown while establishing the outbound connection to the sharing server,
    // before any HTTP response is received. They should be rethrown as a legible connection error
    // rather than propagating as an opaque low-level exception.
    val connectionErrors = Seq(
      new java.net.BindException("Cannot assign requested address"),
      new java.net.ConnectException("Connection refused"),
      new java.net.UnknownHostException("no-such-host"),
      new java.net.NoRouteToHostException("no route")
    )

    connectionErrors.foreach { thrown =>
      // numRetries = 0 so the failure is surfaced immediately without any retry sleeps.
      val client = new DeltaSharingRestClient(
        profileProvider = new TestProfileProvider,
        numRetries = 0,
        sslTrustAll = true
      ) {
        override private[client] def executeHttpRequest(
            host: org.apache.http.HttpHost,
            httpRequest: HttpRequestBase)
          : org.apache.http.client.methods.CloseableHttpResponse = {
          throw thrown
        }
      }

      try {
        val e = intercept[DeltaSharingConnectionException] {
          client.getResponse(new HttpGet("http://localhost:12345/test"))
        }
        assert(e.getMessage.contains("Could not connect to the Delta Sharing server endpoint"))
        assert(e.getMessage.contains("http://localhost:12345"))
        // The original low-level exception is preserved as the cause.
        assert(e.getCause eq thrown)
      } finally {
        client.close()
      }
    }
  }

  test("getResponse does not wrap non-connection failures") {
    // A failure that is not a connection-establishment error should propagate unchanged.
    val thrown = new RuntimeException("boom")
    val client = new DeltaSharingRestClient(
      profileProvider = new TestProfileProvider,
      numRetries = 0,
      sslTrustAll = true
    ) {
      override private[client] def executeHttpRequest(
          host: org.apache.http.HttpHost,
          httpRequest: HttpRequestBase)
        : org.apache.http.client.methods.CloseableHttpResponse = {
        throw thrown
      }
    }

    try {
      val e = intercept[RuntimeException] {
        client.getResponse(new HttpGet("http://localhost:12345/test"))
      }
      assert(e eq thrown)
    } finally {
      client.close()
    }
  }
}
