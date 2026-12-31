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

import java.io.{BufferedReader, InputStreamReader}
import java.net.{URL, URLEncoder}
import java.nio.charset.StandardCharsets.UTF_8
import java.util.{Locale, UUID}

import scala.collection.mutable.{ArrayBuffer, ListBuffer}
import scala.util.control.NonFatal

import org.apache.commons.io.IOUtils
import org.apache.commons.io.input.BoundedInputStream
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.util.VersionInfo
import org.apache.http.{HttpHeaders, HttpHost, HttpStatus}
import org.apache.http.client.config.RequestConfig
import org.apache.http.client.methods.{HttpGet, HttpPost, HttpRequestBase}
import org.apache.http.client.protocol.HttpClientContext
import org.apache.http.conn.ssl.{SSLConnectionSocketFactory, SSLContextBuilder, TrustSelfSignedStrategy}
import org.apache.http.entity.StringEntity
import org.apache.http.impl.client.{HttpClientBuilder, HttpClients}
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession

import io.delta.sharing.client.auth.{AuthConfig, AuthCredentialProviderFactory}
import io.delta.sharing.client.model._
import io.delta.sharing.client.util.{ConfUtils, JsonUtils, RetryUtils, UnexpectedHttpStatus}
import io.delta.sharing.spark.{DeltaSharingConnectionException, DeltaSharingServerException, MissingEndStreamActionException}

/** An interface to fetch Delta metadata from remote server. */
trait DeltaSharingClient {

  protected var dsQueryId: Option[String] = None

  def getQueryId: String = {
    dsQueryId.getOrElse("dsQueryIdNotSet")
  }

  protected def getDsQueryIdForLogging: String = {
    s" for query($dsQueryId)."
  }

  protected def getFullTableName(table: Table): String = {
    s"${table.share}.${table.schema}.${table.name}"
  }

  def listAllTables(): Seq[Table]

  def getTableVersion(table: Table, startingTimestamp: Option[String] = None): Long

  def getMetadata(
      table: Table,
      versionAsOf: Option[Long] = None,
      timestampAsOf: Option[String] = None): DeltaTableMetadata

  def getFiles(
    table: Table,
    predicates: Seq[String],
    limit: Option[Long],
    versionAsOf: Option[Long],
    timestampAsOf: Option[String],
    jsonPredicateHints: Option[String],
    refreshToken: Option[String],
    fileIdHash: Option[String]): DeltaTableFiles

  def getFiles(
    table: Table,
    startingVersion: Long,
    endingVersion: Option[Long],
    fileIdHash: Option[String],
    includeHistoricalProtocol: Boolean = false): DeltaTableFiles

  def getCDFFiles(
      table: Table,
      cdfOptions: Map[String, String],
      includeHistoricalMetadata: Boolean,
      fileIdHash: Option[String],
      includeHistoricalProtocol: Boolean = false): DeltaTableFiles

  def generateTemporaryTableCredential(
    table: Table,
    location: Option[String] = None): TemporaryCredentials

  def getForStreaming(): Boolean = false

  def getProfileProvider: DeltaSharingProfileProvider = null
}

// A case class containing parameters parsed from the input delta sharing table path with the
// format of "profile_file#share.schema.table".
case class ParsedDeltaSharingTablePath(
    profileFile: String,
    share: String,
    schema: String,
    table: String)

/**
 * A case class containing the parsed response of a delta sharing rpc.
 *
 * @param version the table version of the shared table, if present.
 * @param respondedFormat the sharing format (parquet or delta), used to parse the lines.
 * @param lines all lines in the response.
 * @param capabilitiesMap Map parsed from the value of delta-sharing-capabilities in the
 *                        response header
 * @param fileIdHash The fileidhash response header value, if present
 *                   (e.g. parquet or delta).
 */
case class ParsedDeltaSharingResponse(
    version: Option[Long],
    respondedFormat: String,
    lines: Seq[String],
    capabilitiesMap: Map[String, String],
    fileIdHash: Option[String] = None)

private[sharing] trait PaginationResponse {
  def nextPageToken: Option[String]
}

/**
 * A trait to represent the request object for
 * fetching next page in paginated query.
 * This can be use in both sync and async query.
*/
private[sharing] trait NextPageRequest {
  def maxFiles: Option[Int]
  def pageToken: Option[String]

  // Clone the request object with new optional fields.
  // this is used to generate a new request object when
  // fetching next pages in paginated query.
  def clone(
     maxFiles: Option[Int],
     pageToken: Option[String]): NextPageRequest
}

private[sharing] case class QueryTableRequest(
  predicateHints: Seq[String],
  limitHint: Option[Long],
  version: Option[Long],
  timestamp: Option[String],
  startingVersion: Option[Long],
  endingVersion: Option[Long],
  jsonPredicateHints: Option[String],
  maxFiles: Option[Int],
  pageToken: Option[String],
  includeRefreshToken: Option[Boolean],
  refreshToken: Option[String],
  idempotency_key: Option[String],
  includeHistoricalProtocol: Option[Boolean] = None
) extends NextPageRequest {
  override def clone(
        maxFiles: Option[Int],
        pageToken: Option[String]): NextPageRequest = {
      this.copy(
        maxFiles = maxFiles,
        pageToken = pageToken,
        refreshToken = None,
        includeRefreshToken = None)
  }
}

private[sharing] case class GetQueryTableInfoRequest(
  queryId: String,
  maxFiles: Option[Int],
  pageToken: Option[String]
  ) extends NextPageRequest {
  override def clone(
      maxFiles: Option[Int],
      pageToken: Option[String]): NextPageRequest = {
    this.copy(maxFiles = maxFiles, pageToken = pageToken)
  }
}

private[sharing] case class ListSharesResponse(
    items: Seq[Share],
    nextPageToken: Option[String]) extends PaginationResponse

private[sharing] case class ListAllTablesResponse(
    items: Seq[Table],
    nextPageToken: Option[String]) extends PaginationResponse

/** A REST client to fetch Delta metadata from remote server. */
class DeltaSharingRestClient(
    profileProvider: DeltaSharingProfileProvider,
    timeoutInSeconds: Int = 120,
    numRetries: Int = 3,
    maxRetryDuration: Long = Long.MaxValue,
    retrySleepInterval: Long = 1000,
    sslTrustAll: Boolean = false,
    forStreaming: Boolean = false,
    responseFormat: String = DeltaSharingRestClient.RESPONSE_FORMAT_PARQUET,
    readerFeatures: String = "",
    queryTablePaginationEnabled: Boolean = false,
    maxFilesPerReq: Int = 100000,
    endStreamActionEnabled: Boolean = false,
    enableAsyncQuery: Boolean = false,
    asyncQueryPollIntervalMillis: Long = 10000L,
    asyncQueryMaxDuration: Long = 600000L,
    tokenExchangeMaxRetries: Int = 5,
    tokenExchangeMaxRetryDurationInSeconds: Int = 60,
    tokenRenewalThresholdInSeconds: Int = 600,
    callerOrg: String = "",
    skipFileIdHashVerification: Boolean = false
  ) extends DeltaSharingClient with Logging {

  logInfo(s"DeltaSharingRestClient with endStreamActionEnabled: $endStreamActionEnabled, " +
    s"enableAsyncQuery:$enableAsyncQuery, skipFileIdHashVerification:$skipFileIdHashVerification")

  import DeltaSharingRestClient._

  @volatile private var created = false

  // Convert the responseFormat to a Seq to be used later.
  private val responseFormatSet = responseFormat.split(",").toSet

  private lazy val client = {
    val clientBuilder: HttpClientBuilder = if (sslTrustAll) {
      val sslBuilder = new SSLContextBuilder()
        .loadTrustMaterial(null, new TrustSelfSignedStrategy())
      val sslsf = new SSLConnectionSocketFactory(
        sslBuilder.build(),
        SSLConnectionSocketFactory.ALLOW_ALL_HOSTNAME_VERIFIER
      )
      HttpClients.custom().setSSLSocketFactory(sslsf)
    } else {
      HttpClientBuilder.create()
    }
    val config = RequestConfig.custom()
      .setConnectTimeout(timeoutInSeconds * 1000)
      .setConnectionRequestTimeout(timeoutInSeconds * 1000)
      .setSocketTimeout(timeoutInSeconds * 1000).build()
    val client = clientBuilder
      // Disable the default retry behavior because we have our own retry logic.
      // See `RetryUtils.runWithExponentialBackoff`.
      .disableAutomaticRetries()
      .setDefaultRequestConfig(config)
      .build()
    created = true
    client
  }

  private lazy val authCredentialProvider = AuthCredentialProviderFactory.createCredentialProvider(
    profileProvider.getProfile,
    AuthConfig(tokenExchangeMaxRetries,
      tokenExchangeMaxRetryDurationInSeconds, tokenRenewalThresholdInSeconds),
    client
  )

  override def getProfileProvider: DeltaSharingProfileProvider = profileProvider

  override def listAllTables(): Seq[Table] = {
    listShares().flatMap(listAllTablesInShare)
  }

  private def getTargetUrl(suffix: String): String = {
    s"${profileProvider.getProfile.endpoint.stripSuffix("/")}/${suffix.stripPrefix("/")}"
  }

  private def listShares(): Seq[Share] = {
    val target = getTargetUrl("shares")
    val shares = ArrayBuffer[Share]()
    var response = getJson[ListSharesResponse](target)
    if (response != null && response.items != null) {
      shares ++= response.items
    }
    while (response.nextPageToken.nonEmpty) {
      val encodedPageToken = URLEncoder.encode(response.nextPageToken.get, "UTF-8")
      val target = getTargetUrl(s"/shares?pageToken=$encodedPageToken")
      response = getJson[ListSharesResponse](target)
      if (response != null && response.items != null) {
        shares ++= response.items
      }
    }
    shares.toSeq
  }

  private def listAllTablesInShare(share: Share): Seq[Table] = {
    val encodedShareName = URLEncoder.encode(share.name, "UTF-8")
    val target = getTargetUrl(s"/shares/$encodedShareName/all-tables")
    val tables = ArrayBuffer[Table]()
    var response = getJson[ListAllTablesResponse](target)
    if (response != null && response.items != null) {
      tables ++= response.items
    }
    while (response.nextPageToken.nonEmpty) {
      val encodedPageToken = URLEncoder.encode(response.nextPageToken.get, "UTF-8")
      val target =
        getTargetUrl(s"/shares/$encodedShareName/all-tables?pageToken=$encodedPageToken")
      response = getJson[ListAllTablesResponse](target)
      if (response != null && response.items != null) {
        tables ++= response.items
      }
    }
    tables.toSeq
  }

  override def getForStreaming(): Boolean = forStreaming

  override def getTableVersion(table: Table, startingTimestamp: Option[String] = None): Long = {
    val encodedShareName = URLEncoder.encode(table.share, "UTF-8")
    val encodedSchemaName = URLEncoder.encode(table.schema, "UTF-8")
    val encodedTableName = URLEncoder.encode(table.name, "UTF-8")

    val encodedParam = if (startingTimestamp.isDefined) {
      s"?startingTimestamp=${URLEncoder.encode(startingTimestamp.get)}"
    } else {
      ""
    }
    val target =
      getTargetUrl(s"/shares/$encodedShareName/schemas/$encodedSchemaName/tables/" +
        s"$encodedTableName/version$encodedParam")
    val (version, _, _, _) = getResponse(
      new HttpGet(target),
      allowNoContent = true,
      fetchAsOneString = true,
      setIncludeEndStreamAction = false
    )
    version.getOrElse {
      throw new IllegalStateException(s"Cannot find " +
        s"${RESPONSE_TABLE_VERSION_HEADER_KEY} in the header," + getDsQueryIdForLogging)
    }
  }

  /**
   * Compare responseFormatSet and respondedFormat, error out when responseFormatSet doesn't contain
   * respondedFormat. The client allows backward compatibility by specifying
   * responseFormat=parquet,delta in the request header.
   */
  private def checkRespondedFormat(respondedFormat: String, rpc: String, table: String): Unit = {
    if (!responseFormatSet.contains(respondedFormat)) {
      logError(s"RespondedFormat($respondedFormat) is different from requested " +
        s"responseFormat($responseFormat) for $rpc for table $table," + getDsQueryIdForLogging)
      throw new IllegalArgumentException("The responseFormat returned from the delta sharing " +
        s"server doesn't match the requested responseFormat: respondedFormat($respondedFormat)" +
        s" != requestedFormat($responseFormat)," + getDsQueryIdForLogging)
    }
  }

  def getMetadata(
      table: Table,
      versionAsOf: Option[Long] = None,
      timestampAsOf: Option[String] = None): DeltaTableMetadata = {
    val encodedShareName = URLEncoder.encode(table.share, "UTF-8")
    val encodedSchemaName = URLEncoder.encode(table.schema, "UTF-8")
    val encodedTableName = URLEncoder.encode(table.name, "UTF-8")
    val encodedParams = getEncodedMetadataParams(versionAsOf, timestampAsOf)

    val target = getTargetUrl(
      s"/shares/$encodedShareName/schemas/$encodedSchemaName/tables/$encodedTableName/metadata" +
        s"$encodedParams")
    val response = getNDJson(target, requireVersion = true, setIncludeEndStreamAction = false)

    checkRespondedFormat(
      response.respondedFormat,
      rpc = "getMetadata",
      table = getFullTableName(table)
    )
    if (response.lines.size != 2) {
      logFirstKLines(response.lines, "getMetadata", 10, target)
      throw new IllegalStateException(s"received more than two lines:${response.lines.size}," +
        getDsQueryIdForLogging)
    }

    logInfo(
      s"Fetched metadata for table ${getFullTableName(table)}, version ${response.version.get} " +
        s"with response format ${response.respondedFormat}" + getDsQueryIdForLogging
    )

    // Validate that the response version matches the requested version for MST queries
    require(
      !profileProvider.isMSTQuery() || versionAsOf.isEmpty || versionAsOf == response.version,
      s"The returned table version ${response.version.get} does not match the requested " +
        s"versionAsOf ${versionAsOf.get} in getMetadata" + getDsQueryIdForLogging
    )

    if (response.respondedFormat == RESPONSE_FORMAT_DELTA) {
      return DeltaTableMetadata(
        response.version.get,
        lines = response.lines,
        respondedFormat = response.respondedFormat,
        isVersionlessCDF = getRespondedVersionlessCDF(response.capabilitiesMap)
      )
    }

    val protocol = JsonUtils.fromJson[SingleAction](response.lines(0)).protocol
    checkProtocol(protocol)
    val metadata = JsonUtils.fromJson[SingleAction](response.lines(1)).metaData
    DeltaTableMetadata(
      response.version.get,
      protocol,
      metadata,
      respondedFormat = response.respondedFormat,
      isVersionlessCDF = getRespondedVersionlessCDF(response.capabilitiesMap)
    )
  }

  private def checkProtocol(protocol: Protocol): Unit = {
    if (protocol.minReaderVersion > DeltaSharingProfile.CURRENT) {
      throw new IllegalArgumentException(s"The table requires a newer version" +
        s" ${protocol.minReaderVersion} to read. But the current release supports version " +
        s"is ${DeltaSharingProfile.CURRENT} and below. Please upgrade to a newer release." +
        getDsQueryIdForLogging)
    }
  }

  private def logFirstKLines(
      lines: Seq[String],
      methodName: String,
      linesToLog: Int,
      targetUrl: String
  ): Unit = {
    val firstKLines = lines
      .take(linesToLog)
      .zipWithIndex
      .map {
        case (line, index) => s"Line ${index + 1}: $line"
      }
      .mkString("\n")
    logError(
      s"[$methodName] Unexpected line format or count. " +
      s"Showing up to first $linesToLog lines:\n$firstKLines" +
      s" targetUrl $targetUrl" + getDsQueryIdForLogging
    )
  }

  override def getFiles(
      table: Table,
      predicates: Seq[String],
      limit: Option[Long],
      versionAsOf: Option[Long],
      timestampAsOf: Option[String],
      jsonPredicateHints: Option[String],
      refreshToken: Option[String],
      fileIdHash: Option[String]): DeltaTableFiles = {
    // Retrieve refresh token when querying the latest snapshot.
    val includeRefreshToken = versionAsOf.isEmpty && timestampAsOf.isEmpty
    val encodedShareName = URLEncoder.encode(table.share, "UTF-8")
    val encodedSchemaName = URLEncoder.encode(table.schema, "UTF-8")
    val encodedTableName = URLEncoder.encode(table.name, "UTF-8")
    val target = getTargetUrl(
      s"/shares/$encodedShareName/schemas/$encodedSchemaName/tables/$encodedTableName/query")

    val idempotency_key = if (enableAsyncQuery) {
      Some(UUID.randomUUID().toString)
    } else {
      None
    }

    val request: QueryTableRequest = QueryTableRequest(
      predicateHints = predicates,
      limitHint = limit,
      version = versionAsOf,
      timestamp = timestampAsOf,
      startingVersion = None,
      endingVersion = None,
      jsonPredicateHints = jsonPredicateHints,
      maxFiles = None,
      pageToken = None,
      includeRefreshToken = Some(includeRefreshToken),
      refreshToken = refreshToken,
      idempotency_key = idempotency_key
    )
    val startTime = System.currentTimeMillis()
    val updatedRequest = if (queryTablePaginationEnabled) {
        request.copy(
          maxFiles = Some(maxFilesPerReq))
      } else {
        request
      }

    val (version, respondedFormat, lines, refreshTokenOpt, responseFileIdHash) =
      getFilesByPage(table, target, updatedRequest, fileIdHash)

    verifyFileIdHashResponse(
      fileIdHash,
      responseFileIdHash,
      s"getFiles(versionAsOf-$versionAsOf, timestampAsOf-$timestampAsOf)"
    )
    checkRespondedFormat(
      respondedFormat,
      rpc = s"getFiles(versionAsOf-$versionAsOf, timestampAsOf-$timestampAsOf)",
      table = getFullTableName(table)
    )

    logInfo(
      s"Fetched files for table ${getFullTableName(table)}, predicate $predicates, limit $limit, " +
      s"versionAsOf $versionAsOf, timestampAsOf $timestampAsOf, " +
      s"jsonPredicateHints $jsonPredicateHints, refreshToken $refreshToken, " +
      s"idempotency_key $idempotency_key\n" +
      s"Response: version $version, respondedFormat $respondedFormat, lines ${lines.size}, " +
      s"refreshTokenOpt $refreshTokenOpt, " +
      s"time cost ${(System.currentTimeMillis() - startTime) / 1000.0}s." + getDsQueryIdForLogging
    )

    // Validate that the response version matches the requested version for MST queries
    require(
      !profileProvider.isMSTQuery() || versionAsOf.isEmpty || versionAsOf.get == version,
      s"The returned table version $version does not match the requested versionAsOf " +
        s"${versionAsOf.get} in getFiles" + getDsQueryIdForLogging
    )

    if (respondedFormat == RESPONSE_FORMAT_DELTA) {
      return DeltaTableFiles(
        version,
        lines = lines,
        refreshToken = refreshTokenOpt,
        respondedFormat = respondedFormat
      )
    }
    require(versionAsOf.isEmpty || versionAsOf.get == version)
    val protocol = JsonUtils.fromJson[SingleAction](lines(0)).protocol
    checkProtocol(protocol)
    val metadata = JsonUtils.fromJson[SingleAction](lines(1)).metaData
    val files = ArrayBuffer[AddFile]()
    lines.drop(2).foreach { line =>
      val action = JsonUtils.fromJson[SingleAction](line)
      if (action.file != null) {
        files.append(action.file)
      } else {
        logFirstKLines(
          lines,
          s"getFiles(versionAsOf-$versionAsOf, timestampAsOf-$timestampAsOf)",
          10,
          target
        )
        throw new IllegalStateException(
          s"Expecting file actions but got ${line}. " +
            s"targetUrl $target" + getDsQueryIdForLogging)
      }
    }
    DeltaTableFiles(
      version,
      protocol,
      metadata,
      files.toSeq,
      refreshToken = refreshTokenOpt,
      respondedFormat = respondedFormat
    )
  }

  override def getFiles(
      table: Table,
      startingVersion: Long,
      endingVersion: Option[Long],
      fileIdHash: Option[String],
      includeHistoricalProtocol: Boolean = false): DeltaTableFiles = {
    val start = System.currentTimeMillis()
    val encodedShareName = URLEncoder.encode(table.share, "UTF-8")
    val encodedSchemaName = URLEncoder.encode(table.schema, "UTF-8")
    val encodedTableName = URLEncoder.encode(table.name, "UTF-8")
    val target = getTargetUrl(
      s"/shares/$encodedShareName/schemas/$encodedSchemaName/tables/$encodedTableName/query")
    // `includeHistoricalProtocol` only affects delta-format responses; parquet responses
    // return the same single Protocol regardless of the flag, so only set the request body
    // field when the client is configured to accept delta responses. Otherwise leave it as
    // `None` so the serialized POST body is byte-identical to today's parquet-only request.
    val sendIncludeHistoricalProtocol =
      includeHistoricalProtocol && responseFormatSet.contains(RESPONSE_FORMAT_DELTA)
    val request: QueryTableRequest = QueryTableRequest(
      predicateHints = Nil,
      limitHint = None,
      version = None,
      timestamp = None,
      startingVersion = Some(startingVersion),
      endingVersion = endingVersion,
      jsonPredicateHints = None,
      maxFiles = None,
      pageToken = None,
      includeRefreshToken = None,
      refreshToken = None,
      idempotency_key = None,
      includeHistoricalProtocol = if (sendIncludeHistoricalProtocol) Some(true) else None
    )

    val (version, respondedFormat, lines, responseFileIdHash) = if (queryTablePaginationEnabled) {
      logInfo(
        s"Making paginated queryTable from $startingVersion to $endingVersion for table " +
          getFullTableName(table) + s" with maxFiles=$maxFilesPerReq, " +
          getDsQueryIdForLogging
      )
      val (version, respondedFormat, lines, _, respFileIdHash) =
        getFilesByPage(table, target, request, fileIdHash)
      logInfo(s"Took ${System.currentTimeMillis() - start} ms to query ${lines.size} files for " +
        "table " + getFullTableName(table) + s" with [$startingVersion, $endingVersion]," +
        getDsQueryIdForLogging
      )
      (version, respondedFormat, lines, respFileIdHash)
    } else {
      val response = getNDJsonPost(
        target = target,
        data = request,
        setIncludeEndStreamAction = endStreamActionEnabled,
        requestFileIdHash = fileIdHash
      )
      val (filteredLines, _) = maybeExtractEndStreamAction(response.lines)
      logInfo(s"Took ${System.currentTimeMillis() - start} ms to query ${filteredLines.size} " +
        s"files for table " + getFullTableName(table) +
        s" with [$startingVersion, $endingVersion]," + getDsQueryIdForLogging
      )
      (response.version.get, response.respondedFormat, filteredLines, response.fileIdHash)
    }

    verifyFileIdHashResponse(
      fileIdHash,
      responseFileIdHash,
      s"getFiles(startingVersion:$startingVersion, endingVersion:$endingVersion)"
    )
    checkRespondedFormat(
      respondedFormat,
      rpc = s"getFiles(startingVersion:$startingVersion, endingVersion:$endingVersion)",
      table = getFullTableName(table)
    )

    if (respondedFormat == RESPONSE_FORMAT_DELTA) {
      return DeltaTableFiles(version, lines = lines, respondedFormat = respondedFormat)
    }
    val protocol = JsonUtils.fromJson[SingleAction](lines(0)).protocol
    checkProtocol(protocol)
    val metadata = JsonUtils.fromJson[SingleAction](lines(1)).metaData
    val addFiles = ArrayBuffer[AddFileForCDF]()
    val removeFiles = ArrayBuffer[RemoveFile]()
    val additionalMetadatas = ArrayBuffer[Metadata]()
    lines.drop(2).foreach { line =>
      val action = JsonUtils.fromJson[SingleAction](line).unwrap
      action match {
        case a: AddFileForCDF => addFiles.append(a)
        case r: RemoveFile => removeFiles.append(r)
        case m: Metadata => additionalMetadatas.append(m)
        case _ =>
          logFirstKLines(
            lines,
            s"getFiles(startingVersion:$startingVersion, endingVersion:$endingVersion)",
            10,
            target
          )
          throw new IllegalStateException(
            s"Expecting add, remove, or metadata actions but got ${line}. " +
              s"targetUrl $target" + getDsQueryIdForLogging)
      }
    }
    DeltaTableFiles(
      version,
      protocol,
      metadata,
      addFiles = addFiles.toSeq,
      removeFiles = removeFiles.toSeq,
      additionalMetadatas = additionalMetadatas.toSeq,
      respondedFormat = respondedFormat
    )
  }

  // Send paginated queryTable requests. Loop internally to fetch and concatenate all pages,
  // then return (version, respondedFormat, actions, refreshToken, responseFileIdHash) tuple.
  private def getFilesByPage(
      table: Table,
      targetUrl: String,
      request: QueryTableRequest,
      fileIdHash: Option[String] = None)
      : (Long, String, Seq[String], Option[String], Option[String]) = {
    val allLines = ArrayBuffer[String]()
    var numPages = 1

    val (version, respondedFormat, lines, queryIdOpt, responseFileIdHash) = if (enableAsyncQuery) {
      getNDJsonWithAsync(table, targetUrl, request, fileIdHash)
    } else {
      val response = getNDJsonPost(
        target = targetUrl,
        data = request,
        setIncludeEndStreamAction = endStreamActionEnabled,
        requestFileIdHash = fileIdHash
      )
      (response.version.get, response.respondedFormat, response.lines, None, response.fileIdHash)
    }

    var (filteredLines, endStreamAction) = maybeExtractEndStreamAction(lines)
    if (endStreamAction.isEmpty) {
      logWarning(
        s"EndStreamAction is not returned in the paginated response" + getDsQueryIdForLogging
      )
    }

    val protocol = filteredLines(0)
    val metadata = filteredLines(1)
    // Extract refresh token if available
    val refreshToken = endStreamAction.flatMap { e =>
      Option(e.refreshToken).flatMap { token =>
        if (token.isEmpty) None else Some(token)
      }
    }
    val minUrlExpirationTimestamp = endStreamAction.flatMap { e =>
      Option(e.minUrlExpirationTimestamp)
    }
    allLines.appendAll(filteredLines)

    // Fetch subsequent pages and concatenate all pages
    while (endStreamAction.isDefined &&
      endStreamAction.get.nextPageToken != null &&
      endStreamAction.get.nextPageToken.nonEmpty) {
      numPages += 1

      val (pagingRequest, nextPageUrl) = if (queryIdOpt.isDefined) {
        (
          GetQueryTableInfoRequest(
            queryId = queryIdOpt.get,
            maxFiles = Some(maxFilesPerReq),
            pageToken = Some(endStreamAction.get.nextPageToken)),
          getQueryInfoTargetUrl(table, queryIdOpt.get)
        )
      } else {
        (
          request.clone(
            maxFiles = Some(maxFilesPerReq),
            pageToken = Some(endStreamAction.get.nextPageToken)),
          targetUrl
        )
      }

      val res = fetchNextPageFiles(
        targetUrl = nextPageUrl,
        requestBody = Some(pagingRequest),
        expectedVersion = Some(version),
        expectedRespondedFormat = respondedFormat,
        expectedProtocol = protocol,
        expectedMetadata = metadata,
        pageNumber = numPages,
        // Do not set EndStreamAction for async queries yet, and set it for sync queries.
        setIncludeEndStreamAction = !enableAsyncQuery,
        requestFileIdHash = fileIdHash
      )
      allLines.appendAll(res._1)
      endStreamAction = res._2
      if (endStreamAction.isEmpty) {
        logWarning(
          s"EndStreamAction is not returned in the paginated response" + getDsQueryIdForLogging
        )
      }
      // Throw an error if the first page is expiring before we get all pages
      if (minUrlExpirationTimestamp.exists(_ <= System.currentTimeMillis())) {
        throw new IllegalStateException(
          "Unable to fetch all pages before minimum url expiration." + getDsQueryIdForLogging
        )
      }
    }

    (version, respondedFormat, allLines.toSeq, refreshToken, responseFileIdHash)
  }

  override def getCDFFiles(
      table: Table,
      cdfOptions: Map[String, String],
      includeHistoricalMetadata: Boolean,
      fileIdHash: Option[String],
      includeHistoricalProtocol: Boolean = false): DeltaTableFiles = {
    val start = System.currentTimeMillis()
    val encodedShare = URLEncoder.encode(table.share, "UTF-8")
    val encodedSchema = URLEncoder.encode(table.schema, "UTF-8")
    val encodedTable = URLEncoder.encode(table.name, "UTF-8")
    val encodedParams = getEncodedCDFParams(
      cdfOptions, includeHistoricalMetadata, includeHistoricalProtocol)

    val target = getTargetUrl(
      s"/shares/$encodedShare/schemas/$encodedSchema/tables/$encodedTable/changes?$encodedParams")
    val (
      versionOpt,
      respondedFormat,
      lines,
      isVersionlessCDF,
      responseFileIdHash) =
      if (queryTablePaginationEnabled) {
        logInfo(
          s"Making paginated queryTableChanges requests for table " +
            getFullTableName(table) + s" with maxFiles=$maxFilesPerReq," +
            getDsQueryIdForLogging
        )
        getCDFFilesByPage(target, fileIdHash)
      } else {
        val response = getNDJson(
          target,
          requireVersion = false,
          setIncludeEndStreamAction = endStreamActionEnabled,
          requestFileIdHash = fileIdHash,
          setVersionlessCDF = true
        )
        val (filteredLines, _) = maybeExtractEndStreamAction(response.lines)
        logInfo(s"Took ${System.currentTimeMillis() - start} ms to query ${filteredLines.size} " +
          "files for table " + getFullTableName(table) + s" with CDF($cdfOptions)," +
          getDsQueryIdForLogging
        )
        (
          response.version,
          response.respondedFormat,
          filteredLines,
          getRespondedVersionlessCDF(response.capabilitiesMap),
          response.fileIdHash)
      }

    verifyFileIdHashResponse(
      fileIdHash,
      responseFileIdHash,
      s"getCDFFiles(cdfOptions:$cdfOptions)"
    )
    checkRespondedFormat(
      respondedFormat,
      rpc = s"getCDFFiles(cdfOptions:$cdfOptions)",
      table = getFullTableName(table)
    )

    // A CDF response carries either a table version or the versionless capability.
    if (isVersionlessCDF && versionOpt.isDefined) {
      throw new IllegalStateException(
        "View CDF response must not include Delta-Table-Version in the header" +
          getDsQueryIdForLogging)
    }
    if (!isVersionlessCDF && versionOpt.isEmpty) {
      throw new IllegalStateException(
        "Cannot find Delta-Table-Version or versionlesscdf=true in the response header" +
          getDsQueryIdForLogging)
    }
    val version = versionOpt.getOrElse(0L)
    if (respondedFormat == RESPONSE_FORMAT_DELTA) {
      return DeltaTableFiles(
        version,
        lines = lines,
        respondedFormat = respondedFormat,
        isVersionlessCDF = isVersionlessCDF)
    }

    val protocol = JsonUtils.fromJson[SingleAction](lines(0)).protocol
    checkProtocol(protocol)
    val metadata = JsonUtils.fromJson[SingleAction](lines(1)).metaData

    val versionlessCDFFiles = ArrayBuffer[AddFile]()
    val addFiles = ArrayBuffer[AddFileForCDF]()
    val cdfFiles = ArrayBuffer[AddCDCFile]()
    val removeFiles = ArrayBuffer[RemoveFile]()
    val additionalMetadatas = ArrayBuffer[Metadata]()
    lines.drop(2).foreach { line =>
      JsonUtils.fromJson[SingleAction](line).unwrap match {
        case f: AddFile if isVersionlessCDF => versionlessCDFFiles.append(f)
        case c: AddCDCFile if !isVersionlessCDF => cdfFiles.append(c)
        case a: AddFileForCDF if !isVersionlessCDF => addFiles.append(a)
        case r: RemoveFile if !isVersionlessCDF => removeFiles.append(r)
        case m: Metadata if !isVersionlessCDF => additionalMetadatas.append(m)
        case _ =>
          logFirstKLines(
            lines,
            s"getCDFFiles(cdfOptions:$cdfOptions, isVersionlessCDF:$isVersionlessCDF)",
            10,
            target)
          val expectedActions = if (isVersionlessCDF) {
            "file actions after the initial protocol and metadata"
          } else {
            "cdf, add, remove, or metadata actions"
          }
          throw new IllegalStateException(
            s"Expecting $expectedActions but got ${line}. isVersionlessCDF=$isVersionlessCDF, " +
              s"targetUrl $target" + getDsQueryIdForLogging)
      }
    }
    DeltaTableFiles(
      version,
      protocol,
      metadata,
      files = versionlessCDFFiles.toSeq,
      addFiles = addFiles.toSeq,
      cdfFiles = cdfFiles.toSeq,
      removeFiles = removeFiles.toSeq,
      additionalMetadatas = additionalMetadatas.toSeq,
      respondedFormat = respondedFormat,
      isVersionlessCDF = isVersionlessCDF
    )
  }

  // Send paginated queryTableChanges requests. Loop internally to fetch and concatenate all pages,
  // then return the version, format, actions, header metadata, and response file ID hash.
  private def getCDFFilesByPage(
      targetUrl: String,
      fileIdHash: Option[String] = None):
      (Option[Long], String, Seq[String], Boolean, Option[String]) = {
    val allLines = ArrayBuffer[String]()
    val start = System.currentTimeMillis()
    var numPages = 1

    // Fetch first page
    var updatedUrl = s"$targetUrl&maxFiles=$maxFilesPerReq"
    val response = getNDJson(
      updatedUrl,
      requireVersion = false,
      setIncludeEndStreamAction = endStreamActionEnabled,
      requestFileIdHash = fileIdHash,
      setVersionlessCDF = true
    )
    var (filteredLines, endStreamAction) = maybeExtractEndStreamAction(response.lines)
    if (endStreamAction.isEmpty) {
      logWarning(
        s"EndStreamAction is not returned in the paginated response" + getDsQueryIdForLogging
      )
    }
    val protocol = filteredLines(0)
    val metadata = filteredLines(1)
    val minUrlExpirationTimestamp = endStreamAction.flatMap { e =>
      Option(e.minUrlExpirationTimestamp)
    }
    allLines.appendAll(filteredLines)

    // Fetch subsequent pages and concatenate all pages
    while (endStreamAction.isDefined &&
      endStreamAction.get.nextPageToken != null &&
      endStreamAction.get.nextPageToken.nonEmpty) {
      numPages += 1
      updatedUrl =
        s"$targetUrl&maxFiles=$maxFilesPerReq&pageToken=${endStreamAction.get.nextPageToken}"
      val res = fetchNextPageFiles(
        targetUrl = updatedUrl,
        requestBody = None,
        expectedVersion = response.version,
        expectedRespondedFormat = response.respondedFormat,
        expectedProtocol = protocol,
        expectedMetadata = metadata,
        pageNumber = numPages,
        setIncludeEndStreamAction = endStreamActionEnabled,
        requestFileIdHash = fileIdHash,
        expectedIsVersionlessCDF = getRespondedVersionlessCDF(response.capabilitiesMap),
        setVersionlessCDF = true
      )
      allLines.appendAll(res._1)
      endStreamAction = res._2
      if (endStreamAction.isEmpty) {
        logWarning(
          s"EndStreamAction is not returned in the paginated response" + getDsQueryIdForLogging
        )
      }
      // Throw an error if the first page is expiring before we get all pages
      if (minUrlExpirationTimestamp.exists(_ <= System.currentTimeMillis())) {
        throw new IllegalStateException(
          "Unable to fetch all pages before minimum url expiration," + getDsQueryIdForLogging
        )
      }
    }

    logInfo(
      s"Took ${System.currentTimeMillis() - start} ms to query $numPages pages " +
      s"of ${allLines.size} files," + getDsQueryIdForLogging
    )
    (
      response.version,
      response.respondedFormat,
      allLines.toSeq,
      getRespondedVersionlessCDF(response.capabilitiesMap),
      response.fileIdHash)
  }

  // Send next page query request. Validate the response and return next page files
  // (as original json string) with EndStreamAction. EndStreamAction might be null
  // if it's not returned in the response.
  // scalastyle:off argcount
  private def fetchNextPageFiles(
      targetUrl: String,
      requestBody: Option[NextPageRequest],
      expectedVersion: Option[Long],
      expectedRespondedFormat: String,
      expectedProtocol: String,
      expectedMetadata: String,
      pageNumber: Int,
      setIncludeEndStreamAction: Boolean,
      requestFileIdHash: Option[String] = None,
      expectedIsVersionlessCDF: Boolean = false,
      setVersionlessCDF: Boolean = false): (Seq[String], Option[EndStreamAction]) = {
    // scalastyle:on argcount
    val start = System.currentTimeMillis()
    val response = if (requestBody.isDefined) {
      getNDJsonPost(
        target = targetUrl,
        data = requestBody.get,
        setIncludeEndStreamAction = setIncludeEndStreamAction,
        requestFileIdHash = requestFileIdHash
      )
    } else {
      getNDJson(
        target = targetUrl,
        requireVersion = false,
        setIncludeEndStreamAction = setIncludeEndStreamAction,
        requestFileIdHash = requestFileIdHash,
        setVersionlessCDF = setVersionlessCDF
      )
    }
    logInfo(s"Took ${System.currentTimeMillis() - start} to fetch ${pageNumber}th page " +
      s"of ${response.lines.size} lines," + getDsQueryIdForLogging)

    // Validate that version/format/protocol/metadata in the response don't change across pages
    if (response.version != expectedVersion ||
      getRespondedVersionlessCDF(response.capabilitiesMap) != expectedIsVersionlessCDF ||
      response.respondedFormat != expectedRespondedFormat ||
      response.lines.size < 2 ||
      response.lines(0) != expectedProtocol ||
      response.lines(1) != expectedMetadata) {
      val errorMsg = s"""
        |Received inconsistent version/format/protocol/metadata across pages.
        |Expected: version $expectedVersion, $expectedRespondedFormat,
        |$expectedProtocol, $expectedMetadata.
        |Actual: version ${response.version},
        |${response.respondedFormat}, ${response.lines},$getDsQueryIdForLogging""".stripMargin
      logError(s"Error while fetching next page files at url $targetUrl " +
        s"with body(${JsonUtils.toJson(requestBody.orNull)}: $errorMsg)")
      throw new IllegalStateException(errorMsg)
    }

    // Drop protocol + metadata, then extract endStreamAction if there's any
    maybeExtractEndStreamAction(response.lines.drop(2))
  }

  // Check the last line and extract EndStreamAction if there is one.
  private def maybeExtractEndStreamAction(
      lines: Seq[String]): (Seq[String], Option[EndStreamAction]) = {
    val endStreamAction = JsonUtils.fromJson[SingleAction](lines.last).endStreamAction
    if (endStreamAction == null) {
      (lines, None)
    } else {
      (lines.init, Some(endStreamAction))
    }
  }

  // Get encoded parameters for getMetadata rpc, "version=3" or "timestamp=2023-01-01T00:00:00Z".
  private def getEncodedMetadataParams(
      versionAsOf: Option[Long], timestampAsOf: Option[String]): String = {
    val paramMap = versionAsOf.map("version" -> _.toString).toMap ++
      timestampAsOf.map("timestamp" -> _).toMap
    val params = paramMap.map {
      case (key, value) => s"$key=${URLEncoder.encode(value)}"
    }.mkString("&")
    if (params.nonEmpty) {
      "?" + params
    } else {
      ""
    }
  }

  private def getEncodedCDFParams(
      cdfOptions: Map[String, String],
      includeHistoricalMetadata: Boolean,
      includeHistoricalProtocol: Boolean = false): String = {
    // `includeHistoricalProtocol` only affects delta-format responses; parquet responses
    // return the same single Protocol regardless of the flag, so only forward it when the
    // client is configured to accept delta responses.
    val sendIncludeHistoricalProtocol =
      includeHistoricalProtocol && responseFormatSet.contains(RESPONSE_FORMAT_DELTA)
    val paramMap = cdfOptions ++
      (if (includeHistoricalMetadata) Map("includeHistoricalMetadata" -> "true") else Map.empty) ++
      (if (sendIncludeHistoricalProtocol) {
        Map("includeHistoricalProtocol" -> "true")
      } else {
        Map.empty
      })
    paramMap.map {
      case (cdfKey, cdfValue) => s"$cdfKey=${URLEncoder.encode(cdfValue)}"
    }.mkString("&")
  }

  private[sharing] def getNDJson(
      target: String,
      requireVersion: Boolean,
      setIncludeEndStreamAction: Boolean,
      requestFileIdHash: Option[String] = None,
      setVersionlessCDF: Boolean = false): ParsedDeltaSharingResponse = {
    val (version, capabilitiesMap, lines, fileIdHash) = getResponse(
      new HttpGet(target),
      setIncludeEndStreamAction = setIncludeEndStreamAction,
      requestFileIdHash = requestFileIdHash,
      setVersionlessCDF = setVersionlessCDF
    )

    if (requireVersion && version.isEmpty) {
      throw new IllegalStateException(s"Cannot find " +
        s"${RESPONSE_TABLE_VERSION_HEADER_KEY} in the header" + getDsQueryIdForLogging)
    }
    ParsedDeltaSharingResponse(
      version = version,
      respondedFormat = getRespondedFormat(capabilitiesMap),
      lines = lines,
      capabilitiesMap = capabilitiesMap,
      fileIdHash = fileIdHash
    )
  }

  private def getQueryInfoTargetUrl(table: Table, queryId: String) = {
    val shareName = URLEncoder.encode(table.share, "UTF-8")
    val schemaName = URLEncoder.encode(table.schema, "UTF-8")
    val tableName = URLEncoder.encode(table.name, "UTF-8")
    val encodedQueryId = URLEncoder.encode(queryId, "UTF-8")
    val target = getTargetUrl(
      s"/shares/$shareName/schemas/$schemaName/tables/$tableName/queries/$encodedQueryId")
    target
  }

  private def getTableQueryInfo(
      table: Table,
      queryId: String,
      maxFiles: Option[Int],
      pageToken: Option[String]): (Long, String, Seq[String]) = {
    val target: String = getQueryInfoTargetUrl(table, queryId)
    val request: GetQueryTableInfoRequest = GetQueryTableInfoRequest(
      queryId = queryId,
      maxFiles = maxFiles,
      pageToken = pageToken)

    val response = getNDJsonPost(
      target = target,
      data = request,
      setIncludeEndStreamAction = false,
      requestFileIdHash = None
    )
    (response.version.get, response.respondedFormat, response.lines)
  }

  /*
  * Check if the query is still pending. The first line of the response will
  * be a query status object if the query is still pending.
  * The method return (queryResultLines, queryId, queryPending) tuple. If the queryPending
  * is false it means the query is finished and the queryResultLines contains the result.
   */
  private def checkQueryPending(lines: Seq[String]): (Seq[String], Option[String], Boolean) = {
    val queryStatus = JsonUtils.fromJson[SingleAction](lines(0)).queryStatus

    if (queryStatus == null) {
      (lines, None, false)
    } else {
      if (queryStatus.queryId == null) {
        throw new IllegalStateException(
          "QueryId is not returned in the first line of the response." + lines(0))
      }

      (lines.drop(1), Some(queryStatus.queryId), true)
    }
  }

  /*
  * Get NDJson data with async query.
  * This method is used when we get the result of table query
  * If the query is async mode and still running, this method
  * will keep polling the query id until the query is finished.
  * and return the result back.
  * If the query is in sync mode it will return the query result
  * directly.
   */
  private def getNDJsonWithAsync(
      table: Table,
      target: String,
      request: QueryTableRequest,
      fileIdHash: Option[String] = None)
      : (Long, String, Seq[String], Option[String], Option[String]) = {
    // Initial query to get NDJson data
    val response = getNDJsonPost(
      target = target,
      data = request,
      setIncludeEndStreamAction = false,
      requestFileIdHash = fileIdHash
    )

    // Check if the query is still pending
    var (lines, queryIdOpt, queryPending) = checkQueryPending(response.lines)

    var version = response.version.get
    var respondedFormat = response.respondedFormat
    val responseFileIdHash = response.fileIdHash

    val startTime = System.currentTimeMillis()
    // Loop while the query is pending
    while (queryPending) {
      if (System.currentTimeMillis() - startTime > asyncQueryMaxDuration) {
        throw new IllegalStateException("Query is timed out after " +
          s"${asyncQueryMaxDuration} ms. Please try again later.")
      }

      val queryId = queryIdOpt.get
      logInfo(s"Query is still pending. Polling queryId: ${queryId}")
      Thread.sleep(asyncQueryPollIntervalMillis)

      val (currentVersion, currentRespondedFormat, currentLines)
        = getTableQueryInfo(table, queryId, request.maxFiles, request.pageToken)
      val (newLines, returnedQueryId, newQueryPending) = checkQueryPending(currentLines)

      if(newQueryPending && returnedQueryId.get != queryId) {
        throw new IllegalStateException("QueryId is not consistent in the response. " +
          s"Expected: $queryId, Actual: ${returnedQueryId.get}")
      }

      version = currentVersion
      respondedFormat = currentRespondedFormat
      lines = newLines
      queryPending = newQueryPending
    }

    (version, respondedFormat, lines, queryIdOpt, responseFileIdHash)
  }

  private[sharing] def getNDJsonPost[T: Manifest](
      target: String,
      data: T,
      setIncludeEndStreamAction: Boolean,
      requestFileIdHash: Option[String] = None): ParsedDeltaSharingResponse = {
    val httpPost = new HttpPost(target)
    val json = JsonUtils.toJson(data)
    httpPost.setHeader("Content-type", "application/json")
    httpPost.setEntity(new StringEntity(json, UTF_8))
    val (version, capabilitiesMap, lines, fileIdHash) = getResponse(
      httpPost,
      setIncludeEndStreamAction = setIncludeEndStreamAction,
      requestFileIdHash = requestFileIdHash
    )

    ParsedDeltaSharingResponse(
      version = Some(version.getOrElse {
        throw new IllegalStateException(
          "Cannot find Delta-Table-Version in the header" + getDsQueryIdForLogging
        )
      }),
      respondedFormat = getRespondedFormat(capabilitiesMap),
      lines = lines,
      capabilitiesMap = capabilitiesMap,
      fileIdHash = fileIdHash
    )
  }

  override def generateTemporaryTableCredential(
      table: Table,
      location: Option[String] = None): TemporaryCredentials = {
    val encodedShareName = URLEncoder.encode(table.share, "UTF-8")
    val encodedSchemaName = URLEncoder.encode(table.schema, "UTF-8")
    val encodedTableName = URLEncoder.encode(table.name, "UTF-8")

    val target =
      getTargetUrl(s"/shares/$encodedShareName/schemas/$encodedSchemaName/tables/" +
        s"$encodedTableName/temporary-table-credentials")

    val httpPost = new HttpPost(target)
    if (location.isDefined) {
      val json = JsonUtils.toJson(Map("location" -> location.get))
      httpPost.setEntity(new StringEntity(json, UTF_8))
      httpPost.setHeader("Content-type", "application/json")
    }
    val (_, _, response, _) = getResponse(
      httpPost,
      allowNoContent = false,
      fetchAsOneString = true,
      setIncludeEndStreamAction = false
    )

    if (response.size != 1) {
      throw new IllegalStateException(
        s"Unexpected response for target:$target, response=$response" + getDsQueryIdForLogging
      )
    }

    val tempCredentials = JsonUtils.fromJson[TemporaryCredentials](response(0))

    // Validate that at least one credential type is set
    if (tempCredentials.credentials == null) {
      throw new IllegalStateException(
        s"Credentials object is null in response for target:$target" + getDsQueryIdForLogging
      )
    }

    val credentials = tempCredentials.credentials
    val hasAwsCredentials = credentials.awsTempCredentials != null
    val hasAzureCredentials = credentials.azureUserDelegationSas != null
    val hasGcpCredentials = credentials.gcpOauthToken != null

    if (!hasAwsCredentials && !hasAzureCredentials && !hasGcpCredentials) {
      throw new IllegalStateException(
        s"No valid credentials found in response. At least one of " +
        s"awsTempCredentials, azureUserDelegationSas, or gcpOauthToken must be set. " +
        s"Response: $response" + getDsQueryIdForLogging
      )
    }

    tempCredentials
  }

  private def getRespondedFormat(capabilitiesMap: Map[String, String]): String = {
    capabilitiesMap.get(RESPONSE_FORMAT).getOrElse(RESPONSE_FORMAT_PARQUET)
  }

  private def getRespondedVersionlessCDF(capabilitiesMap: Map[String, String]): Boolean = {
    capabilitiesMap.get(VERSIONLESS_CDF).contains("true")
  }

  private def parseDeltaSharingCapabilities(capabilities: Option[String]): Map[String, String] = {
    if (capabilities.isEmpty) {
      return Map.empty[String, String]
    }
    capabilities.get.toLowerCase().split(DELTA_SHARING_CAPABILITIES_DELIMITER)
      .map(_.split("="))
      .filter(_.size == 2)
      .map { splits =>
        (splits(0), splits(1))
      }.toMap
  }

  private def getJson[R: Manifest](target: String): R = {
    val (_, _, response, _) = getResponse(
      new HttpGet(target),
      allowNoContent = false,
      fetchAsOneString = true,
      setIncludeEndStreamAction = false
    )
    if (response.size != 1) {
      throw new IllegalStateException(
        s"Unexpected response for target:$target, response=$response" + getDsQueryIdForLogging
      )
    }
    JsonUtils.fromJson[R](response(0))
  }

  private def getHttpHost(endpoint: String): HttpHost = {
    val url = new URL(endpoint)
    val protocol = url.getProtocol
    val port = if (url.getPort == -1) {
      if (protocol == "https") 443 else 80
    } else {
      url.getPort
    }
    new HttpHost(url.getHost, port, protocol)
  }

  private def tokenExpired(): Boolean = {
    authCredentialProvider.isExpired()
  }

  private[client] def prepareHeaders(
      httpRequest: HttpRequestBase,
      setIncludeEndStreamAction: Boolean,
      requestFileIdHash: Option[String] = None,
      setVersionlessCDF: Boolean = false): HttpRequestBase = {
    val fileIdHashEntry = requestFileIdHash.map { v =>
      val value = v.toLowerCase(Locale.ROOT)
      if (!FILEIDHASH_VALID_VALUES.contains(value)) {
        throw new IllegalArgumentException(
          s"fileidhash must be one of ${FILEIDHASH_VALID_VALUES.mkString(", ")}," +
          s" got: $v")
      }
      FILEIDHASH_HEADER -> value
    }
    val customeHeaders = profileProvider.getCustomHeaders
    if (customeHeaders.contains(HttpHeaders.AUTHORIZATION)
      || customeHeaders.contains(HttpHeaders.USER_AGENT)) {
      throw new IllegalArgumentException(
        s"HTTP header ${HttpHeaders.AUTHORIZATION} and ${HttpHeaders.USER_AGENT} cannot be"
          + "overriden."
      )
    }
    val headers = Map(
      HttpHeaders.USER_AGENT -> getUserAgent(),
      DELTA_SHARING_CAPABILITIES_HEADER -> constructDeltaSharingCapabilities(
        setIncludeEndStreamAction,
        setVersionlessCDF
      )
    ) ++ customeHeaders ++ fileIdHashEntry.toIterable
    headers.foreach(header => httpRequest.setHeader(header._1, header._2))
    authCredentialProvider.addAuthHeader(httpRequest)

    httpRequest
  }

  /**
   * Verifies that when the client sent a fileidhash header, the server returned the same
   * header and value. Fails if client sent fileidhash but response value is missing or different.
   * Comparison is case-insensitive (client sends normalized lowercase; server echoes it).
   */
  private def verifyFileIdHashResponse(
      requestFileIdHash: Option[String],
      responseFileIdHash: Option[String],
      rpc: String): Unit = {
    if (skipFileIdHashVerification) return
    if (requestFileIdHash.isDefined) {
      val expected = requestFileIdHash.get.toLowerCase(Locale.ROOT)
      if (responseFileIdHash.isEmpty) {
        throw new IllegalStateException(
          s"Client sent $FILEIDHASH_HEADER=$expected but server did not return " +
          s"$FILEIDHASH_HEADER in response for $rpc" + getDsQueryIdForLogging)
      }
      val actual = responseFileIdHash.get.toLowerCase(Locale.ROOT)
      if (actual != expected) {
        throw new IllegalStateException(
          s"Server returned $FILEIDHASH_HEADER=${responseFileIdHash.get} but client sent " +
          s"$FILEIDHASH_HEADER=${requestFileIdHash.get} for $rpc" + getDsQueryIdForLogging)
      }
    }
  }

  /**
   * Send the http request and return the table version in the header if any, and the response
   * content.
   *
   * The response can be:
   *   - empty if allowNoContent is true.
   *   - single string, if fetchAsOneString is true.
   *   - multi-line response (typically, one per action). This is the default.
   */
  private[client] def getResponse(
      httpRequest: HttpRequestBase,
      allowNoContent: Boolean = false,
      fetchAsOneString: Boolean = false,
      setIncludeEndStreamAction: Boolean = false,
      requestFileIdHash: Option[String] = None,
      setVersionlessCDF: Boolean = false
  ): (Option[Long], Map[String, String], Seq[String], Option[String]) = {
    // Reset dsQueryId before calling RetryUtils, and before prepareHeaders.
    dsQueryId = Some(UUID.randomUUID().toString().split('-').head)
    try {
      getResponseWithRetries(
        httpRequest,
        allowNoContent,
        fetchAsOneString,
        setIncludeEndStreamAction,
        requestFileIdHash,
        setVersionlessCDF)
    } catch {
      // A failure to establish the outbound connection to the sharing server (e.g. local
      // ephemeral-port exhaustion, connection refused, or unresolvable host) surfaces here as a
      // raw low-level exception after retries are exhausted. Rethrow it with a legible, actionable
      // message so callers see a clear network error rather than an opaque internal error.
      case e: java.io.IOException if isConnectionEstablishmentError(e) =>
        val endpoint = profileProvider.getProfile.endpoint
        throw new DeltaSharingConnectionException(
          s"Could not connect to the Delta Sharing server endpoint $endpoint" +
            s"$getDsQueryIdForLogging Please check your network egress/connectivity and that the " +
            s"endpoint is reachable. Underlying error: ${e.getMessage}",
          e)
    }
  }

  // Whether the throwable represents a failure to establish the outbound connection to the sharing
  // server (as opposed to a failure that occurred after a connection/response was obtained).
  private def isConnectionEstablishmentError(t: Throwable): Boolean = t match {
    case _: java.net.BindException | _: java.net.ConnectException |
        _: java.net.UnknownHostException | _: java.net.NoRouteToHostException => true
    case _ => false
  }

  // Execute the http request against the sharing server. Extracted into its own method so tests
  // can inject connection-establishment failures without a live server.
  private[client] def executeHttpRequest(
      host: HttpHost,
      httpRequest: HttpRequestBase): org.apache.http.client.methods.CloseableHttpResponse = {
    client.execute(host, httpRequest, HttpClientContext.create())
  }

  private def getResponseWithRetries(
      httpRequest: HttpRequestBase,
      allowNoContent: Boolean,
      fetchAsOneString: Boolean,
      setIncludeEndStreamAction: Boolean,
      requestFileIdHash: Option[String],
      setVersionlessCDF: Boolean
  ): (Option[Long], Map[String, String], Seq[String], Option[String]) = {
    RetryUtils.runWithExponentialBackoff(numRetries, maxRetryDuration, retrySleepInterval) {
      val profile = profileProvider.getProfile
      val response = executeHttpRequest(
        getHttpHost(profile.endpoint),
        prepareHeaders(
          httpRequest, setIncludeEndStreamAction, requestFileIdHash, setVersionlessCDF)
      )
      try {
        val status = response.getStatusLine()
        val entity = response.getEntity()
        val lines = if (entity == null) {
          List("")
        } else {
          val input = entity.getContent()
          val lineBuffer = ListBuffer[String]()
          try {
            if (fetchAsOneString) {
              Seq(IOUtils.toString(input, UTF_8))
            } else {
              val reader = new BufferedReader(
                new InputStreamReader(new BoundedInputStream(input), UTF_8)
              )
              var line: Option[String] = None
              while ({
                line = Option(reader.readLine()); line.isDefined
              }) {
                lineBuffer += line.get
              }
              lineBuffer.toList
            }
          } catch {
            case e: org.apache.http.ConnectionClosedException =>
              // The response body was truncated: the server closed the connection before the full
              // response body was delivered. Log the tail we received for debugging.
              // takeRight(3) is safe even if the lineBuffer is empty or has fewer than 3 lines.
              val linesToLog = lineBuffer.takeRight(3).mkString("\n")
              logError("Connection closed before the full response body was delivered. " +
                "Last 3 lines:" + linesToLog)

              // The status line are received before the body is read, so the status may already
              // be non-OK when the body truncates. If so, fall through to the UnexpectedHttpStatus
              // handling below: it carries the status code and preserves retry semantics.
              // Only re-throw as a connection error when the status was OK.
              val statusCode = status.getStatusCode
              if (statusCode == HttpStatus.SC_OK ||
                (allowNoContent && statusCode == HttpStatus.SC_NO_CONTENT)) {
                val error = s"Request to delta sharing server failed$getDsQueryIdForLogging " +
                  s"due to ${e.getMessage}. This is likely caused by request timeout."
                throw new DeltaSharingConnectionException(error, e)
              }
              lineBuffer.toList
          } finally {
            input.close()
          }
        }

        val statusCode = status.getStatusCode
        if (!(statusCode == HttpStatus.SC_OK ||
          (allowNoContent && statusCode == HttpStatus.SC_NO_CONTENT))) {
          var additionalErrorInfo = ""
          if (statusCode == HttpStatus.SC_UNAUTHORIZED && tokenExpired()) {
            additionalErrorInfo = s"It may be caused by an expired token as it has expired " +
              s"at ${authCredentialProvider.getExpirationTime()}."
          }
          // Only show the last 100 lines in the error to keep it contained.
          val responseToShow = lines.drop(lines.size - 100).mkString("\n")
          throw new UnexpectedHttpStatus(
            s"HTTP request failed with status: $status" +
              Seq(getDsQueryIdForLogging, additionalErrorInfo, responseToShow).mkString(" "),
            statusCode)
        }
        val capabilities = Option(
          response.getFirstHeader(DELTA_SHARING_CAPABILITIES_HEADER)
        ).map(_.getValue)
        val capabilitiesMap = parseDeltaSharingCapabilities(capabilities)
        if (setIncludeEndStreamAction) {
          checkEndStreamAction(capabilities, capabilitiesMap, lines, getDsQueryIdForLogging)
        }
        val responseFileIdHash = Option(
          response.getFirstHeader(FILEIDHASH_HEADER)
        ).map(_.getValue)
        (
          Option(
            response.getFirstHeader(RESPONSE_TABLE_VERSION_HEADER_KEY)
          ).map(_.getValue.toLong),
          capabilitiesMap,
          lines,
          responseFileIdHash
        )
      } finally {
        response.close()
      }
    }
  }

  // Add SparkStructuredStreaming in the USER_AGENT header, in order for the delta sharing server
  // to recognize the request for streaming, and take corresponding actions.
  private def getUserAgent(): String = {
    val sparkAgent = if (forStreaming) {
      SPARK_STRUCTURED_STREAMING
    } else {
      "Delta-Sharing-Spark"
    }
    val parts = Seq(
      Some(s"$sparkAgent/$VERSION"),
      Some(sparkVersionString),
      Some(getQueryIdString),
      Option(callerOrg).filter(_.nonEmpty).map(o => s"callerOrg-$o"),
      Some(USER_AGENT)
    ).flatten
    parts.mkString(" ")
  }

  private def getQueryIdString: String = {
    s"QueryId-${dsQueryId.getOrElse("not_set")}"
  }

  // The value for delta-sharing-capabilities header, semicolon separated capabilities.
  // Each capability is in the format of "key=value1,value2", values are separated by comma.
  // Example: "capability1=value1;capability2=value3,value4,value5"
  private def constructDeltaSharingCapabilities(
      setIncludeEndStreamAction: Boolean,
      setVersionlessCDF: Boolean): String = {
    var capabilities = Seq[String](s"${RESPONSE_FORMAT}=$responseFormat")
    // Only Query Table Changes can return versionless CDF, so only those requests set
    // setVersionlessCDF. CDF on views does not support streaming.
    if (setVersionlessCDF && !forStreaming) {
      capabilities = capabilities :+ s"$VERSIONLESS_CDF=true"
    }
    if (responseFormatSet.contains(RESPONSE_FORMAT_DELTA) && readerFeatures.nonEmpty) {
      capabilities = capabilities :+ s"$READER_FEATURES=$readerFeatures"
    }

    if (enableAsyncQuery) {
      capabilities = capabilities :+ s"$DELTA_SHARING_CAPABILITIES_ASYNC_READ=true"
    }

    if (setIncludeEndStreamAction) {
      capabilities = capabilities :+ s"$DELTA_SHARING_INCLUDE_END_STREAM_ACTION=true"
    }

    val cap = capabilities.mkString(DELTA_SHARING_CAPABILITIES_DELIMITER)
    cap
  }

  def close(): Unit = {
    if (created) {
      try client.close() finally created = false
    }
  }

  override def finalize(): Unit = {
    try close() finally super.finalize()
  }
}

object DeltaSharingRestClient extends Logging {
  val SPARK_STRUCTURED_STREAMING = "Delta-Sharing-SparkStructuredStreaming"
  val DELTA_SHARING_CAPABILITIES_HEADER = "delta-sharing-capabilities"
  val RESPONSE_TABLE_VERSION_HEADER_KEY = "Delta-Table-Version"
  val FILEIDHASH_HEADER = "fileidhash"
  val FILEIDHASH_PARQUET = "parquet"
  val FILEIDHASH_DELTA = "delta"
  val FILEIDHASH_VALID_VALUES = Set(FILEIDHASH_PARQUET, FILEIDHASH_DELTA)
  val RESPONSE_FORMAT = "responseformat"
  val READER_FEATURES = "readerfeatures"
  val DELTA_SHARING_CAPABILITIES_ASYNC_READ = "asyncquery"
  val DELTA_SHARING_INCLUDE_END_STREAM_ACTION = "includeendstreamaction"
  val VERSIONLESS_CDF = "versionlesscdf"
  val RESPONSE_FORMAT_DELTA = "delta"
  val RESPONSE_FORMAT_PARQUET = "parquet"
  val DELTA_SHARING_CAPABILITIES_DELIMITER = ";"

  lazy val USER_AGENT = {
    try {
        s" Hadoop/${VersionInfo.getVersion()}" +
        s" ${spaceFreeProperty("os.name")}/${spaceFreeProperty("os.version")}" +
        s" ${spaceFreeProperty("java.vm.name")}/${spaceFreeProperty("java.vm.version")}" +
        s" java/${spaceFreeProperty("java.version")}" +
        s" scala/${scala.util.Properties.versionNumberString}" +
        s" java_vendor/${spaceFreeProperty("java.vendor")}"
    } catch {
      case e: Throwable =>
        log.warn("Unable to load version information for Delta Sharing", e)
        "Delta-Sharing-Spark/<unknown>"
    }
  }

  /**
   * Return the spark version. When the library is used in Databricks Runtime, it will return
   * Databricks Runtime version.
   */
  def sparkVersionString: String = {
    Option(org.apache.spark.SparkEnv.get).flatMap { env =>
      env.conf.getOption("spark.databricks.clusterUsageTags.sparkVersion")
    }.map(dbrVersion => s"Databricks-Runtime/$dbrVersion")
      .getOrElse(s"Spark/${org.apache.spark.SPARK_VERSION}")
  }

  /**
   * Return the system property using the given key. If the value contains spaces, spaces will be
   * replaced with "_".
   */
  def spaceFreeProperty(key: String): String = {
    val value = System.getProperty(key)
    if (value == null) "<unknown>" else value.replace(' ', '_')
  }

  /**
   * Validate and parse user provided path:
   * When credentials are provided via options, path format should be `share.schema.table`
   * Otherwise, profile file should be included `profile_file#share.schema.table`
   */
  def parsePath(
     path: String,
     shareCredentialsOptions: Map[String, String]): ParsedDeltaSharingTablePath = {
    val shapeIndex = path.lastIndexOf('#')

    val sqlConf = SparkSession.active.sessionState.conf
    if (!ConfUtils.optionsProfileProviderEnabled(sqlConf)) {
      // When disabled, shareCredentialsOptions must be empty and shapeIndex < 0 is not allowed
      if (shareCredentialsOptions.nonEmpty) {
        throw new IllegalArgumentException(
          s"DeltaSharingOptionsProfileProvider is disabled. " +
          s"Please set ${ConfUtils.OPTIONS_PROFILE_PROVIDER_ENABLED_CONF}=true to enable it, " +
          s"or use a profile file path format: profile_file#share.schema.table"
        )
      }
      if (shapeIndex < 0) {
        throw new IllegalArgumentException(
          s"Path $path is not valid. " +
          s"you must provide a profile file path in the format: profile_file#share.schema.table"
        )
      }
    }

    val (profileFile, tablePath) = {
      if (shareCredentialsOptions.nonEmpty && shapeIndex < 0) {
        ("", path)
      } else if (shareCredentialsOptions.nonEmpty && shapeIndex >= 0) {
          throw new IllegalArgumentException(
            "cannot specify both share credentials options and a profile file path")
      } else if (shareCredentialsOptions.isEmpty && shapeIndex < 0) {
          throw new IllegalArgumentException(s"path $path is not valid")
      } else {
          (path.substring(0, shapeIndex), path.substring(shapeIndex + 1))
      }
    }

    val tableSplits = splitTablePath(tablePath).getOrElse {
      throw new IllegalArgumentException(s"path $path is not valid")
    }
    if (tableSplits.length != 3) {
      throw new IllegalArgumentException(s"path $path is not valid")
    }
    if ((profileFile.isEmpty && shareCredentialsOptions.isEmpty) || tableSplits(0).isEmpty ||
      tableSplits(1).isEmpty || tableSplits(2).isEmpty) {
      throw new IllegalArgumentException(s"path $path is not valid")
    }
    ParsedDeltaSharingTablePath(
      profileFile = profileFile,
      share = tableSplits(0),
      schema = tableSplits(1),
      table = tableSplits(2)
    )
  }

  /**
   * Split a `share.schema.table` identifier on unquoted dots. Each part may be quoted with
   * backticks so that its name can contain dots, matching how Delta/Spark quotes identifiers:
   * the part is wrapped in backticks and any backtick inside it is escaped by doubling it.
   * The returned parts have their surrounding backticks stripped and doubled backticks unescaped.
   *
   * Returns None if the identifier is malformed (an unterminated quote, or a quoted part with
   * unexpected characters outside its backticks); the caller turns this into the same
   * "path is not valid" error used for the unquoted case. Unquoted input is split exactly like
   * `split("\\.", -1)`, so existing behavior is preserved.
   */
  private def splitTablePath(tablePath: String): Option[Seq[String]] = {
    val parts = scala.collection.mutable.ArrayBuffer.empty[String]
    val current = new StringBuilder
    // Tracks the state of the part currently being read: whether we are inside a backtick-quoted
    // region, and whether a closing backtick has been seen (after which only a dot may follow).
    var inQuotes = false
    var quotedClosed = false
    var i = 0
    val len = tablePath.length
    while (i < len) {
      val c = tablePath.charAt(i)
      if (inQuotes) {
        if (c == '`') {
          if (i + 1 < len && tablePath.charAt(i + 1) == '`') {
            // An escaped backtick inside the quoted name.
            current.append('`')
            i += 1
          } else {
            inQuotes = false
            quotedClosed = true
          }
        } else {
          current.append(c)
        }
      } else if (c == '.') {
        parts += current.toString
        current.setLength(0)
        quotedClosed = false
      } else if (c == '`') {
        // A backtick may only open a quote at the start of a part.
        if (current.nonEmpty || quotedClosed) {
          return None
        }
        inQuotes = true
      } else if (quotedClosed) {
        // Non-dot characters are not allowed after a closing backtick, e.g. `a`b.
        return None
      } else {
        current.append(c)
      }
      i += 1
    }
    if (inQuotes) {
      // Unterminated quote, e.g. `a.b.c.
      return None
    }
    parts += current.toString
    Some(parts.toSeq)
  }

  private def tryParseEndStreamAction(line: String): EndStreamAction = {
    try {
      JsonUtils.fromJson[SingleAction](line).endStreamAction
    } catch {
      case NonFatal(_) =>
        logError(s"Failed to parse last line in response as EndStreamAction:$line")
        null
    }
  }

  // includeEndStreamActionHeader indicates whether the last line is required to be an
  // EndStreamAction, parsed from the response header.
  private def getRespondedIncludeEndStreamActionHeader(
      capabilitiesMap: Map[String, String]): Option[Boolean] = {
    capabilitiesMap.get(DELTA_SHARING_INCLUDE_END_STREAM_ACTION).map(_.toBoolean)
  }

  def checkEndStreamAction(
      capabilities: Option[String],
      capabilitiesMap: Map[String, String],
      lines: Seq[String],
      queryIdForLogging: String): Unit = {
    val includeEndStreamActionHeader = getRespondedIncludeEndStreamActionHeader(capabilitiesMap)
    includeEndStreamActionHeader match {
      case Some(true) =>
        val lastLine = lines.lastOption.getOrElse("Empty_Seq_in_checkEndStreamAction")
        val lastEndStreamAction = tryParseEndStreamAction(lastLine)
        if (lastEndStreamAction == null) {
          throw new MissingEndStreamActionException("Client sets " +
            s"${DELTA_SHARING_INCLUDE_END_STREAM_ACTION}=true " + queryIdForLogging +
            s", server responded with the header set to true(${capabilities}) " +
            s"and ${lines.size} lines, and last line as [${lastLine}].")
        }
        logInfo(
          s"Successfully verified endStreamAction in the response" + queryIdForLogging
        )
        if(lastEndStreamAction.errorMessage != null) {
          val errorCodeOpt = Option(lastEndStreamAction.httpStatusErrorCode).map(_.intValue)
          throw new DeltaSharingServerException(
            s"Server Exception[${errorCodeOpt.getOrElse("")}]: " +
              s"${lastEndStreamAction.errorMessage}", errorCodeOpt)
        }
      case Some(false) =>
        logWarning(s"Client sets ${DELTA_SHARING_INCLUDE_END_STREAM_ACTION}=true in the " +
          s"header, but the server responded with the header set to false(" +
          s"${capabilities})," + queryIdForLogging
        )
      case None =>
        logWarning(s"Client sets ${DELTA_SHARING_INCLUDE_END_STREAM_ACTION}=true in the" +
          s" header, but server didn't respond with the header(${capabilities}), " +
          queryIdForLogging
        )
    }
  }

  def apply(
      profileFile: String,
      shareCredentialsOptions: Map[String, String],
      forStreaming: Boolean = false,
      responseFormat: String = RESPONSE_FORMAT_PARQUET,
      readerFeatures: String = "",
      callerOrg: Option[String] = None
  ): DeltaSharingClient = {
    val sqlConf = SparkSession.active.sessionState.conf

    // Check if options profile provider is disabled
    if (!ConfUtils.optionsProfileProviderEnabled(sqlConf) && shareCredentialsOptions.nonEmpty) {
      throw new IllegalArgumentException(
        s"DeltaSharingOptionsProfileProvider is disabled. " +
        s"Please set ${ConfUtils.OPTIONS_PROFILE_PROVIDER_ENABLED_CONF}=true to enable it, " +
        s"or use a profile file path format: profile_file#share.schema.table"
      )
    }

    val profileProvider: DeltaSharingProfileProvider = if (shareCredentialsOptions.nonEmpty) {
      new DeltaSharingOptionsProfileProvider(shareCredentialsOptions)
    } else {
      val profileProviderClass = ConfUtils.profileProviderClass(sqlConf)
      Class.forName(profileProviderClass)
        .getConstructor(classOf[Configuration], classOf[String])
        .newInstance(SparkSession.active.sessionState.newHadoopConf(),
          profileFile)
        .asInstanceOf[DeltaSharingProfileProvider]
    }

    // This is a flag to test the local https server. Should never be used in production.
    val sslTrustAll = ConfUtils.sslTrustAll(sqlConf)
    val numRetries = ConfUtils.numRetries(sqlConf)
    val maxRetryDurationMillis = ConfUtils.maxRetryDurationMillis(sqlConf)
    val retrySleepIntervalMillis = ConfUtils.retrySleepIntervalMillis(sqlConf)
    val timeoutInSeconds = ConfUtils.timeoutInSeconds(sqlConf)
    val queryTablePaginationEnabled = ConfUtils.queryTablePaginationEnabled(sqlConf)
    val maxFilesPerReq = ConfUtils.maxFilesPerQueryRequest(sqlConf)
    val useAsyncQuery = ConfUtils.useAsyncQuery(sqlConf)
    val endStreamActionEnabled = ConfUtils.includeEndStreamAction(sqlConf)
    val asyncQueryMaxDurationMillis = ConfUtils.asyncQueryTimeout(sqlConf)
    val asyncQueryPollDurationMillis = ConfUtils.asyncQueryPollIntervalMillis(sqlConf)

    val tokenExchangeMaxRetries = ConfUtils.tokenExchangeMaxRetries(sqlConf)
    val tokenExchangeMaxRetryDurationInSeconds =
      ConfUtils.tokenExchangeMaxRetryDurationInSeconds(sqlConf)
    val tokenRenewalThresholdInSeconds = ConfUtils.tokenRenewalThresholdInSeconds(sqlConf)
    val skipFileIdHashVerification = ConfUtils.skipFileIdHashVerification(sqlConf)

    val clientClass = ConfUtils.clientClass(sqlConf)
    Class.forName(clientClass)
      .getConstructor(
        classOf[DeltaSharingProfileProvider],
        classOf[Int],
        classOf[Int],
        classOf[Long],
        classOf[Long],
        classOf[Boolean],
        classOf[Boolean],
        classOf[String],
        classOf[String],
        classOf[Boolean],
        classOf[Int],
        classOf[Boolean],
        classOf[Boolean],
        classOf[Long],
        classOf[Long],
        classOf[Int],
        classOf[Int],
        classOf[Int],
        classOf[String],
        classOf[Boolean]
    ).newInstance(profileProvider,
        java.lang.Integer.valueOf(timeoutInSeconds),
        java.lang.Integer.valueOf(numRetries),
        java.lang.Long.valueOf(maxRetryDurationMillis),
        java.lang.Long.valueOf(retrySleepIntervalMillis),
        java.lang.Boolean.valueOf(sslTrustAll),
        java.lang.Boolean.valueOf(forStreaming),
        responseFormat,
        readerFeatures,
        java.lang.Boolean.valueOf(queryTablePaginationEnabled),
        java.lang.Integer.valueOf(maxFilesPerReq),
        java.lang.Boolean.valueOf(endStreamActionEnabled),
        java.lang.Boolean.valueOf(useAsyncQuery),
        java.lang.Long.valueOf(asyncQueryPollDurationMillis),
        java.lang.Long.valueOf(asyncQueryMaxDurationMillis),
        java.lang.Integer.valueOf(tokenExchangeMaxRetries),
        java.lang.Integer.valueOf(tokenExchangeMaxRetryDurationInSeconds),
        java.lang.Integer.valueOf(tokenRenewalThresholdInSeconds),
        callerOrg.getOrElse(""),
        java.lang.Boolean.valueOf(skipFileIdHashVerification)
      ).asInstanceOf[DeltaSharingClient]
  }
}
