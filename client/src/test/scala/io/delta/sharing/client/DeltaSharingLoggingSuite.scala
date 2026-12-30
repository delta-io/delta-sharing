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

import java.io.InputStream
import java.nio.charset.StandardCharsets.UTF_8

import org.apache.http.{ConnectionClosedException, HttpHost, HttpVersion}
import org.apache.http.client.methods.{CloseableHttpResponse, HttpRequestBase}
import org.apache.http.entity.BasicHttpEntity
import org.apache.http.message.BasicHttpResponse
import org.apache.spark.SparkFunSuite

import io.delta.sharing.client.model.Table
import io.delta.sharing.spark.{DeltaSharingConnectionException, MissingEndStreamActionException}

class DeltaSharingLoggingSuite extends SparkFunSuite {
  private val marker = "https://storage.invalid/file?sig=TEST_ONLY_SIGNATURE"
  private val profileProvider = new DeltaSharingProfileProvider {
    override def getProfile: DeltaSharingProfile = BearerTokenDeltaSharingProfile(
      Some(1), "http://localhost", "test-token")
  }

  private def assertNoPayload(appender: LogAppender): String = {
    val messages = appender.loggingEvents.map(_.getMessage.getFormattedMessage).mkString("\n")
    assert(!messages.contains("TEST_ONLY_SIGNATURE"))
    assert(appender.loggingEvents.forall(_.getThrown == null))
    messages
  }

  test("malformed metadata diagnostics omit response content") {
    val client = new DeltaSharingRestClient(profileProvider) {
      override def getNDJson(
          target: String,
          requireVersion: Boolean,
          setIncludeEndStreamAction: Boolean,
          requestFileIdHash: Option[String] = None,
          setVersionlessCDF: Boolean = false): ParsedDeltaSharingResponse = {
        ParsedDeltaSharingResponse(Some(1), "parquet", Seq("{}", "{}", marker), Map.empty)
      }
    }
    val appender = new LogAppender("metadata-diagnostics", 100)
    try {
      withLogAppender(appender) {
        intercept[IllegalStateException] { client.getMetadata(Table("t", "s", "share")) }
      }
      val messages = assertNoPayload(appender)
      assert(messages.contains("getMetadata"))
      assert(messages.contains("3 lines"))
    } finally {
      client.close()
    }
  }

  test("malformed end-stream diagnostics omit the last response line") {
    val appender = new LogAppender("end-stream-diagnostics", 100)
    withLogAppender(appender) {
      val failure = intercept[MissingEndStreamActionException] {
        DeltaSharingRestClient.checkEndStreamAction(
          Some("includeendstreamaction=true"), Map("includeendstreamaction" -> "true"),
          Seq(marker), "query-test")
      }
      assert(failure.getMessage.contains(marker))
    }
    assert(assertNoPayload(appender).contains("EndStreamAction"))
  }

  test("truncated response diagnostics retain status and line count without payload") {
    val bytes = (marker + "\n").getBytes(UTF_8)
    var position = 0
    var closes = 0
    val entity = new BasicHttpEntity()
    entity.setContent(new InputStream {
      override def read(): Int = {
        if (position == bytes.length) throw new ConnectionClosedException(marker)
        val value = bytes(position) & 0xff
        position += 1
        value
      }
    })
    val response = new BasicHttpResponse(HttpVersion.HTTP_1_1, 200, "OK")
        with CloseableHttpResponse {
      setEntity(entity)
      override def close(): Unit = { closes += 1 }
    }
    val client = new DeltaSharingRestClient(profileProvider, numRetries = 0) {
      override def executeHttpRequest(
          host: HttpHost,
          request: HttpRequestBase): CloseableHttpResponse = response
    }
    val appender = new LogAppender("truncated-response-diagnostics", 100)
    try {
      withLogAppender(appender) {
        intercept[DeltaSharingConnectionException] {
          client.getMetadata(Table("t", "s", "share"))
        }
      }
      val messages = assertNoPayload(appender)
      assert(messages.contains("HTTP 200"))
      assert(messages.contains("1 complete lines"))
      assert(closes == 1)
    } finally {
      client.close()
    }
  }
}
