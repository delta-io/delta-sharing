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

package io.delta.sharing.client.util

import java.io.{InterruptedIOException, IOException}

import org.apache.spark.internal.Logging

import io.delta.sharing.spark.{DeltaSharingExceptionWithErrorCode, MissingEndStreamActionException}

private[sharing] object RetryUtils extends Logging {

  // Expose it for testing
  @volatile var sleeper: Long => Unit = (sleepMs: Long) => Thread.sleep(sleepMs)

  def runWithExponentialBackoff[T](
      numRetries: Int,
      maxDurationMillis: Long = Long.MaxValue,
      retrySleepInterval: Long = 1000,
      onError: Option[Exception => Unit] = None)(func: => T): T = {
    var times = 0
    var sleepMs = retrySleepInterval
    val startTime = System.currentTimeMillis()
    while (true) {
      times += 1
      val retryStartTime = System.currentTimeMillis()
      try {
        return func
      } catch {
        case e: Exception =>
          val totalDuration = System.currentTimeMillis() - startTime
          val retryDuration = System.currentTimeMillis() - retryStartTime
          // Exception messages and causes can contain response bodies with credentials or URLs.
          val failure = e match {
            case DeltaSharingExceptionWithErrorCode(Some(statusCode)) =>
              s"${e.getClass.getName}, HTTP status: $statusCode"
            case _ => e.getClass.getName
          }
          logError(
            "Error during retry attempt " + times + ", retryDuration=" + retryDuration +
            ", totalDuration=" + totalDuration + " : " + failure
          )
          // Call custom error handler if provided
          onError.foreach(_(e))

          if (shouldRetry(e) && times <= numRetries && totalDuration <= maxDurationMillis) {
            logWarning(s"Sleeping $sleepMs ms to retry on error: $failure.")
            sleeper(sleepMs)
            sleepMs *= 2
          } else {
            logError(s"Not retrying delta sharing rpc on error: $failure.")
            throw e
          }
      }
    }
    throw new IllegalStateException("Should not happen")
  }

  def shouldRetry(t: Throwable): Boolean = {
    t match {
      case DeltaSharingExceptionWithErrorCode(Some(statusCode)) =>
        if (statusCode == 429) { // Too Many Requests
          true
        } else if (statusCode >= 500 && statusCode < 600) { // Internal Error
          true
        } else {
          false
        }
      case _: MissingEndStreamActionException => true
      case _: java.net.SocketTimeoutException => true
      // BindException (e.g. "Cannot assign requested address" / "Address already in use") is
      // usually caused by transient local ephemeral-port exhaustion, which is worth retrying.
      // It extends SocketException, so this case must precede the SocketException case below.
      case _: java.net.BindException => true
      case e: java.net.SocketException =>
        // Retry on connection reset errors
        if (e.getMessage != null &&
            e.getMessage.toLowerCase(java.util.Locale.ROOT).contains("connection reset")) {
          true
        } else {
          false
        }
      // do not retry on ConnectionClosedException because it can be caused by invalid json returned
      // from the delta sharing server.
      case _: org.apache.http.ConnectionClosedException => false
      case _: InterruptedException => false
      case _: InterruptedIOException => false
      case _: IOException => true
      case _ => false
    }
  }
}

class UnexpectedHttpStatus(message: String, val statusCode: Int)
    extends DeltaSharingExceptionWithErrorCode(message, Some(statusCode))
