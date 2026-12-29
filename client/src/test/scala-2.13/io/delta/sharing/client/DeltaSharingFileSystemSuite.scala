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

import jakarta.servlet.http.{HttpServlet, HttpServletRequest, HttpServletResponse}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.http.client.methods.{HttpGet, HttpPost}
import org.apache.http.client.utils.URIBuilder
import org.apache.http.entity.StringEntity
import org.apache.http.util.EntityUtils
import org.apache.spark.SparkFunSuite
import org.sparkproject.jetty.server.Server
import org.sparkproject.jetty.servlet.{ServletHandler, ServletHolder}

import io.delta.sharing.client.model._
import io.delta.sharing.client.util.{ConfUtils, ProxyServer}

class DeltaSharingFileSystemSuite extends SparkFunSuite {
  import DeltaSharingFileSystem._

  test("encode and decode") {
    val tablePath = "https://delta.io/foo"

    val actions: Seq[FileAction] = Seq(
      AddFile("unused", "id", Map.empty, 100),
      AddFileForCDF("unused_cdf", "id_cdf", Map.empty, 200, 1, 2),
      AddCDCFile("unused_cdc", "id_cdc", Map.empty, 300, 1, 2),
      RemoveFile("unused_rem", "id_rem", Map.empty, 400, 1, 2)
    )

    actions.foreach ( action => {
      assert(decode(encode(tablePath, action)) ==
        DeltaSharingPath("https://delta.io/foo", action.id, action.size))
    })
  }

  test("decode round-trips table paths with reserved characters") {
    val tablePath = "s3://bucket/my profile%20dir/config.share#share.schema.table"
    val action = AddFile("unused", "id/with+chars", Map.empty, 123)
    assert(decode(encode(tablePath, action)) == DeltaSharingPath(tablePath, action.id, 123))
  }

  test("decode rejects paths without exactly three segments") {
    val tablePath = "https://delta.io/foo"
    val validPath = encode(tablePath, AddFile("unused", "id", Map.empty, 100))
    // Simulates an extra URL decode that turns the encoded '/' in the table path into separators.
    val overDecoded = new Path(java.net.URLDecoder.decode(validPath.toString, "UTF-8"))
    val tooMany = intercept[IllegalArgumentException] { decode(overDecoded) }
    assert(tooMany.getMessage.contains("expected 3 '/'-separated segments"))
    assert(tooMany.getMessage.contains("found 5"))
    assert(!tooMany.getMessage.contains("delta.io"))

    val tooFew = intercept[IllegalArgumentException] {
      decode(new Path(s"$SCHEME:///encodedTablePath/100"))
    }
    assert(tooFew.getMessage.contains("found 2"))
  }

  test("decode rejects a non-numeric file size") {
    val e = intercept[IllegalArgumentException] {
      decode(new Path(s"$SCHEME:///encodedTablePath/id/notANumber"))
    }
    assert(e.getMessage.contains("file size segment is not a valid number"))
    assert(e.getCause.isInstanceOf[NumberFormatException])
    assert(!e.getMessage.contains("encodedTablePath"))
  }

  test("decode rejects a segment that is not validly URL-encoded") {
    val e = intercept[IllegalArgumentException] {
      decode(new Path(s"$SCHEME:///secretTable%zz/id/100"))
    }
    assert(e.getMessage.contains("table path segment is not validly URL-encoded"))
    assert(e.getCause == null)
    assert(!e.getMessage.contains("secretTable"))
    assert(!e.getMessage.contains("zz"))
  }

  test("file system should be cached") {
    val tablePath = "https://delta.io/foo"
    val actions: Seq[FileAction] = Seq(
      AddFile("unused", "id", Map.empty, 100),
      AddFileForCDF("unused_cdf", "id_cdf", Map.empty, 200, 1, 2),
      AddCDCFile("unused_cdc", "id_cdc", Map.empty, 300, 1, 2),
      RemoveFile("unused_rem", "id_rem", Map.empty, 400, 1, 2)
    )

    actions.foreach( action => {
      val path = encode(tablePath, action)
      val conf = new Configuration
      val fs = path.getFileSystem(conf)
      assert(fs.isInstanceOf[DeltaSharingFileSystem])
      assert(fs eq path.getFileSystem(conf))
    })
  }

  test("traffic goes through a proxy when a proxy configured") {
    // Create a local HTTP server.
    val server = new Server(0)
    val handler = new ServletHandler()
    server.setHandler(handler)
    handler.addServletWithMapping(new ServletHolder(new HttpServlet {
      override def doGet(req: HttpServletRequest, resp: HttpServletResponse): Unit = {
        resp.setContentType("text/plain")
        resp.setStatus(HttpServletResponse.SC_OK)

        // scalastyle:off println
        resp.getWriter.println("Hello, World!")
        // scalastyle:on println
      }
    }), "/*")
    server.start()
    do {
      Thread.sleep(100)
    } while (!server.isStarted())

    // Create a local HTTP proxy server.
    val proxyServer = new ProxyServer(0)
    proxyServer.initialize()

    try {

      // Create a ProxyConfig with the host and port of the local proxy server.
      val conf = new Configuration
      conf.set(ConfUtils.PROXY_HOST, proxyServer.getHost())
      conf.set(ConfUtils.PROXY_PORT, proxyServer.getPort().toString)

      // Configure the httpClient to use the ProxyConfig.
      val fs = new DeltaSharingFileSystem() {
        override def getConf = {
          conf
        }
      }

      // Get http client instance.
      val httpClient = fs.createHttpClient()

      // Send a request to the local server through the httpClient.
      val response = httpClient.execute(new HttpGet(server.getURI.toString))

      // Assert that the request is successful.
      assert(response.getStatusLine.getStatusCode == HttpServletResponse.SC_OK)
      val content = EntityUtils.toString(response.getEntity)
      assert(content.trim == "Hello, World!")

      // Assert that the request is passed through proxy.
      assert(proxyServer.getCapturedRequests().size == 1)
    } finally {
      server.stop()
      proxyServer.stop()
    }
  }

  test("traffic skips the proxy when a noProxyHosts configured") {
    // Create a local HTTP server.
    val server = new Server(0)
    val handler = new ServletHandler()
    server.setHandler(handler)
    handler.addServletWithMapping(new ServletHolder(new HttpServlet {
      override def doGet(req: HttpServletRequest, resp: HttpServletResponse): Unit = {
        resp.setContentType("text/plain")
        resp.setStatus(HttpServletResponse.SC_OK)

        // scalastyle:off println
        resp.getWriter.println("Hello, World!")
        // scalastyle:on println
      }
    }), "/*")
    server.start()
    do {
      Thread.sleep(100)
    } while (!server.isStarted())

    // Create a local HTTP proxy server.
    val proxyServer = new ProxyServer(0)
    proxyServer.initialize()
    try {
      // Create a ProxyConfig with the host and port of the local proxy server and noProxyHosts.
      val conf = new Configuration
      conf.set(ConfUtils.PROXY_HOST, proxyServer.getHost())
      conf.set(ConfUtils.PROXY_PORT, proxyServer.getPort().toString)
      conf.set(ConfUtils.NO_PROXY_HOSTS, server.getURI.getHost)

      // Configure the httpClient to use the ProxyConfig.
      val fs = new DeltaSharingFileSystem() {
        override def getConf = {
          conf
        }
      }

      // Get http client instance.
      val httpClient = fs.createHttpClient()

      // Send a request to the local server through the httpClient.
      val response = httpClient.execute(new HttpGet(server.getURI.toString))

      // Assert that the request is successful.
      assert(response.getStatusLine.getStatusCode == HttpServletResponse.SC_OK)
      val content = EntityUtils.toString(response.getEntity)
      assert(content.trim == "Hello, World!")

      // Assert that the request is not passed through proxy.
      assert(proxyServer.getCapturedRequests().isEmpty)
    } finally {
      server.stop()
      proxyServer.stop()
    }
  }

  test("traffic goes through the proxy when noProxyHosts does not include destination") {
    // Create a local HTTP server.
    val server = new Server(0)
    val handler = new ServletHandler()
    server.setHandler(handler)
    handler.addServletWithMapping(new ServletHolder(new HttpServlet {
      override def doGet(req: HttpServletRequest, resp: HttpServletResponse): Unit = {
        resp.setContentType("text/plain")
        resp.setStatus(HttpServletResponse.SC_OK)

        // scalastyle:off println
        resp.getWriter.println("Hello, World!")
        // scalastyle:on println
      }
    }), "/*")
    server.start()
    do {
      Thread.sleep(100)
    } while (!server.isStarted())

    // Create a local HTTP proxy server.
    val proxyServer = new ProxyServer(0)
    proxyServer.initialize()
    try {
      // Create a ProxyConfig with the host and port of the local proxy server and noProxyHosts.
      val conf = new Configuration
      conf.set(ConfUtils.PROXY_HOST, proxyServer.getHost())
      conf.set(ConfUtils.PROXY_PORT, proxyServer.getPort().toString)
      conf.set(ConfUtils.NO_PROXY_HOSTS, "1.2.3.4")

      // Configure the httpClient to use the ProxyConfig.
      val fs = new DeltaSharingFileSystem() {
        override def getConf = {
          conf
        }
      }

      // Get http client instance.
      val httpClient = fs.createHttpClient()

      // Send a request to the local server through the httpClient.
      val response = httpClient.execute(new HttpGet(server.getURI.toString))

      // Assert that the request is successful.
      assert(response.getStatusLine.getStatusCode == HttpServletResponse.SC_OK)
      val content = EntityUtils.toString(response.getEntity)
      assert(content.trim == "Hello, World!")

      // Assert that the request is not passed through proxy.
      assert(proxyServer.getCapturedRequests().size == 1)
    } finally {
      server.stop()
      proxyServer.stop()
    }
  }

  test("https traffic is downgraded to http") {
    val server = new Server(0)
    val handler = new ServletHandler()
    server.setHandler(handler)
    handler.addServletWithMapping(new ServletHolder(new HttpServlet {
      override def doGet(req: HttpServletRequest, resp: HttpServletResponse): Unit = {
        resp.setContentType("text/plain")
        resp.setStatus(HttpServletResponse.SC_OK)

        // scalastyle:off println
        resp.getWriter.println("Hello, World!")
        // scalastyle:on println
      }
    }), "/*")
    server.start()
    do {
      Thread.sleep(100)
    } while (!server.isStarted())

    try {
      // Create a ProxyConfig that forces HTTP.
      val conf = new Configuration
      conf.setBoolean("spark.delta.sharing.network.never.use.https", true)

      // Configure the httpClient to use the ProxyConfig.
      val fs = new DeltaSharingFileSystem() {
        override def getConf = {
          conf
        }
      }

      // Get http client instance
      val httpClient = fs.createHttpClient()

      val httpsUri = new URIBuilder(server.getURI)
        .setScheme("https")
        .setPath("test")
        .build()

      // Send an HTTPS GET request to the local server through the httpClient.
      val getRequest = new HttpGet(httpsUri)
      val getResponse = httpClient.execute(getRequest)

      // Assert that the request is successful.
      assert(getResponse.getStatusLine.getStatusCode == HttpServletResponse.SC_OK)
      val content = EntityUtils.toString(getResponse.getEntity)
      assert(content.trim == "Hello, World!")
    } finally {
      server.stop()
    }
  }

  test("https traffic is downgraded to http when configured with proxy") {
    val server = new Server(0)
    val handler = new ServletHandler()
    server.setHandler(handler)
    handler.addServletWithMapping(new ServletHolder(new HttpServlet {
      override def doGet(req: HttpServletRequest, resp: HttpServletResponse): Unit = {
        resp.setContentType("text/plain")
        resp.setStatus(HttpServletResponse.SC_OK)

        // scalastyle:off println
        resp.getWriter.println("Hello, World!")
        // scalastyle:on println
      }
    }), "/*")
    server.start()
    do {
      Thread.sleep(100)
    } while (!server.isStarted())

    // Create a local HTTP proxy server.
    val proxyServer = new ProxyServer(0)
    proxyServer.initialize()
    try {
      // Create a ProxyConfig with the host and port of the local proxy server.
      val conf = new Configuration
      conf.set(ConfUtils.PROXY_HOST, proxyServer.getHost())
      conf.set(ConfUtils.PROXY_PORT, proxyServer.getPort().toString)
      conf.setBoolean("spark.delta.sharing.network.never.use.https", true)

      // Configure the httpClient to use the ProxyConfig.
      val fs = new DeltaSharingFileSystem() {
        override def getConf = {
          conf
        }
      }

      // Get http client instance.
      val httpClient = fs.createHttpClient()

      val httpsUri = new URIBuilder(server.getURI)
        .setScheme("https")
        .setPath("test")
        .build();

      // Send an HTTPS GET request to the local server through the httpClient.
      val getRequest = new HttpGet(httpsUri)
      val getResponse = httpClient.execute(getRequest)

      // Assert that the request is successful.
      assert(getResponse.getStatusLine.getStatusCode == HttpServletResponse.SC_OK)
      val content = EntityUtils.toString(getResponse.getEntity)
      assert(content.trim == "Hello, World!")

      // Assert that the request is passed through proxy.
      assert(proxyServer.getCapturedRequests().size == 1)

      // Assert that the request scheme is http
      val capturedRequest = proxyServer.getCapturedRequests().head
      assert(capturedRequest.getScheme.equals("http"))

      // Assert that HTTPS POST request is successfully sent to proxy
      val postRequest = new HttpPost(httpsUri)
      postRequest.setHeader("Content-type", "application/json")
      postRequest.setEntity(new StringEntity("asdfasdf"))
      httpClient.execute(postRequest)

      assert(proxyServer.getCapturedRequests().size == 2)
    } finally {
      server.stop()
      proxyServer.stop()
    }
  }

  test("https traffic is downgraded to http when noProxyHosts skips the proxy") {
    val server = new Server(0)
    val handler = new ServletHandler()
    server.setHandler(handler)
    handler.addServletWithMapping(new ServletHolder(new HttpServlet {
      override def doGet(req: HttpServletRequest, resp: HttpServletResponse): Unit = {
        resp.setContentType("text/plain")
        resp.setStatus(HttpServletResponse.SC_OK)

        // scalastyle:off println
        resp.getWriter.println("Hello, World!")
        // scalastyle:on println
      }
    }), "/*")
    server.start()
    do {
      Thread.sleep(100)
    } while (!server.isStarted())

    // Create a local HTTP proxy server.
    val proxyServer = new ProxyServer(0)
    proxyServer.initialize()
    try {
      // Create a ProxyConfig with the host and port of the local proxy server and noProxyHosts.
      val conf = new Configuration
      conf.set(ConfUtils.PROXY_HOST, proxyServer.getHost())
      conf.set(ConfUtils.PROXY_PORT, proxyServer.getPort().toString)
      conf.set(ConfUtils.NO_PROXY_HOSTS, server.getURI.getHost)
      conf.setBoolean("spark.delta.sharing.network.never.use.https", true)

      // Configure the httpClient to use the ProxyConfig.
      val fs = new DeltaSharingFileSystem() {
        override def getConf = {
          conf
        }
      }

      // Get http client instance.
      val httpClient = fs.createHttpClient()

      val httpsUri = new URIBuilder(server.getURI)
        .setScheme("https")
        .setPath("test")
        .build()

      // Send an HTTPS GET request to the local server through the httpClient.
      val getRequest = new HttpGet(httpsUri)
      val getResponse = httpClient.execute(getRequest)

      // Assert that the request is successful.
      assert(getResponse.getStatusLine.getStatusCode == HttpServletResponse.SC_OK)
      val content = EntityUtils.toString(getResponse.getEntity)
      assert(content.trim == "Hello, World!")

      // Assert that the request is not passed through proxy.
      assert(proxyServer.getCapturedRequests().isEmpty)

      // Assert that HTTPS POST request is successfully sent without proxy
      val postRequest = new HttpPost(httpsUri)
      postRequest.setHeader("Content-type", "application/json")
      postRequest.setEntity(new StringEntity("asdfasdf"))
      httpClient.execute(postRequest)

      assert(proxyServer.getCapturedRequests().isEmpty)
    } finally {
      server.stop()
      proxyServer.stop()
    }
  }
}
