/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.uniffle.dashboard.web;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import org.eclipse.jetty.client.HttpClient;
import org.eclipse.jetty.client.api.ContentResponse;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.apache.uniffle.dashboard.web.config.DashboardConf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class DashboardAuthenticationTest {
  private static final String TOKEN =
      Base64.getEncoder().encodeToString("dashboard:test-only".getBytes(StandardCharsets.UTF_8));

  @Test
  public void testDashboardWithoutCredentials(@TempDir Path tmpDir) throws Exception {
    Path config = tmpDir.resolve("dashboard.conf");
    Files.write(
        config,
        Arrays.asList(
            "rss.dashboard.http.port 0", "coordinator.web.address http://127.0.0.1:19998"),
        StandardCharsets.UTF_8);
    Server dashboard = new Dashboard(new DashboardConf(config.toString())).getServer();
    HttpClient client = new HttpClient();
    try {
      dashboard.start();
      client.start();
      String base = "http://127.0.0.1:" + dashboard.getURI().getPort();
      assertEquals(200, get(client, base + "/index.html", null).getStatus());
      assertEquals(200, get(client, base + "/web/dashboard/info", null).getStatus());
    } finally {
      client.stop();
      dashboard.stop();
    }
  }

  @Test
  public void testDashboardAuthentication(@TempDir Path tmpDir) throws Exception {
    AtomicInteger calls = new AtomicInteger();
    AtomicReference<String> forwardedAuth = new AtomicReference<>();
    Server backend = new Server(new InetSocketAddress("127.0.0.1", 0));
    backend.setHandler(
        new AbstractHandler() {
          @Override
          public void handle(
              String target,
              Request baseRequest,
              HttpServletRequest request,
              HttpServletResponse response) {
            calls.incrementAndGet();
            forwardedAuth.set(request.getHeader("Authorization"));
            response.setStatus(HttpServletResponse.SC_OK);
            baseRequest.setHandled(true);
          }
        });
    HttpClient client = new HttpClient();
    try {
      backend.start();
      client.setFollowRedirects(false);
      client.start();
      Path config = tmpDir.resolve("dashboard.conf");
      Files.write(
          config,
          Arrays.asList(
              "rss.dashboard.http.port 0",
              "coordinator.web.address http://127.0.0.1:" + backend.getURI().getPort(),
              "rss.http.basic.authorizationCredentials " + TOKEN),
          StandardCharsets.UTF_8);
      DashboardConf conf = new DashboardConf(config.toString());
      Server dashboard = new Dashboard(conf).getServer();
      try {
        dashboard.start();
        String base = "http://127.0.0.1:" + dashboard.getURI().getPort();
        List<String> paths =
            Arrays.asList("/", "/index.html", "/web/dashboard/info", "/api/coordinator/info");
        for (String path : paths) {
          ContentResponse anonymous = get(client, base + path, null);
          assertEquals(401, anonymous.getStatus(), path);
          assertEquals(
              "Basic realm=\"Apache Uniffle\"", anonymous.getHeaders().get("WWW-Authenticate"));
          assertEquals(401, get(client, base + path, "wrong").getStatus(), path);
        }
        assertEquals(0, calls.get());
        for (String path : paths) {
          ContentResponse valid = get(client, base + path, TOKEN);
          if ("/".equals(path)) {
            // Jetty redirects the root to its welcome file. Check both requests independently.
            assertEquals(302, valid.getStatus());
            assertEquals(base + "/index.html", valid.getHeaders().get("Location"));
          } else {
            assertEquals(200, valid.getStatus(), path);
          }
        }
        assertEquals(1, calls.get());
        assertNull(forwardedAuth.get());
        String configBody = get(client, base + "/web/dashboard/conf", TOKEN).getContentAsString();
        assertTrue(configBody.contains("********"));
        assertFalse(configBody.contains(TOKEN));
      } finally {
        dashboard.stop();
      }
    } finally {
      client.stop();
      backend.stop();
    }
  }

  private ContentResponse get(HttpClient client, String url, String credentials) throws Exception {
    org.eclipse.jetty.client.api.Request request =
        client.newRequest(url).timeout(10, TimeUnit.SECONDS);
    if (credentials != null) {
      request.header("Authorization", "Basic " + credentials);
    }
    if (request.getPath().startsWith("/api/")) {
      request.header("requestServerType", "coordinator").header("targetAddress", "127.0.0.1");
    }
    return request.send();
  }
}
