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

package org.apache.uniffle.common.web;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.LocalConnector;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.Server;
import org.eclipse.jetty.server.handler.AbstractHandler;
import org.junit.jupiter.api.Test;

import org.apache.uniffle.common.config.RssBaseConf;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class BasicAuthenticationHandlerTest {
  private final Handler handler =
      new AbstractHandler() {
        @Override
        public void handle(
            String target,
            Request baseRequest,
            HttpServletRequest request,
            HttpServletResponse response) {
          response.setStatus(HttpServletResponse.SC_NO_CONTENT);
          baseRequest.setHandled(true);
        }
      };

  private static String encode(String value) {
    return Base64.getEncoder().encodeToString(value.getBytes(StandardCharsets.UTF_8));
  }

  @Test
  public void testDisabledByDefault() {
    assertSame(handler, BasicAuthenticationHandler.wrap(new RssBaseConf(), handler));
  }

  @Test
  public void testInvalidConfiguration() {
    RssBaseConf conf = new RssBaseConf();
    for (String value :
        new String[] {"", "  ", "invalid!", encode("user"), encode(":password"), encode("user:")}) {
      conf.set(RssBaseConf.REST_AUTHORIZATION_CREDENTIALS, value);
      IllegalArgumentException error =
          assertThrows(
              IllegalArgumentException.class, () -> BasicAuthenticationHandler.wrap(conf, handler));
      assertTrue(error.getMessage().contains(RssBaseConf.REST_AUTHORIZATION_CREDENTIALS.key()));
      if (!value.isEmpty()) {
        assertFalse(error.getMessage().contains(value));
      }
    }
  }

  @Test
  public void testAuthentication() throws Exception {
    RssBaseConf conf = new RssBaseConf();
    String token = encode("user:test:password");
    conf.set(RssBaseConf.REST_AUTHORIZATION_CREDENTIALS, token);
    Server server = new Server();
    LocalConnector connector = new LocalConnector(server);
    server.addConnector(connector);
    server.setHandler(BasicAuthenticationHandler.wrap(conf, handler));
    String request = "GET / HTTP/1.1\r\nHost: localhost\r\n";
    String validHeader = "Authorization: Basic " + token + "\r\n";
    try {
      server.start();
      for (String header :
          new String[] {
            "",
            "Authorization: Bearer " + token + "\r\n",
            "Authorization: Basic invalid!\r\n",
            "Authorization: Basic " + encode("user:wrong") + "\r\n",
            validHeader + validHeader
          }) {
        String response = connector.getResponse(request + header + "\r\n");
        assertTrue(response.startsWith("HTTP/1.1 401"));
        assertTrue(response.contains("WWW-Authenticate: Basic realm=\"Apache Uniffle\""));
        assertTrue(response.contains("Cache-Control: no-store"));
        assertTrue(response.endsWith("Authentication Failed"));
      }
      assertTrue(connector.getResponse(request + validHeader + "\r\n").startsWith("HTTP/1.1 204"));
      assertTrue(
          connector
              .getResponse(request + "Authorization: basic  " + token + "\r\n\r\n")
              .startsWith("HTTP/1.1 204"));
    } finally {
      server.stop();
    }
  }
}
