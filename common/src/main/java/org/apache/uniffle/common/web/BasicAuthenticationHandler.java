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

import java.io.IOException;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.Enumeration;
import javax.servlet.ServletException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import com.google.common.primitives.Bytes;
import org.eclipse.jetty.server.Handler;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.handler.HandlerWrapper;

import org.apache.uniffle.common.config.RssBaseConf;

/** Authenticates requests before Jetty dispatches them to any of the component's handlers. */
public final class BasicAuthenticationHandler extends HandlerWrapper {
  private static final String BASIC_PREFIX = "Basic ";
  private final byte[] credentials;

  private BasicAuthenticationHandler(String configured, Handler handler) {
    credentials = decode(configured);
    int separator = Bytes.indexOf(credentials, (byte) ':');
    if (separator <= 0 || separator == credentials.length - 1) {
      throw new IllegalArgumentException(
          "Invalid "
              + RssBaseConf.REST_AUTHORIZATION_CREDENTIALS.key()
              + ": expected a Base64-encoded username:password");
    }
    setHandler(handler);
  }

  public static Handler wrap(RssBaseConf conf, Handler handler) {
    String configured = conf.getString(RssBaseConf.REST_AUTHORIZATION_CREDENTIALS);
    return configured == null ? handler : new BasicAuthenticationHandler(configured, handler);
  }

  private static byte[] decode(String value) {
    try {
      return Base64.getDecoder().decode(value);
    } catch (IllegalArgumentException e) {
      return new byte[0];
    }
  }

  private boolean authenticate(HttpServletRequest request) {
    Enumeration<String> headers = request.getHeaders("Authorization");
    if (!headers.hasMoreElements()) {
      return false;
    }
    String header = headers.nextElement();
    if (headers.hasMoreElements()
        || !header.regionMatches(true, 0, BASIC_PREFIX, 0, BASIC_PREFIX.length())) {
      return false;
    }
    return MessageDigest.isEqual(
        credentials, decode(header.substring(BASIC_PREFIX.length()).trim()));
  }

  @Override
  public void handle(
      String target, Request baseRequest, HttpServletRequest request, HttpServletResponse response)
      throws IOException, ServletException {
    if (authenticate(request)) {
      super.handle(target, baseRequest, request, response);
      return;
    }
    baseRequest.setHandled(true);
    response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
    response.setHeader("WWW-Authenticate", "Basic realm=\"Apache Uniffle\"");
    response.setHeader("Cache-Control", "no-store");
    response.setContentType("text/plain;charset=utf-8");
    response.getWriter().write("Authentication Failed");
  }
}
