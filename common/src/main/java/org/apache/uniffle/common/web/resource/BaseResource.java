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

package org.apache.uniffle.common.web.resource;

import java.util.Map;
import java.util.concurrent.Callable;

import org.apache.uniffle.common.config.RssBaseConf;

public abstract class BaseResource {
  protected static String displayConfigValue(Map.Entry<String, Object> entry) {
    return RssBaseConf.REST_AUTHORIZATION_CREDENTIALS.key().equalsIgnoreCase(entry.getKey())
        ? "********"
        : String.valueOf(entry.getValue());
  }

  protected <T> Response<T> execute(Callable<T> callable) {
    try {
      return Response.success(callable.call());
    } catch (Throwable e) {
      return Response.fail(e.getMessage());
    }
  }
}
