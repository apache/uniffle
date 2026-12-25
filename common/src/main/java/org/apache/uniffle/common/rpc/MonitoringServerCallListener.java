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

package org.apache.uniffle.common.rpc;

import io.grpc.ForwardingServerCallListener;
import io.grpc.ServerCall;

public class MonitoringServerCallListener<R> extends ForwardingServerCallListener<R> {

  private final ServerCall.Listener<R> delegate;
  private final MonitoringServerCall<R, ?> monitoringServerCall;

  public MonitoringServerCallListener(
      ServerCall.Listener<R> delegate, MonitoringServerCall<R, ?> monitoringServerCall) {
    this.delegate = delegate;
    this.monitoringServerCall = monitoringServerCall;
  }

  @Override
  protected ServerCall.Listener<R> delegate() {
    return delegate;
  }

  @Override
  public void onMessage(R message) {
    try {
      super.onMessage(message);
    } catch (Throwable t) {
      monitoringServerCall.decCounterOnce();
      throw t;
    }
  }

  @Override
  public void onHalfClose() {
    try {
      super.onHalfClose();
    } catch (Throwable t) {
      monitoringServerCall.decCounterOnce();
      throw t;
    }
  }

  @Override
  public void onReady() {
    try {
      super.onReady();
    } catch (Throwable t) {
      monitoringServerCall.decCounterOnce();
      throw t;
    }
  }

  @Override
  public void onComplete() {
    try {
      super.onComplete();
    } finally {
      monitoringServerCall.decCounterOnce();
    }
  }

  @Override
  public void onCancel() {
    try {
      super.onCancel();
    } finally {
      monitoringServerCall.decCounterOnce();
    }
  }
}
