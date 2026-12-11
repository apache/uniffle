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

package org.apache.uniffle.client.impl.grpc;

import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;

import org.apache.uniffle.common.exception.NotRetryException;
import org.apache.uniffle.common.rpc.StatusCode;
import org.apache.uniffle.proto.RssProtos.RequireBufferRequest;
import org.apache.uniffle.proto.RssProtos.RequireBufferResponse;
import org.apache.uniffle.proto.ShuffleServerGrpc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class ShuffleServerGrpcClientTest {

  @Test
  void requirePreAllocationPreservesInvalidRequest() throws Exception {
    Server server =
        NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0))
            .addService(
                new ShuffleServerGrpc.ShuffleServerImplBase() {
                  @Override
                  public void requireBuffer(
                      RequireBufferRequest request,
                      StreamObserver<RequireBufferResponse> observer) {
                    observer.onNext(
                        RequireBufferResponse.newBuilder()
                            .setStatus(StatusCode.INVALID_REQUEST.toProto())
                            .build());
                    observer.onCompleted();
                  }
                })
            .build()
            .start();
    ShuffleServerGrpcClient client = new ShuffleServerGrpcClient("127.0.0.1", server.getPort());
    try {
      AtomicReference<StatusCode> status = new AtomicReference<>(StatusCode.INTERNAL_ERROR);
      assertThrows(
          NotRetryException.class,
          () ->
              client.requirePreAllocation(
                  "app1",
                  0,
                  Collections.emptyList(),
                  Collections.emptyList(),
                  1,
                  2,
                  0,
                  status,
                  null));
      assertEquals(StatusCode.INVALID_REQUEST, status.get());
    } finally {
      client.close();
      server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }
  }
}
