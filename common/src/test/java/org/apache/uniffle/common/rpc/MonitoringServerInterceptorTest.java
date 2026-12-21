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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import com.google.protobuf.Empty;
import io.grpc.CallOptions;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.StreamObserver;
import io.prometheus.client.CollectorRegistry;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;

import org.apache.uniffle.common.config.RssBaseConf;
import org.apache.uniffle.common.config.RssConf;
import org.apache.uniffle.common.metrics.GRPCMetrics;
import org.apache.uniffle.common.util.Constants;
import org.apache.uniffle.proto.CoordinatorServerGrpc;
import org.apache.uniffle.proto.RssProtos.CheckServiceAvailableResponse;

import static org.apache.uniffle.common.config.RssBaseConf.RPC_METRICS_ENABLED;
import static org.apache.uniffle.common.config.RssBaseConf.RPC_SERVER_PORT;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class MonitoringServerInterceptorTest {

  private static final String METHOD_NAME =
      CoordinatorServerGrpc.getCheckServiceAvailableMethod().getBareMethodName();

  @Test
  public void testNormalAndErrorRpc() throws Exception {
    GRPCMetrics grpcMetrics = createMetrics();
    CountDownLatch entered = new CountDownLatch(1);
    CountDownLatch release = new CountDownLatch(1);
    AtomicInteger callCount = new AtomicInteger(0);
    CoordinatorServerGrpc.CoordinatorServerImplBase service =
        new CoordinatorServerGrpc.CoordinatorServerImplBase() {
          @Override
          public void checkServiceAvailable(
              Empty request, StreamObserver<CheckServiceAvailableResponse> responseObserver) {
            if (callCount.incrementAndGet() == 1) {
              entered.countDown();
              try {
                assertTrue(release.await(5, TimeUnit.SECONDS));
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
              }
              responseObserver.onNext(CheckServiceAvailableResponse.getDefaultInstance());
              responseObserver.onCompleted();
            } else {
              responseObserver.onError(
                  Status.INVALID_ARGUMENT.withDescription("invalid").asRuntimeException());
            }
          }
        };

    GrpcServer server = startServer(grpcMetrics, service);
    ManagedChannel channel = createChannel(server.getPort());
    ExecutorService clientExecutor = Executors.newSingleThreadExecutor();
    try {
      CoordinatorServerGrpc.CoordinatorServerBlockingStub stub =
          CoordinatorServerGrpc.newBlockingStub(channel);

      final Future<CheckServiceAvailableResponse> future =
          clientExecutor.submit(() -> stub.checkServiceAvailable(Empty.getDefaultInstance()));
      assertTrue(entered.await(5, TimeUnit.SECONDS));
      assertOpenGauges(grpcMetrics, 1);

      release.countDown();
      future.get(5, TimeUnit.SECONDS);
      assertOpenGauges(grpcMetrics, 0);
      assertEquals(1, grpcMetrics.getCounterGrpcTotal().get());

      StatusRuntimeException ex =
          assertThrows(
              StatusRuntimeException.class,
              () -> stub.checkServiceAvailable(Empty.getDefaultInstance()));
      assertEquals(Status.Code.INVALID_ARGUMENT, ex.getStatus().getCode());
      assertOpenGauges(grpcMetrics, 0);
      assertEquals(2, grpcMetrics.getCounterGrpcTotal().get());
    } finally {
      clientExecutor.shutdownNow();
      shutdownChannelAndServer(channel, server);
    }
    assertOpenGauges(grpcMetrics, 0);
  }

  @Test
  public void testClientCancelledWhileHandlerInFlightNoDoubleDecrement() throws Exception {
    GRPCMetrics grpcMetrics = createMetrics();
    CountDownLatch handlerEntered = new CountDownLatch(1);
    AtomicReference<StreamObserver<CheckServiceAvailableResponse>> observerRef =
        new AtomicReference<>();
    CoordinatorServerGrpc.CoordinatorServerImplBase service =
        new CoordinatorServerGrpc.CoordinatorServerImplBase() {
          @Override
          public void checkServiceAvailable(
              Empty request, StreamObserver<CheckServiceAvailableResponse> responseObserver) {
            // Return without closing to simulate async processing while the client cancels.
            observerRef.set(responseObserver);
            handlerEntered.countDown();
          }
        };

    GrpcServer server = startServer(grpcMetrics, service);
    ManagedChannel channel = createChannel(server.getPort());
    try {
      ClientCall<Empty, CheckServiceAvailableResponse> clientCall =
          channel.newCall(
              CoordinatorServerGrpc.getCheckServiceAvailableMethod(), CallOptions.DEFAULT);
      clientCall.start(new ClientCall.Listener<CheckServiceAvailableResponse>() {}, new Metadata());
      clientCall.sendMessage(Empty.getDefaultInstance());
      clientCall.halfClose();

      assertTrue(handlerEntered.await(5, TimeUnit.SECONDS));
      assertOpenGauges(grpcMetrics, 1);

      clientCall.cancel("cancelled while in flight", null);
      Awaitility.await()
          .atMost(5, TimeUnit.SECONDS)
          .untilAsserted(() -> assertOpenGauges(grpcMetrics, 0));

      observerRef.get().onNext(CheckServiceAvailableResponse.getDefaultInstance());
      observerRef.get().onCompleted();
      assertOpenGauges(grpcMetrics, 0);
      assertEquals(1, grpcMetrics.getCounterGrpcTotal().get());
    } finally {
      shutdownChannelAndServer(channel, server);
    }
  }

  @Test
  public void testUncaughtThrowableInServiceHandler() throws Exception {
    GRPCMetrics grpcMetrics = createMetrics();
    AtomicInteger callCount = new AtomicInteger(0);
    CoordinatorServerGrpc.CoordinatorServerImplBase service =
        new CoordinatorServerGrpc.CoordinatorServerImplBase() {
          @Override
          public void checkServiceAvailable(
              Empty request, StreamObserver<CheckServiceAvailableResponse> responseObserver) {
            if (callCount.incrementAndGet() == 1) {
              throw new RuntimeException("unexpected runtime failure");
            }
            throw new AssertionError("unexpected handler error");
          }
        };

    GrpcServer server = startServer(grpcMetrics, service);
    ManagedChannel channel = createChannel(server.getPort());
    try {
      CoordinatorServerGrpc.CoordinatorServerBlockingStub stub =
          CoordinatorServerGrpc.newBlockingStub(channel);

      StatusRuntimeException runtimeEx =
          assertThrows(
              StatusRuntimeException.class,
              () -> stub.checkServiceAvailable(Empty.getDefaultInstance()));
      assertEquals(Status.Code.UNKNOWN, runtimeEx.getStatus().getCode());
      assertOpenGauges(grpcMetrics, 0);

      StatusRuntimeException errorEx =
          assertThrows(
              StatusRuntimeException.class,
              () -> stub.checkServiceAvailable(Empty.getDefaultInstance()));
      assertEquals(Status.Code.UNKNOWN, errorEx.getStatus().getCode());
      assertOpenGauges(grpcMetrics, 0);
      assertEquals(2, grpcMetrics.getCounterGrpcTotal().get());
    } finally {
      shutdownChannelAndServer(channel, server);
    }
    assertOpenGauges(grpcMetrics, 0);
  }

  @Test
  public void testStartCallFailure() throws Exception {
    GRPCMetrics grpcMetrics = createMetrics();
    ServerInterceptor failingInterceptor =
        new ServerInterceptor() {
          @Override
          public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
              ServerCall<ReqT, RespT> call, Metadata headers, ServerCallHandler<ReqT, RespT> next) {
            throw new IllegalStateException("interceptor failure");
          }
        };

    GrpcServer server =
        startServer(
            grpcMetrics,
            new CoordinatorServerGrpc.CoordinatorServerImplBase() {},
            failingInterceptor);
    ManagedChannel channel = createChannel(server.getPort());
    try {
      CoordinatorServerGrpc.CoordinatorServerBlockingStub stub =
          CoordinatorServerGrpc.newBlockingStub(channel);

      assertThrows(
          StatusRuntimeException.class,
          () -> stub.checkServiceAvailable(Empty.getDefaultInstance()));
      assertOpenGauges(grpcMetrics, 0);
      assertEquals(1, grpcMetrics.getCounterGrpcTotal().get());
    } finally {
      shutdownChannelAndServer(channel, server);
    }
  }

  @Test
  public void testDecrementOnceOrderAndListenerExceptionSafety() {
    GRPCMetrics grpcMetrics = createMetrics();
    MonitoringServerInterceptor interceptor = new MonitoringServerInterceptor(grpcMetrics);

    AtomicBoolean observedZeroDuringDelegateClose = new AtomicBoolean(false);
    AtomicInteger closeCount = new AtomicInteger(0);
    NoopServerCall serverCall =
        new NoopServerCall() {
          @Override
          public void close(Status status, Metadata trailers) {
            if (closeCount.incrementAndGet() == 1) {
              observedZeroDuringDelegateClose.set(
                  grpcMetrics.getGaugeGrpcOpen().get() == 0
                      && grpcMetrics.getGaugeMap().get(METHOD_NAME).get() == 0);
            } else {
              throw new IllegalStateException("call already closed");
            }
          }
        };
    final ServerCall<?, ?>[] wrappedCallHolder = new ServerCall<?, ?>[1];
    final ServerCall.Listener<Empty> listener =
        interceptor.interceptCall(
            serverCall,
            new Metadata(),
            (call, headers) -> {
              wrappedCallHolder[0] = call;
              return new ServerCall.Listener<Empty>() {};
            });
    assertOpenGauges(grpcMetrics, 1);

    wrappedCallHolder[0].close(Status.OK, new Metadata());
    assertTrue(observedZeroDuringDelegateClose.get());
    assertOpenGauges(grpcMetrics, 0);

    assertThrows(
        IllegalStateException.class, () -> wrappedCallHolder[0].close(Status.OK, new Metadata()));
    listener.onComplete();
    listener.onCancel();
    assertOpenGauges(grpcMetrics, 0);

    assertCallbackFailureDecrementsOnce(
        interceptor,
        grpcMetrics,
        new ServerCall.Listener<Empty>() {
          @Override
          public void onMessage(Empty message) {
            throw new AssertionError("onMessage error");
          }
        },
        AssertionError.class,
        l -> l.onMessage(Empty.getDefaultInstance()));

    assertCallbackFailureDecrementsOnce(
        interceptor,
        grpcMetrics,
        new ServerCall.Listener<Empty>() {
          @Override
          public void onHalfClose() {
            throw new RuntimeException("onHalfClose boom");
          }
        },
        RuntimeException.class,
        ServerCall.Listener::onHalfClose);

    assertCallbackFailureDecrementsOnce(
        interceptor,
        grpcMetrics,
        new ServerCall.Listener<Empty>() {
          @Override
          public void onReady() {
            throw new AssertionError("onReady error");
          }
        },
        AssertionError.class,
        ServerCall.Listener::onReady);

    assertCallbackFailureDecrementsOnce(
        interceptor,
        grpcMetrics,
        new ServerCall.Listener<Empty>() {
          @Override
          public void onComplete() {
            throw new RuntimeException("onComplete boom");
          }
        },
        RuntimeException.class,
        ServerCall.Listener::onComplete);

    assertCallbackFailureDecrementsOnce(
        interceptor,
        grpcMetrics,
        new ServerCall.Listener<Empty>() {
          @Override
          public void onCancel() {
            throw new RuntimeException("onCancel boom");
          }
        },
        RuntimeException.class,
        ServerCall.Listener::onCancel);

    assertNull(
        interceptor.interceptCall(new NoopServerCall(), new Metadata(), (call, headers) -> null));
    assertOpenGauges(grpcMetrics, 0);
  }

  private static void assertCallbackFailureDecrementsOnce(
      MonitoringServerInterceptor interceptor,
      GRPCMetrics grpcMetrics,
      ServerCall.Listener<Empty> delegate,
      Class<? extends Throwable> expectedThrowable,
      Consumer<ServerCall.Listener<Empty>> trigger) {
    ServerCall.Listener<Empty> listener =
        interceptor.interceptCall(
            new NoopServerCall(), new Metadata(), (call, headers) -> delegate);
    assertOpenGauges(grpcMetrics, 1);
    assertThrows(expectedThrowable, () -> trigger.accept(listener));
    assertOpenGauges(grpcMetrics, 0);
    // Subsequent terminal callbacks must not decrement a second time.
    try {
      listener.onComplete();
    } catch (Throwable ignored) {
      // Expected when delegate.onComplete() itself throws.
    }
    try {
      listener.onCancel();
    } catch (Throwable ignored) {
      // Expected when delegate.onCancel() itself throws.
    }
    assertOpenGauges(grpcMetrics, 0);
  }

  private static void assertOpenGauges(GRPCMetrics grpcMetrics, double expected) {
    assertEquals(expected, grpcMetrics.getGaugeGrpcOpen().get());
    assertEquals(expected, grpcMetrics.getGaugeMap().get(METHOD_NAME).get());
  }

  private static GRPCMetrics createMetrics() {
    GRPCMetrics metrics =
        new GRPCMetrics(new RssConf(), Constants.COORDINATOR_TAG) {
          @Override
          public void registerMetrics() {
            gaugeMap.putIfAbsent(
                METHOD_NAME, metricsManager.addLabeledGauge("grpc_" + METHOD_NAME));
            counterMap.putIfAbsent(
                METHOD_NAME, metricsManager.addLabeledCounter("grpc_" + METHOD_NAME + "_total"));
          }
        };
    metrics.register(new CollectorRegistry(true));
    return metrics;
  }

  private static GrpcServer startServer(
      GRPCMetrics grpcMetrics,
      CoordinatorServerGrpc.CoordinatorServerImplBase service,
      ServerInterceptor... interceptors)
      throws Exception {
    RssBaseConf conf = new RssBaseConf();
    conf.set(RPC_SERVER_PORT, 0);
    conf.set(RPC_METRICS_ENABLED, true);
    GrpcServer server =
        GrpcServer.Builder.newBuilder()
            .conf(conf)
            .grpcMetrics(grpcMetrics)
            .addService(service, interceptors)
            .build();
    server.start();
    return server;
  }

  private static ManagedChannel createChannel(int port) {
    return NettyChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build();
  }

  private static void shutdownChannelAndServer(ManagedChannel channel, GrpcServer server)
      throws InterruptedException {
    channel.shutdownNow();
    channel.awaitTermination(5, TimeUnit.SECONDS);
    server.stop();
  }

  private static class NoopServerCall extends ServerCall<Empty, CheckServiceAvailableResponse> {
    @Override
    public void request(int numMessages) {}

    @Override
    public void sendHeaders(Metadata headers) {}

    @Override
    public void sendMessage(CheckServiceAvailableResponse message) {}

    @Override
    public void close(Status status, Metadata trailers) {}

    @Override
    public boolean isCancelled() {
      return false;
    }

    @Override
    public MethodDescriptor<Empty, CheckServiceAvailableResponse> getMethodDescriptor() {
      return CoordinatorServerGrpc.getCheckServiceAvailableMethod();
    }
  }
}
