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

package org.apache.uniffle.server;

import java.lang.reflect.Field;
import java.util.Collections;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import org.apache.uniffle.client.request.RssSendHeartBeatRequest;
import org.apache.uniffle.common.ServerStatus;
import org.apache.uniffle.server.storage.StorageManager;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class RegisterHeartBeatTest {
  @Test
  void metricsFailureDoesNotPreventHeartbeat() throws Exception {
    ShuffleServerConf conf = new ShuffleServerConf();
    conf.setString(ShuffleServerConf.RSS_COORDINATOR_QUORUM, "localhost:19999");
    conf.setLong(ShuffleServerConf.SERVER_HEARTBEAT_DELAY, 0L);
    conf.setLong(ShuffleServerConf.SERVER_HEARTBEAT_INTERVAL, 100L);
    ShuffleServer server = mock(ShuffleServer.class);
    when(server.getShuffleServerConf()).thenReturn(conf);
    Field field = ShuffleServer.class.getDeclaredField("shuffleServerConf");
    field.setAccessible(true);
    field.set(server, conf);
    doCallRealMethod().when(server).getDisplayMetrics();
    when(server.getId()).thenReturn("server");
    when(server.getIp()).thenReturn("localhost");
    when(server.getTags()).thenReturn(Collections.emptySet());
    when(server.getServerStatus()).thenReturn(ServerStatus.ACTIVE);
    StorageManager storage = mock(StorageManager.class);
    when(storage.getStorageInfo()).thenReturn(Collections.emptyMap());
    when(server.getStorageManager()).thenReturn(storage);
    RegisterHeartBeat heartbeat = spy(new RegisterHeartBeat(server));
    doReturn(true).when(heartbeat).sendHeartBeat(any(RssSendHeartBeatRequest.class));
    try {
      ShuffleServerMetrics.clear();
      ShuffleServerMetrics.register(conf);
      ShuffleServerMetrics.addLabeledGauge(
          "broken_metric",
          () -> {
            throw new ArrayIndexOutOfBoundsException("broken metric");
          });
      heartbeat.startHeartBeat();
      ArgumentCaptor<RssSendHeartBeatRequest> request =
          ArgumentCaptor.forClass(RssSendHeartBeatRequest.class);
      verify(heartbeat, timeout(5000).atLeast(2)).sendHeartBeat(request.capture());
      assertTrue(request.getValue().getDisplayMetrics().isEmpty());
    } finally {
      heartbeat.shutdown();
      ShuffleServerMetrics.clear();
    }
  }
}
