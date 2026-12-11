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

package org.apache.uniffle.server.block;

import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.apache.uniffle.server.ShuffleTaskInfo;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ShuffleBlockIdManagerConcurrencyTest {
  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  void concurrentCountingAndWriting(boolean partitioned) throws Exception {
    ShuffleBlockIdManager manager =
        partitioned ? new PartitionedShuffleBlockIdManager() : new DefaultShuffleBlockIdManager();
    manager.registerAppId("app");
    manager.registerAppId("other");
    ShuffleTaskInfo taskInfo = new ShuffleTaskInfo("app");
    manager.addFinishedBlockIds(
        new ShuffleTaskInfo("other"), "other", 0, Collections.singletonMap(0, new long[] {1}), 1);
    ExecutorService executor = Executors.newFixedThreadPool(3);
    CountDownLatch start = new CountDownLatch(1);
    try {
      final Future<?> writer =
          executor.submit(
              () -> {
                start.await();
                for (int i = 0; i < 2000; i++) {
                  // Distinct high words force the cumulative cardinality caches to grow.
                  manager.addFinishedBlockIds(
                      taskInfo,
                      "app",
                      i % 2,
                      Collections.singletonMap(0, new long[] {((long) i) << 32}),
                      1);
                }
                return null;
              });
      final Future<?> totalReader =
          executor.submit(
              () -> {
                start.await();
                for (int i = 0; i < 2000; i++) {
                  manager.getTotalBlockCount();
                }
                return null;
              });
      final Future<?> shuffleReader =
          executor.submit(
              () -> {
                start.await();
                for (int i = 0; i < 2000; i++) {
                  manager.getBlockCountByShuffleId("app", Arrays.asList(0, 1));
                }
                return null;
              });
      start.countDown();
      writer.get(30, TimeUnit.SECONDS);
      totalReader.get(30, TimeUnit.SECONDS);
      shuffleReader.get(30, TimeUnit.SECONDS);
      assertEquals(2001, manager.getTotalBlockCount());
      assertEquals(1000, manager.getBlockCountByShuffleId("app", Arrays.asList(0, 0)));
      assertEquals(2000, manager.getBlockCountByShuffleId("app", Arrays.asList(0, 1)));
      assertEquals(0, manager.getBlockCountByShuffleId("missing", Collections.singletonList(0)));
      manager.removeBlockIdByShuffleId("app", Collections.singletonList(0));
      assertEquals(1001, manager.getTotalBlockCount());
      manager.remove("app");
      assertEquals(1, manager.getTotalBlockCount());
    } finally {
      executor.shutdownNow();
    }
  }
}
