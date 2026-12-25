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

package org.apache.uniffle.common.util;

import java.io.IOException;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.stream.Stream;
import javax.net.ServerSocketFactory;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.apache.commons.lang3.StringUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.roaringbitmap.longlong.Roaring64NavigableMap;

import org.apache.uniffle.common.ShuffleServerInfo;
import org.apache.uniffle.common.config.RssBaseConf;
import org.apache.uniffle.common.config.RssConf;
import org.apache.uniffle.common.rpc.ServerInterface;

import static org.apache.uniffle.common.config.RssClientConf.RSS_CLIENT_EXTRA_JAVA_SYSTEM_PROPERTIES;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static uk.org.webcompere.systemstubs.SystemStubs.withEnvironmentVariable;

public class RssUtilsTest {

  @Test
  public void testCheckProcessedBlockIds() throws Exception {
    Roaring64NavigableMap exceptedBlockIds = new Roaring64NavigableMap();
    exceptedBlockIds.add(1);
    exceptedBlockIds.add(2);

    // case1: illegal should throw exception
    Set<Long> processedBlockIds = new HashSet<>();
    processedBlockIds.add(1L);
    processedBlockIds.add(2L);
    processedBlockIds.add(3L);

    try {
      RssUtils.checkProcessedBlockIds(exceptedBlockIds, processedBlockIds);
      fail();
    } catch (Exception e) {
      // ignore
    }

    // case2: legal invoke
    processedBlockIds = new HashSet<>();
    processedBlockIds.add(1L);
    processedBlockIds.add(2L);
    RssUtils.checkProcessedBlockIds(exceptedBlockIds, processedBlockIds);
  }

  @Test
  public void testGetPropertiesFromFile() {
    final String filePath =
        Objects.requireNonNull(getClass().getClassLoader().getResource("rss-defaults.conf"))
            .getFile();
    Map<String, String> properties = RssUtils.getPropertiesFromFile(filePath);
    assertEquals("12121", properties.get("rss.coordinator.port"));
    assertEquals("155", properties.get("rss.server.heartbeat.interval"));
    assertEquals("true", properties.get("rss.x.y.z"));
    assertEquals(
        "-XX:+PrintGCDetails-Dkey=value-Dnumbers=\"one two three\"",
        properties.get("rss.a.b.c.extraJavaOptions"));
  }

  @Test
  public void testGetHostIp() {
    try {
      String realIp = RssUtils.getHostIp();
      InetAddress ia = InetAddress.getByName(realIp);
      assertTrue(ia instanceof Inet4Address);
      assertFalse(ia.isLinkLocalAddress() || ia.isAnyLocalAddress() || ia.isLoopbackAddress());
      assertNotNull(NetworkInterface.getByInetAddress(ia));
      assertTrue(ia.isReachable(5000));
      withEnvironmentVariable("RSS_IP", "8.8.8.8")
          .execute(() -> assertEquals("8.8.8.8", RssUtils.getHostIp()));
      withEnvironmentVariable("RSS_IP", "xxxx")
          .execute(
              () -> {
                boolean isException = false;
                try {
                  RssUtils.getHostIp();
                } catch (Exception e) {
                  isException = true;
                }
                assertTrue(isException);
              });
      withEnvironmentVariable("RSS_IP", realIp).execute(RssUtils::getHostIp);
    } catch (Exception e) {
      fail(e.getMessage());
    }
  }

  @Test
  public void testStartServiceOnPortWithFallback() throws InterruptedException {
    // zero port should be delegated to the service, so the OS assigns an available port.
    MockServer mockServer = new MockServer();
    int port = 0;
    try {
      int actualPort =
          RssUtils.startServiceOnPortWithFallback(mockServer::startOnPort, "MockServer", port);
      assertEquals(0, mockServer.startPort);
      assertEquals(mockServer.serverSocket.getLocalPort(), actualPort);
      assertTrue(actualPort > 0);
    } finally {
      if (mockServer != null) {
        mockServer.stop();
      }
    }
    // error port test
    try {
      port = -1;
      RssUtils.startServiceOnPortWithFallback(mockServer::startOnPort, "MockServer", port);
    } catch (RuntimeException e) {
      assertTrue(e.toString().startsWith("java.lang.IllegalArgumentException: Bad service"));
    }
    // a specific port to start
    try {
      mockServer = new MockServer();
      port = 10000;
      int actualPort =
          RssUtils.startServiceOnPortWithFallback(mockServer::startOnPort, "MockServer", port);
      assertEquals(port, actualPort);
    } finally {
      if (mockServer != null) {
        mockServer.stop();
      }
    }

    // bind exception
    MockServer toStartSockServer = new MockServer();
    try {
      mockServer = new MockServer();
      port = 10000;
      int actualPort1 =
          RssUtils.startServiceOnPortWithFallback(mockServer::startOnPort, "MockServer", port);
      int actualPort2 =
          RssUtils.startServiceOnPortWithFallback(
              toStartSockServer::startOnPort, "MockServer", actualPort1);
      assertEquals(0, toStartSockServer.startPort);
      assertEquals(toStartSockServer.serverSocket.getLocalPort(), actualPort2);
      assertTrue(actualPort2 > 0);
      assertTrue(actualPort1 != actualPort2);
      toStartSockServer.stop();
      toStartSockServer = new MockServer();
      RssUtils.startServiceOnPortWithFallback(toStartSockServer::startOnPort, "MockServer", 0);
      assertEquals(0, toStartSockServer.startPort);
    } catch (RuntimeException e) {
      fail(e.getMessage());
    } finally {
      if (mockServer != null) {
        mockServer.stop();
      }
      if (toStartSockServer != null) {
        toStartSockServer.stop();
      }
    }
  }

  @Test
  public void testSerializeBitmap() throws Exception {
    Roaring64NavigableMap bitmap1 = Roaring64NavigableMap.bitmapOf(1, 2, 100, 10000);
    byte[] bytes = RssUtils.serializeBitMap(bitmap1);
    Roaring64NavigableMap bitmap2 = RssUtils.deserializeBitMap(bytes);
    assertEquals(bitmap1, bitmap2);
    assertEquals(Roaring64NavigableMap.bitmapOf(), RssUtils.deserializeBitMap(new byte[] {}));
  }

  @Test
  public void testCloneBitmap() {
    Roaring64NavigableMap bitmap1 = Roaring64NavigableMap.bitmapOf(1, 2, 100, 10000);
    Roaring64NavigableMap bitmap2 = RssUtils.cloneBitMap(bitmap1);
    assertNotSame(bitmap1, bitmap2);
    assertEquals(bitmap1, bitmap2);
  }

  @Test
  public void getMetricNameForHostNameTest() {
    assertEquals("a_b_c", RssUtils.getMetricNameForHostName("a.b.c"));
    assertEquals("a_b_c", RssUtils.getMetricNameForHostName("a-b-c"));
    assertEquals("a_b_c", RssUtils.getMetricNameForHostName("a.b-c"));
  }

  @Test
  public void testLoadExtentions() {
    List<String> exts = Collections.singletonList("Dummy");
    try {
      RssUtils.loadExtensions(RssUtilTestDummy.class, exts, 1);
    } catch (RuntimeException e) {
      assertTrue(e.getMessage().startsWith("java.lang.ClassNotFoundException: Dummy"));
    }
    exts =
        Collections.singletonList(
            "org.apache.uniffle.common.util.RssUtilsTest$RssUtilTestDummyFailNotSub");
    try {
      RssUtils.loadExtensions(RssUtilTestDummy.class, exts, 1);
    } catch (RuntimeException e) {
      assertTrue(
          e.getMessage()
              .contains(
                  "RssUtilTestDummyFailNotSub is not subclass of "
                      + "org.apache.uniffle.common.util.RssUtilsTest$RssUtilTestDummy"));
    }
    exts =
        Collections.singletonList(
            "org.apache.uniffle.common.util.RssUtilsTest$RssUtilTestDummyNoConstructor");
    try {
      RssUtils.loadExtensions(RssUtilTestDummy.class, exts, "Test");
    } catch (RuntimeException e) {
      assertTrue(e.getMessage().contains("RssUtilTestDummyNoConstructor.<init>()"));
    }
    exts =
        Collections.singletonList(
            "org.apache.uniffle.common.util.RssUtilsTest$RssUtilTestDummySuccess");
    String testStr = String.valueOf(new Random().nextInt());
    List<RssUtilTestDummy> extsObjs =
        RssUtils.loadExtensions(RssUtilTestDummy.class, exts, testStr);
    assertEquals(1, extsObjs.size());
    assertEquals(testStr, extsObjs.get(0).get());
  }

  public static Stream<Arguments> testBlockIdLayouts() {
    return Stream.of(
        Arguments.of(BlockIdLayout.DEFAULT), Arguments.of(BlockIdLayout.from(20, 21, 22)));
  }

  @ParameterizedTest
  @MethodSource("testBlockIdLayouts")
  public void testShuffleBitmapToPartitionBitmap(BlockIdLayout layout) {
    Roaring64NavigableMap partition1Bitmap =
        Roaring64NavigableMap.bitmapOf(
            layout.getBlockId(0, 0, 0),
            layout.getBlockId(1, 0, 0),
            layout.getBlockId(0, 0, 1),
            layout.getBlockId(1, 0, 1));
    Roaring64NavigableMap partition2Bitmap =
        Roaring64NavigableMap.bitmapOf(
            layout.getBlockId(0, 1, 0),
            layout.getBlockId(1, 1, 0),
            layout.getBlockId(0, 1, 1),
            layout.getBlockId(1, 1, 1));
    Roaring64NavigableMap shuffleBitmap = Roaring64NavigableMap.bitmapOf();
    shuffleBitmap.or(partition1Bitmap);
    shuffleBitmap.or(partition2Bitmap);
    assertEquals(8, shuffleBitmap.getLongCardinality());
    Map<Integer, Roaring64NavigableMap> toPartitionBitmap =
        RssUtils.generatePartitionToBitmap(shuffleBitmap, 0, 2, layout);
    assertEquals(2, toPartitionBitmap.size());
    assertEquals(partition1Bitmap, toPartitionBitmap.get(0));
    assertEquals(partition2Bitmap, toPartitionBitmap.get(1));
  }

  @Test
  public void testGenerateServerToPartitions() {
    Map<Integer, List<ShuffleServerInfo>> partitionToServers = Maps.newHashMap();
    ShuffleServerInfo server1 = new ShuffleServerInfo("server1", "0.0.0.1", 100);
    ShuffleServerInfo server2 = new ShuffleServerInfo("server2", "0.0.0.2", 200);
    ShuffleServerInfo server3 = new ShuffleServerInfo("server3", "0.0.0.3", 300);
    ShuffleServerInfo server4 = new ShuffleServerInfo("server4", "0.0.0.4", 400);
    partitionToServers.put(1, Lists.newArrayList(server1, server2));
    partitionToServers.put(2, Lists.newArrayList(server3, server4));
    partitionToServers.put(3, Lists.newArrayList(server1, server2));
    partitionToServers.put(4, Lists.newArrayList(server3, server4));
    Map<ShuffleServerInfo, Set<Integer>> serverToPartitions =
        RssUtils.generateServerToPartitions(partitionToServers);
    assertEquals(4, serverToPartitions.size());
    assertEquals(serverToPartitions.get(server1), Sets.newHashSet(1, 3));
    assertEquals(serverToPartitions.get(server2), Sets.newHashSet(1, 3));
    assertEquals(serverToPartitions.get(server3), Sets.newHashSet(2, 4));
    assertEquals(serverToPartitions.get(server4), Sets.newHashSet(2, 4));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "application_1699999999999_0001",
        "app-1",
        "local-1699999999999",
        "job_1699999999999_0001",
        "app@RemoteMerge",
        " app-1",
        "app with space"
      })
  public void testValidAppId(String appId) {
    assertTrue(RssUtils.isValidAppId(appId));
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(
      strings = {
        "",
        " ",
        ".",
        "..",
        "...",
        ".. ",
        ".hidden",
        "  .hidden",
        "\u2003.hidden",
        "../app",
        "a/../../app",
        "/app",
        "app/",
        "a/b",
        "a\\b",
        "app\n",
        "app\r\nfake log line",
        "app\t",
        "app\u0000"
      })
  public void testInvalidAppId(String appId) {
    assertFalse(RssUtils.isValidAppId(appId));
  }

  @Test
  public void testAppIdLengthLimit() {
    // the limit is the one of a directory name of the file systems, which is counted in bytes
    assertTrue(RssUtils.isValidAppId(StringUtils.repeat('a', 255)));
    assertFalse(RssUtils.isValidAppId(StringUtils.repeat('a', 256)));
    // 85 CJK chars are 255 bytes in UTF-8, and one more is over the limit
    assertTrue(RssUtils.isValidAppId(StringUtils.repeat('中', 85)));
    assertFalse(RssUtils.isValidAppId(StringUtils.repeat('中', 86)));
    // 127 chars of two bytes are 254 bytes, and one more is over the limit
    assertTrue(RssUtils.isValidAppId(StringUtils.repeat('é', 127)));
    assertFalse(RssUtils.isValidAppId(StringUtils.repeat('é', 128)));
    // a surrogate pair takes four bytes: 63 pairs with 3 ASCII chars are 255 bytes
    String surrogatePairs = StringUtils.repeat(new String(Character.toChars(0x1F600)), 63);
    assertTrue(RssUtils.isValidAppId(surrogatePairs + "abc"));
    assertFalse(RssUtils.isValidAppId(surrogatePairs + "abcd"));
  }

  @Test
  public void testUnpairedSurrogatesAreInvalidAppIds() {
    assertFalse(RssUtils.isValidAppId("app" + (char) 0xD83D));
    assertFalse(RssUtils.isValidAppId((char) 0xDC00 + "app"));
  }

  @Test
  public void testSettingProperties() {
    RssConf conf = new RssConf();
    conf.set(RSS_CLIENT_EXTRA_JAVA_SYSTEM_PROPERTIES, Arrays.asList("k1=v1", "k2=v2"));

    assertNull(System.getProperty("k1"));
    assertNull(System.getProperty("k2"));
    RssUtils.setExtraJavaProperties(conf);
    assertEquals("v1", System.getProperty("k1"));
    assertEquals("v2", System.getProperty("k2"));
  }

  @Test
  public void testGetConfiguredLocalDirs() throws Exception {
    RssConf conf = new RssConf();
    withEnvironmentVariable(RssUtils.RSS_LOCAL_DIR_KEY, "/path/a")
        .execute(
            () -> {
              assertEquals(
                  Collections.singletonList("/path/a"), RssUtils.getConfiguredLocalDirs(conf));
            });

    withEnvironmentVariable(RssUtils.RSS_LOCAL_DIR_KEY, "/path/a,/path/b")
        .execute(
            () -> {
              assertEquals(
                  Arrays.asList("/path/a", "/path/b"), RssUtils.getConfiguredLocalDirs(conf));
            });

    withEnvironmentVariable(RssUtils.RSS_LOCAL_DIR_KEY, null)
        .execute(
            () -> {
              assertNull(RssUtils.getConfiguredLocalDirs(conf));
              conf.set(RssBaseConf.RSS_STORAGE_BASE_PATH, Arrays.asList("/path/a", "/path/b"));
              assertEquals(
                  Arrays.asList("/path/a", "/path/b"), RssUtils.getConfiguredLocalDirs(conf));
            });
  }

  interface RssUtilTestDummy {
    String get();
  }

  public static class RssUtilTestDummyFailNotSub {
    public RssUtilTestDummyFailNotSub() {}
  }

  public static class RssUtilTestDummyNoConstructor implements RssUtilTestDummy {
    public RssUtilTestDummyNoConstructor(int a) {}

    public String get() {
      return null;
    }
  }

  public static class RssUtilTestDummySuccess implements RssUtilTestDummy {
    private final String s;

    public RssUtilTestDummySuccess(String s) {
      this.s = s;
    }

    public String get() {
      return s;
    }
  }

  public static class MockServer implements ServerInterface {

    ServerSocket serverSocket;
    int startPort = -1;

    @Override
    public int start() throws IOException {
      return startOnPort(0);
    }

    int startOnPort(int port) throws IOException {
      startPort = port;
      serverSocket =
          ServerSocketFactory.getDefault()
              .createServerSocket(port, 1, InetAddress.getByName("localhost"));
      new Thread(
              () -> {
                Socket accept;
                try {
                  accept = serverSocket.accept();
                  accept.close();
                } catch (IOException e) {
                  // e.printStackTrace();
                }
              })
          .start();
      return serverSocket.getLocalPort();
    }

    @Override
    public void stop() throws InterruptedException {
      if (serverSocket != null && !serverSocket.isClosed()) {
        try {
          serverSocket.close();
        } catch (IOException e) {
          // e.printStackTrace();
        }
      }
    }

    @Override
    public void blockUntilShutdown() throws InterruptedException {
      // not implement
    }
  }
}
