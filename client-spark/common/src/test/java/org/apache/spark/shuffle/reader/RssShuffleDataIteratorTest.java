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

package org.apache.spark.shuffle.reader;

import java.io.DataInputStream;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import scala.Tuple2;
import scala.collection.Iterator;
import scala.collection.Iterator$;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.fs.Path;
import org.apache.spark.SparkConf;
import org.apache.spark.executor.ShuffleReadMetrics;
import org.apache.spark.serializer.DeserializationStream;
import org.apache.spark.serializer.KryoSerializer;
import org.apache.spark.serializer.Serializer;
import org.apache.spark.serializer.SerializerInstance;
import org.apache.spark.shuffle.RssSparkConfig;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.roaringbitmap.longlong.Roaring64NavigableMap;

import org.apache.uniffle.client.api.ShuffleReadClient;
import org.apache.uniffle.client.factory.ShuffleClientFactory;
import org.apache.uniffle.client.impl.ShuffleReadClientImpl;
import org.apache.uniffle.client.response.CompressedShuffleBlock;
import org.apache.uniffle.client.response.DecompressedShuffleBlock;
import org.apache.uniffle.common.ClientType;
import org.apache.uniffle.common.ShufflePartitionedBlock;
import org.apache.uniffle.common.ShuffleServerInfo;
import org.apache.uniffle.common.compression.Codec;
import org.apache.uniffle.common.config.RssConf;
import org.apache.uniffle.common.exception.RssFetchFailedException;
import org.apache.uniffle.common.util.BlockIdLayout;
import org.apache.uniffle.common.util.ChecksumUtils;
import org.apache.uniffle.shuffle.ShuffleReadTaskStats;
import org.apache.uniffle.storage.handler.impl.HadoopShuffleWriteHandler;
import org.apache.uniffle.storage.util.StorageType;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class RssShuffleDataIteratorTest extends AbstractRssReaderTest {

  private static final Serializer KRYO_SERIALIZER = new KryoSerializer(new SparkConf(false));
  private static final String EXPECTED_EXCEPTION_MESSAGE = "Exception should be thrown";

  private ShuffleServerInfo ssi1 = new ShuffleServerInfo("host1-0", "host1", 0);
  private ShuffleServerInfo ssi2 = new ShuffleServerInfo("host2-0", "host2", 0);

  public static Stream<Arguments> testBlockIdLayouts() {
    return Stream.of(
        Arguments.of(BlockIdLayout.DEFAULT), Arguments.of(BlockIdLayout.from(20, 21, 22)));
  }

  @Test
  public void readBytesMetricTestWithOverlappingDecompression() throws Exception {
    String basePath = HDFS_URI + "readBytesMetricTestWithOverlappingDecompression";
    HadoopShuffleWriteHandler writeHandler =
        new HadoopShuffleWriteHandler("appId", 0, 0, 1, basePath, ssi1.getId(), conf);
    Map<String, String> expectedData = Maps.newHashMap();
    Roaring64NavigableMap blockIdBitmap = Roaring64NavigableMap.bitmapOf();
    Roaring64NavigableMap taskIdBitmap = Roaring64NavigableMap.bitmapOf(0);
    List<ShufflePartitionedBlock> blocksWritten =
        writeTestData(
            writeHandler,
            2,
            5,
            BlockIdLayout.DEFAULT,
            expectedData,
            blockIdBitmap,
            "key",
            KRYO_SERIALIZER,
            0,
            true);
    long writtenBytes =
        blocksWritten.stream().map(x -> x.getDataLength()).reduce((a, b) -> a + b).get();

    ShuffleReadMetrics readMetrics = new ShuffleReadMetrics();
    RssShuffleDataIterator rssShuffleDataIterator =
        getDataIterator(
            basePath,
            blockIdBitmap,
            taskIdBitmap,
            Lists.newArrayList(ssi1),
            true,
            readMetrics,
            true);
    validateResult(rssShuffleDataIterator, expectedData, 10);

    // case1: validate the reader side bytes whether to be consistent with the written bytes
    assertEquals(writtenBytes, readMetrics.remoteBytesRead());
    assertEquals(10, readMetrics.recordsRead());
  }

  @ParameterizedTest
  @MethodSource("testBlockIdLayouts")
  public void readTest1(BlockIdLayout layout) throws Exception {
    String basePath = HDFS_URI + "readTest1";
    HadoopShuffleWriteHandler writeHandler =
        new HadoopShuffleWriteHandler("appId", 0, 0, 1, basePath, ssi1.getId(), conf);

    Map<String, String> expectedData = Maps.newHashMap();
    Roaring64NavigableMap blockIdBitmap = Roaring64NavigableMap.bitmapOf();
    Roaring64NavigableMap taskIdBitmap = Roaring64NavigableMap.bitmapOf(0);
    writeTestData(
        writeHandler, 2, 5, layout, expectedData, blockIdBitmap, "key", KRYO_SERIALIZER, 0);

    RssShuffleDataIterator rssShuffleDataIterator =
        getDataIterator(basePath, blockIdBitmap, taskIdBitmap, Lists.newArrayList(ssi1));

    validateResult(rssShuffleDataIterator, expectedData, 10);

    blockIdBitmap.add(layout.getBlockId(layout.maxSequenceNo, 0, 0));
    rssShuffleDataIterator =
        getDataIterator(basePath, blockIdBitmap, taskIdBitmap, Lists.newArrayList(ssi1));
    int recNum = 0;
    try {
      // can't find all expected block id, data loss
      while (rssShuffleDataIterator.hasNext()) {
        rssShuffleDataIterator.next();
        recNum++;
      }
      fail(EXPECTED_EXCEPTION_MESSAGE);
    } catch (Exception e) {
      assertTrue(e.getMessage().startsWith("Blocks read inconsistent:"));
    }
    assertEquals(10, recNum);
  }

  private RssShuffleDataIterator getDataIterator(
      String basePath,
      Roaring64NavigableMap blockIdBitmap,
      Roaring64NavigableMap taskIdBitmap,
      List<ShuffleServerInfo> serverInfos) {
    return getDataIterator(
        basePath, blockIdBitmap, taskIdBitmap, serverInfos, true, new ShuffleReadMetrics(), false);
  }

  private RssShuffleDataIterator getDataIterator(
      String basePath,
      Roaring64NavigableMap blockIdBitmap,
      Roaring64NavigableMap taskIdBitmap,
      List<ShuffleServerInfo> serverInfos,
      boolean compress,
      ShuffleReadMetrics metrics,
      boolean isOverlappingDecompression) {
    ShuffleReadClientImpl readClient =
        ShuffleClientFactory.newReadBuilder()
            .clientType(ClientType.GRPC)
            .storageType(StorageType.HDFS.name())
            .appId("appId")
            .shuffleId(0)
            .partitionId(1)
            .indexReadLimit(100)
            .partitionNumPerRange(2)
            .partitionNum(10)
            .readBufferSize(10000)
            .basePath(basePath)
            .blockIdBitmap(blockIdBitmap)
            .taskIdBitmap(taskIdBitmap)
            .shuffleServerInfoList(Lists.newArrayList(serverInfos))
            .overlappingDecompressionEnabled(isOverlappingDecompression)
            .codec(Codec.newInstance(new RssConf()).get())
            .overlappingDecompressionThreadNum(1)
            .build();
    RssConf rc;
    if (!compress) {
      SparkConf sc = new SparkConf();
      sc.set(RssSparkConfig.SPARK_SHUFFLE_COMPRESS_KEY, String.valueOf(false));
      rc = RssSparkConfig.toRssConf(sc);
    } else {
      rc = new RssConf();
    }
    return new RssShuffleDataIterator(KRYO_SERIALIZER, readClient, metrics, rc);
  }

  @Test
  public void readTest2() throws Exception {
    readTestCompressOrNot("readTest2", true);
  }

  @Test
  public void readTest3() throws Exception {
    String basePath = HDFS_URI + "readTest3";
    HadoopShuffleWriteHandler writeHandler1 =
        new HadoopShuffleWriteHandler("appId", 0, 0, 1, basePath, ssi1.getId(), conf);
    HadoopShuffleWriteHandler writeHandler2 =
        new HadoopShuffleWriteHandler("appId", 0, 0, 1, basePath, ssi2.getId(), conf);

    Map<String, String> expectedData = Maps.newHashMap();
    Roaring64NavigableMap blockIdBitmap = Roaring64NavigableMap.bitmapOf();
    final Roaring64NavigableMap taskIdBitmap = Roaring64NavigableMap.bitmapOf(0);
    writeTestData(writeHandler1, 2, 5, expectedData, blockIdBitmap, "key1", KRYO_SERIALIZER, 0);
    writeTestData(writeHandler2, 2, 5, expectedData, blockIdBitmap, "key2", KRYO_SERIALIZER, 0);

    // duplicate file created, it should be used in product environment
    String shuffleFolder = basePath + "/appId/0/0-1";
    String ssi1Prefix = shuffleFolder + "/" + ssi1.getId();
    String ssi2Prefix = shuffleFolder + "/" + ssi2.getId();
    FileUtil.copy(
        fs, new Path(ssi1Prefix + "_0.data"), fs, new Path(ssi1Prefix + "_0.cp.data"), false, conf);
    FileUtil.copy(
        fs,
        new Path(ssi1Prefix + "_0.index"),
        fs,
        new Path(ssi1Prefix + "_0.cp.index"),
        false,
        conf);
    FileUtil.copy(
        fs, new Path(ssi2Prefix + "_0.data"), fs, new Path(ssi2Prefix + "_0.cp.data"), false, conf);
    FileUtil.copy(
        fs,
        new Path(ssi2Prefix + "_0.index"),
        fs,
        new Path(ssi2Prefix + "_0.cp.index"),
        false,
        conf);

    RssShuffleDataIterator rssShuffleDataIterator =
        getDataIterator(basePath, blockIdBitmap, taskIdBitmap, Lists.newArrayList(ssi1, ssi2));

    validateResult(rssShuffleDataIterator, expectedData, 20);
  }

  @Test
  public void readTest4() throws Exception {
    String basePath = HDFS_URI + "readTest4";
    HadoopShuffleWriteHandler writeHandler =
        new HadoopShuffleWriteHandler("appId", 0, 0, 1, basePath, ssi1.getId(), conf);

    Map<String, String> expectedData = Maps.newHashMap();
    Roaring64NavigableMap blockIdBitmap = Roaring64NavigableMap.bitmapOf();
    Roaring64NavigableMap taskIdBitmap = Roaring64NavigableMap.bitmapOf(0);
    writeTestData(writeHandler, 2, 5, expectedData, blockIdBitmap, "key", KRYO_SERIALIZER, 0);

    RssShuffleDataIterator rssShuffleDataIterator =
        getDataIterator(basePath, blockIdBitmap, taskIdBitmap, Lists.newArrayList(ssi1));
    // data file is deleted after iterator initialization
    Path dataFile = new Path(basePath + "/appId/0/0-1/" + ssi1.getId() + "_0.data");
    fs.delete(dataFile, true);
    try {
      fs.listStatus(dataFile);
      fail("Index file should be deleted");
    } catch (Exception e) {
      // ignore
    }

    try {
      while (rssShuffleDataIterator.hasNext()) {
        rssShuffleDataIterator.next();
      }
      fail(EXPECTED_EXCEPTION_MESSAGE);
    } catch (Exception e) {
      // the underlying hdfs files have been deleted, so that the reader will initialize failed
      assertTrue(e.getMessage().contains("don't exist or is not a file"));
    }
  }

  @Test
  public void readTest5() throws Exception {
    String basePath = HDFS_URI + "readTest5";
    HadoopShuffleWriteHandler writeHandler =
        new HadoopShuffleWriteHandler("appId", 0, 0, 1, basePath, ssi1.getId(), conf);

    Map<String, String> expectedData = Maps.newHashMap();
    Roaring64NavigableMap blockIdBitmap = Roaring64NavigableMap.bitmapOf();
    Roaring64NavigableMap taskIdBitmap = Roaring64NavigableMap.bitmapOf(0);
    writeTestData(writeHandler, 2, 5, expectedData, blockIdBitmap, "key", KRYO_SERIALIZER, 0);

    final RssShuffleDataIterator rssShuffleDataIterator =
        getDataIterator(basePath, blockIdBitmap, taskIdBitmap, Lists.newArrayList(ssi1));
    // index file is deleted after iterator initialization, it should be ok, all index infos are
    // read already
    Path indexFile = new Path(basePath + "/appId/0/0-1/" + ssi1.getId() + ".index");
    fs.delete(indexFile, true);
    try {
      fs.listStatus(indexFile);
      fail("Index file should be deleted");
    } catch (Exception e) {
      // ignore
    }
    validateResult(rssShuffleDataIterator, expectedData, 10);
  }

  @Test
  public void readTest7() throws Exception {
    String basePath = HDFS_URI + "readTest7";
    HadoopShuffleWriteHandler writeHandler =
        new HadoopShuffleWriteHandler("appId", 0, 0, 1, basePath, ssi1.getId(), conf);

    Map<String, String> expectedData = Maps.newHashMap();
    Roaring64NavigableMap blockIdBitmap = Roaring64NavigableMap.bitmapOf();
    Roaring64NavigableMap taskIdBitmap = Roaring64NavigableMap.bitmapOf(0);
    writeTestData(writeHandler, 2, 5, expectedData, blockIdBitmap, "key", KRYO_SERIALIZER, 0);

    RssShuffleDataIterator rssShuffleDataIterator =
        getDataIterator(basePath, blockIdBitmap, taskIdBitmap, Lists.newArrayList(ssi1));
    RssShuffleDataIterator rssShuffleDataIterator2 =
        getDataIterator(basePath, blockIdBitmap, taskIdBitmap, Lists.newArrayList(ssi1, ssi2));
    // crc32 is incorrect
    try (MockedStatic<ChecksumUtils> checksumUtilsMock = Mockito.mockStatic(ChecksumUtils.class)) {
      checksumUtilsMock.when(() -> ChecksumUtils.getCrc32((ByteBuffer) any())).thenReturn(-1L);

      try {
        while (rssShuffleDataIterator.hasNext()) {
          rssShuffleDataIterator.next();
        }
        fail(EXPECTED_EXCEPTION_MESSAGE);
      } catch (Exception e) {
        assertTrue(
            e.getMessage()
                .startsWith("Unexpected crc value for blockId[0 (seq: 0, part: 0, task: 0)]"));
      }

      try {
        while (rssShuffleDataIterator2.hasNext()) {
          rssShuffleDataIterator2.next();
        }
        fail(EXPECTED_EXCEPTION_MESSAGE);
      } catch (Exception e) {
        assertTrue(e.getMessage().startsWith("Blocks read inconsistent"));
      }
    }
  }

  @Test
  public void readTestUncompressedShuffle() throws Exception {
    readTestCompressOrNot("readTestUncompressedShuffle", false);
  }

  private void readTestCompressOrNot(String path, boolean compress) throws Exception {
    String basePath = HDFS_URI + path;
    HadoopShuffleWriteHandler writeHandler1 =
        new HadoopShuffleWriteHandler("appId", 0, 0, 1, basePath, ssi1.getId(), conf);
    HadoopShuffleWriteHandler writeHandler2 =
        new HadoopShuffleWriteHandler("appId", 0, 0, 1, basePath, ssi2.getId(), conf);

    Map<String, String> expectedData = Maps.newHashMap();
    Roaring64NavigableMap blockIdBitmap = Roaring64NavigableMap.bitmapOf();
    Roaring64NavigableMap taskIdBitmap = Roaring64NavigableMap.bitmapOf(0);
    writeTestData(
        writeHandler1, 2, 5, expectedData, blockIdBitmap, "key1", KRYO_SERIALIZER, 0, compress);
    writeTestData(
        writeHandler2, 2, 5, expectedData, blockIdBitmap, "key2", KRYO_SERIALIZER, 0, compress);

    RssShuffleDataIterator rssShuffleDataIterator =
        getDataIterator(
            basePath,
            blockIdBitmap,
            taskIdBitmap,
            Lists.newArrayList(ssi1, ssi2),
            compress,
            new ShuffleReadMetrics(),
            false);
    Optional<Codec> codec =
        (Optional<Codec>) FieldUtils.readField(rssShuffleDataIterator, "codec", true);
    if (compress) {
      Assertions.assertTrue(codec.isPresent());
    } else {
      Assertions.assertFalse(codec.isPresent());
    }

    validateResult(rssShuffleDataIterator, expectedData, 20);
    assertEquals(20, rssShuffleDataIterator.getShuffleReadMetrics().recordsRead());
    assertTrue(rssShuffleDataIterator.getShuffleReadMetrics().fetchWaitTime() > 0);
  }

  private Serializer mockSerializer(SerializerInstance instance, boolean relocatable) {
    Serializer serializer = mock(Serializer.class);
    when(serializer.newInstance()).thenReturn(instance);
    when(serializer.supportsRelocationOfSerializedObjects()).thenReturn(relocatable);
    return serializer;
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void emptyPartitionDoesNotOpenDeserializationStream(boolean relocatable) {
    ShuffleReadClient client = mock(ShuffleReadClient.class);
    SerializerInstance instance = mock(SerializerInstance.class);
    RssShuffleDataIterator<Object, Object> reader =
        new RssShuffleDataIterator<>(
            mockSerializer(instance, relocatable), client, new ShuffleReadMetrics(), new RssConf());
    try {
      assertFalse(reader.hasNext());
      assertFalse(reader.hasNext());
      verify(client).readShuffleBlockData();
      verify(client).checkProcessedBlockIds();
      verify(instance, Mockito.never()).deserializeStream(any());
    } finally {
      reader.cleanup();
    }
  }

  @ParameterizedTest
  @CsvSource({"false,false", "true,true"})
  public void keepBlockBoundariesWhenRequired(boolean relocatable, boolean trackTasks) {
    ShuffleReadClient client = mock(ShuffleReadClient.class);
    when(client.readShuffleBlockData())
        .thenReturn(
            new CompressedShuffleBlock(ByteBuffer.allocate(1), 1, 10L, 1),
            new CompressedShuffleBlock(ByteBuffer.allocate(1), 1, 20L, 1),
            null);
    SerializerInstance instance = mock(SerializerInstance.class);
    DeserializationStream stream = mock(DeserializationStream.class);
    when(instance.deserializeStream(any())).thenReturn(stream);
    when(stream.asKeyValueIterator())
        .thenAnswer(i -> Iterator$.MODULE$.single(new Tuple2<Object, Object>(null, "batch")));
    Optional<ShuffleReadTaskStats> stats =
        trackTasks ? Optional.of(new ShuffleReadTaskStats()) : Optional.empty();
    RssShuffleDataIterator<Object, Object> reader =
        new RssShuffleDataIterator<>(
            mockSerializer(instance, relocatable),
            client,
            new ShuffleReadMetrics(),
            new RssConf(),
            Optional.empty(),
            stats,
            0);
    try {
      assertTrue(reader.hasNext());
      reader.next();
      assertTrue(reader.hasNext());
      reader.next();
      assertFalse(reader.hasNext());
      verify(instance, times(2)).deserializeStream(any());
      if (trackTasks) {
        assertEquals(1L, stats.get().getPartitionRecords(0).get(10L));
        assertEquals(1L, stats.get().getPartitionRecords(0).get(20L));
      }
    } finally {
      reader.cleanup();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void readSmallBlocksAsOnePartitionStream(boolean integrityValidationEnabled) {
    RssConf conf = new RssConf();
    conf.set(RssSparkConfig.RSS_CLIENT_INTEGRITY_VALIDATION_ENABLED, integrityValidationEnabled);
    ShuffleReadClient client = mock(ShuffleReadClient.class);
    ByteBuffer buffer = ByteBuffer.allocate(1);
    AtomicInteger calls = new AtomicInteger();
    when(client.readShuffleBlockData())
        .thenAnswer(
            invocation -> {
              int id = calls.getAndIncrement();
              if (id == 1000) {
                return null;
              }
              // The same buffer may be overwritten as soon as another block is requested.
              buffer.put(0, (byte) id);
              return new CompressedShuffleBlock(buffer, 1, id, 1);
            });

    SerializerInstance instance = mock(SerializerInstance.class);
    Serializer serializer = mockSerializer(instance, true);
    DeserializationStream stream = mock(DeserializationStream.class);
    when(instance.deserializeStream(any()))
        .thenAnswer(
            invocation -> {
              InputStream input = invocation.getArgument(0);
              assertEquals(1, calls.get());
              byte[] bytes = new byte[1000];
              new DataInputStream(input).readFully(bytes);
              for (int id = 0; id < bytes.length; id++) {
                assertEquals((byte) id, bytes[id]);
              }
              assertEquals(1000, calls.get());
              assertEquals(-1, input.read());
              assertEquals(-1, input.read(bytes));
              return stream;
            });
    when(stream.asKeyValueIterator())
        .thenReturn(Iterator$.MODULE$.single(new Tuple2<Object, Object>(null, "batch")));
    ShuffleReadMetrics metrics = new ShuffleReadMetrics();
    RssShuffleDataIterator<Object, Object> reader =
        new RssShuffleDataIterator<>(
            serializer, client, metrics, conf, Optional.empty(), Optional.empty(), 0);
    try {
      assertTrue(reader.hasNext());
      assertEquals("batch", reader.next()._2());
      assertFalse(reader.hasNext());
      assertFalse(reader.hasNext());
      verify(instance).deserializeStream(any());
      verify(client).checkProcessedBlockIds();
      assertEquals(1001, calls.get());
      assertEquals(1000, metrics.remoteBytesRead());
      assertEquals(1, metrics.recordsRead());
    } finally {
      reader.cleanup();
    }
    verify(client).close();
  }

  @Test
  public void continuousReadDecompressesEachBlockBeforeAdvancing() {
    RssConf conf = new RssConf();
    Codec codec = Codec.newInstance(Codec.Type.LZ4, conf).get();
    byte[] first = codec.compress(new byte[] {1, 2, 3});
    byte[] second = codec.compress(new byte[] {4, 5});
    ByteBuffer third = ByteBuffer.allocateDirect(1);
    third.put(0, (byte) 6);
    ShuffleReadClient client = mock(ShuffleReadClient.class);
    when(client.readShuffleBlockData())
        .thenReturn(
            new CompressedShuffleBlock(ByteBuffer.wrap(first), 3, first.length),
            new CompressedShuffleBlock(ByteBuffer.wrap(second), 2, second.length),
            new DecompressedShuffleBlock(
                CompletableFuture.completedFuture(third), null, 3L, 1, 7, 1),
            null);
    SerializerInstance instance = mock(SerializerInstance.class);
    Serializer serializer = mockSerializer(instance, true);
    DeserializationStream stream = mock(DeserializationStream.class);
    when(instance.deserializeStream(any()))
        .thenAnswer(
            invocation -> {
              InputStream input = invocation.getArgument(0);
              byte[] bytes = new byte[8];
              assertEquals(3, input.read(bytes, 1, 7));
              assertEquals(2, input.read(bytes, 4, 4));
              assertEquals(1, input.read(bytes, 6, 2));
              assertEquals(-1, input.read(bytes, 7, 1));
              assertArrayEquals(new byte[] {0, 1, 2, 3, 4, 5, 6, 0}, bytes);
              return stream;
            });
    when(stream.asKeyValueIterator()).thenAnswer(i -> Iterator$.MODULE$.empty());
    ShuffleReadMetrics metrics = new ShuffleReadMetrics();
    RssShuffleDataIterator<Object, Object> reader =
        new RssShuffleDataIterator<>(
            serializer, client, metrics, conf, Optional.of(codec), Optional.empty(), 0);
    try {
      assertFalse(reader.hasNext());
      assertEquals(first.length + second.length + 7, metrics.remoteBytesRead());
      verify(client).checkProcessedBlockIds();
    } finally {
      reader.cleanup();
    }
  }

  @Test
  public void partitionStreamSkipsEmptyBlocksAndClosesWithoutDraining() throws Exception {
    ByteBuffer block = ByteBuffer.wrap(new byte[] {0, -1, 2, 0}, 1, 2);
    AtomicInteger fetches = new AtomicInteger();
    InputStream stream =
        new ShufflePartitionInputStream(
            ByteBuffer.allocate(0),
            () -> {
              assertEquals(1, fetches.incrementAndGet());
              return block;
            });
    assertEquals(0, stream.read(new byte[0]));
    assertEquals(0, fetches.get());
    assertEquals(255, stream.read());
    assertEquals(1, stream.available());
    assertEquals(2, stream.read());
    assertEquals(1, block.position());
    stream.close();
    assertEquals(-1, stream.read());
    assertEquals(1, fetches.get());
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void continuousReadPreservesFetchFailure(boolean failInNext) {
    RssFetchFailedException failure = new RssFetchFailedException("failed second block");
    ShuffleReadClient client = mock(ShuffleReadClient.class);
    when(client.readShuffleBlockData())
        .thenReturn(new CompressedShuffleBlock(ByteBuffer.allocate(1), 1, 1))
        .thenThrow(failure);
    SerializerInstance instance = mock(SerializerInstance.class);
    Serializer serializer = mockSerializer(instance, true);
    DeserializationStream stream = mock(DeserializationStream.class);
    Iterator<Tuple2<Object, Object>> records = mock(Iterator.class);
    when(stream.asKeyValueIterator()).thenReturn(records);
    when(records.hasNext()).thenReturn(true);
    when(instance.deserializeStream(any()))
        .thenAnswer(
            invocation -> {
              InputStream input = invocation.getArgument(0);
              assertEquals(1, input.read(new byte[2]));
              if (failInNext) {
                when(records.next()).thenAnswer(i -> new Tuple2<>(null, input.read()));
                return stream;
              }
              Assertions.assertThrows(RssFetchFailedException.class, input::read);
              throw new RuntimeException("native reader failed");
            });
    ShuffleReadMetrics metrics = new ShuffleReadMetrics();
    RssShuffleDataIterator<Object, Object> reader =
        new RssShuffleDataIterator<>(
            serializer, client, metrics, new RssConf(), Optional.empty(), Optional.empty(), 0);
    try {
      if (failInNext) {
        assertTrue(reader.hasNext());
        Assertions.assertSame(
            failure, Assertions.assertThrows(RssFetchFailedException.class, reader::next));
      } else {
        Assertions.assertSame(
            failure, Assertions.assertThrows(RssFetchFailedException.class, reader::hasNext));
      }
      assertEquals(0, metrics.recordsRead());
    } finally {
      reader.cleanup();
    }
  }

  @Test
  public void cleanup() throws Exception {
    ShuffleReadClient mockClient = mock(ShuffleReadClient.class);
    doNothing().when(mockClient).close();
    RssShuffleDataIterator dataIterator =
        new RssShuffleDataIterator(
            KRYO_SERIALIZER, mockClient, new ShuffleReadMetrics(), new RssConf());
    dataIterator.cleanup();
    verify(mockClient, times(1)).close();
  }
}
