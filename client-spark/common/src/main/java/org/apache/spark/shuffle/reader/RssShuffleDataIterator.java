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

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.Optional;

import scala.Product2;
import scala.Tuple2;
import scala.collection.AbstractIterator;
import scala.collection.Iterator;
import scala.runtime.BoxedUnit;

import com.google.common.annotations.VisibleForTesting;
import io.netty.buffer.ByteBufInputStream;
import io.netty.buffer.Unpooled;
import org.apache.spark.executor.ShuffleReadMetrics;
import org.apache.spark.serializer.DeserializationStream;
import org.apache.spark.serializer.Serializer;
import org.apache.spark.serializer.SerializerInstance;
import org.apache.spark.shuffle.RssSparkConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.uniffle.client.api.ShuffleReadClient;
import org.apache.uniffle.client.response.CompressedShuffleBlock;
import org.apache.uniffle.client.response.ShuffleBlock;
import org.apache.uniffle.common.ShuffleReadTimes;
import org.apache.uniffle.common.compression.Codec;
import org.apache.uniffle.common.config.RssConf;
import org.apache.uniffle.common.exception.RssFetchFailedException;
import org.apache.uniffle.common.util.RssUtils;
import org.apache.uniffle.shuffle.ShuffleReadTaskStats;

public class RssShuffleDataIterator<K, C> extends AbstractIterator<Product2<K, C>> {

  private static final Logger LOG = LoggerFactory.getLogger(RssShuffleDataIterator.class);

  private Iterator<Tuple2<Object, Object>> recordsIterator = null;
  private SerializerInstance serializerInstance;
  private ShuffleReadClient shuffleReadClient;
  private ShuffleReadMetrics shuffleReadMetrics;
  private long readTime = 0;
  private long serializeTime = 0;
  private long decompressTime = 0;
  private DeserializationStream deserializationStream = null;
  private InputStream inputStream;
  private final boolean continuousRead;
  private boolean finished;
  private RssFetchFailedException fetchFailure;
  private long totalRawBytesLength = 0;
  private long unCompressedBytesLength = 0;
  private ByteBuffer uncompressedData;
  private Optional<Codec> codec;

  private final int partitionId;
  private Optional<ShuffleReadTaskStats> shuffleReadTaskStats;
  private long currentBlockTaskAttemptId = -1L;

  // only for tests
  @VisibleForTesting
  public RssShuffleDataIterator(
      Serializer serializer,
      ShuffleReadClient shuffleReadClient,
      ShuffleReadMetrics shuffleReadMetrics,
      RssConf rssConf) {
    this(
        serializer,
        shuffleReadClient,
        shuffleReadMetrics,
        rssConf,
        Optional.empty(),
        Optional.empty(),
        0);
    boolean compress =
        rssConf.getBoolean(
            RssSparkConfig.SPARK_SHUFFLE_COMPRESS_KEY.substring(
                RssSparkConfig.SPARK_RSS_CONFIG_PREFIX.length()),
            RssSparkConfig.SPARK_SHUFFLE_COMPRESS_DEFAULT);
    this.codec = compress ? Codec.newInstance(rssConf) : Optional.empty();
  }

  public RssShuffleDataIterator(
      Serializer serializer,
      ShuffleReadClient shuffleReadClient,
      ShuffleReadMetrics shuffleReadMetrics,
      RssConf rssConf,
      Optional<Codec> codec,
      Optional<ShuffleReadTaskStats> shuffleReadTaskStats,
      int partitionId) {
    this.serializerInstance = serializer.newInstance();
    this.shuffleReadClient = shuffleReadClient;
    this.shuffleReadMetrics = shuffleReadMetrics;
    this.codec = codec;
    this.shuffleReadTaskStats = shuffleReadTaskStats;
    this.partitionId = partitionId;
    // Relocatable records can share a stream. Read-ahead can change which map task
    // a record is attributed to, and re-batching can change the validated record count.
    continuousRead =
        serializer.supportsRelocationOfSerializedObjects()
            && !shuffleReadTaskStats.isPresent()
            && !rssConf.get(RssSparkConfig.RSS_CLIENT_INTEGRITY_VALIDATION_ENABLED);
  }

  public Iterator<Tuple2<Object, Object>> createKVIterator(ByteBuffer data) {
    // The wrapper does not own the underlying ByteBuffer.
    return createKVIterator(new ByteBufInputStream(Unpooled.wrappedBuffer(data), true));
  }

  private Iterator<Tuple2<Object, Object>> createKVIterator(InputStream in) {
    clearDeserializationStream();
    inputStream = in;
    deserializationStream = serializerInstance.deserializeStream(in);
    return deserializationStream.asKeyValueIterator();
  }

  private void clearDeserializationStream() {
    if (inputStream != null) {
      try {
        inputStream.close();
      } catch (IOException e) {
        LOG.warn("Failed to close shuffle input stream.", e);
      }
    }

    if (deserializationStream != null) {
      deserializationStream.close();
    }
    deserializationStream = null;
    inputStream = null;
  }

  @Override
  public boolean hasNext() {
    if (finished) {
      return false;
    }
    try {
      while (recordsIterator == null || !recordsIterator.hasNext()) {
        ByteBuffer data = continuousRead && recordsIterator != null ? null : readNextBlock();
        if (data == null) {
          finishReading();
          finished = true;
          return false;
        }

        long start = System.currentTimeMillis();
        long previousReadTime = readTime + decompressTime;
        recordsIterator =
            continuousRead
                ? createKVIterator(new ShufflePartitionInputStream(data, this::readNextBlock))
                : createKVIterator(data);
        // Some serializers read from the stream during initialization.
        long nestedReadTime = readTime + decompressTime - previousReadTime;
        long duration = System.currentTimeMillis() - start - nestedReadTime;
        shuffleReadMetrics.incFetchWaitTime(duration);
        serializeTime += duration;
      }
      return true;
    } catch (Exception e) {
      // Preserve the original fetch exception if a native reader wraps a stream callback failure.
      if (fetchFailure != null) {
        throw fetchFailure;
      }
      throw e;
    }
  }

  private ByteBuffer readNextBlock() {
    try {
      // read next segment
      long startFetch = System.currentTimeMillis();
      ShuffleBlock shuffleBlock = shuffleReadClient.readShuffleBlockData();
      long fetchDuration = System.currentTimeMillis() - startFetch;

      // get the buffer, if the block is the DecompressedShuffleBlock,
      // the duration is the block wait decompression time.
      long getBuffer = System.currentTimeMillis();
      ByteBuffer rawData = shuffleBlock != null ? shuffleBlock.getByteBuffer() : null;
      long getBufferDuration = System.currentTimeMillis() - getBuffer;

      if (rawData != null) {
        this.currentBlockTaskAttemptId = shuffleBlock.getTaskAttemptId();
        shuffleReadTaskStats.ifPresent(
            stats -> stats.incPartitionBlock(partitionId, shuffleBlock.getTaskAttemptId()));
        // collect metrics from raw data
        totalRawBytesLength += shuffleBlock.getCompressedLength();
        shuffleReadMetrics.incRemoteBytesRead(shuffleBlock.getCompressedLength());

        long previousDecompressTime = decompressTime;
        if (shuffleBlock instanceof CompressedShuffleBlock) {
          uncompress(shuffleBlock, rawData);
          rawData = uncompressedData;
        } else {
          unCompressedBytesLength += shuffleBlock.getUncompressLength();
          decompressTime += getBufferDuration;
        }
        readTime += fetchDuration;
        shuffleReadMetrics.incFetchWaitTime(
            fetchDuration + decompressTime - previousDecompressTime);
      }
      return rawData;
    } catch (RssFetchFailedException e) {
      fetchFailure = e;
      throw e;
    }
  }

  private void finishReading() {
    // finish reading records, check data consistent
    shuffleReadClient.checkProcessedBlockIds();
    shuffleReadClient.logStatics();
    shuffleReadClient.getShuffleReadTimes();
    String decInfo =
        !codec.isPresent()
            ? "."
            : (", "
                + decompressTime
                + " ms to decompress with unCompressionLength["
                + unCompressedBytesLength
                + "]");
    LOG.info(
        "Fetched {} bytes cost {} ms and {} ms to serialize{}",
        totalRawBytesLength,
        readTime,
        serializeTime,
        decInfo);
  }

  private boolean isSameMemoryType(ByteBuffer left, ByteBuffer right) {
    return left.isDirect() == right.isDirect();
  }

  private int uncompress(ShuffleBlock rawBlock, ByteBuffer rawData) {
    int uncompressedLen = rawBlock.getUncompressLength();
    if (uncompressedLen < 0) {
      LOG.error("Uncompressed length is negative: {}", uncompressedLen);
      throw new IllegalArgumentException("Uncompressed length is negative: " + uncompressedLen);
    }
    if (codec.isPresent()) {
      if (uncompressedData == null
          || uncompressedData.capacity() < uncompressedLen
          || !isSameMemoryType(uncompressedData, rawData)) {

        if (LOG.isDebugEnabled()) {
          if (uncompressedData != null && !isSameMemoryType(uncompressedData, rawData)) {
            LOG.debug(
                "This should not happen that the temporary uncompressed data's memory type(isDirect:{}) "
                    + "is not same with fetched data buffer(isDirect:{})",
                uncompressedData.isDirect(),
                rawData.isDirect());
          }
        }

        if (uncompressedData != null) {
          RssUtils.releaseByteBuffer(uncompressedData);
        }
        uncompressedData =
            rawData.isDirect()
                ? ByteBuffer.allocateDirect(uncompressedLen)
                : ByteBuffer.allocate(uncompressedLen);
      }
      uncompressedData.clear();
      long startDecompress = System.currentTimeMillis();
      codec.get().decompress(rawData, uncompressedLen, uncompressedData, 0);
      unCompressedBytesLength += uncompressedLen;
      long decompressDuration = System.currentTimeMillis() - startDecompress;
      decompressTime += decompressDuration;

      // uncompressedData's limit is not updated by `codec.decompress`, however this information is
      // used by `createKVIterator`. update position and limit
      uncompressedData.position(0);
      uncompressedData.limit(uncompressedLen);
    } else {
      uncompressedData = rawData;
    }
    return uncompressedLen;
  }

  @Override
  public Product2<K, C> next() {
    Product2<K, C> record;
    try {
      record = (Product2<K, C>) recordsIterator.next();
    } catch (Exception e) {
      if (fetchFailure != null) {
        throw fetchFailure;
      }
      throw e;
    }
    shuffleReadMetrics.incRecordsRead(1L);
    shuffleReadTaskStats.ifPresent(
        x -> x.incPartitionRecord(partitionId, currentBlockTaskAttemptId));
    return record;
  }

  public BoxedUnit cleanup() {
    clearDeserializationStream();
    // Uncompressed data is released in this class, Compressed data is release in the class
    // ShuffleReadClientImpl
    // So if codec is null, we don't release the data when the stream is closed
    if (codec.isPresent()) {
      RssUtils.releaseByteBuffer(uncompressedData);
    }
    if (shuffleReadClient != null) {
      shuffleReadClient.close();
    }
    shuffleReadClient = null;
    uncompressedData = null;
    return BoxedUnit.UNIT;
  }

  @VisibleForTesting
  protected ShuffleReadMetrics getShuffleReadMetrics() {
    return shuffleReadMetrics;
  }

  public ShuffleReadTimes getReadTimes() {
    ShuffleReadTimes times = shuffleReadClient.getShuffleReadTimes();
    times.withDecompressed(decompressTime);
    times.withDeserialized(serializeTime);
    return times;
  }
}
