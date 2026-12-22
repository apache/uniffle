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

import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.function.Supplier;

/** Presents the decompressed blocks of one reduce partition as a single, forward-only stream. */
final class ShufflePartitionInputStream extends InputStream {
  private final Supplier<ByteBuffer> nextBlock;
  private ByteBuffer current;

  ShufflePartitionInputStream(ByteBuffer first, Supplier<ByteBuffer> nextBlock) {
    this.current = first.duplicate();
    this.nextBlock = nextBlock;
  }

  private boolean ensureData() {
    // Fetching another block may release the current buffer or overwrite its contents.
    while (current != null && !current.hasRemaining()) {
      ByteBuffer block = nextBlock.get();
      current = block == null ? null : block.duplicate();
    }
    return current != null;
  }

  @Override
  public int read() {
    return ensureData() ? current.get() & 0xff : -1;
  }

  @Override
  public int read(byte[] bytes, int offset, int length) {
    if (offset < 0 || length < 0 || length > bytes.length - offset) {
      throw new IndexOutOfBoundsException();
    }
    if (length == 0) {
      return 0;
    }
    if (!ensureData()) {
      return -1;
    }
    // Return a short read at the block boundary so a buffered reader can stop here.
    int size = Math.min(length, current.remaining());
    current.get(bytes, offset, size);
    return size;
  }

  @Override
  public int available() {
    return current == null ? 0 : current.remaining();
  }

  @Override
  public void close() {
    // Early termination must not drain the rest of the partition. The iterator owns the buffers.
    current = null;
  }
}
