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

package org.apache.uniffle.common.netty.buffer;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class FileSegmentManagedBufferTest {
  @Test
  void testNioByteBuffer(@TempDir File tmpDir) {
    File dataFile = new File(tmpDir, "data_file_1");
    String str = "Hello";
    byte[] strToBytes = str.getBytes();
    try (FileOutputStream outputStream = new FileOutputStream(dataFile)) {
      outputStream.write(strToBytes);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
    FileSegmentManagedBuffer fileSegmentManagedBuffer =
        new FileSegmentManagedBuffer(dataFile, 0, strToBytes.length);
    ByteBuffer byteBuffer1 = fileSegmentManagedBuffer.nioByteBuffer();
    assertEquals(new String(byteBuffer1.array()), str);

    ByteBuffer byteBuffer2 = fileSegmentManagedBuffer.nioByteBuffer();
    assertTrue(byteBuffer1 == byteBuffer2);
    fileSegmentManagedBuffer.release();

    fileSegmentManagedBuffer = new FileSegmentManagedBuffer(dataFile, 0, strToBytes.length);
    ByteBuffer byteBuffer3 = fileSegmentManagedBuffer.nioByteBuffer();
    assertFalse(byteBuffer3 == byteBuffer2);
    assertFalse(byteBuffer3 == byteBuffer1);

    fileSegmentManagedBuffer.release();
  }

  @Test
  void testOffsetAndRelease(@TempDir File tmpDir) throws IOException {
    File file = new File(tmpDir, "data");
    byte[] data = "prefix-content-suffix".getBytes(StandardCharsets.UTF_8);
    try (FileOutputStream output = new FileOutputStream(file)) {
      output.write(data);
    }
    FileSegmentManagedBuffer managedBuffer = new FileSegmentManagedBuffer(file, 7, 7);
    ByteBuffer first = managedBuffer.nioByteBuffer();
    assertFalse(first.isDirect());
    assertEquals(0, first.position());
    assertEquals(7, first.limit());
    assertArrayEquals(Arrays.copyOfRange(data, 7, 14), first.array());
    assertSame(first, managedBuffer.nioByteBuffer());

    managedBuffer.release();
    ByteBuffer second = managedBuffer.nioByteBuffer();
    assertNotSame(first, second);
    assertEquals(first, second);
  }

  @Test
  void testEmptySegment(@TempDir File tmpDir) throws IOException {
    File file = new File(tmpDir, "empty");
    assertTrue(file.createNewFile());
    FileSegmentManagedBuffer managedBuffer = new FileSegmentManagedBuffer(file, 0, 0);
    ByteBuffer buffer = managedBuffer.nioByteBuffer();
    assertEquals(0, buffer.remaining());
    assertSame(buffer, managedBuffer.nioByteBuffer());
  }

  @Test
  void testIncompleteReadCanBeRetried(@TempDir File tmpDir) throws IOException {
    File file = new File(tmpDir, "truncated");
    try (FileOutputStream output = new FileOutputStream(file)) {
      output.write(new byte[] {1, 2, 3});
    }
    FileSegmentManagedBuffer managedBuffer = new FileSegmentManagedBuffer(file, 1, 3);
    assertEquals(0, managedBuffer.nioByteBuffer().remaining());
    try (FileOutputStream output = new FileOutputStream(file, true)) {
      output.write(4);
    }
    assertArrayEquals(new byte[] {2, 3, 4}, managedBuffer.nioByteBuffer().array());
  }

  @Test
  void testMissingFile(@TempDir File tmpDir) {
    FileSegmentManagedBuffer managedBuffer =
        new FileSegmentManagedBuffer(new File(tmpDir, "missing"), 0, 10);
    assertEquals(0, managedBuffer.nioByteBuffer().remaining());
  }

  @Test
  void testReadLargerThanDirectMemoryLimit(@TempDir File tmpDir) throws Exception {
    File file = new File(tmpDir, "large");
    byte[] data = new byte[2 * 1024 * 1024 + 17];
    for (int i = 0; i < data.length; i++) {
      data[i] = (byte) (i * 31);
    }
    try (FileOutputStream output = new FileOutputStream(file)) {
      output.write(data);
    }
    File outputFile = new File(tmpDir, "child-output");
    // Isolate the direct-memory limit from other tests and their Netty allocators.
    Process process =
        new ProcessBuilder(
                new File(System.getProperty("java.home"), "bin/java").getAbsolutePath(),
                "-Xmx64m",
                "-XX:MaxDirectMemorySize=1m",
                "-cp",
                System.getProperty(
                    "surefire.test.class.path", System.getProperty("java.class.path")),
                DirectMemoryReadCheck.class.getName(),
                file.getAbsolutePath(),
                "7",
                Integer.toString(data.length - 10))
            .redirectErrorStream(true)
            .redirectOutput(outputFile)
            .start();
    try {
      assertTrue(process.waitFor(30, TimeUnit.SECONDS), "File segment read timed out");
      assertEquals(
          0,
          process.exitValue(),
          new String(Files.readAllBytes(outputFile.toPath()), StandardCharsets.UTF_8));
    } finally {
      process.destroyForcibly();
    }
  }

  public static class DirectMemoryReadCheck {
    public static void main(String[] args) {
      int offset = Integer.parseInt(args[1]);
      int length = Integer.parseInt(args[2]);
      FileSegmentManagedBuffer managedBuffer =
          new FileSegmentManagedBuffer(new File(args[0]), offset, length);
      ByteBuffer buffer = managedBuffer.nioByteBuffer();
      if (buffer.isDirect() || buffer.position() != 0 || buffer.remaining() != length) {
        throw new AssertionError("Expected a complete heap buffer");
      }
      for (int i = 0; i < length; i++) {
        if (buffer.get(i) != (byte) ((offset + i) * 31)) {
          throw new AssertionError("Unexpected byte at offset " + i);
        }
      }
      managedBuffer.release();
    }
  }
}
