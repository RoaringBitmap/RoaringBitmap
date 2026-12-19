package org.roaringbitmap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.stream.Stream;

public class TestPortableDeserializeSize {

  private static final int SERIAL_COOKIE_NO_RUNCONTAINER = 12346;
  private static final int SERIAL_COOKIE = 12347;

  static Stream<RoaringBitmap> bitmaps() {
    List<RoaringBitmap> bitmaps = new ArrayList<>();
    bitmaps.add(new RoaringBitmap());
    bitmaps.add(RoaringBitmap.bitmapOf(0));
    bitmaps.add(RoaringBitmap.bitmapOf(-1));
    bitmaps.add(RoaringBitmap.bitmapOf(1, 2, 3, 1 << 16, 1 << 20));
    bitmaps.add(RoaringBitmap.bitmapOfRange(0, 100_000));
    bitmaps.add(RoaringBitmap.bitmapOfRange(0, 1L << 32));
    Random random = new Random(0x5eed);
    // around NO_OFFSET_THRESHOLD, below which run-encoded bitmaps carry no offset table
    for (int containers = 1; containers <= 6; containers++) {
      for (boolean runs : new boolean[] {false, true}) {
        RoaringBitmap bitmap = new RoaringBitmap();
        for (int c = 0; c < containers; c++) {
          int base = c << 16;
          switch (c % 3) {
            case 0:
              for (int i = 0; i < 100; i++) {
                bitmap.add(base + random.nextInt(1 << 16));
              }
              break;
            case 1:
              for (int i = 0; i < 10_000; i++) {
                bitmap.add(base + random.nextInt(1 << 16));
              }
              break;
            default:
              bitmap.add(base + 10L, base + 5000L);
          }
        }
        if (runs) {
          bitmap.runOptimize();
        } else {
          bitmap.removeRunCompression();
        }
        bitmaps.add(bitmap);
      }
    }
    return bitmaps.stream();
  }

  @ParameterizedTest
  @MethodSource("bitmaps")
  public void testMatchesTheBytesTheDeserializersRead(RoaringBitmap bitmap) throws IOException {
    byte[] bytes = serialize(bitmap);

    int size = RoaringBitmap.portableDeserializeSize(ByteBuffer.wrap(bytes));

    assertEquals(bytes.length, size);
    assertEquals(bitmap.serializedSizeInBytes(), size);
    assertEquals(bytesReadByDataInputDeserializer(bytes), size);
  }

  @Test
  public void testRunCookieWithoutRunContainers() throws IOException {
    // the library never writes this, but the format allows it
    ByteBuffer buffer = littleEndian(11);
    buffer.putInt(SERIAL_COOKIE).put((byte) 0).putChar((char) 0).putChar((char) 0);
    buffer.putChar((char) 5);
    byte[] bytes = buffer.array();

    RoaringBitmap bitmap = new RoaringBitmap();
    bitmap.deserialize(ByteBuffer.wrap(bytes));

    assertEquals(RoaringBitmap.bitmapOf(5), bitmap);
    assertEquals(11, RoaringBitmap.portableDeserializeSize(ByteBuffer.wrap(bytes)));
    assertEquals(11, bytesReadByDataInputDeserializer(bytes));
    assertEquals(18, bitmap.serializedSizeInBytes());
  }

  @Test
  public void testIgnoresTheOffsetTable() throws IOException {
    ByteBuffer buffer = littleEndian(18);
    buffer.putInt(SERIAL_COOKIE_NO_RUNCONTAINER).putInt(1).putChar((char) 0).putChar((char) 0);
    buffer.putInt(12); // the container starts at 16
    buffer.putChar((char) 5);
    byte[] bytes = buffer.array();

    assertEquals(18, RoaringBitmap.portableDeserializeSize(ByteBuffer.wrap(bytes)));
    assertEquals(18, bytesReadByDataInputDeserializer(bytes));
  }

  @Test
  public void testRunFlagWinsOverCardinality() throws IOException {
    // a cardinality above 4096 would mean a bitmap container, but the run flag is set
    ByteBuffer buffer = littleEndian(15);
    buffer.putInt(SERIAL_COOKIE).put((byte) 1).putChar((char) 0).putChar((char) 9999);
    buffer.putChar((char) 1).putChar((char) 0).putChar((char) 9999);
    byte[] bytes = buffer.array();

    assertEquals(15, RoaringBitmap.portableDeserializeSize(ByteBuffer.wrap(bytes)));
    assertEquals(15, bytesReadByDataInputDeserializer(bytes));
  }

  @Test
  public void testRunContainerWithoutRuns() throws IOException {
    ByteBuffer buffer = littleEndian(11);
    buffer.putInt(SERIAL_COOKIE).put((byte) 1).putChar((char) 0).putChar((char) 0);
    buffer.putChar((char) 0);
    byte[] bytes = buffer.array();

    assertEquals(11, RoaringBitmap.portableDeserializeSize(ByteBuffer.wrap(bytes)));
    assertEquals(11, bytesReadByDataInputDeserializer(bytes));
  }

  @ParameterizedTest
  @MethodSource("bitmaps")
  public void testReturnsZeroWhenTruncated(RoaringBitmap bitmap) throws IOException {
    byte[] bytes = serialize(bitmap);
    // checking every prefix of the largest bitmaps would be slow
    int step = Math.max(1, bytes.length / 2000);
    for (int length = 0; length < bytes.length; length += step) {
      ByteBuffer truncated = ByteBuffer.wrap(bytes, 0, length).slice();
      assertEquals(0, RoaringBitmap.portableDeserializeSize(truncated), "length " + length);
    }
    ByteBuffer lastByteMissing = ByteBuffer.wrap(bytes, 0, bytes.length - 1).slice();
    assertEquals(0, RoaringBitmap.portableDeserializeSize(lastByteMissing));
  }

  @Test
  public void testReturnsZeroForAnUnknownCookie() {
    ByteBuffer buffer = littleEndian(16);
    buffer.putInt(12345).putInt(0);

    assertEquals(0, RoaringBitmap.portableDeserializeSize(ByteBuffer.wrap(buffer.array())));
  }

  @Test
  public void testReturnsZeroForAnInvalidContainerCount() {
    for (int count : new int[] {(1 << 16) + 1, -1, Integer.MIN_VALUE}) {
      ByteBuffer buffer = littleEndian(64);
      buffer.putInt(SERIAL_COOKIE_NO_RUNCONTAINER).putInt(count);

      assertEquals(0, RoaringBitmap.portableDeserializeSize(ByteBuffer.wrap(buffer.array())));
    }
  }

  @Test
  public void testReturnsZeroWhenTheRunsAreMissing() {
    // All containers are marked as run containers. The input ends after the first run count.
    int containers = 1 << 16;
    ByteBuffer buffer = littleEndian(4 + containers / 8 + 8 * containers + 2);
    buffer.putInt(SERIAL_COOKIE | ((containers - 1) << 16));
    for (int i = 0; i < containers / 8; i++) {
      buffer.put((byte) 0xFF);
    }
    for (int k = 0; k < containers; k++) {
      buffer.putChar((char) k).putChar((char) 0xFFFF);
    }
    buffer.position(buffer.position() + 4 * containers);
    buffer.putChar((char) 0xFFFF);

    assertEquals(0, RoaringBitmap.portableDeserializeSize(ByteBuffer.wrap(buffer.array())));
  }

  @Test
  public void testStepsOverConsecutiveBitmaps() throws IOException {
    List<RoaringBitmap> expected = new ArrayList<>();
    bitmaps().forEach(expected::add);
    ByteBuffer buffer =
        ByteBuffer.allocate(expected.stream().mapToInt(b -> serialize(b).length).sum());
    for (RoaringBitmap bitmap : expected) {
      buffer.put(serialize(bitmap));
    }
    buffer.flip();

    List<RoaringBitmap> read = new ArrayList<>();
    while (buffer.hasRemaining()) {
      int size = RoaringBitmap.portableDeserializeSize(buffer);
      assertNotEquals(0, size, "at position " + buffer.position());
      RoaringBitmap bitmap = new RoaringBitmap();
      bitmap.deserialize(buffer);
      read.add(bitmap);
      buffer.position(buffer.position() + size);
    }

    assertEquals(expected, read);
  }

  @Test
  public void testLeavesTheBufferUnchanged() {
    byte[] bytes = serialize(RoaringBitmap.bitmapOf(1, 2, 3, 100_000));
    ByteBuffer buffer = ByteBuffer.allocate(bytes.length + 10).order(ByteOrder.BIG_ENDIAN);
    buffer.position(3);
    buffer.put(bytes);
    buffer.position(3).limit(3 + bytes.length + 2);

    assertEquals(bytes.length, RoaringBitmap.portableDeserializeSize(buffer));
    assertEquals(3, buffer.position());
    assertEquals(3 + bytes.length + 2, buffer.limit());
    assertEquals(ByteOrder.BIG_ENDIAN, buffer.order());
  }

  private static byte[] serialize(RoaringBitmap bitmap) {
    ByteBuffer buffer = ByteBuffer.allocate(bitmap.serializedSizeInBytes());
    bitmap.serialize(buffer);
    return buffer.array();
  }

  private static int bytesReadByDataInputDeserializer(byte[] bytes) throws IOException {
    ByteArrayInputStream in = new ByteArrayInputStream(bytes);
    new RoaringBitmap().deserialize(new DataInputStream(in));
    return bytes.length - in.available();
  }

  private static ByteBuffer littleEndian(int capacity) {
    return ByteBuffer.allocate(capacity).order(ByteOrder.LITTLE_ENDIAN);
  }
}
