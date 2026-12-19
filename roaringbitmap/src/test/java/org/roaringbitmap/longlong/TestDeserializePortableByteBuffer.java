package org.roaringbitmap.longlong;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.roaringbitmap.RoaringBitmap;
import org.roaringbitmap.RoaringBitmapSupplier;
import org.roaringbitmap.buffer.MutableRoaringBitmapSupplier;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.stream.Stream;

public class TestDeserializePortableByteBuffer {

  /** A 64-bit bitmap class under test: how to read it, and what it then holds. */
  interface Reader {
    long[] read(DataInputStream in) throws IOException;

    long[] read(ByteBuffer buffer) throws IOException;
  }

  static final Reader ROARING_64_BITMAP =
      new Reader() {
        @Override
        public long[] read(DataInputStream in) throws IOException {
          Roaring64Bitmap bitmap = new Roaring64Bitmap();
          bitmap.deserializePortable(in);
          return bitmap.toArray();
        }

        @Override
        public long[] read(ByteBuffer buffer) throws IOException {
          Roaring64Bitmap bitmap = new Roaring64Bitmap();
          bitmap.deserializePortable(buffer);
          return bitmap.toArray();
        }

        @Override
        public String toString() {
          return "Roaring64Bitmap";
        }
      };

  static Reader navigableMap(boolean mutable) {
    return new Reader() {
      private Roaring64NavigableMap newMap() {
        return mutable
            ? new Roaring64NavigableMap(new MutableRoaringBitmapSupplier())
            : new Roaring64NavigableMap(new RoaringBitmapSupplier());
      }

      @Override
      public long[] read(DataInputStream in) throws IOException {
        Roaring64NavigableMap map = newMap();
        map.deserializePortable(in);
        return map.toArray();
      }

      @Override
      public long[] read(ByteBuffer buffer) throws IOException {
        Roaring64NavigableMap map = newMap();
        map.deserializePortable(buffer);
        return map.toArray();
      }

      @Override
      public String toString() {
        return mutable ? "Roaring64NavigableMap(mutable)" : "Roaring64NavigableMap";
      }
    };
  }

  static Stream<Reader> readers() {
    return Stream.of(ROARING_64_BITMAP, navigableMap(false), navigableMap(true));
  }

  static List<Roaring64Bitmap> bitmaps() {
    List<Roaring64Bitmap> bitmaps = new ArrayList<>();
    bitmaps.add(new Roaring64Bitmap());
    bitmaps.add(Roaring64Bitmap.bitmapOf(0));
    bitmaps.add(Roaring64Bitmap.bitmapOf(-1L));
    // bucket keys on both sides of the signed boundary
    bitmaps.add(Roaring64Bitmap.bitmapOf(1, 0x7FFFFFFF00000005L, 0x8000000000000007L, -2L));
    Roaring64Bitmap ranges = new Roaring64Bitmap();
    ranges.addRange(5L << 32, (5L << 32) + 300_000);
    ranges.addRange((9L << 32) + 10, (9L << 32) + 20);
    ranges.runOptimize();
    bitmaps.add(ranges);
    Random random = new Random(0xb17);
    Roaring64Bitmap sparse = new Roaring64Bitmap();
    Roaring64Bitmap dense = new Roaring64Bitmap();
    for (int i = 0; i < 50_000; i++) {
      long high = 1000L + random.nextInt(20);
      sparse.addLong((high << 32) | (random.nextInt() & 0xFFFFFFFFL));
      dense.addLong((high << 32) | random.nextInt(1 << 18));
    }
    bitmaps.add(sparse);
    bitmaps.add(dense);
    return bitmaps;
  }

  static Stream<Arguments> readersAndBitmaps() {
    return readers().flatMap(r -> bitmaps().stream().map(b -> Arguments.of(r, b)));
  }

  @ParameterizedTest
  @MethodSource("readersAndBitmaps")
  public void testReadsWhatTheDataInputReaderReads(Reader reader, Roaring64Bitmap bitmap)
      throws IOException {
    byte[] bytes = serializePortable(bitmap);
    ByteBuffer buffer = ByteBuffer.wrap(bytes);

    long[] read = reader.read(buffer);

    assertArrayEquals(bitmap.toArray(), read);
    assertArrayEquals(reader.read(new DataInputStream(new ByteArrayInputStream(bytes))), read);
    assertEquals(bytes.length, buffer.position());
  }

  @ParameterizedTest
  @MethodSource("readers")
  public void testMovesThePositionPastTheBitmapOnly(Reader reader) throws IOException {
    Roaring64Bitmap first = Roaring64Bitmap.bitmapOf(1, 2L << 32);
    Roaring64Bitmap second = Roaring64Bitmap.bitmapOf(3L << 32, 4L << 32);
    byte[] firstBytes = serializePortable(first);
    byte[] secondBytes = serializePortable(second);
    ByteBuffer buffer =
        ByteBuffer.allocate(3 + firstBytes.length + secondBytes.length + 5)
            .order(ByteOrder.BIG_ENDIAN);
    buffer.position(3);
    buffer.put(firstBytes).put(secondBytes);
    buffer.position(3);

    assertArrayEquals(first.toArray(), reader.read(buffer));
    assertEquals(3 + firstBytes.length, buffer.position());
    assertArrayEquals(second.toArray(), reader.read(buffer));
    assertEquals(3 + firstBytes.length + secondBytes.length, buffer.position());
    assertEquals(ByteOrder.BIG_ENDIAN, buffer.order());
  }

  @ParameterizedTest
  @MethodSource("readers")
  public void testReadsABucketWhoseReserializedSizeDiffers(Reader reader) throws IOException {
    // a run cookie without run containers: 11 bytes, written back as 18
    ByteBuffer bucket = littleEndian(11);
    bucket.putInt(12347).put((byte) 0).putChar((char) 0).putChar((char) 0).putChar((char) 5);
    byte[] bytes = portable(new int[] {1, 2}, new byte[][] {bucket.array(), bucket.array()});
    ByteBuffer buffer = ByteBuffer.wrap(bytes);

    assertArrayEquals(new long[] {(1L << 32) + 5, (2L << 32) + 5}, reader.read(buffer));
    assertEquals(bytes.length, buffer.position());
  }

  @ParameterizedTest
  @MethodSource("readers")
  public void testRejectsTruncatedInputAndKeepsThePosition(Reader reader) throws IOException {
    byte[] bytes = serializePortable(bitmaps().get(4));
    for (int length = 0; length < bytes.length; length += Math.max(1, length / 7)) {
      ByteBuffer truncated = ByteBuffer.wrap(bytes, 0, length);
      assertThrows(IOException.class, () -> reader.read(truncated), "length " + length);
      assertEquals(0, truncated.position(), "length " + length);
    }
  }

  @ParameterizedTest
  @MethodSource("readers")
  public void testRejectsWhatTheDataInputReaderRejects(Reader reader) {
    byte[] one = serialize(RoaringBitmap.bitmapOf(1));
    List<byte[]> invalid = new ArrayList<>();
    invalid.add(portable(new int[] {7, 7}, new byte[][] {one, one}));
    invalid.add(portable(new int[] {-1, 0}, new byte[][] {one, one}));
    invalid.add(littleEndian(8).putLong(-1L).array());
    invalid.add(littleEndian(8).putLong(1L << 32).array());
    invalid.add(portable(new int[] {0}, new byte[][] {littleEndian(8).putInt(12345).array()}));
    for (byte[] bytes : invalid) {
      assertThrows(
          IOException.class,
          () -> reader.read(new DataInputStream(new ByteArrayInputStream(bytes))));
      ByteBuffer buffer = ByteBuffer.wrap(bytes);
      assertThrows(IOException.class, () -> reader.read(buffer));
      assertEquals(0, buffer.position());
    }
  }

  @Test
  public void testRoaring64BitmapRejectsUnorderedContainerKeys() {
    // two array containers holding {5}, keys 1 then 0
    ByteBuffer bucket = littleEndian(28);
    bucket.putInt(12346).putInt(2).putChar((char) 1).putChar((char) 0);
    bucket.putChar((char) 0).putChar((char) 0).putInt(24).putInt(26);
    bucket.putChar((char) 5).putChar((char) 5);
    byte[] bytes = portable(new int[] {0}, new byte[][] {bucket.array()});

    assertThrows(IOException.class, () -> ROARING_64_BITMAP.read(ByteBuffer.wrap(bytes)));
  }

  @Test
  public void testLeavesTheBitmapUnchangedOnFailure() throws IOException {
    byte[] valid = serializePortable(Roaring64Bitmap.bitmapOf(1, 2L << 32));
    ByteBuffer truncated = ByteBuffer.wrap(valid, 0, valid.length - 1);

    Roaring64Bitmap bitmap = Roaring64Bitmap.bitmapOf(42);
    assertThrows(IOException.class, () -> bitmap.deserializePortable(truncated));
    assertArrayEquals(new long[] {42}, bitmap.toArray());

    Roaring64NavigableMap map = Roaring64NavigableMap.bitmapOf(42);
    assertThrows(IOException.class, () -> map.deserializePortable(truncated));
    assertArrayEquals(new long[] {42}, map.toArray());
  }

  private static byte[] serializePortable(Roaring64Bitmap bitmap) throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    bitmap.serializePortable(new DataOutputStream(bytes));
    return bytes.toByteArray();
  }

  private static byte[] serialize(RoaringBitmap bitmap) {
    ByteBuffer buffer = ByteBuffer.allocate(bitmap.serializedSizeInBytes());
    bitmap.serialize(buffer);
    return buffer.array();
  }

  private static byte[] portable(int[] highs, byte[][] buckets) {
    int size = 8;
    for (byte[] bucket : buckets) {
      size += 4 + bucket.length;
    }
    ByteBuffer buffer = littleEndian(size).putLong(highs.length);
    for (int i = 0; i < highs.length; i++) {
      buffer.putInt(highs[i]).put(buckets[i]);
    }
    return buffer.array();
  }

  private static ByteBuffer littleEndian(int capacity) {
    return ByteBuffer.allocate(capacity).order(ByteOrder.LITTLE_ENDIAN);
  }
}
