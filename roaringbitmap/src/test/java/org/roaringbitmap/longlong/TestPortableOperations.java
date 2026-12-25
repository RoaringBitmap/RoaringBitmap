package org.roaringbitmap.longlong;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import org.roaringbitmap.RoaringBitmap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

/**
 * In-place operations between a Roaring64Bitmap and a bitmap serialized in the portable format.
 */
public class TestPortableOperations {

  private static final int SERIAL_COOKIE_NO_RUNCONTAINER = 12346;
  private static final int SERIAL_COOKIE = 12347;

  // on both sides of the signed boundary
  private static final long[] HIGHS = {0, 1, 2, 300, 0x7FFFFFFFL, 0x80000000L, 0xFFFFFFFFL};

  enum Operation {
    OR {
      @Override
      void inPlace(Roaring64Bitmap x1, ByteBuffer x2) throws IOException {
        x1.orPortable(x2);
      }

      @Override
      Roaring64Bitmap expected(Roaring64Bitmap x1, Roaring64Bitmap x2) {
        return Roaring64Bitmap.or(x1, x2);
      }
    },
    AND {
      @Override
      void inPlace(Roaring64Bitmap x1, ByteBuffer x2) throws IOException {
        x1.andPortable(x2);
      }

      @Override
      Roaring64Bitmap expected(Roaring64Bitmap x1, Roaring64Bitmap x2) {
        return Roaring64Bitmap.and(x1, x2);
      }
    },
    ANDNOT {
      @Override
      void inPlace(Roaring64Bitmap x1, ByteBuffer x2) throws IOException {
        x1.andNotPortable(x2);
      }

      @Override
      Roaring64Bitmap expected(Roaring64Bitmap x1, Roaring64Bitmap x2) {
        return Roaring64Bitmap.andNot(x1, x2);
      }
    },
    XOR {
      @Override
      void inPlace(Roaring64Bitmap x1, ByteBuffer x2) throws IOException {
        x1.xorPortable(x2);
      }

      @Override
      Roaring64Bitmap expected(Roaring64Bitmap x1, Roaring64Bitmap x2) {
        return Roaring64Bitmap.xor(x1, x2);
      }
    };

    abstract void inPlace(Roaring64Bitmap x1, ByteBuffer x2) throws IOException;

    abstract Roaring64Bitmap expected(Roaring64Bitmap x1, Roaring64Bitmap x2);
  }

  /** Bitmaps with values in [0, 65536), with all types of containers. */
  private static List<RoaringBitmap> containers() {
    List<RoaringBitmap> list = new ArrayList<>();
    list.add(RoaringBitmap.bitmapOf(7));
    list.add(RoaringBitmap.bitmapOf(0, 1, 2, 3, 100, 65535));
    list.add(every(16, 0));
    list.add(every(16, 1));
    list.add(every(3, 0));
    list.add(every(3, 1));
    list.add(every(2, 0));
    list.add(every(2, 1));
    list.add(RoaringBitmap.bitmapOfRange(0, 65536));
    list.add(RoaringBitmap.bitmapOfRange(10, 60000));
    RoaringBitmap runs = new RoaringBitmap();
    for (int i = 0; i < 65536; i += 64) {
      runs.add((long) i, i + 40L);
    }
    runs.runOptimize();
    list.add(runs);
    RoaringBitmap full = RoaringBitmap.bitmapOfRange(0, 65536);
    full.removeRunCompression();
    list.add(full);
    return list;
  }

  private static RoaringBitmap every(int step, int start) {
    RoaringBitmap bitmap = new RoaringBitmap();
    for (int i = start; i < 65536; i += step) {
      bitmap.add(i);
    }
    return bitmap;
  }

  private static final List<RoaringBitmap> CONTAINERS = containers();

  private static byte[] serialize(RoaringBitmap bitmap) {
    ByteBuffer buffer = ByteBuffer.allocate(bitmap.serializedSizeInBytes());
    bitmap.serialize(buffer);
    return buffer.array();
  }

  private static byte[] serialize(Roaring64Bitmap bitmap) throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    bitmap.serializePortable(new DataOutputStream(bytes));
    return bytes.toByteArray();
  }

  private static Roaring64Bitmap deserialize(byte[] bytes) throws IOException {
    Roaring64Bitmap bitmap = new Roaring64Bitmap();
    bitmap.deserializePortable(ByteBuffer.wrap(bytes));
    return bitmap;
  }

  /** The portable format, with buckets that need not be valid. */
  private static byte[] portable(long[] highs, byte[]... buckets) {
    int size = 8;
    for (byte[] bucket : buckets) {
      size += 4 + bucket.length;
    }
    ByteBuffer buffer = ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
    buffer.putLong(highs.length);
    for (int i = 0; i < highs.length; i++) {
      buffer.putInt((int) highs[i]).put(buckets[i]);
    }
    return buffer.array();
  }

  private static Roaring64Bitmap random(Random random, int maxKey) throws IOException {
    int bucketDensity = 1 + random.nextInt(4);
    int density = 1 + random.nextInt(4);
    List<byte[]> buckets = new ArrayList<>();
    long[] highs = new long[HIGHS.length];
    for (long high : HIGHS) {
      if (random.nextInt(bucketDensity) == 0) {
        RoaringBitmap bucket = new RoaringBitmap();
        for (int key = 0; key < maxKey; key++) {
          if (random.nextInt(density) == 0) {
            RoaringBitmap c = CONTAINERS.get(random.nextInt(CONTAINERS.size()));
            char k = (char) (random.nextBoolean() ? key : 65536 - maxKey + key);
            if (bucket.isEmpty() || (bucket.last() >>> 16) < k) {
              bucket.append(k, c.getContainerPointer().getContainer().clone());
            }
          }
        }
        highs[buckets.size()] = high;
        buckets.add(serialize(bucket));
      }
    }
    return deserialize(
        portable(Arrays.copyOf(highs, buckets.size()), buckets.toArray(new byte[0][])));
  }

  private static void check(Operation op, Roaring64Bitmap x1, Roaring64Bitmap x2)
      throws IOException {
    Roaring64Bitmap expected = op.expected(x1, x2);
    byte[] serialized = serialize(x2);
    Roaring64Bitmap actual = x1.clone();
    ByteBuffer buffer = ByteBuffer.wrap(serialized.clone());
    op.inPlace(actual, buffer);
    assertEquals(serialized.length, buffer.position());
    assertArrayEquals(serialized, buffer.array(), "the input must not change");
    // the result must not depend on the input
    Arrays.fill(buffer.array(), (byte) 0xFF);
    checkEquals(expected, actual);
    // the containers of the result can be modified
    actual.flip(5);
    actual.flip(5);
    actual.or(x2);
    checkEquals(Roaring64Bitmap.or(expected, x2), actual);
  }

  private static void checkEquals(Roaring64Bitmap expected, Roaring64Bitmap actual) {
    assertEquals(expected, actual);
    assertEquals(expected.getLongCardinality(), actual.getLongCardinality());
    assertTrue(actual.validate());
    assertEquals(expected.isEmpty(), actual.isEmpty());
    if (!expected.isEmpty()) {
      // an empty container that stays would break these
      assertEquals(expected.first(), actual.first());
      assertEquals(expected.last(), actual.last());
    }
  }

  private static void checkInvalid(Operation op, byte[] bytes) throws IOException {
    for (Roaring64Bitmap x1 :
        new Roaring64Bitmap[] {
          new Roaring64Bitmap(),
          random(new Random(1), 5),
          Roaring64Bitmap.bitmapOf(1, 1L << 32, 1L << 33, -1L)
        }) {
      Roaring64Bitmap copy = x1.clone();
      for (ByteBuffer buffer :
          new ByteBuffer[] {
            ByteBuffer.wrap(bytes), ByteBuffer.allocateDirect(bytes.length).put(bytes)
          }) {
        buffer.position(0);
        assertThrows(IOException.class, () -> op.inPlace(x1, buffer));
        assertEquals(0, buffer.position());
        assertEquals(copy, x1);
      }
    }
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  public void containerPairs(Operation op) throws IOException {
    for (RoaringBitmap c1 : CONTAINERS) {
      Roaring64Bitmap x1 = deserialize(portable(new long[] {3}, serialize(c1)));
      for (RoaringBitmap c2 : CONTAINERS) {
        check(op, x1, deserialize(portable(new long[] {3}, serialize(c2))));
      }
      check(op, x1, new Roaring64Bitmap());
      check(op, new Roaring64Bitmap(), x1);
    }
  }

  @Test
  public void unionWithFullBitmapContainer() throws IOException {
    RoaringBitmap full = RoaringBitmap.bitmapOfRange(0, 65536);
    byte[] expected = portable(new long[] {3}, serialize(full));
    RoaringBitmap bitmapContainer = full.clone();
    bitmapContainer.removeRunCompression();
    for (RoaringBitmap c : CONTAINERS) {
      Roaring64Bitmap actual = deserialize(portable(new long[] {3}, serialize(bitmapContainer)));
      actual.orPortable(ByteBuffer.wrap(portable(new long[] {3}, serialize(c))));
      // the bitmap container is replaced by a run container
      assertArrayEquals(expected, serialize(actual));
    }
  }

  @Test
  public void unionThatFillsBitmapContainer() throws IOException {
    RoaringBitmap full = RoaringBitmap.bitmapOfRange(0, 65536);
    byte[] expected = portable(new long[] {3}, serialize(full));
    for (RoaringBitmap x1 :
        new RoaringBitmap[] {
          RoaringBitmap.bitmapOf(5, 1000, 65535), // array container
          RoaringBitmap.bitmapOfRange(100, 200), // run container
        }) {
      RoaringBitmap x2 = RoaringBitmap.andNot(full, x1);
      x2.removeRunCompression();
      Roaring64Bitmap actual = deserialize(portable(new long[] {3}, serialize(x1)));
      actual.orPortable(ByteBuffer.wrap(portable(new long[] {3}, serialize(x2))));
      // the result is a run container
      assertArrayEquals(expected, serialize(actual));
    }
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  public void randomBitmaps(Operation op) throws IOException {
    Random random = new Random(0xcafe);
    for (int i = 0; i < 300; i++) {
      Roaring64Bitmap x1 = random(random, 1 + random.nextInt(8));
      check(op, x1, random(random, 1 + random.nextInt(8)));
      check(op, x1, x1);
    }
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  public void manyBuckets(Operation op) throws IOException {
    // enough keys for all types of nodes in the tree
    Roaring64Bitmap even = new Roaring64Bitmap();
    Roaring64Bitmap thirds = new Roaring64Bitmap();
    Roaring64Bitmap all = new Roaring64Bitmap();
    for (long high = 0; high < 3000; high++) {
      long value = high * 0x0010_0100_0000L + (high % 5 << 16);
      if (high % 2 == 0) {
        even.addLong(value);
      }
      if (high % 3 == 0) {
        thirds.addLong(value + high % 2);
      }
      all.addLong(value);
    }
    for (Roaring64Bitmap x1 : new Roaring64Bitmap[] {even, thirds, all}) {
      for (Roaring64Bitmap x2 : new Roaring64Bitmap[] {even, thirds, all}) {
        check(op, x1, x2);
      }
      check(op, x1, Roaring64Bitmap.bitmapOf(5, -1L));
      check(op, Roaring64Bitmap.bitmapOf(5, -1L), x1);
    }
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  public void kindsOfBuffers(Operation op) throws IOException {
    Random random = new Random(0xbeef);
    for (int i = 0; i < 20; i++) {
      Roaring64Bitmap x1 = random(random, 4);
      Roaring64Bitmap x2 = random(random, 4);
      Roaring64Bitmap expected = op.expected(x1, x2);
      byte[] bytes = serialize(x2);
      for (ByteBuffer buffer :
          new ByteBuffer[] {
            ByteBuffer.allocate(bytes.length + 20),
            ByteBuffer.allocateDirect(bytes.length + 20),
            ByteBuffer.allocate(bytes.length + 3).order(ByteOrder.LITTLE_ENDIAN)
          }) {
        // not aligned, with other data before and after
        while (buffer.hasRemaining()) {
          buffer.put((byte) 0x55);
        }
        buffer.position(3);
        buffer.put(bytes);
        buffer.position(3);
        for (ByteBuffer b :
            new ByteBuffer[] {buffer, buffer.asReadOnlyBuffer().order(buffer.order())}) {
          b.position(3);
          int limit = b.limit();
          Roaring64Bitmap actual = x1.clone();
          op.inPlace(actual, b);
          checkEquals(expected, actual);
          assertEquals(3 + bytes.length, b.position());
          assertEquals(limit, b.limit());
          assertEquals(buffer.order(), b.order());
        }
      }
    }
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  public void severalBitmapsInABuffer(Operation op) throws IOException {
    Random random = new Random(0xabcd);
    Roaring64Bitmap x1 = random(random, 4);
    Roaring64Bitmap x2 = random(random, 4);
    Roaring64Bitmap x3 = random(random, 4);
    byte[] bytes2 = serialize(x2);
    byte[] bytes3 = serialize(x3);
    ByteBuffer buffer = ByteBuffer.allocate(bytes2.length + bytes3.length);
    buffer.put(bytes2).put(bytes3);
    buffer.position(0);
    Roaring64Bitmap actual = x1.clone();
    op.inPlace(actual, buffer);
    op.inPlace(actual, buffer);
    checkEquals(op.expected(op.expected(x1, x2), x3), actual);
    assertEquals(0, buffer.remaining());
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  public void truncated(Operation op) throws IOException {
    Roaring64Bitmap bitmap = Roaring64Bitmap.bitmapOf(1, 2, 3, 100000, 1L << 32, 1L << 40, -1L);
    bitmap.addRange(5L << 32, (5L << 32) + 100000);
    for (long i = 0; i < 65536; i += 3) {
      bitmap.addLong((6L << 32) + i);
    }
    bitmap.runOptimize();
    byte[] bytes = serialize(bitmap);
    Roaring64Bitmap x1 = Roaring64Bitmap.bitmapOf(1, 2, 1L << 32, 7L << 32);
    Roaring64Bitmap copy = x1.clone();
    for (int length = 0; length < bytes.length; length++) {
      ByteBuffer buffer = ByteBuffer.wrap(bytes, 0, length);
      assertThrows(IOException.class, () -> op.inPlace(x1, buffer));
      assertEquals(0, buffer.position());
    }
    assertEquals(copy, x1);
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  public void invalid(Operation op) throws IOException {
    byte[] one = serialize(RoaringBitmap.bitmapOf(1));
    // the bucket count
    for (long count : new long[] {-1, Long.MIN_VALUE, 1L << 32, 0xFFFFFFFFL, 2}) {
      byte[] bytes = portable(new long[] {1}, one);
      ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).putLong(count);
      checkInvalid(op, bytes);
    }
    // the bucket keys: equal, then out of order when unsigned
    checkInvalid(op, portable(new long[] {1, 1}, one, one));
    checkInvalid(op, portable(new long[] {0xFFFFFFFFL, 0}, one, one));
    // the mistake is in the last bucket: the first one must not be used
    checkInvalid(op, portable(new long[] {1, 2}, one, new byte[one.length]));
    byte[] cardinality = serialize(every(3, 0));
    cardinality[1000] ^= 0x10;
    checkInvalid(op, portable(new long[] {1, 2}, one, cardinality));
    ByteBuffer array = ByteBuffer.allocate(20).order(ByteOrder.LITTLE_ENDIAN);
    array.putInt(SERIAL_COOKIE_NO_RUNCONTAINER).putInt(1).putChar((char) 0).putChar((char) 1);
    array.putInt(16).putChar((char) 9).putChar((char) 9);
    checkInvalid(op, portable(new long[] {1, 2}, one, array.array()));
    checkInvalid(op, portable(new long[] {1, 2}, one, runs(0, 2, 10, 5, 16, 2)));
    checkInvalid(op, portable(new long[] {1, 2}, one, runs(0, 1, 1, 65535)));
  }

  /** One run container: the cardinality in the header is wrong, and must be ignored. */
  private static byte[] runs(int key, int... content) {
    ByteBuffer buffer = ByteBuffer.allocate(9 + 2 * content.length).order(ByteOrder.LITTLE_ENDIAN);
    buffer.putInt(SERIAL_COOKIE).put((byte) 1).putChar((char) key).putChar((char) 7);
    for (int c : content) {
      buffer.putChar((char) c);
    }
    return buffer.array();
  }

  /** The deserializer ignores empty buckets and containers: they are valid. */
  @ParameterizedTest
  @EnumSource(Operation.class)
  public void emptyBucketsAndContainers(Operation op) throws IOException {
    byte[] empty = serialize(new RoaringBitmap());
    byte[] some = serialize(RoaringBitmap.bitmapOf(1, 2, 1 << 16));
    byte[] noRun = runs(0, 0);
    for (byte[] bytes :
        new byte[][] {
          portable(new long[] {1}, empty),
          portable(new long[] {1}, noRun),
          portable(new long[] {0, 1, 2, 3, 4}, noRun, empty, some, noRun, empty),
          portable(new long[] {0, 1, 2}, some, noRun, some)
        }) {
      Roaring64Bitmap x2 = deserialize(bytes);
      assertTrue(x2.validate());
      for (Roaring64Bitmap x1 :
          new Roaring64Bitmap[] {
            new Roaring64Bitmap(),
            Roaring64Bitmap.bitmapOf(1, 5, 1L << 32, 2L << 32, (2L << 32) + 1, 4L << 32)
          }) {
        Roaring64Bitmap actual = x1.clone();
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        op.inPlace(actual, buffer);
        checkEquals(op.expected(x1, x2), actual);
        assertEquals(bytes.length, buffer.position());
      }
    }
  }

  @Test
  public void acceptsWhatValidateAccepts() throws IOException {
    Random random = new Random(0xf00d);
    int valid = 0;
    int invalid = 0;
    for (int i = 0; i < 20_000; i++) {
      // small containers, so that changes to the headers are frequent
      Roaring64Bitmap source = new Roaring64Bitmap();
      for (int j = random.nextInt(12); j >= 0; j--) {
        long high = HIGHS[random.nextInt(HIGHS.length)] << 32;
        long start = high | (random.nextInt(3) << 16) | random.nextInt(20);
        source.addRange(start, start + 1 + random.nextInt(8));
      }
      if (random.nextBoolean()) {
        source.runOptimize();
      }
      byte[] bytes = serialize(source);
      for (int change = random.nextInt(3); change >= 0; change--) {
        bytes[random.nextInt(bytes.length)] ^= (byte) (1 << random.nextInt(8));
      }
      Roaring64Bitmap x2 = new Roaring64Bitmap();
      ByteBuffer reference = ByteBuffer.wrap(bytes);
      boolean accepted;
      try {
        x2.deserializePortable(reference);
        accepted = x2.validate();
      } catch (IOException | RuntimeException e) {
        accepted = false;
      }
      Roaring64Bitmap x1 = random(random, 3);
      for (Operation op : Operation.values()) {
        Roaring64Bitmap actual = x1.clone();
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        try {
          op.inPlace(actual, buffer);
          assertTrue(accepted);
          checkEquals(op.expected(x1, x2), actual);
          assertEquals(reference.position(), buffer.position());
        } catch (IOException e) {
          if (accepted) {
            fail(e);
          }
          assertEquals(x1, actual);
          assertEquals(0, buffer.position());
        }
      }
      if (accepted) {
        valid++;
      } else {
        invalid++;
      }
    }
    assertTrue(valid > 1000);
    assertTrue(invalid > 1000);
  }
}
