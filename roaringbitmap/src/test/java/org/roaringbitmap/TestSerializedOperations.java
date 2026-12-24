package org.roaringbitmap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;

/** In-place operations between a RoaringBitmap and a serialized bitmap. */
public class TestSerializedOperations {

  private static final int SERIAL_COOKIE_NO_RUNCONTAINER = 12346;
  private static final int SERIAL_COOKIE = 12347;

  enum Operation {
    OR {
      @Override
      void inPlace(RoaringBitmap x1, ByteBuffer x2) throws IOException {
        x1.or(x2);
      }

      @Override
      RoaringBitmap expected(RoaringBitmap x1, RoaringBitmap x2) {
        return RoaringBitmap.or(x1, x2);
      }
    },
    AND {
      @Override
      void inPlace(RoaringBitmap x1, ByteBuffer x2) throws IOException {
        x1.and(x2);
      }

      @Override
      RoaringBitmap expected(RoaringBitmap x1, RoaringBitmap x2) {
        return RoaringBitmap.and(x1, x2);
      }
    },
    ANDNOT {
      @Override
      void inPlace(RoaringBitmap x1, ByteBuffer x2) throws IOException {
        x1.andNot(x2);
      }

      @Override
      RoaringBitmap expected(RoaringBitmap x1, RoaringBitmap x2) {
        return RoaringBitmap.andNot(x1, x2);
      }
    },
    XOR {
      @Override
      void inPlace(RoaringBitmap x1, ByteBuffer x2) throws IOException {
        x1.xor(x2);
      }

      @Override
      RoaringBitmap expected(RoaringBitmap x1, RoaringBitmap x2) {
        return RoaringBitmap.xor(x1, x2);
      }
    };

    abstract void inPlace(RoaringBitmap x1, ByteBuffer x2) throws IOException;

    abstract RoaringBitmap expected(RoaringBitmap x1, RoaringBitmap x2);
  }

  /** Containers of all types, with few or many values, that overlap in various ways. */
  private static List<RoaringBitmap> containers() {
    List<RoaringBitmap> list = new ArrayList<>();
    list.add(RoaringBitmap.bitmapOf(0));
    list.add(RoaringBitmap.bitmapOf(65535));
    list.add(RoaringBitmap.bitmapOf(1, 2, 3, 100, 1000, 10000, 65535));
    list.add(every(17, 0, 65536)); // array
    list.add(every(16, 0, 65536)); // largest array
    list.add(every(16, 7, 65536)); // largest array, disjoint from the previous one
    list.add(every(15, 0, 65536)); // small bitmap
    list.add(every(2, 0, 65536)); // bitmap
    list.add(every(2, 1, 65536)); // complement of the previous one
    list.add(every(3, 0, 30000));
    list.add(RoaringBitmap.bitmapOfRange(0, 65536)); // full
    list.add(RoaringBitmap.bitmapOfRange(100, 200));
    list.add(RoaringBitmap.bitmapOfRange(1000, 65536));
    list.add(RoaringBitmap.bitmapOfRange(0, 1000));
    RoaringBitmap runs = new RoaringBitmap();
    RoaringBitmap gaps = new RoaringBitmap();
    for (int i = 0; i < 65536; i += 64) {
      runs.add((long) i, i + 40L);
      gaps.add(i + 40L, i + 64L);
    }
    runs.runOptimize();
    gaps.runOptimize();
    list.add(runs);
    list.add(gaps);
    // a run container with more than 4096 runs: valid, even if it is not compact
    RoaringBitmap manyRuns = RoaringBitmap.bitmapOfRange(0, 65536);
    for (int i = 0; i < 65536; i += 9) {
      manyRuns.remove(i);
    }
    list.add(manyRuns);
    // a bitmap container with all values
    RoaringBitmap full = RoaringBitmap.bitmapOfRange(0, 65536);
    full.removeRunCompression();
    list.add(full);
    return list;
  }

  private static RoaringBitmap every(int step, int start, int end) {
    RoaringBitmap bitmap = new RoaringBitmap();
    for (int i = start; i < end; i += step) {
      bitmap.add(i);
    }
    return bitmap;
  }

  private static RoaringBitmap random(Random random, int maxKey) {
    List<RoaringBitmap> containers = containers();
    RoaringBitmap bitmap = new RoaringBitmap();
    int density = 1 + random.nextInt(4);
    for (int key = 0; key < maxKey; key++) {
      if (random.nextInt(density) == 0) {
        RoaringBitmap c = containers.get(random.nextInt(containers.size()));
        bitmap.append((char) key, c.getContainerPointer().getContainer().clone());
      }
    }
    return bitmap;
  }

  private static byte[] serialize(RoaringBitmap bitmap) {
    ByteBuffer buffer = ByteBuffer.allocate(bitmap.serializedSizeInBytes());
    bitmap.serialize(buffer);
    return buffer.array();
  }

  /** The same bytes, in all kinds of buffers. */
  private static List<ByteBuffer> buffers(byte[] bytes) {
    List<ByteBuffer> list = new ArrayList<>();
    list.add(ByteBuffer.wrap(bytes.clone()));
    list.add(ByteBuffer.wrap(bytes.clone()).order(ByteOrder.LITTLE_ENDIAN).asReadOnlyBuffer());
    for (ByteBuffer buffer :
        new ByteBuffer[] {
          ByteBuffer.allocate(bytes.length + 20), ByteBuffer.allocateDirect(bytes.length + 20)
        }) {
      // not aligned, with other data before and after
      while (buffer.hasRemaining()) {
        buffer.put((byte) 0x55);
      }
      buffer.position(3);
      buffer.put(bytes);
      buffer.position(3);
      list.add(buffer);
      ByteBuffer exact = buffer.duplicate();
      exact.limit(3 + bytes.length);
      list.add(exact.slice());
    }
    return list;
  }

  private static void check(Operation op, RoaringBitmap x1, RoaringBitmap x2) throws IOException {
    RoaringBitmap expected = op.expected(x1, x2);
    byte[] serialized = serialize(x2);
    RoaringBitmap actual = x1.clone();
    ByteBuffer buffer = ByteBuffer.wrap(serialized.clone());
    op.inPlace(actual, buffer);
    assertArrayEquals(serialized, buffer.array(), "the input must not change");
    // the result must not depend on the input
    Arrays.fill(buffer.array(), (byte) 0xFF);
    assertEquals(expected, actual);
    assertTrue(actual.validate());
    // the containers are not shared
    actual.flip(0L, 1L << 20);
    actual.flip(0L, 1L << 20);
    assertEquals(expected, actual);
  }

  private static void checkInvalid(Operation op, byte[] bytes) {
    for (RoaringBitmap x1 :
        new RoaringBitmap[] {
          new RoaringBitmap(), random(new Random(1), 10), RoaringBitmap.bitmapOfRange(0, 1 << 20)
        }) {
      RoaringBitmap copy = x1.clone();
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
    for (RoaringBitmap x1 : containers()) {
      for (RoaringBitmap x2 : containers()) {
        check(op, x1, x2);
      }
      check(op, x1, x1);
      check(op, x1, new RoaringBitmap());
      check(op, new RoaringBitmap(), x1);
    }
  }

  /** The public constructor of BitmapContainer accepts an array of any length. */
  @ParameterizedTest
  @EnumSource(Operation.class)
  public void bitmapContainersOfUnusualLength(Operation op) throws IOException {
    for (int length : new int[] {70, 1023, 1025, 2048}) {
      long[] words = new long[length];
      Arrays.fill(words, 0, Math.min(length, 1024), -1L);
      words[3] = 0;
      int cardinality = 64 * Math.min(length, 1024) - 64;
      RoaringBitmap usual = RoaringBitmap.bitmapOf(1, 2, 3);
      usual.append((char) 1, new BitmapContainer(Arrays.copyOf(words, 1024), cardinality));
      for (RoaringBitmap c : containers()) {
        // the first key changes before the bitmap container is reached
        RoaringBitmap x2 = RoaringBitmap.bitmapOf(1, 7);
        x2.append((char) 1, c.getContainerPointer().getContainer().clone());
        RoaringBitmap x1 = RoaringBitmap.bitmapOf(1, 2, 3);
        x1.append((char) 1, new BitmapContainer(words.clone(), cardinality));
        op.inPlace(x1, ByteBuffer.wrap(serialize(x2)));
        assertEquals(op.expected(usual, x2), x1);
        assertTrue(x1.validate());
      }
    }
  }

  @Test
  public void unionWithFullBitmapContainer() throws IOException {
    RoaringBitmap full = RoaringBitmap.bitmapOfRange(0, 65536);
    for (int length : new int[] {1024, 1025}) {
      long[] words = new long[length];
      Arrays.fill(words, 0, 1024, -1L);
      for (RoaringBitmap x2 : containers()) {
        RoaringBitmap actual = new RoaringBitmap();
        actual.append((char) 0, new BitmapContainer(words.clone(), 65536));
        actual.or(ByteBuffer.wrap(serialize(x2)));
        assertEquals(full, actual);
        // the bitmap container is replaced by a run container
        assertArrayEquals(serialize(full), serialize(actual));
      }
    }
  }

  @Test
  public void unionThatFillsBitmapContainer() throws IOException {
    RoaringBitmap full = RoaringBitmap.bitmapOfRange(0, 65536);
    for (RoaringBitmap x1 :
        new RoaringBitmap[] {
          RoaringBitmap.bitmapOf(5, 1000, 65535), // array container
          RoaringBitmap.bitmapOfRange(100, 200), // run container
        }) {
      RoaringBitmap x2 = RoaringBitmap.andNot(full, x1);
      x2.removeRunCompression();
      RoaringBitmap actual = x1.clone();
      actual.or(ByteBuffer.wrap(serialize(x2)));
      assertEquals(full, actual);
      // the result is a run container, as with the union of two bitmaps
      assertArrayEquals(serialize(RoaringBitmap.or(x1, x2)), serialize(actual));
      assertArrayEquals(serialize(full), serialize(actual));
    }
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  public void randomBitmaps(Operation op) throws IOException {
    Random random = new Random(0xcafe);
    for (int i = 0; i < 500; i++) {
      check(op, random(random, 1 + random.nextInt(20)), random(random, 1 + random.nextInt(20)));
    }
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  public void manyKeys(Operation op) throws IOException {
    RoaringBitmap even = new RoaringBitmap();
    RoaringBitmap thirds = new RoaringBitmap();
    RoaringBitmap all = new RoaringBitmap();
    for (int key = 0; key < 65536; key++) {
      if (key % 2 == 0) {
        even.add(key << 16);
      }
      if (key % 3 == 0) {
        thirds.add((key << 16) + (key % 2));
      }
      all.add(key << 16);
    }
    for (RoaringBitmap x1 : new RoaringBitmap[] {even, thirds, all}) {
      for (RoaringBitmap x2 : new RoaringBitmap[] {even, thirds, all}) {
        check(op, x1, x2);
      }
      check(op, x1, RoaringBitmap.bitmapOf(-1, 5));
      check(op, RoaringBitmap.bitmapOf(-1, 5), x1);
    }
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  public void kindsOfBuffers(Operation op) throws IOException {
    Random random = new Random(0xbeef);
    for (int i = 0; i < 20; i++) {
      RoaringBitmap x1 = random(random, 6);
      RoaringBitmap x2 = random(random, 6);
      RoaringBitmap expected = op.expected(x1, x2);
      for (ByteBuffer buffer : buffers(serialize(x2))) {
        ByteBuffer before = buffer.duplicate();
        ByteOrder order = buffer.order();
        RoaringBitmap actual = x1.clone();
        op.inPlace(actual, buffer);
        assertEquals(expected, actual);
        assertEquals(before.position(), buffer.position());
        assertEquals(before.limit(), buffer.limit());
        assertEquals(order, buffer.order());
      }
    }
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  public void fastRank(Operation op) throws IOException {
    RoaringBitmap x2 = RoaringBitmap.bitmapOf(1, 5, 1 << 16, 3 << 16);
    FastRankRoaringBitmap x1 = new FastRankRoaringBitmap();
    x1.add(1, 2, 3, 1 << 16, 2 << 16);
    assertEquals(5, x1.rank(4 << 16)); // fills the cache
    op.inPlace(x1, ByteBuffer.wrap(serialize(x2)));
    RoaringBitmap expected = op.expected(RoaringBitmap.bitmapOf(1, 2, 3, 1 << 16, 2 << 16), x2);
    assertEquals(expected, x1);
    for (int value : new int[] {0, 1, 4, 5, 1 << 16, 2 << 16, 4 << 16}) {
      assertEquals(expected.rank(value), x1.rank(value));
    }
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  public void truncated(Operation op) {
    RoaringBitmap noRuns = every(1000, 0, 200000);
    noRuns.or(every(3, 65536, 131072));
    RoaringBitmap runs = noRuns.clone();
    runs.add(200000L, 300000L);
    RoaringBitmap fewRuns = RoaringBitmap.bitmapOf(1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 100000);
    fewRuns.runOptimize();
    for (RoaringBitmap bitmap : new RoaringBitmap[] {noRuns, runs, fewRuns}) {
      byte[] bytes = serialize(bitmap);
      RoaringBitmap x1 = RoaringBitmap.bitmapOf(1, 2, 1 << 17);
      RoaringBitmap copy = x1.clone();
      for (int length = 0; length < bytes.length; length++) {
        ByteBuffer buffer = ByteBuffer.wrap(bytes, 0, length);
        assertThrows(IOException.class, () -> op.inPlace(x1, buffer));
      }
      assertEquals(copy, x1);
    }
  }

  private static byte[] littleEndian(int[] ints, int... chars) {
    ByteBuffer buffer =
        ByteBuffer.allocate(4 * ints.length + 2 * chars.length).order(ByteOrder.LITTLE_ENDIAN);
    for (int i : ints) {
      buffer.putInt(i);
    }
    for (int c : chars) {
      buffer.putChar((char) c);
    }
    return buffer.array();
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  public void invalidHeaders(Operation op) {
    checkInvalid(op, new byte[] {});
    checkInvalid(op, littleEndian(new int[] {0}));
    checkInvalid(op, littleEndian(new int[] {SERIAL_COOKIE_NO_RUNCONTAINER | (1 << 16), 0}));
    for (int size : new int[] {-1, Integer.MIN_VALUE, Integer.MAX_VALUE, 65537, 65536, 1}) {
      checkInvalid(op, littleEndian(new int[] {SERIAL_COOKIE_NO_RUNCONTAINER, size}));
    }
    checkInvalid(op, littleEndian(new int[] {SERIAL_COOKIE | (0xFFFF << 16)}));
    // keys that are equal, then out of order
    int[] header = {SERIAL_COOKIE_NO_RUNCONTAINER, 2};
    checkInvalid(op, littleEndian(header, 1, 0, 1, 0, 0, 0, 0, 0, 5, 6));
    checkInvalid(op, littleEndian(header, 2, 0, 1, 0, 0, 0, 0, 0, 5, 6));
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  public void invalidArrays(Operation op) {
    // the values are compared four at a time: put the mistake at all positions
    for (int cardinality = 2; cardinality <= 20; cardinality++) {
      for (int bad = 1; bad < cardinality; bad++) {
        for (int spacing : new int[] {1, 3000}) {
          for (int difference : new int[] {0, 1}) {
            int[] chars = new int[4 + cardinality];
            chars[1] = cardinality - 1;
            for (int i = 0; i < cardinality; i++) {
              chars[4 + i] = spacing * i;
            }
            chars[4 + bad] = chars[4 + bad - 1] - difference;
            if (chars[4 + bad] < 0) {
              continue;
            }
            checkInvalid(op, littleEndian(new int[] {SERIAL_COOKIE_NO_RUNCONTAINER, 1}, chars));
          }
        }
      }
    }
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  public void invalidBitmaps(Operation op) {
    byte[] bytes = serialize(every(3, 0, 65536));
    for (int position : new int[] {16, 1000, bytes.length - 1}) {
      byte[] copy = bytes.clone();
      copy[position] ^= 0x10; // one more or one fewer value
      checkInvalid(op, copy);
    }
  }

  @ParameterizedTest
  @EnumSource(Operation.class)
  public void invalidRuns(Operation op) throws IOException {
    int[][] invalid = {
      {0}, // no run
      {1, 1, 65535}, // too long
      {2, 10, 5, 15, 2}, // overlap
      {2, 10, 5, 16, 2}, // touch
      {2, 10, 5, 3, 2}, // not sorted
      {2, 10, 5, 10, 5}, // equal
      {2, 65000, 60000, 1, 2}, // the first one is too long
      {2, 10, 5, 20, 65516}, // the last one is too long
    };
    for (int[] runs : invalid) {
      checkInvalid(op, run(runs));
    }
    // the largest valid runs
    for (int[] runs : new int[][] {{1, 0, 65535}, {1, 65535, 0}, {2, 10, 5, 17, 65518}}) {
      RoaringBitmap x2 = new RoaringBitmap();
      x2.deserialize(ByteBuffer.wrap(run(runs)));
      assertTrue(x2.validate());
      check(op, every(3, 0, 65536), x2);
    }
  }

  /** One run container; the cardinality in the header is wrong, and must be ignored. */
  private static byte[] run(int... content) {
    ByteBuffer buffer = ByteBuffer.allocate(9 + 2 * content.length).order(ByteOrder.LITTLE_ENDIAN);
    buffer.putInt(SERIAL_COOKIE).put((byte) 1).putChar((char) 0).putChar((char) 7);
    for (int c : content) {
      buffer.putChar((char) c);
    }
    return buffer.array();
  }

  @Test
  public void acceptsWhatValidateAccepts() {
    Random random = new Random(0xf00d);
    int valid = 0;
    int invalid = 0;
    for (int i = 0; i < 20_000; i++) {
      RoaringBitmap source = random(random, 5);
      // small containers, so that changes to the headers are frequent
      source.and(RoaringBitmap.bitmapOf(0, 1, 2, 3, 100, 65536, 65537, 65539, 1 << 17, 1 << 18));
      source.runOptimize();
      byte[] bytes = serialize(source);
      for (int change = random.nextInt(3); change >= 0; change--) {
        bytes[random.nextInt(bytes.length)] ^= (byte) (1 << random.nextInt(8));
      }
      RoaringBitmap x2 = new RoaringBitmap();
      boolean accepted;
      try {
        x2.deserialize(ByteBuffer.wrap(bytes));
        accepted = x2.validate();
      } catch (IOException | RuntimeException e) {
        accepted = false;
      }
      RoaringBitmap x1 = random(random, 5);
      for (Operation op : Operation.values()) {
        RoaringBitmap actual = x1.clone();
        try {
          op.inPlace(actual, ByteBuffer.wrap(bytes));
          assertTrue(accepted);
          assertEquals(op.expected(x1, x2), actual);
        } catch (IOException e) {
          if (accepted) {
            fail(e);
          }
          assertEquals(x1, actual);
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
