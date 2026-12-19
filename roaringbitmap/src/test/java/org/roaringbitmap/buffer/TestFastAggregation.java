package org.roaringbitmap.buffer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.roaringbitmap.SeededTestData.TestDataSet.testCase;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.LongBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

@Execution(ExecutionMode.CONCURRENT)
public class TestFastAggregation {

  private static ImmutableRoaringBitmap toDirect(MutableRoaringBitmap r) {
    ByteBuffer buffer = ByteBuffer.allocateDirect(r.serializedSizeInBytes());
    r.serialize(buffer);
    buffer.flip();
    return new ImmutableRoaringBitmap(buffer);
  }

  private static ImmutableRoaringBitmap toMapped(MutableRoaringBitmap r) {
    ByteArrayOutputStream bos = new ByteArrayOutputStream();
    DataOutputStream dos = new DataOutputStream(bos);
    try {
      r.serialize(dos);
      dos.close();
    } catch (IOException e) {
      throw new RuntimeException(e.toString());
    }
    ByteBuffer bb = ByteBuffer.wrap(bos.toByteArray());
    return new ImmutableRoaringBitmap(bb);
  }

  @Test
  public void testNaiveAnd() {
    int[] array1 = {39173, 39174};
    int[] array2 = {39173, 39174, 39175, 39176, 39177, 39178, 39179};
    int[] array3 = {39173, 39174};
    int[] array4 = {};
    MutableRoaringBitmap data1 = MutableRoaringBitmap.bitmapOf(array1);
    MutableRoaringBitmap data2 = MutableRoaringBitmap.bitmapOf(array2);
    MutableRoaringBitmap data3 = MutableRoaringBitmap.bitmapOf(array3);
    MutableRoaringBitmap data4 = MutableRoaringBitmap.bitmapOf(array4);
    assertEquals(data3, BufferFastAggregation.naive_and(data1, data2));
    assertEquals(new MutableRoaringBitmap(), BufferFastAggregation.naive_and(data4));
  }

  // Words past the container must not become part of the intersection.
  @Test
  public void workShyAndIgnoresSpareBufferWords() {
    MutableRoaringBitmap left = new MutableRoaringBitmap();
    MutableRoaringBitmap right = new MutableRoaringBitmap();
    for (int i = 0; i < 4097; i++) {
      left.add(i);
      right.add(i);
    }
    long[] buffer = new long[1025];
    buffer[1024] = -1L;
    MutableRoaringBitmap result = BufferFastAggregation.workShyAnd(buffer, left, right);
    assertEquals(left, result);

    result = BufferFastAggregation.workAndMemoryShyAnd(buffer, left, right);
    assertEquals(left, result);

    result = BufferFastAggregation.workShyAnd(buffer, Arrays.asList(left, right).iterator());
    assertEquals(left, result);

    // More than 4096 values stay in a bitmap container. The spare word is not a bit.
    MutableRoaringBitmap denseLeft = new MutableRoaringBitmap();
    MutableRoaringBitmap denseRight = new MutableRoaringBitmap();
    denseLeft.add(0L, 6000L);
    denseRight.add(0L, 6000L);
    buffer[1024] = -1L;
    assertEquals(denseLeft, BufferFastAggregation.workShyAnd(buffer, denseLeft, denseRight));
    assertEquals(
        denseLeft, BufferFastAggregation.workAndMemoryShyAnd(buffer, denseLeft, denseRight));
    assertEquals(
        denseLeft,
        BufferFastAggregation.workShyAnd(
            buffer, Arrays.asList(denseLeft, denseRight).iterator()));
  }

  // One workspace is refilled for every shared key, including a buffer that is not 1024 words.
  @Test
  public void workShyAndReusesWorkspaceAcrossKeys() {
    MutableRoaringBitmap[] bitmaps = new MutableRoaringBitmap[4];
    for (int i = 0; i < bitmaps.length; i++) {
      bitmaps[i] = new MutableRoaringBitmap();
      bitmaps[i].add(0L, 4096L);
    }
    for (int key = 1; key < 32; key++) {
      int value = key << 16;
      for (MutableRoaringBitmap bitmap : bitmaps) {
        bitmap.add(value);
      }
    }
    MutableRoaringBitmap expected = BufferFastAggregation.naive_and(bitmaps);
    assertEquals(expected, BufferFastAggregation.workShyAnd(new long[1025], bitmaps));
    assertEquals(expected, BufferFastAggregation.workAndMemoryShyAnd(new long[1025], bitmaps));
    assertEquals(
        expected,
        BufferFastAggregation.workShyAnd(new long[1025], Arrays.asList(bitmaps).iterator()));
    assertEquals(expected, BufferFastAggregation.workShyAnd(new long[1024], bitmaps));
    assertEquals(expected, BufferFastAggregation.workAndMemoryShyAnd(new long[1024], bitmaps));
  }

  // A longer buffer is the caller's key bitmap. The next call must not keep the previous
  // intersection.
  @Test
  public void workShyAndOversizedBufferCanBeReused() {
    MutableRoaringBitmap[] first = new MutableRoaringBitmap[4];
    MutableRoaringBitmap[] second = new MutableRoaringBitmap[4];
    for (int i = 0; i < 4; i++) {
      first[i] = new MutableRoaringBitmap();
      second[i] = new MutableRoaringBitmap();
      first[i].add(0L, 4096L);
      second[i].add(100L, 200L);
    }
    long[] buffer = new long[1025];
    assertEquals(
        BufferFastAggregation.naive_and(first), BufferFastAggregation.workShyAnd(buffer, first));
    Arrays.fill(buffer, 0L);
    assertEquals(
        BufferFastAggregation.naive_and(second), BufferFastAggregation.workShyAnd(buffer, second));
    Arrays.fill(buffer, 0L);
    assertEquals(
        BufferFastAggregation.naive_and(first),
        BufferFastAggregation.workAndMemoryShyAnd(buffer, first));
  }

  @Test
  public void intersectArrayIntoBitmapHonorsTheBufferLimit() {
    long[] raw = new long[32768];
    Arrays.fill(raw, -1L);
    LongBuffer view = LongBuffer.wrap(raw, 0, 1024);
    CharBuffer values = CharBuffer.wrap(new char[] {0, 65, 1000});
    assertEquals(3, BufferUtil.intersectArrayIntoBitmap(view, values, 3));
    assertEquals(-1L, raw[1024]);
    assertEquals(-1L, raw[raw.length - 1]);
    MutableRoaringBitmap left = new MutableRoaringBitmap();
    MutableRoaringBitmap right = new MutableRoaringBitmap();
    for (int key = 0; key < 128; key++) {
      int value = key << 16;
      left.add(value);
      left.add(value + 1);
      right.add(value);
    }
    long[] buffer = new long[32768];
    assertEquals(
        BufferFastAggregation.naive_and(left, right),
        BufferFastAggregation.workShyAnd(buffer, left, right));
    Arrays.fill(buffer, 0L);
    assertEquals(
        BufferFastAggregation.naive_and(left, right),
        BufferFastAggregation.workAndMemoryShyAnd(buffer, left, right));
  }

  @Test
  public void testPriorityQueueOr() {
    int[] array1 = {1232, 3324, 123, 43243, 1322, 7897, 8767};
    int[] array2 = {39173, 39174, 39175, 39176, 39177, 39178, 39179};
    int[] array3 = {
      1232, 3324, 123, 43243, 1322, 7897, 8767, 39173, 39174, 39175, 39176, 39177, 39178, 39179
    };
    int[] array4 = {};
    ArrayList<MutableRoaringBitmap> data5 = new ArrayList<>();
    ArrayList<MutableRoaringBitmap> data6 = new ArrayList<>();
    MutableRoaringBitmap data1 = MutableRoaringBitmap.bitmapOf(array1);
    MutableRoaringBitmap data2 = MutableRoaringBitmap.bitmapOf(array2);
    MutableRoaringBitmap data3 = MutableRoaringBitmap.bitmapOf(array3);
    MutableRoaringBitmap data4 = MutableRoaringBitmap.bitmapOf(array4);
    data5.add(data1);
    data5.add(data2);
    assertEquals(data3, BufferFastAggregation.priorityqueue_or(data1, data2));
    assertEquals(data1, BufferFastAggregation.priorityqueue_or(data1));
    assertEquals(data1, BufferFastAggregation.priorityqueue_or(data1, data4));
    assertEquals(data3, BufferFastAggregation.priorityqueue_or(data5.iterator()));
    assertEquals(
        new MutableRoaringBitmap(), BufferFastAggregation.priorityqueue_or(data6.iterator()));
    data6.add(data1);
    assertEquals(data1, BufferFastAggregation.priorityqueue_or(data6.iterator()));
  }

  @Test
  public void testPriorityQueueXor() {
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          int[] array1 = {1232, 3324, 123, 43243, 1322, 7897, 8767};
          int[] array2 = {39173, 39174, 39175, 39176, 39177, 39178, 39179};
          int[] array3 = {
            1232, 3324, 123, 43243, 1322, 7897, 8767, 39173, 39174, 39175, 39176, 39177, 39178,
            39179
          };
          ImmutableRoaringBitmap data1 = MutableRoaringBitmap.bitmapOf(array1);
          ImmutableRoaringBitmap data2 = MutableRoaringBitmap.bitmapOf(array2);
          ImmutableRoaringBitmap data3 = MutableRoaringBitmap.bitmapOf(array3);
          assertEquals(data3, BufferFastAggregation.priorityqueue_xor(data1, data2));
          BufferFastAggregation.priorityqueue_xor(data1);
        });
  }

  @Test
  public void testNaiveAndMapped() {
    int[] array1 = {39173, 39174};
    int[] array2 = {39173, 39174, 39175, 39176, 39177, 39178, 39179};
    int[] array3 = {39173, 39174};
    int[] array4 = {};
    ImmutableRoaringBitmap data1 = toMapped(MutableRoaringBitmap.bitmapOf(array1));
    ImmutableRoaringBitmap data2 = toMapped(MutableRoaringBitmap.bitmapOf(array2));
    ImmutableRoaringBitmap data3 = toMapped(MutableRoaringBitmap.bitmapOf(array3));
    ImmutableRoaringBitmap data4 = toMapped(MutableRoaringBitmap.bitmapOf(array4));
    assertEquals(data3, BufferFastAggregation.naive_and(data1, data2));
    assertEquals(new MutableRoaringBitmap(), BufferFastAggregation.naive_and(data4));
  }

  @Test
  public void testPriorityQueueOrMapped() {
    int[] array1 = {1232, 3324, 123, 43243, 1322, 7897, 8767};
    int[] array2 = {39173, 39174, 39175, 39176, 39177, 39178, 39179};
    int[] array3 = {
      1232, 3324, 123, 43243, 1322, 7897, 8767, 39173, 39174, 39175, 39176, 39177, 39178, 39179
    };
    int[] array4 = {};
    ArrayList<ImmutableRoaringBitmap> data5 = new ArrayList<>();
    ArrayList<ImmutableRoaringBitmap> data6 = new ArrayList<>();
    ImmutableRoaringBitmap data1 = toMapped(MutableRoaringBitmap.bitmapOf(array1));
    ImmutableRoaringBitmap data2 = toMapped(MutableRoaringBitmap.bitmapOf(array2));
    ImmutableRoaringBitmap data3 = toMapped(MutableRoaringBitmap.bitmapOf(array3));
    ImmutableRoaringBitmap data4 = toMapped(MutableRoaringBitmap.bitmapOf(array4));
    data5.add(data1);
    data5.add(data2);
    assertEquals(data3, BufferFastAggregation.priorityqueue_or(data1, data2));
    assertEquals(data1, BufferFastAggregation.priorityqueue_or(data1));
    assertEquals(data1, BufferFastAggregation.priorityqueue_or(data1, data4));
    assertEquals(data3, BufferFastAggregation.priorityqueue_or(data5.iterator()));
    assertEquals(
        new MutableRoaringBitmap(), BufferFastAggregation.priorityqueue_or(data6.iterator()));
    data6.add(data1);
    assertEquals(data1, BufferFastAggregation.priorityqueue_or(data6.iterator()));
  }

  public void testBigOrMapped() {
    MutableRoaringBitmap rb1 = new MutableRoaringBitmap();
    MutableRoaringBitmap rb2 = new MutableRoaringBitmap();
    MutableRoaringBitmap rb3 = new MutableRoaringBitmap();
    for (int k = 100; k < 10000; ++k) {
      if ((k % 3) == 0) {
        rb1.add(k);
      }
      if ((k % 3) == 1) {
        rb2.add(k);
      }
      if ((k % 3) == 2) {
        rb3.add(k);
      }
    }
    ImmutableRoaringBitmap data1 = toMapped(rb1);
    ImmutableRoaringBitmap data2 = toMapped(rb2);
    ImmutableRoaringBitmap data3 = toMapped(rb3);
    MutableRoaringBitmap mrb = data1.clone().toMutableRoaringBitmap();
    mrb.add(100L, 10000L);
    assertEquals(mrb, BufferFastAggregation.or(data1, data2, data3));
  }

  @Test
  public void testPriorityQueueXorMapped() {
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          int[] array1 = {1232, 3324, 123, 43243, 1322, 7897, 8767};
          int[] array2 = {39173, 39174, 39175, 39176, 39177, 39178, 39179};
          int[] array3 = {
            1232, 3324, 123, 43243, 1322, 7897, 8767, 39173, 39174, 39175, 39176, 39177, 39178,
            39179
          };
          ImmutableRoaringBitmap data1 = toMapped(MutableRoaringBitmap.bitmapOf(array1));
          ImmutableRoaringBitmap data2 = toMapped(MutableRoaringBitmap.bitmapOf(array2));
          ImmutableRoaringBitmap data3 = toMapped(MutableRoaringBitmap.bitmapOf(array3));
          assertEquals(data3, BufferFastAggregation.priorityqueue_xor(data1, data2));
          BufferFastAggregation.priorityqueue_xor(data1);
        });
  }

  public static Stream<Arguments> bitmaps() {
    return Stream.of(
        Arguments.of(
            Arrays.asList(
                testCase()
                    .withBitmapAt(0)
                    .withArrayAt(1)
                    .withRunAt(2)
                    .build()
                    .toMutableRoaringBitmap(),
                testCase()
                    .withBitmapAt(0)
                    .withArrayAt(1)
                    .withRunAt(2)
                    .build()
                    .toMutableRoaringBitmap(),
                testCase()
                    .withBitmapAt(0)
                    .withArrayAt(1)
                    .withRunAt(2)
                    .build()
                    .toMutableRoaringBitmap())),
        Arguments.of(
            Arrays.asList(
                testCase()
                    .withBitmapAt(0)
                    .withRunAt(1)
                    .withArrayAt(2)
                    .build()
                    .toMutableRoaringBitmap(),
                testCase()
                    .withBitmapAt(0)
                    .withRunAt(1)
                    .withArrayAt(2)
                    .build()
                    .toMutableRoaringBitmap(),
                testCase()
                    .withBitmapAt(0)
                    .withRunAt(1)
                    .withArrayAt(2)
                    .build()
                    .toMutableRoaringBitmap())),
        Arguments.of(
            Arrays.asList(
                testCase()
                    .withArrayAt(0)
                    .withRunAt(1)
                    .withBitmapAt(2)
                    .build()
                    .toMutableRoaringBitmap(),
                testCase()
                    .withArrayAt(0)
                    .withRunAt(1)
                    .withBitmapAt(2)
                    .build()
                    .toMutableRoaringBitmap(),
                testCase()
                    .withArrayAt(0)
                    .withRunAt(1)
                    .withBitmapAt(2)
                    .build()
                    .toMutableRoaringBitmap())),
        Arguments.of(
            Arrays.asList(
                testCase()
                    .withBitmapAt(0)
                    .withArrayAt(1)
                    .withRunAt(2)
                    .build()
                    .toMutableRoaringBitmap(),
                testCase()
                    .withBitmapAt(0)
                    .withArrayAt(3)
                    .withRunAt(4)
                    .build()
                    .toMutableRoaringBitmap(),
                testCase()
                    .withBitmapAt(0)
                    .withArrayAt(1)
                    .withRunAt(2)
                    .build()
                    .toMutableRoaringBitmap())),
        Arguments.of(
            Arrays.asList(
                testCase()
                    .withArrayAt(0)
                    .withBitmapAt(1)
                    .withRunAt(2)
                    .build()
                    .toMutableRoaringBitmap(),
                testCase()
                    .withRunAt(0)
                    .withArrayAt(1)
                    .withBitmapAt(2)
                    .build()
                    .toMutableRoaringBitmap(),
                testCase()
                    .withBitmapAt(0)
                    .withRunAt(1)
                    .withArrayAt(2)
                    .build()
                    .toMutableRoaringBitmap())),
        Arguments.of(
            Arrays.asList(
                testCase()
                    .withBitmapAt(0)
                    .withArrayAt(1)
                    .withRunAt(2)
                    .build()
                    .toMutableRoaringBitmap(),
                testCase()
                    .withBitmapAt(0)
                    .withArrayAt(2)
                    .withRunAt(4)
                    .build()
                    .toMutableRoaringBitmap(),
                testCase()
                    .withBitmapAt(0)
                    .withArrayAt(1)
                    .withRunAt(2)
                    .build()
                    .toMutableRoaringBitmap())),
        Arguments.of(
            Arrays.asList(
                testCase()
                    .withArrayAt(0)
                    .withArrayAt(1)
                    .withArrayAt(2)
                    .build()
                    .toMutableRoaringBitmap(),
                testCase()
                    .withBitmapAt(0)
                    .withBitmapAt(2)
                    .withBitmapAt(4)
                    .build()
                    .toMutableRoaringBitmap(),
                testCase()
                    .withRunAt(0)
                    .withRunAt(1)
                    .withRunAt(2)
                    .build()
                    .toMutableRoaringBitmap())),
        Arguments.of(
            Arrays.asList(
                testCase()
                    .withArrayAt(0)
                    .withArrayAt(1)
                    .withArrayAt(2)
                    .build()
                    .toMutableRoaringBitmap(),
                testCase()
                    .withBitmapAt(0)
                    .withBitmapAt(2)
                    .withArrayAt(4)
                    .build()
                    .toMutableRoaringBitmap(),
                testCase()
                    .withRunAt(0)
                    .withRunAt(1)
                    .withArrayAt(2)
                    .build()
                    .toMutableRoaringBitmap())),
        Arguments.of(
            Arrays.asList(
                testCase()
                    .withArrayAt(0)
                    .withArrayAt(1)
                    .withBitmapAt(2)
                    .build()
                    .toMutableRoaringBitmap(),
                testCase()
                    .withBitmapAt(0)
                    .withBitmapAt(2)
                    .withBitmapAt(4)
                    .build()
                    .toMutableRoaringBitmap(),
                testCase()
                    .withRunAt(0)
                    .withRunAt(1)
                    .withBitmapAt(2)
                    .build()
                    .toMutableRoaringBitmap())),
        Arguments.of(
            Arrays.asList(
                testCase().withArrayAt(20).build().toMutableRoaringBitmap(),
                testCase()
                    .withBitmapAt(0)
                    .withBitmapAt(1)
                    .withBitmapAt(4)
                    .build()
                    .toMutableRoaringBitmap(),
                testCase()
                    .withRunAt(0)
                    .withRunAt(1)
                    .withBitmapAt(3)
                    .build()
                    .toMutableRoaringBitmap())));
  }

  @MethodSource("bitmaps")
  @ParameterizedTest(name = "testWorkShyAnd")
  public void testWorkShyAnd(List<MutableRoaringBitmap> list) {
    ImmutableRoaringBitmap[] bitmaps = list.toArray(new ImmutableRoaringBitmap[0]);
    long[] buffer = new long[1024];
    MutableRoaringBitmap result = BufferFastAggregation.and(buffer, bitmaps);
    MutableRoaringBitmap expected = BufferFastAggregation.naive_and(bitmaps);
    assertEquals(expected, result);
    result = BufferFastAggregation.and(bitmaps);
    assertEquals(expected, result);
    result = BufferFastAggregation.workAndMemoryShyAnd(buffer, bitmaps);
    assertEquals(expected, result);
  }

  @MethodSource("bitmaps")
  @ParameterizedTest(name = "testWorkShyAnd")
  public void testWorkShyAndIterator(List<MutableRoaringBitmap> bitmaps) {
    long[] buffer = new long[1024];
    MutableRoaringBitmap result = BufferFastAggregation.and(buffer, bitmaps.iterator());
    MutableRoaringBitmap expected = BufferFastAggregation.naive_and(bitmaps.iterator());
    assertEquals(expected, result);
    result = BufferFastAggregation.and(bitmaps.iterator());
    assertEquals(expected, result);
  }

  @MethodSource("bitmaps")
  @ParameterizedTest(name = "testWorkShyAnd")
  public void testWorkShyAndDirect(List<MutableRoaringBitmap> list) {
    ImmutableRoaringBitmap[] bitmaps = list.toArray(new ImmutableRoaringBitmap[0]);
    for (int i = 0; i < bitmaps.length; ++i) {
      bitmaps[i] = toDirect((MutableRoaringBitmap) bitmaps[i]);
    }
    long[] buffer = new long[1024];
    MutableRoaringBitmap result = BufferFastAggregation.and(buffer, bitmaps);
    MutableRoaringBitmap expected = BufferFastAggregation.naive_and(bitmaps);
    assertEquals(expected, result);
    result = BufferFastAggregation.and(bitmaps);
    assertEquals(expected, result);
    result = BufferFastAggregation.workAndMemoryShyAnd(buffer, bitmaps);
    assertEquals(expected, result);
  }

  @MethodSource("bitmaps")
  @ParameterizedTest(name = "testAndCardinality")
  public void testAndCardinality(List<ImmutableRoaringBitmap> list) {
    ImmutableRoaringBitmap[] bitmaps = list.toArray(new ImmutableRoaringBitmap[0]);
    for (int length = 0; length <= bitmaps.length; length++) {
      ImmutableRoaringBitmap[] subset = Arrays.copyOf(bitmaps, length);
      ImmutableRoaringBitmap and = BufferFastAggregation.and(subset);
      int andCardinality = BufferFastAggregation.andCardinality(subset);
      assertEquals(and.getCardinality(), andCardinality);
    }
  }

  @MethodSource("bitmaps")
  @ParameterizedTest(name = "testIntersects")
  public void testIntersects(List<ImmutableRoaringBitmap> list) {
    ImmutableRoaringBitmap[] bitmaps = list.toArray(new ImmutableRoaringBitmap[0]);
    for (int length = 0; length <= bitmaps.length; length++) {
      ImmutableRoaringBitmap[] subset = Arrays.copyOf(bitmaps, length);
      ImmutableRoaringBitmap and = BufferFastAggregation.and(subset);
      boolean intersects = BufferFastAggregation.intersects(subset);
      assertEquals(!and.isEmpty(), intersects);
    }
  }

  @MethodSource("bitmaps")
  @ParameterizedTest(name = "testOrCardinality")
  public void testOrCardinality(List<ImmutableRoaringBitmap> list) {
    ImmutableRoaringBitmap[] bitmaps = list.toArray(new ImmutableRoaringBitmap[0]);
    for (int length = 0; length <= bitmaps.length; length++) {
      ImmutableRoaringBitmap[] subset = Arrays.copyOf(bitmaps, length);
      ImmutableRoaringBitmap or = BufferFastAggregation.or(subset);
      int andCardinality = BufferFastAggregation.orCardinality(subset);
      assertEquals(or.getCardinality(), andCardinality);
    }
  }

  @Test
  public void horizontal_xorDropsBlocksThatCancelOut() {
    MutableRoaringBitmap a = MutableRoaringBitmap.bitmapOf(1, 3, 5, 70_000);
    MutableRoaringBitmap b = MutableRoaringBitmap.bitmapOf(1, 3, 5);
    MutableRoaringBitmap result = BufferFastAggregation.horizontal_xor(a, b);
    assertEquals(MutableRoaringBitmap.bitmapOf(70_000), result);
    assertTrue(result.validate());
    assertTrue(BufferFastAggregation.horizontal_xor(a, a.clone()).isEmpty());
  }

  @Test
  public void horizontal_xorDoesNotShareContainersWithItsInputs() {
    MutableRoaringBitmap a = MutableRoaringBitmap.bitmapOf(1, 3, 5, 7, 9, 11, 13, 15, 17, 19);
    MutableRoaringBitmap runs = new MutableRoaringBitmap();
    runs.add(100L, 105L);
    runs.runOptimize();
    for (ImmutableRoaringBitmap input : Arrays.asList(runs, toMapped(runs))) {
      MutableRoaringBitmap result = BufferFastAggregation.horizontal_xor(a, a.clone(), input);
      assertEquals(runs, result);

      result.or(input);
      result.add(5_000);
      assertEquals(MutableRoaringBitmap.bitmapOf(100, 101, 102, 103, 104, 5_000), result);
      assertEquals(MutableRoaringBitmap.bitmapOf(100, 101, 102, 103, 104), input);
    }
  }

  public static class SubMutableRoaringBitmap extends MutableRoaringBitmap {
    public SubMutableRoaringBitmap() {}
  }

  @Test
  public void priorityQueueOrAcceptsSubtypeArray() {
    // the runtime type of the varargs array is a subclass of MutableRoaringBitmap
    SubMutableRoaringBitmap[] bitmaps = new SubMutableRoaringBitmap[4];
    for (int i = 0; i < bitmaps.length; i++) {
      bitmaps[i] = new SubMutableRoaringBitmap();
      bitmaps[i].add((long) i, i + 10L);
      bitmaps[i].add(100_000 * i);
    }
    MutableRoaringBitmap expected = BufferFastAggregation.naive_or(bitmaps);
    assertEquals(expected, BufferFastAggregation.priorityqueue_or(bitmaps));
  }
}
