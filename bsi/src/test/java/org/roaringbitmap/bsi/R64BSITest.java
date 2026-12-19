package org.roaringbitmap.bsi;

import org.roaringbitmap.ArrayContainer;
import org.roaringbitmap.bsi.longlong.Roaring64BitmapSliceIndex;
import org.roaringbitmap.longlong.HighLowContainer;
import org.roaringbitmap.longlong.LongUtils;
import org.roaringbitmap.longlong.Roaring64Bitmap;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

public class R64BSITest {
  private Map<Long, Long> testDataSet = new HashMap<>();

  private Roaring64BitmapSliceIndex bsi;

  @BeforeEach
  public void setup() {
    LongStream.range(1, 100).forEach(x -> testDataSet.put(x, x));
    bsi = new Roaring64BitmapSliceIndex(1, 99);
    testDataSet.forEach(
        (k, v) -> {
          bsi.setValue(k, v);
        });
  }

  @Test
  public void testSetAndGet() {
    LongStream.range(1, 100)
        .forEach(
            x -> {
              Pair<Long, Boolean> pair = bsi.getValue(x);
              Assertions.assertTrue(pair.getRight());
              Assertions.assertEquals((long) pair.getKey(), x);
            });

    IntStream.range(1, 100)
        .forEach(
            x -> {
              Pair<Long, Boolean> pair = bsi.getValue(x);
              Assertions.assertTrue(pair.getRight());
              Assertions.assertEquals((long) pair.getKey(), x);
            });
  }

  @Test
  public void testMerge() {
    Roaring64BitmapSliceIndex bsiA = new Roaring64BitmapSliceIndex();
    IntStream.range(1, 100).forEach(x -> bsiA.setValue(x, x));
    Roaring64BitmapSliceIndex bsiB = new Roaring64BitmapSliceIndex();
    IntStream.range(100, 199).forEach(x -> bsiB.setValue(x, x));
    Assertions.assertEquals(bsiA.getExistenceBitmap().getLongCardinality(), 99);
    Assertions.assertEquals(bsiB.getExistenceBitmap().getLongCardinality(), 99);
    bsiA.merge(bsiB);
    IntStream.range(1, 199)
        .forEach(
            x -> {
              Pair<Long, Boolean> bsiValue = bsiA.getValue(x);
              Assertions.assertTrue(bsiValue.getRight());
              Assertions.assertEquals((long) bsiValue.getKey(), x);
            });
  }

  @Test
  public void testClone() {
    Roaring64BitmapSliceIndex bsi = new Roaring64BitmapSliceIndex(1, 99);
    List<Pair<Long, Long>> collect =
        testDataSet.entrySet().stream()
            .map(x -> Pair.newPair(x.getKey(), x.getValue()))
            .collect(Collectors.toList());

    bsi.setValues(collect);

    Assertions.assertEquals(bsi.getExistenceBitmap().getLongCardinality(), 99);
    final Roaring64BitmapSliceIndex clone = bsi.clone();

    IntStream.range(1, 100)
        .forEach(
            x -> {
              Pair<Long, Boolean> bsiValue = clone.getValue(x);
              Assertions.assertTrue(bsiValue.getRight());
              Assertions.assertEquals((long) bsiValue.getKey(), x);
            });
  }

  // The batch is below the current minimum and above the current maximum.
  @Test
  public void setValuesBothLowersMinAndRaisesMax() {
    Roaring64BitmapSliceIndex index = new Roaring64BitmapSliceIndex();
    index.setValue(0L, 4L);

    index.setValues(Arrays.asList(Pair.newPair(1L, 1L), Pair.newPair(2L, 8L)));

    Assertions.assertEquals(1L, index.getValue(1L).getKey());
    Assertions.assertEquals(8L, index.getValue(2L).getKey());
    Assertions.assertEquals(4L, index.getValue(0L).getKey());
    Assertions.assertEquals(4, index.bitCount());
    Assertions.assertTrue(
        index.compare(BitmapSliceIndex.Operation.GT, 4L, 0L, null).contains(2L));
  }

  @Test
  public void setValuesWideTailKeepsEarlierRows() {
    Roaring64BitmapSliceIndex index = new Roaring64BitmapSliceIndex();
    index.setValue(0L, 4L);

    List<Pair<Long, Long>> values = new ArrayList<>();
    for (int column = 1; column <= 32; column++) {
      values.add(Pair.newPair((long) column, 1L));
    }
    values.add(Pair.newPair(33L, 1L << 40));
    index.setValues(values);

    Assertions.assertEquals(4L, index.getValue(0L).getKey());
    for (int column = 1; column <= 32; column++) {
      Assertions.assertEquals(1L, index.getValue((long) column).getKey());
    }
    Assertions.assertEquals(1L << 40, index.getValue(33L).getKey());
    Assertions.assertEquals(41, index.bitCount());
    Assertions.assertTrue(
        index.compare(BitmapSliceIndex.Operation.GT, 4L, 0L, null).contains(33L));
  }

  @Test
  public void setValuesRepeatedColumnClearsThePreviousWideValue() {
    Roaring64BitmapSliceIndex index = new Roaring64BitmapSliceIndex();
    index.setValue(7L, 1L << 10);

    index.setValues(
        Arrays.asList(
            Pair.newPair(1L, 1L),
            Pair.newPair(7L, 1L << 40),
            Pair.newPair(7L, 3L),
            Pair.newPair(8L, 1L << 41)));

    Assertions.assertEquals(1L, index.getValue(1L).getKey());
    Assertions.assertEquals(3L, index.getValue(7L).getKey());
    Assertions.assertEquals(1L << 41, index.getValue(8L).getKey());
    Assertions.assertFalse(
        index.compare(BitmapSliceIndex.Operation.GT, 4L, 0L, null).contains(7L));
  }

  @Test
  public void removedExistenceClearsStaleSliceBits() {
    Roaring64BitmapSliceIndex index = new Roaring64BitmapSliceIndex();
    index.setValue(6L, 4L);
    index.getExistenceBitmap().removeLong(6L);
    Roaring64BitmapSliceIndex copy = index.clone();

    index.setValue(6L, 1L);
    copy.setValue(6L, 1L);

    Assertions.assertEquals(1L, index.getValue(6L).getKey());
    Assertions.assertTrue(index.getValue(6L).getRight());
    Assertions.assertEquals(1L, copy.getValue(6L).getKey());

    index.setValue(8L, 1L << 40);
    index.setValue(9L, 1L);
    Assertions.assertEquals(1L << 40, index.getValue(8L).getKey());
    Assertions.assertEquals(1L, index.getValue(9L).getKey());
  }

  @Test
  public void setValuesWideFirstRowDoesNotClearNewColumns() {
    Roaring64BitmapSliceIndex index = new Roaring64BitmapSliceIndex();
    List<Pair<Long, Long>> values = new ArrayList<>();
    values.add(Pair.newPair(0L, 1L << 40));
    for (int column = 1; column <= 32; column++) {
      values.add(Pair.newPair((long) column, 1L));
    }
    index.setValues(values);

    Assertions.assertEquals(1L << 40, index.getValue(0L).getKey());
    for (int column = 1; column <= 32; column++) {
      Assertions.assertEquals(1L, index.getValue((long) column).getKey());
    }

    index.setValues(Arrays.asList(Pair.newPair(1L, 0L), Pair.newPair(0L, 1L)));
    Assertions.assertEquals(0L, index.getValue(1L).getKey());
    Assertions.assertEquals(1L, index.getValue(0L).getKey());
    Assertions.assertEquals(1L, index.getValue(2L).getKey());
    Assertions.assertTrue(index.valueExist(1L));
  }

  @Test
  public void setValueClearsBitsAboveTheNewValue() {
    Roaring64BitmapSliceIndex index = new Roaring64BitmapSliceIndex();
    index.setValue(1L, 1L << 40);
    index.setValue(1L, 2L);

    Assertions.assertEquals(2L, index.getValue(1L).getKey());
    Assertions.assertEquals(41, index.bitCount());
  }

  @Test
  public void testAdd() {
    Roaring64BitmapSliceIndex bsiA = new Roaring64BitmapSliceIndex();
    LongStream.range(1, 100).forEach(x -> bsiA.setValue(x, x));
    Roaring64BitmapSliceIndex bsiB = new Roaring64BitmapSliceIndex();
    LongStream.range(1, 120).forEach(x -> bsiB.setValue(x, x));

    bsiA.add(bsiB);

    LongStream.range(1, 120)
        .forEach(
            x -> {
              Pair<Long, Boolean> bsiValue = bsiA.getValue(x);
              Assertions.assertTrue(bsiValue.getRight());
              if (x < 100) {
                Assertions.assertEquals((long) bsiValue.getKey(), x * 2);
              } else {
                Assertions.assertEquals((long) bsiValue.getKey(), x);
              }
            });
  }

  @Test
  public void testAddAndEvaluate() {
    Roaring64BitmapSliceIndex bsiA = new Roaring64BitmapSliceIndex();
    IntStream.range(1, 100).forEach(x -> bsiA.setValue(x, x));
    Roaring64BitmapSliceIndex bsiB = new Roaring64BitmapSliceIndex();
    IntStream.range(1, 120).forEach(x -> bsiB.setValue(120 - x, x));

    bsiA.add(bsiB);

    Roaring64Bitmap result = bsiA.compare(BitmapSliceIndex.Operation.EQ, 120, 0, null);
    Assertions.assertEquals(99, result.getLongCardinality());
    Assertions.assertArrayEquals(result.toArray(), LongStream.range(1, 100).toArray());

    result = bsiA.compare(BitmapSliceIndex.Operation.RANGE, 1, 20, null);
    Assertions.assertEquals(20, result.getLongCardinality());
    Assertions.assertArrayEquals(result.toArray(), LongStream.range(100, 120).toArray());
  }

  @Test
  public void TestIO4Stream() throws IOException {
    Roaring64BitmapSliceIndex bsi = new Roaring64BitmapSliceIndex(1, 99);
    LongStream.range(1, 100).forEach(x -> bsi.setValue(x, x));
    ByteArrayOutputStream bos = new ByteArrayOutputStream();
    DataOutputStream bdo = new DataOutputStream(bos);
    bsi.serialize(bdo);
    byte[] data = bos.toByteArray();

    Roaring64BitmapSliceIndex newBsi = new Roaring64BitmapSliceIndex();

    ByteArrayInputStream bis = new ByteArrayInputStream(data);
    DataInputStream bdi = new DataInputStream(bis);
    newBsi.deserialize(bdi);

    Assertions.assertEquals(newBsi.getExistenceBitmap().getLongCardinality(), 99);

    LongStream.range(1, 100)
        .forEach(
            x -> {
              Pair<Long, Boolean> bsiValue = newBsi.getValue(x);
              Assertions.assertTrue(bsiValue.getRight());
              Assertions.assertEquals((long) bsiValue.getKey(), x);
            });
  }

  @Test
  public void testBufferPositionAfterDeserialize() throws IOException {
    Roaring64BitmapSliceIndex bsi = new Roaring64BitmapSliceIndex(1, 99);
    LongStream.range(1, 100).forEach(x -> bsi.setValue(x, x));
    java.nio.ByteOrder[] orders = {
      java.nio.ByteOrder.BIG_ENDIAN, java.nio.ByteOrder.LITTLE_ENDIAN
    };
    for (java.nio.ByteOrder order : orders) {
      ByteBuffer buffer = ByteBuffer.allocate(bsi.serializedSizeInBytes() + 1).order(order);
      bsi.serialize(buffer);
      buffer.put((byte) 42);
      buffer.flip();

      Roaring64BitmapSliceIndex newBsi = new Roaring64BitmapSliceIndex();
      newBsi.deserialize(buffer);
      LongStream.range(1, 100)
          .forEach(x -> Assertions.assertEquals(x, (long) newBsi.getValue(x).getKey()));
      Assertions.assertEquals(42, buffer.get());
    }
  }

  @Test
  public void testEmptyContainerDoesNotHideTheNextField() throws Exception {
    Roaring64Bitmap existence = new Roaring64Bitmap();
    existence.add(1L);
    Field highLow = Roaring64Bitmap.class.getDeclaredField("highLowContainer");
    highLow.setAccessible(true);
    HighLowContainer containers = (HighLowContainer) highLow.get(existence);
    containers.put(LongUtils.highPart(1L << 32), new ArrayContainer());

    ByteBuffer bitmapBytes =
        ByteBuffer.allocate((int) existence.serializedSizeInBytes())
            .order(java.nio.ByteOrder.LITTLE_ENDIAN);
    existence.serialize(bitmapBytes);
    bitmapBytes.flip();

    Roaring64Bitmap shrunk = new Roaring64Bitmap();
    shrunk.deserialize(bitmapBytes.duplicate().order(java.nio.ByteOrder.LITTLE_ENDIAN));
    Assertions.assertTrue(existence.serializedSizeInBytes() > shrunk.serializedSizeInBytes());
    Assertions.assertEquals(1L, shrunk.getLongCardinality());

    java.nio.ByteOrder[] orders = {
      java.nio.ByteOrder.BIG_ENDIAN, java.nio.ByteOrder.LITTLE_ENDIAN
    };
    for (java.nio.ByteOrder order : orders) {
      ByteBuffer buffer =
          ByteBuffer.allocate(8 + 8 + 1 + bitmapBytes.remaining() + 4 + 1).order(order);
      buffer.putLong(0L);
      buffer.putLong(1L);
      buffer.put((byte) 0);
      buffer.put(bitmapBytes.duplicate());
      buffer.putInt(0);
      buffer.put((byte) 42);
      buffer.flip();

      Roaring64BitmapSliceIndex newBsi = new Roaring64BitmapSliceIndex();
      newBsi.deserialize(buffer);
      Assertions.assertEquals(42, buffer.get() & 0xff);
      Assertions.assertFalse(buffer.hasRemaining());
      Assertions.assertTrue(newBsi.valueExist(1L));
      Assertions.assertEquals(1L, newBsi.getLongCardinality());
    }
  }

  @Test
  public void testIO4Buffer() throws IOException {
    Roaring64BitmapSliceIndex bsi = new Roaring64BitmapSliceIndex(1, 99);
    LongStream.range(1, 100).forEach(x -> bsi.setValue(x, x));
    ByteBuffer buffer = ByteBuffer.allocate(bsi.serializedSizeInBytes());
    bsi.serialize(buffer);

    byte[] data = buffer.array();
    Roaring64BitmapSliceIndex newBsi = new Roaring64BitmapSliceIndex();
    newBsi.deserialize(ByteBuffer.wrap(data));
    Assertions.assertEquals(newBsi.getExistenceBitmap().getLongCardinality(), 99);

    LongStream.range(1, 100)
        .forEach(
            x -> {
              Pair<Long, Boolean> bsiValue = newBsi.getValue(x);
              Assertions.assertTrue(bsiValue.getRight());
              Assertions.assertEquals((long) bsiValue.getKey(), x);
            });
  }

  @Test
  public void testIOFromExternal() {
    Roaring64BitmapSliceIndex bsi = new Roaring64BitmapSliceIndex(1, 99);
    LongStream.range(1, 100).forEach(x -> bsi.setValue(x, x));

    LongStream.range(1, 100)
        .forEach(
            x -> {
              Pair<Long, Boolean> bsiValue = bsi.getValue(x);
              Assertions.assertTrue(bsiValue.getRight());
              Assertions.assertEquals((long) bsiValue.getKey(), x);
            });
  }

  @Test
  public void testEQ() {
    Roaring64BitmapSliceIndex bsi = new Roaring64BitmapSliceIndex(1, 99);
    LongStream.range(1, 100)
        .forEach(
            x -> {
              if (x <= 50) {
                bsi.setValue(x, 1);
              } else {
                bsi.setValue(x, x);
              }
            });

    Roaring64Bitmap bitmap = bsi.compare(BitmapSliceIndex.Operation.EQ, 1, 0, null);
    Assertions.assertEquals(50L, bitmap.getLongCardinality());
  }

  @Test
  public void testNotEQ() {
    bsi = new Roaring64BitmapSliceIndex();
    bsi.setValue(1, 99);
    bsi.setValue(2, 1);
    bsi.setValue(3, 50);

    Roaring64Bitmap result = bsi.compare(BitmapSliceIndex.Operation.NEQ, 99, 0, null);
    Assertions.assertEquals(2, result.getLongCardinality());
    Assertions.assertArrayEquals(new long[] {2, 3}, result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.NEQ, 100, 0, null);
    Assertions.assertEquals(3, result.getLongCardinality());
    Assertions.assertArrayEquals(new long[] {1, 2, 3}, result.toArray());

    bsi = new Roaring64BitmapSliceIndex();
    bsi.setValue(1, 99);
    bsi.setValue(2, 99);
    bsi.setValue(3, 99);

    result = bsi.compare(BitmapSliceIndex.Operation.NEQ, 99, 0, null);
    Assertions.assertTrue(result.isEmpty());

    result = bsi.compare(BitmapSliceIndex.Operation.NEQ, 1, 0, null);
    Assertions.assertEquals(3, result.getLongCardinality());
    Assertions.assertArrayEquals(new long[] {1, 2, 3}, result.toArray());
  }

  @Test
  public void testNotEQOutOfRangePredicate() {
    bsi = new Roaring64BitmapSliceIndex();
    bsi.setValue(1, 99);
    bsi.setValue(2, 1);
    bsi.setValue(3, 50);

    // maxValue is 99, so the slice array holds 7 bits. The predicate 129 (= 128 + 1)
    // is greater than maxValue but shares its low 7 bits with the value 1 stored for
    // column 2. No stored value equals 129, so NEQ must match every column.
    Roaring64Bitmap result = bsi.compare(BitmapSliceIndex.Operation.NEQ, 129, 0, null);
    Assertions.assertArrayEquals(new long[] {1, 2, 3}, result.toArray());
  }

  @Test
  public void testNotEQWithFoundSet() {
    bsi = new Roaring64BitmapSliceIndex();
    bsi.setValue(1, 99);
    bsi.setValue(2, 1);
    bsi.setValue(3, 50);
    bsi.setValue(5, 1);

    // Column 4 is in the found set but has no value; column 5 has a value but is
    // outside the found set. Neither may appear in a NEQ result, whether or not the
    // predicate lies within [minValue, maxValue].
    Roaring64Bitmap foundSet = Roaring64Bitmap.bitmapOf(1, 2, 3, 4);
    Roaring64Bitmap result = bsi.compare(BitmapSliceIndex.Operation.NEQ, 50, 0, foundSet);
    Assertions.assertArrayEquals(new long[] {1, 2}, result.toArray());
    result = bsi.compare(BitmapSliceIndex.Operation.NEQ, 51, 0, foundSet);
    Assertions.assertArrayEquals(new long[] {1, 2, 3}, result.toArray());
    result = bsi.compare(BitmapSliceIndex.Operation.NEQ, 1, 0, foundSet);
    Assertions.assertArrayEquals(new long[] {1, 3}, result.toArray());
    // out of range predicates
    result = bsi.compare(BitmapSliceIndex.Operation.NEQ, 129, 0, foundSet);
    Assertions.assertArrayEquals(new long[] {1, 2, 3}, result.toArray());
    result = bsi.compare(BitmapSliceIndex.Operation.NEQ, -1, 0, foundSet);
    Assertions.assertArrayEquals(new long[] {1, 2, 3}, result.toArray());
  }

  // parallel operation test

  @Test
  public void testGT() {
    Roaring64Bitmap result = bsi.compare(BitmapSliceIndex.Operation.GT, 50, 0, null);
    Assertions.assertEquals(49, result.getLongCardinality());
    Assertions.assertArrayEquals(LongStream.range(51, 100).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.GT, 0, 0, null);
    Assertions.assertEquals(99, result.getLongCardinality());
    Assertions.assertArrayEquals(LongStream.range(1, 100).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.GT, 99, 0, null);
    Assertions.assertTrue(result.isEmpty());
  }

  @Test
  public void testGE() {
    Roaring64Bitmap result = bsi.compare(BitmapSliceIndex.Operation.GE, 50, 0, null);
    Assertions.assertEquals(50, result.getLongCardinality());
    Assertions.assertArrayEquals(LongStream.range(50, 100).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.GE, 1, 0, null);
    Assertions.assertEquals(99, result.getLongCardinality());
    Assertions.assertArrayEquals(LongStream.range(1, 100).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.GE, 100, 0, null);
    Assertions.assertTrue(result.isEmpty());
  }

  @Test
  public void testLT() {
    Roaring64Bitmap result = bsi.compare(BitmapSliceIndex.Operation.LT, 50, 0, null);
    Assertions.assertEquals(49, result.getLongCardinality());
    Assertions.assertArrayEquals(LongStream.range(1, 50).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.LT, Integer.MAX_VALUE, 0, null);
    Assertions.assertEquals(99, result.getLongCardinality());
    Assertions.assertArrayEquals(LongStream.range(1, 100).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.LT, 1, 0, null);
    Assertions.assertTrue(result.isEmpty());
  }

  @Test
  public void testLE() {
    Roaring64Bitmap result = bsi.compare(BitmapSliceIndex.Operation.LE, 50, 0, null);
    Assertions.assertEquals(50, result.getLongCardinality());
    Assertions.assertArrayEquals(LongStream.range(1, 51).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.LE, Integer.MAX_VALUE, 0, null);
    Assertions.assertEquals(99, result.getLongCardinality());
    Assertions.assertArrayEquals(LongStream.range(1, 100).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.LE, 0, 0, null);
    Assertions.assertTrue(result.isEmpty());
  }

  @Test
  public void testRANGE() {
    Roaring64Bitmap result = bsi.compare(BitmapSliceIndex.Operation.RANGE, 10, 20, null);
    Assertions.assertEquals(11, result.getLongCardinality());
    Assertions.assertArrayEquals(LongStream.range(10, 21).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.RANGE, 1, 200, null);
    Assertions.assertEquals(99, result.getLongCardinality());
    Assertions.assertArrayEquals(LongStream.range(1, 100).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.RANGE, 1000, 2000, null);
    Assertions.assertTrue(result.isEmpty());
  }

  @Test
  public void testSum() {
    Roaring64BitmapSliceIndex bsi = new Roaring64BitmapSliceIndex(1, 99);
    LongStream.range(1, 100).forEach(x -> bsi.setValue(x, x));

    Roaring64Bitmap foundSet = Roaring64Bitmap.bitmapOf(LongStream.range(1, 51).toArray());

    Pair<Long, Long> sumPair = bsi.sum(foundSet);

    System.out.println("sum:" + sumPair.toString());

    long sum = LongStream.range(1, 51).sum();
    long count = LongStream.range(1, 51).count();

    Assertions.assertTrue(sumPair.getLeft().intValue() == sum && sumPair.getRight() == count);
  }

  @Test
  public void testValueZero() {
    bsi = new Roaring64BitmapSliceIndex();
    bsi.setValue(0, 0);
    bsi.setValue(1, 0);
    bsi.setValue(2, 1);

    Roaring64Bitmap result = bsi.compare(BitmapSliceIndex.Operation.EQ, 0, 0, null);
    Assertions.assertEquals(2, result.getLongCardinality());
    Assertions.assertArrayEquals(new long[] {0, 1}, result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.EQ, 1, 0, null);
    Assertions.assertEquals(1, result.getLongCardinality());
    Assertions.assertArrayEquals(new long[] {2}, result.toArray());
  }

  @Test
  public void testTopK() {
    bsi = new Roaring64BitmapSliceIndex();
    bsi.setValue(1, 3);
    bsi.setValue(2, 6);
    bsi.setValue(3, 4);
    bsi.setValue(4, 10);
    bsi.setValue(5, 7);
    Roaring64Bitmap re = bsi.topK(bsi.getExistenceBitmap(), 2);
    Assertions.assertEquals(re, Roaring64Bitmap.bitmapOf(4, 5));
  }

  @Test
  public void testTopKBreaksTiesAndKeepsZeros() {
    bsi = new Roaring64BitmapSliceIndex();
    bsi.setValue(0, 7);
    bsi.setValue(1, 6);
    bsi.setValue(2, 1);
    bsi.setValue(3, 7);
    bsi.setValue(4, 0);
    bsi.setValue(5, 9);
    bsi.setValue(6, 9);
    bsi.setValue(7, 8);
    bsi.setValue(8, 9);
    bsi.setValue(9, 8);

    Assertions.assertEquals(
        Roaring64Bitmap.bitmapOf(5, 6, 8, 9), bsi.topK(bsi.getExistenceBitmap(), 4));
    Assertions.assertEquals(
        Roaring64Bitmap.bitmapOf(5, 6, 7, 8, 9), bsi.topK(bsi.getExistenceBitmap(), 5));
    Assertions.assertEquals(Roaring64Bitmap.bitmapOf(6, 8), bsi.topK(bsi.getExistenceBitmap(), 2));

    bsi = new Roaring64BitmapSliceIndex();
    bsi.setValue(0, 0);
    bsi.setValue(1, 0);
    bsi.setValue(2, 1);
    Assertions.assertEquals(Roaring64Bitmap.bitmapOf(1, 2), bsi.topK(bsi.getExistenceBitmap(), 2));
  }

  @Test
  public void testTopKIgnoresColumnsMissingFromTheIndex() {
    bsi = new Roaring64BitmapSliceIndex();
    bsi.setValue(1, 0);
    bsi.setValue(2, 0);
    bsi.setValue(3, 5);
    Roaring64Bitmap filter = Roaring64Bitmap.bitmapOf(1, 2, 3, 100);

    Assertions.assertEquals(Roaring64Bitmap.bitmapOf(3), bsi.topK(filter, 1));
    // The higher stored zero wins. Column 100 was never stored.
    Assertions.assertEquals(Roaring64Bitmap.bitmapOf(2, 3), bsi.topK(filter, 2));
    Assertions.assertEquals(Roaring64Bitmap.bitmapOf(1, 2, 3), bsi.topK(filter, 4));
    Assertions.assertEquals(Roaring64Bitmap.bitmapOf(1, 2, 3, 100), filter);

    Roaring64Bitmap outside = Roaring64Bitmap.bitmapOf(100, 101);
    Assertions.assertEquals(new Roaring64Bitmap(), bsi.topK(outside, 2));
    Assertions.assertEquals(Roaring64Bitmap.bitmapOf(100, 101), outside);
  }

  @Test
  public void testTranspose() {
    bsi = new Roaring64BitmapSliceIndex();
    bsi.setValue(1, 2);
    bsi.setValue(2, 4);
    bsi.setValue(3, 4);
    bsi.setValue(4, 8);
    bsi.setValue(5, 8);
    Roaring64Bitmap re = bsi.transpose(null);
    Assertions.assertEquals(re, Roaring64Bitmap.bitmapOf(2, 4, 8));
  }

  @Test
  public void testTransposeWithCount() {
    bsi = new Roaring64BitmapSliceIndex();
    bsi.setValue(1, 2);
    bsi.setValue(2, 4);
    bsi.setValue(3, 4);
    bsi.setValue(4, 8);
    bsi.setValue(5, 8);
    Roaring64BitmapSliceIndex re = bsi.transposeWithCount(null);
    Assertions.assertEquals(re.getExistenceBitmap(), Roaring64Bitmap.bitmapOf(2, 4, 8));
    Assertions.assertEquals(re.getValue(2).getKey(), 1);
    Assertions.assertEquals(re.getValue(4).getKey(), 2);
    Assertions.assertEquals(re.getValue(8).getKey(), 2);
  }

  @Test
  public void testIssue743() throws IOException {
    Roaring64BitmapSliceIndex bsi = new Roaring64BitmapSliceIndex();
    bsi.setValue(100L, 3L);
    bsi.setValue(1L, 392L);
    System.out.println(bsi.getValue(100L));
    System.out.println(bsi.getValue(1L));

    ByteBuffer buffer = ByteBuffer.allocate(bsi.serializedSizeInBytes());
    bsi.serialize(buffer);

    Roaring64BitmapSliceIndex de_bsi = new Roaring64BitmapSliceIndex();
    de_bsi.deserialize(ByteBuffer.wrap(buffer.array()));
    Assertions.assertEquals(de_bsi.getValue(100L), bsi.getValue(100L));
    Assertions.assertEquals(de_bsi.getValue(1L), bsi.getValue(1L));
  }

  @Test
  public void testIssue753() throws IOException {
    bsi = new Roaring64BitmapSliceIndex();
    LongStream.range(1, 100).forEach(x -> bsi.setValue(x, x));
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, -4, 56, null).getLongCardinality(), 56);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, -4, 129, null).getLongCardinality(), 99);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, -4, 200, null).getLongCardinality(), 99);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, -4, 20000, null).getLongCardinality(), 99);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, -4, -129, null).getLongCardinality(), 0);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, -4, -2, null).getLongCardinality(), 0);

    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, 4, 56, null).getLongCardinality(), 53);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, 4, 129, null).getLongCardinality(), 96);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, 4, 200, null).getLongCardinality(), 96);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, 4, 20000, null).getLongCardinality(), 96);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, 4, -129, null).getLongCardinality(), 0);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, 4, 2, null).getLongCardinality(), 0);

    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, -129, -14, null).getLongCardinality(), 0);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, 129, 2000, null).getLongCardinality(), 0);
  }

  @Test
  public void testIssue755() throws IOException {
    Roaring64BitmapSliceIndex bsi = new Roaring64BitmapSliceIndex();
    bsi.setValue(100L, 3L);
    bsi.setValue(1L, (long) Integer.MAX_VALUE * 2 + 23456);
    bsi.setValue(2L, (long) Integer.MAX_VALUE + 23456);
    Assertions.assertEquals(bsi.getValue(100L).getKey(), 3L); // {{3,true}}
    Assertions.assertEquals(
        bsi.getValue(1L).getKey(), (long) Integer.MAX_VALUE * 2 + 23456); // {23455,true}
    Assertions.assertEquals(
        bsi.getValue(2L).getKey(), (long) Integer.MAX_VALUE + 23456); // {-2147460193,true}
  }
}
