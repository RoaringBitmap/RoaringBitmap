package org.roaringbitmap.bsi;

import org.roaringbitmap.RoaringBitmap;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * RBBsiTest
 * created by haihuang@alibaba-inc.com on 2021/6/6
 */
public class RBBsiTest {
  private Map<Integer, Integer> testDataSet = new HashMap<>();

  private RoaringBitmapSliceIndex bsi;

  @BeforeEach
  public void setup() {
    IntStream.range(1, 100).forEach(x -> testDataSet.put(x, x));
    bsi = new RoaringBitmapSliceIndex(1, 99);
    testDataSet.forEach(
        (k, v) -> {
          bsi.setValue(k, v);
        });
  }

  @Test
  public void testSetAndGet() {
    IntStream.range(1, 100)
        .forEach(
            x -> {
              Pair<Integer, Boolean> pair = bsi.getValue(x);
              Assertions.assertTrue(pair.getRight());
              Assertions.assertTrue(pair.getKey() == x);
            });

    IntStream.range(1, 100)
        .forEach(
            x -> {
              Pair<Integer, Boolean> pair = bsi.getValue(x);
              Assertions.assertTrue(pair.getRight());
              Assertions.assertTrue(pair.getKey() == x);
            });
  }

  @Test
  public void testMerge() {
    RoaringBitmapSliceIndex bsiA = new RoaringBitmapSliceIndex();
    IntStream.range(1, 100).forEach(x -> bsiA.setValue(x, x));
    RoaringBitmapSliceIndex bsiB = new RoaringBitmapSliceIndex();
    IntStream.range(100, 199).forEach(x -> bsiB.setValue(x, x));
    Assertions.assertEquals(bsiA.getExistenceBitmap().getLongCardinality(), 99);
    Assertions.assertEquals(bsiB.getExistenceBitmap().getLongCardinality(), 99);
    bsiA.merge(bsiB);
    IntStream.range(1, 199)
        .forEach(
            x -> {
              Pair<Integer, Boolean> bsiValue = bsiA.getValue(x);
              Assertions.assertTrue(bsiValue.getRight());
              Assertions.assertEquals((int) bsiValue.getKey(), x);
            });
  }

  @Test
  public void testClone() {
    RoaringBitmapSliceIndex bsi = new RoaringBitmapSliceIndex(1, 99);
    List<Pair<Integer, Integer>> collect =
        testDataSet.entrySet().stream()
            .map(x -> Pair.newPair(x.getKey(), x.getValue()))
            .collect(Collectors.toList());

    bsi.setValues(collect);

    Assertions.assertEquals(bsi.getExistenceBitmap().getLongCardinality(), 99);
    final RoaringBitmapSliceIndex clone = bsi.clone();

    IntStream.range(1, 100)
        .forEach(
            x -> {
              Pair<Integer, Boolean> bsiValue = clone.getValue(x);
              Assertions.assertTrue(bsiValue.getRight());
              Assertions.assertEquals((int) bsiValue.getKey(), x);
            });
  }

  @Test
  public void testAdd() {
    RoaringBitmapSliceIndex bsiA = new RoaringBitmapSliceIndex();
    IntStream.range(1, 100).forEach(x -> bsiA.setValue(x, x));
    RoaringBitmapSliceIndex bsiB = new RoaringBitmapSliceIndex();
    IntStream.range(1, 120).forEach(x -> bsiB.setValue(x, x));

    bsiA.add(bsiB);

    IntStream.range(1, 120)
        .forEach(
            x -> {
              Pair<Integer, Boolean> bsiValue = bsiA.getValue(x);
              Assertions.assertTrue(bsiValue.getRight());
              if (x < 100) {
                Assertions.assertEquals((int) bsiValue.getKey(), x * 2);
              } else {
                Assertions.assertEquals((int) bsiValue.getKey(), x);
              }
            });
  }

  @Test
  public void testAddAndEvaluate() {
    RoaringBitmapSliceIndex bsiA = new RoaringBitmapSliceIndex();
    IntStream.range(1, 100).forEach(x -> bsiA.setValue(x, x));
    RoaringBitmapSliceIndex bsiB = new RoaringBitmapSliceIndex();
    IntStream.range(1, 120).forEach(x -> bsiB.setValue(120 - x, x));

    bsiA.add(bsiB);

    RoaringBitmap result = bsiA.compare(BitmapSliceIndex.Operation.EQ, 120, 0, null);
    Assertions.assertTrue(result.getLongCardinality() == 99);
    Assertions.assertArrayEquals(result.toArray(), IntStream.range(1, 100).toArray());

    result = bsiA.compare(BitmapSliceIndex.Operation.RANGE, 1, 20, null);
    Assertions.assertTrue(result.getLongCardinality() == 20);
    Assertions.assertArrayEquals(result.toArray(), IntStream.range(100, 120).toArray());
  }

  @Test
  public void TestIO4Stream() throws IOException {
    RoaringBitmapSliceIndex bsi = new RoaringBitmapSliceIndex(1, 99);
    IntStream.range(1, 100).forEach(x -> bsi.setValue(x, x));
    ByteArrayOutputStream bos = new ByteArrayOutputStream();
    DataOutputStream bdo = new DataOutputStream(bos);
    bsi.serialize(bdo);
    byte[] data = bos.toByteArray();

    RoaringBitmapSliceIndex newBsi = new RoaringBitmapSliceIndex();

    ByteArrayInputStream bis = new ByteArrayInputStream(data);
    DataInputStream bdi = new DataInputStream(bis);
    newBsi.deserialize(bdi);

    Assertions.assertEquals(newBsi.getExistenceBitmap().getLongCardinality(), 99);

    IntStream.range(1, 100)
        .forEach(
            x -> {
              Pair<Integer, Boolean> bsiValue = newBsi.getValue(x);
              Assertions.assertTrue(bsiValue.getRight());
              Assertions.assertEquals((int) bsiValue.getKey(), x);
            });
  }

  @Test
  public void testIO4Buffer() throws IOException {
    RoaringBitmapSliceIndex bsi = new RoaringBitmapSliceIndex(1, 99);
    IntStream.range(1, 100).forEach(x -> bsi.setValue(x, x));
    ByteBuffer buffer = ByteBuffer.allocate(bsi.serializedSizeInBytes());
    bsi.serialize(buffer);

    byte[] data = buffer.array();
    RoaringBitmapSliceIndex newBsi = new RoaringBitmapSliceIndex();
    newBsi.deserialize(ByteBuffer.wrap(data));
    Assertions.assertEquals(newBsi.getExistenceBitmap().getLongCardinality(), 99);

    IntStream.range(1, 100)
        .forEach(
            x -> {
              Pair<Integer, Boolean> bsiValue = newBsi.getValue(x);
              Assertions.assertTrue(bsiValue.getRight());
              Assertions.assertEquals((int) bsiValue.getKey(), x);
            });
  }

  @Test
  public void testIOFromExternal() {
    RoaringBitmapSliceIndex bsi = new RoaringBitmapSliceIndex(1, 99);
    IntStream.range(1, 100).forEach(x -> bsi.setValue(x, x));

    IntStream.range(1, 100)
        .forEach(
            x -> {
              Pair<Integer, Boolean> bsiValue = bsi.getValue(x);
              Assertions.assertTrue(bsiValue.getRight());
              Assertions.assertEquals((int) bsiValue.getKey(), x);
            });
  }

  @Test
  public void testEQ() {
    RoaringBitmapSliceIndex bsi = new RoaringBitmapSliceIndex(1, 99);
    IntStream.range(1, 100)
        .forEach(
            x -> {
              if (x <= 50) {
                bsi.setValue(x, 1);
              } else {
                bsi.setValue(x, x);
              }
            });

    RoaringBitmap bitmap = bsi.compare(BitmapSliceIndex.Operation.EQ, 1, 0, null);
    Assertions.assertTrue(bitmap.getLongCardinality() == 50L);
  }

  @Test
  public void testNotEQ() {
    bsi = new RoaringBitmapSliceIndex();
    bsi.setValue(1, 99);
    bsi.setValue(2, 1);
    bsi.setValue(3, 50);

    RoaringBitmap result = bsi.compare(BitmapSliceIndex.Operation.NEQ, 99, 0, null);
    Assertions.assertTrue(result.getLongCardinality() == 2);
    Assertions.assertArrayEquals(new int[] {2, 3}, result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.NEQ, 100, 0, null);
    Assertions.assertTrue(result.getLongCardinality() == 3);
    Assertions.assertArrayEquals(new int[] {1, 2, 3}, result.toArray());

    bsi = new RoaringBitmapSliceIndex();
    bsi.setValue(1, 99);
    bsi.setValue(2, 99);
    bsi.setValue(3, 99);

    result = bsi.compare(BitmapSliceIndex.Operation.NEQ, 99, 0, null);
    Assertions.assertTrue(result.isEmpty());

    result = bsi.compare(BitmapSliceIndex.Operation.NEQ, 1, 0, null);
    Assertions.assertTrue(result.getLongCardinality() == 3);
    Assertions.assertArrayEquals(new int[] {1, 2, 3}, result.toArray());
  }

  @Test
  public void testNotEQOutOfRangePredicate() {
    RoaringBitmapSliceIndex bsi = new RoaringBitmapSliceIndex();
    bsi.setValue(1, 99);
    bsi.setValue(2, 1);
    bsi.setValue(3, 50);

    // maxValue is 99, so the slice array holds 7 bits. The predicate 129 (= 128 + 1)
    // is greater than maxValue but shares its low 7 bits with the value 1 stored for
    // column 2. No stored value equals 129, so NEQ must match every column.
    RoaringBitmap result = bsi.compare(BitmapSliceIndex.Operation.NEQ, 129, 0, null);
    Assertions.assertArrayEquals(new int[] {1, 2, 3}, result.toArray());
  }

  @Test
  public void testNotEQWithFoundSet() {
    RoaringBitmapSliceIndex bsi = new RoaringBitmapSliceIndex();
    bsi.setValue(1, 99);
    bsi.setValue(2, 1);
    bsi.setValue(3, 50);
    bsi.setValue(5, 1);

    // Column 4 is in the found set but has no value; column 5 has a value but is
    // outside the found set. Neither may appear in a NEQ result, whether or not the
    // predicate lies within [minValue, maxValue].
    RoaringBitmap foundSet = RoaringBitmap.bitmapOf(1, 2, 3, 4);
    RoaringBitmap result = bsi.compare(BitmapSliceIndex.Operation.NEQ, 50, 0, foundSet);
    Assertions.assertArrayEquals(new int[] {1, 2}, result.toArray());
    result = bsi.compare(BitmapSliceIndex.Operation.NEQ, 51, 0, foundSet);
    Assertions.assertArrayEquals(new int[] {1, 2, 3}, result.toArray());
    result = bsi.compare(BitmapSliceIndex.Operation.NEQ, 1, 0, foundSet);
    Assertions.assertArrayEquals(new int[] {1, 3}, result.toArray());
    // out of range predicates
    result = bsi.compare(BitmapSliceIndex.Operation.NEQ, 129, 0, foundSet);
    Assertions.assertArrayEquals(new int[] {1, 2, 3}, result.toArray());
    result = bsi.compare(BitmapSliceIndex.Operation.NEQ, -1, 0, foundSet);
    Assertions.assertArrayEquals(new int[] {1, 2, 3}, result.toArray());
  }

  // parallel operation test

  @Test
  public void testGT() {
    RoaringBitmap result = bsi.compare(BitmapSliceIndex.Operation.GT, 50, 0, null);
    Assertions.assertTrue(result.getLongCardinality() == 49);
    Assertions.assertArrayEquals(IntStream.range(51, 100).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.GT, 0, 0, null);
    Assertions.assertTrue(result.getLongCardinality() == 99);
    Assertions.assertArrayEquals(IntStream.range(1, 100).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.GT, 99, 0, null);
    Assertions.assertTrue(result.isEmpty());
  }

  @Test
  public void testGE() {
    RoaringBitmap result = bsi.compare(BitmapSliceIndex.Operation.GE, 50, 0, null);
    Assertions.assertTrue(result.getLongCardinality() == 50);
    Assertions.assertArrayEquals(IntStream.range(50, 100).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.GE, 1, 0, null);
    Assertions.assertTrue(result.getLongCardinality() == 99);
    Assertions.assertArrayEquals(IntStream.range(1, 100).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.GE, 100, 0, null);
    Assertions.assertTrue(result.isEmpty());

    RoaringBitmap foundSet = RoaringBitmap.bitmapOf(51, 52, 53);

    result = bsi.compare(BitmapSliceIndex.Operation.GE, 50, 0, foundSet);
    Assertions.assertTrue(result.getLongCardinality() == 3);
    Assertions.assertArrayEquals(IntStream.range(51, 54).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.GE, 0, 0, foundSet);
    Assertions.assertTrue(result.getLongCardinality() == 3);
    Assertions.assertArrayEquals(IntStream.range(51, 54).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.GE, Integer.MAX_VALUE, 0, foundSet);
    Assertions.assertTrue(result.isEmpty());
  }

  @Test
  public void testLT() {
    RoaringBitmap result = bsi.compare(BitmapSliceIndex.Operation.LT, 50, 0, null);
    Assertions.assertTrue(result.getLongCardinality() == 49);
    Assertions.assertArrayEquals(IntStream.range(1, 50).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.LT, Integer.MAX_VALUE, 0, null);
    Assertions.assertTrue(result.getLongCardinality() == 99);
    Assertions.assertArrayEquals(IntStream.range(1, 100).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.LT, 1, 0, null);
    Assertions.assertTrue(result.isEmpty());
  }

  @Test
  public void testLE() {
    RoaringBitmap result = bsi.compare(BitmapSliceIndex.Operation.LE, 50, 0, null);
    Assertions.assertTrue(result.getLongCardinality() == 50);
    Assertions.assertArrayEquals(IntStream.range(1, 51).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.LE, Integer.MAX_VALUE, 0, null);
    Assertions.assertTrue(result.getLongCardinality() == 99);
    Assertions.assertArrayEquals(IntStream.range(1, 100).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.LE, 0, 0, null);
    Assertions.assertTrue(result.isEmpty());

    RoaringBitmap foundSet = RoaringBitmap.bitmapOf(1, 2, 3);

    result = bsi.compare(BitmapSliceIndex.Operation.LE, 50, 0, foundSet);
    Assertions.assertTrue(result.getLongCardinality() == 3);
    Assertions.assertArrayEquals(IntStream.range(1, 4).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.LE, Integer.MAX_VALUE, 0, foundSet);
    Assertions.assertTrue(result.getLongCardinality() == 3);
    Assertions.assertArrayEquals(IntStream.range(1, 4).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.LE, 0, 0, foundSet);
    Assertions.assertTrue(result.isEmpty());
  }

  @Test
  public void testRANGE() {
    RoaringBitmap result = bsi.compare(BitmapSliceIndex.Operation.RANGE, 10, 20, null);
    Assertions.assertTrue(result.getLongCardinality() == 11);
    Assertions.assertArrayEquals(IntStream.range(10, 21).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.RANGE, 1, 200, null);
    Assertions.assertTrue(result.getLongCardinality() == 99);
    Assertions.assertArrayEquals(IntStream.range(1, 100).toArray(), result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.RANGE, 1000, 2000, null);
    Assertions.assertTrue(result.isEmpty());
  }

  @Test
  public void testSum() {
    RoaringBitmapSliceIndex bsi = new RoaringBitmapSliceIndex(1, 99);
    IntStream.range(1, 100).forEach(x -> bsi.setValue(x, x));

    RoaringBitmap foundSet = RoaringBitmap.bitmapOf(IntStream.range(1, 51).toArray());

    Pair<Long, Long> sumPair = bsi.sum(foundSet);

    System.out.println("sum:" + sumPair.toString());

    int sum = IntStream.range(1, 51).sum();
    long count = IntStream.range(1, 51).count();

    Assertions.assertTrue(sumPair.getLeft().intValue() == sum && sumPair.getRight() == count);
  }

  @Test
  public void testValueZero() {
    bsi = new RoaringBitmapSliceIndex();
    bsi.setValue(0, 0);
    bsi.setValue(1, 0);
    bsi.setValue(2, 1);

    RoaringBitmap result = bsi.compare(BitmapSliceIndex.Operation.EQ, 0, 0, null);
    Assertions.assertTrue(result.getLongCardinality() == 2);
    Assertions.assertArrayEquals(new int[] {0, 1}, result.toArray());

    result = bsi.compare(BitmapSliceIndex.Operation.EQ, 1, 0, null);
    Assertions.assertTrue(result.getLongCardinality() == 1);
    Assertions.assertArrayEquals(new int[] {2}, result.toArray());
  }

  @Test
  public void testIssue743() throws IOException {
    RoaringBitmapSliceIndex bsi = new RoaringBitmapSliceIndex();
    bsi.setValue(100, 3);
    bsi.setValue(1, 392);
    System.out.println(bsi.getValue(100));
    System.out.println(bsi.getValue(1));

    ByteBuffer buffer = ByteBuffer.allocate(bsi.serializedSizeInBytes());
    bsi.serialize(buffer);

    RoaringBitmapSliceIndex de_bsi = new RoaringBitmapSliceIndex();
    de_bsi.deserialize(ByteBuffer.wrap(buffer.array()));
    Assertions.assertEquals(de_bsi.getValue(100), bsi.getValue(100));
    Assertions.assertEquals(de_bsi.getValue(1), bsi.getValue(1));
  }

  @Test
  public void testIssue753() throws IOException {
    bsi = new RoaringBitmapSliceIndex();
    IntStream.range(1, 100).forEach(x -> bsi.setValue(x, x));
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, -4, 56, null).getCardinality(), 56);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, -4, 129, null).getCardinality(), 99);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, -4, 200, null).getCardinality(), 99);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, -4, 20000, null).getCardinality(), 99);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, -4, -129, null).getCardinality(), 0);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, -4, -2, null).getCardinality(), 0);

    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, 4, 56, null).getCardinality(), 53);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, 4, 129, null).getCardinality(), 96);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, 4, 200, null).getCardinality(), 96);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, 4, 20000, null).getCardinality(), 96);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, 4, -129, null).getCardinality(), 0);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, 4, 2, null).getCardinality(), 0);

    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, -129, -14, null).getCardinality(), 0);
    Assertions.assertEquals(
        bsi.compare(BitmapSliceIndex.Operation.RANGE, 129, 2000, null).getCardinality(), 0);
  }

  @Test
  public void testEQOfAnAbsentValueAtTheDeclaredMaximum() {
    // issue 426 (Go bsi_test.go)
    RoaringBitmapSliceIndex bsi = new RoaringBitmapSliceIndex(0, 101);
    bsi.setValue(3, 5);
    Assertions.assertTrue(bsi.compare(BitmapSliceIndex.Operation.EQ, 101, 0, null).isEmpty());
  }

  @Test
  public void testSetValueAfterRunOptimizeGrowsTheSlices() {
    // from the Go library (bsi_test.go)
    RoaringBitmapSliceIndex bsi = new RoaringBitmapSliceIndex();
    bsi.setValue(0, 1);
    bsi.runOptimize();
    bsi.setValue(1, 1024);
    Assertions.assertEquals(1024, bsi.getValue(1).getKey());
    Assertions.assertTrue(bsi.getValue(1).getValue());
    Assertions.assertEquals(1, bsi.getValue(0).getKey());
    Assertions.assertEquals(11, bsi.bitCount());

    RoaringBitmapSliceIndex many = new RoaringBitmapSliceIndex();
    many.setValue(0, 1);
    many.runOptimize();
    many.setValues(Arrays.asList(Pair.newPair(1, 1024), Pair.newPair(2, 3)));
    Assertions.assertEquals(1024, many.getValue(1).getKey());
    Assertions.assertEquals(3, many.getValue(2).getKey());
    Assertions.assertEquals(11, many.bitCount());
  }

  // The batch is below the current minimum and above the current maximum.
  @Test
  public void setValuesWideFirstRowDoesNotClearNewColumns() {
    RoaringBitmapSliceIndex index = new RoaringBitmapSliceIndex();
    List<Pair<Integer, Integer>> values = new ArrayList<>();
    values.add(Pair.newPair(0, 1 << 20));
    for (int column = 1; column <= 32; column++) {
      values.add(Pair.newPair(column, 1));
    }
    index.setValues(values);

    Assertions.assertEquals(1 << 20, index.getValue(0).getKey());
    for (int column = 1; column <= 32; column++) {
      Assertions.assertEquals(1, index.getValue(column).getKey());
    }

    index.setValues(Arrays.asList(Pair.newPair(1, 0), Pair.newPair(0, 1)));
    Assertions.assertEquals(0, index.getValue(1).getKey());
    Assertions.assertEquals(1, index.getValue(0).getKey());
    Assertions.assertEquals(1, index.getValue(2).getKey());
    Assertions.assertTrue(index.valueExist(1L));

    index.setValue(3, 1 << 20);
    index.setValue(3, 2);
    Assertions.assertEquals(2, index.getValue(3).getKey());
  }

  @Test
  public void setValuesBothLowersMinAndRaisesMax() {
    RoaringBitmapSliceIndex index = new RoaringBitmapSliceIndex();
    index.setValue(0, 4);

    index.setValues(Arrays.asList(Pair.newPair(1, 1), Pair.newPair(2, 8)));

    Assertions.assertEquals(1, index.getValue(1).getKey());
    Assertions.assertEquals(8, index.getValue(2).getKey());
    Assertions.assertEquals(4, index.getValue(0).getKey());
    Assertions.assertEquals(4, index.bitCount());
    Assertions.assertTrue(
        index.compare(BitmapSliceIndex.Operation.GT, 4, 0, null).contains(2));
  }

  @Test
  public void removedExistenceClearsStaleSliceBits() {
    RoaringBitmapSliceIndex index = new RoaringBitmapSliceIndex();
    index.setValue(6, 4);
    index.getExistenceBitmap().remove(6);
    RoaringBitmapSliceIndex copy = index.clone();

    index.setValue(6, 1);
    copy.setValue(6, 1);

    Assertions.assertEquals(1, index.getValue(6).getKey());
    Assertions.assertTrue(index.getValue(6).getRight());
    Assertions.assertEquals(1, copy.getValue(6).getKey());

    index.setValue(8, 1 << 20);
    index.setValue(9, 1);
    Assertions.assertEquals(1 << 20, index.getValue(8).getKey());
    Assertions.assertEquals(1, index.getValue(9).getKey());
  }

  @Test
  public void setValuesSuppliedBoundsGrowsForOutsideValues() {
    RoaringBitmapSliceIndex index = new RoaringBitmapSliceIndex();
    index.setValue(0, 4);

    index.setValues(Arrays.asList(Pair.newPair(1, 8), Pair.newPair(2, 0)), 4, 4);

    Assertions.assertEquals(8, index.getValue(1).getKey());
    Assertions.assertEquals(0, index.getValue(2).getKey());
    Assertions.assertTrue(index.getValue(2).getRight());
    Assertions.assertEquals(4, index.getValue(0).getKey());
    Assertions.assertEquals(4, index.bitCount());
    Assertions.assertTrue(index.compare(BitmapSliceIndex.Operation.GT, 4, 0, null).contains(1));
  }

  @Test
  public void setValuesRepeatedColumnClearsThePreviousWideValue() {
    RoaringBitmapSliceIndex index = new RoaringBitmapSliceIndex();
    index.setValue(7, 1 << 10);

    index.setValues(
        Arrays.asList(
            Pair.newPair(1, 1),
            Pair.newPair(7, 1 << 20),
            Pair.newPair(7, 3),
            Pair.newPair(8, 1 << 21)));

    Assertions.assertEquals(1, index.getValue(1).getKey());
    Assertions.assertEquals(3, index.getValue(7).getKey());
    Assertions.assertEquals(1 << 21, index.getValue(8).getKey());
    Assertions.assertFalse(index.compare(BitmapSliceIndex.Operation.GT, 4, 0, null).contains(7));
  }

  @Test
  public void testRunOptimizedQueriesAndValueExist() {
    RoaringBitmapSliceIndex ones = new RoaringBitmapSliceIndex();
    for (int i = 0; i < 10000; i++) {
      ones.setValue(i, 1);
    }
    ones.runOptimize();
    Assertions.assertTrue(ones.hasRunCompression());
    RoaringBitmap result = ones.compare(BitmapSliceIndex.Operation.EQ, 1, 0, null);
    Assertions.assertEquals(RoaringBitmap.bitmapOfRange(0, 10000), result);

    RoaringBitmapSliceIndex small = new RoaringBitmapSliceIndex();
    for (int i = 1; i < 10; i++) {
      small.setValue(i, i);
    }
    Assertions.assertFalse(small.valueExist(0L));
    small.setValue(0, 0);
    Assertions.assertTrue(small.valueExist(0L));
    Assertions.assertEquals(10, small.getLongCardinality());
  }

  @Test
  public void testCompareResultsAreIndependentOfTheIndex() {
    RoaringBitmap existence = bsi.getExistenceBitmap().clone();
    for (BitmapSliceIndex.Operation operation : BitmapSliceIndex.Operation.values()) {
      RoaringBitmap result = bsi.compare(operation, 0, 200, null);
      result.add(1000);
      result.remove(1);
    }
    Assertions.assertEquals(existence, bsi.getExistenceBitmap());
    IntStream.range(1, 100).forEach(x -> Assertions.assertEquals(x, bsi.getValue(x).getKey()));
  }
}
