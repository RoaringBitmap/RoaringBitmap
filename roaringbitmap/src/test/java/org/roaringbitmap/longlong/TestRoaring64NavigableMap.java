package org.roaringbitmap.longlong;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.roaringbitmap.longlong.TestRoaring64Bitmap.getSourceForAllKindsOfNodeTypes;

import org.roaringbitmap.BitmapDataProvider;
import org.roaringbitmap.BitmapDataProviderSupplier;
import org.roaringbitmap.FastRankRoaringBitmap;
import org.roaringbitmap.RoaringBitmap;
import org.roaringbitmap.RoaringBitmapSupplier;
import org.roaringbitmap.TestAdversarialInputs;
import org.roaringbitmap.Util;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmapSupplier;

import com.google.common.io.ByteStreams;
import com.google.common.primitives.Ints;
import com.google.common.primitives.Longs;
import org.apache.commons.lang3.SerializationUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.NavigableMap;
import java.util.NoSuchElementException;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

public class TestRoaring64NavigableMap {

  // Used to compare Roaring64NavigableMap behavior with RoaringBitmap
  private Roaring64NavigableMap newDefaultCtor() {
    return new Roaring64NavigableMap();
  }

  private Roaring64NavigableMap newNoCache() {
    return new Roaring64NavigableMap(true, false);
  }

  private Roaring64NavigableMap newSignedBuffered() {
    return new Roaring64NavigableMap(true, new MutableRoaringBitmapSupplier());
  }

  private Roaring64NavigableMap newUnsignedHeap() {
    return new Roaring64NavigableMap(false, new RoaringBitmapSupplier());
  }

  protected void checkCardinalities(Roaring64NavigableMap bitmap) {
    NavigableMap<Integer, BitmapDataProvider> highToBitmap = bitmap.getHighToBitmap();
    int lowestHighNotValid = bitmap.getLowestInvalidHigh();

    NavigableMap<Integer, BitmapDataProvider> expectedToBeCorrect =
        highToBitmap.headMap(lowestHighNotValid, false);
    long[] expectedCardinalities = new long[expectedToBeCorrect.size()];

    Iterator<BitmapDataProvider> it = expectedToBeCorrect.values().iterator();
    int index = 0;
    while (it.hasNext()) {
      BitmapDataProvider next = it.next();

      if (index == 0) {
        expectedCardinalities[0] = next.getLongCardinality();
      } else {
        expectedCardinalities[index] = expectedCardinalities[index - 1] + next.getLongCardinality();
      }

      index++;
    }

    assertArrayEquals(
        expectedCardinalities,
        Arrays.copyOf(bitmap.getSortedCumulatedCardinality(), expectedCardinalities.length));
  }

  public static void checkSerializeBytes(ImmutableLongBitmapDataProvider bitmap)
      throws IOException {
    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    try (DataOutputStream oos = new DataOutputStream(baos)) {
      bitmap.serialize(oos);
    }

    assertEquals(baos.toByteArray().length, bitmap.serializedSizeInBytes());
  }

  @Test
  public void testHelperCtor() {
    // RoaringIntPacking is not supposed to be instantiated. Add test for coverage
    assertNotNull(new RoaringIntPacking());
  }

  @Test
  public void testEmpty() {
    Roaring64NavigableMap map = newDefaultCtor();

    assertFalse(map.getLongIterator().hasNext());

    assertEquals(0, map.getLongCardinality());
    assertTrue(map.isEmpty());
    assertFalse(map.contains(0));

    assertEquals(0, map.rankLong(Long.MIN_VALUE));
    assertEquals(0, map.rankLong(Long.MIN_VALUE + 1));
    assertEquals(0, map.rankLong(-1));
    assertEquals(0, map.rankLong(0));
    assertEquals(0, map.rankLong(1));
    assertEquals(0, map.rankLong(Long.MAX_VALUE - 1));
    assertEquals(0, map.rankLong(Long.MAX_VALUE));
  }

  @Test
  public void testZero() {
    Roaring64NavigableMap map = newSignedBuffered();

    map.addLong(0);

    {
      LongIterator iterator = map.getLongIterator();

      assertTrue(iterator.hasNext());
      assertEquals(0, iterator.next());
      assertEquals(0, map.select(0));
      assertTrue(map.contains(0));

      assertFalse(iterator.hasNext());
    }

    assertEquals(1, map.getLongCardinality());
    assertFalse(map.isEmpty());

    assertEquals(0, map.rankLong(Long.MIN_VALUE));
    assertEquals(0, map.rankLong(Integer.MIN_VALUE - 1L));
    assertEquals(0, map.rankLong(-1));
    assertEquals(1, map.rankLong(0));
    assertEquals(1, map.rankLong(1));
    assertEquals(1, map.rankLong(Integer.MAX_VALUE + 1L));
    assertEquals(1, map.rankLong(Long.MAX_VALUE));
  }

  @Test
  public void testMinusOne_Unsigned() {
    Roaring64NavigableMap map = newUnsignedHeap();

    map.addLong(-1);

    {
      LongIterator iterator = map.getLongIterator();

      assertTrue(iterator.hasNext());
      assertEquals(-1, iterator.next());
      assertEquals(-1, map.select(0));
      assertTrue(map.contains(-1));

      assertFalse(iterator.hasNext());
    }

    assertEquals(1, map.getLongCardinality());
    assertFalse(map.isEmpty());

    assertEquals(0, map.rankLong(Long.MIN_VALUE));
    assertEquals(0, map.rankLong(Integer.MIN_VALUE - 1L));
    assertEquals(0, map.rankLong(0));
    assertEquals(0, map.rankLong(1));
    assertEquals(0, map.rankLong(Integer.MAX_VALUE + 1L));
    assertEquals(0, map.rankLong(Long.MAX_VALUE));
    assertEquals(0, map.rankLong(-2));
    assertEquals(1, map.rankLong(-1));

    assertArrayEquals(new long[] {-1L}, map.toArray());
  }

  @Test
  public void testAddNotAddLong() {
    Roaring64NavigableMap map = newSignedBuffered();

    // Use BitmapProvider.add instead of .addLong
    map.addLong(0);

    {
      LongIterator iterator = map.getLongIterator();

      assertTrue(iterator.hasNext());
      assertEquals(0, iterator.next());
      assertEquals(0, map.select(0));
      assertTrue(map.contains(0));

      assertFalse(iterator.hasNext());
    }

    assertEquals(1, map.getLongCardinality());
    assertFalse(map.isEmpty());

    assertEquals(0, map.rankLong(Long.MIN_VALUE));
    assertEquals(0, map.rankLong(Integer.MIN_VALUE - 1L));
    assertEquals(0, map.rankLong(-1));
    assertEquals(1, map.rankLong(0));
    assertEquals(1, map.rankLong(1));
    assertEquals(1, map.rankLong(Integer.MAX_VALUE + 1L));
    assertEquals(1, map.rankLong(Long.MAX_VALUE));
  }

  @Test
  public void testSimpleIntegers() {
    Roaring64NavigableMap map = newDefaultCtor();

    map.addLong(123);
    map.addLong(234);

    {
      LongIterator iterator = map.getLongIterator();

      assertTrue(iterator.hasNext());
      assertEquals(123, iterator.next());
      assertEquals(123, map.select(0));
      assertTrue(map.contains(123));

      assertTrue(iterator.hasNext());
      assertEquals(234, iterator.next());
      assertEquals(234, map.select(1));
      assertTrue(map.contains(234));

      assertFalse(iterator.hasNext());
    }

    assertFalse(map.contains(345));

    assertEquals(2, map.getLongCardinality());

    assertEquals(0, map.rankLong(0));
    assertEquals(1, map.rankLong(123));
    assertEquals(1, map.rankLong(233));
    assertEquals(2, map.rankLong(234));
    assertEquals(2, map.rankLong(235));
    assertEquals(2, map.rankLong(Integer.MAX_VALUE + 1L));
    assertEquals(2, map.rankLong(Long.MAX_VALUE));

    assertArrayEquals(new long[] {123L, 234L}, map.toArray());
  }

  @Test
  public void testHashCodeEquals() {
    Roaring64NavigableMap left = newDefaultCtor();

    left.addLong(123);
    left.addLong(Long.MAX_VALUE);

    Roaring64NavigableMap right = Roaring64NavigableMap.bitmapOf(123, Long.MAX_VALUE);

    assertEquals(left.hashCode(), right.hashCode());
    assertEquals(left, right);
    assertEquals(right, left);
  }

  @Test
  public void testHashCodeDoesNotDependOnTheEncoding() {
    long base = 5_000_000_000L;
    Roaring64NavigableMap byValues = newDefaultCtor(); // an array container
    for (long i = 0; i < 100; i++) {
      byValues.addLong(base + i);
    }
    Roaring64NavigableMap byRange = newDefaultCtor(); // a run container
    byRange.addRange(base, base + 100);
    assertEquals(byValues, byRange);
    assertEquals(byValues.hashCode(), byRange.hashCode());
  }

  @Test
  public void testHashCodeDoesNotDependOnTheOrderOfTheKeys() {
    Roaring64NavigableMap signed = new Roaring64NavigableMap(true);
    Roaring64NavigableMap unsigned = new Roaring64NavigableMap(false);
    for (long value : new long[] {-1L, 0L, 1L << 40, Long.MIN_VALUE}) {
      signed.addLong(value);
      unsigned.addLong(value);
    }
    assertEquals(signed, unsigned);
    assertEquals(signed.hashCode(), unsigned.hashCode());
  }

  @Test
  public void testHashCodeDependsOnTheHighBits() {
    Set<Integer> hashes = new HashSet<>();
    for (long high = 0; high < 100; high++) {
      for (long low = 0; low < 100; low++) {
        hashes.add(Roaring64NavigableMap.bitmapOf((high << 32) | low).hashCode());
      }
    }
    assertTrue(hashes.size() > 9_995);
  }

  @Test
  public void testAddOneSelect2() {
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          Roaring64NavigableMap map = newDefaultCtor();

          map.addLong(123);

          map.select(1);
        });
  }

  @Test
  public void testAddInt() {
    Roaring64NavigableMap map = newDefaultCtor();

    map.addInt(-1);

    assertEquals(Util.toUnsignedLong(-1), map.select(0));
  }

  @Test
  public void testIterator_NextWithoutHasNext_Filled() {
    Roaring64NavigableMap map = newDefaultCtor();

    map.addLong(0);

    assertTrue(map.getLongIterator().hasNext());
    assertEquals(0, map.getLongIterator().next());
  }

  @Test
  public void testIterator_NextWithoutHasNext_Empty() {
    assertThrows(
        IllegalStateException.class,
        () -> {
          Roaring64NavigableMap map = newDefaultCtor();

          map.getLongIterator().next();
        });
  }

  @Test
  public void testLongMaxValue() {
    Roaring64NavigableMap map = newSignedBuffered();

    map.addLong(Long.MAX_VALUE);

    {
      LongIterator iterator = map.getLongIterator();
      assertTrue(iterator.hasNext());
      assertEquals(Long.MAX_VALUE, iterator.next());
      assertEquals(Long.MAX_VALUE, map.select(0));
      assertFalse(iterator.hasNext());
    }

    assertEquals(1, map.getLongCardinality());

    assertEquals(0, map.rankLong(Long.MIN_VALUE));
    assertEquals(0, map.rankLong(Long.MIN_VALUE + 1));
    assertEquals(0, map.rankLong(-1));
    assertEquals(0, map.rankLong(0));
    assertEquals(0, map.rankLong(1));
    assertEquals(0, map.rankLong(Long.MAX_VALUE - 1));
    assertEquals(1, map.rankLong(Long.MAX_VALUE));

    assertArrayEquals(new long[] {Long.MAX_VALUE}, map.toArray());
  }

  @Test
  public void testLongMinValue() {
    Roaring64NavigableMap map = newSignedBuffered();

    map.addLong(Long.MIN_VALUE);

    {
      LongIterator iterator = map.getLongIterator();
      assertTrue(iterator.hasNext());
      assertEquals(Long.MIN_VALUE, iterator.next());
      assertEquals(Long.MIN_VALUE, map.select(0));
      assertFalse(iterator.hasNext());
    }

    assertEquals(1, map.getLongCardinality());

    assertEquals(1, map.rankLong(Long.MIN_VALUE));
    assertEquals(1, map.rankLong(Long.MIN_VALUE + 1));
    assertEquals(1, map.rankLong(-1));
    assertEquals(1, map.rankLong(0));
    assertEquals(1, map.rankLong(1));
    assertEquals(1, map.rankLong(Long.MAX_VALUE - 1));
    assertEquals(1, map.rankLong(Long.MAX_VALUE));
  }

  @Test
  public void testLongMinValueZeroOneMaxValue() {
    Roaring64NavigableMap map = newSignedBuffered();

    map.addLong(Long.MIN_VALUE);
    map.addLong(0);
    map.addLong(1);
    map.addLong(Long.MAX_VALUE);

    {
      LongIterator iterator = map.getLongIterator();
      assertTrue(iterator.hasNext());
      assertEquals(Long.MIN_VALUE, iterator.next());
      assertEquals(Long.MIN_VALUE, map.select(0));
      assertEquals(0, iterator.next());
      assertEquals(0, map.select(1));
      assertEquals(1, iterator.next());
      assertEquals(1, map.select(2));
      assertEquals(Long.MAX_VALUE, iterator.next());
      assertEquals(Long.MAX_VALUE, map.select(3));
      assertFalse(iterator.hasNext());
    }

    assertEquals(4, map.getLongCardinality());

    assertEquals(1, map.rankLong(Long.MIN_VALUE));
    assertEquals(1, map.rankLong(Long.MIN_VALUE + 1));
    assertEquals(1, map.rankLong(-1));
    assertEquals(2, map.rankLong(0));
    assertEquals(3, map.rankLong(1));
    assertEquals(3, map.rankLong(2));
    assertEquals(3, map.rankLong(Long.MAX_VALUE - 1));
    assertEquals(4, map.rankLong(Long.MAX_VALUE));

    final List<Long> foreach = new ArrayList<>();
    map.forEach(
        new LongConsumer() {

          @Override
          public void accept(long value) {
            foreach.add(value);
          }
        });
    assertEquals(Arrays.asList(Long.MIN_VALUE, 0L, 1L, Long.MAX_VALUE), foreach);
  }

  @Test
  public void testReverseIterator_SingleBuket() {
    Roaring64NavigableMap map = newDefaultCtor();

    map.addLong(123);
    map.addLong(234);

    {
      LongIterator iterator = map.getReverseLongIterator();
      assertTrue(iterator.hasNext());
      assertEquals(234, iterator.next());
      assertTrue(iterator.hasNext());
      assertEquals(123, iterator.next());
      assertFalse(iterator.hasNext());
    }
  }

  @Test
  public void testReverseIterator_MultipleBuket() {
    Roaring64NavigableMap map = newDefaultCtor();

    map.addLong(123);
    map.addLong(Long.MAX_VALUE);

    {
      LongIterator iterator = map.getReverseLongIterator();
      assertTrue(iterator.hasNext());
      assertEquals(Long.MAX_VALUE, iterator.next());
      assertTrue(iterator.hasNext());
      assertEquals(123, iterator.next());
      assertFalse(iterator.hasNext());
    }
  }

  @Test
  public void testEmptyAfterRemove() {
    Roaring64NavigableMap rbm = new Roaring64NavigableMap();
    Roaring64NavigableMap empty = new Roaring64NavigableMap();
    rbm.addLong(1);
    assertEquals(rbm.getHighToBitmap().size(), 1);
    rbm.removeLong(1);
    assertTrue(rbm.getHighToBitmap().isEmpty());
    assertEquals(rbm, empty);
  }

  @Test
  public void testNotEmptyAfterRemove() {
    Roaring64NavigableMap rbm = new Roaring64NavigableMap();
    rbm.addLong(1L);
    assertEquals(rbm.getHighToBitmap().size(), 1);
    rbm.addLong(3L * Integer.MAX_VALUE);
    assertEquals(rbm.getHighToBitmap().size(), 2);

    // This will remove a highToBitmap entry
    rbm.removeLong(3L * Integer.MAX_VALUE);
    assertEquals(rbm.getHighToBitmap().size(), 1);

    // This shall create again a highToBitmap entry
    rbm.addLong(3L * Integer.MAX_VALUE);
    assertEquals(rbm.getHighToBitmap().size(), 2);
  }

  @Test
  public void testRemove_Signed() {
    Roaring64NavigableMap map = newSignedBuffered();

    // Add a value
    map.addLong(123);
    assertEquals(1L, map.getLongCardinality());

    // Remove it
    map.removeLong(123L);
    assertEquals(0L, map.getLongCardinality());
    assertTrue(map.isEmpty());

    // Add it back
    map.addLong(123);
    assertEquals(1L, map.getLongCardinality());
  }

  @Test
  public void testRemove_Unsigned() {
    Roaring64NavigableMap map = newUnsignedHeap();

    // Add a value
    map.addLong(123);
    assertEquals(1L, map.getLongCardinality());

    // Remove it
    map.removeLong(123L);
    assertEquals(0L, map.getLongCardinality());
    assertTrue(map.isEmpty());

    // Add it back
    map.addLong(123);
    assertEquals(1L, map.getLongCardinality());
  }

  @Test
  public void testRemoveDifferentBuckets() {
    Roaring64NavigableMap map = newDefaultCtor();

    // Add two values
    map.addLong(123);
    map.addLong(Long.MAX_VALUE);
    assertEquals(2L, map.getLongCardinality());

    // Remove biggest
    map.removeLong(Long.MAX_VALUE);
    assertEquals(1L, map.getLongCardinality());

    assertEquals(123L, map.select(0));

    // Add back to different bucket
    map.addLong(Long.MAX_VALUE);
    assertEquals(2L, map.getLongCardinality());

    assertEquals(123L, map.select(0));
    assertEquals(Long.MAX_VALUE, map.select(1));
  }

  @Test
  public void testRemoveDifferentBuckets_RemoveBigAddIntermediate() {
    Roaring64NavigableMap map = newDefaultCtor();

    // Add two values
    map.addLong(123);
    map.addLong(Long.MAX_VALUE);
    assertEquals(2L, map.getLongCardinality());

    // Remove biggest
    map.removeLong(Long.MAX_VALUE);
    assertEquals(1L, map.getLongCardinality());

    assertEquals(123L, map.select(0));

    // Add back to different bucket
    map.addLong(Long.MAX_VALUE / 2L);
    assertEquals(2L, map.getLongCardinality());

    assertEquals(123L, map.select(0));
    assertEquals(Long.MAX_VALUE / 2L, map.select(1));
  }

  @Test
  public void testRemoveDifferentBuckets_RemoveIntermediateAddBug() {
    Roaring64NavigableMap map = newDefaultCtor();

    // Add two values
    map.addLong(123);
    map.addLong(Long.MAX_VALUE / 2L);
    assertEquals(2L, map.getLongCardinality());

    // Remove biggest
    map.removeLong(Long.MAX_VALUE / 2L);
    assertEquals(1L, map.getLongCardinality());

    assertEquals(123L, map.select(0));

    // Add back to different bucket
    map.addLong(Long.MAX_VALUE);
    assertEquals(2L, map.getLongCardinality());

    assertEquals(123L, map.select(0));
    assertEquals(Long.MAX_VALUE, map.select(1));
  }

  @Test
  public void testPerfManyDifferentBuckets_WithCache() {
    Roaring64NavigableMap map = new Roaring64NavigableMap(true, true);

    long problemSize = 1000 * 1000L;
    for (long i = 1; i <= problemSize; i++) {
      map.addLong(i * Integer.MAX_VALUE + 1L);
    }

    long cardinality = map.getLongCardinality();
    assertEquals(problemSize, cardinality);

    long last = map.select(cardinality - 1);
    assertEquals(problemSize * Integer.MAX_VALUE + 1L, last);
    assertEquals(cardinality, map.rankLong(last));
  }

  @Test
  public void testPerfManyDifferentBuckets_NoCache() {
    Roaring64NavigableMap map = newNoCache();

    long problemSize = 100 * 1000L;
    for (long i = 1; i <= problemSize; i++) {
      map.addLong(i * Integer.MAX_VALUE + 1L);
    }

    long cardinality = map.getLongCardinality();
    assertEquals(problemSize, cardinality);

    long last = map.select(cardinality - 1);
    assertEquals(problemSize * Integer.MAX_VALUE + 1L, last);
    assertEquals(cardinality, map.rankLong(last));
  }

  @Test
  public void testComparator() {
    Comparator<Integer> natural =
        new Comparator<Integer>() {

          @Override
          public int compare(Integer o1, Integer o2) {
            return Integer.compare(o1, o2);
          }
        };
    Comparator<Integer> unsigned = RoaringIntPacking.unsignedComparator();

    // Comparator a negative and a positive differs from natural comparison
    assertTrue(natural.compare(-1, 1) < 0);
    assertFalse(unsigned.compare(-1, 1) < 0);

    // Comparator Long.MAX_VALUE and Long.MAX_VALUE + 1 differs
    assertTrue(natural.compare(Integer.MAX_VALUE, Integer.MAX_VALUE + 1) > 0);
    assertFalse(unsigned.compare(Integer.MAX_VALUE, Integer.MAX_VALUE + 1) > 0);

    // 'Integer.MAX_VALUE+1' is lower than 'Integer.MAX_VALUE+2'
    assertTrue(unsigned.compare(Integer.MAX_VALUE + 1, Integer.MAX_VALUE + 2) < 0);
  }

  @Test
  public void testLargeSelectLong_signed() {
    long positive = 1;
    long negative = -1;
    Roaring64NavigableMap map = newSignedBuffered();
    map.addLong(positive);
    map.addLong(negative);
    long first = map.select(0);
    long last = map.select(1);

    // signed: positive is after negative
    assertEquals(negative, first);
    assertEquals(positive, last);
  }

  @Test
  public void testLargeSelectLong_unsigned() {
    long positive = 1;
    long negative = -1;
    Roaring64NavigableMap map = newUnsignedHeap();
    map.addLong(positive);
    map.addLong(negative);
    long first = map.select(0);
    long last = map.select(1);

    // unsigned: negative means bigger than Long.MAX_VALUE
    assertEquals(positive, first);
    assertEquals(negative, last);
  }

  @Test
  public void testLargeRankLong_signed() {
    long positive = 1;
    long negative = -1;
    Roaring64NavigableMap map = newSignedBuffered();
    map.addLong(positive);
    map.addLong(negative);
    assertEquals(1, map.rankLong(negative));
  }

  @Test
  public void testLargeRankLong_unsigned() {
    long positive = 1;
    long negative = -1;
    Roaring64NavigableMap map = newUnsignedHeap();
    map.addLong(positive);
    map.addLong(negative);
    assertEquals(2, map.rankLong(negative));
  }

  @Test
  public void testIterationOrder_signed() {
    long positive = 1;
    long negative = -1;
    Roaring64NavigableMap map = newSignedBuffered();
    map.addLong(positive);
    map.addLong(negative);
    LongIterator it = map.getLongIterator();
    long first = it.next();
    long last = it.next();
    assertEquals(negative, first);
    assertEquals(positive, last);
  }

  @Test
  public void testIterationOrder_unsigned() {
    long positive = 1;
    long negative = -1;
    Roaring64NavigableMap map = newUnsignedHeap();
    map.addLong(positive);
    map.addLong(negative);
    LongIterator it = map.getLongIterator();
    long first = it.next();
    long last = it.next();
    assertEquals(positive, first);
    assertEquals(negative, last);
  }

  @Test
  public void testAddingLowValueAfterHighValue() {
    Roaring64NavigableMap map = newDefaultCtor();
    map.addLong(Long.MAX_VALUE);
    assertEquals(Long.MAX_VALUE, map.select(0));
    map.addLong(666);
    assertEquals(666, map.select(0));
    assertEquals(Long.MAX_VALUE, map.select(1));
  }

  private Roaring64NavigableMap clone(Roaring64NavigableMap map)
      throws IOException, ClassNotFoundException {
    return SerializationUtils.clone(map);
  }

  @Test
  public void testSerialization_Empty() throws IOException, ClassNotFoundException {
    final Roaring64NavigableMap map = newDefaultCtor();

    final Roaring64NavigableMap clone = clone(map);

    // Check the test has not simply copied the ref
    assertNotSame(map, clone);
    assertEquals(0, clone.getLongCardinality());
  }

  @Test
  public void testSerialization_OneValue() throws IOException, ClassNotFoundException {
    final Roaring64NavigableMap map = newDefaultCtor();
    map.addLong(123);

    final Roaring64NavigableMap clone = clone(map);

    // Check the test has not simply copied the ref
    assertNotSame(map, clone);
    assertEquals(1, clone.getLongCardinality());
    assertEquals(123, clone.select(0));
  }

  @Test
  public void testSerialization_Unsigned() throws IOException, ClassNotFoundException {
    final Roaring64NavigableMap map = newUnsignedHeap();
    map.addLong(123);

    final Roaring64NavigableMap clone = clone(map);

    // Check the test has not simply copied the ref
    assertNotSame(map, clone);
    assertEquals(1, clone.getLongCardinality());
    assertEquals(123, clone.select(0));
  }

  @Test
  public void testSerialization_MultipleBuckets_Signed()
      throws IOException, ClassNotFoundException {
    final Roaring64NavigableMap map = newSignedBuffered();
    map.addLong(-123);
    map.addLong(123);
    map.addLong(Long.MAX_VALUE);

    final Roaring64NavigableMap clone = clone(map);

    // Check the test has not simply copied the ref
    assertNotSame(map, clone);
    assertEquals(3, clone.getLongCardinality());
    assertEquals(-123, clone.select(0));
    assertEquals(123, clone.select(1));
    assertEquals(Long.MAX_VALUE, clone.select(2));
  }

  @Test
  public void testSerialization_MultipleBuckets_Unsigned()
      throws IOException, ClassNotFoundException {
    final Roaring64NavigableMap map = newUnsignedHeap();
    map.addLong(-123);
    map.addLong(123);
    map.addLong(Long.MAX_VALUE);

    final Roaring64NavigableMap clone = clone(map);

    // Check the test has not simply copied the ref
    assertNotSame(map, clone);
    assertEquals(3, clone.getLongCardinality());
    assertEquals(123, clone.select(0));
    assertEquals(Long.MAX_VALUE, clone.select(1));
    assertEquals(-123, clone.select(2));
  }

  @Test
  public void testSerializationSizeInBytes_singleBucket()
      throws IOException, ClassNotFoundException {
    final Roaring64NavigableMap map = newDefaultCtor();
    map.addLong(123);

    checkSerializeBytes(map);
  }

  @Test
  public void testSerializationSizeInBytes_multipleBuckets()
      throws IOException, ClassNotFoundException {
    final Roaring64NavigableMap map = newDefaultCtor();
    map.addLong(123);
    map.addLong(Long.MAX_VALUE);

    checkSerializeBytes(map);
  }

  @Test
  public void testSupplierIsTransient_defaultIsImmutable()
      throws IOException, ClassNotFoundException, NoSuchFieldException {
    Roaring64NavigableMap map = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    map.add(0);

    final Roaring64NavigableMap clone = clone(map);

    // Demonstrate we fallback to RoaringBitmapSupplier as default
    Assertions.assertTrue(
        map.getHighToBitmap().firstEntry().getValue() instanceof MutableRoaringBitmap);
    Assertions.assertTrue(clone.getHighToBitmap().firstEntry().getValue() instanceof RoaringBitmap);
  }

  @Test
  public void testOr_SameBucket() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    left.addLong(123);
    right.addLong(234);

    left.or(right);

    assertEquals(2, left.getLongCardinality());

    assertEquals(123, left.select(0));
    assertEquals(234, left.select(1));
  }

  @Test
  public void testOr_Static_SameBucket() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    left.addLong(123);
    right.addLong(234);

    Roaring64NavigableMap result = Roaring64NavigableMap.or(left, right);
    // check that inputs have not changed
    assertEquals(1, left.getLongCardinality());
    assertEquals(123, left.select(0));
    assertEquals(1, right.getLongCardinality());
    assertEquals(234, right.select(0));

    assertEquals(2, result.getLongCardinality());

    assertEquals(123, result.select(0));
    assertEquals(234, result.select(1));
  }

  @Test
  public void testOr_MultipleBuckets() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    left.addLong(123);
    left.addLong(Long.MAX_VALUE);
    right.addLong(234);

    left.or(right);

    assertEquals(3, left.getLongCardinality());

    assertEquals(123, left.select(0));
    assertEquals(234, left.select(1));
    assertEquals(Long.MAX_VALUE, left.select(2));
  }

  @Test
  public void testOr_Static_MultipleBuckets() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    left.addLong(123);
    left.addLong(Long.MAX_VALUE);
    right.addLong(234);

    Roaring64NavigableMap result = Roaring64NavigableMap.or(left, right);
    // check that inputs have not changed
    assertEquals(2, left.getLongCardinality());
    assertEquals(123, left.select(0));
    assertEquals(Long.MAX_VALUE, left.select(1));
    assertEquals(1, right.getLongCardinality());
    assertEquals(234, right.select(0));

    assertEquals(3, result.getLongCardinality());

    assertEquals(123, result.select(0));
    assertEquals(234, result.select(1));
    assertEquals(Long.MAX_VALUE, result.select(2));
  }

  @Test
  public void testOr_DifferentBucket_NotBuffer() {
    Roaring64NavigableMap left = newSignedBuffered();
    Roaring64NavigableMap right = newSignedBuffered();

    left.addLong(123);
    right.addLong(Long.MAX_VALUE / 2);

    left.or(right);

    assertEquals(2, left.getLongCardinality());

    assertEquals(123, left.select(0));
    assertEquals(Long.MAX_VALUE / 2, left.select(1));
  }

  @Test
  public void testOr_Static_DifferentBucket_NotBuffer() {
    Roaring64NavigableMap left = newSignedBuffered();
    Roaring64NavigableMap right = newSignedBuffered();

    left.addLong(123);
    right.addLong(Long.MAX_VALUE / 2);

    Roaring64NavigableMap result = Roaring64NavigableMap.or(left, right);
    // check that inputs have not changed
    assertEquals(1, left.getLongCardinality());
    assertEquals(123, left.select(0));
    assertEquals(1, right.getLongCardinality());
    assertEquals(Long.MAX_VALUE / 2, right.select(0));

    assertEquals(2, result.getLongCardinality());

    assertEquals(123, result.select(0));
    assertEquals(Long.MAX_VALUE / 2, result.select(1));
  }

  @Test
  public void testOr_SameBucket_NotBuffer() {
    Roaring64NavigableMap left = new Roaring64NavigableMap(true, new RoaringBitmapSupplier());
    Roaring64NavigableMap right = new Roaring64NavigableMap(true, new RoaringBitmapSupplier());

    left.addLong(123);
    right.addLong(234);

    left.or(right);

    assertEquals(2, left.getLongCardinality());

    assertEquals(123, left.select(0));
    assertEquals(234, left.select(1));
  }

  @Test
  public void testOr_Static_SameBucket_NotBuffer() {
    Roaring64NavigableMap left = new Roaring64NavigableMap(true, new RoaringBitmapSupplier());
    Roaring64NavigableMap right = new Roaring64NavigableMap(true, new RoaringBitmapSupplier());

    left.addLong(123);
    right.addLong(234);

    Roaring64NavigableMap result = Roaring64NavigableMap.or(left, right);
    // check that inputs have not changed
    assertEquals(1, left.getLongCardinality());
    assertEquals(123, left.select(0));
    assertEquals(1, right.getLongCardinality());
    assertEquals(234, right.select(0));

    assertEquals(2, result.getLongCardinality());

    assertEquals(123, result.select(0));
    assertEquals(234, result.select(1));
  }

  @Test
  public void testOr_DifferentBucket_Buffer() {
    Roaring64NavigableMap left = newSignedBuffered();
    Roaring64NavigableMap right = newSignedBuffered();

    left.addLong(123);
    right.addLong(Long.MAX_VALUE);

    left.or(right);

    assertEquals(2, left.getLongCardinality());

    assertEquals(123, left.select(0));
    assertEquals(Long.MAX_VALUE, left.select(1));
  }

  @Test
  public void testOr_Static_DifferentBucket_Buffer() {
    Roaring64NavigableMap left = newSignedBuffered();
    Roaring64NavigableMap right = newSignedBuffered();

    left.addLong(123);
    right.addLong(Long.MAX_VALUE);

    Roaring64NavigableMap result = Roaring64NavigableMap.or(left, right);
    // check that inputs have not changed
    assertEquals(1, left.getLongCardinality());
    assertEquals(123, left.select(0));
    assertEquals(1, right.getLongCardinality());
    assertEquals(Long.MAX_VALUE, right.select(0));

    assertEquals(2, result.getLongCardinality());

    assertEquals(123, result.select(0));
    assertEquals(Long.MAX_VALUE, result.select(1));
  }

  @Test
  public void testOr_SameBucket_Buffer() {
    Roaring64NavigableMap left = newSignedBuffered();
    Roaring64NavigableMap right = newSignedBuffered();

    left.addLong(123);
    right.addLong(234);

    left.or(right);

    assertEquals(2, left.getLongCardinality());

    assertEquals(123, left.select(0));
    assertEquals(234, left.select(1));
  }

  @Test
  public void testOr_Static_SameBucket_Buffer() {
    Roaring64NavigableMap left = newSignedBuffered();
    Roaring64NavigableMap right = newSignedBuffered();

    left.addLong(123);
    right.addLong(234);

    Roaring64NavigableMap result = Roaring64NavigableMap.or(left, right);
    // check that inputs have not changed
    assertEquals(1, left.getLongCardinality());
    assertEquals(123, left.select(0));
    assertEquals(1, right.getLongCardinality());
    assertEquals(234, right.select(0));

    assertEquals(2, result.getLongCardinality());

    assertEquals(123, result.select(0));
    assertEquals(234, result.select(1));
  }

  @Test
  public void testOr_CloneInput() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    right.addLong(123);

    // We push in left a bucket which does not exist
    left.or(right);

    // Then we mutate left: ensure it does not impact right as it should remain unchanged
    left.addLong(234);

    assertEquals(2, left.getLongCardinality());
    assertEquals(123, left.select(0));
    assertEquals(234, left.select(1));

    assertEquals(1, right.getLongCardinality());
    assertEquals(123, right.select(0));
  }

  @Test
  public void testOr_Static_CloneInput() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    right.addLong(123);

    // We push in left a bucket which does not exist
    Roaring64NavigableMap result = Roaring64NavigableMap.or(left, right);
    // check that inputs have not changed
    assertEquals(0, left.getLongCardinality());
    assertEquals(1, right.getLongCardinality());
    assertEquals(123, right.select(0));

    // Then we mutate left: ensure it does not impact right as it should remain unchanged
    result.addLong(234);

    assertEquals(2, result.getLongCardinality());
    assertEquals(123, result.select(0));
    assertEquals(234, result.select(1));

    assertEquals(1, right.getLongCardinality());
    assertEquals(123, right.select(0));
  }

  @Test
  public void testXor_SingleBucket() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    left.addLong(123);
    left.addLong(234);
    right.addLong(234);
    right.addLong(345);

    // We have 1 shared value: 234
    left.xor(right);

    assertEquals(2, left.getLongCardinality());
    assertEquals(123, left.select(0));
    assertEquals(345, left.select(1));
  }

  @Test
  public void testXor_Buffer() {
    Roaring64NavigableMap left = newSignedBuffered();
    Roaring64NavigableMap right = newSignedBuffered();

    left.addLong(123);
    left.addLong(234);
    right.addLong(234);
    right.addLong(345);

    left.xor(right);

    assertEquals(2, left.getLongCardinality());
    assertEquals(123, left.select(0));
    assertEquals(345, left.select(1));
  }

  @Test
  public void testXor_DifferentBucket() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    left.addLong(123);
    right.addLong(Long.MAX_VALUE);

    // We have 1 shared value: 234
    left.xor(right);

    assertEquals(2, left.getLongCardinality());
    assertEquals(123, left.select(0));
    assertEquals(Long.MAX_VALUE, left.select(1));
  }

  @Test
  public void testXor_MultipleBucket() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    left.addLong(123);
    left.addLong(Long.MAX_VALUE);
    right.addLong(Long.MAX_VALUE);

    // We have 1 shared value: 234
    left.xor(right);

    assertEquals(1, left.getLongCardinality());
    assertEquals(123, left.select(0));
  }

  // Unsigned order visits a positive high before a negative one. The signed cache must drop both.
  @Test
  public void orAcrossSignedAndUnsignedOrderKeepsCardinality() {
    Roaring64NavigableMap left = new Roaring64NavigableMap(true);
    left.addLong(-1L);
    left.addLong(123L);
    assertEquals(2L, left.getLongCardinality());

    Roaring64NavigableMap right = new Roaring64NavigableMap(false);
    right.addLong(1L << 32);
    right.addLong(-2L);

    left.or(right);

    assertEquals(4L, left.getLongCardinality());
    assertEquals(-2L, left.select(0));
    assertEquals(-1L, left.select(1));
    assertEquals(123L, left.select(2));
    assertEquals(1L << 32, left.select(3));
  }

  @Test
  public void xorAcrossSignedAndUnsignedOrderKeepsCardinality() {
    Roaring64NavigableMap left = new Roaring64NavigableMap(true);
    left.addLong(-1L);
    left.addLong(123L);
    assertEquals(2L, left.getLongCardinality());

    Roaring64NavigableMap right = new Roaring64NavigableMap(false);
    right.addLong(1L << 32);
    right.addLong(-1L);

    left.xor(right);

    assertEquals(2L, left.getLongCardinality());
    assertEquals(123L, left.select(0));
    assertEquals(1L << 32, left.select(1));
  }

  // Emptied buckets are dropped while the cache is partially rebuilt. The keys cached after them
  // must not be found by the next query.
  @Test
  public void rankAfterXorEmptiesBuckets() {
    for (long first = 0; first < 12; first++) {
      for (long second = 0; second < 12; second++) {
        Roaring64NavigableMap left = new Roaring64NavigableMap(true);
        Roaring64NavigableMap right = new Roaring64NavigableMap(true);
        for (long high = 0; high < 12; high++) {
          left.addLong(high << 32);
          if (high < 6) {
            right.addLong(high << 32);
          }
        }
        assertEquals(12L, left.getLongCardinality());

        left.xor(right);

        // only the buckets from 6 to 11 remain
        assertEquals(Math.max(0, first - 5), left.rankLong(first << 32));
        assertEquals(Math.max(0, second - 5), left.rankLong(second << 32));
      }
    }
  }

  @Test
  public void rankAfterInPlaceOperationsMatchesReference() {
    Random random = new Random(941);
    for (int iteration = 0; iteration < 2000; iteration++) {
      boolean signed = random.nextBoolean();
      Roaring64NavigableMap map = new Roaring64NavigableMap(signed);
      TreeSet<Long> expected = signed ? new TreeSet<>() : new TreeSet<>(Long::compareUnsigned);
      for (int i = 0; i < 16; i++) {
        long value = randomValueInFewBuckets(random);
        map.addLong(value);
        expected.add(value);
      }
      for (int step = 0; step < 6; step++) {
        // the other map may order its buckets differently
        Roaring64NavigableMap other = new Roaring64NavigableMap(random.nextBoolean());
        Set<Long> otherValues = new HashSet<>();
        for (int i = random.nextInt(16); i > 0; i--) {
          long value = randomValueInFewBuckets(random);
          other.addLong(value);
          otherValues.add(value);
        }
        switch (random.nextInt(4)) {
          case 0:
            map.or(other);
            expected.addAll(otherValues);
            break;
          case 1:
            map.xor(other);
            for (Long value : otherValues) {
              if (!expected.remove(value)) {
                expected.add(value);
              }
            }
            break;
          case 2:
            map.andNot(other);
            expected.removeAll(otherValues);
            break;
          default:
            // keep most values, so that the map does not become empty
            for (Long value : expected) {
              if (random.nextInt(4) != 0) {
                other.addLong(value);
                otherValues.add(value);
              }
            }
            map.and(other);
            expected.retainAll(otherValues);
        }
        // each query may rebuild only a part of the cache
        for (int query = 0; query < 3; query++) {
          long value = randomValueInFewBuckets(random);
          assertEquals(expected.headSet(value, true).size(), map.rankLong(value));
        }
        if (random.nextBoolean()) {
          assertEquals(expected.size(), map.getLongCardinality());
        }
      }
    }
  }

  private static long randomValueInFewBuckets(Random random) {
    return ((long) (random.nextInt(12) - 6) << 32) | random.nextInt(2);
  }

  // Updates run from the highest bucket downward, so each one invalidates an earlier prefix.
  @Test
  public void rankAfterDescendingXorUsesTheRemainingPrefix() {
    for (boolean signed : new boolean[] {true, false}) {
      Roaring64NavigableMap map = new Roaring64NavigableMap(signed);
      int buckets = 64;
      for (int high = 0; high < buckets; high++) {
        map.addLong(((long) high) << 32);
      }
      assertEquals(buckets, map.getLongCardinality());

      for (int high = buckets - 1; high >= 1; high--) {
        Roaring64NavigableMap one = new Roaring64NavigableMap(signed);
        one.addLong(((long) high) << 32);
        map.xor(one);
        // The removed bucket is the highest remaining key, so this rank stays inside the prefix.
        assertEquals(high, map.rankLong(((long) (high - 1)) << 32));
      }
      assertEquals(1L, map.getLongCardinality());
      assertEquals(0L, map.select(0));
    }
  }

  @Test
  public void andNotAfterCachedCardinalityKeepsTheSurvivingValue() {
    for (boolean signed : new boolean[] {true, false}) {
      Roaring64NavigableMap map = new Roaring64NavigableMap(signed);
      Roaring64NavigableMap drop = new Roaring64NavigableMap(signed);
      int buckets = 64;
      for (int high = 0; high < buckets; high++) {
        long value = ((long) high) << 32;
        map.addLong(value);
        if (high != 7) {
          drop.addLong(value);
        }
      }
      assertEquals(buckets, map.getLongCardinality());

      map.andNot(drop);

      assertEquals(1L, map.getLongCardinality());
      assertEquals(7L << 32, map.select(0));
      assertEquals(0L, map.rankLong(6L << 32));
      assertEquals(1L, map.rankLong(7L << 32));
    }
  }

  @Test
  public void testAnd_SingleBucket() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    left.addLong(123);
    left.addLong(234);
    right.addLong(234);
    right.addLong(345);

    // We have 1 shared value: 234
    left.and(right);

    assertEquals(1, left.getLongCardinality());
    assertEquals(234, left.select(0));
  }

  @Test
  public void testAnd_Static_SingleBucket() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    left.addLong(123);
    left.addLong(234);
    right.addLong(234);
    right.addLong(345);

    // We have 1 shared value: 234
    Roaring64NavigableMap result = Roaring64NavigableMap.and(left, right);
    // check that inputs have not changed
    assertEquals(2, left.getLongCardinality());
    assertEquals(123, left.select(0));
    assertEquals(234, left.select(1));
    assertEquals(2, right.getLongCardinality());
    assertEquals(234, right.select(0));
    assertEquals(345, right.select(1));

    assertEquals(1, result.getLongCardinality());
    assertEquals(234, result.select(0));
  }

  @Test
  public void testAnd_Buffer() {
    Roaring64NavigableMap left = newSignedBuffered();
    Roaring64NavigableMap right = newSignedBuffered();

    left.addLong(123);
    right.addLong(123);

    // We have 1 shared value: 234
    left.and(right);

    assertEquals(1, left.getLongCardinality());
    assertEquals(123, left.select(0));
  }

  @Test
  public void testAnd_Static_Buffer() {
    Roaring64NavigableMap left = newSignedBuffered();
    Roaring64NavigableMap right = newSignedBuffered();

    left.addLong(123);
    right.addLong(123);

    // We have 1 shared value: 234
    Roaring64NavigableMap result = Roaring64NavigableMap.and(left, right);
    // check that inputs have not changed
    assertEquals(1, left.getLongCardinality());
    assertEquals(123, left.select(0));
    assertEquals(1, right.getLongCardinality());
    assertEquals(123, right.select(0));

    assertEquals(1, result.getLongCardinality());
    assertEquals(123, result.select(0));
  }

  @Test
  public void testAnd_DifferentBucket() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    left.addLong(123);
    right.addLong(Long.MAX_VALUE);

    // We have 1 shared value: 234
    left.and(right);

    assertEquals(0, left.getLongCardinality());
  }

  @Test
  public void testAnd_Static_DifferentBucket() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    left.addLong(123);
    right.addLong(Long.MAX_VALUE);

    // We have 1 shared value: 234
    Roaring64NavigableMap result = Roaring64NavigableMap.and(left, right);
    // check that inputs have not changed
    assertEquals(1, left.getLongCardinality());
    assertEquals(123, left.select(0));
    assertEquals(1, right.getLongCardinality());
    assertEquals(Long.MAX_VALUE, right.select(0));

    assertEquals(0, result.getLongCardinality());
  }

  @Test
  public void testAnd_MultipleBucket() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    left.addLong(123);
    left.addLong(Long.MAX_VALUE);
    right.addLong(Long.MAX_VALUE);

    // We have 1 shared value: 234
    left.and(right);

    assertEquals(1, left.getLongCardinality());
    assertEquals(Long.MAX_VALUE, left.select(0));
  }

  @Test
  public void testAnd_Static_MultipleBucket() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    left.addLong(123);
    left.addLong(Long.MAX_VALUE);
    right.addLong(Long.MAX_VALUE);

    // We have 1 shared value: 234
    Roaring64NavigableMap result = Roaring64NavigableMap.and(left, right);
    // check that inputs have not changed
    assertEquals(2, left.getLongCardinality());
    assertEquals(123, left.select(0));
    assertEquals(Long.MAX_VALUE, left.select(1));
    assertEquals(1, right.getLongCardinality());
    assertEquals(Long.MAX_VALUE, right.select(0));

    assertEquals(1, result.getLongCardinality());
    assertEquals(Long.MAX_VALUE, result.select(0));
  }

  @Test
  public void testAndNot_SingleBucket() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    left.addLong(123);
    left.addLong(234);
    right.addLong(234);
    right.addLong(345);

    // We have 1 shared value: 234
    left.andNot(right);

    assertEquals(1, left.getLongCardinality());
    assertEquals(123, left.select(0));
  }

  @Test
  public void testAndNot_Static_SingleBucket() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    left.addLong(123);
    left.addLong(234);
    right.addLong(234);
    right.addLong(345);

    // We have 1 shared value: 234
    Roaring64NavigableMap result = Roaring64NavigableMap.andNot(left, right);
    // check that inputs have not changed
    assertEquals(2, left.getLongCardinality());
    assertEquals(123, left.select(0));
    assertEquals(234, left.select(1));
    assertEquals(2, right.getLongCardinality());
    assertEquals(234, right.select(0));
    assertEquals(345, right.select(1));

    assertEquals(1, result.getLongCardinality());
    assertEquals(123, result.select(0));
  }

  @Test
  public void testAndNot_Buffer() {
    Roaring64NavigableMap left = newSignedBuffered();
    Roaring64NavigableMap right = newSignedBuffered();

    left.addLong(123);
    right.addLong(234);

    // We have 1 shared value: 234
    left.andNot(right);

    assertEquals(1, left.getLongCardinality());
    assertEquals(123, left.select(0));
  }

  @Test
  public void testAndNot_Static_Buffer() {
    Roaring64NavigableMap left = newSignedBuffered();
    Roaring64NavigableMap right = newSignedBuffered();

    left.addLong(123);
    right.addLong(234);

    Roaring64NavigableMap result = Roaring64NavigableMap.andNot(left, right);
    // check that inputs have not changed
    assertEquals(1, left.getLongCardinality());
    assertEquals(123, left.select(0));
    assertEquals(1, right.getLongCardinality());
    assertEquals(234, right.select(0));

    assertEquals(1, result.getLongCardinality());
    assertEquals(123, result.select(0));
  }

  @Test
  public void testAndNot_DifferentBucket() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    left.addLong(123);
    right.addLong(Long.MAX_VALUE);

    // We have 1 shared value: 234
    left.andNot(right);

    assertEquals(1, left.getLongCardinality());
    assertEquals(123, left.select(0));
  }

  @Test
  public void testAndNot_Static_DifferentBucket() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    left.addLong(123);
    right.addLong(Long.MAX_VALUE);

    // We have 1 shared value: 234
    Roaring64NavigableMap result = Roaring64NavigableMap.andNot(left, right);
    // check that inputs have not changed
    assertEquals(1, left.getLongCardinality());
    assertEquals(123, left.select(0));
    assertEquals(1, right.getLongCardinality());
    assertEquals(Long.MAX_VALUE, right.select(0));

    assertEquals(1, result.getLongCardinality());
    assertEquals(123, result.select(0));
  }

  @Test
  public void testAndNot_MultipleBucket() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    left.addLong(123);
    left.addLong(Long.MAX_VALUE);
    right.addLong(Long.MAX_VALUE);

    // We have 1 shared value: 234
    left.andNot(right);

    assertEquals(1, left.getLongCardinality());
    assertEquals(123, left.select(0));
  }

  @Test
  public void testAndNot_Static_MultipleBucket() {
    Roaring64NavigableMap left = newDefaultCtor();
    Roaring64NavigableMap right = newDefaultCtor();

    left.addLong(123);
    left.addLong(Long.MAX_VALUE);
    right.addLong(Long.MAX_VALUE);

    // We have 1 shared value: Long.MAX_VALUE
    Roaring64NavigableMap result = Roaring64NavigableMap.andNot(left, right);
    // check that inputs have not changed
    assertEquals(2, left.getLongCardinality());
    assertEquals(123, left.select(0));
    assertEquals(Long.MAX_VALUE, left.select(1));
    assertEquals(1, right.getLongCardinality());
    assertEquals(Long.MAX_VALUE, right.select(0));

    assertEquals(1, result.getLongCardinality());
    assertEquals(123, result.select(0));
  }

  @Test
  public void testToString_signed() {
    Roaring64NavigableMap map = new Roaring64NavigableMap(true);

    map.addLong(123);
    map.addLong(Long.MAX_VALUE);
    map.addLong(Long.MAX_VALUE + 1L);

    assertEquals("{-9223372036854775808,123,9223372036854775807}", map.toString());
  }

  @Test
  public void testToString_unsigned() {
    Roaring64NavigableMap map = new Roaring64NavigableMap(false);

    map.addLong(123);
    map.addLong(Long.MAX_VALUE);
    map.addLong(Long.MAX_VALUE + 1L);

    assertEquals("{123,9223372036854775807,9223372036854775808}", map.toString());
  }

  @Test
  public void testAddRange_SingleBucket_NotBuffer() {
    Roaring64NavigableMap map = newUnsignedHeap();

    map.addRange(5L, 12L);
    assertEquals(7L, map.getLongCardinality());

    assertEquals(5L, map.select(0));
    assertEquals(11L, map.select(6L));
  }

  @Test
  public void testAddRange_SingleBucket_Buffer() {
    Roaring64NavigableMap map = newSignedBuffered();

    map.addRange(5L, 12L);
    assertEquals(7L, map.getLongCardinality());

    assertEquals(5L, map.select(0));
    assertEquals(11L, map.select(6L));
  }

  // Edge case: the last high is excluded and should not lead to a new bitmap. However, it may be
  // seen only while trying to add for high=1
  @Test
  public void testAddRange_EndExcludingNextBitmapFirstLow() {
    Roaring64NavigableMap map = newDefaultCtor();

    long end = Util.toUnsignedLong(-1) + 1;

    map.addRange(end - 2, end);
    assertEquals(2, map.getLongCardinality());

    assertEquals(end - 2, map.select(0));
    assertEquals(end - 1, map.select(1));
  }

  @Test
  public void testAddRange_MultipleBuckets() {
    Roaring64NavigableMap map = newDefaultCtor();

    int enableTrim = 5;

    long from = RoaringIntPacking.pack(0, -1 - enableTrim);
    long to = from + 2 * enableTrim;
    map.addRange(from, to);
    int nbItems = (int) (to - from);
    assertEquals(nbItems, map.getLongCardinality());

    assertEquals(from, map.select(0));
    assertEquals(to - 1, map.select(nbItems - 1));
  }

  public static final long outOfRoaringBitmapRange = 2L * Integer.MAX_VALUE + 3L;

  // Check this range is not handled by RoaringBitmap
  @Test
  public void testCardinalityAboveIntegerMaxValue_RoaringBitmap() {
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          RoaringBitmap map = new RoaringBitmap();

          map.add(0L, outOfRoaringBitmapRange);
        });
  }

  @Test
  public void testCardinalityAboveIntegerMaxValue() {
    Roaring64NavigableMap map = newDefaultCtor();

    long outOfSingleRoaring = outOfRoaringBitmapRange - 3;

    // This should fill entirely one bitmap,and add one in the next bitmap
    map.addRange(0, outOfSingleRoaring);
    assertEquals(outOfSingleRoaring, map.getLongCardinality());

    assertEquals(outOfSingleRoaring, map.getLongCardinality());

    assertEquals(0, map.select(0));
    assertEquals(outOfSingleRoaring - 1, map.select(outOfSingleRoaring - 1));
  }

  @Test
  public void testRoaringBitmap_SelectAboveIntegerMaxValue() {
    RoaringBitmap map = new RoaringBitmap();

    long maxForRoaringBitmap = Util.toUnsignedLong(-1) + 1;
    map.add(0L, maxForRoaringBitmap);

    assertEquals(maxForRoaringBitmap, map.getLongCardinality());
    assertEquals(-1, map.select(-1));
  }

  @Test
  public void testRoaringBitmap_SelectAboveIntegerMaxValuePlusOne() {
    RoaringBitmap map = new RoaringBitmap();

    long maxForRoaringBitmap = Util.toUnsignedLong(-1) + 1;
    map.add(0L, maxForRoaringBitmap);

    assertEquals(maxForRoaringBitmap, map.getLongCardinality());
    assertEquals(-1, map.select(-1));
  }

  @Test
  public void testTrim() {
    Roaring64NavigableMap map = new Roaring64NavigableMap(true);

    // How many contiguous values do we have to set to enable .trim?
    int enableTrim = 100;

    long from = RoaringIntPacking.pack(0, -1 - enableTrim);
    long to = from + 2 * enableTrim;

    // Check we cover different buckets
    assertNotEquals(RoaringIntPacking.high(to), RoaringIntPacking.high(from));

    for (long i = from; i <= to; i++) {
      map.addLong(i);
    }

    map.trim();
  }

  @Test
  public void testAutoboxedIterator() {
    Roaring64NavigableMap map = newUnsignedHeap();

    map.addLong(123);
    map.addLong(234);

    Iterator<Long> it = map.iterator();

    assertTrue(it.hasNext());
    assertEquals(123L, it.next().longValue());
    assertTrue(it.hasNext());
    assertEquals(234, it.next().longValue());
    assertFalse(it.hasNext());
  }

  @Test
  public void testAutoboxedIterator_CanNotRemove() {
    assertThrows(
        UnsupportedOperationException.class,
        () -> {
          Roaring64NavigableMap map = newUnsignedHeap();

          map.addLong(123);
          map.addLong(234);

          Iterator<Long> it = map.iterator();

          assertTrue(it.hasNext());

          // Should throw a UnsupportedOperationException
          it.remove();
        });
  }

  @Test
  public void testSelect_NoCache_MultipleBuckets() {
    Roaring64NavigableMap map = newNoCache();

    map.addLong(123);
    map.addLong(Long.MAX_VALUE);

    assertEquals(123L, map.select(0));
    assertEquals(Long.MAX_VALUE, map.select(1));
  }

  @Test
  public void testSelect_Empty() {
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          Roaring64NavigableMap map = newUnsignedHeap();

          map.select(0);
        });
  }

  @Test
  public void testSelect_OutOfBounds_MatchCardinality() {
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          Roaring64NavigableMap map = newUnsignedHeap();

          map.addLong(123);

          map.select(1);
        });
  }

  @Test
  public void testSelect_OutOfBounds_OtherCardinality() {
    assertThrows(
        IllegalArgumentException.class,
        () -> {
          Roaring64NavigableMap map = newUnsignedHeap();

          map.addLong(123);

          map.select(2);
        });
  }

  @Test
  public void testRank_NoCache_MultipleBuckets() {
    Roaring64NavigableMap map = newNoCache();

    map.addLong(123);
    map.addLong(Long.MAX_VALUE);

    assertEquals(0, map.rankLong(0));
    assertEquals(1, map.rankLong(123));
    assertEquals(1, map.rankLong(Long.MAX_VALUE - 1));
    assertEquals(2, map.rankLong(Long.MAX_VALUE));
  }

  @Test
  public void testRank_NoCache_HighNotPresent() {
    Roaring64NavigableMap map = newNoCache();

    map.addLong(123);
    map.addLong(Long.MAX_VALUE);

    assertEquals(1, map.rankLong(Long.MAX_VALUE / 2L));
  }

  @Test
  public void testRunOptimize_NotBuffer() {
    Roaring64NavigableMap map = new Roaring64NavigableMap(true, new RoaringBitmapSupplier());

    map.addLong(123);
    map.addLong(234);

    map.runOptimize();
  }

  @Test
  public void testRunOptimize_Buffer() {
    Roaring64NavigableMap map = newSignedBuffered();

    map.addLong(123);
    map.addLong(234);

    map.runOptimize();
  }

  @Test
  public void testFlipBackward() {
    final Roaring64NavigableMap r = newUnsignedHeap();
    final long value = 1L;
    r.addLong(value);
    assertEquals(1, r.getLongCardinality());

    r.flip(1);
    assertEquals(0, r.getLongCardinality());
  }

  @Test
  public void testFlip_NotBuffer() {
    Roaring64NavigableMap map = newUnsignedHeap();

    map.addLong(0);
    map.flip(0);

    assertFalse(map.contains(0));

    checkCardinalities(map);
  }

  @Test
  public void testFlip_Buffer() {
    Roaring64NavigableMap map = newSignedBuffered();

    map.addLong(0);
    map.flip(0);

    assertFalse(map.contains(0));
  }

  // Ensure the ordering behavior with default constructors is the same between RoaringBitmap and
  // Roaring64NavigableMap. Typically ensures longs are managed as unsigned longs
  @Test
  public void testDefaultBehaviorLikeRoaring() {
    Roaring64NavigableMap longBitmap = newDefaultCtor();
    RoaringBitmap bitmap = new RoaringBitmap();

    longBitmap.addLong(-1);
    bitmap.add(-1);

    longBitmap.addLong(1);
    bitmap.add(1);

    int[] bitmapAsIntArray = bitmap.toArray();

    long[] longBitmapAsArray = longBitmap.toArray();

    // The array seems equivalent, but beware one represents unsigned integers while the others
    // holds unsigned longs: -1 have a different meaning
    assertArrayEquals(bitmapAsIntArray, Ints.toArray(Longs.asList(longBitmapAsArray)));
    assertArrayEquals(Longs.toArray(Ints.asList(bitmapAsIntArray)), longBitmapAsArray);

    long[] bitmapAsLongArray = new long[bitmapAsIntArray.length];
    for (int i = 0; i < bitmapAsIntArray.length; i++) {
      bitmapAsLongArray[i] = Util.toUnsignedLong(bitmapAsIntArray[i]);
    }
  }

  @Disabled(".add have a different meaning between Roaring64NavigableMap and RoaringBitmap")
  @Test
  public void testDefaultBehaviorLikeRoaring_MinusOneAsInt() {
    Roaring64NavigableMap longBitmap = newDefaultCtor();
    RoaringBitmap bitmap = new RoaringBitmap();

    longBitmap.addLong(-1);
    bitmap.add(-1);

    // Ok as -1 === -1
    assertEquals(bitmap.select(0), longBitmap.select(0));

    // But RoaringBitmap.select has to be interpreted as an unsigned integer: not as an unsigned
    // long
    assertEquals(Util.toUnsignedLong(bitmap.select(0)), longBitmap.select(0));
  }

  @Test
  public void testRandomAddRemove() {
    Random r = new Random(1234);

    // We need to max the considered range of longs, else each long would be in a different bucket
    long max = Integer.MAX_VALUE * 20L;

    long targetCardinality = 1000;

    Roaring64NavigableMap map = newSignedBuffered();

    // Add a lot of items
    while (map.getIntCardinality() < targetCardinality) {
      map.addLong(r.nextLong() % max);
    }

    // Remove them by chunks
    int chunks = 10;
    for (int j = 0; j < chunks; j++) {
      long chunksSize = targetCardinality / chunks;
      for (int i = 0; i < chunksSize; i++) {
        map.removeLong(map.select(r.nextInt(map.getIntCardinality())));
      }
      assertEquals(targetCardinality - chunksSize * (j + 1), map.getIntCardinality());
    }
    assertTrue(map.isEmpty());
  }

  @Test
  public void testLongSizeInBytes() {
    Roaring64NavigableMap map = newSignedBuffered();

    // Size when empty
    assertEquals(16, map.getLongSizeInBytes());

    // Add values so that the underlying Map holds multiple entries
    map.add(0);
    map.add(2L * Integer.MAX_VALUE);
    map.addRange(8L * Integer.MAX_VALUE, 8L * Integer.MAX_VALUE + 1024);

    assertEquals(3, map.getHighToBitmap().size());

    // Size with multiple entries
    assertEquals(228, map.getLongSizeInBytes());

    // Select does allocate some cache
    map.select(16);
    assertEquals(264, map.getLongSizeInBytes());
  }

  @Test
  public void testLazyOr() {
    Roaring64NavigableMap map1 =
        Roaring64NavigableMap.bitmapOf(1 << 16, 1 << 18, 1 << 19, 1L << 33);
    map1.naivelazyor(Roaring64NavigableMap.bitmapOf(4, 7, 8, 9));
    map1.naivelazyor(Roaring64NavigableMap.bitmapOf(1, 2, 3, 4, 5, 1 << 16, 1 << 17, 1 << 20));
    map1.repairAfterLazy();
    Roaring64NavigableMap map2 =
        Roaring64NavigableMap.bitmapOf(
            1, 2, 3, 4, 5, 7, 8, 9, 1 << 16, 1 << 17, 1 << 18, 1 << 19, 1 << 20, 1L << 33);
    assertEquals(map2, map1);
  }

  // https://github.com/RoaringBitmap/RoaringBitmap/issues/528
  @Test
  public void testAnd_ImplicitRoaringBitmap() {
    // Based on RoaringBitmap
    Roaring64NavigableMap x = new Roaring64NavigableMap();
    x.addRange(123, 124);
    Assertions.assertTrue(x.getHighToBitmap().values().iterator().next() instanceof RoaringBitmap);

    // Based on MutableRoaringBitmap
    Roaring64NavigableMap y = Roaring64NavigableMap.bitmapOf(4L, 123L);
    Assertions.assertTrue(y.getHighToBitmap().values().iterator().next() instanceof RoaringBitmap);

    {
      x.and(y);

      BitmapDataProvider singleBitmap = x.getHighToBitmap().values().iterator().next();
      Assertions.assertTrue(singleBitmap instanceof RoaringBitmap);
      assertArrayEquals(new long[] {123L}, x.toArray());
    }
  }

  @Test
  public void testAnd_Static_ImplicitRoaringBitmap() {
    // Based on RoaringBitmap
    Roaring64NavigableMap x = new Roaring64NavigableMap();
    x.addRange(123, 124);
    Assertions.assertTrue(x.getHighToBitmap().values().iterator().next() instanceof RoaringBitmap);

    // Based on MutableRoaringBitmap
    Roaring64NavigableMap y = Roaring64NavigableMap.bitmapOf(4L);
    Assertions.assertTrue(y.getHighToBitmap().values().iterator().next() instanceof RoaringBitmap);

    {
      Roaring64NavigableMap result = Roaring64NavigableMap.and(x, y);
      // A shared high with no common values is not stored.
      assertEquals(new Roaring64NavigableMap(), result);
      assertEquals(0, result.getHighToBitmap().size());
      assertThrows(NoSuchElementException.class, result::first);
      assertThrows(NoSuchElementException.class, result::last);
    }
  }

  @Test
  public void testAnd_MutableRoaringBitmap() {
    // Based on RoaringBitmap
    Roaring64NavigableMap x = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    x.addRange(0, 16);

    // Based on MutableRoaringBitmap
    Roaring64NavigableMap y = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    y.addRange(8, 32);

    Assertions.assertEquals(16L, x.getLongCardinality());
    x.and(y);
    Assertions.assertEquals(8L, x.getLongCardinality());
  }

  @Test
  public void testAnd_Static_MutableRoaringBitmap() {
    // Based on RoaringBitmap
    Roaring64NavigableMap x = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    x.addRange(0, 16);

    // Based on MutableRoaringBitmap
    Roaring64NavigableMap y = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    y.addRange(8, 32);

    Assertions.assertEquals(16L, x.getLongCardinality());
    Roaring64NavigableMap result = Roaring64NavigableMap.and(x, y);
    Assertions.assertEquals(8L, result.getLongCardinality());
  }

  @Test
  public void testAnd_IncompatibleImplementations() {
    // Based on RoaringBitmap
    Roaring64NavigableMap x = new Roaring64NavigableMap(new RoaringBitmapSupplier());
    x.addRange(0, 16);

    // Based on MutableRoaringBitmap
    Roaring64NavigableMap y = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    y.addRange(8, 32);

    Assertions.assertThrows(UnsupportedOperationException.class, () -> x.and(y));
  }

  @Test
  public void testAnd_Static_IncompatibleImplementations() {
    // Based on RoaringBitmap
    Roaring64NavigableMap x = new Roaring64NavigableMap(new RoaringBitmapSupplier());
    x.addRange(0, 16);

    // Based on MutableRoaringBitmap
    Roaring64NavigableMap y = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    y.addRange(8, 32);

    Assertions.assertThrows(
        UnsupportedOperationException.class, () -> Roaring64NavigableMap.and(x, y));
  }

  // MutableRoaringBitmapSupplier and MutableRoaringBitmap::new are different classes.
  // Flipping the only value off and back on must recreate a mutable bucket.
  @Test
  public void staticOrKeepsMutableBucketsWhenSupplierClassesDiffer() {
    Roaring64NavigableMap left = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    Roaring64NavigableMap right = new Roaring64NavigableMap(MutableRoaringBitmap::new);
    left.addLong(1L);
    right.addLong(1L);

    Roaring64NavigableMap union = Roaring64NavigableMap.or(left, right);
    union.flip(1L);
    union.flip(1L);

    assertTrue(union.getHighToBitmap().values().iterator().next() instanceof MutableRoaringBitmap);
    assertEquals(1L, Roaring64NavigableMap.andCardinality(union, left));
  }

  @Test
  public void staticAndKeepsMutableBucketsWhenSupplierClassesDiffer() {
    Roaring64NavigableMap left = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    Roaring64NavigableMap right = new Roaring64NavigableMap(MutableRoaringBitmap::new);
    left.addLong(1L);
    right.addLong(1L);

    Roaring64NavigableMap intersection = Roaring64NavigableMap.and(left, right);
    intersection.flip(1L);
    intersection.flip(1L);

    assertTrue(
        intersection.getHighToBitmap().values().iterator().next() instanceof MutableRoaringBitmap);
    assertEquals(1L, Roaring64NavigableMap.andCardinality(intersection, left));
  }

  // In-place or clones the mutable bucket into a default map. Flipping the value
  // off deletes that bucket; flipping it back on has to rebuild a mutable one.
  @Test
  public void flipRestoresMutableBucketImportedIntoEmptyMap() {
    Roaring64NavigableMap dest = new Roaring64NavigableMap();
    Roaring64NavigableMap src = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    src.addLong(7L);
    src.addLong(1L << 32);
    dest.or(src);
    dest.flip(7L);
    dest.flip(7L);

    assertEquals(2L, Roaring64NavigableMap.andCardinality(dest, src));
    for (BitmapDataProvider bitmap : dest.getHighToBitmap().values()) {
      assertTrue(bitmap instanceof MutableRoaringBitmap);
    }

    dest.clear();
    dest.addLong(7L);
    assertTrue(dest.getHighToBitmap().values().iterator().next() instanceof RoaringBitmap);
  }

  @Test
  public void flipRestoresMutableBucketImportedBesideRoaringHigh() {
    Roaring64NavigableMap dest = new Roaring64NavigableMap();
    dest.addLong(1L);
    Roaring64NavigableMap src = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    long imported = 1L << 32;
    long importedAgain = 1L << 40;
    src.addLong(imported);
    src.addLong(importedAgain);
    dest.or(src);
    dest.flip(imported);
    dest.flip(importedAgain);
    dest.flip(imported);
    dest.flip(importedAgain);

    assertEquals(2L, Roaring64NavigableMap.andCardinality(dest, src));
    assertTrue(dest.getHighToBitmap().get(0) instanceof RoaringBitmap);
    assertTrue(dest.getHighToBitmap().get(1) instanceof MutableRoaringBitmap);
    assertTrue(dest.getHighToBitmap().get(256) instanceof MutableRoaringBitmap);
    assertEquals(3L, dest.getLongCardinality());
  }

  @Test
  public void flipReusesTheEmptiedBucket() {
    Roaring64NavigableMap map = new Roaring64NavigableMap();
    map.addLong(7L);
    BitmapDataProvider bucket = map.getHighToBitmap().get(0);
    map.flip(7L);
    assertTrue(map.isEmpty());
    map.flip(7L);

    assertSame(bucket, map.getHighToBitmap().get(0));
    assertTrue(map.contains(7L));
    assertEquals(1L, map.getLongCardinality());
  }

  @Test
  public void onlyTheLastEmptiedBucketIsReused() {
    Roaring64NavigableMap map = new Roaring64NavigableMap();
    map.addLong(1L);
    map.addLong(1L << 32);
    BitmapDataProvider first = map.getHighToBitmap().get(0);
    BitmapDataProvider second = map.getHighToBitmap().get(1);
    map.removeLong(1L);
    map.removeLong(1L << 32);
    map.addLong(1L);

    assertSame(second, map.getHighToBitmap().get(0));
    assertNotSame(first, map.getHighToBitmap().get(0));
    assertEquals(1L, map.getLongCardinality());
  }

  @Test
  public void parkedBucketIsNotUsedForADifferentClass() {
    Roaring64NavigableMap map = new Roaring64NavigableMap();
    map.addLong(1L);
    Roaring64NavigableMap mutable = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    long imported = 1L << 32;
    mutable.addLong(imported);
    map.or(mutable);
    BitmapDataProvider importedBucket = map.getHighToBitmap().get(1);
    map.removeLong(imported);
    map.addLong(2L << 32);

    assertTrue(map.getHighToBitmap().get(2) instanceof RoaringBitmap);
    map.addLong(imported);
    assertSame(importedBucket, map.getHighToBitmap().get(1));
    assertTrue(map.contains(imported));

    map.clear();
    map.addLong(imported);
    assertNotSame(importedBucket, map.getHighToBitmap().get(1));
    assertTrue(map.getHighToBitmap().get(1) instanceof RoaringBitmap);
  }

  private static void assertSameAsFreshMap(
      BitmapDataProviderSupplier supplier, Roaring64NavigableMap actual, long... values) {
    Roaring64NavigableMap fresh = new Roaring64NavigableMap(supplier);
    for (long value : values) {
      fresh.addLong(value);
    }
    // Compare before any query, as a query may drop empty buckets
    assertEquals(fresh, actual);
    assertEquals(actual, fresh);
    assertEquals(fresh.hashCode(), actual.hashCode());
    if (supplier instanceof RoaringBitmapSupplier) {
      // clone always uses RoaringBitmap, which is never equal to a MutableRoaringBitmap
      assertEquals(actual, actual.clone());
    }
    if (values.length > 0) {
      assertEquals(values[0], actual.first());
      assertEquals(values[values.length - 1], actual.last());
    }
    assertEquals(values.length, actual.getLongCardinality());
    assertArrayEquals(values, actual.toArray());
  }

  @Test
  public void inPlaceOperationsDropEmptiedBuckets() {
    BitmapDataProviderSupplier[] suppliers = {
      new RoaringBitmapSupplier(), new MutableRoaringBitmapSupplier()
    };
    long low = 1L;
    long middle = 1L << 40;
    long high = 1L << 41;
    for (BitmapDataProviderSupplier supplier : suppliers) {
      for (long removed : new long[] {low, middle, high}) {
        long[] kept = {removed == low ? middle : low, removed == high ? middle : high};

        Roaring64NavigableMap removedMap = new Roaring64NavigableMap(supplier);
        removedMap.addLong(removed);
        // shares every bucket with the map, but not the removed value
        Roaring64NavigableMap keptMap = new Roaring64NavigableMap(supplier);
        keptMap.addLong(removed + 1);
        for (long value : kept) {
          keptMap.addLong(value);
        }

        for (int operation = 0; operation < 3; operation++) {
          Roaring64NavigableMap map = new Roaring64NavigableMap(supplier);
          map.add(low, middle, high);
          // the removed bucket is the latest one used by addLong
          map.addLong(removed);
          if (operation == 0) {
            map.xor(removedMap);
          } else if (operation == 1) {
            map.andNot(removedMap);
          } else {
            map.and(keptMap);
          }
          assertSameAsFreshMap(supplier, map, kept);

          map.addLong(removed);
          assertSameAsFreshMap(supplier, map, low, middle, high);
        }
      }
    }
  }

  @Test
  public void addAfterAndRemovedTheBucket() {
    Roaring64NavigableMap map = Roaring64NavigableMap.bitmapOf(1L, 1L << 40);
    map.and(Roaring64NavigableMap.bitmapOf(1L));
    map.addLong(1L << 40);
    assertSameAsFreshMap(new RoaringBitmapSupplier(), map, 1L, 1L << 40);
  }

  @Test
  public void emptiedMapEqualsNewMap() {
    Roaring64NavigableMap map = Roaring64NavigableMap.bitmapOf(1L, 1L << 40);
    map.xor(Roaring64NavigableMap.bitmapOf(1L, 1L << 40));
    assertTrue(map.isEmpty());
    assertSameAsFreshMap(new RoaringBitmapSupplier(), map);
  }

  @Test
  public void equalsAndHashCodeIgnoreEmptyBuckets() {
    Roaring64NavigableMap expected = Roaring64NavigableMap.bitmapOf(1L);
    Roaring64NavigableMap map = Roaring64NavigableMap.bitmapOf(1L);
    map.getHighToBitmap().put(5, new RoaringBitmap());
    assertEquals(expected, map);
    assertEquals(map, expected);
    assertEquals(expected.hashCode(), map.hashCode());

    map.getHighToBitmap().put(5, RoaringBitmap.bitmapOf(1));
    assertNotEquals(expected, map);
    assertNotEquals(map, expected);
  }

  @Test
  public void equalsEmptyAgainstLargeMap() {
    Roaring64NavigableMap empty = new Roaring64NavigableMap();
    Roaring64NavigableMap large = new Roaring64NavigableMap();
    for (int high = 0; high < 64; high++) {
      large.addLong(((long) high) << 32);
    }
    assertNotEquals(empty, large);
    assertNotEquals(large, empty);
    assertEquals(empty, new Roaring64NavigableMap());

    Roaring64NavigableMap signed = new Roaring64NavigableMap(true);
    signed.addLong(-1L);
    signed.addLong(1L);
    Roaring64NavigableMap unsigned = new Roaring64NavigableMap(false);
    unsigned.addLong(-1L);
    unsigned.addLong(1L);
    assertEquals(signed, unsigned);
    assertEquals(unsigned, signed);
    unsigned.getHighToBitmap().put(4, new RoaringBitmap());
    assertEquals(signed, unsigned);
    signed.getHighToBitmap().put(7, new RoaringBitmap());
    assertEquals(signed, unsigned);
  }

  @Test
  public void signedOrKeepsValuesAfterNegativeBucketIsRemoved() {
    long neg = -1L;
    long pos = 1L << 32;
    BitmapDataProviderSupplier[] suppliers = {
      new RoaringBitmapSupplier(), new MutableRoaringBitmapSupplier()
    };
    for (BitmapDataProviderSupplier supplier : suppliers) {
      Roaring64NavigableMap left = new Roaring64NavigableMap(true, supplier);
      left.addLong(neg);
      left.addLong(pos);
      left.addLong(pos + 1);
      Roaring64NavigableMap right = new Roaring64NavigableMap(true, supplier);
      right.addLong(neg);
      right.addLong(pos + 2);
      Roaring64NavigableMap dropNeg = new Roaring64NavigableMap(true, supplier);
      dropNeg.addLong(neg);
      right.andNot(dropNeg);

      assertContainsAll(Roaring64NavigableMap.or(left, right), neg, pos, pos + 1, pos + 2);
      assertContainsAll(Roaring64NavigableMap.or(right, left), neg, pos, pos + 1, pos + 2);
      assertEquals(3, left.getLongCardinality());
      assertEquals(1, right.getLongCardinality());

      Roaring64NavigableMap leftAnd = new Roaring64NavigableMap(true, supplier);
      leftAnd.addLong(neg);
      leftAnd.addLong(pos);
      Roaring64NavigableMap rightAnd = new Roaring64NavigableMap(true, supplier);
      rightAnd.addLong(neg);
      rightAnd.addLong(pos);
      rightAnd.xor(dropNeg);
      assertEquals(1, Roaring64NavigableMap.andCardinality(leftAnd, rightAnd));
      assertEquals(1, Roaring64NavigableMap.andCardinality(rightAnd, leftAnd));
      assertEquals(2, leftAnd.getLongCardinality());
      assertTrue(leftAnd.contains(neg));
    }
  }

  @Test
  public void mixedOrderOrAndCardinality() {
    long neg = -1L;
    long pos = 1L << 32;
    BitmapDataProviderSupplier[] suppliers = {
      new RoaringBitmapSupplier(), new MutableRoaringBitmapSupplier()
    };
    for (BitmapDataProviderSupplier supplier : suppliers) {
      Roaring64NavigableMap signed = new Roaring64NavigableMap(true, supplier);
      signed.addLong(neg);
      signed.addLong(pos);
      Roaring64NavigableMap unsigned = new Roaring64NavigableMap(false, supplier);
      unsigned.addLong(neg);
      unsigned.addLong(pos + 3);

      assertContainsAll(Roaring64NavigableMap.or(signed, unsigned), neg, pos, pos + 3);
      assertContainsAll(Roaring64NavigableMap.or(unsigned, signed), neg, pos, pos + 3);
      assertEquals(1, Roaring64NavigableMap.andCardinality(signed, unsigned));
      assertEquals(1, Roaring64NavigableMap.andCardinality(unsigned, signed));
      assertEquals(2, signed.getLongCardinality());
      assertEquals(2, unsigned.getLongCardinality());
    }
  }

  @Test
  public void staticAndNotDoesNotAliasLeft() {
    BitmapDataProviderSupplier[] suppliers = {
      new RoaringBitmapSupplier(), new MutableRoaringBitmapSupplier()
    };
    for (BitmapDataProviderSupplier supplier : suppliers) {
      Roaring64NavigableMap left = new Roaring64NavigableMap(supplier);
      left.addLong(1L);
      left.addLong(1L << 40);
      Roaring64NavigableMap right = new Roaring64NavigableMap(supplier);
      right.addLong(1L << 40);
      Roaring64NavigableMap diff = Roaring64NavigableMap.andNot(left, right);
      diff.removeLong(1L);
      diff.addLong(99);
      assertTrue(left.contains(1L));
      assertTrue(left.contains(1L << 40));
      assertEquals(2, left.getLongCardinality());
      assertFalse(left.contains(99));
      assertFalse(diff.contains(1L << 40));

      Roaring64NavigableMap emptiedRight = new Roaring64NavigableMap(supplier);
      emptiedRight.addLong(1L << 40);
      emptiedRight.xor(right);
      assertTrue(emptiedRight.isEmpty());
      Roaring64NavigableMap copied = Roaring64NavigableMap.andNot(left, emptiedRight);
      copied.removeLong(1L);
      copied.addLong(7L);
      assertTrue(left.contains(1L));
      assertEquals(2, left.getLongCardinality());
      assertFalse(left.contains(7L));
    }
  }

  @Test
  public void staticOrSkipsEmptyBuckets() {
    Roaring64NavigableMap withEmpty = Roaring64NavigableMap.bitmapOf(1L);
    withEmpty.getHighToBitmap().put(5, new RoaringBitmap());
    Roaring64NavigableMap union =
        Roaring64NavigableMap.or(withEmpty, Roaring64NavigableMap.bitmapOf(1L << 40));
    assertEquals(Roaring64NavigableMap.bitmapOf(1L, 1L << 40), union);
    // The empty high is not part of the union
    assertEquals(2, union.getHighToBitmap().size());
    assertEquals(1, withEmpty.getLongCardinality());
  }

  @Test
  public void orOfEmptyIntersectionKeepsHashCode() {
    Roaring64NavigableMap inter =
        Roaring64NavigableMap.and(
            Roaring64NavigableMap.bitmapOf(1L), Roaring64NavigableMap.bitmapOf(2L));
    Roaring64NavigableMap fresh = new Roaring64NavigableMap();
    fresh.or(inter);
    assertEquals(inter, fresh);
    assertEquals(inter.hashCode(), fresh.hashCode());
    assertEquals(new Roaring64NavigableMap().hashCode(), fresh.hashCode());

    Roaring64NavigableMap lazy = new Roaring64NavigableMap();
    lazy.naivelazyor(inter);
    lazy.repairAfterLazy();
    assertEquals(inter.hashCode(), lazy.hashCode());
  }

  @Test
  public void andCardinalityAboveSignedInt() {
    Roaring64NavigableMap map = new Roaring64NavigableMap();
    map.addRange(0, 1L << 31);
    assertEquals(1L << 31, Roaring64NavigableMap.andCardinality(map, map));

    Roaring64NavigableMap full = new Roaring64NavigableMap();
    full.addRange(0, 1L << 32);
    assertEquals(1L << 32, Roaring64NavigableMap.andCardinality(full, full));

    Roaring64NavigableMap mutable = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    mutable.addRange(0, 1L << 31);
    assertEquals(1L << 31, Roaring64NavigableMap.andCardinality(mutable, mutable));
  }

  @Test
  public void andCardinalitySameOrderAndSkewed() {
    Roaring64NavigableMap left = new Roaring64NavigableMap();
    Roaring64NavigableMap right = new Roaring64NavigableMap();
    for (int high = 0; high < 32; high++) {
      left.addLong(((long) high) << 32);
      right.addLong((((long) high) << 32) | (high & 1));
    }
    left.addLong(5L);
    right.addLong(5L);
    assertEquals(17L, Roaring64NavigableMap.andCardinality(left, right));
    assertEquals(17L, Roaring64NavigableMap.andCardinality(right, left));
    left.getHighToBitmap().put(100, new RoaringBitmap());
    assertEquals(17L, Roaring64NavigableMap.andCardinality(left, right));

    Roaring64NavigableMap wide = new Roaring64NavigableMap();
    for (int high = 0; high < 80; high++) {
      wide.addLong(((long) high) << 32);
    }
    wide.addLong(5L);
    Roaring64NavigableMap one = Roaring64NavigableMap.bitmapOf(5L);
    assertEquals(1L, Roaring64NavigableMap.andCardinality(one, wide));
    assertEquals(1L, Roaring64NavigableMap.andCardinality(wide, one));

    Roaring64NavigableMap signed = new Roaring64NavigableMap(true);
    signed.addLong(-1L);
    signed.addLong(5L);
    Roaring64NavigableMap unsigned = new Roaring64NavigableMap(false);
    unsigned.addLong(-1L);
    unsigned.addLong(9L);
    for (int high = 0; high < 8; high++) {
      unsigned.addLong(((long) high) << 32);
    }
    assertEquals(1L, Roaring64NavigableMap.andCardinality(signed, unsigned));
    assertEquals(1L, Roaring64NavigableMap.andCardinality(unsigned, signed));
  }

  @Test
  public void staticOrDoesNotAliasInputs() {
    BitmapDataProviderSupplier[] suppliers = {
      new RoaringBitmapSupplier(), new MutableRoaringBitmapSupplier()
    };
    for (BitmapDataProviderSupplier supplier : suppliers) {
      Roaring64NavigableMap left = new Roaring64NavigableMap(supplier);
      left.addLong(1L);
      left.addLong(1L << 32);
      Roaring64NavigableMap right = new Roaring64NavigableMap(supplier);
      right.addLong((1L << 32) | 1L);
      right.addLong(2L << 32);
      Roaring64NavigableMap union = Roaring64NavigableMap.or(left, right);
      assertContainsAll(union, 1L, 1L << 32, (1L << 32) | 1L, 2L << 32);
      union.addLong(99L);
      union.removeLong(1L);
      assertTrue(left.contains(1L));
      assertTrue(left.contains(1L << 32));
      assertFalse(left.contains(99L));
      assertEquals(2L, left.getLongCardinality());
      assertTrue(right.contains((1L << 32) | 1L));
      assertTrue(right.contains(2L << 32));
      assertFalse(right.contains(99L));
      assertEquals(4L, union.getLongCardinality());
    }
  }

  @Test
  public void staticOrKeepsMutableSupplier() {
    Roaring64NavigableMap left = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    left.addLong(1L);
    Roaring64NavigableMap right = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    right.addLong(1L << 40);
    Roaring64NavigableMap union = Roaring64NavigableMap.or(left, right);
    union.flip(1L);
    assertFalse(union.contains(1L));
    assertEquals(1, union.getHighToBitmap().size());
    union.addLong(1L);
    assertEquals(1L, Roaring64NavigableMap.andCardinality(union, left));
    assertEquals(1L, Roaring64NavigableMap.andCardinality(union, right));
    assertTrue(union.contains(1L));
    assertTrue(union.contains(1L << 40));
    assertEquals(2L, union.getLongCardinality());
  }

  @Test
  public void staticAndKeepsMutableSupplier() {
    Roaring64NavigableMap left = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    left.addLong(1L);
    left.addLong(2L);
    Roaring64NavigableMap right = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    right.addLong(1L);
    Roaring64NavigableMap inter = Roaring64NavigableMap.and(left, right);
    inter.flip(1L);
    inter.addLong(1L);
    assertEquals(1L, Roaring64NavigableMap.andCardinality(inter, left));
    assertTrue(inter.contains(1L));
    assertFalse(inter.contains(2L));
  }

  @Test
  public void staticAndDropsEmptyBuckets() {
    Roaring64NavigableMap left = Roaring64NavigableMap.bitmapOf(1L, 1L << 32);
    Roaring64NavigableMap right = Roaring64NavigableMap.bitmapOf(2L, (1L << 32) | 3L);
    Roaring64NavigableMap inter = Roaring64NavigableMap.and(left, right);
    assertTrue(inter.isEmpty());
    assertEquals(0, inter.getHighToBitmap().size());
    assertThrows(NoSuchElementException.class, inter::first);
    assertThrows(NoSuchElementException.class, inter::last);

    right.addLong(1L);
    Roaring64NavigableMap partial = Roaring64NavigableMap.and(left, right);
    assertEquals(Roaring64NavigableMap.bitmapOf(1L), partial);
    assertEquals(1, partial.getHighToBitmap().size());
    assertEquals(1L, partial.first());
    assertEquals(1L, partial.last());
  }

  @Test
  public void staticAndNotKeepsMutableSupplier() {
    Roaring64NavigableMap left = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    left.addLong(1L);
    left.addLong(1L << 40);
    Roaring64NavigableMap right = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    right.addLong(1L);
    Roaring64NavigableMap diff = Roaring64NavigableMap.andNot(left, right);
    diff.addLong(1L);
    assertEquals(2, diff.getLongCardinality());
    Roaring64NavigableMap again = Roaring64NavigableMap.and(diff, left);
    assertTrue(again.contains(1L));
    assertTrue(again.contains(1L << 40));
  }

  @Test
  public void flipRemovesEmptiedBucket() {
    BitmapDataProviderSupplier[] suppliers = {
      new RoaringBitmapSupplier(), new MutableRoaringBitmapSupplier()
    };
    for (BitmapDataProviderSupplier supplier : suppliers) {
      Roaring64NavigableMap map = new Roaring64NavigableMap(supplier);
      map.addLong(1L);
      map.flip(1L);
      assertTrue(map.isEmpty());
      assertEquals(new Roaring64NavigableMap(supplier), map);
      assertThrows(NoSuchElementException.class, map::first);
      assertThrows(NoSuchElementException.class, map::last);

      map.addLong(1L);
      map.addLong(1L << 40);
      map.flip(1L);
      assertFalse(map.contains(1L));
      assertTrue(map.contains(1L << 40));
      assertEquals(1, map.getHighToBitmap().size());
      assertEquals(1L << 40, map.first());
      assertEquals(1L << 40, map.last());
    }
  }

  @Test
  public void firstAndLastSkipEmptyExtremeBuckets() {
    long value = 1L << 32;
    Roaring64NavigableMap unsigned = Roaring64NavigableMap.bitmapOf(value);
    unsigned.getHighToBitmap().put(0, new RoaringBitmap());
    unsigned.getHighToBitmap().put(-1, new RoaringBitmap());
    assertEquals(value, unsigned.first());
    assertEquals(value, unsigned.last());

    Roaring64NavigableMap signed = new Roaring64NavigableMap(true);
    signed.addLong(1L);
    signed.getHighToBitmap().put(-1, new RoaringBitmap());
    assertEquals(1L, signed.first());
    assertEquals(1L, signed.last());
  }

  @Test
  public void xorToggleRestoresCancelledBuckets() {
    BitmapDataProviderSupplier[] suppliers = {
      new RoaringBitmapSupplier(), new MutableRoaringBitmapSupplier()
    };
    for (BitmapDataProviderSupplier supplier : suppliers) {
      Roaring64NavigableMap map = new Roaring64NavigableMap(supplier);
      Roaring64NavigableMap mask = new Roaring64NavigableMap(supplier);
      for (int i = 0; i < 32; i++) {
        long value = ((long) i) << 32;
        map.addLong(value);
        mask.addLong(value);
      }
      map.xor(mask);
      assertEquals(new Roaring64NavigableMap(supplier), map);
      map.xor(mask);
      assertEquals(32, map.getLongCardinality());
      for (int i = 0; i < 32; i++) {
        assertTrue(map.contains(((long) i) << 32));
      }
      assertEquals(32, mask.getLongCardinality());

      Roaring64NavigableMap dense = new Roaring64NavigableMap(supplier);
      Roaring64NavigableMap denseMask = new Roaring64NavigableMap(supplier);
      for (int i = 0; i < 5000; i++) {
        dense.addLong(i);
        denseMask.addLong(i);
      }
      dense.xor(denseMask);
      assertEquals(new Roaring64NavigableMap(supplier), dense);
      dense.xor(denseMask);
      assertEquals(5000, dense.getLongCardinality());
      assertEquals(5000, denseMask.getLongCardinality());
      assertEquals(0, dense.select(0));
      assertEquals(4999, dense.select(4999));
    }
  }

  private static void assertContainsAll(Roaring64NavigableMap map, long... values) {
    assertEquals(values.length, map.getLongCardinality());
    for (long value : values) {
      assertTrue(map.contains(value));
    }
  }

  @Test
  public void testAndNot_ImplicitRoaringBitmap() {
    // Based on RoaringBitmap
    Roaring64NavigableMap x = new Roaring64NavigableMap();
    x.addRange(8, 16);

    // Based on MutableRoaringBitmap
    Roaring64NavigableMap y = new Roaring64NavigableMap();
    y.addRange(12, 32);

    {
      x.andNot(y);

      BitmapDataProvider singleBitmap = x.getHighToBitmap().values().iterator().next();
      Assertions.assertTrue(singleBitmap instanceof RoaringBitmap);
      Assertions.assertEquals(4L, singleBitmap.getLongCardinality());
      Assertions.assertEquals(8L, singleBitmap.select(0));
      Assertions.assertEquals(11L, singleBitmap.select(3));
    }
  }

  @Test
  public void testAndNot_Static_ImplicitRoaringBitmap() {
    // Based on RoaringBitmap
    Roaring64NavigableMap x = new Roaring64NavigableMap();
    x.addRange(8, 16);

    // Based on MutableRoaringBitmap
    Roaring64NavigableMap y = new Roaring64NavigableMap();
    y.addRange(12, 32);

    {
      Roaring64NavigableMap result = Roaring64NavigableMap.andNot(x, y);

      BitmapDataProvider singleBitmap = result.getHighToBitmap().values().iterator().next();
      Assertions.assertTrue(singleBitmap instanceof RoaringBitmap);
      Assertions.assertEquals(4L, singleBitmap.getLongCardinality());
      Assertions.assertEquals(8L, singleBitmap.select(0));
      Assertions.assertEquals(11L, singleBitmap.select(3));
    }
  }

  @Test
  public void testOr_ImplicitRoaringBitmap() {
    // Based on RoaringBitmap
    Roaring64NavigableMap x = new Roaring64NavigableMap();
    x.addRange(123, 124);

    // Based on MutableRoaringBitmap
    Roaring64NavigableMap y = Roaring64NavigableMap.bitmapOf(4L);

    {
      x.or(y);

      BitmapDataProvider singleBitmap = x.getHighToBitmap().values().iterator().next();
      Assertions.assertTrue(singleBitmap instanceof RoaringBitmap);
      Assertions.assertEquals(2L, singleBitmap.getLongCardinality());
    }
  }

  @Test
  public void testNaivelazyor_ImplicitRoaringBitmap() {
    // Based on RoaringBitmap
    Roaring64NavigableMap x = new Roaring64NavigableMap();
    x.addRange(123, 124);

    // Based on MutableRoaringBitmap
    Roaring64NavigableMap y = Roaring64NavigableMap.bitmapOf(4L);

    {
      x.naivelazyor(y);
      x.repairAfterLazy();

      BitmapDataProvider singleBitmap = x.getHighToBitmap().values().iterator().next();
      Assertions.assertTrue(singleBitmap instanceof RoaringBitmap);
      Assertions.assertEquals(2L, singleBitmap.getLongCardinality());
    }
  }

  private void checkConsistencyWithResource(String resourceName, Roaring64NavigableMap bitmap)
      throws IOException {
    byte[] reference = ByteStreams.toByteArray(TestAdversarialInputs.openInputstream(resourceName));

    Assertions.assertEquals(reference.length, bitmap.serializedSizeInBytes());

    ByteArrayOutputStream baos = new ByteArrayOutputStream();
    bitmap.serialize(new DataOutputStream(baos));
    Assertions.assertArrayEquals(reference, baos.toByteArray());
  }

  @Test
  public void testSerialization_empty() throws IOException, ClassNotFoundException {
    // This example binary comes from
    // https://github.com/RoaringBitmap/CRoaring/tree/master/tests/testdata
    String resourceName = "/testdata/64mapempty.bin";
    InputStream inputStream = TestAdversarialInputs.openInputstream(resourceName);

    Roaring64NavigableMap bitmap = new Roaring64NavigableMap();

    Roaring64NavigableMap.SERIALIZATION_MODE = Roaring64NavigableMap.SERIALIZATION_MODE_PORTABLE;
    bitmap.deserialize(new DataInputStream(inputStream));

    // https://github.com/RoaringBitmap/CRoaring/blob/master/tests/cpp_unit_util.cpp#L20
    Assertions.assertEquals(0, bitmap.getLongCardinality());
    Assertions.assertEquals(0, bitmap.getHighToBitmap().size());

    checkConsistencyWithResource(resourceName, bitmap);
  }

  @Test
  public void testSerialization_64map32bitvals() throws IOException, ClassNotFoundException {
    // This example binary comes from
    // https://github.com/RoaringBitmap/CRoaring/tree/master/tests/testdata
    String resourceName = "/testdata/64map32bitvals.bin";
    InputStream inputStream = TestAdversarialInputs.openInputstream(resourceName);

    Roaring64NavigableMap bitmap = new Roaring64NavigableMap();

    Roaring64NavigableMap.SERIALIZATION_MODE = Roaring64NavigableMap.SERIALIZATION_MODE_PORTABLE;
    bitmap.deserialize(new DataInputStream(inputStream));

    // https://github.com/RoaringBitmap/CRoaring/blob/master/tests/cpp_unit_util.cpp#L27
    Assertions.assertEquals(10, bitmap.getLongCardinality());
    Assertions.assertEquals(1, bitmap.getHighToBitmap().size());
    Assertions.assertEquals(0, bitmap.select(0));
    Assertions.assertEquals(9, bitmap.select(9));

    checkConsistencyWithResource(resourceName, bitmap);
  }

  @Test
  public void testAllKindOfNodeTypesSerDeser() throws Exception {
    Set<Long> source = getSourceForAllKindsOfNodeTypes();

    Roaring64NavigableMap map = new Roaring64NavigableMap();
    for (long x : source) {
      map.addLong(x);
    }

    LongIterator longIterator = map.getLongIterator();
    int i = 0;
    while (longIterator.hasNext()) {
      long actual = longIterator.next();
      Assertions.assertTrue(source.contains(actual));
      i++;
    }
    Assertions.assertEquals(source.size(), i);
    // test all kind of nodes' serialization/deserialization
    long sizeL = map.serializedSizeInBytes();
    if (sizeL > Integer.MAX_VALUE) {
      return;
    }

    int sizeInt = (int) sizeL;
    long select2 = map.select(2);
    ByteArrayOutputStream byteArrayOutputStream = new ByteArrayOutputStream(sizeInt);
    DataOutputStream dataOutputStream = new DataOutputStream(byteArrayOutputStream);
    map.serialize(dataOutputStream);
    ByteArrayInputStream byteArrayInputStream =
        new ByteArrayInputStream(byteArrayOutputStream.toByteArray());
    DataInputStream dataInputStream = new DataInputStream(byteArrayInputStream);
    Roaring64NavigableMap deserStreamOne = new Roaring64NavigableMap();
    deserStreamOne.deserialize(dataInputStream);
    Assertions.assertEquals(select2, deserStreamOne.select(2));
  }

  @Test
  public void testSerialization_spreadvals() throws IOException, ClassNotFoundException {
    // This example binary comes from
    // https://github.com/RoaringBitmap/CRoaring/tree/master/tests/testdata
    String resourceName = "/testdata/64mapspreadvals.bin";
    InputStream inputStream = TestAdversarialInputs.openInputstream(resourceName);

    Roaring64NavigableMap bitmap = new Roaring64NavigableMap();

    Roaring64NavigableMap.SERIALIZATION_MODE = Roaring64NavigableMap.SERIALIZATION_MODE_PORTABLE;
    bitmap.deserialize(new DataInputStream(inputStream));

    // https://github.com/RoaringBitmap/CRoaring/blob/master/tests/cpp_unit_util.cpp#L36
    Assertions.assertEquals(100, bitmap.getLongCardinality());
    Assertions.assertEquals(10, bitmap.getHighToBitmap().size());
    Assertions.assertEquals(0, bitmap.select(0));
    Assertions.assertEquals(9, bitmap.select(9));
    Assertions.assertEquals((9L << 32) + 0L, bitmap.select(90));
    Assertions.assertEquals((9L << 32) + 1L, bitmap.select(91));
    Assertions.assertEquals((9L << 32) + 9L, bitmap.select(99));

    checkConsistencyWithResource(resourceName, bitmap);
  }

  @Test
  public void testSerialization_highvals() throws IOException, ClassNotFoundException {
    // This example binary comes from
    // https://github.com/RoaringBitmap/CRoaring/tree/master/tests/testdata
    String resourceName = "/testdata/64maphighvals.bin";
    InputStream inputStream = TestAdversarialInputs.openInputstream(resourceName);

    Roaring64NavigableMap bitmap = new Roaring64NavigableMap();

    Roaring64NavigableMap.SERIALIZATION_MODE = Roaring64NavigableMap.SERIALIZATION_MODE_PORTABLE;
    bitmap.deserialize(new DataInputStream(inputStream));

    // https://github.com/RoaringBitmap/CRoaring/blob/master/tests/cpp_unit_util.cpp#L46
    long maxInt = Util.toUnsignedLong(-1);
    Assertions.assertEquals(121, bitmap.getLongCardinality());
    Assertions.assertEquals(11, bitmap.getHighToBitmap().size());
    Assertions.assertEquals(((maxInt - 10L) << 32) + (maxInt - 10), bitmap.select(0));
    Assertions.assertEquals(((maxInt - 10L) << 32) + (maxInt - 0), bitmap.select(10));
    Assertions.assertEquals(((maxInt - 0L) << 32) + (maxInt - 10), bitmap.select(110));
    Assertions.assertEquals(((maxInt - 0L) << 32) + (maxInt - 9), bitmap.select(111));
    Assertions.assertEquals(((maxInt - 0L) << 32) + (maxInt - 0), bitmap.select(120));

    checkConsistencyWithResource(resourceName, bitmap);
  }

  @Test
  public void testAddExtremes() {
    // Based on RoaringBitmap
    Roaring64NavigableMap x = newDefaultCtor();
    x.addLong(0L);
    x.addLong(Long.MAX_VALUE);
    x.addLong(-1L);

    Assertions.assertEquals(3L, x.getLongCardinality());
    Assertions.assertArrayEquals(new long[] {0, Long.MAX_VALUE, -1L}, x.toArray());
  }

  @Test
  public void testAddExtremes_signed() {
    Roaring64NavigableMap x = newSignedBuffered();
    x.addLong(0L);
    x.addLong(Long.MAX_VALUE);
    x.addLong(-1L);

    Assertions.assertEquals(3L, x.getLongCardinality());
    Assertions.assertArrayEquals(new long[] {-1L, 0, Long.MAX_VALUE}, x.toArray());
  }

  @Test
  public void testRangeExtremeEnd() {
    Roaring64NavigableMap x = newDefaultCtor();
    x.addRange(-3L, -1L);

    Assertions.assertEquals(2L, x.getLongCardinality());
    Assertions.assertArrayEquals(new long[] {-3L, -2L}, x.toArray());
  }

  @Test
  public void testRangeExtremeEnd_signed() {
    Roaring64NavigableMap x = newSignedBuffered();
    x.addRange(-3L, -1L);

    Assertions.assertEquals(2L, x.getLongCardinality());
    Assertions.assertArrayEquals(new long[] {-3L, -2L}, x.toArray());
  }

  @Test
  public void testRangeAroundIntegerMax() {
    Roaring64NavigableMap x = newDefaultCtor();
    x.addRange(Integer.MAX_VALUE - 1L, Integer.MAX_VALUE + 3L);

    Assertions.assertEquals(4L, x.getLongCardinality());
    Assertions.assertEquals(1L, x.getHighToBitmap().size());
    Assertions.assertArrayEquals(
        new long[] {
          Integer.MAX_VALUE - 1L, Integer.MAX_VALUE, Integer.MAX_VALUE + 1L, Integer.MAX_VALUE + 2L
        },
        x.toArray());
  }

  @Test
  public void testRangeAround2TimesIntegerMax() {
    Roaring64NavigableMap x = newDefaultCtor();
    long rangeStart = 2L * Integer.MAX_VALUE;
    x.addRange(rangeStart, rangeStart + 4L);

    Assertions.assertEquals(4L, x.getLongCardinality());
    Assertions.assertEquals(2L, x.getHighToBitmap().size());
    Assertions.assertArrayEquals(
        new long[] {rangeStart, rangeStart + 1L, rangeStart + 2L, rangeStart + 3L}, x.toArray());
  }

  @Test
  public void testRangeAroundLongMax() {
    Roaring64NavigableMap x = newDefaultCtor();
    x.addRange(Long.MAX_VALUE - 1L, Long.MAX_VALUE + 3L);

    Assertions.assertEquals(4L, x.getLongCardinality());
    Assertions.assertArrayEquals(
        new long[] {Long.MAX_VALUE - 1L, Long.MAX_VALUE, Long.MIN_VALUE, Long.MIN_VALUE + 1L},
        x.toArray());
  }

  @Test()
  public void testRangeAroundLongMax_signed() {
    Roaring64NavigableMap x = newSignedBuffered();

    Assertions.assertThrows(
        IllegalArgumentException.class,
        () -> {
          x.addRange(Long.MAX_VALUE - 1L, Long.MAX_VALUE + 3L);
        });
  }

  @Test
  public void testEmptyFirst() {
    assertThrows(NoSuchElementException.class, () -> newDefaultCtor().first());
  }

  @Test
  public void testEmptyLast() {
    assertThrows(NoSuchElementException.class, () -> newDefaultCtor().last());
  }

  @Test
  public void testFirstLast_32b() {
    Roaring64NavigableMap rb = newDefaultCtor();

    rb.add(2);
    rb.add(4);
    rb.add(8);
    assertEquals(2, rb.first());
    assertEquals(8, rb.last());
  }

  @Test
  public void testFirstLast_64b() {
    Roaring64NavigableMap rb = newDefaultCtor();

    rb.add(-128);
    rb.add(-64);
    rb.add(-32);
    assertEquals(-128, rb.first());
    assertEquals(-32, rb.last());
  }

  @Test
  public void testFirstLast_32_64b() {
    Roaring64NavigableMap rb = newDefaultCtor();

    rb.add(2);
    rb.add(4);
    rb.add(8);
    rb.add(-128);
    rb.add(-64);
    rb.add(-32);
    assertEquals(2, rb.first());
    assertEquals(-32, rb.last());
  }

  // https://github.com/RoaringBitmap/RoaringBitmap/issues/828
  @Test
  public void testOr_negativeInt_sortedHighs_signedLongsTrue() {
    Roaring64NavigableMap a = newDefaultCtor();
    a.add(-1L); // upper 32 bits = 0xFFFFFFFF (-1 as signed int)

    Roaring64NavigableMap b = newDefaultCtor();
    b.add(0L); // upper 32 bits = 0x00000000
    b.add(1L);

    Roaring64NavigableMap dst = newDefaultCtor();
    dst.or(a);
    dst.or(b);

    Assertions.assertEquals(dst.getLongCardinality(), 3);
  }

  private static byte[] serializeToBytes(Roaring64NavigableMap bitmap, int serializationMode)
      throws IOException {
    int previousMode = Roaring64NavigableMap.SERIALIZATION_MODE;
    Roaring64NavigableMap.SERIALIZATION_MODE = serializationMode;
    try {
      ByteArrayOutputStream output = new ByteArrayOutputStream();
      bitmap.serialize(new DataOutputStream(output));
      return output.toByteArray();
    } finally {
      Roaring64NavigableMap.SERIALIZATION_MODE = previousMode;
    }
  }

  private static Roaring64NavigableMap deserializeFromBytes(
      byte[] bytes, int serializationMode, BitmapDataProviderSupplier supplier) throws IOException {
    int previousMode = Roaring64NavigableMap.SERIALIZATION_MODE;
    Roaring64NavigableMap.SERIALIZATION_MODE = serializationMode;
    try {
      Roaring64NavigableMap bitmap = new Roaring64NavigableMap(supplier);
      bitmap.deserialize(new DataInputStream(new ByteArrayInputStream(bytes)));
      return bitmap;
    } finally {
      Roaring64NavigableMap.SERIALIZATION_MODE = previousMode;
    }
  }

  @Test
  public void validateAcceptsWellFormedBitmaps() throws IOException {
    assertTrue(new Roaring64NavigableMap().validate());
    BitmapDataProviderSupplier[] suppliers = {
      new RoaringBitmapSupplier(), new MutableRoaringBitmapSupplier()
    };
    int[] modes = {
      Roaring64NavigableMap.SERIALIZATION_MODE_LEGACY,
      Roaring64NavigableMap.SERIALIZATION_MODE_PORTABLE
    };
    for (BitmapDataProviderSupplier supplier : suppliers) {
      Roaring64NavigableMap bitmap = new Roaring64NavigableMap(supplier);
      bitmap.addRange(0L, 100L); // a run container
      for (long i = 0; i < 100; i++) {
        bitmap.addLong((1L << 32) + 3 * i); // an array container
      }
      for (long i = 0; i < 5_000; i++) {
        bitmap.addLong((1L << 40) + 2 * i); // a bitmap container
      }
      bitmap.runOptimize();
      assertTrue(bitmap.validate());
      for (int mode : modes) {
        byte[] bytes = serializeToBytes(bitmap, mode);
        assertTrue(deserializeFromBytes(bytes, mode, supplier).validate());
      }
    }
  }

  @Test
  public void validateRejectsRunPastTheEndOfTheContainer() throws IOException {
    BitmapDataProviderSupplier[] suppliers = {
      new RoaringBitmapSupplier(), new MutableRoaringBitmapSupplier()
    };
    int[] modes = {
      Roaring64NavigableMap.SERIALIZATION_MODE_LEGACY,
      Roaring64NavigableMap.SERIALIZATION_MODE_PORTABLE
    };
    for (BitmapDataProviderSupplier supplier : suppliers) {
      Roaring64NavigableMap bitmap = new Roaring64NavigableMap(supplier);
      bitmap.addRange(65_000L, 65_536L); // one run container
      bitmap.runOptimize();
      for (int mode : modes) {
        byte[] bytes = serializeToBytes(bitmap, mode);
        int runLength = bytes.length - 2; // the run length minus one ends the stream
        ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).putChar(runLength, (char) 535);
        assertTrue(deserializeFromBytes(bytes, mode, supplier).validate()); // ends at 65,535
        ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).putChar(runLength, (char) 536);
        assertFalse(deserializeFromBytes(bytes, mode, supplier).validate()); // ends at 65,536
      }
    }
  }

  // Portable 64-bit stream: little-endian bucket count, then for each bucket a little-endian
  // 32-bit key followed by a 32-bit portable RoaringBitmap.
  private static byte[] portableBuckets(long count, int[] keys, RoaringBitmap[] buckets)
      throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    DataOutputStream out = new DataOutputStream(bytes);
    out.writeLong(Long.reverseBytes(count));
    for (int i = 0; i < keys.length; i++) {
      out.writeInt(Integer.reverseBytes(keys[i]));
      buckets[i].serialize(out);
    }
    out.flush();
    return bytes.toByteArray();
  }

  private static byte[] portableBuckets(int[] keys, RoaringBitmap[] buckets) throws IOException {
    return portableBuckets(keys.length, keys, buckets);
  }

  private static Roaring64NavigableMap readPortable(
      byte[] bytes, BitmapDataProviderSupplier supplier) throws IOException {
    Roaring64NavigableMap map = new Roaring64NavigableMap(supplier);
    map.deserializePortable(new DataInputStream(new ByteArrayInputStream(bytes)));
    return map;
  }

  private static final BitmapDataProviderSupplier[] PORTABLE_SUPPLIERS = {
    new RoaringBitmapSupplier(), new MutableRoaringBitmapSupplier()
  };

  @Test
  public void testDeserializePortableRejectsDuplicateBucketKeys() throws IOException {
    // a duplicate key used to replace the first bucket, silently losing {1}
    byte[] bytes =
        portableBuckets(
            new int[] {7, 7},
            new RoaringBitmap[] {RoaringBitmap.bitmapOf(1), RoaringBitmap.bitmapOf(2)});
    for (BitmapDataProviderSupplier supplier : PORTABLE_SUPPLIERS) {
      assertThrows(IOException.class, () -> readPortable(bytes, supplier));
    }
  }

  @Test
  public void testDeserializePortableRejectsDecreasingBucketKeys() throws IOException {
    RoaringBitmap one = RoaringBitmap.bitmapOf(1);
    // keys compare as unsigned 32-bit integers: 0xFFFFFFFF is the largest key
    int[][] rejected = {{1, 0}, {-1, 0}, {-1, 0x7FFFFFFF}, {0x80000000, 0x7FFFFFFF}};
    for (int[] keys : rejected) {
      byte[] bytes = portableBuckets(keys, new RoaringBitmap[] {one, one});
      for (BitmapDataProviderSupplier supplier : PORTABLE_SUPPLIERS) {
        assertThrows(IOException.class, () -> readPortable(bytes, supplier));
      }
    }
    byte[] increasing =
        portableBuckets(
            new int[] {0, 0x7FFFFFFF, 0x80000000, -1}, new RoaringBitmap[] {one, one, one, one});
    for (BitmapDataProviderSupplier supplier : PORTABLE_SUPPLIERS) {
      Roaring64NavigableMap map = readPortable(increasing, supplier);
      assertArrayEquals(
          new long[] {
            1L, (0x7FFFFFFFL << 32) | 1, (0x80000000L << 32) | 1, (0xFFFFFFFFL << 32) | 1
          },
          map.toArray());
    }
  }

  @Test
  public void testDeserializePortableRejectsInvalidBucketCount() throws IOException {
    for (long count : new long[] {-1L, Long.MIN_VALUE, 0x100000000L}) {
      byte[] bytes = portableBuckets(count, new int[0], new RoaringBitmap[0]);
      for (BitmapDataProviderSupplier supplier : PORTABLE_SUPPLIERS) {
        assertThrows(IOException.class, () -> readPortable(bytes, supplier));
      }
    }
  }

  @Test
  public void testDeserializePortableDropsEmptyBuckets() throws IOException {
    byte[] bytes =
        portableBuckets(
            new int[] {0, 1, 2},
            new RoaringBitmap[] {
              new RoaringBitmap(), RoaringBitmap.bitmapOf(5), new RoaringBitmap()
            });
    byte[] expected =
        portableBuckets(new int[] {1}, new RoaringBitmap[] {RoaringBitmap.bitmapOf(5)});
    for (BitmapDataProviderSupplier supplier : PORTABLE_SUPPLIERS) {
      Roaring64NavigableMap map = readPortable(bytes, supplier);
      // serialize first: computing the cardinality used to prune empty buckets as a side effect
      ByteArrayOutputStream out = new ByteArrayOutputStream();
      map.serializePortable(new DataOutputStream(out));
      // the empty buckets are not written back
      assertArrayEquals(expected, out.toByteArray());
      assertEquals(1, map.getLongCardinality());
      assertTrue(map.contains((1L << 32) | 5));
    }
  }

  @Test
  public void testFailedDeserializePortableLeavesTheBitmapUnchanged() throws IOException {
    byte[] valid =
        portableBuckets(
            new int[] {0, 3},
            new RoaringBitmap[] {RoaringBitmap.bitmapOf(1), RoaringBitmap.bitmapOf(2)});
    byte[][] malformed = {
      Arrays.copyOf(valid, valid.length - 1),
      portableBuckets(
          new int[] {3, 3},
          new RoaringBitmap[] {RoaringBitmap.bitmapOf(1), RoaringBitmap.bitmapOf(2)})
    };
    for (BitmapDataProviderSupplier supplier : PORTABLE_SUPPLIERS) {
      for (byte[] bytes : malformed) {
        Roaring64NavigableMap map = new Roaring64NavigableMap(supplier);
        map.addLong(42L);
        map.addLong(Long.MIN_VALUE);
        assertThrows(
            IOException.class,
            () -> map.deserializePortable(new DataInputStream(new ByteArrayInputStream(bytes))));
        assertArrayEquals(new long[] {42L, Long.MIN_VALUE}, map.toArray());
        assertEquals(2, map.getLongCardinality());
        assertEquals(Long.MIN_VALUE, map.select(1));
      }
    }
  }

  @Test
  public void deserializePortableForgetsTheClassOfARemovedImport() throws IOException {
    Roaring64NavigableMap map = new Roaring64NavigableMap();
    map.addLong(0L);
    Roaring64NavigableMap mutable = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    long removed = 1L << 32;
    mutable.addLong(removed);
    map.or(mutable);
    map.removeLong(removed);

    byte[] bytes = portableBuckets(new int[] {2}, new RoaringBitmap[] {RoaringBitmap.bitmapOf(4)});
    map.deserializePortable(new DataInputStream(new ByteArrayInputStream(bytes)));

    long restored = removed | 3L;
    map.addLong(restored);
    Roaring64NavigableMap probe = new Roaring64NavigableMap();
    probe.addLong(restored);
    assertEquals(1L, Roaring64NavigableMap.andCardinality(map, probe));
    assertTrue(map.contains((2L << 32) | 4L));
    assertFalse(map.contains(0L));
  }

  @Test
  public void deserializePortableRestoresTheConstructorSupplier() throws IOException {
    Roaring64NavigableMap map = new Roaring64NavigableMap();
    Roaring64NavigableMap mutable = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    mutable.addLong(1L << 32);
    map.or(mutable);

    byte[] bytes = portableBuckets(new int[] {4}, new RoaringBitmap[] {RoaringBitmap.bitmapOf(9)});
    map.deserializePortable(new DataInputStream(new ByteArrayInputStream(bytes)));

    long added = 6L << 32;
    map.addLong(added);
    Roaring64NavigableMap probe = new Roaring64NavigableMap();
    probe.addLong((4L << 32) | 9L);
    probe.addLong(added);
    assertEquals(2L, Roaring64NavigableMap.andCardinality(map, probe));
  }

  @Test
  public void failedDeserializePortableKeepsARemovedBitmapClass() throws IOException {
    Roaring64NavigableMap map = new Roaring64NavigableMap();
    map.addLong(0L);
    Roaring64NavigableMap mutable = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    long removed = (1L << 32) | 3L;
    mutable.addLong(removed);
    map.or(mutable);
    map.removeLong(removed);

    byte[] truncated = new byte[] {1, 2, 3};
    assertThrows(
        IOException.class,
        () -> map.deserializePortable(new DataInputStream(new ByteArrayInputStream(truncated))));

    map.addLong(removed);
    Roaring64NavigableMap probe = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    probe.addLong(removed);
    assertEquals(1L, Roaring64NavigableMap.andCardinality(map, probe));
    assertTrue(map.contains(0L));
  }

  @Test
  public void andCardinalityMixedNonNegativeAndPrefix() {
    Roaring64NavigableMap signed = new Roaring64NavigableMap(true);
    Roaring64NavigableMap unsigned = new Roaring64NavigableMap(false);
    for (int high = 0; high < 8; high++) {
      signed.addLong(((long) high) << 32);
      unsigned.addLong((((long) high) << 32) | 1L);
    }
    signed.addLong(5L);
    unsigned.addLong(5L);
    assertEquals(1L, Roaring64NavigableMap.andCardinality(signed, unsigned));
    assertEquals(1L, Roaring64NavigableMap.andCardinality(unsigned, signed));

    Roaring64NavigableMap wide = new Roaring64NavigableMap();
    for (int high = 0; high < 200; high++) {
      wide.addLong(((long) high) << 32);
    }
    Roaring64NavigableMap prefix = new Roaring64NavigableMap();
    prefix.addLong(0L);
    prefix.addLong(1L << 32);
    prefix.addLong(2L << 32);
    assertEquals(3L, Roaring64NavigableMap.andCardinality(prefix, wide));
    assertEquals(3L, Roaring64NavigableMap.andCardinality(wide, prefix));

    Roaring64NavigableMap gap = new Roaring64NavigableMap();
    gap.addLong(0L);
    gap.addLong(((long) 150) << 32);
    assertEquals(2L, Roaring64NavigableMap.andCardinality(gap, wide));
    assertEquals(2L, Roaring64NavigableMap.andCardinality(wide, gap));

    Roaring64NavigableMap negatives = new Roaring64NavigableMap(true);
    negatives.addLong(-2L);
    negatives.addLong(-1L);
    Roaring64NavigableMap unsignedNegatives = new Roaring64NavigableMap(false);
    unsignedNegatives.addLong(-2L);
    unsignedNegatives.addLong(-3L);
    assertEquals(1L, Roaring64NavigableMap.andCardinality(negatives, unsignedNegatives));
  }

  @Test
  public void equalsOrdinaryMapsRejectExtraHigh() {
    Roaring64NavigableMap left = new Roaring64NavigableMap();
    Roaring64NavigableMap right = new Roaring64NavigableMap();
    for (int high = 0; high < 32; high++) {
      left.addLong(((long) high) << 32);
      right.addLong(((long) high) << 32);
    }
    assertEquals(left, right);
    right.addLong(((long) 32) << 32);
    assertNotEquals(left, right);
    assertNotEquals(right, left);
  }

  @Test
  public void orWithEmptyDefaultMapKeepsTheMutableSupplier() {
    Roaring64NavigableMap empty = new Roaring64NavigableMap();
    Roaring64NavigableMap mutable = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    long value = (3L << 32) | 1L;
    mutable.addLong(value);
    for (Roaring64NavigableMap union :
        new Roaring64NavigableMap[] {
          Roaring64NavigableMap.or(empty, mutable), Roaring64NavigableMap.or(mutable, empty)
        }) {
      assertEquals(1L, union.getLongCardinality());
      union.flip(value);
      assertEquals(0L, union.getLongCardinality());
      union.flip(value);
      assertEquals(1L, Roaring64NavigableMap.andCardinality(union, mutable));
      assertTrue(union.contains(value));
    }
  }

  @Test
  public void andRemovesAnInteriorHighWithoutAdoptingItsSuccessor() {
    Roaring64NavigableMap map = new Roaring64NavigableMap();
    map.addLong(0L);
    map.addLong(1L << 32);
    Roaring64NavigableMap mutable = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    mutable.addLong(2L << 32);
    map.or(mutable);

    Roaring64NavigableMap mask = new Roaring64NavigableMap();
    mask.addLong(0L);
    Roaring64NavigableMap maskHigh = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    maskHigh.addLong(2L << 32);
    mask.or(maskHigh);
    map.and(mask);

    long restored = (1L << 32) | 3L;
    map.addLong(restored);
    Roaring64NavigableMap probe = new Roaring64NavigableMap();
    probe.addLong(restored);
    assertEquals(1L, Roaring64NavigableMap.andCardinality(map, probe));
    assertTrue(map.contains(0L));
    assertTrue(map.contains(2L << 32));
    assertTrue(map.contains(restored));
  }

  @Test
  public void flipRestoresTheNativeHighAfterTheSupplierIsAdopted() {
    Roaring64NavigableMap map = new Roaring64NavigableMap();
    long nativeValue = 0L;
    map.addLong(nativeValue);
    Roaring64NavigableMap mutable = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    long imported = 1L << 32;
    mutable.addLong(imported);
    map.or(mutable);

    map.flip(nativeValue);
    map.flip(nativeValue);

    Roaring64NavigableMap original = new Roaring64NavigableMap();
    original.addLong(nativeValue);
    assertEquals(1L, Roaring64NavigableMap.andCardinality(map, original));
    assertEquals(1L, Roaring64NavigableMap.andCardinality(map, mutable));
    assertTrue(map.contains(nativeValue));
    assertTrue(map.contains(imported));
  }

  // Removing an earlier native high, then the last one, adopts the imported class.
  // The earlier high has to come back as the class it had, and a new high uses the import.
  @Test
  public void earlierNativeHighKeepsItsClassAfterTheSupplierIsAdopted() {
    BitmapDataProviderSupplier[] suppliers = {
      new RoaringBitmapSupplier(), new MutableRoaringBitmapSupplier()
    };
    for (BitmapDataProviderSupplier supplier : suppliers) {
      BitmapDataProviderSupplier other =
          supplier instanceof RoaringBitmapSupplier
              ? new MutableRoaringBitmapSupplier()
              : new RoaringBitmapSupplier();
      Roaring64NavigableMap map = new Roaring64NavigableMap(supplier);
      long earlier = 0L;
      long lastNative = 1L << 32;
      map.addLong(earlier);
      map.addLong(lastNative);
      Roaring64NavigableMap imported = new Roaring64NavigableMap(other);
      long importedValue = 2L << 32;
      imported.addLong(importedValue);
      map.or(imported);

      map.removeLong(earlier);
      map.removeLong(lastNative);
      map.addLong(earlier);

      Roaring64NavigableMap probe = new Roaring64NavigableMap(supplier);
      probe.addLong(earlier);
      assertEquals(1L, Roaring64NavigableMap.andCardinality(map, probe));
      assertEquals(1L, Roaring64NavigableMap.andCardinality(map, imported));

      long added = 3L << 32;
      map.addLong(added);
      Class<? extends BitmapDataProvider> importedClass =
          imported.getHighToBitmap().get(2).getClass();
      Class<? extends BitmapDataProvider> nativeClass = probe.getHighToBitmap().get(0).getClass();
      assertEquals(nativeClass, map.getHighToBitmap().get(0).getClass());
      assertEquals(importedClass, map.getHighToBitmap().get(2).getClass());
      assertEquals(importedClass, map.getHighToBitmap().get(3).getClass());
    }
  }

  // The mutable high sorts first. Adopting it before the default high arrives
  // makes a later add mutable, and intersection with a default map throws.
  @Test
  public void staticOrKeepsTheDefaultSupplierWhenClassesDiffer() {
    Roaring64NavigableMap roaring = new Roaring64NavigableMap();
    long roaringValue = 1L << 32;
    roaring.addLong(roaringValue);
    Roaring64NavigableMap mutable = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    long mutableValue = 0L;
    mutable.addLong(mutableValue);

    Roaring64NavigableMap union = Roaring64NavigableMap.or(mutable, roaring);
    long added = 2L << 32;
    union.addLong(added);

    assertEquals(MutableRoaringBitmap.class, union.getHighToBitmap().get(0).getClass());
    assertEquals(RoaringBitmap.class, union.getHighToBitmap().get(1).getClass());
    assertEquals(RoaringBitmap.class, union.getHighToBitmap().get(2).getClass());
    Roaring64NavigableMap probe = new Roaring64NavigableMap();
    probe.addLong(added);
    assertEquals(1L, Roaring64NavigableMap.andCardinality(union, probe));
  }

  // One lambda class captures the buffer flag. Equal classes are not the same bitmap.
  @Test
  public void staticOrKeepsTheDefaultSupplierWhenAFactoryCapturesItsBitmap() {
    Roaring64NavigableMap mutable = new Roaring64NavigableMap(bufferOrHeap(true));
    Roaring64NavigableMap roaring = new Roaring64NavigableMap(bufferOrHeap(false));
    mutable.addLong(0L);
    roaring.addLong(1L << 32);

    Roaring64NavigableMap union = Roaring64NavigableMap.or(mutable, roaring);
    long added = 2L << 32;
    union.addLong(added);

    assertEquals(MutableRoaringBitmap.class, union.getHighToBitmap().get(0).getClass());
    assertEquals(RoaringBitmap.class, union.getHighToBitmap().get(1).getClass());
    assertEquals(RoaringBitmap.class, union.getHighToBitmap().get(2).getClass());
    Roaring64NavigableMap probe = new Roaring64NavigableMap();
    probe.addLong(added);
    assertEquals(1L, Roaring64NavigableMap.andCardinality(union, probe));
  }

  @Test
  public void staticOrKeepsACapturedSupplierWhenBothMapsStoreItsBitmap() {
    Roaring64NavigableMap left = new Roaring64NavigableMap(bufferOrHeap(true));
    Roaring64NavigableMap right = new Roaring64NavigableMap(bufferOrHeap(true));
    left.addLong(0L);
    right.addLong(1L << 32);

    Roaring64NavigableMap union = Roaring64NavigableMap.or(left, right);
    long added = 2L << 32;
    union.addLong(added);

    assertEquals(MutableRoaringBitmap.class, union.getHighToBitmap().get(2).getClass());
    Roaring64NavigableMap probe = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    probe.addLong(added);
    assertEquals(1L, Roaring64NavigableMap.andCardinality(union, probe));
  }

  // The roaring high is cancelled before the mask inserts another roaring high.
  // The mutable bucket must not become the supplier for that insert.
  @Test
  public void xorDoesNotAdoptFromAPartialMask() {
    Roaring64NavigableMap dest = new Roaring64NavigableMap();
    dest.addLong(1L);
    Roaring64NavigableMap imported = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    long importedValue = 1L << 32;
    imported.addLong(importedValue);
    dest.or(imported);

    Roaring64NavigableMap mask = new Roaring64NavigableMap();
    mask.addLong(1L);
    long inserted = 2L << 32;
    mask.addLong(inserted);
    dest.xor(mask);

    long added = 3L << 32;
    dest.addLong(added);

    assertFalse(dest.contains(1L));
    assertTrue(dest.contains(importedValue));
    assertTrue(dest.contains(inserted));
    assertEquals(MutableRoaringBitmap.class, dest.getHighToBitmap().get(1).getClass());
    assertEquals(RoaringBitmap.class, dest.getHighToBitmap().get(2).getClass());
    assertEquals(RoaringBitmap.class, dest.getHighToBitmap().get(3).getClass());
    Roaring64NavigableMap probe = new Roaring64NavigableMap();
    probe.addLong(added);
    assertEquals(1L, Roaring64NavigableMap.andCardinality(dest, probe));
  }

  @Test
  public void xorAdoptsWhenTheMaskLeavesOneImportedClass() {
    Roaring64NavigableMap dest = new Roaring64NavigableMap();
    dest.addLong(1L);
    Roaring64NavigableMap imported = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    imported.addLong(1L << 32);
    dest.or(imported);

    Roaring64NavigableMap mask = new Roaring64NavigableMap();
    mask.addLong(1L);
    dest.xor(mask);

    long added = 3L << 32;
    dest.addLong(added);
    assertEquals(MutableRoaringBitmap.class, dest.getHighToBitmap().get(1).getClass());
    assertEquals(MutableRoaringBitmap.class, dest.getHighToBitmap().get(3).getClass());
    Roaring64NavigableMap probe = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    probe.addLong(added);
    assertEquals(1L, Roaring64NavigableMap.andCardinality(dest, probe));
  }

  @Test
  public void xorThatClearsAMixedMapKeepsTheOriginalSupplier() {
    Roaring64NavigableMap dest = new Roaring64NavigableMap();
    dest.addLong(1L);
    Roaring64NavigableMap imported = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    long importedValue = 1L << 32;
    imported.addLong(importedValue);
    dest.or(imported);

    Roaring64NavigableMap mask = new Roaring64NavigableMap();
    mask.addLong(1L);
    mask.or(imported);
    dest.xor(mask);
    assertTrue(dest.isEmpty());

    long added = 3L << 32;
    dest.addLong(added);
    assertEquals(RoaringBitmap.class, dest.getHighToBitmap().get(3).getClass());
    dest.addLong(importedValue);
    assertEquals(MutableRoaringBitmap.class, dest.getHighToBitmap().get(1).getClass());
  }

  @Test
  public void mixedSurvivingBucketsKeepTheCurrentSupplier() {
    for (int order = 0; order < 2; order++) {
      long mutableValue = order == 0 ? 1L << 32 : 2L << 32;
      long rankedValue = order == 0 ? 2L << 32 : 1L << 32;
      Roaring64NavigableMap dest = new Roaring64NavigableMap();
      dest.addLong(1L);
      Roaring64NavigableMap mutable = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
      mutable.addLong(mutableValue);
      dest.or(mutable);
      Roaring64NavigableMap ranked = new Roaring64NavigableMap(FastRankRoaringBitmap::new);
      ranked.addLong(rankedValue);
      dest.or(ranked);

      dest.removeLong(1L);
      long added = 3L << 32;
      dest.addLong(added);

      assertEquals(
          MutableRoaringBitmap.class, dest.getHighToBitmap().get(high(mutableValue)).getClass());
      assertTrue(dest.getHighToBitmap().get(high(rankedValue)) instanceof FastRankRoaringBitmap);
      assertEquals(RoaringBitmap.class, dest.getHighToBitmap().get(high(added)).getClass());
      Roaring64NavigableMap probe = new Roaring64NavigableMap();
      probe.addLong(added);
      assertEquals(1L, Roaring64NavigableMap.andCardinality(dest, probe));
    }
  }

  private static int high(long value) {
    return (int) (value >>> 32);
  }

  private static BitmapDataProviderSupplier bufferOrHeap(boolean buffer) {
    return () -> buffer ? new MutableRoaringBitmap() : new RoaringBitmap();
  }

  @Test
  public void andNotRestoresACancelledDefaultHigh() {
    Roaring64NavigableMap left = new Roaring64NavigableMap();
    long cancelled = 0L;
    long kept = 1L << 32;
    left.addLong(cancelled);
    Roaring64NavigableMap mutable = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    mutable.addLong(kept);
    left.or(mutable);

    Roaring64NavigableMap mask = new Roaring64NavigableMap();
    mask.addLong(cancelled);
    Roaring64NavigableMap diff = Roaring64NavigableMap.andNot(left, mask);
    diff.addLong(cancelled);

    assertEquals(RoaringBitmap.class, diff.getHighToBitmap().get(0).getClass());
    assertEquals(MutableRoaringBitmap.class, diff.getHighToBitmap().get(1).getClass());
    Roaring64NavigableMap probe = new Roaring64NavigableMap();
    probe.addLong(cancelled);
    assertEquals(1L, Roaring64NavigableMap.andCardinality(diff, probe));
    assertEquals(2L, Roaring64NavigableMap.andCardinality(diff, left));
  }

  @Test
  public void andKeepsTheDefaultSupplierWhenOnlyAMutableHighSurvives() {
    Roaring64NavigableMap left = new Roaring64NavigableMap();
    left.addLong(0L);
    Roaring64NavigableMap leftMutable =
        new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    long shared = 1L << 32;
    leftMutable.addLong(shared);
    left.or(leftMutable);

    Roaring64NavigableMap right = new Roaring64NavigableMap();
    right.addLong(1L);
    Roaring64NavigableMap rightMutable =
        new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    rightMutable.addLong(shared);
    right.or(rightMutable);

    Roaring64NavigableMap intersection = Roaring64NavigableMap.and(left, right);
    intersection.addLong(0L);

    assertEquals(RoaringBitmap.class, intersection.getHighToBitmap().get(0).getClass());
    assertEquals(MutableRoaringBitmap.class, intersection.getHighToBitmap().get(1).getClass());
    Roaring64NavigableMap probe = new Roaring64NavigableMap();
    probe.addLong(0L);
    assertEquals(1L, Roaring64NavigableMap.andCardinality(intersection, probe));
  }

  @Test
  public void inPlaceImportOfOnlyMutableBucketsAdoptsThatClass() {
    long added = 1L << 32;
    Roaring64NavigableMap byOr = new Roaring64NavigableMap();
    Roaring64NavigableMap byXor = new Roaring64NavigableMap();
    Roaring64NavigableMap byLazy = new Roaring64NavigableMap();
    Roaring64NavigableMap mutable = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    mutable.addLong(0L);
    byOr.or(mutable);
    byXor.xor(mutable);
    byLazy.naivelazyor(mutable);
    for (Roaring64NavigableMap map : new Roaring64NavigableMap[] {byOr, byXor, byLazy}) {
      map.addLong(added);
      assertEquals(MutableRoaringBitmap.class, map.getHighToBitmap().get(1).getClass());
      Roaring64NavigableMap probe = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
      probe.addLong(added);
      assertEquals(1L, Roaring64NavigableMap.andCardinality(map, probe));
    }
  }

  // Legacy is still the default. An empty high must not stay in the tree:
  // addLong would fill it without counting it, and one import would adopt.
  @Test
  public void legacyEmptyBucketDoesNotAdoptOnTheNextImport() throws IOException {
    RoaringBitmap value = new RoaringBitmap();
    value.add(5);
    ByteArrayOutputStream raw = new ByteArrayOutputStream();
    DataOutputStream out = new DataOutputStream(raw);
    out.writeBoolean(false);
    out.writeInt(2);
    out.writeInt(0);
    new RoaringBitmap().serialize(out);
    out.writeInt(1);
    value.serialize(out);
    out.flush();

    int previous = Roaring64NavigableMap.SERIALIZATION_MODE;
    Roaring64NavigableMap.SERIALIZATION_MODE = Roaring64NavigableMap.SERIALIZATION_MODE_LEGACY;
    try {
      Roaring64NavigableMap map = new Roaring64NavigableMap();
      map.deserialize(new DataInputStream(new ByteArrayInputStream(raw.toByteArray())));
      assertFalse(map.getHighToBitmap().containsKey(0));
      assertTrue(map.contains((1L << 32) | 5L));

      map.addLong(0L);
      Roaring64NavigableMap mutable =
          new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
      mutable.addLong(2L << 32);
      map.or(mutable);
      long added = 3L << 32;
      map.addLong(added);

      assertEquals(RoaringBitmap.class, map.getHighToBitmap().get(0).getClass());
      assertEquals(RoaringBitmap.class, map.getHighToBitmap().get(3).getClass());
      Roaring64NavigableMap probe = new Roaring64NavigableMap();
      probe.addLong(added);
      assertEquals(1L, Roaring64NavigableMap.andCardinality(map, probe));
    } finally {
      Roaring64NavigableMap.SERIALIZATION_MODE = previous;
    }
  }

  @Test
  public void sizeInBytesCountsRemovedBitmapClasses() {
    Roaring64NavigableMap map = new Roaring64NavigableMap();
    map.addLong(0L);
    Roaring64NavigableMap mutable = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    mutable.addLong(1L << 32);
    mutable.addLong(2L << 32);
    map.or(mutable);
    map.removeLong(1L << 32);
    map.removeLong(2L << 32);

    Roaring64NavigableMap liveOnly = new Roaring64NavigableMap();
    liveOnly.addLong(0L);
    // Two remembered highs: header, a 16-slot table, and 48 bytes per high.
    long remembered = 48L + 16L + 4L * 16 + 48L * 2;
    // The last emptied bucket stays parked. Its bytes are the bitmap, not the tree node.
    MutableRoaringBitmap emptied = new MutableRoaringBitmap();
    emptied.add(0);
    emptied.remove(0);
    assertEquals(
        liveOnly.getLongSizeInBytes() + remembered + emptied.getLongSizeInBytes(),
        map.getLongSizeInBytes());
  }

  @Test
  public void andCardinalitySkipsALongPrefixOfTheSmallerMap() {
    Roaring64NavigableMap small = new Roaring64NavigableMap();
    Roaring64NavigableMap large = new Roaring64NavigableMap();
    for (int i = 0; i < 80; i++) {
      small.addLong(((long) i) << 32);
    }
    long match = 1000L << 32;
    small.addLong(match | 7L);
    for (int i = 200; i < 5000; i++) {
      large.addLong(((long) i) << 32);
    }
    large.addLong(match | 7L);
    large.addLong(match | 8L);
    assertEquals(1L, Roaring64NavigableMap.andCardinality(small, large));
    assertEquals(1L, Roaring64NavigableMap.andCardinality(large, small));
  }

  @Test
  public void andCardinalityResumesAfterAShortGap() {
    Roaring64NavigableMap small = new Roaring64NavigableMap();
    Roaring64NavigableMap large = new Roaring64NavigableMap();
    for (int high = 64; high < 74; high++) {
      small.addLong(((long) high) << 32 | 1L);
    }
    for (int high = 400; high < 410; high++) {
      small.addLong(((long) high) << 32 | 1L);
    }
    for (int high = 0; high < 1500; high++) {
      large.addLong(((long) high) << 32 | 1L);
    }
    assertEquals(20L, Roaring64NavigableMap.andCardinality(small, large));
    assertEquals(20L, Roaring64NavigableMap.andCardinality(large, small));
  }

  @Test
  public void andCardinalitySkipsWideGapsInTheLargerMap() {
    Roaring64NavigableMap small = new Roaring64NavigableMap();
    Roaring64NavigableMap large = new Roaring64NavigableMap();
    int[] highs = {0, 200, 500, 900};
    for (int high : highs) {
      small.addLong(((long) high) << 32 | 3L);
    }
    for (int high = 0; high < 1000; high++) {
      large.addLong(((long) high) << 32 | 1L);
      if (high == 0 || high == 200 || high == 500 || high == 900) {
        large.addLong(((long) high) << 32 | 3L);
      }
    }
    assertEquals(4L, Roaring64NavigableMap.andCardinality(small, large));
    assertEquals(4L, Roaring64NavigableMap.andCardinality(large, small));
  }

  @Test
  public void orMergesASharedPrefixWhenOneMapHasATrailingNegative() {
    Roaring64NavigableMap signed = new Roaring64NavigableMap(true);
    Roaring64NavigableMap unsigned = new Roaring64NavigableMap(false);
    for (int i = 0; i < 64; i++) {
      long value = ((long) i) << 32 | 3L;
      signed.addLong(value);
      unsigned.addLong(value);
    }
    unsigned.addLong(-1L);
    signed.addLong(1L << 40);

    Roaring64NavigableMap union = Roaring64NavigableMap.or(signed, unsigned);
    Roaring64NavigableMap expected = new Roaring64NavigableMap(false);
    expected.or(signed);
    expected.or(unsigned);
    assertEquals(expected, union);
    assertEquals(expected.getLongCardinality(), union.getLongCardinality());

    Roaring64NavigableMap swapped = Roaring64NavigableMap.or(unsigned, signed);
    assertEquals(expected, swapped);
  }

  @Test
  public void orMergesBothSignsWhenSignednessDiffers() {
    Roaring64NavigableMap signed = new Roaring64NavigableMap(true);
    Roaring64NavigableMap unsigned = new Roaring64NavigableMap(false);
    signed.addLong(-5L);
    signed.addLong(-1L);
    signed.addLong(((long) Integer.MIN_VALUE) << 32);
    signed.addLong(1L);
    signed.addLong(1L << 32);
    unsigned.addLong(-5L);
    unsigned.addLong(-2L);
    unsigned.addLong(4L);
    unsigned.addLong(1L << 33);
    unsigned.getHighToBitmap().put(9, new RoaringBitmap());

    Roaring64NavigableMap union = Roaring64NavigableMap.or(signed, unsigned);
    Roaring64NavigableMap expected = new Roaring64NavigableMap(false);
    expected.or(signed);
    expected.or(unsigned);
    assertEquals(expected, union);
    assertFalse(union.getHighToBitmap().containsKey(9));
    assertEquals(union, Roaring64NavigableMap.or(unsigned, signed));
  }

  @Test
  public void orOfOppositeSignsMatchesInPlaceOr() {
    Roaring64NavigableMap signed = new Roaring64NavigableMap(true);
    signed.addLong(-5L);
    signed.addLong(-1L);
    Roaring64NavigableMap unsigned = new Roaring64NavigableMap(false);
    unsigned.addLong(1L);
    unsigned.addLong(1L << 32);

    Roaring64NavigableMap union = Roaring64NavigableMap.or(signed, unsigned);
    Roaring64NavigableMap expected = new Roaring64NavigableMap(false);
    expected.or(signed);
    expected.or(unsigned);
    assertEquals(expected, union);
    assertEquals(expected.getLongCardinality(), union.getLongCardinality());
    assertEquals(union, Roaring64NavigableMap.or(unsigned, signed));
  }

  @Test
  public void orOfNonnegativeMixedSignednessMatchesInPlaceOr() {
    Roaring64NavigableMap signed = new Roaring64NavigableMap(true);
    Roaring64NavigableMap unsigned = new Roaring64NavigableMap(false);
    for (int i = 0; i < 100; i++) {
      signed.addLong(((long) i) << 32 | 1L);
      unsigned.addLong(((long) (i + 50)) << 32 | 2L);
    }
    Roaring64NavigableMap union = Roaring64NavigableMap.or(signed, unsigned);
    Roaring64NavigableMap expected = new Roaring64NavigableMap(false);
    expected.or(signed);
    expected.or(unsigned);
    assertEquals(expected, union);
    assertEquals(expected.getLongCardinality(), union.getLongCardinality());
  }

  @Test
  public void andCardinalityMergesEachSignFromItsBoundary() {
    Roaring64NavigableMap signed = new Roaring64NavigableMap(true);
    Roaring64NavigableMap unsigned = new Roaring64NavigableMap(false);
    long minHigh = ((long) Integer.MIN_VALUE) << 32;
    signed.addLong(minHigh | 1L);
    signed.addLong(-1L);
    signed.addLong(1L);
    signed.addLong((1L << 32) | 2L);
    unsigned.addLong(minHigh | 1L);
    unsigned.addLong(-4L);
    unsigned.addLong(1L);
    unsigned.addLong((1L << 33) | 5L);

    assertEquals(2L, Roaring64NavigableMap.andCardinality(signed, unsigned));
    assertEquals(2L, Roaring64NavigableMap.andCardinality(unsigned, signed));
  }

  @Test
  public void andCardinalitySplitsOffATrailingNegativeHigh() {
    Roaring64NavigableMap signed = new Roaring64NavigableMap(true);
    Roaring64NavigableMap unsigned = new Roaring64NavigableMap(false);
    for (int i = 0; i < 200; i++) {
      long value = ((long) i) << 32 | 4L;
      signed.addLong(value);
      unsigned.addLong(value);
    }
    unsigned.addLong(0xFFFFFFFF00000000L | 9L);
    assertEquals(200L, Roaring64NavigableMap.andCardinality(signed, unsigned));
    assertEquals(200L, Roaring64NavigableMap.andCardinality(unsigned, signed));

    signed.addLong(-2L);
    unsigned.addLong(-4L);
    assertEquals(200L, Roaring64NavigableMap.andCardinality(signed, unsigned));
    signed.addLong(-4L);
    assertEquals(201L, Roaring64NavigableMap.andCardinality(signed, unsigned));
  }

  // The first newEmpty() is a RoaringBitmap and the next is mutable. An empty
  // operand must not take that first bitmap, so the following add stays roaring.
  @Test
  public void emptyOperandDoesNotConsumeAStatefulSupplier() {
    BitmapDataProvider[] next = new BitmapDataProvider[] {new RoaringBitmap()};
    BitmapDataProviderSupplier stateful =
        new BitmapDataProviderSupplier() {
          @Override
          public BitmapDataProvider newEmpty() {
            BitmapDataProvider bitmap = next[0];
            next[0] = new MutableRoaringBitmap();
            return bitmap;
          }
        };
    Roaring64NavigableMap map = new Roaring64NavigableMap(stateful);
    Roaring64NavigableMap empty = new Roaring64NavigableMap();
    assertEquals(0L, Roaring64NavigableMap.and(map, empty).getLongCardinality());
    assertEquals(0L, Roaring64NavigableMap.or(empty, map).getLongCardinality());
    map.addLong(1L);
    assertTrue(map.getHighToBitmap().get(0) instanceof RoaringBitmap);
  }

  @Test
  public void andCardinalityUsesTheHighJustPastTheSeekRun() {
    Roaring64NavigableMap small = new Roaring64NavigableMap();
    Roaring64NavigableMap large = new Roaring64NavigableMap();
    for (int high : new int[] {0, 65, 130}) {
      small.addLong(((long) high) << 32 | 1L);
    }
    for (int high = 0; high <= 200; high++) {
      large.addLong(((long) high) << 32 | 1L);
    }
    assertEquals(3L, Roaring64NavigableMap.andCardinality(small, large));
    assertEquals(3L, Roaring64NavigableMap.andCardinality(large, small));
  }

  @Test
  public void andCardinalitySeeksWhenTheNextHighIsStillBehind() {
    Roaring64NavigableMap small = new Roaring64NavigableMap();
    Roaring64NavigableMap large = new Roaring64NavigableMap();
    small.addLong(1L);
    small.addLong((130L << 32) | 1L);
    for (int high = 0; high <= 200; high++) {
      large.addLong(((long) high) << 32 | 1L);
    }
    assertEquals(2L, Roaring64NavigableMap.andCardinality(small, large));
    assertEquals(2L, Roaring64NavigableMap.andCardinality(large, small));
  }

  @Test
  public void andCardinalityLooksUpAtMostFourMixedHighs() {
    Roaring64NavigableMap signed = new Roaring64NavigableMap(true);
    Roaring64NavigableMap unsigned = new Roaring64NavigableMap(false);
    for (int high = 0; high < 4; high++) {
      long value = ((long) high) << 32 | 1L;
      signed.addLong(value);
      unsigned.addLong(value);
    }
    unsigned.addLong(-1L);
    assertEquals(4L, Roaring64NavigableMap.andCardinality(signed, unsigned));
    assertEquals(4L, Roaring64NavigableMap.andCardinality(unsigned, signed));

    signed.addLong((4L << 32) | 1L);
    unsigned.addLong((4L << 32) | 1L);
    assertEquals(5L, Roaring64NavigableMap.andCardinality(signed, unsigned));
    assertEquals(5L, Roaring64NavigableMap.andCardinality(unsigned, signed));
  }

  @Test
  public void andCardinalitySeeksASkewedMixedSignPrefix() {
    Roaring64NavigableMap signed = new Roaring64NavigableMap(true);
    Roaring64NavigableMap unsigned = new Roaring64NavigableMap(false);
    for (int high = 0; high < 20; high++) {
      long value = ((long) high) << 32 | 1L;
      signed.addLong(value);
      unsigned.addLong(value);
    }
    for (int high = 20; high <= 1300; high++) {
      unsigned.addLong(((long) high) << 32 | 2L);
    }
    unsigned.addLong(-1L);
    assertEquals(20L, Roaring64NavigableMap.andCardinality(signed, unsigned));
    assertEquals(20L, Roaring64NavigableMap.andCardinality(unsigned, signed));
  }

  @Test
  public void andCardinalitySeeksBothSignsWhenOrderDiffers() {
    Roaring64NavigableMap signed = new Roaring64NavigableMap(true);
    Roaring64NavigableMap unsigned = new Roaring64NavigableMap(false);
    for (int high = 0; high < 20; high++) {
      long value = ((long) high) << 32 | 1L;
      signed.addLong(value);
      unsigned.addLong(value);
    }
    for (int high = 20; high <= 1500; high++) {
      unsigned.addLong(((long) high) << 32 | 2L);
    }
    long negative = ((long) -2) << 32 | 6L;
    signed.addLong(negative);
    unsigned.addLong(negative);
    unsigned.addLong(-1L);
    assertEquals(21L, Roaring64NavigableMap.andCardinality(signed, unsigned));
    assertEquals(21L, Roaring64NavigableMap.andCardinality(unsigned, signed));
  }

  @Test
  public void andCardinalityKeepsTheHighJustPastAMixedSeek() {
    Roaring64NavigableMap signed = new Roaring64NavigableMap(true);
    Roaring64NavigableMap unsigned = new Roaring64NavigableMap(false);
    for (int high : new int[] {0, 65, 130, 195, 260}) {
      long value = ((long) high) << 32 | 1L;
      signed.addLong(value);
      unsigned.addLong(value);
    }
    for (int high = 0; high <= 400; high++) {
      unsigned.addLong(((long) high) << 32 | 1L);
    }
    unsigned.addLong(-1L);
    assertEquals(5L, Roaring64NavigableMap.andCardinality(signed, unsigned));
    assertEquals(5L, Roaring64NavigableMap.andCardinality(unsigned, signed));
  }

  @Test
  public void sizeInBytesKeepsRemovedBitmapClassCapacity() {
    Roaring64NavigableMap map = new Roaring64NavigableMap();
    map.addLong(0L);
    Roaring64NavigableMap mutable = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    for (int high = 1; high <= 100; high++) {
      mutable.addLong(((long) high) << 32);
    }
    map.or(mutable);
    for (int high = 1; high <= 100; high++) {
      map.removeLong(((long) high) << 32);
    }
    for (int high = 1; high <= 99; high++) {
      map.addLong(((long) high) << 32);
    }

    Roaring64NavigableMap live = new Roaring64NavigableMap();
    live.addLong(0L);
    Roaring64NavigableMap liveMutable =
        new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    for (int high = 1; high <= 99; high++) {
      liveMutable.addLong(((long) high) << 32);
    }
    live.or(liveMutable);
    // 100 remembered highs grow the table 16, 32, 64, 128, 256. Restoring 99
    // leaves one entry and does not shrink the table.
    long remembered = 48L + 16L + 4L * 256 + 48L;
    assertEquals(live.getLongSizeInBytes() + remembered, map.getLongSizeInBytes());

    map.clear();
    assertEquals(new Roaring64NavigableMap().getLongSizeInBytes(), map.getLongSizeInBytes());
  }
}
