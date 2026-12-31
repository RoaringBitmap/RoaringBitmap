package org.roaringbitmap.longlong;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.roaringbitmap.longlong.TestRoaring64Bitmap.getSourceForAllKindsOfNodeTypes;

import org.roaringbitmap.BitmapDataProvider;
import org.roaringbitmap.BitmapDataProviderSupplier;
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
import java.util.Spliterator;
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
  public void testRankUnsignedWithoutCache() {
    Roaring64NavigableMap map = new Roaring64NavigableMap(false, false);
    map.addLong(1L);
    map.addLong(Long.MIN_VALUE);

    // -1 is above both buckets. 1<<32 sits between them.
    assertEquals(2L, map.rankLong(-1L));
    assertEquals(1L, map.rankLong(1L << 32));

    Roaring64NavigableMap signed = new Roaring64NavigableMap(true, false);
    signed.addLong(-1L);
    signed.addLong(1L);
    assertEquals(1L, signed.rankLong(0L));
    assertEquals(2L, signed.rankLong(Long.MAX_VALUE));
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

  // The prefix cache was warmed. Lazy or must not keep that cardinality.
  @Test
  public void repairAfterLazyRefreshesPrefixCardinality() {
    Roaring64NavigableMap left = new Roaring64NavigableMap();
    left.addLong(1L);
    left.addLong(1L << 32);
    assertEquals(2L, left.getLongCardinality());

    Roaring64NavigableMap right = new Roaring64NavigableMap();
    right.addLong(2L);
    right.addLong(2L << 32);

    left.naivelazyor(right);
    left.repairAfterLazy();

    assertEquals(4L, left.getLongCardinality());
    assertEquals(1L, left.select(0));
    assertEquals(2L, left.select(1));
    assertEquals(1L << 32, left.select(2));
    assertEquals(2L << 32, left.select(3));
  }

  @Test
  public void failedLazyOrStillDropsTheBucketsItChanged() {
    Roaring64NavigableMap left = new Roaring64NavigableMap();
    left.addLong(1L);
    left.addLong(1L << 32);
    assertEquals(2L, left.getLongCardinality());

    Roaring64NavigableMap right = new Roaring64NavigableMap();
    right.addLong(2L);
    MutableRoaringBitmap foreign = new MutableRoaringBitmap();
    foreign.add(1);
    right.getHighToBitmap().put(1, foreign);

    assertThrows(UnsupportedOperationException.class, () -> left.naivelazyor(right));
    left.repairAfterLazy();

    assertEquals(3L, left.getLongCardinality());
    assertTrue(left.contains(1L));
    assertTrue(left.contains(2L));
    assertTrue(left.contains(1L << 32));
  }

  @Test
  public void lazyOrIntoLastBucketKeepsEarlierPrefix() {
    Roaring64NavigableMap map = new Roaring64NavigableMap();
    int buckets = 8;
    for (int high = 0; high < buckets; high++) {
      map.addLong(((long) high) << 32);
    }
    assertEquals(buckets, map.getLongCardinality());

    Roaring64NavigableMap last = new Roaring64NavigableMap();
    last.addLong((((long) buckets - 1) << 32) | 1L);
    map.naivelazyor(last);
    assertEquals(buckets - 1, map.getLowestInvalidHigh());
    // Reading here rebuilds from the lazy container. Repair must drop that sum.
    map.getLongCardinality();

    map.repairAfterLazy();
    assertEquals(buckets - 1, map.getLowestInvalidHigh());
    assertEquals(buckets + 1L, map.getLongCardinality());
    assertEquals(1L, map.rankLong(0L));
    assertEquals((((long) buckets - 1) << 32) | 1L, map.select(buckets));
  }

  @Test
  public void successiveLazyOrKeepsTheEarliestHigh() {
    Roaring64NavigableMap map = new Roaring64NavigableMap();
    for (int high = 0; high < 6; high++) {
      map.addLong(((long) high) << 32);
    }
    assertEquals(6L, map.getLongCardinality());

    Roaring64NavigableMap late = new Roaring64NavigableMap();
    late.addLong((5L << 32) | 1L);
    map.naivelazyor(late);
    assertEquals(5, map.getLowestInvalidHigh());

    Roaring64NavigableMap earlier = new Roaring64NavigableMap();
    earlier.addLong((2L << 32) | 1L);
    map.naivelazyor(earlier);
    assertEquals(2, map.getLowestInvalidHigh());

    // A later union must not move the boundary forward.
    map.naivelazyor(late);
    assertEquals(2, map.getLowestInvalidHigh());
    map.repairAfterLazy();
    assertEquals(2, map.getLowestInvalidHigh());
    assertEquals(8L, map.getLongCardinality());
    assertEquals(3L, map.rankLong(2L << 32));
    assertEquals((2L << 32) | 1L, map.select(3));

    // A removal that already invalidated an earlier bucket stays earlier.
    map.getLongCardinality();
    map.removeLong(1L << 32);
    assertEquals(1, map.getLowestInvalidHigh());
    map.naivelazyor(late);
    assertEquals(1, map.getLowestInvalidHigh());
    map.repairAfterLazy();
    assertEquals(7L, map.getLongCardinality());
  }

  @Test
  public void lazyOrInvalidatesInReceiverOrder() {
    Roaring64NavigableMap signed = new Roaring64NavigableMap(true);
    signed.addLong(-1L);
    signed.addLong(0L);
    signed.addLong(1L << 32);
    assertEquals(3L, signed.getLongCardinality());

    Roaring64NavigableMap signedLast = new Roaring64NavigableMap(true);
    signedLast.addLong((1L << 32) | 4L);
    signed.naivelazyor(signedLast);
    assertEquals(1, signed.getLowestInvalidHigh());
    signed.repairAfterLazy();
    assertEquals(4L, signed.getLongCardinality());
    assertEquals(-1L, signed.select(0));

    // Unsigned receiver. The other map is signed, so it yields the high -1 bucket first.
    Roaring64NavigableMap map = new Roaring64NavigableMap(false);
    map.addLong(0L);
    map.addLong(1L << 32);
    map.addLong(2L << 32);
    map.addLong(-1L);
    assertEquals(4L, map.getLongCardinality());

    Roaring64NavigableMap other = new Roaring64NavigableMap(true);
    other.addLong(-2L);
    other.addLong((2L << 32) | 1L);
    map.naivelazyor(other);
    assertEquals(2, map.getLowestInvalidHigh());
    map.repairAfterLazy();
    assertEquals(6L, map.getLongCardinality());
    assertEquals(2L, map.rankLong(1L << 32));
    assertEquals(4L, map.rankLong((2L << 32) | 1L));
  }

  // Ranks after a lazy or into an early bucket must keep agreeing as the prefix is reused.
  @Test
  public void successiveRanksAfterEarlyLazyOrMatch() {
    for (boolean signed : new boolean[] {false, true}) {
      int buckets = 40;
      Roaring64NavigableMap map = new Roaring64NavigableMap(signed);
      Roaring64NavigableMap reference = new Roaring64NavigableMap(signed);
      for (int high = 0; high < buckets; high++) {
        long value = ((long) high) << 32;
        map.addLong(value);
        reference.addLong(value);
      }
      assertEquals((long) buckets, map.getLongCardinality());

      Roaring64NavigableMap extra = new Roaring64NavigableMap(signed);
      extra.addLong(1L);
      map.naivelazyor(extra);
      map.repairAfterLazy();
      reference.addLong(1L);

      for (int high = 0; high < buckets; high++) {
        long id = ((long) high) << 32;
        assertEquals(reference.rankLong(id), map.rankLong(id));
        assertEquals(reference.select(high), map.select(high));
      }
      assertEquals(reference.getLongCardinality(), map.getLongCardinality());
      assertEquals(reference.select(buckets), map.select(buckets));
    }
  }

  // Each earlier union moves the boundary, and a read in between must not stick.
  @Test
  public void descendingLazyOrKeepsEarliestBoundary() {
    int buckets = 32;
    Roaring64NavigableMap map = new Roaring64NavigableMap();
    for (int high = 0; high < buckets; high++) {
      map.addLong(((long) high) << 32);
    }
    assertEquals((long) buckets, map.getLongCardinality());

    for (int high = buckets - 1; high >= 0; high--) {
      Roaring64NavigableMap extra = new Roaring64NavigableMap();
      extra.addLong((((long) high) << 32) | 1L);
      map.naivelazyor(extra);
      assertEquals(high, map.getLowestInvalidHigh());
    }
    map.rankLong(1L);
    map.repairAfterLazy();
    assertEquals(0, map.getLowestInvalidHigh());
    assertEquals(buckets * 2L, map.getLongCardinality());
    assertEquals(2L, map.rankLong(1L));
    assertEquals(buckets * 2L, map.rankLong((((long) buckets - 1) << 32) | 1L));
    assertEquals((((long) buckets - 1) << 32) | 1L, map.select(buckets * 2L - 1));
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

  // A map can hold both bitmap classes after an in-place or. New buckets still come from the
  // supplier, so the map keeps working with maps of the same supplier.
  private static void assertNewBucketsWorkWithDefaultMaps(Roaring64NavigableMap map) {
    long value = 5L << 32;
    map.addLong(value);
    map.and(Roaring64NavigableMap.bitmapOf(value));
    assertArrayEquals(new long[] {value}, map.toArray());
  }

  private static Roaring64NavigableMap mutableMapOf(long... values) {
    Roaring64NavigableMap map = new Roaring64NavigableMap(new MutableRoaringBitmapSupplier());
    for (long value : values) {
      map.addLong(value);
    }
    return map;
  }

  @Test
  public void clearingAMapOfBothBitmapClassesKeepsTheSupplier() {
    Roaring64NavigableMap intersected = Roaring64NavigableMap.bitmapOf(0);
    intersected.or(mutableMapOf(1L << 32));
    intersected.and(new Roaring64NavigableMap());
    assertNewBucketsWorkWithDefaultMaps(intersected);

    Roaring64NavigableMap subtracted = Roaring64NavigableMap.bitmapOf(0);
    subtracted.or(mutableMapOf(1L << 32));
    Roaring64NavigableMap mask = Roaring64NavigableMap.bitmapOf(0);
    mask.or(mutableMapOf(1L << 32));
    subtracted.andNot(mask);
    assertNewBucketsWorkWithDefaultMaps(subtracted);
  }

  @Test
  public void staticOrOfDifferentSuppliersUsesTheDefaultSupplier() {
    Roaring64NavigableMap imported = mutableMapOf(0);
    imported.or(Roaring64NavigableMap.bitmapOf(1L << 32));
    Roaring64NavigableMap heapOnly = Roaring64NavigableMap.andNot(imported, mutableMapOf(0));
    assertNewBucketsWorkWithDefaultMaps(
        Roaring64NavigableMap.or(heapOnly, Roaring64NavigableMap.bitmapOf(2L << 32)));
  }

  @Test
  public void staticOrAndCardinalityMatchReference() {
    Random random = new Random(962);
    for (int round = 0; round < 200; round++) {
      Roaring64NavigableMap[] maps = new Roaring64NavigableMap[2];
      List<Set<Long>> references = new ArrayList<>();
      for (int i = 0; i < 2; i++) {
        maps[i] = new Roaring64NavigableMap(random.nextBoolean());
        Set<Long> reference = new HashSet<>();
        int size = random.nextInt(20);
        for (int k = 0; k < size; k++) {
          // few distinct values, with highs of both signs
          long value = ((long) (random.nextInt(12) - 6) << 32) | random.nextInt(3);
          maps[i].addLong(value);
          reference.add(value);
        }
        references.add(reference);
        // an empty bucket holds no value
        maps[i].getHighToBitmap().putIfAbsent(random.nextInt(12) - 6, new RoaringBitmap());
      }
      Set<Long> union = new HashSet<>(references.get(0));
      union.addAll(references.get(1));
      Set<Long> intersection = new HashSet<>(references.get(0));
      intersection.retainAll(references.get(1));

      Roaring64NavigableMap or = Roaring64NavigableMap.or(maps[0], maps[1]);
      Set<Long> actual = new HashSet<>();
      or.forEach(actual::add);
      assertEquals(union, actual);
      assertEquals(union.size(), or.getLongCardinality());
      assertEquals(intersection.size(), Roaring64NavigableMap.andCardinality(maps[0], maps[1]));
    }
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

  // legacy format: the signed flag, the bucket count, then each key followed by its 32-bit bitmap
  private static byte[] legacyBuckets(int count, int[] keys, RoaringBitmap[] buckets)
      throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    DataOutputStream out = new DataOutputStream(bytes);
    out.writeBoolean(false);
    out.writeInt(count);
    for (int i = 0; i < keys.length; i++) {
      out.writeInt(keys[i]);
      buckets[i].serialize(out);
    }
    out.flush();
    return bytes.toByteArray();
  }

  private static Roaring64NavigableMap readLegacy(byte[] bytes, BitmapDataProviderSupplier supplier)
      throws IOException {
    Roaring64NavigableMap map = new Roaring64NavigableMap(supplier);
    map.deserializeLegacy(new DataInputStream(new ByteArrayInputStream(bytes)));
    return map;
  }

  @Test
  public void testDeserializeLegacyRejectsDuplicateBucketKeys() throws IOException {
    // a duplicate key used to replace the first bucket, silently losing {1}
    byte[] bytes =
        legacyBuckets(
            2,
            new int[] {7, 7},
            new RoaringBitmap[] {RoaringBitmap.bitmapOf(1), RoaringBitmap.bitmapOf(2)});
    for (BitmapDataProviderSupplier supplier : PORTABLE_SUPPLIERS) {
      assertThrows(IOException.class, () -> readLegacy(bytes, supplier));
    }
  }

  @Test
  public void testDeserializeLegacyRejectsDuplicateKeysOfEmptyBuckets() throws IOException {
    RoaringBitmap empty = new RoaringBitmap();
    RoaringBitmap one = RoaringBitmap.bitmapOf(1);
    RoaringBitmap[][] inputs = {{empty, one}, {one, empty}, {empty, empty}};
    for (RoaringBitmap[] buckets : inputs) {
      byte[] bytes = legacyBuckets(2, new int[] {7, 7}, buckets);
      for (BitmapDataProviderSupplier supplier : PORTABLE_SUPPLIERS) {
        Roaring64NavigableMap map = new Roaring64NavigableMap(supplier);
        map.addLong(42L);
        assertThrows(
            IOException.class,
            () -> map.deserializeLegacy(new DataInputStream(new ByteArrayInputStream(bytes))));
        assertArrayEquals(new long[] {42L}, map.toArray());
      }
    }
  }

  @Test
  public void testDeserializeKeepsZeroRunContainersForValidation() throws IOException {
    // one 32-bit bitmap with a single run container that has no run
    ByteBuffer bucket = ByteBuffer.allocate(11).order(ByteOrder.LITTLE_ENDIAN);
    bucket.putInt(12347); // cookie with run containers, and one container
    bucket.put((byte) 1); // the container is a run container
    bucket.putShort((short) 0); // key
    bucket.putShort((short) 0); // cardinality - 1
    bucket.putShort((short) 0); // number of runs

    ByteBuffer legacy = ByteBuffer.allocate(20);
    legacy.put((byte) 0).putInt(1).putInt(0).put(bucket.array());
    ByteBuffer portable = ByteBuffer.allocate(23).order(ByteOrder.LITTLE_ENDIAN);
    portable.putLong(1).putInt(0).put(bucket.array());
    for (BitmapDataProviderSupplier supplier : PORTABLE_SUPPLIERS) {
      assertFalse(readLegacy(legacy.array(), supplier).validate());

      Roaring64NavigableMap fromStream = new Roaring64NavigableMap(supplier);
      fromStream.deserializePortable(
          new DataInputStream(new ByteArrayInputStream(portable.array())));
      assertFalse(fromStream.validate());

      Roaring64NavigableMap fromBuffer = new Roaring64NavigableMap(supplier);
      fromBuffer.deserializePortable(ByteBuffer.wrap(portable.array()));
      assertFalse(fromBuffer.validate());
    }
  }

  @Test
  public void testAddAfterAndWithCloneRemovedTheBucket() {
    long x = 1L << 40;
    for (BitmapDataProviderSupplier supplier : PORTABLE_SUPPLIERS) {
      Roaring64NavigableMap map = new Roaring64NavigableMap(supplier);
      map.addLong(1L);
      map.addLong(x);
      Roaring64NavigableMap mask = new Roaring64NavigableMap(supplier);
      mask.addLong(1L);
      // the bucket that addLong used last is removed
      map.and(mask);
      map.addLong(x);
      assertArrayEquals(new long[] {1L, x}, map.toArray());
    }

    // a clone does not have the empty bucket of its source
    Roaring64NavigableMap source = Roaring64NavigableMap.bitmapOf(1L, x);
    source.flip(x);
    Roaring64NavigableMap map = Roaring64NavigableMap.bitmapOf(1L, x);
    map.and(source.clone());
    map.addLong(x);
    assertArrayEquals(new long[] {1L, x}, map.toArray());
  }

  @Test
  public void testEqualsAndHashCodeIgnoreEmptyBuckets() {
    long x = (1L << 32) | 5;
    // the default supplier, as clone() does not keep the supplier
    Roaring64NavigableMap expected = Roaring64NavigableMap.bitmapOf(1L);

    Roaring64NavigableMap flipped = Roaring64NavigableMap.bitmapOf(1L, x);
    flipped.flip(x);
    Roaring64NavigableMap xored = Roaring64NavigableMap.bitmapOf(1L, x);
    xored.xor(Roaring64NavigableMap.bitmapOf(x));
    Roaring64NavigableMap subtracted = Roaring64NavigableMap.bitmapOf(1L, x);
    subtracted.andNot(Roaring64NavigableMap.bitmapOf(x));
    Roaring64NavigableMap intersected = Roaring64NavigableMap.bitmapOf(1L, x);
    intersected.and(Roaring64NavigableMap.bitmapOf(1L, x + 1));

    for (Roaring64NavigableMap map :
        new Roaring64NavigableMap[] {flipped, xored, subtracted, intersected}) {
      assertEquals(map, map.clone());
      assertEquals(map.clone(), map);
      assertEquals(map.hashCode(), map.clone().hashCode());
      assertEquals(expected, map);
      assertEquals(map, expected);
      assertEquals(expected.hashCode(), map.hashCode());
      // an empty bucket does not hide a difference
      assertNotEquals(map, Roaring64NavigableMap.bitmapOf(1L, x));
      assertNotEquals(Roaring64NavigableMap.bitmapOf(1L, x), map);
      assertNotEquals(map, new Roaring64NavigableMap());
      assertNotEquals(new Roaring64NavigableMap(), map);
    }
  }

  @Test
  public void testDeserializeLegacyRejectsNegativeBucketCount() throws IOException {
    for (int count : new int[] {-1, Integer.MIN_VALUE}) {
      byte[] bytes = legacyBuckets(count, new int[0], new RoaringBitmap[0]);
      for (BitmapDataProviderSupplier supplier : PORTABLE_SUPPLIERS) {
        assertThrows(IOException.class, () -> readLegacy(bytes, supplier));
      }
    }
  }

  @Test
  public void testDeserializeLegacyDropsEmptyBuckets() throws IOException {
    byte[] bytes =
        legacyBuckets(
            3,
            new int[] {0, 1, 2},
            new RoaringBitmap[] {
              new RoaringBitmap(), RoaringBitmap.bitmapOf(5), new RoaringBitmap()
            });
    for (BitmapDataProviderSupplier supplier : PORTABLE_SUPPLIERS) {
      Roaring64NavigableMap map = readLegacy(bytes, supplier);
      assertTrue(map.validate());
      Roaring64NavigableMap expected = new Roaring64NavigableMap(supplier);
      expected.addLong((1L << 32) | 5);
      // an empty first or last bucket used to make first() and last() throw
      assertEquals((1L << 32) | 5, map.first());
      assertEquals((1L << 32) | 5, map.last());
      assertEquals(expected, map);
    }
  }

  @Test
  public void testFailedDeserializeLegacyLeavesTheBitmapUnchanged() throws IOException {
    byte[] valid =
        legacyBuckets(
            2,
            new int[] {0, 3},
            new RoaringBitmap[] {RoaringBitmap.bitmapOf(1), RoaringBitmap.bitmapOf(2)});
    byte[][] malformed = {
      Arrays.copyOf(valid, valid.length - 1),
      legacyBuckets(
          2,
          new int[] {3, 3},
          new RoaringBitmap[] {RoaringBitmap.bitmapOf(1), RoaringBitmap.bitmapOf(2)})
    };
    for (BitmapDataProviderSupplier supplier : PORTABLE_SUPPLIERS) {
      for (byte[] bytes : malformed) {
        // signed longs, unlike the input
        Roaring64NavigableMap map = new Roaring64NavigableMap(true, supplier);
        map.addLong(42L);
        map.addLong(Long.MIN_VALUE);
        assertThrows(
            IOException.class,
            () -> map.deserializeLegacy(new DataInputStream(new ByteArrayInputStream(bytes))));
        assertArrayEquals(new long[] {Long.MIN_VALUE, 42L}, map.toArray());
        assertEquals(2, map.getLongCardinality());
        assertEquals(42L, map.select(1));
      }
    }
  }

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
  public void rankDuringIterationKeepsLaterEmptyBuckets() {
    Roaring64NavigableMap map = new Roaring64NavigableMap(true, true);
    map.addLong(1L);
    map.addLong((2L << 32) | 3L);
    // operations drop the buckets they empty, so insert an empty one from outside
    map.getHighToBitmap().put(5, new RoaringBitmap());
    LongIterator it = map.getLongIterator();
    long rank = 0;
    while (it.hasNext()) {
      long value = it.next();
      rank++;
      assertEquals(rank, map.rankLong(value));
    }
    assertEquals(2L, rank);
    assertEquals(2L, map.getLongCardinality());
    assertEquals(1L, map.select(0));
    assertEquals((2L << 32) | 3L, map.select(1));
  }

  @Test
  public void ranksAfterLazyOrFollowTheValues() {
    Roaring64NavigableMap map = new Roaring64NavigableMap(true, true);
    Roaring64NavigableMap extra = new Roaring64NavigableMap(true, true);
    for (int i = 0; i < 80; i++) {
      map.addLong(((long) i) << 32 | 1L);
      extra.addLong(((long) i) << 32 | 2L);
    }
    map.naivelazyor(extra);
    map.repairAfterLazy();
    long rank = 0;
    LongIterator it = map.getLongIterator();
    while (it.hasNext()) {
      long value = it.next();
      rank++;
      assertEquals(rank, map.rankLong(value));
    }
    assertEquals(160L, rank);
    assertEquals(160L, map.getLongCardinality());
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
  public void testStream_isSortedWhenOrderIsSigned() {
    // [0, 2^31). sorted() must not buffer the whole map.
    Roaring64NavigableMap signedWide = new Roaring64NavigableMap(true);
    signedWide.addRange(0, 1L << 31);
    assertEquals(
        Spliterator.SORTED,
        signedWide.stream().spliterator().characteristics() & Spliterator.SORTED);
    assertEquals(0L, signedWide.stream().sorted().findFirst().getAsLong());

    // Signed iteration stays in natural order when the values have both signs.
    Roaring64NavigableMap signedMixed = new Roaring64NavigableMap(true);
    signedMixed.addLong(-1);
    signedMixed.addLong(1);
    assertEquals(
        Spliterator.SORTED,
        signedMixed.stream().spliterator().characteristics() & Spliterator.SORTED);
    assertArrayEquals(new long[] {-1L, 1L}, signedMixed.toArray());
    assertEquals(-1L, signedMixed.stream().sorted().findFirst().getAsLong());

    Roaring64NavigableMap unsignedMixed = new Roaring64NavigableMap(false);
    unsignedMixed.addLong(1);
    unsignedMixed.addLong(-1);
    assertEquals(0, unsignedMixed.stream().spliterator().characteristics() & Spliterator.SORTED);
    assertArrayEquals(new long[] {1L, -1L}, unsignedMixed.toArray());
    assertArrayEquals(new long[] {-1L, 1L}, unsignedMixed.stream().sorted().toArray());
  }

  // flip() leaves an empty bucket. stream() must not call first() or last() on it.
  @Test
  public void testStream_unsignedIgnoresEmptyBuckets() {
    BitmapDataProviderSupplier[] suppliers =
        new BitmapDataProviderSupplier[] {
          new RoaringBitmapSupplier(), new MutableRoaringBitmapSupplier()
        };
    boolean[] caches = new boolean[] {true, false};
    for (BitmapDataProviderSupplier supplier : suppliers) {
      for (boolean cache : caches) {
        Roaring64NavigableMap onlyEmpty = new Roaring64NavigableMap(false, cache, supplier);
        onlyEmpty.addLong(1L);
        onlyEmpty.flip(1L);
        assertEquals(0L, onlyEmpty.stream().count());
        assertEquals(
            Spliterator.SORTED,
            onlyEmpty.stream().spliterator().characteristics() & Spliterator.SORTED);

        // The emptied bucket is nonnegative and the remaining value is negative.
        Roaring64NavigableMap emptiedFirst = new Roaring64NavigableMap(false, cache, supplier);
        emptiedFirst.addLong(1L);
        emptiedFirst.addLong(-1L);
        emptiedFirst.flip(1L);
        assertEquals(
            Spliterator.SORTED,
            emptiedFirst.stream().spliterator().characteristics() & Spliterator.SORTED);
        assertEquals(-1L, emptiedFirst.stream().findFirst().getAsLong());
        assertEquals(1L, emptiedFirst.stream().count());

        Roaring64NavigableMap emptiedLast = new Roaring64NavigableMap(false, cache, supplier);
        emptiedLast.addLong(1L);
        emptiedLast.addLong(1L << 32);
        emptiedLast.flip(1L << 32);
        assertEquals(1L, emptiedLast.stream().findFirst().getAsLong());
        assertEquals(1L, emptiedLast.stream().count());
        assertEquals(
            Spliterator.SORTED,
            emptiedLast.stream().spliterator().characteristics() & Spliterator.SORTED);

        Roaring64NavigableMap emptiedMiddle = new Roaring64NavigableMap(false, cache, supplier);
        emptiedMiddle.addLong(1L);
        emptiedMiddle.addLong(1L << 32);
        emptiedMiddle.addLong(2L << 32);
        emptiedMiddle.flip(1L << 32);
        assertArrayEquals(new long[] {1L, 2L << 32}, emptiedMiddle.stream().toArray());
      }
    }

    // Signed order stays sorted. The cardinality refresh must not break the iterator.
    for (boolean cache : caches) {
      Roaring64NavigableMap signed = new Roaring64NavigableMap(true, cache);
      signed.addLong(-1L);
      signed.addLong(1L);
      signed.addLong(2L);
      signed.flip(-1L);
      assertEquals(
          Spliterator.SORTED, signed.stream().spliterator().characteristics() & Spliterator.SORTED);
      assertArrayEquals(new long[] {1L, 2L}, signed.stream().toArray());
    }
  }
}
