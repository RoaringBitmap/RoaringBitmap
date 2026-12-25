package org.roaringbitmap;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.roaringbitmap.SeededTestData.denseRegion;
import static org.roaringbitmap.SeededTestData.rleRegion;
import static org.roaringbitmap.SeededTestData.sparseRegion;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.Arrays;
import java.util.stream.Stream;

@Execution(ExecutionMode.CONCURRENT)
public class TestUtil {

  @Test
  public void testUtilUnsignedIntersection() {
    char[] data1 = fromShorts(new short[] {-19, -17, -15, -13, -11, -9, -7, -5, -3, -1});
    char[] data2 = fromShorts(new short[] {-18, -16, -14, -12, -10, -8, -1});
    assertTrue(Util.unsignedIntersects(data1, data1.length, data2, data2.length));
    char[] data3 = fromShorts(new short[] {-19, -17, -15, -13, -11, -9, -7});
    char[] data4 = fromShorts(new short[] {-18, -16, -14, -12, -10, -8, -6, -4, -2, 0});
    assertFalse(Util.unsignedIntersects(data3, data3.length, data4, data4.length));
    char[] data5 = {};
    char[] data6 = {};
    assertFalse(Util.unsignedIntersects(data5, data5.length, data6, data6.length));
  }

  @Test
  public void testBranchyUnsignedBinarySearch() {
    char[] data1 = fromShorts(new short[] {-19, -17, -15, -13, -11, -9, -7, -5, -3});
    assertEquals(8, Util.branchyUnsignedBinarySearch(data1, 0, data1.length, data1[8]));
    assertEquals(0, Util.branchyUnsignedBinarySearch(data1, 0, data1.length, data1[0]));
    assertEquals(
        data1.length - 1,
        Util.branchyUnsignedBinarySearch(
            data1, data1.length - 1, data1.length, data1[data1.length - 1]));
    assertEquals(-1, Util.branchyUnsignedBinarySearch(data1, 0, 0, (char) 0));
    assertEquals(-10, Util.branchyUnsignedBinarySearch(data1, 0, data1.length, (char) -1));
  }

  @Test
  public void testPartialRadixSortEmpty() {
    int[] data = new int[] {};
    int[] test = Arrays.copyOf(data, data.length);
    Util.partialRadixSort(test);
    assertArrayEquals(data, test);
  }

  @Test
  public void testPartialRadixSortIsStableInSameKey() {
    int[] data = new int[] {25, 1, 0, 10};
    for (int key : new int[] {0, 1 << 16, 1 << 17, 1 << 24, 1 << 25}) {
      // clear the old key and prepend the new key
      for (int i = 0; i < data.length; ++i) {
        data[i] &= 0xFFFF;
        data[i] |= key;
      }
      int[] test = Arrays.copyOf(data, data.length);
      Util.partialRadixSort(test);
      assertArrayEquals(data, test);
    }
  }

  @Test
  public void testPartialRadixSortSortsKeysCorrectly() {
    int[] keys = {
      // the test expects the first key to be less than the second key,
      // neither should have any of the lower 16 bits set
      1 << 16, 1 << 25,
      1 << 16, 1 << 17,
      1 << 17, 1 << 18,
      1 << 25, 1 << 26,
      1 << 23, 1 << 25,
      1 << 24, 1 << 25,
      1 << 25, 1 << 27,
      1 << 29, 1 << 30,
    };
    for (int i = 0; i < keys.length; i += 2) {
      int key1 = keys[i];
      int key2 = keys[i + 1];
      int[] data = new int[] {key2 | 25, key1 | 1, 0, key2 | 10, 25, key1 | 10, key1, 10};
      // sort by keys, leave values stable
      int[] expected = new int[] {0, 25, 10, key1 | 1, key1 | 10, key1, key2 | 25, key2 | 10};
      int[] test = Arrays.copyOf(data, data.length);
      Util.partialRadixSort(test);
      assertArrayEquals(expected, test);
    }
  }

  @Test
  public void testPartialRadixSortSortsKeysCorrectlyWithDuplicates() {
    int[] keys = {
      // the test expects the first key to be less than the second key,
      // neither should have any of the lower 16 bits set
      1 << 16, 1 << 25,
      1 << 16, 1 << 17,
      1 << 17, 1 << 18,
      1 << 25, 1 << 26,
      1 << 23, 1 << 25,
      1 << 24, 1 << 25,
      1 << 25, 1 << 27,
      1 << 29, 1 << 30,
    };
    for (int i = 0; i < keys.length; i += 2) {
      int key1 = keys[i];
      int key2 = keys[i + 1];
      int[] data =
          new int[] {
            key2 | 25, key1 | 1, 0, key2 | 10, 25, key1 | 10, key1, 10, key2 | 25, key1 | 1, 0,
            key2 | 10, 25, key1 | 10, key1, 10
          };
      // sort by keys, leave values stable
      int[] expected =
          new int[] {
            0, 25, 10, 0, 25, 10, key1 | 1, key1 | 10, key1, key1 | 1, key1 | 10, key1, key2 | 25,
            key2 | 10, key2 | 25, key2 | 10
          };
      int[] test = Arrays.copyOf(data, data.length);
      Util.partialRadixSort(test);
      assertArrayEquals(expected, test);
    }
  }

  @Test
  public void testAdvanceUntil() {
    char[] data = fromShorts(new short[] {0, 3, 16, 18, 21, 29, 30, -342});
    assertEquals(1, Util.advanceUntil(data, -1, data.length, (char) 3));
    assertEquals(5, Util.advanceUntil(data, -1, data.length, (char) 28));
    assertEquals(5, Util.advanceUntil(data, -1, data.length, (char) 29));
    assertEquals(7, Util.advanceUntil(data, -1, data.length, (char) -342));
  }

  @Test
  public void testReverseUntil() {
    char[] data = fromShorts(new short[] {1, 3, 16, 18, 21, 29, 30, -342});
    assertEquals(0, Util.reverseUntil(data, data.length, (char) 0));
    assertEquals(1, Util.reverseUntil(data, data.length, (char) 3));
    assertEquals(4, Util.reverseUntil(data, data.length, (char) 28));
    assertEquals(5, Util.reverseUntil(data, data.length, (char) 29));
    assertEquals(6, Util.reverseUntil(data, data.length, (char) 30));
    assertEquals(6, Util.reverseUntil(data, data.length, (char) 31));
    assertEquals(7, Util.reverseUntil(data, data.length, (char) -342));
  }

  @Test
  public void testIterateUntil() {
    char[] data = fromShorts(new short[] {0, 3, 16, 18, 21, 29, 30, -342});
    assertEquals(1, Util.iterateUntil(data, 0, data.length, ((char) 3)));
    assertEquals(5, Util.iterateUntil(data, 0, data.length, ((char) 28)));
    assertEquals(5, Util.iterateUntil(data, 0, data.length, ((char) 29)));
    assertEquals(7, Util.iterateUntil(data, 0, data.length, ((char) -342)));
  }

  static char[] fromShorts(short[] array) {
    char[] result = new char[array.length];
    for (int i = 0; i < array.length; ++i) {
      result[i] = (char) (array[i] & 0xFFFF);
    }
    return result;
  }

  public static Stream<Arguments> sets() {
    return Stream.of(
        Arguments.of(rleRegion().toArray(), rleRegion().toArray()),
        Arguments.of(denseRegion().toArray(), rleRegion().toArray()),
        Arguments.of(sparseRegion().toArray(), rleRegion().toArray()),
        Arguments.of(rleRegion().toArray(), denseRegion().toArray()),
        Arguments.of(denseRegion().toArray(), denseRegion().toArray()),
        Arguments.of(sparseRegion().toArray(), denseRegion().toArray()),
        Arguments.of(rleRegion().toArray(), sparseRegion().toArray()),
        Arguments.of(denseRegion().toArray(), sparseRegion().toArray()),
        Arguments.of(sparseRegion().toArray(), sparseRegion().toArray()));
  }

  @MethodSource("sets")
  @ParameterizedTest
  public void testIntersectBitmapWithArray(int[] set1, int[] set2) {
    long[] bitmap = new long[1024];
    for (int i : set1) {
      bitmap[i >>> 6] |= 1L << i;
    }
    long[] referenceBitmap = new long[1024];
    char[] array = new char[set2.length];
    int pos = 0;
    for (int i : set2) {
      referenceBitmap[i >>> 6] |= 1L << i;
      array[pos++] = (char) i;
    }
    int expectedCardinality = 0;
    for (int i = 0; i < 1024; ++i) {
      referenceBitmap[i] &= bitmap[i];
      expectedCardinality += Long.bitCount(referenceBitmap[i]);
    }
    int cardinality = Util.intersectArrayIntoBitmap(bitmap, array, array.length);
    assertEquals(expectedCardinality, cardinality);
    assertArrayEquals(referenceBitmap, bitmap);
  }

  @Test
  public void bitmapOfRange() {
    assertBitmapRange(0, 10); // begin of first container
    assertBitmapRange(0, 1 << 16 - 1); // early full container
    assertBitmapRange(0, 1 << 16); // full first container
    assertBitmapRange(0, 1 << 16 + 1); // full first container + one value the second
    assertBitmapRange(10, 1 << 16); // without first several integers
    assertBitmapRange(1 << 16, (1 << 16) * 2); // full second container
    assertBitmapRange(10, 100); // some integers inside interval
    assertBitmapRange((1 << 16) - 5, (1 << 16) + 7); // first to second container
    assertBitmapRange(0, 100_000); // more than one container
    assertBitmapRange(100_000, 200_000); // second to third container
    assertBitmapRange(200_000, 400_000); // more containers inside
  }

  private static void assertBitmapRange(int start, int end) {
    RoaringBitmap bitmap = RoaringBitmap.bitmapOfRange(start, end);
    assertEquals(end - start, bitmap.getCardinality());
    assertEquals(start, bitmap.first());
    assertEquals(end - 1, bitmap.last());
  }

  @Test
  public void testAddOffsetBitmapAndArrayEdgeCases() {
    BitmapContainer dense = new BitmapContainer();
    for (int v = 0; v < 65536; v += 3) {
      dense.add((char) v);
    }
    dense.add((char) 65535);
    int[] offsets = {0, 1, 63, 64, 100, 15536, 32768, 32769, 61000, 65472, 65535};
    for (int off : offsets) {
      Container[] actual = Util.addOffset(dense, (char) off);
      RoaringBitmap expectedLow = new RoaringBitmap();
      RoaringBitmap expectedHigh = new RoaringBitmap();
      PeekableCharIterator it = dense.getCharIterator();
      while (it.hasNext()) {
        int shifted = it.next() + off;
        if (shifted <= 0xFFFF) {
          expectedLow.add(shifted);
        } else {
          expectedHigh.add(shifted & 0xFFFF);
        }
      }
      assertArrayEquals(expectedLow.toArray(), containerToArray(actual[0]));
      assertArrayEquals(expectedHigh.toArray(), containerToArray(actual[1]));
    }
    // Threshold 4096 (ArrayContainer) vs 4097 (BitmapContainer) on both low and high
    BitmapContainer full = new BitmapContainer(0, 65536);
    Container[] fullZero = Util.addOffset(full, (char) 0);
    assertTrue(
        fullZero[0] instanceof RunContainer && fullZero[0].isFull() && fullZero[1].isEmpty());
    assertTrue(Util.addOffset(full, (char) 4096)[1] instanceof ArrayContainer);
    assertTrue(Util.addOffset(full, (char) 4097)[1] instanceof BitmapContainer);
    assertTrue(Util.addOffset(full, (char) (65536 - 4096))[0] instanceof ArrayContainer);
    assertTrue(Util.addOffset(full, (char) (65536 - 4097))[0] instanceof BitmapContainer);

    // Lazy bitmap (cardinality == -1) must not be mutated and must match eager result
    BitmapContainer lazy = (BitmapContainer) dense.clone();
    lazy.cardinality = -1;
    Container[] fromLazy = Util.addOffset(lazy, (char) 100);
    Container[] fromEager = Util.addOffset(dense, (char) 100);
    assertEquals(-1, lazy.cardinality);
    assertEquals(fromEager[0], fromLazy[0]);
    assertEquals(fromEager[1], fromLazy[1]);

    // Zero offset on oversized backing array, empty, and sparse bitmap
    long[] oversized = Arrays.copyOf(dense.bitmap, 1026);
    oversized[1024] = -1L;
    Container[] zeroOut =
        Util.addOffset(new BitmapContainer(oversized, dense.cardinality), (char) 0);
    assertEquals(dense, zeroOut[0]);
    assertTrue(zeroOut[1].isEmpty());
    assertTrue(Util.addOffset(new BitmapContainer(), (char) 0)[0].isEmpty());
    BitmapContainer sparse = new BitmapContainer(0, 10);
    assertTrue(Util.addOffset(sparse, (char) 0)[0] instanceof ArrayContainer);

    // Empty array and boundary last() + offsets == 0xFFFF / offsets == 0 / first() + offsets ==
    // 0x10000
    Container[] emptyOut = Util.addOffset(new ArrayContainer(), (char) 10);
    assertTrue(emptyOut[0].isEmpty() && emptyOut[1].isEmpty());
    ArrayContainer ac = new ArrayContainer(new char[] {1, 65500});
    Container[] exactEdge = Util.addOffset(ac, (char) 35);
    assertArrayEquals(new int[] {36, 65535}, containerToArray(exactEdge[0]));
    assertTrue(exactEdge[1].isEmpty());
    ArrayContainer maxElem = new ArrayContainer(new char[] {10, 65535});
    assertArrayEquals(
        new int[] {10, 65535}, containerToArray(Util.addOffset(maxElem, (char) 0)[0]));
    Container[] allHigh =
        Util.addOffset(new ArrayContainer(new char[] {100, 200}), (char) (65536 - 100));
    assertTrue(allHigh[0].isEmpty());
    assertArrayEquals(new int[] {0, 100}, containerToArray(allHigh[1]));
  }

  private static int[] containerToArray(Container c) {
    int[] out = new int[c.getCardinality()];
    int idx = 0;
    PeekableCharIterator it = c.getCharIterator();
    while (it.hasNext()) {
      out[idx++] = it.next();
    }
    return out;
  }
}
