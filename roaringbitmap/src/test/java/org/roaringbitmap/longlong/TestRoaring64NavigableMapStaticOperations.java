package org.roaringbitmap.longlong;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.roaringbitmap.BitmapDataProvider;
import org.roaringbitmap.BitmapDataProviderSupplier;
import org.roaringbitmap.RoaringBitmap;
import org.roaringbitmap.RoaringBitmapSupplier;
import org.roaringbitmap.buffer.MutableRoaringBitmapSupplier;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.lang.reflect.Proxy;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Stream;

public class TestRoaring64NavigableMapStaticOperations {
  static Stream<Arguments> configurations() {
    return Stream.of(new RoaringBitmapSupplier(), new MutableRoaringBitmapSupplier())
        .flatMap(
            supplier ->
                Stream.of(false, true)
                    .flatMap(
                        signed ->
                            Stream.of(false, true)
                                .map(cache -> Arguments.of(supplier, signed, cache))));
  }

  private static Roaring64NavigableMap bitmap(
      BitmapDataProviderSupplier supplier, boolean signed, boolean cache) {
    Roaring64NavigableMap bitmap = new Roaring64NavigableMap(signed, cache, supplier);
    bitmap.addLong(1);
    bitmap.addLong(-1);
    bitmap.addRange(1L << 32, (1L << 32) + 10000);
    for (int low = 0; low < 10000; low += 2) {
      bitmap.addLong((2L << 32) + low);
    }
    bitmap.runOptimize();
    bitmap.getLongCardinality();
    return bitmap;
  }

  @ParameterizedTest
  @MethodSource("configurations")
  void andNotCopiesUnmatchedBuckets(
      BitmapDataProviderSupplier supplier, boolean signed, boolean cache) {
    Roaring64NavigableMap left = bitmap(supplier, signed, cache);
    Roaring64NavigableMap right = new Roaring64NavigableMap(signed, cache, supplier);
    right.addLong((3L << 32) + 7);
    left.addLong((3L << 32) + 7);
    left.addLong((3L << 32) + 8);
    long[] leftBefore = left.toArray();
    long[] rightBefore = right.toArray();

    Roaring64NavigableMap result = Roaring64NavigableMap.andNot(left, right);
    long[] expected = Arrays.stream(leftBefore).filter(v -> !right.contains(v)).toArray();
    // Static operations on distinct operands return unsigned-ordered results.
    assertArrayEquals(
        Arrays.stream(expected).filter(v -> v >= 0).toArray(),
        Arrays.stream(result.toArray()).filter(v -> v >= 0).toArray());
    assertEquals(expected.length, result.getLongCardinality());
    assertEquals(-1L, result.last());
    assertFalse(result.contains((3L << 32) + 7));

    // Mutate array, run and bitmap containers, as well as the shared-key result.
    result.addLong(99);
    result.removeLong(1);
    result.removeLong((1L << 32) + 500);
    result.addLong((1L << 32) + 10001);
    result.flip((2L << 32) + 1);
    result.removeLong(-1L);
    result.addLong((3L << 32) + 9);
    assertArrayEquals(leftBefore, left.toArray());
    assertArrayEquals(rightBefore, right.toArray());
    assertEquals(leftBefore.length, left.getLongCardinality());
    assertEquals(rightBefore.length, right.getLongCardinality());

    long[] resultBefore = result.toArray();
    left.addLong(100);
    left.removeLong((1L << 32) + 501);
    right.addLong((3L << 32) + 10);
    assertArrayEquals(resultBefore, result.toArray());
    assertEquals(resultBefore.length, result.getLongCardinality());
    for (int i = 0; i < resultBefore.length; i++) {
      assertEquals(resultBefore[i], result.select(i));
    }
  }

  @ParameterizedTest
  @MethodSource("configurations")
  void shortcutsCopyOperands(BitmapDataProviderSupplier supplier, boolean signed, boolean cache) {
    for (int operation = 0; operation < 5; operation++) {
      for (boolean empty : new boolean[] {false, true}) {
        Roaring64NavigableMap input = bitmap(supplier, signed, cache);
        if (empty) {
          input.clear();
        }
        long[] before = input.toArray();
        Roaring64NavigableMap result;
        switch (operation) {
          case 0:
            result = Roaring64NavigableMap.or(input, null);
            break;
          case 1:
            result = Roaring64NavigableMap.or(null, input);
            break;
          case 2:
            result = Roaring64NavigableMap.or(input, input);
            break;
          case 3:
            result = Roaring64NavigableMap.and(input, input);
            break;
          default:
            result = Roaring64NavigableMap.andNot(input, null);
        }
        assertNotSame(input, result);
        assertArrayEquals(before, result.toArray());
        assertEquals(before.length, result.getLongCardinality());
        assertEquals(cache && !empty, result.getSortedCumulatedCardinality().length > 0);
        result.addLong(99);
        result.addLong(8L << 32);
        assertEquals(supplier.newEmpty().getClass(), result.getHighToBitmap().get(8).getClass());
        result.removeLong(-1L);
        assertArrayEquals(before, input.toArray());
        long[] resultBefore = result.toArray();
        input.addLong(100);
        input.clear();
        input.addLong(101);
        assertArrayEquals(resultBefore, result.toArray());
      }
    }
  }

  @Test
  void andNotCopiesCustomProviders() {
    BitmapDataProviderSupplier supplier =
        () -> {
          RoaringBitmap delegate = new RoaringBitmap();
          return (BitmapDataProvider)
              Proxy.newProxyInstance(
                  BitmapDataProvider.class.getClassLoader(),
                  new Class<?>[] {BitmapDataProvider.class},
                  (proxy, method, args) -> method.invoke(delegate, args));
        };
    Roaring64NavigableMap input = new Roaring64NavigableMap(supplier);
    long[] before = {1, Long.MIN_VALUE, -1};
    input.add(before);
    Roaring64NavigableMap[] results = {
      Roaring64NavigableMap.andNot(input, new Roaring64NavigableMap()),
      Roaring64NavigableMap.andNot(input, null),
      Roaring64NavigableMap.or(null, input),
      Roaring64NavigableMap.or(input, null),
      Roaring64NavigableMap.or(input, input),
      Roaring64NavigableMap.and(input, input)
    };
    for (Roaring64NavigableMap result : results) {
      assertArrayEquals(before, result.toArray());
      assertEquals(
          input.getHighToBitmap().get(0).getClass(), result.getHighToBitmap().get(0).getClass());
      result.addLong(99);
      assertArrayEquals(before, input.toArray());
      input.addLong(100);
      assertFalse(result.contains(100));
      input.removeLong(100);
    }
  }

  @Test
  void andNotResultDoesNotChangeRetainedInputIterator() throws Exception {
    Roaring64NavigableMap input = Roaring64NavigableMap.bitmapOf(1, 3);
    Roaring64NavigableMap result =
        Roaring64NavigableMap.andNot(input, Roaring64NavigableMap.bitmapOf(1L << 32));
    CountDownLatch ready = new CountDownLatch(1);
    CountDownLatch changed = new CountDownLatch(1);
    ExecutorService executor = Executors.newSingleThreadExecutor();
    try {
      Future<long[]> observed =
          executor.submit(
              () -> {
                LongIterator iterator = input.getLongIterator();
                ready.countDown();
                changed.await();
                long[] values = new long[2];
                for (int i = 0; i < values.length; i++) {
                  values[i] = iterator.next();
                }
                return values;
              });
      ready.await();
      result.addLong(2);
      changed.countDown();
      assertArrayEquals(new long[] {1, 3}, observed.get());
    } finally {
      changed.countDown();
      executor.shutdownNow();
    }
  }

  @Test
  void nullAndEmptyResults() {
    assertNull(Roaring64NavigableMap.or(null, null));
    assertNull(Roaring64NavigableMap.and(null, null));
    assertEquals(0, Roaring64NavigableMap.andNot(null, null).getLongCardinality());
    Roaring64NavigableMap input = Roaring64NavigableMap.bitmapOf(1);
    assertEquals(0, Roaring64NavigableMap.and(null, input).getLongCardinality());
    assertEquals(0, Roaring64NavigableMap.and(input, null).getLongCardinality());
    assertEquals(0, Roaring64NavigableMap.andNot(null, input).getLongCardinality());
    Roaring64NavigableMap result = Roaring64NavigableMap.andNot(input, input);
    result.addLong(2);
    assertArrayEquals(new long[] {1}, input.toArray());
  }
}
