package org.roaringbitmap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.SplittableRandom;
import java.util.stream.Stream;

public class RunCounterTest {

  private static final int WORDS = 1024;

  public static Stream<Arguments> bitmaps() {
    SplittableRandom random = new SplittableRandom(42);
    List<long[]> bitmaps = new ArrayList<>();
    bitmaps.add(new long[WORDS]);
    long[] full = new long[WORDS];
    Arrays.fill(full, -1L);
    bitmaps.add(full);
    // every other bit: 32 runs per word, 256 per 8-word block, more than a byte can hold
    long[] alternating = new long[WORDS];
    Arrays.fill(alternating, 0x5555555555555555L);
    bitmaps.add(alternating);
    long[] alternatingHigh = new long[WORDS];
    Arrays.fill(alternatingHigh, 0xAAAAAAAAAAAAAAAAL);
    bitmaps.add(alternatingHigh);
    // runs which cross word and block boundaries
    long[] boundaries = new long[WORDS];
    for (int i = 0; i < WORDS; i++) {
      boundaries[i] = i % 3 == 0 ? 0x8000000000000001L : (i % 3 == 1 ? 1L : 0L);
    }
    bitmaps.add(boundaries);
    // empty and full words next to each other and to words with the top or bottom bit set
    long[] words = {0L, -1L, 0x8000000000000000L, 1L, 0x7FFFFFFFFFFFFFFFL, 0xFFFFFFFFFFFFFFFEL};
    for (int i = 0; i < 10; i++) {
      long[] mixed = new long[WORDS];
      for (int j = 0; j < WORDS; j++) {
        mixed[j] = random.nextInt(4) == 0 ? random.nextLong() : words[random.nextInt(words.length)];
      }
      bitmaps.add(mixed);
    }
    // whole blocks of 8 empty or 8 full words next to each other and to blocks of mixed words
    for (int i = 0; i < 10; i++) {
      long[] blocks = new long[WORDS];
      for (int block = 0; block < WORDS; block += 8) {
        int kind = random.nextInt(3);
        for (int j = block; j < block + 8; j++) {
          blocks[j] = kind == 0 ? 0L : kind == 1 ? -1L : words[random.nextInt(words.length)];
        }
      }
      bitmaps.add(blocks);
    }
    for (int i = 0; i < 20; i++) {
      long[] nearlyFull = new long[WORDS];
      Arrays.fill(nearlyFull, -1L);
      for (int gap = 0; gap < 1 + random.nextInt(100); gap++) {
        int bit = random.nextInt(WORDS * 64);
        nearlyFull[bit >>> 6] &= ~(1L << bit);
      }
      bitmaps.add(nearlyFull);
      long[] sparse = new long[WORDS];
      for (int bit = 0; bit < random.nextInt(5000); bit++) {
        int position = random.nextInt(WORDS * 64);
        sparse[position >>> 6] |= 1L << position;
      }
      bitmaps.add(sparse);
      long[] dense = new long[WORDS];
      for (int j = 0; j < WORDS; j++) {
        dense[j] = random.nextLong();
      }
      bitmaps.add(dense);
      long[] runs = new long[WORDS];
      for (int run = 0; run < random.nextInt(2000); run++) {
        int start = random.nextInt(WORDS * 64);
        int end = Math.min(WORDS * 64, start + 1 + random.nextInt(200));
        Util.setBitmapRange(runs, start, end);
      }
      bitmaps.add(runs);
    }
    return Stream.of(RunCounter.values())
        .flatMap(counter -> bitmaps.stream().map(bitmap -> Arguments.of(counter, bitmap)));
  }

  @ParameterizedTest
  @MethodSource("bitmaps")
  public void countsAllRunsWithoutLimit(RunCounter counter, long[] bitmap) {
    assertEquals(naiveRunCount(bitmap), counter.countRuns(Integer.MAX_VALUE, bitmap));
  }

  @ParameterizedTest
  @MethodSource("bitmaps")
  public void exactUpToLimitAndLowerBoundBeyondIt(RunCounter counter, long[] bitmap) {
    int expected = naiveRunCount(bitmap);
    for (int limit : new int[] {0, 1, 100, 2047, expected - 1, expected, expected + 1}) {
      if (limit < 0) {
        continue;
      }
      int count = counter.countRuns(limit, bitmap);
      if (expected <= limit) {
        assertEquals(expected, count);
      } else {
        assertTrue(count > limit && count <= expected, counter + " limit " + limit + ": " + count);
      }
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"aarch64", "AARCH64", "arm64"})
  public void swarOnAarch64(String arch) {
    assertEquals(RunCounter.SWAR, RunCounter.forArchitecture(arch));
  }

  @ParameterizedTest
  @ValueSource(strings = {"amd64", "x86_64", "x86", "ppc64le", "s390x", "riscv64", ""})
  public void bitCountElsewhere(String arch) {
    assertEquals(RunCounter.BITCOUNT, RunCounter.forArchitecture(arch));
  }

  @Test
  public void bitCountWhenArchitectureUnknown() {
    assertEquals(RunCounter.BITCOUNT, RunCounter.forArchitecture(null));
  }

  private static int naiveRunCount(long[] bitmap) {
    int runs = 0;
    boolean previous = false;
    for (int bit = 0; bit < bitmap.length * 64; bit++) {
      boolean set = (bitmap[bit >>> 6] & (1L << bit)) != 0;
      if (set && !previous) {
        runs++;
      }
      previous = set;
    }
    return runs;
  }
}
