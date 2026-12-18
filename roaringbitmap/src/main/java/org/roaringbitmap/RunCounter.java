/*
 * (c) the authors Licensed under the Apache License, Version 2.0.
 */

package org.roaringbitmap;

import java.util.Locale;

/**
 * Counts the runs in a bitmap, with an implementation chosen for the current architecture. Store
 * the choice in a static final field (see {@link #forCurrentArchitecture()}) so that the JIT
 * compiler treats it as a constant and inlines the implementation.
 */
enum RunCounter {
  /**
   * Counts run starts with {@link Long#bitCount(long)}, which compiles to a single instruction on
   * x86 ({@code popcnt}). Blocks of 8 empty words are skipped: OR-ing 8 words is cheaper than
   * counting them and, unlike a per-word check, adds no unpredictable branch.
   */
  BITCOUNT {
    @Override
    int countRuns(int limit, long... bitmap) {
      final long[] b = bitmap;
      int numRuns = 0;
      long carry = 0; // top bit of the previous word
      for (int i = 0; i + 8 <= b.length; i += 8) {
        long w0 = b[i];
        long w1 = b[i + 1];
        long w2 = b[i + 2];
        long w3 = b[i + 3];
        long w4 = b[i + 4];
        long w5 = b[i + 5];
        long w6 = b[i + 6];
        long w7 = b[i + 7];
        if ((w0 | w1 | w2 | w3 | w4 | w5 | w6 | w7) == 0) {
          carry = 0;
          continue;
        }
        numRuns +=
            Long.bitCount(w0 & ~((w0 << 1) | carry))
                + Long.bitCount(w1 & ~((w1 << 1) | (w0 >>> 63)))
                + Long.bitCount(w2 & ~((w2 << 1) | (w1 >>> 63)))
                + Long.bitCount(w3 & ~((w3 << 1) | (w2 >>> 63)))
                + Long.bitCount(w4 & ~((w4 << 1) | (w3 >>> 63)))
                + Long.bitCount(w5 & ~((w5 << 1) | (w4 >>> 63)))
                + Long.bitCount(w6 & ~((w6 << 1) | (w5 >>> 63)))
                + Long.bitCount(w7 & ~((w7 << 1) | (w6 >>> 63)));
        carry = w7 >>> 63;
        if (numRuns > limit) {
          return numRuns;
        }
      }
      return numRuns;
    }
  },
  /**
   * Counts run starts with a SWAR popcount in general purpose registers. On aarch64, C2 compiles
   * {@link Long#bitCount(long)} to a round trip through a vector register ({@code mov v.d[0], x;
   * cnt; addv; mov x, v.d[0]}) whose insert depends on the register's previous value, so
   * consecutive popcounts serialise on that register; this avoids it. Blocks of 8 empty or 8 full
   * words are counted without the popcount, checked once per block rather than per word, so that
   * a mix of empty, full and other words doesn't cost a mispredicted branch per word.
   */
  SWAR {
    @Override
    int countRuns(int limit, long... bitmap) {
      final long[] b = bitmap;
      int numRuns = 0;
      long carry = 0; // top bit of the previous word
      for (int i = 0; i + 8 <= b.length; i += 8) {
        long w0 = b[i];
        long w1 = b[i + 1];
        long w2 = b[i + 2];
        long w3 = b[i + 3];
        long w4 = b[i + 4];
        long w5 = b[i + 5];
        long w6 = b[i + 6];
        long w7 = b[i + 7];
        if ((w0 | w1 | w2 | w3 | w4 | w5 | w6 | w7) == 0) {
          // no run starts in the block, and none continues into the next block
          carry = 0;
          continue;
        }
        if ((w0 & w1 & w2 & w3 & w4 & w5 & w6 & w7) == 0xFFFF_FFFF_FFFF_FFFFL) {
          // one run starts at the block's first bit, unless it continues from the previous block
          numRuns += (int) (carry ^ 1);
          carry = 1;
          continue;
        }
        // byte counts of 8 words are summed (at most 64 per byte) before a horizontal sum
        long acc = 0;
        for (int j = i; j < i + 8; j++) {
          long w = b[j];
          long x = w & ~((w << 1) | carry);
          carry = w >>> 63;
          x = x - ((x >>> 1) & 0x5555555555555555L);
          x = (x & 0x3333333333333333L) + ((x >>> 2) & 0x3333333333333333L);
          acc += (x + (x >>> 4)) & 0x0F0F0F0F0F0F0F0FL;
        }
        // fold into 16 bit lanes first: the block's total can exceed 255
        acc = (acc & 0x00FF00FF00FF00FFL) + ((acc >>> 8) & 0x00FF00FF00FF00FFL);
        numRuns += (int) ((acc * 0x0001000100010001L) >>> 48);
        if (numRuns > limit) {
          return numRuns;
        }
      }
      return numRuns;
    }
  };

  /**
   * Counts the runs, but may stop counting and return a partial count once it exceeds limit. Any
   * returned value greater than limit is a lower bound on the number of runs; otherwise it is
   * exact.
   *
   * <p>Counts run starts: set bits whose preceding bit (possibly the top bit of the previous word)
   * is clear, so that a single pass gives the exact count. The limit is checked once per block of
   * 8 words.
   *
   * @param limit number of runs beyond which counting is pointless
   * @param bitmap the words of the bitmap; the length must be a multiple of 8
   * @return the number of runs, or a lower bound greater than limit
   */
  abstract int countRuns(int limit, long... bitmap);

  /**
   * @return the implementation which performs best on the current architecture
   */
  static RunCounter forCurrentArchitecture() {
    String arch;
    try {
      arch = System.getProperty("os.arch");
    } catch (SecurityException e) {
      arch = null;
    }
    return forArchitecture(arch);
  }

  static RunCounter forArchitecture(String arch) {
    if (arch != null) {
      String normalized = arch.toLowerCase(Locale.ROOT);
      if (normalized.equals("aarch64") || normalized.equals("arm64")) {
        return SWAR;
      }
    }
    return BITCOUNT;
  }
}
