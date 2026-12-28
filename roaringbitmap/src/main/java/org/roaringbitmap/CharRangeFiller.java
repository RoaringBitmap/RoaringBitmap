package org.roaringbitmap;

/**
 * Provides more performant way to fill char array by chars with consecutive codes.
 * Preallocated table takes 128 kB of memory.
 */
public final class CharRangeFiller {
  public static final int MIN_COPY = 14;

  private static final class Table {
    static final char[] VALUES = new char[Character.MAX_VALUE + 1];

    static {
      for (int i = 0; i < VALUES.length; i++) {
        VALUES[i] = (char) i;
      }
    }
  }

  private CharRangeFiller() {}

  /** Fills array by subsequent values. It is caller responsibility to provide values within
   * char interval, otherwise the behavior is undefined.
   *
   * @param a char array
   * @param pos initial position to be filled to
   * @param from initial written value
   * @param to last written value
   */
  public static void fill(char[] a, int pos, int from, int to) {
    final int n = to - from;
    if (n >= MIN_COPY) {
      System.arraycopy(Table.VALUES, from, a, pos, n);
    } else {
      for (int i = 0; i < n; i++) {
        a[pos + i] = (char) (from + i);
      }
    }
  }
}
