package org.roaringbitmap.buffer;

/**
 * This class enables accessing/executing not-public methods.
 * Its usage should be reserved to very specific cases, and
 * given should not be considered as part of the official API.
 */
@Deprecated
public class MutableRoaringBitmapPrivate {

  public static void naivelazyor(MutableRoaringBitmap x1, MutableRoaringBitmap x2) {
    x1.naivelazyor(x2);
  }

  public static void repairAfterLazy(MutableRoaringBitmap r) {
    r.repairAfterLazy();
  }

  /**
   * Intersection cardinality as a long. {@link ImmutableRoaringBitmap#andCardinality} stores the
   * sum in an int, so a high of 2^31 or more common values becomes negative and a full high
   * becomes zero.
   */
  public static long andCardinality(ImmutableRoaringBitmap x1, ImmutableRoaringBitmap x2) {
    long answer = 0;
    int pos1 = 0, pos2 = 0;
    final int length1 = x1.highLowContainer.size(), length2 = x2.highLowContainer.size();

    while (pos1 < length1 && pos2 < length2) {
      final char s1 = x1.highLowContainer.getKeyAtIndex(pos1);
      final char s2 = x2.highLowContainer.getKeyAtIndex(pos2);
      if (s1 == s2) {
        answer +=
            x1.highLowContainer
                .getContainerAtIndex(pos1)
                .andCardinality(x2.highLowContainer.getContainerAtIndex(pos2));
        ++pos1;
        ++pos2;
      } else if (s1 < s2) {
        pos1 = x1.highLowContainer.advanceUntil(s2, pos1);
      } else {
        pos2 = x2.highLowContainer.advanceUntil(s1, pos2);
      }
    }
    return answer;
  }
}
