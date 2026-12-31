package org.roaringbitmap;

/**
 * Wrapper to use an IntConsumer where a RelativeRangeConsumer is expected.
 */
public class IntConsumerRelativeRangeAdapter implements RelativeRangeConsumer {
  final int start;
  final IntConsumer absolutePositionConsumer;

  public IntConsumerRelativeRangeAdapter(int start, final IntConsumer lc) {
    this.start = start;
    this.absolutePositionConsumer = lc;
  }

  @Override
  public void acceptPresent(int relativePos) {
    absolutePositionConsumer.accept(start + relativePos);
  }

  @Override
  public void acceptAbsent(int relativePos) {
    // nothing to do
  }

  @Override
  public void acceptAllPresent(int relativeFrom, int relativeTo) {
    // Walk by length so an exclusive end of 2^31 or 2^32 is not dropped.
    int pos = start + relativeFrom;
    int count = relativeTo - relativeFrom;
    for (int i = 0; i < count; i++) {
      absolutePositionConsumer.accept(pos);
      pos++;
    }
  }

  @Override
  public void acceptAllAbsent(int relativeFrom, int relativeTo) {
    // nothing to do
  }
}
