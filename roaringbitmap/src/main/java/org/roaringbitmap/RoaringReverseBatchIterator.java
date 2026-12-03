package org.roaringbitmap;

/**
 * Iterates over batches in descending unsigned integer order.
 * The bitmap must not be modified during iteration.
 */
final class RoaringReverseBatchIterator extends ReverseBatchIteratorBase {
  private final RoaringArray containers;
  private int containerIndex;
  private Container container;
  private char[] array;
  private long[] words;
  private RunContainer runs;

  RoaringReverseBatchIterator(RoaringArray containers) {
    this.containers = containers;
    this.containerIndex = containers.size() - 1;
    init();
  }

  @Override
  protected boolean hasContainer() {
    return containerIndex >= 0;
  }

  @Override
  protected int loadContainer() {
    container = containers.getContainerAtIndex(containerIndex);
    if (container instanceof ArrayContainer) {
      array = ((ArrayContainer) container).content;
      return ARRAY;
    }
    if (container instanceof BitmapContainer) {
      words = ((BitmapContainer) container).bitmap;
      return BITMAP;
    }
    runs = (RunContainer) container;
    return RUN;
  }

  @Override
  protected void previousContainer() {
    --containerIndex;
  }

  @Override
  protected int containerKey() {
    return containers.getKeyAtIndex(containerIndex);
  }

  @Override
  protected int arrayCardinality() {
    return container.getCardinality();
  }

  @Override
  protected char arrayValue(int index) {
    return array[index];
  }

  @Override
  protected int arraySearch(int end, char value) {
    return Util.unsignedBinarySearch(array, 0, end, value);
  }

  @Override
  protected long bitmapWord(int index) {
    return words[index];
  }

  @Override
  protected int numberOfRuns() {
    return runs.numberOfRuns();
  }

  @Override
  protected int runStart(int index) {
    return runs.getValue(index);
  }

  @Override
  protected int runEnd(int index) {
    return runs.getValue(index) + runs.getLength(index);
  }

  @Override
  public RoaringReverseBatchIterator clone() {
    return (RoaringReverseBatchIterator) super.clone();
  }
}
