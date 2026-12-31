package org.roaringbitmap.buffer;

import org.roaringbitmap.ReverseBatchIteratorBase;

import java.nio.CharBuffer;
import java.nio.LongBuffer;

/**
 * Iterates over batches in descending unsigned integer order.
 * The bitmap must not be modified during iteration.
 */
final class RoaringReverseBatchIterator extends ReverseBatchIteratorBase {
  private MappeableContainerPointer containers;
  private MappeableContainer container;
  private CharBuffer array;
  private LongBuffer words;
  private MappeableRunContainer runs;

  RoaringReverseBatchIterator(MappeableContainerPointer containers) {
    this.containers = containers;
    init();
  }

  @Override
  protected boolean hasContainer() {
    return containers != null && containers.hasContainer();
  }

  @Override
  protected int loadContainer() {
    container = containers.getContainer();
    if (container instanceof MappeableArrayContainer) {
      array = ((MappeableArrayContainer) container).content;
      return ARRAY;
    }
    if (container instanceof MappeableBitmapContainer) {
      words = ((MappeableBitmapContainer) container).bitmap;
      return BITMAP;
    }
    runs = (MappeableRunContainer) container;
    return RUN;
  }

  @Override
  protected void previousContainer() {
    containers.previous();
  }

  @Override
  protected int containerKey() {
    return containers.key();
  }

  @Override
  protected int arrayCardinality() {
    return container.getCardinality();
  }

  @Override
  protected char arrayValue(int index) {
    return array.get(index);
  }

  @Override
  protected int arraySearch(int end, char value) {
    return BufferUtil.unsignedBinarySearch(array, 0, end, value);
  }

  @Override
  protected long bitmapWord(int index) {
    return words.get(index);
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
    RoaringReverseBatchIterator copy = (RoaringReverseBatchIterator) super.clone();
    copy.containers = containers == null ? null : containers.clone();
    return copy;
  }
}
