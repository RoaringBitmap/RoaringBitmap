package org.roaringbitmap;

/**
 * Adapts a {@link PeekableIntIterator} to the {@link BatchIterator} interface. Batches follow the
 * order of the wrapped iterator, and advanceIfNeeded delegates to it.
 */
final class PeekableIntIteratorBatchIterator implements BatchIterator {
  private PeekableIntIterator iterator;

  PeekableIntIteratorBatchIterator(PeekableIntIterator iterator) {
    this.iterator = iterator;
  }

  @Override
  public int nextBatch(int[] buffer) {
    int used = 0;
    while (used < buffer.length && iterator.hasNext()) {
      buffer[used++] = iterator.next();
    }
    return used;
  }

  @Override
  public boolean hasNext() {
    return iterator.hasNext();
  }

  @Override
  public void advanceIfNeeded(int target) {
    iterator.advanceIfNeeded(target);
  }

  @Override
  public PeekableIntIteratorBatchIterator clone() {
    try {
      PeekableIntIteratorBatchIterator copy = (PeekableIntIteratorBatchIterator) super.clone();
      copy.iterator = iterator.clone();
      return copy;
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException(e);
    }
  }
}
