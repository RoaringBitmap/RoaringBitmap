package org.roaringbitmap;

/**
 * Shared implementation of descending batch iteration over array, bitmap and run containers.
 *
 * <p>This class is an implementation detail of {@link RoaringBitmap#getReverseBatchIterator()}
 * and {@link org.roaringbitmap.buffer.ImmutableRoaringBitmap#getReverseBatchIterator()}. It is
 * public only so that the heap and buffer implementations, which live in different packages, can
 * share it; it is not meant to be extended by users.
 *
 * <p>Subclasses expose the current container through the abstract accessors below and must call
 * {@link #init()} at the end of their constructor.
 */
public abstract class ReverseBatchIteratorBase implements BatchIterator {
  /** No current container: iteration is over. */
  protected static final int NONE = 0;

  /** The current container is an array container. */
  protected static final int ARRAY = 1;

  /** The current container is a bitmap container. */
  protected static final int BITMAP = 2;

  /** The current container is a run container. */
  protected static final int RUN = 3;

  private int kind;
  private int key;
  // index of the next array value, bitmap word or run
  private int position;
  // remaining bits of the current bitmap word
  private long word;
  // next value of the current run
  private int cursor;

  protected ReverseBatchIteratorBase() {}

  /** @return whether the subclass points to a container */
  protected abstract boolean hasContainer();

  /** @return the 16-bit key of the container the subclass points to, without loading it */
  protected abstract int containerKey();

  /** Moves the subclass to the preceding container, without loading it. */
  protected abstract void previousContainer();

  /**
   * Loads the container the subclass points to; only called when {@link #hasContainer()}.
   *
   * @return the kind of the container: {@link #ARRAY}, {@link #BITMAP} or {@link #RUN}
   */
  protected abstract int loadContainer();

  /** @return the cardinality of the loaded array container */
  protected abstract int arrayCardinality();

  /** @return the value at index in the loaded array container */
  protected abstract char arrayValue(int index);

  /**
   * Searches the loaded array container.
   *
   * @return the result of an unsigned binary search for value in [0, end)
   */
  protected abstract int arraySearch(int end, char value);

  /** @return the word at index in the loaded bitmap container */
  protected abstract long bitmapWord(int index);

  /** @return the number of runs in the loaded run container */
  protected abstract int numberOfRuns();

  /** @return the start of the run at index in the loaded run container */
  protected abstract int runStart(int index);

  /** @return the last value of the run at index in the loaded run container */
  protected abstract int runEnd(int index);

  /** Positions the iterator on the last value of the current container. */
  protected final void init() {
    if (!hasContainer()) {
      kind = NONE;
      return;
    }
    key = containerKey() << 16;
    kind = loadContainer();
    switch (kind) {
      case ARRAY:
        position = arrayCardinality() - 1;
        break;
      case BITMAP:
        position = 1023;
        word = bitmapWord(position);
        break;
      default:
        position = numberOfRuns() - 1;
        cursor = runEnd(position);
    }
  }

  private void moveToPreviousContainer() {
    previousContainer();
    init();
  }

  private boolean ready() {
    while (kind != NONE) {
      if (kind == BITMAP) {
        while (word == 0 && position > 0) {
          word = bitmapWord(--position);
        }
        if (word != 0) {
          return true;
        }
      } else if (position >= 0) {
        return true;
      }
      moveToPreviousContainer();
    }
    return false;
  }

  @Override
  public boolean hasNext() {
    return ready();
  }

  @Override
  public int nextBatch(int[] buffer) {
    int used = 0;
    while (used < buffer.length && ready()) {
      if (kind == ARRAY) {
        int count = Math.min(buffer.length - used, position + 1);
        for (int i = 0; i < count; i++) {
          buffer[used++] = key | arrayValue(position--);
        }
      } else if (kind == BITMAP) {
        while (word != 0 && used < buffer.length) {
          int bit = 63 - Long.numberOfLeadingZeros(word);
          buffer[used++] = key | (position << 6) | bit;
          word ^= 1L << bit;
        }
      } else {
        int start = runStart(position);
        int count = Math.min(buffer.length - used, cursor - start + 1);
        for (int i = 0; i < count; i++) {
          buffer[used++] = key | cursor--;
        }
        if (cursor < start && --position >= 0) {
          cursor = runEnd(position);
        }
      }
    }
    return used;
  }

  /** Skips unsigned values greater than target, never rewinding. */
  @Override
  public void advanceIfNeeded(int target) {
    int high = target >>> 16;
    if (kind != NONE && (key >>> 16) > high) {
      // compare keys first so that skipped containers are never loaded
      do {
        previousContainer();
      } while (hasContainer() && containerKey() > high);
      init();
    }
    if (!ready() || (key >>> 16) != high) {
      return;
    }
    int low = target & 0xFFFF;
    if (kind == ARRAY) {
      int found = arraySearch(position + 1, (char) low);
      position = found < 0 ? -found - 2 : found;
    } else if (kind == BITMAP) {
      int targetWord = low >>> 6;
      if (targetWord < position) {
        position = targetWord;
        word = bitmapWord(position);
      }
      if (targetWord == position) {
        word &= -1L >>> (63 - (low & 63));
      }
    } else {
      while (position >= 0 && runStart(position) > low) {
        --position;
      }
      if (position >= 0) {
        cursor = Math.min(cursor, Math.min(low, runEnd(position)));
      }
    }
  }

  @Override
  public ReverseBatchIteratorBase clone() {
    try {
      return (ReverseBatchIteratorBase) super.clone();
    } catch (CloneNotSupportedException e) {
      throw new IllegalStateException(e);
    }
  }
}
