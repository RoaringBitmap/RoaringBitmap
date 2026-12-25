/*
 * (c) the authors Licensed under the Apache License, Version 2.0.
 */

package org.roaringbitmap;

import static java.nio.ByteOrder.LITTLE_ENDIAN;

import java.nio.ByteBuffer;

/**
 * The containers of a serialized bitmap, read from a ByteBuffer one at a time so that they can be
 * combined with the containers of a RoaringBitmap without deserializing the whole input.
 *
 * <p>The constructor checks the whole input: it accepts what {@link
 * RoaringArray#deserialize(ByteBuffer)} followed by {@link RoaringArray#validate()} accepts, so
 * that nothing after it can fail because of the input. The caller must not let the buffer change
 * while this object is in use.
 */
final class SerializedContainers {
  // each 16-bit lane of a long holds one value of an array container
  private static final long LANE_HIGH_BITS = 0x8000800080008000L;

  // below this many values, reading them one by one is cheaper than creating a view
  private static final int BULK_THRESHOLD = 32;

  private static final int BITMAP_WORDS = BitmapContainer.MAX_CAPACITY / 64;

  // a slice: the position, limit and byte order of the caller's buffer do not change
  private final ByteBuffer buffer;

  private final int size;

  // where the run flags are, or -1 if the format has none
  private final int runFlagsOffset;

  // where the keys and cardinalities are
  private final int headerOffset;

  // where the content of each container starts
  private final int[] offsets;

  // storage for the containers returned by getTemporaryContainer
  private char[] charBuffer = new char[0];
  private long[] wordBuffer = null;

  /**
   * Checks a serialized bitmap.
   *
   * @param bbf the serialized bitmap, from its position; left unchanged
   * @throws InvalidRoaringFormat if the bytes between the position and the limit do not start with
   *     a valid serialized bitmap
   */
  SerializedContainers(ByteBuffer bbf) {
    buffer = bbf.slice().order(LITTLE_ENDIAN);
    final int limit = buffer.limit();
    checkAvailable(limit, 4);
    final int cookie = buffer.getInt(0);
    final boolean hasRun = (cookie & 0xFFFF) == RoaringArray.SERIAL_COOKIE;
    if (!hasRun && cookie != RoaringArray.SERIAL_COOKIE_NO_RUNCONTAINER) {
      throw new InvalidRoaringFormat("I failed to find one of the right cookies. " + cookie);
    }
    int offset = 4;
    if (hasRun) {
      size = (cookie >>> 16) + 1;
      runFlagsOffset = offset;
      offset += (size + 7) / 8;
    } else {
      checkAvailable(limit - offset, 4);
      size = buffer.getInt(offset);
      runFlagsOffset = -1;
      offset += 4;
      // logically we cannot have more than (1<<16) containers.
      if (size < 0 || size > (1 << 16)) {
        throw new InvalidRoaringFormat("Size too large");
      }
    }
    headerOffset = offset;
    offset += 4 * size;
    if (!hasRun || size >= RoaringArray.NO_OFFSET_THRESHOLD) {
      // the offsets are skipped, as by the deserializer
      offset += 4 * size;
    }
    checkAvailable(limit, offset);

    offsets = new int[size];
    int previousKey = -1;
    for (int k = 0; k < size; ++k) {
      final int key = getKey(k);
      if (key <= previousKey) {
        throw new InvalidRoaringFormat("The keys are not in increasing order");
      }
      previousKey = key;
      if (isRun(k)) {
        checkAvailable(limit - offset, 2);
        final int nbrruns = buffer.getChar(offset);
        offset += 2;
        checkAvailable(limit - offset, 4 * nbrruns);
        checkRuns(offset, nbrruns);
        offsets[k] = offset;
        offset += 4 * nbrruns;
      } else {
        final int cardinality = getCardinality(k);
        offsets[k] = offset;
        if (cardinality > ArrayContainer.DEFAULT_MAX_SIZE) {
          checkAvailable(limit - offset, 8 * BITMAP_WORDS);
          checkBitmap(offset, cardinality);
          offset += 8 * BITMAP_WORDS;
        } else {
          checkAvailable(limit - offset, 2 * cardinality);
          checkArray(offset, cardinality);
          offset += 2 * cardinality;
        }
      }
    }
  }

  private static void checkAvailable(int available, int needed) {
    if (available < needed) {
      throw new InvalidRoaringFormat("The input is truncated");
    }
  }

  /** Checks that the values are strictly increasing, comparing four pairs at a time. */
  private void checkArray(int offset, int cardinality) {
    final ByteBuffer buffer = this.buffer;
    final int last = offset + 2 * cardinality - 2;
    long bad = 0;
    // the loop goes over positions, not indexes: the JIT compiles it better
    for (final int end = last - 8; offset <= end; offset += 8) {
      final long x = buffer.getLong(offset);
      final long y = buffer.getLong(offset + 2);
      // the high bit of a lane is set when x >= y in that lane
      bad |= (x & ~y) | (~(x ^ y) & ((x | LANE_HIGH_BITS) - (y & ~LANE_HIGH_BITS)));
    }
    boolean valid = (bad & LANE_HIGH_BITS) == 0;
    for (; offset < last; offset += 2) {
      valid &= buffer.getChar(offset) < buffer.getChar(offset + 2);
    }
    if (!valid) {
      throw new InvalidRoaringFormat("The values of an array container are not increasing");
    }
  }

  private void checkBitmap(int offset, int cardinality) {
    final ByteBuffer buffer = this.buffer;
    int count = 0;
    for (int k = 0; k < BITMAP_WORDS; ++k) {
      count += Long.bitCount(buffer.getLong(offset + 8 * k));
    }
    if (count != cardinality) {
      throw new InvalidRoaringFormat("The cardinality of a bitmap container is wrong");
    }
  }

  /**
   * Checks that there is a run, and that the runs are sorted, neither overlap nor touch, and end
   * within the container.
   */
  private void checkRuns(int offset, int nbrruns) {
    int bad = nbrruns - 1; // negative if there is no run
    int end = -2;
    final ByteBuffer buffer = this.buffer;
    for (final int limit = offset + 4 * nbrruns; offset < limit; offset += 4) {
      final int run = buffer.getInt(offset);
      final int start = run & 0xFFFF;
      bad |= start - end - 2; // negative unless start >= end + 2
      end = start + (run >>> 16);
    }
    // a run that ends past the container cannot be followed by a valid run: checking the last
    // one is enough
    bad |= 0xFFFF - end;
    if (bad < 0) {
      throw new InvalidRoaringFormat("The runs of a run container are invalid");
    }
  }

  int size() {
    return size;
  }

  char getKey(int k) {
    return buffer.getChar(headerOffset + 4 * k);
  }

  private int getCardinality(int k) {
    return 1 + buffer.getChar(headerOffset + 4 * k + 2);
  }

  private boolean isRun(int k) {
    return runFlagsOffset >= 0 && (buffer.get(runFlagsOffset + k / 8) & (1 << (k % 8))) != 0;
  }

  boolean isBitmap(int k) {
    return !isRun(k) && getCardinality(k) > ArrayContainer.DEFAULT_MAX_SIZE;
  }

  /**
   * Returns a new container, which the caller owns.
   *
   * @param k index of the container
   * @return a copy of the container
   */
  Container getContainer(int k) {
    final int offset = offsets[k];
    if (isRun(k)) {
      final int nbrruns = buffer.getChar(offset - 2);
      return new RunContainer(readChars(offset, 2 * nbrruns, new char[2 * nbrruns]), nbrruns);
    }
    final int cardinality = getCardinality(k);
    if (cardinality > ArrayContainer.DEFAULT_MAX_SIZE) {
      return new BitmapContainer(readWords(offset, new long[BITMAP_WORDS]), cardinality);
    }
    return new ArrayContainer(readChars(offset, cardinality, new char[cardinality]));
  }

  /**
   * Returns a container that is only valid until the next call: its storage is reused. It can be
   * the argument of an operation, but must neither be modified nor kept.
   *
   * @param k index of the container
   * @return the container
   */
  Container getTemporaryContainer(int k) {
    final int offset = offsets[k];
    if (isRun(k)) {
      final int nbrruns = buffer.getChar(offset - 2);
      return new RunContainer(readChars(offset, 2 * nbrruns, temporaryChars(2 * nbrruns)), nbrruns);
    }
    final int cardinality = getCardinality(k);
    if (cardinality > ArrayContainer.DEFAULT_MAX_SIZE) {
      return new BitmapContainer(readWords(offset, temporaryWords()), cardinality);
    }
    // The constructor that takes a cardinality copies the array.
    final ArrayContainer container =
        new ArrayContainer(readChars(offset, cardinality, temporaryChars(cardinality)));
    container.cardinality = cardinality;
    return container;
  }

  private char[] temporaryChars(int length) {
    if (charBuffer.length < length) {
      // An array container never needs more than DEFAULT_MAX_SIZE.
      final int grown = Math.min(2 * charBuffer.length, ArrayContainer.DEFAULT_MAX_SIZE);
      charBuffer = new char[Math.max(length, grown)];
    }
    return charBuffer;
  }

  private long[] temporaryWords() {
    if (wordBuffer == null) {
      wordBuffer = new long[BITMAP_WORDS];
    }
    return wordBuffer;
  }

  private char[] readChars(int offset, int length, char[] destination) {
    if (length < BULK_THRESHOLD) {
      for (int k = 0; k < length; ++k) {
        destination[k] = buffer.getChar(offset + 2 * k);
      }
    } else {
      buffer.position(offset);
      buffer.asCharBuffer().get(destination, 0, length);
    }
    return destination;
  }

  private long[] readWords(int offset, long[] destination) {
    buffer.position(offset);
    buffer.asLongBuffer().get(destination);
    return destination;
  }
}
