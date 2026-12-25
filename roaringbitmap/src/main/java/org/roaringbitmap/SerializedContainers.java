/*
 * (c) the authors Licensed under the Apache License, Version 2.0.
 */

package org.roaringbitmap;

import static java.nio.ByteOrder.LITTLE_ENDIAN;

import java.nio.ByteBuffer;
import java.nio.LongBuffer;

/**
 * The containers of a serialized bitmap, read from a ByteBuffer one at a time so that they can be
 * combined with the containers of a RoaringBitmap without deserializing the whole input.
 *
 * <p>The constructor checks the whole input: it accepts what {@link
 * RoaringArray#deserialize(ByteBuffer)} followed by {@link RoaringArray#validate()} accepts, so
 * that nothing after it can fail because of the input. The caller must not let the buffer change
 * while this object is in use.
 *
 * <p>This class is public only because the longlong package needs it: it is not meant for users,
 * and may change from one version to the next.
 */
public final class SerializedContainers {
  // each 16-bit lane of a long holds one value of an array container
  private static final long LANE_HIGH_BITS = 0x8000800080008000L;

  // below this many values, reading them one by one is cheaper than creating a view
  private static final int BULK_THRESHOLD = 32;

  private static final int BITMAP_WORDS = BitmapContainer.MAX_CAPACITY / 64;

  private static final char[] NO_CHARS = new char[0];

  // a slice: the position, limit and byte order of the caller's buffer do not change
  private final ByteBuffer buffer;

  private final int size;

  // where the run flags are, or -1 if the format has none
  private final int runFlagsOffset;

  // where the keys and cardinalities are
  private final int headerOffset;

  // where the content of each container starts
  private final int[] offsets;

  private final int serializedSize;

  // whose temporaryChars and temporaryWords this object uses: itself, or the first bucket
  private final SerializedContainers storage;

  // storage for the containers returned by getTemporaryContainer
  private char[] temporaryChars = NO_CHARS;
  private long[] temporaryWords = null;

  /**
   * Checks a serialized bitmap.
   *
   * @param bbf the serialized bitmap, from its position; left unchanged
   * @throws InvalidRoaringFormat if the bytes between the position and the limit do not start with
   *     a valid serialized bitmap
   */
  SerializedContainers(ByteBuffer bbf) {
    this(bbf, null, false);
  }

  /**
   * Checks a bucket of the portable 64-bit format. The inputs that are accepted are the same as
   * for a 32-bit bitmap, except that a run container may have no run: the 64-bit deserializers
   * ignore it, see {@link #isEmpty(int)}.
   *
   * @param bbf the serialized bucket, from its position; left unchanged
   * @param previous another bucket or null. Both use the same temporary storage: when an operation
   *     is applied to one, no operation may be in progress on the other
   * @return the containers of the bucket
   * @throws InvalidRoaringFormat if the bytes between the position and the limit do not start with
   *     a valid bucket
   */
  public static SerializedContainers ofBucket(ByteBuffer bbf, SerializedContainers previous) {
    return new SerializedContainers(bbf, previous, true);
  }

  private SerializedContainers(
      ByteBuffer bbf, SerializedContainers previous, boolean allowEmptyContainers) {
    storage = previous == null ? this : previous.storage;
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
        if (nbrruns > 0 || !allowEmptyContainers) {
          checkRuns(offset, nbrruns);
        }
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
    serializedSize = offset;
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
    // with ByteBuffer.getLong, this loop can be several times slower
    buffer.position(offset);
    final LongBuffer words = buffer.asLongBuffer();
    int count = 0;
    for (int k = 0; k < BITMAP_WORDS; ++k) {
      count += Long.bitCount(words.get(k));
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

  /**
   * Returns the number of containers.
   *
   * @return the number of containers
   */
  public int size() {
    return size;
  }

  /**
   * Returns the number of bytes of the serialized bitmap.
   *
   * @return the size in bytes
   */
  public int serializedSize() {
    return serializedSize;
  }

  /**
   * Returns the 16 most significant bits of the values of a container.
   *
   * @param k index of the container
   * @return the key
   */
  public char getKey(int k) {
    return buffer.getChar(headerOffset + 4 * k);
  }

  /**
   * Whether a container has no value, which is only possible in a bucket of the 64-bit format.
   *
   * @param k index of the container
   * @return true if the container is empty
   */
  public boolean isEmpty(int k) {
    return isRun(k) && buffer.getChar(offsets[k] - 2) == 0;
  }

  private int getCardinality(int k) {
    return 1 + buffer.getChar(headerOffset + 4 * k + 2);
  }

  private boolean isRun(int k) {
    return runFlagsOffset >= 0 && (buffer.get(runFlagsOffset + k / 8) & (1 << (k % 8))) != 0;
  }

  private boolean isBitmap(int k) {
    return !isRun(k) && getCardinality(k) > ArrayContainer.DEFAULT_MAX_SIZE;
  }

  /**
   * Computes the union of a container with one of the serialized containers.
   *
   * @param c a container, which may be modified
   * @param k index of the serialized container
   * @return the union: c or a new container, which the caller owns
   */
  public Container or(Container c, int k) {
    if (c.isFull()) {
      return c instanceof BitmapContainer ? RunContainer.full() : c;
    }
    if (isBitmap(k) && !(c instanceof BitmapContainer)) {
      // the result cannot be stored in c, and it can be stored in the copy
      final Container union = getContainer(k).ior(c);
      // unlike the other unions, ior with an array does not convert a full result
      return union.isFull() ? RunContainer.full() : union;
    }
    return c.ior(getTemporaryContainer(k));
  }

  /**
   * Computes the intersection of a container with one of the serialized containers.
   *
   * @param c a container, which may be modified
   * @param k index of the serialized container
   * @return the intersection: c or a new container, which the caller owns
   */
  public Container and(Container c, int k) {
    if (c.isFull()) {
      return getContainer(k);
    }
    if (isBitmap(k) && c instanceof RunContainer) {
      // the result cannot be stored in c, and it can be stored in the copy
      return getContainer(k).iand(c);
    }
    return c.iand(getTemporaryContainer(k));
  }

  /**
   * Computes the difference between a container and one of the serialized containers.
   *
   * @param c a container, which may be modified
   * @param k index of the serialized container
   * @return the difference: c or a new container, which the caller owns
   */
  public Container andNot(Container c, int k) {
    return c.iandNot(getTemporaryContainer(k));
  }

  /**
   * Computes the symmetric difference between a container and one of the serialized containers.
   *
   * @param c a container, which may be modified
   * @param k index of the serialized container
   * @return the symmetric difference: c or a new container, which the caller owns
   */
  public Container xor(Container c, int k) {
    if (isBitmap(k) && !(c instanceof BitmapContainer)) {
      // the result cannot be stored in c, and it can be stored in the copy
      return getContainer(k).ixor(c);
    }
    return c.ixor(getTemporaryContainer(k));
  }

  /**
   * Returns a new container, which the caller owns.
   *
   * @param k index of the container
   * @return a copy of the container
   */
  public Container getContainer(int k) {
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
  private Container getTemporaryContainer(int k) {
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
    if (storage.temporaryChars.length < length) {
      // An array container never needs more than DEFAULT_MAX_SIZE.
      final int grown =
          Math.min(2 * storage.temporaryChars.length, ArrayContainer.DEFAULT_MAX_SIZE);
      storage.temporaryChars = new char[Math.max(length, grown)];
    }
    return storage.temporaryChars;
  }

  private long[] temporaryWords() {
    if (storage.temporaryWords == null) {
      storage.temporaryWords = new long[BITMAP_WORDS];
    }
    return storage.temporaryWords;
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
