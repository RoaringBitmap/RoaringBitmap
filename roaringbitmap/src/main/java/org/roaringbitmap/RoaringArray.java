/*
 * (c) the authors Licensed under the Apache License, Version 2.0.
 */

package org.roaringbitmap;

import static java.nio.ByteOrder.LITTLE_ENDIAN;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.Externalizable;
import java.io.IOException;
import java.io.ObjectInput;
import java.io.ObjectOutput;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.LongBuffer;
import java.util.Arrays;
import java.util.NoSuchElementException;

/**
 * Specialized array to store the containers used by a RoaringBitmap. This is not meant to be used
 * by end users.
 */
public final class RoaringArray implements Cloneable, Externalizable, AppendableStorage<Container> {
  static final char SERIAL_COOKIE_NO_RUNCONTAINER = 12346;
  static final char SERIAL_COOKIE = 12347;
  static final int NO_OFFSET_THRESHOLD = 4;

  // bumped serialVersionUID with runcontainers, so default serialization
  // will not work...
  private static final long serialVersionUID = 8L;

  static final int INITIAL_CAPACITY = 4;

  char[] keys = null;

  Container[] values = null;

  int size = 0;

  protected RoaringArray() {
    this(INITIAL_CAPACITY);
  }

  RoaringArray(int initialCapacity) {
    this(new char[initialCapacity], new Container[initialCapacity], 0);
  }

  RoaringArray(char[] keys, Container[] values, int size) {
    this.keys = keys;
    this.values = values;
    this.size = size;
  }

  /**
   * Find the smallest integer index larger than pos such that array[index].key&gt;=x. If none can
   * be found, return size. Based on code by O. Kaser.
   *
   * @param x minimal value
   * @param pos index to exceed
   * @return the smallest index greater than pos such that array[index].key is at least as large as
   *         min, or size if it is not possible.
   */
  protected int advanceUntil(char x, int pos) {
    int lower = pos + 1;

    // special handling for a possibly common sequential case
    if (lower >= size || keys[lower] >= x) {
      return lower;
    }

    int spansize = 1; // could set larger
    // bootstrap an upper limit

    while (lower + spansize < size && (keys[lower + spansize]) < x) {
      spansize *= 2; // hoping for compiler will reduce to shift
    }
    int upper = (lower + spansize < size) ? lower + spansize : size - 1;

    // maybe we are lucky (could be common case when the seek ahead
    // expected to be small and sequential will otherwise make us look bad)
    if (keys[upper] == x) {
      return upper;
    }

    if (keys[upper] < x) { // means array has no item key >=
      // x
      return size;
    }

    // we know that the next-smallest span was too small
    lower += spansize / 2;

    // else begin binary search
    // invariant: array[lower]<x && array[upper]>x
    while (lower + 1 != upper) {
      int mid = (lower + upper) / 2;
      if (keys[mid] == x) {
        return mid;
      } else if (keys[mid] < x) {
        lower = mid;
      } else {
        upper = mid;
      }
    }
    return upper;
  }

  @Override
  public void append(char key, Container value) {
    if (size > 0 && key < keys[size - 1]) {
      throw new IllegalArgumentException("append only: " + (key) + " < " + (keys[size - 1]));
    }
    extendArray(1);
    keys[size] = key;
    values[size] = value;
    size++;
  }

  void append(RoaringArray roaringArray) {
    assert size == 0 || roaringArray.size == 0 || keys[size - 1] < roaringArray.keys[0];
    if (roaringArray.size != 0 && size != 0) {
      keys = Arrays.copyOf(keys, size + roaringArray.size);
      values = Arrays.copyOf(values, size + roaringArray.size);
      System.arraycopy(roaringArray.keys, 0, keys, size, roaringArray.size);
      System.arraycopy(roaringArray.values, 0, values, size, roaringArray.size);
      size += roaringArray.size;
    } else if (size == 0 && roaringArray.size != 0) {
      keys = roaringArray.keys.clone();
      values = roaringArray.values.clone();
      size = roaringArray.size;
    }
  }

  /**
   * Append copies of the values AFTER a specified key (may or may not be present) to end.
   *
   * @param sa other array
   * @param beforeStart given key is the largest key that we won't copy
   */
  void appendCopiesAfter(RoaringArray sa, char beforeStart) {
    int startLocation = sa.getIndex(beforeStart);
    if (startLocation >= 0) {
      startLocation++;
    } else {
      startLocation = -startLocation - 1;
    }
    extendArray(sa.size - startLocation);

    for (int i = startLocation; i < sa.size; ++i) {
      this.keys[this.size] = sa.keys[i];
      this.values[this.size] = sa.values[i].clone();
      this.size++;
    }
  }

  /**
   * Append copies of the values from another array, from the start
   *
   * @param sourceArray The array to copy from
   * @param stoppingKey any equal or larger key in other array will terminate copying
   */
  void appendCopiesUntil(RoaringArray sourceArray, char stoppingKey) {
    for (int i = 0; i < sourceArray.size; ++i) {
      if (sourceArray.keys[i] >= stoppingKey) {
        break;
      }
      extendArray(1);
      this.keys[this.size] = sourceArray.keys[i];
      this.values[this.size] = sourceArray.values[i].clone();
      this.size++;
    }
  }

  /**
   * Append copy of the one value from another array
   *
   * @param sa other array
   * @param index index in the other array
   */
  void appendCopy(RoaringArray sa, int index) {
    extendArray(1);
    this.keys[this.size] = sa.keys[index];
    this.values[this.size] = sa.values[index].clone();
    this.size++;
  }

  /**
   * Append copies of the values from another array
   *
   * @param sa other array
   * @param startingIndex starting index in the other array
   * @param end endingIndex (exclusive) in the other array
   */
  void appendCopy(RoaringArray sa, int startingIndex, int end) {
    extendArray(end - startingIndex);
    for (int i = startingIndex; i < end; ++i) {
      this.keys[this.size] = sa.keys[i];
      this.values[this.size] = sa.values[i].clone();
      this.size++;
    }
  }

  /**
   * Append the values from another array, no copy is made (use with care)
   *
   * @param sa other array
   * @param startingIndex starting index in the other array
   * @param end endingIndex (exclusive) in the other array
   */
  protected void append(RoaringArray sa, int startingIndex, int end) {
    extendArray(end - startingIndex);
    for (int i = startingIndex; i < end; ++i) {
      this.keys[this.size] = sa.keys[i];
      this.values[this.size] = sa.values[i];
      this.size++;
    }
  }

  private int binarySearch(int begin, int end, char key) {
    return Util.unsignedBinarySearch(keys, begin, end, key);
  }

  protected void clear() {
    // empty arrays rather than null: the array stays usable if a deserialization fails
    this.keys = new char[0];
    this.values = new Container[0];
    this.size = 0;
  }

  /**
   * If possible, recover wasted memory.
   */
  public void trim() {
    keys = Arrays.copyOf(keys, size);
    values = Arrays.copyOf(values, size);
    for (Container c : values) {
      c.trim();
    }
  }

  @Override
  public RoaringArray clone() throws CloneNotSupportedException {
    RoaringArray sa;
    sa = (RoaringArray) super.clone();
    sa.keys = Arrays.copyOf(this.keys, this.size);
    sa.values = Arrays.copyOf(this.values, this.size);
    for (int k = 0; k < this.size; ++k) {
      sa.values[k] = sa.values[k].clone();
    }
    sa.size = this.size;
    return sa;
  }

  void copyRange(int begin, int end, int newBegin) {
    // assuming begin <= end and newBegin < begin
    final int range = end - begin;
    System.arraycopy(this.keys, begin, this.keys, newBegin, range);
    System.arraycopy(this.values, begin, this.values, newBegin, range);
  }

  /**
   * Deserialize. If the DataInput is available as a byte[] or a ByteBuffer, you could prefer
   * relying on {@link #deserialize(ByteBuffer)}. If the InputStream is &gt;= 8kB, you could prefer
   * relying on {@link #deserialize(DataInput, byte[])};
   *
   * @param in the DataInput stream
   * @throws IOException Signals that an I/O exception has occurred.
   * @throws InvalidRoaringFormat if a Roaring Bitmap cookie is missing.
   */
  public void deserialize(DataInput in) throws IOException {
    this.clear();
    // little endian
    final int cookie = Integer.reverseBytes(in.readInt());
    if ((cookie & 0xFFFF) != SERIAL_COOKIE && cookie != SERIAL_COOKIE_NO_RUNCONTAINER) {
      throw new InvalidRoaringFormat("I failed to find a valid cookie.");
    }
    final int size =
        ((cookie & 0xFFFF) == SERIAL_COOKIE)
            ? (cookie >>> 16) + 1
            : Integer.reverseBytes(in.readInt());
    // logically we cannot have more than (1<<16) containers.
    if (size < 0 || size > (1 << 16)) {
      throw new InvalidRoaringFormat("Size too large");
    }
    if ((this.keys == null) || (this.keys.length < size)) {
      this.keys = new char[size];
      this.values = new Container[size];
    }

    byte[] bitmapOfRunContainers = null;
    boolean hasrun = (cookie & 0xFFFF) == SERIAL_COOKIE;
    if (hasrun) {
      bitmapOfRunContainers = new byte[(size + 7) / 8];
      in.readFully(bitmapOfRunContainers);
    }

    final char[] keys = new char[size];
    final int[] cardinalities = new int[size];
    final boolean[] isBitmap = new boolean[size];
    for (int k = 0; k < size; ++k) {
      keys[k] = Character.reverseBytes(in.readChar());
      cardinalities[k] = 1 + (0xFFFF & Character.reverseBytes(in.readChar()));

      isBitmap[k] = cardinalities[k] > ArrayContainer.DEFAULT_MAX_SIZE;
      if (bitmapOfRunContainers != null && (bitmapOfRunContainers[k / 8] & (1 << (k % 8))) != 0) {
        isBitmap[k] = false;
      }
    }
    if ((!hasrun) || (size >= NO_OFFSET_THRESHOLD)) {
      // skipping the offsets
      Util.skipFully(in, size * 4);
    }
    // Reading the containers
    for (int k = 0; k < size; ++k) {
      Container val;
      if (isBitmap[k]) {
        final long[] bitmapArray = new long[BitmapContainer.MAX_CAPACITY / 64];
        // little endian
        for (int l = 0; l < bitmapArray.length; ++l) {
          bitmapArray[l] = Long.reverseBytes(in.readLong());
        }
        val = new BitmapContainer(bitmapArray, cardinalities[k]);
      } else if (bitmapOfRunContainers != null
          && ((bitmapOfRunContainers[k / 8] & (1 << (k % 8))) != 0)) {
        // cf RunContainer.writeArray()
        int nbrruns = (Character.reverseBytes(in.readChar()));
        final char[] lengthsAndValues = new char[2 * nbrruns];

        for (int j = 0; j < 2 * nbrruns; ++j) {
          lengthsAndValues[j] = Character.reverseBytes(in.readChar());
        }
        val = new RunContainer(lengthsAndValues, nbrruns);
      } else {
        final char[] charArray = new char[cardinalities[k]];
        for (int l = 0; l < charArray.length; ++l) {
          charArray[l] = Character.reverseBytes(in.readChar());
        }
        val = new ArrayContainer(charArray);
      }
      this.keys[k] = keys[k];
      this.values[k] = val;
    }
    // the size is only set once all containers have been read: a failed
    // deserialization leaves an empty bitmap
    this.size = size;
  }

  /**
   * Deserialize.
   *
   * @param in the DataInput stream
   * @param buffer The buffer gets overwritten with data during deserialization. You can pass a NULL
   *        reference as a buffer. A buffer containing at least 8192 bytes might be ideal for
   *        performance. It is recommended to reuse the buffer between calls to deserialize (in a
   *        single-threaded context) for best performance.
   * @throws IOException Signals that an I/O exception has occurred.
   * @throws InvalidRoaringFormat if a Roaring Bitmap cookie is missing.
   */
  public void deserialize(DataInput in, byte[] buffer) throws IOException {
    if (buffer != null && buffer.length == 0) {
      // Get rid of this useless buffer
      buffer = null;
    } else if (buffer != null && buffer.length % 8 != 0) {
      // This is necessary not to handle manually the gap between a ShortBuffer|LongBuffer and the
      // provided byte[]
      throw new IllegalArgumentException(
          "We need a buffer with a length multiple of 8. was length=" + buffer.length);
    }

    this.clear();
    // little endian
    final int cookie = Integer.reverseBytes(in.readInt());
    if ((cookie & 0xFFFF) != SERIAL_COOKIE && cookie != SERIAL_COOKIE_NO_RUNCONTAINER) {
      throw new InvalidRoaringFormat("I failed to find a valid cookie.");
    }
    final int size =
        ((cookie & 0xFFFF) == SERIAL_COOKIE)
            ? (cookie >>> 16) + 1
            : Integer.reverseBytes(in.readInt());
    // logically we cannot have more than (1<<16) containers.
    if (size < 0 || size > (1 << 16)) {
      throw new InvalidRoaringFormat("Size too large");
    }
    if ((this.keys == null) || (this.keys.length < size)) {
      this.keys = new char[size];
      this.values = new Container[size];
    }

    byte[] bitmapOfRunContainers = null;
    boolean hasrun = (cookie & 0xFFFF) == SERIAL_COOKIE;
    if (hasrun) {
      bitmapOfRunContainers = new byte[(size + 7) / 8];
      in.readFully(bitmapOfRunContainers);
    }

    final char[] keys = new char[size];
    final int[] cardinalities = new int[size];
    final boolean[] isBitmap = new boolean[size];
    for (int k = 0; k < size; ++k) {
      keys[k] = Character.reverseBytes(in.readChar());
      cardinalities[k] = 1 + (0xFFFF & Character.reverseBytes(in.readChar()));

      isBitmap[k] = cardinalities[k] > ArrayContainer.DEFAULT_MAX_SIZE;
      if (bitmapOfRunContainers != null && (bitmapOfRunContainers[k / 8] & (1 << (k % 8))) != 0) {
        isBitmap[k] = false;
      }
    }
    if ((!hasrun) || (size >= NO_OFFSET_THRESHOLD)) {
      // skipping the offsets
      Util.skipFully(in, size * 4);
    }

    // Reading the containers
    for (int k = 0; k < size; ++k) {
      Container val;
      if (isBitmap[k]) {
        final long[] bitmapArray = new long[BitmapContainer.MAX_CAPACITY / 64];

        if (buffer == null) {
          // a buffer to load a Container in a single .readFully
          // We initialize it with the length of a BitmapContainer
          buffer = new byte[(BitmapContainer.MAX_CAPACITY / 64) * 8];
        }

        if (buffer.length < (BitmapContainer.MAX_CAPACITY / 64) * 8) {
          // We have been provided a rather small buffer

          for (int iBlock = 0; iBlock <= 8 * bitmapArray.length / buffer.length; iBlock++) {
            int start = buffer.length * iBlock;
            int end = Math.min(buffer.length * (iBlock + 1), 8 * bitmapArray.length);

            in.readFully(buffer, 0, end - start);

            // little endian
            ByteBuffer asByteBuffer = ByteBuffer.wrap(buffer);
            asByteBuffer.order(LITTLE_ENDIAN);

            LongBuffer asLongBuffer = asByteBuffer.asLongBuffer();
            asLongBuffer.rewind();
            asLongBuffer.get(bitmapArray, start / 8, (end - start) / 8);
          }

        } else {
          // Read the whole bitmapContainer in a single pass
          in.readFully(buffer, 0, bitmapArray.length * 8);

          // little endian
          ByteBuffer asByteBuffer = ByteBuffer.wrap(buffer);
          asByteBuffer.order(LITTLE_ENDIAN);

          LongBuffer asLongBuffer = asByteBuffer.asLongBuffer();
          asLongBuffer.rewind();
          asLongBuffer.get(bitmapArray);
        }
        val = new BitmapContainer(bitmapArray, cardinalities[k]);
      } else if (bitmapOfRunContainers != null
          && ((bitmapOfRunContainers[k / 8] & (1 << (k % 8))) != 0)) {
        // cf RunContainer.writeArray()
        int nbrruns = (Character.reverseBytes(in.readChar()));
        final char[] lengthsAndValues = new char[2 * nbrruns];

        if (buffer == null && lengthsAndValues.length > (BitmapContainer.MAX_CAPACITY / 64) * 8) {
          // a buffer to load a Container in a single .readFully
          // We initialize it with the length of a BitmapContainer
          buffer = new byte[(BitmapContainer.MAX_CAPACITY / 64) * 8];
        }

        if (buffer == null) {
          // The RunContainer is small: skip the buffer allocation
          for (int j = 0; j < lengthsAndValues.length; ++j) {
            lengthsAndValues[j] = Character.reverseBytes(in.readChar());
          }
        } else {
          for (int iBlock = 0; iBlock <= 2 * lengthsAndValues.length / buffer.length; iBlock++) {
            int start = buffer.length * iBlock;
            int end = Math.min(buffer.length * (iBlock + 1), 2 * lengthsAndValues.length);

            in.readFully(buffer, 0, end - start);

            // little endian
            ByteBuffer asByteBuffer = ByteBuffer.wrap(buffer);
            asByteBuffer.order(LITTLE_ENDIAN);

            CharBuffer asCharBuffer = asByteBuffer.asCharBuffer();
            asCharBuffer.rewind();
            asCharBuffer.get(lengthsAndValues, start / 2, (end - start) / 2);
          }
        }

        val = new RunContainer(lengthsAndValues, nbrruns);
      } else {
        final char[] charArray = new char[cardinalities[k]];

        if (buffer == null && charArray.length > (BitmapContainer.MAX_CAPACITY / 64) * 8) {
          // a buffer to load a Container in a single .readFully
          // We initialize it with the length of a BitmapContainer
          buffer = new byte[(BitmapContainer.MAX_CAPACITY / 64) * 8];
        }

        if (buffer == null) {
          // The ArrayContainer is small: skip the buffer allocation
          for (int j = 0; j < charArray.length; ++j) {
            charArray[j] = Character.reverseBytes(in.readChar());
          }
        } else {
          for (int iBlock = 0; iBlock <= 2 * charArray.length / buffer.length; iBlock++) {
            int start = buffer.length * iBlock;
            int end = Math.min(buffer.length * (iBlock + 1), 2 * charArray.length);

            in.readFully(buffer, 0, end - start);

            // little endian
            ByteBuffer asByteBuffer = ByteBuffer.wrap(buffer);
            asByteBuffer.order(LITTLE_ENDIAN);

            CharBuffer asCharBuffer = asByteBuffer.asCharBuffer();
            asCharBuffer.rewind();
            asCharBuffer.get(charArray, start / 2, (end - start) / 2);
          }
        }

        val = new ArrayContainer(charArray);
      }
      this.keys[k] = keys[k];
      this.values[k] = val;
    }
    // the size is only set once all containers have been read: a failed
    // deserialization leaves an empty bitmap
    this.size = size;
  }

  /**
   * Deserialize (retrieve) this bitmap. See format specification at
   * https://github.com/RoaringBitmap/RoaringFormatSpec
   *
   * The current bitmap is overwritten.
   *
   * It is not necessary that limit() on the input ByteBuffer indicates the end of the serialized
   * data.
   *
   * After loading this RoaringBitmap, you can advance to the rest of the data (if there
   * is more) by setting bbf.position(bbf.position() + bitmap.serializedSizeInBytes());
   *
   * Note that the input ByteBuffer is effectively copied (with the slice operation) so you should
   * expect the provided ByteBuffer position/mark/limit/order to remain unchanged.
   *
   * @param bbf the byte buffer (can be mapped, direct, array backed etc.
   */
  public void deserialize(ByteBuffer bbf) {
    this.clear();

    // slice not to mutate the input ByteBuffer
    ByteBuffer buffer = bbf.slice();
    buffer.order(LITTLE_ENDIAN);
    final int cookie = buffer.getInt();
    if ((cookie & 0xFFFF) != SERIAL_COOKIE && cookie != SERIAL_COOKIE_NO_RUNCONTAINER) {
      throw new InvalidRoaringFormat("I failed to find one of the right cookies. " + cookie);
    }
    boolean hasRunContainers = (cookie & 0xFFFF) == SERIAL_COOKIE;
    final int size = hasRunContainers ? (cookie >>> 16) + 1 : buffer.getInt();
    // TODO For now, we consider the limit is already set by the caller
    // int theLimit = size > 0 ? computeSerializedSizeInBytes() : headerSize(hasRunContainers);
    // buffer.limit(theLimit);

    // logically we cannot have more than (1<<16) containers.
    if (size < 0 || size > (1 << 16)) {
      throw new InvalidRoaringFormat("Size too large");
    }
    if ((this.keys == null) || (this.keys.length < size)) {
      this.keys = new char[size];
      this.values = new Container[size];
    }

    byte[] bitmapOfRunContainers = null;
    boolean hasrun = (cookie & 0xFFFF) == SERIAL_COOKIE;
    if (hasrun) {
      bitmapOfRunContainers = new byte[(size + 7) / 8];
      buffer.get(bitmapOfRunContainers);
    }

    final char[] keys = new char[size];
    final int[] cardinalities = new int[size];
    final boolean[] isBitmap = new boolean[size];
    for (int k = 0; k < size; ++k) {
      keys[k] = buffer.getChar();
      cardinalities[k] = 1 + (0xFFFF & buffer.getChar());

      isBitmap[k] = cardinalities[k] > ArrayContainer.DEFAULT_MAX_SIZE;
      if (bitmapOfRunContainers != null && (bitmapOfRunContainers[k / 8] & (1 << (k % 8))) != 0) {
        isBitmap[k] = false;
      }
    }
    if ((!hasrun) || (size >= NO_OFFSET_THRESHOLD)) {
      // skipping the offsets
      buffer.position(buffer.position() + size * 4);
    }

    // Reading the containers
    for (int k = 0; k < size; ++k) {
      Container val;
      if (isBitmap[k]) {
        final long[] bitmapArray = new long[BitmapContainer.MAX_CAPACITY / 64];

        buffer.asLongBuffer().get(bitmapArray);
        buffer.position(buffer.position() + bitmapArray.length * 8);

        val = new BitmapContainer(bitmapArray, cardinalities[k]);
      } else if (bitmapOfRunContainers != null
          && ((bitmapOfRunContainers[k / 8] & (1 << (k % 8))) != 0)) {
        // cf RunContainer.writeArray()
        int nbrruns = (buffer.getChar());
        final char[] lengthsAndValues = new char[2 * nbrruns];

        buffer.asCharBuffer().get(lengthsAndValues);
        buffer.position(buffer.position() + lengthsAndValues.length * 2);

        val = new RunContainer(lengthsAndValues, nbrruns);
      } else {
        final char[] charArray = new char[cardinalities[k]];

        buffer.asCharBuffer().get(charArray);
        buffer.position(buffer.position() + charArray.length * 2);

        val = new ArrayContainer(charArray);
      }
      this.keys[k] = keys[k];
      this.values[k] = val;
    }
    // the size is only set once all containers have been read: a failed
    // deserialization leaves an empty bitmap
    this.size = size;
  }

  /**
   * Walks the headers of a serialized bitmap the way {@link #deserialize(ByteBuffer)} reads them.
   *
   * @param bbf the serialized bitmap, from its position to its limit; left unchanged
   * @return the number of bytes {@link #deserialize(ByteBuffer)} would read, or 0 if the bytes
   *     between the position and the limit do not hold a serialized bitmap
   */
  static int portableDeserializeSize(ByteBuffer bbf) {
    final ByteBuffer buffer = bbf.slice().order(LITTLE_ENDIAN);
    final long maxBytes = buffer.limit();
    // a long, because with a limit near 2 GB one more container could overflow an int
    long bytesTotal = 4;
    if (bytesTotal > maxBytes) {
      return 0;
    }
    final int cookie = buffer.getInt(0);
    final boolean hasRun = (cookie & 0xFFFF) == SERIAL_COOKIE;
    if (!hasRun && cookie != SERIAL_COOKIE_NO_RUNCONTAINER) {
      return 0;
    }
    final int size;
    if (hasRun) {
      size = (cookie >>> 16) + 1;
    } else {
      bytesTotal += 4;
      if (bytesTotal > maxBytes) {
        return 0;
      }
      size = buffer.getInt(4);
    }
    if (size < 0 || size > (1 << 16)) {
      return 0;
    }
    final int runFlagsOffset = (int) bytesTotal;
    if (hasRun) {
      bytesTotal += (size + 7) / 8;
    }
    final int keysAndCardinalitiesOffset = (int) bytesTotal;
    bytesTotal += 4L * size;
    if ((!hasRun) || (size >= NO_OFFSET_THRESHOLD)) {
      // the offsets are skipped, as by the deserializer
      bytesTotal += 4L * size;
    }
    if (bytesTotal > maxBytes) {
      return 0;
    }
    for (int k = 0; k < size; ++k) {
      if (hasRun && (buffer.get(runFlagsOffset + k / 8) & (1 << (k % 8))) != 0) {
        if (bytesTotal + 2 > maxBytes) {
          return 0;
        }
        final int nbrruns = buffer.getChar((int) bytesTotal);
        bytesTotal += 2 + 4L * nbrruns;
      } else {
        final int cardinality = 1 + buffer.getChar(keysAndCardinalitiesOffset + 4 * k + 2);
        bytesTotal +=
            cardinality > ArrayContainer.DEFAULT_MAX_SIZE
                ? BitmapContainer.MAX_CAPACITY / 8
                : 2L * cardinality;
      }
      if (bytesTotal > maxBytes) {
        return 0;
      }
    }
    return (int) bytesTotal;
  }

  @Override
  public boolean equals(Object o) {
    if (o instanceof RoaringArray) {
      RoaringArray srb = (RoaringArray) o;
      if (srb.size != this.size) {
        return false;
      }
      if (ArraysShim.equals(keys, 0, size, srb.keys, 0, srb.size)) {
        for (int i = 0; i < size; ++i) {
          if (!values[i].equals(srb.values[i])) {
            return false;
          }
        }
        return true;
      }
    }
    return false;
  }

  // make sure there is capacity for at least k more elements
  void extendArray(int k) {
    // size + 1 could overflow
    if (this.size + k > this.keys.length) {
      int newCapacity;
      if (this.keys.length < 1024) {
        newCapacity = 2 * (this.size + k);
      } else {
        newCapacity = 5 * (this.size + k) / 4;
      }
      this.keys = Arrays.copyOf(this.keys, newCapacity);
      this.values = Arrays.copyOf(this.values, newCapacity);
    }
  }

  protected int getContainerIndex(char x) {
    int i = this.binarySearch(0, size, x);
    return i;
  }

  protected Container getContainerAtIndex(int i) {
    return this.values[i];
  }

  /**
   * Create a ContainerPointer for this RoaringArray
   * @return a ContainerPointer
   */
  public ContainerPointer getContainerPointer() {
    return getContainerPointer(0);
  }

  /**
   * Create a ContainerPointer for this RoaringArray
   * @param startIndex starting index in the container list
   * @return a ContainerPointer
   */
  public ContainerPointer getContainerPointer(final int startIndex) {
    return new ContainerPointer() {
      int k = startIndex;

      @Override
      public void advance() {
        ++k;
      }

      @Override
      public ContainerPointer clone() {
        try {
          return (ContainerPointer) super.clone();
        } catch (CloneNotSupportedException e) {
          return null; // will not happen
        }
      }

      @Override
      public int compareTo(ContainerPointer o) {
        if (key() != o.key()) {
          return key() - o.key();
        }
        return o.getCardinality() - getCardinality();
      }

      @Override
      public int getCardinality() {
        return getContainer().getCardinality();
      }

      @Override
      public Container getContainer() {
        if (k >= RoaringArray.this.size) {
          return null;
        }
        return RoaringArray.this.values[k];
      }

      @Override
      public boolean isBitmapContainer() {
        return getContainer() instanceof BitmapContainer;
      }

      @Override
      public boolean isRunContainer() {
        return getContainer() instanceof RunContainer;
      }

      @Override
      public char key() {
        return RoaringArray.this.keys[k];
      }
    };
  }

  // involves a binary search
  int getIndex(char x) {
    // before the binary search, we optimize for frequent cases
    if ((size == 0) || (keys[size - 1] == x)) {
      return size - 1;
    }
    // no luck we have to go through the list
    return this.binarySearch(0, size, x);
  }

  protected char getKeyAtIndex(int i) {
    return this.keys[i];
  }

  @Override
  public int hashCode() {
    int hashvalue = 0;
    for (int k = 0; k < this.size; ++k) {
      hashvalue = 31 * hashvalue + ContainerHash.hashEntry(keys[k], values[k].hashCode());
    }
    return hashvalue;
  }

  /**
   * Validate the RoaringArray. This is useful for checking a recently
   * deserialized RoaringArray.
   * @return true if the RoaringArray is valid
   */
  public boolean validate() {
    for (int k = 0; k < size; ++k) {
      if (k > 0 && keys[k - 1] >= keys[k]) {
        return false;
      }
      if (values[k] == null) {
        return false;
      }
      if (!values[k].validate()) {
        return false;
      }
    }
    return true;
  }

  private boolean hasRunContainer() {
    for (int k = 0; k < size; ++k) {
      Container ck = values[k];
      if (ck instanceof RunContainer) {
        return true;
      }
    }
    return false;
  }

  private int headerSize() {
    if (hasRunContainer()) {
      if (size < NO_OFFSET_THRESHOLD) { // for small bitmaps, we omit the offsets
        return 4 + (size + 7) / 8 + 4 * size;
      }
      return 4 + (size + 7) / 8 + 8 * size; // - 4 because we pack the size with the cookie
    } else {
      return 4 + 4 + 8 * size;
    }
  }

  // insert a new key, it is assumed that it does not exist
  void insertNewKeyValueAt(int i, char key, Container value) {
    extendArray(1);
    System.arraycopy(keys, i, keys, i + 1, size - i);
    keys[i] = key;
    System.arraycopy(values, i, values, i + 1, size - i);
    values[i] = value;
    size++;
  }

  @Override
  public void readExternal(ObjectInput in) throws IOException {
    deserialize(in);
  }

  /**
   * Shifts the entries from index i onward by n positions. It leaves n stale entries at index i: the
   * caller must overwrite them or remove them with removeIndexRange.
   */
  void openGap(int i, int n) {
    extendArray(n);
    System.arraycopy(keys, i, keys, i + n, size - i);
    System.arraycopy(values, i, values, i + n, size - i);
    size += n;
  }

  void removeAtIndex(int i) {
    System.arraycopy(keys, i + 1, keys, i, size - i - 1);
    keys[size - 1] = 0;
    System.arraycopy(values, i + 1, values, i, size - i - 1);
    values[size - 1] = null;
    size--;
  }

  static final int MERGE_OR = 0;
  static final int MERGE_XOR = 1;

  /** Lazy union that first converts the receiver's container to a bitmap, as naivelazyor does. */
  static final int MERGE_LAZY_OR = 2;

  /** Lazy union that keeps the receiver's container type, as lazyor does. */
  static final int MERGE_LAZY_OR_KEEP_TYPE = 3;

  /**
   * In-place union with a serialized bitmap.
   *
   * @param other containers of the serialized bitmap
   */
  void or(SerializedContainers other) {
    // first the keys that both have: the keys of this array do not change
    int missing = 0;
    int pos = 0;
    for (int k = 0; k < other.size(); ++k) {
      final char key = other.getKey(k);
      if (pos < size && keys[pos] < key) {
        pos = advanceUntil(key, pos);
      }
      if (pos < size && keys[pos] == key) {
        final Container c = withAllWords(values[pos]);
        if (c.isFull()) {
          if (c instanceof BitmapContainer) {
            values[pos] = RunContainer.full();
          }
          continue;
        }
        if (other.isBitmap(k) && !(c instanceof BitmapContainer)) {
          // the result cannot be stored in c, and it can be stored in the copy
          final Container union = other.getContainer(k).ior(c);
          // unlike the other unions, ior with an array does not convert a full result
          values[pos] = union.isFull() ? RunContainer.full() : union;
        } else {
          values[pos] = c.ior(other.getTemporaryContainer(k));
        }
      } else {
        ++missing;
      }
    }
    insertMissing(other, missing);
  }

  /**
   * Returns the container, or a copy with all the words if it is a bitmap container on an array of
   * another length: the constructor accepts it, but the in-place operations can fail.
   */
  private static Container withAllWords(Container c) {
    if (c instanceof BitmapContainer) {
      final long[] words = ((BitmapContainer) c).bitmap;
      if (words.length != BitmapContainer.MAX_CAPACITY / 64) {
        return new BitmapContainer(
            Arrays.copyOf(words, BitmapContainer.MAX_CAPACITY / 64), c.getCardinality());
      }
    }
    return c;
  }

  /**
   * Inserts copies of the containers of a serialized bitmap whose keys are not in this array.
   * Goes from the last key to the first so that each container moves at most once.
   *
   * @param other containers of the serialized bitmap
   * @param missing how many of its keys are not in this array
   */
  private void insertMissing(SerializedContainers other, int missing) {
    if (missing == 0) {
      return;
    }
    extendArray(missing);
    int left = size;
    size += missing;
    for (int k = other.size() - 1; missing > 0; --k) {
      final char key = other.getKey(k);
      final int end = left;
      while (left > 0 && keys[left - 1] > key) {
        --left;
      }
      copyRange(left, end, left + missing);
      if (left > 0 && keys[left - 1] == key) {
        continue;
      }
      --missing;
      keys[left + missing] = key;
      values[left + missing] = other.getContainer(k);
    }
  }

  /**
   * In-place intersection with a serialized bitmap.
   *
   * @param other containers of the serialized bitmap
   */
  void and(SerializedContainers other) {
    int kept = 0;
    int pos = 0;
    for (int k = 0; k < other.size() && pos < size; ++k) {
      final char key = other.getKey(k);
      if (keys[pos] < key) {
        pos = advanceUntil(key, pos);
      }
      if (pos < size && keys[pos] == key) {
        Container c = withAllWords(values[pos]);
        if (c.isFull()) {
          c = other.getContainer(k);
        } else if (other.isBitmap(k) && c instanceof RunContainer) {
          // the result cannot be stored in c, and it can be stored in the copy
          c = other.getContainer(k).iand(c);
        } else {
          c = c.iand(other.getTemporaryContainer(k));
        }
        if (!c.isEmpty()) {
          keys[kept] = key;
          values[kept] = c;
          ++kept;
        }
        ++pos;
      }
    }
    resize(kept);
  }

  /**
   * In-place difference with a serialized bitmap.
   *
   * @param other containers of the serialized bitmap
   */
  void andNot(SerializedContainers other) {
    int kept = 0;
    int pos = 0;
    for (int k = 0; k < other.size() && pos < size; ++k) {
      final char key = other.getKey(k);
      if (keys[pos] < key) {
        final int next = advanceUntil(key, pos);
        if (kept != pos) {
          copyRange(pos, next, kept);
        }
        kept += next - pos;
        pos = next;
      }
      if (pos < size && keys[pos] == key) {
        final Container c = withAllWords(values[pos]).iandNot(other.getTemporaryContainer(k));
        if (!c.isEmpty()) {
          keys[kept] = key;
          values[kept] = c;
          ++kept;
        }
        ++pos;
      }
    }
    if (kept != pos) {
      copyRange(pos, size, kept);
      resize(kept + size - pos);
    }
  }

  /**
   * In-place symmetric difference with a serialized bitmap.
   *
   * @param other containers of the serialized bitmap
   */
  void xor(SerializedContainers other) {
    // first the keys that both have: the keys of this array do not change
    int missing = 0;
    int emptied = 0;
    int pos = 0;
    for (int k = 0; k < other.size(); ++k) {
      final char key = other.getKey(k);
      if (pos < size && keys[pos] < key) {
        pos = advanceUntil(key, pos);
      }
      if (pos < size && keys[pos] == key) {
        Container c = withAllWords(values[pos]);
        if (other.isBitmap(k) && !(c instanceof BitmapContainer)) {
          // the result cannot be stored in c, and it can be stored in the copy
          c = other.getContainer(k).ixor(c);
        } else {
          c = c.ixor(other.getTemporaryContainer(k));
        }
        if (c.isEmpty()) {
          values[pos] = null; // removed below
          ++emptied;
        } else {
          values[pos] = c;
        }
      } else {
        ++missing;
      }
    }
    insertMissing(other, missing);
    if (emptied > 0) {
      removeNulls();
    }
  }

  private void removeNulls() {
    int kept = 0;
    for (int k = 0; k < size; ++k) {
      if (values[k] != null) {
        keys[kept] = keys[k];
        values[kept] = values[k];
        ++kept;
      }
    }
    resize(kept);
  }

  /**
   * Finishes an in-place union/xor/lazy-union ({@code op}) once the receiver's structure must
   * change, merging both suffixes into fresh arrays in one pass. Avoids the per-key insert/remove
   * shift, which is quadratic when keys are interleaved.
   *
   * <p>{@code [0, dst)} is already final and copied over. {@code left}/{@code right} are the
   * receiver/source scan positions. For a union {@code dst == left}; xor may pass
   * {@code dst < left} to drop an emptied container. Source-only containers are cloned.
   */
  void mergeBulk(RoaringArray other, int dst, int left, int right, int op) {
    final int length1 = this.size;
    final int length2 = other.size;

    // exact result size for union, tight upper bound for xor
    int distinct = 0;
    int l = left;
    int r = right;
    while (l < length1 && r < length2) {
      char k1 = this.keys[l];
      char k2 = other.keys[r];
      if (k1 < k2) {
        l++;
      } else if (k1 > k2) {
        r++;
      } else {
        l++;
        r++;
      }
      distinct++;
    }
    distinct += (length1 - l) + (length2 - r);
    final int total = dst + distinct;

    char[] newKeys = new char[total];
    Container[] newValues = new Container[total];
    System.arraycopy(this.keys, 0, newKeys, 0, dst);
    System.arraycopy(this.values, 0, newValues, 0, dst);
    int pos = dst;

    while (left < length1 && right < length2) {
      char k1 = this.keys[left];
      char k2 = other.keys[right];
      if (k1 < k2) {
        newKeys[pos] = k1;
        newValues[pos] = this.values[left];
        pos++;
        left++;
      } else if (k1 > k2) {
        newKeys[pos] = k2;
        newValues[pos] = other.values[right].clone();
        pos++;
        right++;
      } else {
        Container c;
        if (op == MERGE_XOR) {
          c = this.values[left].ixor(other.values[right]);
        } else if (op == MERGE_LAZY_OR) {
          c = this.values[left].toBitmapContainer().lazyIOR(other.values[right]);
        } else if (op == MERGE_LAZY_OR_KEEP_TYPE) {
          c = this.values[left].lazyIOR(other.values[right]);
        } else {
          c = this.values[left].ior(other.values[right]);
        }
        if (op != MERGE_XOR || !c.isEmpty()) {
          newKeys[pos] = k1;
          newValues[pos] = c;
          pos++;
        }
        left++;
        right++;
      }
    }
    while (left < length1) {
      newKeys[pos] = this.keys[left];
      newValues[pos] = this.values[left];
      pos++;
      left++;
    }
    while (right < length2) {
      newKeys[pos] = other.keys[right];
      newValues[pos] = other.values[right].clone();
      pos++;
      right++;
    }

    this.keys = newKeys;
    this.values = newValues;
    this.size = pos;
  }

  void removeIndexRange(int begin, int end) {
    if (end <= begin) {
      return;
    }
    final int range = end - begin;
    System.arraycopy(keys, end, keys, begin, size - end);
    System.arraycopy(values, end, values, begin, size - end);
    for (int i = 1; i <= range; ++i) {
      keys[size - i] = 0;
      values[size - i] = null;
    }
    size -= range;
  }

  void replaceKeyAndContainerAtIndex(int i, char key, Container c) {
    this.keys[i] = key;
    this.values[i] = c;
  }

  void resize(int newLength) {
    Arrays.fill(this.keys, newLength, this.size, (char) 0);
    Arrays.fill(this.values, newLength, this.size, null);
    this.size = newLength;
  }

  /**
   * Serialize.
   *
   * The current bitmap is not modified.
   *
   * @param out the DataOutput stream
   * @throws IOException Signals that an I/O exception has occurred.
   */
  public void serialize(DataOutput out) throws IOException {
    int startOffset = 0;
    boolean hasrun = hasRunContainer();
    if (hasrun) {
      out.writeInt(Integer.reverseBytes(SERIAL_COOKIE | ((size - 1) << 16)));
      byte[] bitmapOfRunContainers = new byte[(size + 7) / 8];
      for (int i = 0; i < size; ++i) {
        if (this.values[i] instanceof RunContainer) {
          bitmapOfRunContainers[i / 8] |= (1 << (i % 8));
        }
      }
      out.write(bitmapOfRunContainers);
      if (this.size < NO_OFFSET_THRESHOLD) {
        startOffset = 4 + 4 * this.size + bitmapOfRunContainers.length;
      } else {
        startOffset = 4 + 8 * this.size + bitmapOfRunContainers.length;
      }
    } else { // backwards compatibility
      out.writeInt(Integer.reverseBytes(SERIAL_COOKIE_NO_RUNCONTAINER));
      out.writeInt(Integer.reverseBytes(size));
      startOffset = 4 + 4 + 4 * this.size + 4 * this.size;
    }
    for (int k = 0; k < size; ++k) {
      out.writeShort(Character.reverseBytes(this.keys[k]));
      out.writeShort(Character.reverseBytes((char) (this.values[k].getCardinality() - 1)));
    }
    if ((!hasrun) || (this.size >= NO_OFFSET_THRESHOLD)) {
      // writing the containers offsets
      for (int k = 0; k < this.size; k++) {
        out.writeInt(Integer.reverseBytes(startOffset));
        startOffset = startOffset + this.values[k].getArraySizeInBytes();
      }
    }
    for (int k = 0; k < size; ++k) {
      values[k].writeArray(out);
    }
  }

  /**
   * Serialize.
   *
   * The current bitmap is not modified.
   *
   * @param buffer the ByteBuffer to write to
   */
  public void serialize(ByteBuffer buffer) {
    ByteBuffer buf = buffer.order() == LITTLE_ENDIAN ? buffer : buffer.slice().order(LITTLE_ENDIAN);
    int startOffset;
    boolean hasrun = hasRunContainer();
    if (hasrun) {
      buf.putInt(SERIAL_COOKIE | ((size - 1) << 16));
      int offset = buf.position();
      for (int i = 0; i < size; i += 8) {
        int runMarker = 0;
        for (int j = 0; j < 8 && i + j < size; ++j) {
          if (values[i + j] instanceof RunContainer) {
            runMarker |= (1 << j);
          }
        }
        buf.put((byte) runMarker);
      }
      int runMarkersLength = buf.position() - offset;
      if (this.size < NO_OFFSET_THRESHOLD) {
        startOffset = 4 + 4 * this.size + runMarkersLength;
      } else {
        startOffset = 4 + 8 * this.size + runMarkersLength;
      }
    } else { // backwards compatibility
      buf.putInt(SERIAL_COOKIE_NO_RUNCONTAINER);
      buf.putInt(size);
      startOffset = 4 + 4 + 4 * this.size + 4 * this.size;
    }
    for (int k = 0; k < size; ++k) {
      buf.putChar(this.keys[k]);
      buf.putChar((char) (this.values[k].getCardinality() - 1));
    }
    if ((!hasrun) || (this.size >= NO_OFFSET_THRESHOLD)) {
      // writing the containers offsets
      for (int k = 0; k < this.size; ++k) {
        buf.putInt(startOffset);
        startOffset = startOffset + this.values[k].getArraySizeInBytes();
      }
    }
    for (int k = 0; k < size; ++k) {
      values[k].writeArray(buf);
    }
    if (buf != buffer) {
      buffer.position(buffer.position() + buf.position());
    }
  }

  /**
   * Report the number of bytes required for serialization.
   *
   * @return the size in bytes
   */
  public int serializedSizeInBytes() {
    int count = headerSize();
    for (int k = 0; k < size; ++k) {
      count += values[k].getArraySizeInBytes();
    }
    return count;
  }

  void setContainerAtIndex(int i, Container c) {
    this.values[i] = c;
  }

  protected int size() {
    return this.size;
  }

  @Override
  public void writeExternal(ObjectOutput out) throws IOException {
    serialize(out);
  }

  /**
   * Gets the smallest unsigned (first) integer in the array.
   * @return the smallest unsigned (first) integer in the array
   * @throws NoSuchElementException if empty
   */
  public int first() {
    assertNonEmpty();
    char firstKey = keys[0];
    Container container = values[0];
    return firstKey << 16 | container.first();
  }

  /**
   * Gets the largest unsigned (last) integer in the array.
   * @return the largest unsigned (last) integer in the array
   * @throws NoSuchElementException if empty
   */
  public int last() {
    assertNonEmpty();
    char lastKey = keys[size - 1];
    Container container = values[size - 1];
    return lastKey << 16 | container.last();
  }

  /**
   * Gets the smallest signed integer in the array.
   * @return the smallest signed integer in the array
   * @throws NoSuchElementException if empty
   */
  public int firstSigned() {
    assertNonEmpty();
    int index = advanceUntil((char) (1 << 15), -1);
    if (index == size) { // no negatives
      index = 0;
    }
    char key = keys[index];
    Container container = values[index];
    return key << 16 | container.first();
  }

  /**
   * Gets the largest signed integer in the array.
   * @return the largest signed integer in the array
   * @throws NoSuchElementException if empty
   */
  public int lastSigned() {
    assertNonEmpty();
    int index = advanceUntil((char) (1 << 15), -1) - 1;
    if (index == -1) { // no positives
      index += size;
    }
    char key = keys[index];
    Container container = values[index];
    return key << 16 | container.last();
  }

  private void assertNonEmpty() {
    if (size == 0) {
      throw new NoSuchElementException("Empty RoaringArray");
    }
  }
}
