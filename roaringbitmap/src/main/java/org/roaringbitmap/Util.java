/*
 * (c) the authors Licensed under the Apache License, Version 2.0.
 */

package org.roaringbitmap;

import static java.lang.Long.numberOfTrailingZeros;

import java.io.DataInput;
import java.io.IOException;
import java.util.Arrays;

/**
 * Various useful methods for roaring bitmaps.
 */
public final class Util {

  /**
   * optimization flag: whether to use hybrid binary search: hybrid formats
   * combine a binary search with a sequential search
   */
  public static final boolean USE_HYBRID_BINSEARCH = true;

  /**
   * Skips exactly n bytes of the input. {@link DataInput#skipBytes} may skip fewer bytes than
   * requested (e.g., with a {@code javax.crypto.CipherInputStream}); the remaining bytes are
   * then consumed one at a time.
   *
   * @param in the input
   * @param n the number of bytes to skip
   * @throws java.io.EOFException if the input ends before n bytes are skipped
   * @throws IOException if an I/O error occurs
   */
  public static void skipFully(DataInput in, int n) throws IOException {
    for (int remaining = n - in.skipBytes(n); remaining > 0; remaining--) {
      in.readByte();
    }
  }

  /**
   * Add value "offset" to all values in the container, producing
   * two new containers. The existing container remains unchanged.
   * The new container are not converted, so they need to be checked:
   * e.g., we could produce two bitmap containers having low cardinality.
   * @param source source container
   * @param offsets value to add to each value in the container
   * @return return an array made of two containers
   */
  public static Container[] addOffset(Container source, char offsets) {
    if (source instanceof ArrayContainer) {
      return addOffsetArray((ArrayContainer) source, offsets);
    } else if (source instanceof BitmapContainer) {
      return addOffsetBitmap((BitmapContainer) source, offsets);
    } else if (source instanceof RunContainer) {
      return addOffsetRun((RunContainer) source, offsets);
    }
    throw new RuntimeException("unknown container type");
  }

  private static Container[] addOffsetArray(ArrayContainer source, char offsets) {
    if (source.isEmpty()) {
      return new Container[] {new ArrayContainer(), new ArrayContainer()};
    }
    int splitIndex;
    if (source.first() + offsets > 0xFFFF) {
      splitIndex = 0;
    } else if (source.last() + offsets <= 0xFFFF) {
      splitIndex = source.cardinality;
    } else {
      splitIndex =
          Util.unsignedBinarySearch(
              source.content, 0, source.cardinality, (char) (0x10000 - offsets));
      if (splitIndex < 0) {
        splitIndex = -splitIndex - 1;
      }
    }

    ArrayContainer low = splitIndex == 0 ? new ArrayContainer() : new ArrayContainer(splitIndex);
    ArrayContainer high =
        source.cardinality - splitIndex == 0
            ? new ArrayContainer()
            : new ArrayContainer(source.cardinality - splitIndex);

    int lowCardinality = 0;
    for (int k = 0; k < splitIndex; k++) {
      int val = source.content[k] + offsets;
      low.content[lowCardinality++] = (char) val;
    }
    low.cardinality = lowCardinality;

    int highCardinality = 0;
    for (int k = splitIndex; k < source.cardinality; k++) {
      int val = source.content[k] + offsets;
      high.content[highCardinality++] = (char) val;
    }
    high.cardinality = highCardinality;

    return new Container[] {low, high};
  }

  private static Container[] addOffsetBitmap(BitmapContainer c, char offsets) {
    int split = BitmapContainer.MAX_CAPACITY - offsets;
    int lowCard;
    int highCard;
    if (c.cardinality < 0) {
      lowCard = cardinalityInBitmapRange(c.bitmap, 0, split);
      highCard = cardinalityInBitmapRange(c.bitmap, split, BitmapContainer.MAX_CAPACITY);
    } else if (offsets <= (BitmapContainer.MAX_CAPACITY >>> 1)) {
      highCard = cardinalityInBitmapRange(c.bitmap, split, BitmapContainer.MAX_CAPACITY);
      lowCard = c.cardinality - highCard;
    } else {
      lowCard = cardinalityInBitmapRange(c.bitmap, 0, split);
      highCard = c.cardinality - lowCard;
    }
    final int b = offsets >>> 6;
    final int i = offsets & 63;
    return new Container[] {
      shiftBitmapLow(c.bitmap, offsets, b, i, split, lowCard),
      shiftBitmapHigh(c.bitmap, offsets, b, i, split, highCard)
    };
  }

  private static Container shiftBitmapLow(
      long[] src, char offsets, int b, int i, int split, int card) {
    if (card == 0) {
      return new ArrayContainer();
    }
    if (card == BitmapContainer.MAX_CAPACITY) {
      return RunContainer.full();
    }
    if (card <= ArrayContainer.DEFAULT_MAX_SIZE) {
      return extractShiftedBitmap(src, 0, split, offsets, card);
    }
    long[] dst = new long[1024];
    if (i == 0) {
      System.arraycopy(src, 0, dst, b, 1024 - b);
    } else {
      dst[b] = src[0] << i;
      for (int k = 1; k < 1024 - b; k++) {
        dst[b + k] = (src[k] << i) | (src[k - 1] >>> (64 - i));
      }
    }
    return new BitmapContainer(dst, card);
  }

  private static Container shiftBitmapHigh(
      long[] src, char offsets, int b, int i, int split, int card) {
    if (card == 0) {
      return new ArrayContainer();
    }
    if (card <= ArrayContainer.DEFAULT_MAX_SIZE) {
      return extractShiftedBitmap(src, split, BitmapContainer.MAX_CAPACITY, offsets, card);
    }
    long[] dst = new long[1024];
    if (i == 0) {
      System.arraycopy(src, 1024 - b, dst, 0, b);
    } else {
      for (int k = 1024 - b; k < 1024; k++) {
        dst[k - (1024 - b)] = (src[k] << i) | (src[k - 1] >>> (64 - i));
      }
      dst[b] = src[1023] >>> (64 - i);
    }
    return new BitmapContainer(dst, card);
  }

  private static ArrayContainer extractShiftedBitmap(
      long[] bitmap, int startBit, int endBit, char offsets, int card) {
    char[] content = new char[card];
    int pos = 0;
    int firstWord = startBit >>> 6;
    int lastWord = (endBit - 1) >>> 6;
    for (int w = firstWord; w <= lastWord; w++) {
      long word = bitmap[w];
      if (w == firstWord) {
        word &= ~0L << startBit;
      }
      if (w == lastWord) {
        word &= ~0L >>> -endBit;
      }
      int base = (w << 6) + offsets;
      while (word != 0) {
        content[pos++] = (char) (base + numberOfTrailingZeros(word));
        word &= word - 1;
      }
    }
    return new ArrayContainer(content);
  }

  private static Container[] addOffsetRun(RunContainer source, char offsets) {
    RunContainer input = source;
    RunContainer low = new RunContainer();
    RunContainer high = new RunContainer();
    for (int k = 0; k < input.nbrruns; k++) {
      int val = input.getValue(k) + offsets;
      int finalval = val + input.getLength(k);
      if (val <= 0xFFFF) {
        if (finalval <= 0xFFFF) {
          low.smartAppend((char) val, input.getLength(k));
        } else {
          low.smartAppend((char) val, (char) (0xFFFF - val));
          high.smartAppend((char) 0, (char) finalval);
        }
      } else {
        high.smartAppend((char) val, input.getLength(k));
      }
    }
    return new Container[] {low, high};
  }

  /**
   * Find the smallest integer larger than pos such that array[pos]&gt;= min. If none can be found,
   * return length. Based on code by O. Kaser.
   *
   * @param array array to search within
   * @param pos starting position of the search
   * @param length length of the array to search
   * @param min minimum value
   * @return x greater than pos such that array[pos] is at least as large as min, pos is is equal to
   *         length if it is not possible.
   */
  public static int advanceUntil(char[] array, int pos, int length, char min) {
    int lower = pos + 1;

    // special handling for a possibly common sequential case
    if (lower >= length || (array[lower]) >= (int) (min)) {
      return lower;
    }

    int spansize = 1; // could set larger
    // bootstrap an upper limit

    while (lower + spansize < length && (array[lower + spansize]) < (int) (min)) {
      spansize *= 2; // hoping for compiler will reduce to
    }
    // shift
    int upper = (lower + spansize < length) ? lower + spansize : length - 1;

    // maybe we are lucky (could be common case when the seek ahead
    // expected
    // to be small and sequential will otherwise make us look bad)
    if (array[upper] == min) {
      return upper;
    }

    if ((array[upper]) < (int) (min)) {
      // means array has no item >= min pos = array.length;
      return length;
    }

    // we know that the next-smallest span was too small
    lower += (spansize >>> 1);

    // else begin binary search
    // invariant: array[lower]<min && array[upper]>min
    while (lower + 1 != upper) {
      int mid = (lower + upper) >>> 1;
      char arraymid = array[mid];
      if (arraymid == min) {
        return mid;
      } else if ((arraymid) < (int) (min)) {
        lower = mid;
      } else {
        upper = mid;
      }
    }
    return upper;
  }

  /**
   * Find the largest integer smaller than pos such that array[pos]&lt;= max. If none can be found,
   * return 0. Based on code by O. Kaser.
   *
   * @param array array to search within
   * @param pos starting position of the search
   * @param max maximum value
   * @return x less than pos such that array[pos] is at least as small as max, 0 if it is not
   *     possible.
   */
  public static int reverseUntil(char[] array, int pos, char max) {
    int lower = pos - 1;

    // special handling for a possibly common sequential case
    if (lower <= 0 || (array[lower]) <= (int) (max)) {
      return lower;
    }

    int spansize = 1; // could set larger
    // bootstrap an upper limit

    while (lower - spansize > 0 && (array[lower - spansize]) > (int) (max)) {
      spansize *= 2; // hoping for compiler will reduce to
    }
    // shift
    int upper = (lower - spansize > 0) ? lower - spansize : 0;

    // maybe we are lucky (could be common case when the seek ahead
    // expected
    // to be small and sequential will otherwise make us look bad)
    if (array[upper] == max) {
      return upper;
    }

    if ((array[upper]) > (int) (max)) {
      // means array has no item >= min pos = array.length;
      return 0;
    }

    // we know that the next-smallest span was too small
    lower -= (spansize >>> 1);

    // else begin binary search
    // invariant: array[lower]<min && array[upper]>min
    while (lower - 1 != upper) {
      int mid = (lower + upper) >>> 1;
      char arraymid = array[mid];
      if (arraymid == max) {
        return mid;
      } else if ((arraymid) > (int) (max)) {
        lower = mid;
      } else {
        upper = mid;
      }
    }
    return upper;
  }

  /**
   * Find the smallest integer larger than pos such that array[pos]&gt;= min. If none can be found,
   * return length.
   *
   * @param array array to search within
   * @param pos starting position of the search
   * @param length length of the array to search
   * @param min minimum value
   * @return x greater than pos such that array[pos] is at least as large as min, pos is is equal to
   *         length if it is not possible.
   */
  public static int iterateUntil(char[] array, int pos, int length, int min) {
    while (pos < length && (array[pos]) < min) {
      pos++;
    }
    return pos;
  }

  protected static int branchyUnsignedBinarySearch(
      final char[] array, final int begin, final int end, final char k) {
    // next line accelerates the possibly common case where the value would
    // be inserted at the end
    if ((end > 0) && ((array[end - 1]) < (int) (k))) {
      return -end - 1;
    }
    int low = begin;
    int high = end - 1;
    while (low <= high) {
      final int middleIndex = (low + high) >>> 1;
      final int middleValue = (array[middleIndex]);

      if (middleValue < (int) (k)) {
        low = middleIndex + 1;
      } else if (middleValue > (int) (k)) {
        high = middleIndex - 1;
      } else {
        return middleIndex;
      }
    }
    return -(low + 1);
  }

  /**
   * Compute the bitwise AND between two long arrays and write the set bits in the container.
   *
   * @param container where we write
   * @param bitmap1 first bitmap
   * @param bitmap2 second bitmap
   */
  public static void fillArrayAND(
      final char[] container, final long[] bitmap1, final long[] bitmap2) {
    int pos = 0;
    // A container is 1024 words. A longer array is caller scratch, not more bits.
    int maxWords = BitmapContainer.MAX_CAPACITY / 64;
    int n1 = bitmap1.length < maxWords ? bitmap1.length : maxWords;
    int n2 = bitmap2.length < maxWords ? bitmap2.length : maxWords;
    if (n1 != n2) {
      throw new IllegalArgumentException("not supported");
    }
    for (int k = 0; k < n1; ++k) {
      long bitset = bitmap1[k] & bitmap2[k];
      while (bitset != 0) {
        container[pos++] = (char) (k * 64 + numberOfTrailingZeros(bitset));
        bitset &= (bitset - 1);
      }
    }
  }

  /**
   * Compute the bitwise ANDNOT between two long arrays and write the set bits in the container.
   *
   * @param container where we write
   * @param bitmap1 first bitmap
   * @param bitmap2 second bitmap
   */
  public static void fillArrayANDNOT(
      final char[] container, final long[] bitmap1, final long[] bitmap2) {
    int pos = 0;
    if (bitmap1.length != bitmap2.length) {
      throw new IllegalArgumentException("not supported");
    }
    for (int k = 0; k < bitmap1.length; ++k) {
      long bitset = bitmap1[k] & (~bitmap2[k]);
      while (bitset != 0) {
        container[pos++] = (char) (k * 64 + numberOfTrailingZeros(bitset));
        bitset &= (bitset - 1);
      }
    }
  }

  /**
   * Compute the bitwise XOR between two long arrays and write the set bits in the container.
   *
   * @param container where we write
   * @param bitmap1 first bitmap
   * @param bitmap2 second bitmap
   */
  public static void fillArrayXOR(
      final char[] container, final long[] bitmap1, final long[] bitmap2) {
    int pos = 0;
    if (bitmap1.length != bitmap2.length) {
      throw new IllegalArgumentException("not supported");
    }
    for (int k = 0; k < bitmap1.length; ++k) {
      long bitset = bitmap1[k] ^ bitmap2[k];
      while (bitset != 0) {
        container[pos++] = (char) (k * 64 + numberOfTrailingZeros(bitset));
        bitset &= (bitset - 1);
      }
    }
  }

  /**
   * flip bits at start, start+1,..., end-1
   *
   * @param bitmap array of words to be modified
   * @param start first index to be modified (inclusive)
   * @param end last index to be modified (exclusive)
   */
  public static void flipBitmapRange(long[] bitmap, int start, int end) {
    if (start == end) {
      return;
    }
    int firstword = start / 64;
    int endword = (end - 1) / 64;
    bitmap[firstword] ^= ~(~0L << start);
    for (int i = firstword; i < endword; i++) {
      bitmap[i] = ~bitmap[i];
    }
    bitmap[endword] ^= ~0L >>> -end;
  }

  /**
   * Hamming weight of the 64-bit words involved in the range
   *  start, start+1,..., end-1, that is, it will compute the
   * cardinality of the bitset from index (floor(start/64) to floor((end-1)/64))
   * inclusively.
   *
   * @param bitmap array of words representing a bitset
   * @param start first index  (inclusive)
   * @param end last index (exclusive)
   * @return the hamming weight of the corresponding words
   */
  @Deprecated
  public static int cardinalityInBitmapWordRange(long[] bitmap, int start, int end) {
    if (start >= end) {
      return 0;
    }
    int firstword = start / 64;
    int endword = (end - 1) / 64;
    int answer = 0;
    for (int i = firstword; i <= endword; i++) {
      answer += Long.bitCount(bitmap[i]);
    }
    return answer;
  }

  /**
   * Hamming weight of the bitset in the range
   *  start, start+1,..., end-1
   *
   * @param bitmap array of words representing a bitset
   * @param start first index  (inclusive)
   * @param end last index  (exclusive)
   * @return the hamming weight of the corresponding range
   */
  public static int cardinalityInBitmapRange(long[] bitmap, int start, int end) {
    if (start >= end) {
      return 0;
    }
    int firstword = start / 64;
    int endword = (end - 1) / 64;
    if (firstword == endword) {
      return Long.bitCount(bitmap[firstword] & ((~0L << start) & (~0L >>> -end)));
    }
    int answer = Long.bitCount(bitmap[firstword] & (~0L << start));
    for (int i = firstword + 1; i < endword; i++) {
      answer += Long.bitCount(bitmap[i]);
    }
    answer += Long.bitCount(bitmap[endword] & (~0L >>> -end));
    return answer;
  }

  protected static char highbits(int x) {
    return (char) (x >>> 16);
  }

  protected static char highbits(long x) {
    return (char) (x >>> 16);
  }

  // starts with binary search and finishes with a sequential search
  protected static int hybridUnsignedBinarySearch(
      final char[] array, final int begin, final int end, final char k) {
    // next line accelerates the possibly common case where the value would
    // be inserted at the end
    if ((end > 0) && ((array[end - 1]) < (int) k)) {
      return -end - 1;
    }
    int low = begin;
    int high = end - 1;
    // 32 in the next line matches the size of a cache line
    while (low + 32 <= high) {
      final int middleIndex = (low + high) >>> 1;
      final int middleValue = (array[middleIndex]);

      if (middleValue < (int) k) {
        low = middleIndex + 1;
      } else if (middleValue > (int) k) {
        high = middleIndex - 1;
      } else {
        return middleIndex;
      }
    }
    // we finish the job with a sequential search
    int x = low;
    for (; x <= high; ++x) {
      final int val = (array[x]);
      if (val >= (int) k) {
        if (val == (int) k) {
          return x;
        }
        break;
      }
    }
    return -(x + 1);
  }

  protected static char lowbits(int x) {
    return (char) x;
  }

  protected static char lowbits(long x) {
    return (char) x;
  }

  protected static int lowbitsAsInteger(int x) {
    return x & 0xFFFF;
  }

  protected static int lowbitsAsInteger(long x) {
    return (int) (x & 0xFFFF);
  }

  public static int maxLowBitAsInteger() {
    return 0xFFFF;
  }

  /**
   * clear bits at start, start+1,..., end-1
   *
   * @param bitmap array of words to be modified
   * @param start first index to be modified (inclusive)
   * @param end last index to be modified (exclusive)
   */
  public static void resetBitmapRange(long[] bitmap, int start, int end) {
    if (start == end) {
      return;
    }
    int firstword = start / 64;
    int endword = (end - 1) / 64;

    if (firstword == endword) {
      bitmap[firstword] &= ~((~0L << start) & (~0L >>> -end));
      return;
    }
    bitmap[firstword] &= ~(~0L << start);
    for (int i = firstword + 1; i < endword; i++) {
      bitmap[i] = 0;
    }
    bitmap[endword] &= ~(~0L >>> -end);
  }

  /**
   * Intersects the bitmap with the array, returning the cardinality of the result
   * @param bitmap the bitmap, modified
   * @param array the array, not modified
   * @param length how much of the array to consume
   * @return the size of the intersection, i.e. how many bits still set in the bitmap
   */
  public static int intersectArrayIntoBitmap(long[] bitmap, char[] array, int length) {
    if (length == 0) {
      // An empty array leaves no bits set.
      Arrays.fill(bitmap, 0L);
      return 0;
    }
    int lastWordIndex = 0;
    int wordIndex = 0;
    long word = 0L;
    int cardinality = 0;
    for (int i = 0; i < length; ++i) {
      wordIndex = array[i] >>> 6;
      if (wordIndex != lastWordIndex) {
        bitmap[lastWordIndex] &= word;
        cardinality += Long.bitCount(bitmap[lastWordIndex]);
        word = 0L;
        Arrays.fill(bitmap, lastWordIndex + 1, wordIndex, 0L);
        lastWordIndex = wordIndex;
      }
      word |= 1L << array[i];
    }
    if (word != 0L) {
      bitmap[wordIndex] &= word;
      cardinality += Long.bitCount(bitmap[lastWordIndex]);
    }
    if (wordIndex < bitmap.length) {
      Arrays.fill(bitmap, wordIndex + 1, bitmap.length, 0L);
    }
    return cardinality;
  }

  /**
   * Given a word w, return the position of the jth true bit.
   *
   * @param w word
   * @param j index
   * @return position of jth true bit in w
   */
  public static int select(long w, int j) {
    int seen = 0;
    // Divide 64bit
    int part = (int) w;
    int n = Integer.bitCount(part);
    if (n <= j) {
      part = (int) (w >>> 32);
      seen += 32;
      j -= n;
    }
    int ww = part;

    // Divide 32bit
    part = ww & 0xFFFF;

    n = Integer.bitCount(part);
    if (n <= j) {

      part = ww >>> 16;
      seen += 16;
      j -= n;
    }
    ww = part;

    // Divide 16bit
    part = ww & 0xFF;
    n = Integer.bitCount(part);
    if (n <= j) {
      part = ww >>> 8;
      seen += 8;
      j -= n;
    }
    ww = part;

    // Lookup in final byte
    int counter;
    for (counter = 0; counter < 8; counter++) {
      j -= (ww >>> counter) & 1;
      if (j < 0) {
        break;
      }
    }
    return seen + counter;
  }

  /**
   * set bits at start, start+1,..., end-1
   *
   * @param bitmap array of words to be modified
   * @param start first index to be modified (inclusive)
   * @param end last index to be modified (exclusive)
   */
  public static void setBitmapRange(long[] bitmap, int start, int end) {
    if (start == end) {
      return;
    }
    int firstword = start / 64;
    int endword = (end - 1) / 64;
    if (firstword == endword) {
      bitmap[firstword] |= (~0L << start) & (~0L >>> -end);
      return;
    }
    bitmap[firstword] |= ~0L << start;
    for (int i = firstword + 1; i < endword; i++) {
      bitmap[i] = ~0L;
    }
    bitmap[endword] |= ~0L >>> -end;
  }

  /**
   * set bits at start, start+1,..., end-1 and report the
   * cardinality change
   *
   * @param bitmap array of words to be modified
   * @param start first index to be modified (inclusive)
   * @param end last index to be modified (exclusive)
   * @return cardinality change
   */
  @Deprecated
  public static int setBitmapRangeAndCardinalityChange(long[] bitmap, int start, int end) {
    int cardbefore = cardinalityInBitmapWordRange(bitmap, start, end);
    setBitmapRange(bitmap, start, end);
    int cardafter = cardinalityInBitmapWordRange(bitmap, start, end);
    return cardafter - cardbefore;
  }

  /**
   * flip  bits at start, start+1,..., end-1 and report the
   * cardinality change
   *
   * @param bitmap array of words to be modified
   * @param start first index to be modified (inclusive)
   * @param end last index to be modified (exclusive)
   * @return cardinality change
   */
  @Deprecated
  public static int flipBitmapRangeAndCardinalityChange(long[] bitmap, int start, int end) {
    int cardbefore = cardinalityInBitmapWordRange(bitmap, start, end);
    flipBitmapRange(bitmap, start, end);
    int cardafter = cardinalityInBitmapWordRange(bitmap, start, end);
    return cardafter - cardbefore;
  }

  /**
   * reset  bits at start, start+1,..., end-1 and report the
   * cardinality change
   *
   * @param bitmap array of words to be modified
   * @param start first index to be modified (inclusive)
   * @param end last index to be modified (exclusive)
   * @return cardinality change
   */
  @Deprecated
  public static int resetBitmapRangeAndCardinalityChange(long[] bitmap, int start, int end) {
    int cardbefore = cardinalityInBitmapWordRange(bitmap, start, end);
    resetBitmapRange(bitmap, start, end);
    int cardafter = cardinalityInBitmapWordRange(bitmap, start, end);
    return cardafter - cardbefore;
  }

  /**
   * Look for value k in the sorted array in the range [0,end) and return its index, or -1 if it
   * is absent. This is tuned for membership queries: a plain lower-bound search (no early exit on
   * equality, which is rarely taken and costs an extra branch per step), finished by a linear
   * scan.
   *
   * @param array array where we search
   * @param end last index (exclusive)
   * @param k value we search for
   * @return index of k, or -1
   */
  public static int searchForContains(final char[] array, final int end, final char k) {
    int low = 0;
    int high = end;
    while (high - low > 32) {
      final int middle = (low + high) >>> 1;
      if (array[middle] < k) {
        low = middle + 1;
      } else {
        high = middle;
      }
    }
    while (low < high && array[low] < k) {
      low++;
    }
    return (low < end && array[low] == k) ? low : -1;
  }

  /**
   * Look for value k in array in the range [begin,end). If the value is found, return its index. If
   * not, return -(i+1) where i is the index where the value would be inserted. The array is assumed
   * to contain sorted values where shorts are interpreted as unsigned integers.
   *
   * @param array array where we search
   * @param begin first index (inclusive)
   * @param end last index (exclusive)
   * @param k value we search for
   * @return count
   */
  public static int unsignedBinarySearch(
      final char[] array, final int begin, final int end, final char k) {
    if (USE_HYBRID_BINSEARCH) {
      return hybridUnsignedBinarySearch(array, begin, end, k);
    } else {
      return branchyUnsignedBinarySearch(array, begin, end, k);
    }
  }

  /**
   * Compute the difference between two sorted lists and write the result to the provided output
   * array
   *
   * @param set1 first array
   * @param length1 length of first array
   * @param set2 second array
   * @param length2 length of second array
   * @param buffer output array
   * @return cardinality of the difference
   */
  public static int unsignedDifference(
      final char[] set1,
      final int length1,
      final char[] set2,
      final int length2,
      final char[] buffer) {
    int pos = 0;
    int k1 = 0, k2 = 0;
    if (0 == length2) {
      System.arraycopy(set1, 0, buffer, 0, length1);
      return length1;
    }
    if (0 == length1) {
      return 0;
    }
    char s1 = set1[k1];
    char s2 = set2[k2];
    while (true) {
      if (s1 < s2) {
        buffer[pos++] = s1;
        ++k1;
        if (k1 >= length1) {
          break;
        }
        s1 = set1[k1];
      } else if (s1 == s2) {
        ++k1;
        ++k2;
        if (k1 >= length1) {
          break;
        }
        if (k2 >= length2) {
          System.arraycopy(set1, k1, buffer, pos, length1 - k1);
          return pos + length1 - k1;
        }
        s1 = set1[k1];
        s2 = set2[k2];
      } else { // if (val1>val2)
        ++k2;
        if (k2 >= length2) {
          System.arraycopy(set1, k1, buffer, pos, length1 - k1);
          return pos + length1 - k1;
        }
        s2 = set2[k2];
      }
    }
    return pos;
  }

  /**
   * Compute the difference between two sorted lists and write the result to the provided output
   * array
   *
   * @param set1 first array
   * @param set2 second array
   * @param buffer output array
   * @return cardinality of the difference
   */
  public static int unsignedDifference(CharIterator set1, CharIterator set2, final char[] buffer) {
    int pos = 0;
    if (!set2.hasNext()) {
      while (set1.hasNext()) {
        buffer[pos++] = set1.next();
      }
      return pos;
    }
    if (!set1.hasNext()) {
      return 0;
    }
    char v1 = set1.next();
    char v2 = set2.next();
    while (true) {
      if ((v1) < (v2)) {
        buffer[pos++] = v1;
        if (!set1.hasNext()) {
          return pos;
        }
        v1 = set1.next();
      } else if (v1 == v2) {
        if (!set1.hasNext()) {
          break;
        }
        if (!set2.hasNext()) {
          while (set1.hasNext()) {
            buffer[pos++] = set1.next();
          }
          return pos;
        }
        v1 = set1.next();
        v2 = set2.next();
      } else { // if (val1>val2)
        if (!set2.hasNext()) {
          buffer[pos++] = v1;
          while (set1.hasNext()) {
            buffer[pos++] = set1.next();
          }
          return pos;
        }
        v2 = set2.next();
      }
    }
    return pos;
  }

  /**
   * Compute the exclusive union of two sorted lists and write the result to the provided output
   * array
   *
   * @param set1 first array
   * @param length1 length of first array
   * @param set2 second array
   * @param length2 length of second array
   * @param buffer output array
   * @return cardinality of the exclusive union
   */
  public static int unsignedExclusiveUnion2by2(
      final char[] set1,
      final int length1,
      final char[] set2,
      final int length2,
      final char[] buffer) {
    int pos = 0;
    int k1 = 0, k2 = 0;
    if (0 == length2) {
      System.arraycopy(set1, 0, buffer, 0, length1);
      return length1;
    }
    if (0 == length1) {
      System.arraycopy(set2, 0, buffer, 0, length2);
      return length2;
    }
    char s1 = set1[k1];
    char s2 = set2[k2];
    while (true) {
      if (s1 < s2) {
        buffer[pos++] = s1;
        ++k1;
        if (k1 >= length1) {
          System.arraycopy(set2, k2, buffer, pos, length2 - k2);
          return pos + length2 - k2;
        }
        s1 = set1[k1];
      } else if (s1 == s2) {
        ++k1;
        ++k2;
        if (k1 >= length1) {
          System.arraycopy(set2, k2, buffer, pos, length2 - k2);
          return pos + length2 - k2;
        }
        if (k2 >= length2) {
          System.arraycopy(set1, k1, buffer, pos, length1 - k1);
          return pos + length1 - k1;
        }
        s1 = set1[k1];
        s2 = set2[k2];
      } else { // if (val1>val2)
        buffer[pos++] = s2;
        ++k2;
        if (k2 >= length2) {
          System.arraycopy(set1, k1, buffer, pos, length1 - k1);
          return pos + length1 - k1;
        }
        s2 = set2[k2];
      }
    }
    // return pos;
  }

  /**
   * Intersect two sorted lists and write the result to the provided output array
   *
   * @param set1 first array
   * @param length1 length of first array
   * @param set2 second array
   * @param length2 length of second array
   * @param buffer output array
   * @return cardinality of the intersection
   */
  public static int unsignedIntersect2by2(
      final char[] set1,
      final int length1,
      final char[] set2,
      final int length2,
      final char[] buffer) {
    final int THRESHOLD = 25;
    if (set1.length * THRESHOLD < set2.length) {
      return unsignedOneSidedGallopingIntersect2by2(set1, length1, set2, length2, buffer);
    } else if (set2.length * THRESHOLD < set1.length) {
      return unsignedOneSidedGallopingIntersect2by2(set2, length2, set1, length1, buffer);
    } else {
      return unsignedLocalIntersect2by2(set1, length1, set2, length2, buffer);
    }
  }

  /**
   * Checks if two arrays intersect
   *
   * @param set1 first array
   * @param length1 length of first array
   * @param set2 second array
   * @param length2 length of second array
   * @return true if they intersect
   */
  public static boolean unsignedIntersects(char[] set1, int length1, char[] set2, int length2) {
    // galloping might be faster, but we do not expect this function to be slow
    if ((0 == length1) || (0 == length2)) {
      return false;
    }
    int k1 = 0;
    int k2 = 0;
    char s1 = set1[k1];
    char s2 = set2[k2];
    mainwhile:
    while (true) {
      if (s2 < s1) {
        do {
          ++k2;
          if (k2 == length2) {
            break mainwhile;
          }
          s2 = set2[k2];
        } while (s2 < s1);
      }
      if (s1 < s2) {
        do {
          ++k1;
          if (k1 == length1) {
            break mainwhile;
          }
          s1 = set1[k1];
        } while (s1 < s2);
      } else {
        return true;
      }
    }
    return false;
  }

  protected static int unsignedLocalIntersect2by2(
      final char[] set1,
      final int length1,
      final char[] set2,
      final int length2,
      final char[] buffer) {
    if ((0 == length1) || (0 == length2)) {
      return 0;
    }
    int k1 = 0;
    int k2 = 0;
    int pos = 0;
    char s1 = set1[k1];
    char s2 = set2[k2];

    mainwhile:
    while (true) {
      int v1 = (s1);
      int v2 = s2;
      if (v2 < v1) {
        do {
          ++k2;
          if (k2 == length2) {
            break mainwhile;
          }
          s2 = set2[k2];
          v2 = s2;
        } while (v2 < v1);
      }
      if (v1 < v2) {
        do {
          ++k1;
          if (k1 == length1) {
            break mainwhile;
          }
          s1 = set1[k1];
          v1 = s1;
        } while (v1 < v2);
      } else {
        // (set2[k2] == set1[k1])
        buffer[pos++] = s1;
        ++k1;
        if (k1 == length1) {
          break;
        }
        ++k2;
        if (k2 == length2) {
          break;
        }
        s1 = set1[k1];
        s2 = set2[k2];
      }
    }
    return pos;
  }

  /**
   * Compute the cardinality of the intersection
   * @param set1 first set
   * @param length1 how many values to consider in the first set
   * @param set2 second set
   * @param length2 how many values to consider in the second set
   * @return cardinality of the intersection
   */
  public static int unsignedLocalIntersect2by2Cardinality(
      final char[] set1, final int length1, final char[] set2, final int length2) {
    if ((0 == length1) || (0 == length2)) {
      return 0;
    }
    int k1 = 0;
    int k2 = 0;
    int pos = 0;
    char s1 = set1[k1];
    char s2 = set2[k2];

    mainwhile:
    while (true) {
      int v1 = s1;
      int v2 = s2;
      if (v2 < v1) {
        do {
          ++k2;
          if (k2 == length2) {
            break mainwhile;
          }
          s2 = set2[k2];
          v2 = s2;
        } while (v2 < v1);
      }
      if (v1 < v2) {
        do {
          ++k1;
          if (k1 == length1) {
            break mainwhile;
          }
          s1 = set1[k1];
          v1 = s1;
        } while (v1 < v2);
      } else {
        // (set2[k2] == set1[k1])
        pos++;
        ++k1;
        if (k1 == length1) {
          break;
        }
        ++k2;
        if (k2 == length2) {
          break;
        }
        s1 = set1[k1];
        s2 = set2[k2];
      }
    }
    return pos;
  }

  protected static int unsignedOneSidedGallopingIntersect2by2(
      final char[] smallSet,
      final int smallLength,
      final char[] largeSet,
      final int largeLength,
      final char[] buffer) {
    if (0 == smallLength) {
      return 0;
    }
    int k1 = 0;
    int k2 = 0;
    int pos = 0;
    char s1 = largeSet[k1];
    char s2 = smallSet[k2];
    while (true) {
      if (s1 < s2) {
        k1 = advanceUntil(largeSet, k1, largeLength, s2);
        if (k1 == largeLength) {
          break;
        }
        s1 = largeSet[k1];
      }
      if (s2 < s1) {
        ++k2;
        if (k2 == smallLength) {
          break;
        }
        s2 = smallSet[k2];
      } else {
        // (set2[k2] == set1[k1])
        buffer[pos++] = s2;
        ++k2;
        if (k2 == smallLength) {
          break;
        }
        s2 = smallSet[k2];
        k1 = advanceUntil(largeSet, k1, largeLength, s2);
        if (k1 == largeLength) {
          break;
        }
        s1 = largeSet[k1];
      }
    }
    return pos;
  }

  /**
   * Unite two sorted lists and write the result to the provided output array
   *
   * @param set1 first array
   * @param offset1 offset of first array
   * @param length1 length of first array
   * @param set2 second array
   * @param offset2 offset of second array
   * @param length2 length of second array
   * @param buffer output array
   * @return cardinality of the union
   */
  public static int unsignedUnion2by2(
      final char[] set1,
      final int offset1,
      final int length1,
      final char[] set2,
      final int offset2,
      final int length2,
      final char[] buffer) {
    if (0 == length2) {
      System.arraycopy(set1, offset1, buffer, 0, length1);
      return length1;
    }
    if (0 == length1) {
      System.arraycopy(set2, offset2, buffer, 0, length2);
      return length2;
    }
    int pos = 0;
    int k1 = offset1, k2 = offset2;
    char s1 = set1[k1];
    char s2 = set2[k2];
    while (true) {
      int v1 = s1;
      int v2 = s2;
      if (v1 < v2) {
        buffer[pos++] = s1;
        ++k1;
        if (k1 >= length1 + offset1) {
          System.arraycopy(set2, k2, buffer, pos, length2 - k2 + offset2);
          return pos + length2 - k2 + offset2;
        }
        s1 = set1[k1];
      } else if (v1 == v2) {
        buffer[pos++] = s1;
        ++k1;
        ++k2;
        if (k1 >= length1 + offset1) {
          System.arraycopy(set2, k2, buffer, pos, length2 - k2 + offset2);
          return pos + length2 - k2 + offset2;
        }
        if (k2 >= length2 + offset2) {
          System.arraycopy(set1, k1, buffer, pos, length1 - k1 + offset1);
          return pos + length1 - k1 + offset1;
        }
        s1 = set1[k1];
        s2 = set2[k2];
      } else { // if (set1[k1]>set2[k2])
        buffer[pos++] = s2;
        ++k2;
        if (k2 >= length2 + offset2) {
          System.arraycopy(set1, k1, buffer, pos, length1 - k1 + offset1);
          return pos + length1 - k1 + offset1;
        }
        s2 = set2[k2];
      }
    }
    // return pos;
  }

  /**
   * Equivalent to {@link Integer#toUnsignedLong(int)}.
   *
   * @param x the value to convert to an unsigned {@code long}
   * @return the argument converted to {@code long} by an unsigned conversion
   */
  public static long toUnsignedLong(int x) {
    return Integer.toUnsignedLong(x);
  }

  /**
   * Sorts the data by the 16 bit prefix using Radix sort.
   * The resulting data will be partially sorted if you just
   * take into account the most significant 16 bits. The least
   * significant 16 bits are unsorted. Note that we treat int values
   * as unsigned integers (from 0 to 2^32).
   * @param data - the data (sorted in place)
   */
  public static void partialRadixSort(int[] data) {
    int[] low = new int[257];
    int[] high = new int[257];
    for (int value : data) {
      ++low[((value >>> 16) & 0xFF) + 1];
      ++high[(value >>> 24) + 1];
    }
    // avoid passes over the data if it's not required
    boolean sortLow = low[1] < data.length;
    boolean sortHigh = high[1] < data.length;
    if (!sortLow && !sortHigh) {
      return;
    }
    int[] copy = new int[data.length];
    if (sortLow) {
      for (int i = 1; i < low.length; ++i) {
        low[i] += low[i - 1];
      }
      for (int value : data) {
        copy[low[(value >>> 16) & 0xFF]++] = value;
      }
    }
    if (sortHigh) {
      for (int i = 1; i < high.length; ++i) {
        high[i] += high[i - 1];
      }
      if (sortLow) {
        for (int value : copy) {
          data[high[value >>> 24]++] = value;
        }
      } else {
        for (int value : data) {
          copy[high[value >>> 24]++] = value;
        }
        System.arraycopy(copy, 0, data, 0, data.length);
      }
    } else {
      System.arraycopy(copy, 0, data, 0, data.length);
    }
  }

  /**
   * It computes the intersection of the containers' keys between given bitmaps.
   *
   * @param words bitmap buffer
   * @param bitmaps bitmaps
   * @return keys intersection
   */
  static char[] intersectKeys(long[] words, RoaringBitmap[] bitmaps) {
    RoaringBitmap first = bitmaps[0];
    for (int i = 0; i < first.highLowContainer.size; ++i) {
      char key = first.highLowContainer.keys[i];
      words[key >>> 6] |= 1L << key;
    }
    int numContainers = first.highLowContainer.size;
    for (int i = 1; i < bitmaps.length && numContainers > 0; ++i) {
      numContainers =
          Util.intersectArrayIntoBitmap(
              words, bitmaps[i].highLowContainer.keys, bitmaps[i].highLowContainer.size);
    }
    if (numContainers == 0) {
      return new char[0];
    }
    // Keys are 16-bit. Words past a container are not keys, even if the caller
    // buffer is longer.
    int keyWords = words.length;
    int maxWords = BitmapContainer.MAX_CAPACITY / 64;
    if (keyWords > maxWords) {
      keyWords = maxWords;
    }
    return BitSetUtil.arrayContainerBufferOf(0, keyWords, numContainers, words);
  }

  /**
   * Private constructor to prevent instantiation of utility class
   */
  private Util() {}

  /**
   * Fill the array with set bits
   *
   * @param bitmap source bitmap
   * @param array container (should be sufficiently large)
   */
  public static void fillArray(long[] bitmap, final char[] array) {
    fillArray(bitmap, array, bitmap.length);
  }

  /**
   * Fill the array with set bits from the first {@code words} of {@code bitmap}.
   *
   * @param bitmap source bitmap
   * @param array container (should be sufficiently large)
   * @param words how many words to read. Words past a container are not bits.
   */
  public static void fillArray(long[] bitmap, final char[] array, int words) {
    int pos = 0;
    int base = 0;
    int maxWords = BitmapContainer.MAX_CAPACITY / 64;
    int n = words < bitmap.length ? words : bitmap.length;
    if (n > maxWords) {
      n = maxWords;
    }
    for (int k = 0; k < n; ++k) {
      long bitset = bitmap[k];
      while (bitset != 0) {
        array[pos++] = (char) (base + numberOfTrailingZeros(bitset));
        bitset &= (bitset - 1);
      }
      base += 64;
    }
  }
}
