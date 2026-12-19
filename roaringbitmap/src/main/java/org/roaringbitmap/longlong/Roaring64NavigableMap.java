/*
 * (c) the authors Licensed under the Apache License, Version 2.0.
 */
package org.roaringbitmap.longlong;

import org.roaringbitmap.BitmapDataProvider;
import org.roaringbitmap.BitmapDataProviderSupplier;
import org.roaringbitmap.ContainerHash;
import org.roaringbitmap.IntConsumer;
import org.roaringbitmap.IntIterator;
import org.roaringbitmap.RoaringBitmap;
import org.roaringbitmap.RoaringBitmapPrivate;
import org.roaringbitmap.RoaringBitmapSupplier;
import org.roaringbitmap.Util;
import org.roaringbitmap.buffer.MutableRoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmapPrivate;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.DataOutput;
import java.io.DataOutputStream;
import java.io.Externalizable;
import java.io.IOException;
import java.io.ObjectInput;
import java.io.ObjectOutput;
import java.io.UnsupportedEncodingException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.AbstractMap;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;
import java.util.Map;
import java.util.Map.Entry;
import java.util.NavigableMap;
import java.util.NoSuchElementException;
import java.util.SortedMap;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.TreeMap;
import java.util.stream.LongStream;
import java.util.stream.StreamSupport;

/**
 * Roaring64NavigableMap extends RoaringBitmap to the whole range of longs (or unsigned longs). It
 * enables a greater cardinality, up to 2*Long.MAX_VALUE-1
 *
 * Longs are added by default in unsigned sorted order (i.e. -1L is the greatest long to be added
 * while 0 has no previous value). It can be configured to signed sorted order (in which case, 0 is
 * preceded by -1). That is, they are treated as unsigned integers (see Java 8's
 * Integer.toUnsignedLong function). Up to 4294967296 integers can be stored.
 *
 *
 *
 */
// this class is not thread-safe
// @Beta: this class is still in early stage. Its API may change and has not proofed itself as
// bug-proof
public class Roaring64NavigableMap implements Externalizable, LongBitmapDataProvider {

  // Default id of this class in RoaringBitmap 1.6.31. stream() and
  // deserializePortable(ByteBuffer) must not change it.
  private static final long serialVersionUID = 8468077649095883141L;

  // The initial format of Roaring64NavigableMap
  // 1: a boolean indicating if we process signed or unsigned longs
  // 2: an int indicating the umber of highToLow buckets
  // 3: loop over buckets: an int representating the high part,
  // then the lowParts as standard RoaringBitmaps format
  public static final int SERIALIZATION_MODE_LEGACY = 0;

  // The format of Roaring64NavigableMap as defined in
  // https://github.com/RoaringBitmap/RoaringFormatSpec#extention-for-64-bit-implementations
  // It is compatible with CRoaring and GoRoaring
  // https://github.com/RoaringBitmap/CRoaring/blob/master/cpp/roaring64map.hh#L959
  // https://github.com/RoaringBitmap/CRoaring/blob/master/cpp/roaring64map.hh#L991
  // https://github.com/RoaringBitmap/CRoaring/commit/efcb83dcdf332f02cde058a48574f5b7b14f73fb
  // 1: a boolean indicating if we process signed or unsigned longs
  // 2: an int indicating the umber of highToLow buckets
  // 3: loop over buckets: an int representating the high part,
  // then the lowParts as standard RoaringBitmaps format
  public static final int SERIALIZATION_MODE_PORTABLE = 1;

  // As of RoaringBitmap 0.X, we stick to the legacy format for retrocompatibility
  // RoaringBitmap 1.X may switch to the portable format by default
  public static int SERIALIZATION_MODE = SERIALIZATION_MODE_LEGACY;

  // Not final to enable initialization in Externalizable.readObject
  private NavigableMap<Integer, BitmapDataProvider> highToBitmap;

  // If true, we handle longs a plain java longs: -1 if right before 0
  // If false, we handle longs as unsigned longs: 0 has no predecessor and Long.MAX_VALUE + 1L is
  // expressed as a negative long
  // Not final to enable initialization in Externalizable.readObject
  private boolean signedLongs = false;

  private transient BitmapDataProviderSupplier supplier;

  // By default, we cache cardinalities
  private transient boolean doCacheCardinalities = true;

  // Nonempty endpoints from the last uncached cardinality pass. Unsigned stream() uses
  // them so it does not walk the map again. Empty buckets are not endpoints.
  private transient boolean unsignedEndpointsKnown = false;
  private transient int firstNonEmptyHigh = 0;
  private transient int lastNonEmptyHigh = 0;

  // Prevent recomputing all cardinalities when requesting consecutive ranks
  private transient int firstHighNotValid = highestHigh() + 1;

  // Earliest high touched by naivelazyor since the last repairAfterLazy.
  // A later union must not move this forward, and repair must drop a cache that
  // was rebuilt from buckets whose cardinalities were still lazy.
  private transient boolean pendingLazyOr = false;
  private transient int pendingLazyOrHigh;

  // This boolean needs firstHighNotValid == Integer.MAX_VALUE to be allowed to be true
  // If false, it means nearly all cumulated cardinalities are valid, except high=Integer.MAX_VALUE
  // If true, it means all cumulated cardinalities are valid, even high=Integer.MAX_VALUE
  private transient boolean allValid = false;

  // TODO: I would prefer not managing arrays myself
  private transient long[] sortedCumulatedCardinality = new long[0];
  private transient int[] sortedHighs = new int[0];
  // Leading entries of sortedHighs that are strictly below firstHighNotValid.
  // The tail is unused. Searching or rewriting it makes each invalidation scan the whole cache.
  private transient int sortedHighsValid = 0;

  // Read ahead only while the requested high keeps moving forward. An update
  // drops the prefix and this growth with it.
  private transient int previousEnsuredHigh = 0;
  private transient boolean hasPreviousEnsuredHigh = false;
  private transient int cumulativeBatch = 0;

  // We guess consecutive .addLong will be on proximate longs: we remember the bitmap attached to
  // this bucket in order to skip the indirection
  private transient Map.Entry<Integer, BitmapDataProvider> latestAddedHigh = null;

  private static final boolean DEFAULT_ORDER_IS_SIGNED = false;
  private static final boolean DEFAULT_CARDINALITIES_ARE_CACHED = true;

  /**
   * By default, we consider longs are unsigned longs: normal longs: 0 is the lowest possible long.
   * Long.MAX_VALUE is followed by Long.MIN_VALUE. -1L is the highest possible value
   */
  public Roaring64NavigableMap() {
    this(DEFAULT_ORDER_IS_SIGNED);
  }

  /**
   *
   * By default, use RoaringBitmap as underlyings {@link BitmapDataProvider}
   *
   * @param signedLongs true if longs has to be ordered as plain java longs. False to handle them as
   *        unsigned 64bits long (as RoaringBitmap with unsigned integers)
   */
  public Roaring64NavigableMap(boolean signedLongs) {
    this(signedLongs, DEFAULT_CARDINALITIES_ARE_CACHED);
  }

  /**
   * By default, use RoaringBitmap as underlyings {@link BitmapDataProvider}
   *
   * @param signedLongs true if longs has to be ordered as plain java longs. False to handle them as
   *        unsigned 64bits long (as RoaringBitmap with unsigned integers)
   * @param cacheCardinalities true if cardinalities have to be cached. It will prevent many
   *        iteration along the NavigableMap
   */
  public Roaring64NavigableMap(boolean signedLongs, boolean cacheCardinalities) {
    this(signedLongs, cacheCardinalities, new RoaringBitmapSupplier());
  }

  /**
   * By default, longs are managed as unsigned longs and cardinalities are cached.
   *
   * @param supplier provide the logic to instantiate new {@link BitmapDataProvider}, typically
   *        instantiated once per high.
   */
  public Roaring64NavigableMap(BitmapDataProviderSupplier supplier) {
    this(DEFAULT_ORDER_IS_SIGNED, DEFAULT_CARDINALITIES_ARE_CACHED, supplier);
  }

  /**
   * By default, we activating cardinalities caching.
   *
   * @param signedLongs true if longs has to be ordered as plain java longs. False to handle them as
   *        unsigned 64bits long (as RoaringBitmap with unsigned integers)
   * @param supplier provide the logic to instantiate new {@link BitmapDataProvider}, typically
   *        instantiated once per high.
   */
  public Roaring64NavigableMap(boolean signedLongs, BitmapDataProviderSupplier supplier) {
    this(signedLongs, DEFAULT_CARDINALITIES_ARE_CACHED, supplier);
  }

  /**
   *
   * @param signedLongs true if longs has to be ordered as plain java longs. False to handle them as
   *        unsigned 64bits long (as RoaringBitmap with unsigned integers)
   * @param cacheCardinalities true if cardinalities have to be cached. It will prevent many
   *        iteration along the NavigableMap
   * @param supplier provide the logic to instantiate new {@link BitmapDataProvider}, typically
   *        instantiated once per high.
   */
  public Roaring64NavigableMap(
      boolean signedLongs, boolean cacheCardinalities, BitmapDataProviderSupplier supplier) {
    this.signedLongs = signedLongs;
    this.supplier = supplier;

    if (signedLongs) {
      highToBitmap = new TreeMap<>();
    } else {
      highToBitmap = new TreeMap<>(RoaringIntPacking.unsignedComparator());
    }

    this.doCacheCardinalities = cacheCardinalities;
    resetPerfHelpers();
  }

  private void resetPerfHelpers() {
    firstHighNotValid = RoaringIntPacking.highestHigh(signedLongs) + 1;
    allValid = false;

    sortedCumulatedCardinality = new long[0];
    sortedHighs = new int[0];
    sortedHighsValid = 0;
    previousEnsuredHigh = 0;
    hasPreviousEnsuredHigh = false;
    cumulativeBatch = 0;

    latestAddedHigh = null;
    pendingLazyOr = false;
  }

  // Package-friendly: for the sake of unit-testing
  // @VisibleForTesting
  NavigableMap<Integer, BitmapDataProvider> getHighToBitmap() {
    return highToBitmap;
  }

  // Package-friendly: for the sake of unit-testing
  // @VisibleForTesting
  int getLowestInvalidHigh() {
    return firstHighNotValid;
  }

  // Package-friendly: for the sake of unit-testing
  // @VisibleForTesting
  long[] getSortedCumulatedCardinality() {
    return sortedCumulatedCardinality;
  }

  private static String getClassName(BitmapDataProvider bitmap) {
    if (bitmap == null) {
      return "null";
    } else {
      return bitmap.getClass().getName();
    }
  }

  /**
   * Add the value to the container (set the value to "true"), whether it already appears or not.
   *
   * Java lacks native unsigned longs but the x argument is considered to be unsigned. Within
   * bitmaps, numbers are ordered according to{@link Long#compareUnsigned}. We order the numbers
   * like 0, 1, ..., 9223372036854775807, -9223372036854775808, -9223372036854775807,..., -1.
   *
   * @param x long value
   */
  @Override
  public void addLong(long x) {
    int high = high(x);
    int low = low(x);

    // Copy the reference to prevent race-condition
    Map.Entry<Integer, BitmapDataProvider> local = latestAddedHigh;

    BitmapDataProvider bitmap;
    if (local != null && local.getKey().intValue() == high) {
      bitmap = local.getValue();
    } else {
      bitmap = highToBitmap.get(high);
      if (bitmap == null) {
        bitmap = newRoaringBitmap();
        pushBitmapForHigh(high, bitmap);
      }
      latestAddedHigh = new AbstractMap.SimpleImmutableEntry<>(high, bitmap);
    }
    bitmap.add(low);

    invalidateAboveHigh(high);
  }

  /**
   * Add the integer value to the container (set the value to "true"), whether it already appears or
   * not.
   *
   * Javac lacks native unsigned integers but the x argument is considered to be unsigned. Within
   * bitmaps, numbers are ordered according to{@link Integer#compareUnsigned}. We order the numbers
   * like 0, 1, ..., 2147483647, -2147483648, -2147483647,..., -1.
   *
   * @param x integer value
   */
  public void addInt(int x) {
    addLong(Util.toUnsignedLong(x));
  }

  private BitmapDataProvider newRoaringBitmap() {
    return supplier.newEmpty();
  }

  // An emptied bucket holds no value: remove it, as first(), last() and others expect none.
  private void removeIfEmpty(Integer high, BitmapDataProvider lowBitmap) {
    if (lowBitmap.isEmpty()) {
      highToBitmap.remove(high);
      // addLong must not write to the removed bucket
      latestAddedHigh = null;
    }
  }

  private void invalidateAboveHigh(int high) {
    // Cardinalities at and after this bucket are no longer valid.
    if (compare(firstHighNotValid, high) > 0) {
      firstHighNotValid = high;

      // Drop the prefix at this high. Leave the allocated tail as it is: filling it
      // back to the end on every update recopies keys that were already invalidated.
      int indexNotValid = binarySearch(sortedHighs, 0, sortedHighsValid, high);
      if (indexNotValid >= 0) {
        sortedHighsValid = indexNotValid;
      } else {
        sortedHighsValid = -indexNotValid - 1;
      }
    }
    allValid = false;
    // The next rank is not a continuation of the previous scan.
    hasPreviousEnsuredHigh = false;
    cumulativeBatch = 0;
  }

  private int compare(int x, int y) {
    if (signedLongs) {
      return Integer.compare(x, y);
    } else {
      return RoaringIntPacking.compareUnsigned(x, y);
    }
  }

  private void pushBitmapForHigh(int high, BitmapDataProvider bitmap) {
    // TODO .size is too slow
    // int nbHighBefore = highToBitmap.headMap(high).size();

    BitmapDataProvider previous = highToBitmap.put(high, bitmap);
    assert previous == null : "Should push only not-existing high";
  }

  private int low(long id) {
    return RoaringIntPacking.low(id);
  }

  private int high(long id) {
    return RoaringIntPacking.high(id);
  }

  /**
   * Returns the number of distinct integers added to the bitmap (e.g., number of bits set).
   * In general, it is a a mutator method due to caching: this function modifies
   * the internal state of the bitmap.
   * @return the cardinality
   */
  @Override
  public long getLongCardinality() {
    if (doCacheCardinalities) {
      if (highToBitmap.isEmpty()) {
        return 0L;
      }
      int indexOk = ensureCumulatives(highestHigh());

      // ensureCumulatives may have removed empty bitmaps
      if (highToBitmap.isEmpty()) {
        return 0L;
      }

      return sortedCumulatedCardinality[indexOk - 1];
    } else if (!signedLongs) {
      // One pass records the nonempty endpoints. stream() would otherwise walk a
      // long empty tail a second time, and then walk it backwards.
      long cardinality = 0L;
      boolean seen = false;
      int first = 0;
      int last = 0;
      for (Map.Entry<Integer, BitmapDataProvider> entry : highToBitmap.entrySet()) {
        long count = entry.getValue().getLongCardinality();
        cardinality += count;
        if (count > 0) {
          int high = entry.getKey();
          if (!seen) {
            first = high;
            seen = true;
          }
          last = high;
        }
      }
      unsignedEndpointsKnown = seen;
      firstNonEmptyHigh = first;
      lastNonEmptyHigh = last;
      return cardinality;
    } else {
      long cardinality = 0L;
      for (BitmapDataProvider bitmap : highToBitmap.values()) {
        cardinality += bitmap.getLongCardinality();
      }
      return cardinality;
    }
  }

  /**
   * Returns the number of distinct integers added to the bitmap (e.g., number of bits set).
   * In general, it is a a mutator method due to caching: this function modifies
   * the internal state of the bitmap.
   * @return the cardinality as an int
   *
   * @throws UnsupportedOperationException if the cardinality does not fit in an int
   */
  public int getIntCardinality() throws UnsupportedOperationException {
    long cardinality = getLongCardinality();

    if (cardinality > Integer.MAX_VALUE) {
      // TODO: we should handle cardinality fitting in an unsigned int
      throw new UnsupportedOperationException(
          "Cannot call .getIntCardinality as the cardinality is bigger than Integer.MAX_VALUE");
    }

    return (int) cardinality;
  }

  /**
   * Return the jth value stored in this bitmap.
   *
   * @param j index of the value
   *
   * @return the value
   * @throws IllegalArgumentException if j is out of the bounds of the bitmap cardinality
   */
  @Override
  public long select(final long j) throws IllegalArgumentException {
    if (!doCacheCardinalities) {
      return selectNoCache(j);
    }

    // Ensure all cumulatives as we have straightforward way to know in advance the high of the
    // j-th value
    int indexOk = ensureCumulatives(highestHigh());

    if (highToBitmap.isEmpty()) {
      return throwSelectInvalidIndex(j);
    }

    // Use normal binarySearch as cardinality does not depends on considering longs signed or
    // unsigned
    // We need sortedCumulatedCardinality not to contain duplicated, else binarySearch may return
    // any of the duplicates: we need to ensure it holds no high associated to an empty bitmap
    int position = Arrays.binarySearch(sortedCumulatedCardinality, 0, indexOk, j);

    if (position >= 0) {
      if (position == indexOk - 1) {
        // .select has been called on this.getCardinality
        return throwSelectInvalidIndex(j);
      }

      // There is a bucket leading to this cardinality: the j-th element is the first element of
      // next bucket
      int high = sortedHighs[position + 1];
      BitmapDataProvider nextBitmap = highToBitmap.get(high);
      return RoaringIntPacking.pack(high, nextBitmap.select(0));
    } else {
      // There is no bucket with this cardinality
      int insertionPoint = -position - 1;

      final long previousBucketCardinality;
      if (insertionPoint == 0) {
        previousBucketCardinality = 0L;
      } else if (insertionPoint >= indexOk) {
        return throwSelectInvalidIndex(j);
      } else {
        previousBucketCardinality = sortedCumulatedCardinality[insertionPoint - 1];
      }

      // We get a 'select' query for a single bitmap: should fit in an int
      final int givenBitmapSelect = (int) (j - previousBucketCardinality);

      int high = sortedHighs[insertionPoint];
      BitmapDataProvider lowBitmap = highToBitmap.get(high);
      int low = lowBitmap.select(givenBitmapSelect);

      return RoaringIntPacking.pack(high, low);
    }
  }

  // For benchmarks: compute without using cardinalities cache
  // https://github.com/RoaringBitmap/CRoaring/blob/master/cpp/roaring64map.hh
  private long selectNoCache(long j) {
    long left = j;

    for (Entry<Integer, BitmapDataProvider> entry : highToBitmap.entrySet()) {
      long lowCardinality = entry.getValue().getCardinality();

      if (left >= lowCardinality) {
        left -= lowCardinality;
      } else {
        // It is legit for left to be negative
        int leftAsUnsignedInt = (int) left;
        return RoaringIntPacking.pack(entry.getKey(), entry.getValue().select(leftAsUnsignedInt));
      }
    }

    return throwSelectInvalidIndex(j);
  }

  private long throwSelectInvalidIndex(long j) {
    // see org.roaringbitmap.buffer.ImmutableRoaringBitmap.select(int)
    throw new IllegalArgumentException(
        "select " + j + " when the cardinality is " + this.getLongCardinality());
  }

  /**
   * For better performance, consider the Use the {@link #forEach forEach} method.
   *
   * @return a custom iterator over set bits, the bits are traversed in ascending sorted order
   */
  public Iterator<Long> iterator() {
    final LongIterator it = getLongIterator();

    return new Iterator<Long>() {

      @Override
      public boolean hasNext() {
        return it.hasNext();
      }

      @Override
      public Long next() {
        return it.next();
      }

      @Override
      public void remove() {
        // TODO?
        throw new UnsupportedOperationException();
      }
    };
  }

  @Override
  public void forEach(final LongConsumer lc) {
    for (final Entry<Integer, BitmapDataProvider> highEntry : highToBitmap.entrySet()) {
      highEntry
          .getValue()
          .forEach(
              new IntConsumer() {

                @Override
                public void accept(int low) {
                  lc.accept(RoaringIntPacking.pack(highEntry.getKey(), low));
                }
              });
    }
  }

  @Override
  public long rankLong(long id) {
    int high = RoaringIntPacking.high(id);
    int low = RoaringIntPacking.low(id);

    if (!doCacheCardinalities) {
      return rankLongNoCache(high, low);
    }

    int indexOk = ensureCumulatives(high);

    int highPosition = binarySearch(sortedHighs, 0, indexOk, high);

    if (highPosition >= 0) {
      // There is a bucket holding this item

      final long previousBucketCardinality;
      if (highPosition == 0) {
        previousBucketCardinality = 0;
      } else {
        previousBucketCardinality = sortedCumulatedCardinality[highPosition - 1];
      }

      BitmapDataProvider lowBitmap = highToBitmap.get(sortedHighs[highPosition]);

      // Rank is previous cardinality plus rank in current bitmap
      return previousBucketCardinality + lowBitmap.rankLong(low);
    } else {
      // There is no bucket holding this item: insertionPoint is previous bitmap
      int insertionPoint = -highPosition - 1;

      if (insertionPoint == 0) {
        // this key is before all inserted keys
        return 0;
      } else {
        // The rank is the cardinality of this previous bitmap
        return sortedCumulatedCardinality[insertionPoint - 1];
      }
    }
  }

  // https://github.com/RoaringBitmap/CRoaring/blob/master/cpp/roaring64map.hh
  private long rankLongNoCache(int high, int low) {
    long result = 0L;

    BitmapDataProvider lastBitmap = highToBitmap.get(high);
    if (lastBitmap == null) {
      // There is no value with same high: the rank is a sum of cardinalities
      for (Entry<Integer, BitmapDataProvider> bitmap : highToBitmap.entrySet()) {
        // compare follows the map order, signed or unsigned
        if (compare(bitmap.getKey(), high) > 0) {
          break;
        } else {
          result += bitmap.getValue().getLongCardinality();
        }
      }
    } else {
      for (BitmapDataProvider bitmap : highToBitmap.values()) {
        if (bitmap == lastBitmap) {
          result += bitmap.rankLong(low);
          break;
        } else {
          result += bitmap.getLongCardinality();
        }
      }
    }

    return result;
  }

  /**
   *
   * @param high for which high bucket should we compute the cardinality
   * @return the highest validatedIndex
   */
  protected int ensureCumulatives(int high) {
    if (allValid) {
      // the whole array is valid (up-to its actual length, not its capacity)
      return highToBitmap.size();
    }
    return extendCumulatives(high);
  }

  // Concurrent readers share this cache. The boundary and the length of the valid prefix have to
  // be read together, or a bucket could be cached at the wrong index.
  private synchronized int extendCumulatives(int high) {
    if (allValid) {
      // another reader has completed the cache
      return highToBitmap.size();
    } else if (compare(high, firstHighNotValid) < 0) {
      // This high is below the first invalid bucket, so it lies in the valid prefix.
      int position = binarySearch(sortedHighs, 0, sortedHighsValid, high);

      if (position >= 0) {
        // This high has a bitmap: +1 as this index will be used as right (excluded) bound in a
        // binary-search
        return position + 1;
      } else {
        // This high has no bitmap: it could be between 2 highs with bitmaps
        int insertionPosition = -position - 1;
        return insertionPosition;
      }
    } else {

      // For each deprecated buckets
      SortedMap<Integer, BitmapDataProvider> tailMap =
          highToBitmap.tailMap(firstHighNotValid, true);

      // sortedHighsValid is the number of cached highs below this boundary.
      // A repeated rank of the same early high must not walk buckets past it.
      // Once ranks move forward, extend a small batch so the next one hits the
      // prefix. Growth resets when that prefix is invalidated.
      boolean forward = hasPreviousEnsuredHigh && compare(high, previousEnsuredHigh) > 0;
      int batch = 0;
      if (forward) {
        if (cumulativeBatch < 32) {
          cumulativeBatch = 32;
        }
        batch = cumulativeBatch;
      }
      int indexOk = sortedHighsValid;
      int extra = 0;
      boolean past = false;
      boolean filledBatch = false;

      Iterator<Entry<Integer, BitmapDataProvider>> it = tailMap.entrySet().iterator();
      while (it.hasNext()) {
        Entry<Integer, BitmapDataProvider> e = it.next();
        int currentHigh = e.getKey();

        if (!past && compare(currentHigh, high) > 0) {
          past = true;
        }
        // An empty bucket past the requested high is left for a full traversal.
        // Removing it here mutates the map under a caller's iterator.
        if (past && e.getValue().isEmpty()) {
          break;
        }
        if (past && extra >= batch) {
          if (batch > 0) {
            filledBatch = true;
          }
          break;
        } else if (e.getValue().isEmpty()) {
          // highToBitmap cannot be modified as we iterate over it
          if (latestAddedHigh != null && latestAddedHigh.getKey().intValue() == currentHigh) {
            // Dismiss the cached bitmap as it is removed from the NavigableMap
            latestAddedHigh = null;
          }
          it.remove();
        } else {
          ensureOne(e, currentHigh, indexOk);

          // We have added one valid cardinality
          indexOk++;
          if (past) {
            extra++;
          }
        }
      }
      if (filledBatch && cumulativeBatch < 256) {
        cumulativeBatch *= 2;
      }
      previousEnsuredHigh = high;
      hasPreviousEnsuredHigh = true;

      if (highToBitmap.isEmpty() || indexOk == highToBitmap.size()) {
        // We have compute all cardinalities
        allValid = true;
      }

      return indexOk;
    }
  }

  private int binarySearch(int[] array, int from, int to, int key) {
    if (signedLongs) {
      return Arrays.binarySearch(array, from, to, key);
    } else {
      return unsignedBinarySearch(array, from, to, key, RoaringIntPacking.unsignedComparator());
    }
  }

  // From Arrays.binarySearch (Comparator). Check with org.roaringbitmap.Util.unsignedBinarySearch
  private static int unsignedBinarySearch(
      int[] a, int fromIndex, int toIndex, int key, Comparator<? super Integer> c) {
    int low = fromIndex;
    int high = toIndex - 1;

    while (low <= high) {
      int mid = (low + high) >>> 1;
      int midVal = a[mid];
      int cmp = c.compare(midVal, key);
      if (cmp < 0) {
        low = mid + 1;
      } else if (cmp > 0) {
        high = mid - 1;
      } else {
        return mid; // key found
      }
    }
    return -(low + 1); // key not found.
  }

  /**
   * BEWARE This method is synchronized as it is a mutating operation called by read operations
   * (as it mutates some cached data-structure used to faster read operation).
   */
  private synchronized void ensureOne(
      Map.Entry<Integer, BitmapDataProvider> e, int currentHigh, int indexOk) {
    // sortedHighs are valid only up to some index
    assert indexOk <= sortedHighs.length : indexOk + " is bigger than " + sortedHighs.length;

    final int index;
    if (indexOk == 0) {
      if (sortedHighs.length == 0) {
        index = -1;
        // } else if (sortedHighs[0] == currentHigh) {
        // index = 0;
      } else {
        index = -1;
      }
    } else if (indexOk < sortedHighs.length) {
      index = -indexOk - 1;
    } else {
      index = -sortedHighs.length - 1;
    }
    assert index == binarySearch(sortedHighs, 0, indexOk, currentHigh)
        : "Computed "
            + index
            + " differs from dummy binary-search index: "
            + binarySearch(sortedHighs, 0, indexOk, currentHigh);

    if (index >= 0) {
      // This would mean calling .ensureOne is useless: should never got here at the first time
      throw new IllegalStateException(
          "Unexpectedly found "
              + currentHigh
              + " in "
              + Arrays.toString(sortedHighs)
              + " strictly before index"
              + indexOk);
    } else {
      int insertionPosition = -index - 1;

      // This is a new key
      if (insertionPosition >= sortedHighs.length) {
        int previousSize = sortedHighs.length;

        // TODO softer growing factor
        int newSize = Math.min(Integer.MAX_VALUE, sortedHighs.length * 2 + 1);

        // Insertion at the end
        sortedHighs = Arrays.copyOf(sortedHighs, newSize);
        sortedCumulatedCardinality = Arrays.copyOf(sortedCumulatedCardinality, newSize);

        // Not actually needed. But simplify the reading of array content
        Arrays.fill(sortedHighs, previousSize, sortedHighs.length, highestHigh());
        Arrays.fill(sortedCumulatedCardinality, previousSize, sortedHighs.length, Long.MAX_VALUE);
      }
      sortedHighs[insertionPosition] = currentHigh;

      final long previousCardinality;
      if (insertionPosition >= 1) {
        previousCardinality = sortedCumulatedCardinality[insertionPosition - 1];
      } else {
        previousCardinality = 0;
      }

      sortedCumulatedCardinality[insertionPosition] =
          previousCardinality + e.getValue().getLongCardinality();

      if (currentHigh == highestHigh()) {
        // This key compares equal to firstHighNotValid, so it stays outside the prefix.
        // allValid is set by the caller once every bucket has been cached.
        firstHighNotValid = currentHigh;
        sortedHighsValid = insertionPosition;
      } else {
        // The first not valid is the next high
        // TODO: The entry comes from a NavigableMap: it may be quite cheap to know the next high
        firstHighNotValid = currentHigh + 1;
        sortedHighsValid = insertionPosition + 1;
      }
    }
  }

  private int highestHigh() {
    return RoaringIntPacking.highestHigh(signedLongs);
  }

  /**
   * In-place bitwise OR (union) operation without maintaining cardinality.
   * Don't forget to call repairAfterLazy() afterward. The current bitmap is modified.
   *
   * @param x2 other bitmap
   */
  public void naivelazyor(final Roaring64NavigableMap x2) {
    if (this == x2) {
      return;
    }
    boolean touched = false;
    int earliestTouched = 0;
    try {
      for (Entry<Integer, BitmapDataProvider> e2 : x2.highToBitmap.entrySet()) {
        // Keep object to prevent auto-boxing
        Integer high = e2.getKey();

        BitmapDataProvider lowBitmap1 = this.highToBitmap.get(high);

        BitmapDataProvider lowBitmap2 = e2.getValue();
        // An empty source bucket holds no value. Copying it would make a fresh map
        // differ in its bucket tree from one built by adding the same values.
        if (lowBitmap2.isEmpty()) {
          continue;
        }

        // Record the high before the update. A later bucket can throw after this one changed.
        if (!touched || compare(high, earliestTouched) < 0) {
          earliestTouched = high;
        }
        touched = true;

        if (lowBitmap1 == null) {
          // Clone to prevent future modification of this modifying the input Bitmap
          BitmapDataProvider lowBitmap2Clone;
          if (lowBitmap2 instanceof RoaringBitmap) {
            lowBitmap2Clone = ((RoaringBitmap) lowBitmap2).clone();
          } else if (lowBitmap2 instanceof MutableRoaringBitmap) {
            lowBitmap2Clone = ((MutableRoaringBitmap) lowBitmap2).clone();
          } else {
            throw new UnsupportedOperationException(
                ".naivelazyor(...) over " + getClassName(lowBitmap2));
          }

          pushBitmapForHigh(high, lowBitmap2Clone);
        } else if (lowBitmap1 instanceof RoaringBitmap && lowBitmap2 instanceof RoaringBitmap) {
          RoaringBitmapPrivate.naivelazyor((RoaringBitmap) lowBitmap1, (RoaringBitmap) lowBitmap2);
        } else if (lowBitmap1 instanceof MutableRoaringBitmap
            && lowBitmap2 instanceof MutableRoaringBitmap) {
          MutableRoaringBitmapPrivate.naivelazyor(
              (MutableRoaringBitmap) lowBitmap1, (MutableRoaringBitmap) lowBitmap2);
        } else {
          throw new UnsupportedOperationException(
              ".naivelazyor(...) over "
                  + getClassName(lowBitmap1)
                  + " and "
                  + getClassName(lowBitmap2));
        }
      }
    } finally {
      if (touched && doCacheCardinalities) {
        if (!pendingLazyOr || compare(earliestTouched, pendingLazyOrHigh) < 0) {
          pendingLazyOrHigh = earliestTouched;
        }
        pendingLazyOr = true;
        invalidateAboveHigh(pendingLazyOrHigh);
      }
    }
  }

  /**
   * In-place bitwise OR (union) operation. The current bitmap is modified.
   *
   * @param x2 other bitmap
   */
  public void or(final Roaring64NavigableMap x2) {
    if (this == x2) {
      return;
    }

    for (Entry<Integer, BitmapDataProvider> e2 : x2.highToBitmap.entrySet()) {
      // Keep object to prevent auto-boxing
      Integer high = e2.getKey();

      BitmapDataProvider lowBitmap1 = this.highToBitmap.get(high);

      BitmapDataProvider lowBitmap2 = e2.getValue();
      if (lowBitmap2.isEmpty()) {
        continue;
      }

      // TODO Reviewers: is it a good idea to rely on BitmapDataProvider except in methods
      // expecting an actual MutableRoaringBitmap?
      // TODO This code may lead to closing a buffer Bitmap in current Navigable even if current is
      // not on buffer
      if ((lowBitmap1 == null || lowBitmap1 instanceof RoaringBitmap)
          && lowBitmap2 instanceof RoaringBitmap) {
        if (lowBitmap1 == null) {
          // Clone to prevent future modification of this modifying the input Bitmap
          RoaringBitmap lowBitmap2Clone = ((RoaringBitmap) lowBitmap2).clone();

          pushBitmapForHigh(high, lowBitmap2Clone);
        } else {
          ((RoaringBitmap) lowBitmap1).or((RoaringBitmap) lowBitmap2);
        }
      } else if ((lowBitmap1 == null || lowBitmap1 instanceof MutableRoaringBitmap)
          && lowBitmap2 instanceof MutableRoaringBitmap) {
        if (lowBitmap1 == null) {
          // Clone to prevent future modification of this modifying the input Bitmap
          BitmapDataProvider lowBitmap2Clone = ((MutableRoaringBitmap) lowBitmap2).clone();

          pushBitmapForHigh(high, lowBitmap2Clone);
        } else {
          ((MutableRoaringBitmap) lowBitmap1).or((MutableRoaringBitmap) lowBitmap2);
        }
      } else {
        throw new UnsupportedOperationException(
            ".or(...) over " + getClassName(lowBitmap1) + " and " + getClassName(lowBitmap2));
      }

      // x2 may order highs differently, so the first entry is not always the lowest.
      invalidateAboveHigh(high);
    }
  }

  /**
   * Bitwise OR (union) operation. The provided bitmaps are *not* modified. This operation is
   * thread-safe as long as the provided bitmaps remain unchanged.
   *
   * @param x1 first bitmap
   * @param x2 other bitmap
   * @return result of the operation
   */
  public static Roaring64NavigableMap or(
      final Roaring64NavigableMap x1, final Roaring64NavigableMap x2) {
    if (x1 == x2) {
      return copyOf(x1);
    }
    if (x1 == null) {
      return copyOf(x2);
    }
    if (x2 == null) {
      return copyOf(x1);
    }

    Roaring64NavigableMap result = newResultOf(x1, x2);
    Iterator<Entry<Integer, BitmapDataProvider>> x1Iterator = x1.highToBitmap.entrySet().iterator();
    Iterator<Entry<Integer, BitmapDataProvider>> x2Iterator =
        bucketsInOrderOf(x1, x2).entrySet().iterator();
    Entry<Integer, BitmapDataProvider> e1 = nextNonEmpty(x1Iterator);
    Entry<Integer, BitmapDataProvider> e2 = nextNonEmpty(x2Iterator);
    while (e1 != null || e2 != null) {
      int compare = e1 == null ? 1 : e2 == null ? -1 : x1.compare(e1.getKey(), e2.getKey());
      if (compare < 0) {
        pushClonedEntry(e1, result);
        e1 = nextNonEmpty(x1Iterator);
      } else if (compare > 0) {
        pushClonedEntry(e2, result);
        e2 = nextNonEmpty(x2Iterator);
      } else {
        BitmapDataProvider lowBitmap1 = e1.getValue();
        BitmapDataProvider lowBitmap2 = e2.getValue();
        if (lowBitmap1 instanceof RoaringBitmap && lowBitmap2 instanceof RoaringBitmap) {
          result.pushBitmapForHigh(
              e1.getKey(),
              RoaringBitmap.or((RoaringBitmap) lowBitmap1, (RoaringBitmap) lowBitmap2));
        } else if (lowBitmap1 instanceof MutableRoaringBitmap
            && lowBitmap2 instanceof MutableRoaringBitmap) {
          result.pushBitmapForHigh(
              e1.getKey(),
              MutableRoaringBitmap.or(
                  (MutableRoaringBitmap) lowBitmap1, (MutableRoaringBitmap) lowBitmap2));
        } else {
          throw new UnsupportedOperationException(
              ".or(...) over " + getClassName(lowBitmap1) + " and " + getClassName(lowBitmap2));
        }
        e1 = nextNonEmpty(x1Iterator);
        e2 = nextNonEmpty(x2Iterator);
      }
    }

    result.resetPerfHelpers();
    return result;
  }

  /**
   * static method for push a new entry(cloned) into target Roaring64NavigableMap
   *
   * @param entry the original entry item of a Roaring64NavigableMap instance
   * @param result the target Roaring64NavigableMap
   */
  private static void pushClonedEntry(
      Entry<Integer, BitmapDataProvider> entry, Roaring64NavigableMap result) {
    if (entry.getValue() instanceof RoaringBitmap) {
      result.pushBitmapForHigh(entry.getKey(), ((RoaringBitmap) (entry.getValue())).clone());
    } else if (entry.getValue() instanceof MutableRoaringBitmap) {
      result.pushBitmapForHigh(entry.getKey(), ((MutableRoaringBitmap) (entry.getValue())).clone());
    } else {
      throw new UnsupportedOperationException(
          ". Unsupported type for pushClonedEntry: " + getClassName(entry.getValue()));
    }
  }

  // The buckets of x2, sorted as those of x1: one map may be signed and the other unsigned
  private static NavigableMap<Integer, BitmapDataProvider> bucketsInOrderOf(
      Roaring64NavigableMap x1, Roaring64NavigableMap x2) {
    if (x1.signedLongs == x2.signedLongs) {
      return x2.highToBitmap;
    }
    NavigableMap<Integer, BitmapDataProvider> sorted = new TreeMap<>(x1.highToBitmap.comparator());
    sorted.putAll(x2.highToBitmap);
    return sorted;
  }

  // Returns null when there is no non-empty bucket left
  private static Entry<Integer, BitmapDataProvider> nextNonEmpty(
      Iterator<Entry<Integer, BitmapDataProvider>> iterator) {
    while (iterator.hasNext()) {
      Entry<Integer, BitmapDataProvider> entry = iterator.next();
      if (!entry.getValue().isEmpty()) {
        return entry;
      }
    }
    return null;
  }

  // Keeps the supplier that both maps share, so that buckets added to the result later have the
  // same class as those of x1 and x2. Otherwise, uses the default supplier.
  private static Roaring64NavigableMap newResultOf(
      Roaring64NavigableMap x1, Roaring64NavigableMap x2) {
    return x1.supplier.getClass() == x2.supplier.getClass()
        ? new Roaring64NavigableMap(x1.supplier)
        : new Roaring64NavigableMap();
  }

  private static Roaring64NavigableMap copyOf(Roaring64NavigableMap source) {
    if (source == null) {
      return null;
    }
    Roaring64NavigableMap result =
        new Roaring64NavigableMap(source.signedLongs, source.doCacheCardinalities, source.supplier);
    for (Entry<Integer, BitmapDataProvider> entry : source.highToBitmap.entrySet()) {
      if (!entry.getValue().isEmpty()) {
        source.copyEntry(entry, result);
      }
    }
    return result;
  }

  private void copyEntry(Entry<Integer, BitmapDataProvider> entry, Roaring64NavigableMap result) {
    if (entry.getValue() instanceof RoaringBitmap
        || entry.getValue() instanceof MutableRoaringBitmap) {
      pushClonedEntry(entry, result);
    } else {
      // These paths also accept custom providers, whose interface has no clone method.
      BitmapDataProvider copy = newRoaringBitmap();
      entry.getValue().forEach(copy::add);
      result.pushBitmapForHigh(entry.getKey(), copy);
    }
  }

  /**
   * In-place bitwise XOR (symmetric difference) operation. The current bitmap is modified.
   *
   * @param x2 other bitmap
   */
  public void xor(final Roaring64NavigableMap x2) {
    if (x2 == this) {
      clear();
      return;
    }

    for (Entry<Integer, BitmapDataProvider> e2 : x2.highToBitmap.entrySet()) {
      // Keep object to prevent auto-boxing
      Integer high = e2.getKey();

      BitmapDataProvider lowBitmap1 = this.highToBitmap.get(high);

      BitmapDataProvider lowBitmap2 = e2.getValue();
      if (lowBitmap2.isEmpty()) {
        continue;
      }

      // TODO Reviewers: is it a good idea to rely on BitmapDataProvider except in methods
      // expecting an actual MutableRoaringBitmap?
      // TODO This code may lead to closing a buffer Bitmap in current Navigable even if current is
      // not on buffer
      if ((lowBitmap1 == null || lowBitmap1 instanceof RoaringBitmap)
          && lowBitmap2 instanceof RoaringBitmap) {
        if (lowBitmap1 == null) {
          // Clone to prevent future modification of this modifying the input Bitmap
          RoaringBitmap lowBitmap2Clone = ((RoaringBitmap) lowBitmap2).clone();

          pushBitmapForHigh(high, lowBitmap2Clone);
        } else {
          ((RoaringBitmap) lowBitmap1).xor((RoaringBitmap) lowBitmap2);
          removeIfEmpty(high, lowBitmap1);
        }
      } else if ((lowBitmap1 == null || lowBitmap1 instanceof MutableRoaringBitmap)
          && lowBitmap2 instanceof MutableRoaringBitmap) {
        if (lowBitmap1 == null) {
          // Clone to prevent future modification of this modifying the input Bitmap
          BitmapDataProvider lowBitmap2Clone = ((MutableRoaringBitmap) lowBitmap2).clone();

          pushBitmapForHigh(high, lowBitmap2Clone);
        } else {
          ((MutableRoaringBitmap) lowBitmap1).xor((MutableRoaringBitmap) lowBitmap2);
          removeIfEmpty(high, lowBitmap1);
        }
      } else {
        throw new UnsupportedOperationException(
            ".or(...) over " + getClassName(lowBitmap1) + " and " + getClassName(lowBitmap2));
      }

      // x2 may order highs differently, so the first entry is not always the lowest.
      invalidateAboveHigh(high);
    }
  }

  /**
   * Checks whether the two bitmaps intersect. This can be much faster than calling "and" and
   * checking the cardinality of the result.
   *
   * @param x1 first bitmap
   * @param x2 other bitmap
   * @return true if they intersect
   */
  public static boolean intersects(final Roaring64NavigableMap x1, final Roaring64NavigableMap x2) {
    if (x2 == x1) {
      return true;
    }
    if (x1 == null || x2 == null) {
      return false;
    }

    // find the one with smaller entries cnt
    long x1HighCnt = x1.getHighToBitmap().size();
    long x2HighCnt = x2.getHighToBitmap().size();
    Roaring64NavigableMap outer = x1HighCnt < x2HighCnt ? x1 : x2;
    Roaring64NavigableMap inner = x1HighCnt < x2HighCnt ? x2 : x1;
    for (Entry<Integer, BitmapDataProvider> entry : outer.getHighToBitmap().entrySet()) {
      BitmapDataProvider lowBitmap1 = entry.getValue();
      BitmapDataProvider lowBitmap2 = inner.getHighToBitmap().get(entry.getKey());
      if (lowBitmap2 == null) {
        continue;
      }
      if (lowBitmap1 instanceof RoaringBitmap && lowBitmap2 instanceof RoaringBitmap) {
        if (RoaringBitmap.intersects((RoaringBitmap) lowBitmap1, (RoaringBitmap) lowBitmap2)) {
          return true;
        }
      } else if (lowBitmap1 instanceof MutableRoaringBitmap
          && lowBitmap2 instanceof MutableRoaringBitmap) {
        if (MutableRoaringBitmap.intersects(
            (MutableRoaringBitmap) lowBitmap1, (MutableRoaringBitmap) lowBitmap2)) {
          return true;
        }
      } else {
        throw new UnsupportedOperationException(
            ".intersects(...) over "
                + getClassName(lowBitmap1)
                + " and "
                + getClassName(lowBitmap2));
      }
    }

    return false;
  }

  /**
   * In-place bitwise AND (intersection) operation. The current bitmap is modified.
   *
   * @param x2 other bitmap
   */
  public void and(final Roaring64NavigableMap x2) {
    if (x2 == this) {
      return;
    }
    boolean firstBucket = true;

    Iterator<Entry<Integer, BitmapDataProvider>> thisIterator = highToBitmap.entrySet().iterator();
    while (thisIterator.hasNext()) {
      Entry<Integer, BitmapDataProvider> e1 = thisIterator.next();

      // Keep object to prevent auto-boxing
      Integer high = e1.getKey();

      BitmapDataProvider lowBitmap2 = x2.highToBitmap.get(high);

      if (lowBitmap2 == null) {
        // None of given high values are present in x2
        thisIterator.remove();
        // addLong must not write to the removed bucket
        latestAddedHigh = null;
      } else {
        BitmapDataProvider lowBitmap1 = e1.getValue();

        if (lowBitmap2 instanceof RoaringBitmap && lowBitmap1 instanceof RoaringBitmap) {
          ((RoaringBitmap) lowBitmap1).and((RoaringBitmap) lowBitmap2);
        } else if (lowBitmap2 instanceof MutableRoaringBitmap
            && lowBitmap1 instanceof MutableRoaringBitmap) {
          ((MutableRoaringBitmap) lowBitmap1).and((MutableRoaringBitmap) lowBitmap2);
        } else {
          throw new UnsupportedOperationException(
              ".and(...) over " + getClassName(lowBitmap1) + " and " + getClassName(lowBitmap2));
        }
        if (lowBitmap1.isEmpty()) {
          thisIterator.remove();
          latestAddedHigh = null;
        }
      }

      if (firstBucket) {
        firstBucket = false;

        // Invalidate the lowest high as lowest not valid
        invalidateAboveHigh(high);
      }
    }
  }

  /**
   * Bitwise AND (intersection) operation. The provided bitmaps are *not* modified. This operation
   * is thread-safe as long as the provided bitmaps remain unchanged.
   *
   * @param x1 first bitmap
   * @param x2 other bitmap
   * @return result of the operation
   */
  public static Roaring64NavigableMap and(
      final Roaring64NavigableMap x1, final Roaring64NavigableMap x2) {
    if (x2 == x1) {
      return copyOf(x1);
    }
    if (x1 == null || x2 == null) {
      return new Roaring64NavigableMap();
    }
    Roaring64NavigableMap result = newResultOf(x1, x2);
    Iterator<Entry<Integer, BitmapDataProvider>> x1Iterator =
        x1.getHighToBitmap().entrySet().iterator();
    while (x1Iterator.hasNext()) {
      Entry<Integer, BitmapDataProvider> e1 = x1Iterator.next();
      // Keep object to prevent auto-boxing
      Integer high = e1.getKey();

      BitmapDataProvider lowBitmap1 = e1.getValue();
      BitmapDataProvider lowBitmap2 = x2.getHighToBitmap().get(high);
      if (lowBitmap2 != null) {
        if (lowBitmap2 instanceof RoaringBitmap && lowBitmap1 instanceof RoaringBitmap) {
          RoaringBitmap andResult =
              RoaringBitmap.and((RoaringBitmap) lowBitmap1, (RoaringBitmap) lowBitmap2);
          if (!andResult.isEmpty()) {
            result.pushBitmapForHigh(high, andResult);
          }
        } else if (lowBitmap2 instanceof MutableRoaringBitmap
            && lowBitmap1 instanceof MutableRoaringBitmap) {
          MutableRoaringBitmap andResult =
              MutableRoaringBitmap.and(
                  (MutableRoaringBitmap) lowBitmap1, (MutableRoaringBitmap) lowBitmap2);
          if (!andResult.isEmpty()) {
            result.pushBitmapForHigh(high, andResult);
          }
        } else {
          throw new UnsupportedOperationException(
              ".and(...) over " + getClassName(lowBitmap1) + " and " + getClassName(lowBitmap2));
        }
      }
    }
    result.resetPerfHelpers();
    return result;
  }

  /**
   * Cardinality of Bitwise AND (intersection) operation. The provided bitmaps are *not* modified.
   * This operation is thread-safe as long as the provided bitmaps remain unchanged.
   *
   * @param x1 first bitmap
   * @param x2 other bitmap
   * @return as if you did and(x1,x2).getCardinality()
   */
  public static long andCardinality(
      final Roaring64NavigableMap x1, final Roaring64NavigableMap x2) {
    long cardinality = 0;
    if (x1 == null || x2 == null) {
      return cardinality;
    }
    if (x1.getHighToBitmap().isEmpty() || x2.getHighToBitmap().isEmpty()) {
      return cardinality;
    }
    if (x2 == x1) {
      return x1.getLongCardinality();
    }

    Iterator<Entry<Integer, BitmapDataProvider>> x1Iterator = x1.highToBitmap.entrySet().iterator();
    Iterator<Entry<Integer, BitmapDataProvider>> x2Iterator =
        bucketsInOrderOf(x1, x2).entrySet().iterator();
    Entry<Integer, BitmapDataProvider> e1 = nextNonEmpty(x1Iterator);
    Entry<Integer, BitmapDataProvider> e2 = nextNonEmpty(x2Iterator);
    while (e1 != null && e2 != null) {
      int compare = x1.compare(e1.getKey(), e2.getKey());
      if (compare < 0) {
        e1 = nextNonEmpty(x1Iterator);
      } else if (compare > 0) {
        e2 = nextNonEmpty(x2Iterator);
      } else {
        BitmapDataProvider lowBitmap1 = e1.getValue();
        BitmapDataProvider lowBitmap2 = e2.getValue();
        if (lowBitmap1 instanceof RoaringBitmap && lowBitmap2 instanceof RoaringBitmap) {
          cardinality +=
              RoaringBitmapPrivate.andCardinality(
                  (RoaringBitmap) lowBitmap1, (RoaringBitmap) lowBitmap2);
        } else if (lowBitmap1 instanceof MutableRoaringBitmap
            && lowBitmap2 instanceof MutableRoaringBitmap) {
          cardinality +=
              MutableRoaringBitmapPrivate.andCardinality(
                  (MutableRoaringBitmap) lowBitmap1, (MutableRoaringBitmap) lowBitmap2);
        } else {
          throw new UnsupportedOperationException(
              ".andCardinality(...) over "
                  + getClassName(lowBitmap1)
                  + " and "
                  + getClassName(lowBitmap2));
        }
        e1 = nextNonEmpty(x1Iterator);
        e2 = nextNonEmpty(x2Iterator);
      }
    }

    return cardinality;
  }

  /**
   * In-place bitwise ANDNOT (difference) operation. The current bitmap is modified.
   *
   * @param x2 other bitmap
   */
  public void andNot(final Roaring64NavigableMap x2) {
    if (x2 == this) {
      clear();
      return;
    }
    boolean firstBucket = true;

    Iterator<Entry<Integer, BitmapDataProvider>> thisIterator = highToBitmap.entrySet().iterator();
    while (thisIterator.hasNext()) {
      Entry<Integer, BitmapDataProvider> e1 = thisIterator.next();

      // Keep object to prevent auto-boxing
      Integer high = e1.getKey();

      BitmapDataProvider lowBitmap2 = x2.highToBitmap.get(high);

      if (lowBitmap2 != null) {
        BitmapDataProvider lowBitmap1 = e1.getValue();

        if (lowBitmap2 instanceof RoaringBitmap && lowBitmap1 instanceof RoaringBitmap) {
          ((RoaringBitmap) lowBitmap1).andNot((RoaringBitmap) lowBitmap2);
        } else if (lowBitmap2 instanceof MutableRoaringBitmap
            && lowBitmap1 instanceof MutableRoaringBitmap) {
          ((MutableRoaringBitmap) lowBitmap1).andNot((MutableRoaringBitmap) lowBitmap2);
        } else {
          throw new UnsupportedOperationException(
              ".and(...) over " + getClassName(lowBitmap1) + " and " + getClassName(lowBitmap2));
        }
        if (lowBitmap1.isEmpty()) {
          thisIterator.remove();
          latestAddedHigh = null;
        }
      }

      if (firstBucket) {
        firstBucket = false;

        // Invalidate the lowest high as lowest not valid
        invalidateAboveHigh(high);
      }
    }
  }

  /**
   * Bitwise ANDNOT (difference) operation. The provided bitmaps are *not* modified. This operation
   * is thread-safe as long as the provided bitmaps remain unchanged.
   *
   * @param x1 first bitmap
   * @param x2 other bitmap
   * @return result of the operation
   */
  public static Roaring64NavigableMap andNot(
      final Roaring64NavigableMap x1, final Roaring64NavigableMap x2) {
    if (x1 == x2 || x1 == null || x1.getHighToBitmap() == null) {
      return new Roaring64NavigableMap();
    }
    if (x2 == null || x2.getHighToBitmap() == null) {
      return copyOf(x1);
    }
    // Keep x1's bitmap implementation. A default RoaringBitmap bucket added later is not
    // compatible with MutableRoaringBitmap buckets copied from x1.
    Roaring64NavigableMap result = new Roaring64NavigableMap(x1.supplier);

    Iterator<Entry<Integer, BitmapDataProvider>> x1Iterator =
        x1.getHighToBitmap().entrySet().iterator();
    while (x1Iterator.hasNext()) {
      Entry<Integer, BitmapDataProvider> e1 = x1Iterator.next();

      // Keep object to prevent auto-boxing
      Integer high = e1.getKey();
      BitmapDataProvider lowBitmap1 = e1.getValue();
      BitmapDataProvider lowBitmap2 = x2.getHighToBitmap().get(high);
      if (lowBitmap2 != null) {
        if (lowBitmap2 instanceof RoaringBitmap && lowBitmap1 instanceof RoaringBitmap) {
          RoaringBitmap andNotResult =
              RoaringBitmap.andNot((RoaringBitmap) lowBitmap1, (RoaringBitmap) lowBitmap2);
          if (!andNotResult.isEmpty()) {
            result.pushBitmapForHigh(high, andNotResult);
          }
        } else if (lowBitmap2 instanceof MutableRoaringBitmap
            && lowBitmap1 instanceof MutableRoaringBitmap) {
          MutableRoaringBitmap andNotResult =
              MutableRoaringBitmap.andNot(
                  (MutableRoaringBitmap) lowBitmap1, (MutableRoaringBitmap) lowBitmap2);
          if (!andNotResult.isEmpty()) {
            result.pushBitmapForHigh(high, andNotResult);
          }
        } else {
          throw new UnsupportedOperationException(
              ".andNot(...) over " + getClassName(lowBitmap1) + " and " + getClassName(lowBitmap2));
        }
      } else if (!lowBitmap1.isEmpty()) {
        x1.copyEntry(e1, result);
      }
    }
    result.resetPerfHelpers();
    return result;
  }

  /**
   * {@link Roaring64NavigableMap} are serializable. However, contrary to RoaringBitmap, the
   * serialization format is not well-defined: for now, it is strongly coupled with Java standard
   * serialization. Just like the serialization may be incompatible between various Java versions,
   * {@link Roaring64NavigableMap} are subject to incompatibilities. Moreover, even on a given Java
   * versions, the serialization format may change from one RoaringBitmap version to another
   */
  @Override
  public void writeExternal(ObjectOutput out) throws IOException {
    serialize(out);
  }

  @Override
  public void readExternal(ObjectInput in) throws IOException, ClassNotFoundException {
    deserialize(in);
  }

  /**
   * A string describing the bitmap.
   *
   * @return the string
   */
  @Override
  public String toString() {
    final StringBuilder answer =
        new StringBuilder("{}".length() + "-1234567890123456789,".length() * 256);
    final LongIterator i = this.getLongIterator();
    answer.append('{');
    if (i.hasNext()) {
      if (signedLongs) {
        answer.append(i.next());
      } else {
        answer.append(RoaringIntPacking.toUnsignedString(i.next()));
      }
    }
    while (i.hasNext()) {
      answer.append(',');
      // to avoid using too much memory, we limit the size
      if (answer.length() > 0x80000) {
        answer.append('.').append('.').append('.');
        break;
      }
      if (signedLongs) {
        answer.append(i.next());
      } else {
        answer.append(RoaringIntPacking.toUnsignedString(i.next()));
      }
    }
    answer.append("}");
    return answer.toString();
  }

  /**
   *
   * For better performance, consider the Use the {@link #forEach forEach} method.
   *
   * @return a custom iterator over set bits, the bits are traversed in ascending sorted order
   */
  @Override
  public LongIterator getLongIterator() {
    final Iterator<Map.Entry<Integer, BitmapDataProvider>> it = highToBitmap.entrySet().iterator();

    return toIterator(it, false);
  }

  @Override
  public LongStream stream() {
    // Cardinality may drop empty buckets. Do that before taking an iterator over the map.
    long cardinality = getLongCardinality();
    int characteristics = Spliterator.ORDERED | Spliterator.DISTINCT | Spliterator.SIZED;
    // A signed map is already in natural order. An unsigned map is sorted when its nonempty
    // endpoint buckets have the same sign. flip() can leave an empty bucket behind.
    // Cardinality above already dropped those buckets when the cache is on, and recorded
    // the endpoints when it is not.
    if (signedLongs || cardinality == 0 || unsignedHighsShareSign()) {
      characteristics |= Spliterator.SORTED;
    }
    Spliterator.OfLong spliterator =
        Spliterators.spliterator(
            new ImmutableLongBitmapDataProvider.RoaringOfLong(getLongIterator()),
            cardinality,
            characteristics);
    return StreamSupport.longStream(spliterator, false);
  }

  private boolean unsignedHighsShareSign() {
    if (doCacheCardinalities) {
      // getLongCardinality() just refreshed the cache, dropping empty buckets.
      // The cached highs are in unsigned order, so the two ends are enough.
      int n = highToBitmap.size();
      if (n == 0) {
        return true;
      }
      if (sortedHighs.length >= n) {
        int first = sortedHighs[0];
        int last = sortedHighs[n - 1];
        return (first >= 0) == (last >= 0);
      }
    } else if (!unsignedEndpointsKnown) {
      return true;
    } else {
      return (firstNonEmptyHigh >= 0) == (lastNonEmptyHigh >= 0);
    }
    return unsignedHighKeysShareSign();
  }

  private boolean unsignedHighKeysShareSign() {
    Integer firstHigh = null;
    for (Map.Entry<Integer, BitmapDataProvider> entry : highToBitmap.entrySet()) {
      if (!entry.getValue().isEmpty()) {
        firstHigh = entry.getKey();
        break;
      }
    }
    if (firstHigh == null) {
      return true;
    }
    for (Map.Entry<Integer, BitmapDataProvider> entry : highToBitmap.descendingMap().entrySet()) {
      if (!entry.getValue().isEmpty()) {
        return (firstHigh >= 0) == (entry.getKey() >= 0);
      }
    }
    return true;
  }

  protected LongIterator toIterator(
      final Iterator<Map.Entry<Integer, BitmapDataProvider>> it, final boolean reversed) {
    return new LongIterator() {

      protected int currentKey;
      protected IntIterator currentIt;

      @Override
      public boolean hasNext() {
        if (currentIt == null) {
          // Were initially empty
          if (!moveToNextEntry(it)) {
            return false;
          }
        }

        while (true) {
          if (currentIt.hasNext()) {
            return true;
          } else {
            if (!moveToNextEntry(it)) {
              return false;
            }
          }
        }
      }

      /**
       *
       * @param it the underlying iterator which has to be moved to next long
       * @return true if we MAY have more entries. false if there is definitely nothing more
       */
      private boolean moveToNextEntry(Iterator<Map.Entry<Integer, BitmapDataProvider>> it) {
        if (it.hasNext()) {
          Map.Entry<Integer, BitmapDataProvider> next = it.next();
          currentKey = next.getKey();
          if (reversed) {
            currentIt = next.getValue().getReverseIntIterator();
          } else {
            currentIt = next.getValue().getIntIterator();
          }

          // We may have more long
          return true;
        } else {
          // We know there is nothing more
          return false;
        }
      }

      @Override
      public long next() {
        if (hasNext()) {
          return RoaringIntPacking.pack(currentKey, currentIt.next());
        } else {
          throw new IllegalStateException("empty");
        }
      }

      @Override
      public LongIterator clone() {
        throw new UnsupportedOperationException("TODO");
      }
    };
  }

  @Override
  public boolean contains(long x) {
    int high = RoaringIntPacking.high(x);
    BitmapDataProvider lowBitmap = highToBitmap.get(high);
    if (lowBitmap == null) {
      return false;
    }

    int low = RoaringIntPacking.low(x);
    return lowBitmap.contains(low);
  }

  @Override
  public int getSizeInBytes() {
    return (int) getLongSizeInBytes();
  }

  @Override
  public long getLongSizeInBytes() {
    long size = 8;

    // Size of containers
    size += highToBitmap.values().stream().mapToLong(p -> p.getLongSizeInBytes()).sum();

    // Size of Map data-structure: we consider each TreeMap entry costs 40 bytes
    // http://java-performance.info/memory-consumption-of-java-data-types-2/
    size += 8L + 40L * highToBitmap.size();

    // Size of (boxed) Integers used as keys
    size += 16L * highToBitmap.size();

    // The cache impacts the size in heap
    size += 8L * sortedCumulatedCardinality.length;
    size += 4L * sortedHighs.length;

    return size;
  }

  /**
   * Returns true if the bitmap is empty (i.e., has no set bits).
   */
  @Override
  public boolean isEmpty() {
    for (BitmapDataProvider bitmap : highToBitmap.values()) {
      if (!bitmap.isEmpty()) {
        return false;
      }
    }
    return true;
  }

  @Override
  public ImmutableLongBitmapDataProvider limit(long x) {
    throw new UnsupportedOperationException("TODO");
  }

  /**
   * to be used with naivelazyor
   */
  public void repairAfterLazy() {
    for (BitmapDataProvider lowBitmap : highToBitmap.values()) {
      if (lowBitmap instanceof RoaringBitmap) {
        RoaringBitmapPrivate.repairAfterLazy((RoaringBitmap) lowBitmap);
      } else if (lowBitmap instanceof MutableRoaringBitmap) {
        MutableRoaringBitmapPrivate.repairAfterLazy((MutableRoaringBitmap) lowBitmap);
      } else {
        throw new UnsupportedOperationException(
            ".repairAfterLazy is not supported for " + lowBitmap.getClass());
      }
    }
    // A query between the union and this repair may have cached the lazy sums.
    // Drop that same range again. An invalid boundary that is already earlier stays.
    if (pendingLazyOr) {
      invalidateAboveHigh(pendingLazyOrHigh);
      pendingLazyOr = false;
    }
  }

  /**
   * Use a run-length encoding where it is more space efficient, and an array or bitmap
   * encoding where it is not.
   *
   * <p>Mutating a bitmap that contains run containers (for example with {@code add},
   * {@code remove}, {@code flip}, range additions or removals, or {@code limit}) does not always
   * convert a run container back to an array or bitmap container when the runs stop being the
   * most compact encoding. Such a container can then use more memory and serialized space than
   * needed: in the worst case, the runs of one 65536-value chunk can take about 128 KiB where a
   * bitmap container takes 8 KiB. Calling this method again after such mutations converts these
   * containers back to their most compact encoding and recovers that space. Consider calling it
   * before serializing a bitmap that was mutated since its last call.
   *
   * @return true if the bitmap contains at least one run container after the call
   */
  public boolean runOptimize() {
    boolean hasChanged = false;
    for (BitmapDataProvider lowBitmap : highToBitmap.values()) {
      if (lowBitmap instanceof RoaringBitmap) {
        hasChanged |= ((RoaringBitmap) lowBitmap).runOptimize();
      } else if (lowBitmap instanceof MutableRoaringBitmap) {
        hasChanged |= ((MutableRoaringBitmap) lowBitmap).runOptimize();
      }
    }
    return hasChanged;
  }

  /**
   * Validate the content of the bitmap. Useful after deserialization.
   *
   * It checks that each 32-bit bitmap is well formed, as {@link RoaringBitmap#validate()} does:
   * keys are sorted, and each container is consistent with its type. It does not check that each
   * container uses the most compact encoding: call {@link #runOptimize()} for that.
   *
   * Only {@link RoaringBitmap} and {@link MutableRoaringBitmap} 32-bit bitmaps are checked: those
   * from another {@link BitmapDataProviderSupplier} are assumed to be valid.
   *
   * @return true if the content is valid.
   */
  public boolean validate() {
    for (BitmapDataProvider lowBitmap : highToBitmap.values()) {
      if (lowBitmap instanceof RoaringBitmap) {
        if (!((RoaringBitmap) lowBitmap).validate()) {
          return false;
        }
      } else if (lowBitmap instanceof MutableRoaringBitmap) {
        if (!((MutableRoaringBitmap) lowBitmap).validate()) {
          return false;
        }
      }
    }
    return true;
  }

  /**
   * Serialize this bitmap.
   *
   * If SERIALIZATION_MODE is set to SERIALIZATION_MODE_PORTABLE, this will rely on the
   * specification at
   * https://github.com/RoaringBitmap/RoaringFormatSpec#extention-for-64-bit-implementations.
   * As of 0.x, this is **not** the default behavior.
   *
   * Consider calling {@link #runOptimize} before serialization to improve compression.
   *
   * The current bitmap is not modified.
   *
   * @param out the DataOutput stream
   * @throws IOException Signals that an I/O exception has occurred.
   */
  @Override
  public void serialize(DataOutput out) throws IOException {
    if (SERIALIZATION_MODE == SERIALIZATION_MODE_PORTABLE) {
      serializePortable(out);
    } else {
      serializeLegacy(out);
    }
  }

  /**
   * Serialize this bitmap.
   *
   * This format was introduced before converting with CRoaring portable format. It remains useful
   * when considering signed longs. It is the default in 0.x
   *
   * Consider calling {@link #runOptimize} before serialization to improve compression.
   *
   * The current bitmap is not modified.
   *
   * @param out the DataOutput stream
   * @throws IOException Signals that an I/O exception has occurred.
   */
  @Deprecated
  public void serializeLegacy(DataOutput out) throws IOException {
    out.writeBoolean(signedLongs);

    out.writeInt(highToBitmap.size());

    for (Entry<Integer, BitmapDataProvider> entry : highToBitmap.entrySet()) {
      out.writeInt(entry.getKey().intValue());
      entry.getValue().serialize(out);
    }
  }

  /**
   * Serialize this bitmap.
   *
   * The format is specified at
   * https://github.com/RoaringBitmap/RoaringFormatSpec#extention-for-64-bit-implementations.
   * It is the compatible with CRoaring (and GoRoaring).
   *
   * Consider calling {@link #runOptimize} before serialization to improve compression.
   *
   * The current bitmap is not modified.
   *
   * @param out the DataOutput stream
   * @throws IOException Signals that an I/O exception has occurred.
   */
  public void serializePortable(DataOutput out) throws IOException {
    out.writeLong(Long.reverseBytes(highToBitmap.size()));

    for (Entry<Integer, BitmapDataProvider> entry : highToBitmap.entrySet()) {
      out.writeInt(Integer.reverseBytes(entry.getKey().intValue()));
      entry.getValue().serialize(out);
    }
  }

  /**
   * Deserialize (retrieve) this bitmap.
   *
   * If SERIALIZATION_MODE is set to SERIALIZATION_MODE_PORTABLE, this will rely on the
   * specification at
   * https://github.com/RoaringBitmap/RoaringFormatSpec#extention-for-64-bit-implementations.
   * As of 0.x, this is **not** the default behavior.
   *
   * The current bitmap is overwritten.
   *
   * @param in the DataInput stream
   * @throws IOException Signals that an I/O exception has occurred.
   */
  public void deserialize(DataInput in) throws IOException {
    if (SERIALIZATION_MODE == SERIALIZATION_MODE_PORTABLE) {
      deserializePortable(in);
    } else {
      deserializeLegacy(in);
    }
  }

  /**
   * Deserialize (retrieve) this bitmap.
   *
   * This format was introduced before converting with CRoaring portable format. It remains useful
   * when considering signed longs. It is the default in 0.x
   *
   * The current bitmap is overwritten.
   *
   * @param in the DataInput stream
   * @throws IOException Signals that an I/O exception has occurred.
   */
  public void deserializeLegacy(DataInput in) throws IOException {
    boolean deserializedSignedLongs = in.readBoolean();

    int nbHighs = in.readInt();
    if (nbHighs < 0) {
      throw new IOException("Invalid legacy serialization bucket count");
    }

    // Build into a separate map, so that a malformed input leaves this bitmap unchanged
    // Other NavigableMap may accept a target capacity
    NavigableMap<Integer, BitmapDataProvider> deserialized;
    if (deserializedSignedLongs) {
      deserialized = new TreeMap<>();
    } else {
      deserialized = new TreeMap<>(RoaringIntPacking.unsignedComparator());
    }

    boolean hasEmptyBucket = false;
    for (int i = 0; i < nbHighs; i++) {
      int high = in.readInt();
      BitmapDataProvider provider = newRoaringBitmap();
      if (provider instanceof RoaringBitmap) {
        ((RoaringBitmap) provider).deserialize(in);
      } else if (provider instanceof MutableRoaringBitmap) {
        ((MutableRoaringBitmap) provider).deserialize(in);
      } else {
        throw new UnsupportedEncodingException("Cannot deserialize a " + provider.getClass());
      }

      // Empty buckets are kept until the end, so that their keys count as duplicates too
      if (deserialized.put(high, provider) != null) {
        throw new IOException("Bucket keys must be distinct");
      }
      hasEmptyBucket |= provider.isEmpty();
    }
    if (hasEmptyBucket) {
      // drop empty buckets, as deserializePortable does: they hold no value
      deserialized.values().removeIf(BitmapDataProvider::isEmpty);
    }

    signedLongs = deserializedSignedLongs;
    highToBitmap = deserialized;
    resetPerfHelpers();
  }

  /**
   * Deserialize (retrieve) this bitmap.
   *
   * The format is specified at
   * https://github.com/RoaringBitmap/RoaringFormatSpec#extention-for-64-bit-implementations.
   * It is the compatible with CRoaring (and GoRoaring).
   *
   * The current bitmap is overwritten.
   *
   * @param in the DataInput stream
   * @throws IOException Signals that an I/O exception has occurred.
   */
  public void deserializePortable(DataInput in) throws IOException {
    // Read from LittleEndian to BigEndian
    long nbHighs = Long.reverseBytes(in.readLong());
    LongUtils.checkPortableBucketCount(nbHighs);

    // Build into a separate map, so that a malformed input leaves this bitmap unchanged
    NavigableMap<Integer, BitmapDataProvider> deserialized =
        new TreeMap<>(RoaringIntPacking.unsignedComparator());

    long previousHigh = -1;
    for (long i = 0; i < nbHighs; i++) {
      int high = Integer.reverseBytes(in.readInt());
      long unsignedHigh = Integer.toUnsignedLong(high);
      LongUtils.checkPortableBucketKey(unsignedHigh, previousHigh);
      previousHigh = unsignedHigh;
      BitmapDataProvider provider = newRoaringBitmap();
      if (provider instanceof RoaringBitmap) {
        ((RoaringBitmap) provider).deserialize(in);
      } else if (provider instanceof MutableRoaringBitmap) {
        ((MutableRoaringBitmap) provider).deserialize(in);
      } else {
        throw new UnsupportedEncodingException("Cannot deserialize a " + provider.getClass());
      }
      putPortableBucket(deserialized, high, provider);
    }
    setPortableBuckets(deserialized);
  }

  /**
   * Deserializes this bitmap from the portable 64-bit format, reading from the buffer's position.
   *
   * <p>The format is specified at
   * https://github.com/RoaringBitmap/RoaringFormatSpec#extention-for-64-bit-implementations.
   * Bucket count and key order are checked; container contents are not. On success, the buffer's
   * position is moved past the bitmap. If reading fails, the bitmap and the buffer's position are
   * unchanged. The buffer's byte order does not matter, and is left unchanged.
   *
   * <p>When the bytes come from an untrusted source, call {@link #validate()} after
   * deserialization.
   *
   * @param buffer the serialized bitmap, from its position to its limit
   * @throws IOException if the input is truncated or a checked header or key is invalid
   */
  public void deserializePortable(ByteBuffer buffer) throws IOException {
    ByteBuffer in = buffer.slice().order(ByteOrder.LITTLE_ENDIAN);
    NavigableMap<Integer, BitmapDataProvider> deserialized =
        new TreeMap<>(RoaringIntPacking.unsignedComparator());
    try {
      long nbHighs = in.getLong();
      LongUtils.checkPortableBucketCount(nbHighs);

      long previousHigh = -1;
      for (long i = 0; i < nbHighs; i++) {
        int high = in.getInt();
        long unsignedHigh = Integer.toUnsignedLong(high);
        LongUtils.checkPortableBucketKey(unsignedHigh, previousHigh);
        previousHigh = unsignedHigh;

        int size = LongUtils.portableBucketSize(in);
        // Give the bucket reader its own position; in advances by the serialized bucket size below.
        ByteBuffer bucket = in.slice();
        BitmapDataProvider provider = newRoaringBitmap();
        if (provider instanceof RoaringBitmap) {
          ((RoaringBitmap) provider).deserialize(bucket);
        } else if (provider instanceof MutableRoaringBitmap) {
          ((MutableRoaringBitmap) provider).deserialize(bucket);
        } else {
          throw new UnsupportedEncodingException("Cannot deserialize a " + provider.getClass());
        }
        in.position(in.position() + size);
        putPortableBucket(deserialized, high, provider);
      }
    } catch (BufferUnderflowException e) {
      throw LongUtils.truncatedPortableInput(e);
    }
    setPortableBuckets(deserialized);
    buffer.position(buffer.position() + in.position());
  }

  private static void putPortableBucket(
      NavigableMap<Integer, BitmapDataProvider> deserialized,
      int high,
      BitmapDataProvider provider) {
    // skip empty buckets, as Roaring64Bitmap does: they hold no value
    // A bucket with a malformed container of cardinality 0 is kept, for validate() to reject it
    if (!provider.isEmpty()) {
      deserialized.put(high, provider);
    }
  }

  private void setPortableBuckets(NavigableMap<Integer, BitmapDataProvider> deserialized) {
    // Portable format handles only unsigned longs
    signedLongs = false;
    highToBitmap = deserialized;
    resetPerfHelpers();
  }

  @Override
  public long serializedSizeInBytes() {
    long nbBytes = 0L;

    if (SERIALIZATION_MODE == SERIALIZATION_MODE_PORTABLE) {
      // .writeLong for number of different high values
      nbBytes += 8;
    } else {
      // .writeBoolean for signedLongs boolean
      nbBytes += 1;

      // .writeInt for number of different high values
      nbBytes += 4;
    }

    for (Entry<Integer, BitmapDataProvider> entry : highToBitmap.entrySet()) {
      // .writeInt for high
      nbBytes += 4;

      // The low bitmap size in bytes
      nbBytes += entry.getValue().serializedSizeInBytes();
    }

    return nbBytes;
  }

  /**
   * reset to an empty bitmap; result occupies as much space a newly created bitmap.
   */
  public void clear() {
    this.highToBitmap.clear();
    resetPerfHelpers();
  }

  /**
   * Return the set values as an array, if the cardinality is smaller than 2147483648. The long
   * values are in sorted order.
   *
   * @return array representing the set values.
   */
  @Override
  public long[] toArray() {
    long cardinality = this.getLongCardinality();
    if (cardinality > Integer.MAX_VALUE) {
      throw new IllegalStateException("The cardinality does not fit in an array");
    }

    final long[] array = new long[(int) cardinality];

    int pos = 0;
    LongIterator it = getLongIterator();

    while (it.hasNext()) {
      array[pos++] = it.next();
    }
    return array;
  }

  /**
   * Generate a bitmap with the specified values set to true. The provided longs values don't have
   * to be in sorted order, but it may be preferable to sort them from a performance point of view.
   *
   * @param dat set values
   * @return a new bitmap
   */
  public static Roaring64NavigableMap bitmapOf(final long... dat) {
    final Roaring64NavigableMap ans = new Roaring64NavigableMap();
    ans.add(dat);
    return ans;
  }

  /**
   * Set all the specified values to true. This can be expected to be slightly faster than calling
   * "add" repeatedly. The provided integers values don't have to be in sorted order, but it may be
   * preferable to sort them from a performance point of view.
   *
   * @param dat set values
   */
  public void add(long... dat) {
    for (long oneLong : dat) {
      addLong(oneLong);
    }
  }

  /**
   * Add to the current bitmap all longs in [rangeStart,rangeEnd).
   *
   * @param rangeStart inclusive beginning of range
   * @param rangeEnd exclusive ending of range
   * @deprecated as this may be confused with adding individual longs
   */
  @Deprecated
  public void add(final long rangeStart, final long rangeEnd) {
    addRange(rangeStart, rangeEnd);
  }

  /**
   * Add to the current bitmap all longs in [rangeStart,rangeEnd).
   *
   * @param rangeStart inclusive beginning of range
   * @param rangeEnd exclusive ending of range
   */
  public void addRange(final long rangeStart, final long rangeEnd) {
    int startHigh = high(rangeStart);
    int startLow = low(rangeStart);

    int endHigh = high(rangeEnd);
    int endLow = low(rangeEnd);

    int compareHigh = compare(startHigh, endHigh);
    if (compareHigh > 0
        || compareHigh == 0 && Util.toUnsignedLong(startLow) >= Util.toUnsignedLong(endLow)) {
      throw new IllegalArgumentException("Invalid range [" + rangeStart + "," + rangeEnd + ")");
    }

    for (int high = startHigh; compare(high, endHigh) <= 0; high++) {
      final int currentStartLow;
      if (startHigh == high) {
        // The whole range starts in this bucket
        currentStartLow = startLow;
      } else {
        // Add the bucket from the beginning
        currentStartLow = 0;
      }

      long startLowAsLong = Util.toUnsignedLong(currentStartLow);

      final long endLowAsLong;
      if (endHigh == high) {
        // The whole range ends in this bucket
        endLowAsLong = Util.toUnsignedLong(endLow);
      } else {
        // Add the bucket until the end: we have a +1 as, in RoaringBitmap.add(long,long), the end
        // is excluded
        endLowAsLong = Util.toUnsignedLong(-1) + 1;
      }

      if (endLowAsLong > startLowAsLong) {
        // Initialize the bitmap only if there is access data to write
        BitmapDataProvider bitmap = highToBitmap.get(high);
        if (bitmap == null) {
          bitmap = newRoaringBitmap();
          pushBitmapForHigh(high, bitmap);
        }

        bitmap.add(startLowAsLong, endLowAsLong);
      }

      if (high == highestHigh()) {
        break;
      }
    }

    invalidateAboveHigh(startHigh);
  }

  @Override
  public LongIterator getReverseLongIterator() {
    return toIterator(highToBitmap.descendingMap().entrySet().iterator(), true);
  }

  @Override
  public void removeLong(long x) {
    int high = high(x);

    BitmapDataProvider bitmap = highToBitmap.get(high);

    if (bitmap != null) {
      int low = low(x);
      bitmap.remove(low);
      removeIfEmpty(high, bitmap);

      // Invalidate only if actually modified
      invalidateAboveHigh(high);
    }
  }

  @Override
  public void trim() {
    for (BitmapDataProvider bitmap : highToBitmap.values()) {
      bitmap.trim();
    }
  }

  @Override
  public int hashCode() {
    // a sum, because equal bitmaps may order their keys differently (signed or unsigned)
    int hashCode = 0;
    for (Map.Entry<Integer, BitmapDataProvider> entry : highToBitmap.entrySet()) {
      // in-place operations may leave empty buckets behind: equals ignores them
      if (!entry.getValue().isEmpty()) {
        hashCode += ContainerHash.hashEntry(entry.getKey(), entry.getValue().hashCode());
      }
    }
    return hashCode;
  }

  @Override
  public boolean equals(Object obj) {
    if (this == obj) {
      return true;
    }
    if (obj == null) {
      return false;
    }
    if (getClass() != obj.getClass()) {
      return false;
    }
    Roaring64NavigableMap other = (Roaring64NavigableMap) obj;
    // An empty bucket holds no value, so it is the same as a missing one
    if (highToBitmap.size() != other.highToBitmap.size()
        && countNonEmptyBuckets() != other.countNonEmptyBuckets()) {
      return false;
    }
    int nonEmptyBuckets = 0;
    for (Map.Entry<Integer, BitmapDataProvider> entry : highToBitmap.entrySet()) {
      BitmapDataProvider bitmap = entry.getValue();
      if (!bitmap.isEmpty()) {
        if (!bitmap.equals(other.highToBitmap.get(entry.getKey()))) {
          return false;
        }
        nonEmptyBuckets++;
      }
    }
    return nonEmptyBuckets == other.highToBitmap.size()
        || nonEmptyBuckets == other.countNonEmptyBuckets();
  }

  private int countNonEmptyBuckets() {
    int count = 0;
    for (BitmapDataProvider bitmap : highToBitmap.values()) {
      if (!bitmap.isEmpty()) {
        count++;
      }
    }
    return count;
  }

  /**
   * Clone this instance, preserving its values and signed ordering independently of the public
   * serialization mode.
   * <p>
   * *NOTE* This can only handle instances where {@link #serializedSizeInBytes} &lt; Integer.MAX_VALUE,
   * otherwise an UnsupportedOperationException will be thrown.
   */
  @Override
  public Roaring64NavigableMap clone() {
    long sizeInBytesL = this.serializedSizeInBytes();
    if (sizeInBytesL >= Integer.MAX_VALUE) {
      throw new UnsupportedOperationException();
    }
    try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
        DataOutputStream dataOutput = new DataOutputStream(baos)) {
      // Cloning must preserve signed ordering independently of the public serialization mode.
      serializeLegacy(dataOutput);
      Roaring64NavigableMap freshOne = new Roaring64NavigableMap();
      try (ByteArrayInputStream bais = new ByteArrayInputStream(baos.toByteArray());
          DataInputStream dataInput = new DataInputStream(bais)) {
        freshOne.deserializeLegacy(dataInput);
        return freshOne;
      } catch (Exception e) {
        throw new RuntimeException("fail to deserialize", e);
      }
    } catch (Exception e) {
      throw new RuntimeException("fail to clone through the ser/deser", e);
    }
  }

  /**
   * Add the value if it is not already present, otherwise remove it.
   *
   * @param x long value
   */
  public void flip(final long x) {
    int high = RoaringIntPacking.high(x);
    BitmapDataProvider lowBitmap = highToBitmap.get(high);
    if (lowBitmap == null) {
      // The value is not added: add it without any flip specific code
      addLong(x);
    } else {
      int low = RoaringIntPacking.low(x);

      // .flip is not in BitmapDataProvider contract
      // TODO Is it relevant to calling .flip with a cast?
      if (lowBitmap instanceof RoaringBitmap) {
        ((RoaringBitmap) lowBitmap).flip(low);
      } else if (lowBitmap instanceof MutableRoaringBitmap) {
        ((MutableRoaringBitmap) lowBitmap).flip(low);
      } else {
        // Fallback to a manual flip
        if (lowBitmap.contains(low)) {
          lowBitmap.remove(low);
        } else {
          lowBitmap.add(low);
        }
      }
      // Flipping away the last value must not leave an empty bucket behind
      removeIfEmpty(high, lowBitmap);
    }

    invalidateAboveHigh(high);
  }

  @Override
  public long first() {
    // skip empty buckets, which hold no value
    for (Map.Entry<Integer, BitmapDataProvider> entry : highToBitmap.entrySet()) {
      if (!entry.getValue().isEmpty()) {
        return RoaringIntPacking.pack(entry.getKey(), entry.getValue().first());
      }
    }
    throw new NoSuchElementException("Empty " + this.getClass().getSimpleName());
  }

  @Override
  public long last() {
    // skip empty buckets, which hold no value
    for (Map.Entry<Integer, BitmapDataProvider> entry : highToBitmap.descendingMap().entrySet()) {
      if (!entry.getValue().isEmpty()) {
        return RoaringIntPacking.pack(entry.getKey(), entry.getValue().last());
      }
    }
    throw new NoSuchElementException("Empty " + this.getClass().getSimpleName());
  }
}
