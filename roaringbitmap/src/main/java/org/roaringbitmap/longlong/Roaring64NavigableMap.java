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
import org.roaringbitmap.buffer.MutableRoaringBitmapSupplier;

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
import java.util.AbstractMap;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Map.Entry;
import java.util.NavigableMap;
import java.util.NoSuchElementException;
import java.util.SortedMap;
import java.util.TreeMap;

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

  // Buckets inserted through this class. External puts can add empty buckets without
  // updating it. equals() uses the count only while it still matches the map size.
  private transient int nonEmptyHighs = 0;

  // If true, we handle longs a plain java longs: -1 if right before 0
  // If false, we handle longs as unsigned longs: 0 has no predecessor and Long.MAX_VALUE + 1L is
  // expressed as a negative long
  // Not final to enable initialization in Externalizable.readObject
  private boolean signedLongs = false;

  private transient BitmapDataProviderSupplier supplier;

  // The supplier passed to the constructor. clear() restores it after an imported
  // bitmap class has taken over new buckets.
  private transient BitmapDataProviderSupplier constructedSupplier;

  // Buckets whose class is not the one supplier.newEmpty() returns.
  private transient int bucketsOfOtherClass;

  // xor removes buckets and then inserts others. Adoption waits until the mask
  // is finished, so a later insert is not built with a supplier chosen halfway.
  private transient boolean deferSupplierAdopt;

  // Highs that must be recreated with a class other than the current supplier.
  // An imported high is stored while it is the other class. A high of the current
  // supplier is stored once an import exists, so a later adopt() does not rebuild it
  // as that import. andCardinality throws if the class is wrong.
  private transient Map<Integer, Class<? extends BitmapDataProvider>> removedBitmapClass;

  // HashMap grows and does not shrink. The byte estimate keeps the retained table.
  private transient int removedBitmapClassCapacity;

  private transient Class<? extends BitmapDataProvider> suppliedBitmapClass;
  private transient boolean suppliedBitmapClassKnown;

  // The last bucket that became empty. The next new bitmap of that class reuses it.
  private transient BitmapDataProvider parkedBitmap;

  // Bitmap built while learning a custom supplier's class. The next new bucket of
  // that class uses it, so the factory is not called again for that bucket.
  private transient BitmapDataProvider probedBitmap;

  // By default, we cache cardinalities
  private transient boolean doCacheCardinalities = true;

  // Prevent recomputing all cardinalities when requesting consecutive ranks
  private transient int firstHighNotValid = highestHigh() + 1;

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
    this.constructedSupplier = supplier;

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

    latestAddedHigh = null;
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
        bitmap = newRoaringBitmap(high);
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
    Class<? extends BitmapDataProvider> wanted = suppliedBitmapClass();
    BitmapDataProvider reused = takeParked(wanted);
    if (reused != null) {
      return reused;
    }
    if (probedBitmap != null && probedBitmap.getClass() == wanted) {
      BitmapDataProvider probed = probedBitmap;
      probedBitmap = null;
      return probed;
    }
    return supplier.newEmpty();
  }

  // A high that was imported from the other bitmap class comes back as that class.
  private BitmapDataProvider newRoaringBitmap(int high) {
    if (removedBitmapClass != null) {
      Class<? extends BitmapDataProvider> remembered = removedBitmapClass.remove(high);
      if (removedBitmapClass.isEmpty()) {
        releaseRemovedClasses();
      }
      if (remembered != null) {
        BitmapDataProvider reused = takeParked(remembered);
        if (reused != null) {
          return reused;
        }
        return emptyBitmap(remembered);
      }
    }
    return newRoaringBitmap();
  }

  private BitmapDataProvider takeParked(Class<? extends BitmapDataProvider> wanted) {
    BitmapDataProvider parked = parkedBitmap;
    if (parked != null && parked.getClass() == wanted) {
      parkedBitmap = null;
      return parked;
    }
    return null;
  }

  private static BitmapDataProvider emptyBitmap(Class<? extends BitmapDataProvider> bitmapClass) {
    if (bitmapClass == MutableRoaringBitmap.class) {
      return new MutableRoaringBitmap();
    }
    return new RoaringBitmap();
  }

  // An emptied bucket holds no value: remove it, as first(), last() and others expect none.
  private void removeIfEmpty(Integer high, BitmapDataProvider lowBitmap) {
    if (lowBitmap.isEmpty()) {
      highToBitmap.remove(high);
      dropHigh(high, lowBitmap);
    }
  }

  // in-place or can clone the other implementation into this map. Later adds have to
  // keep that class, including when a RoaringBitmap high is still present.
  private void dropHigh(Integer high, BitmapDataProvider bitmap) {
    // One slot. A later removal replaces it, and a different class leaves it in place.
    if (bitmap != null && bitmap.isEmpty()) {
      parkedBitmap = bitmap;
    }
    boolean otherClass = bitmap != null && !produces(bitmap.getClass());
    if (otherClass && bucketsOfOtherClass > 0) {
      bucketsOfOtherClass--;
    }
    forgetBucket();
    // A removed high of the current supplier has to survive the switch to the
    // imported class. adopt() drops every class the new supplier produces.
    if (!otherClass && bitmap != null && bucketsOfOtherClass > 0) {
      rememberRemovedClass(high, bitmap.getClass());
    }
    // The remaining buckets are one imported class, so later adds use it.
    // xor may still insert the previous class. That call adopts once, at the end.
    boolean uniformForeign =
        nonEmptyHighs > 0 && bucketsOfOtherClass == nonEmptyHighs && bucketsOfOtherClass > 0;
    if (uniformForeign && !deferSupplierAdopt) {
      adoptFromRemaining();
      return;
    }
    if (!otherClass) {
      return;
    }
    if (nonEmptyHighs == 0 && !deferSupplierAdopt) {
      adopt(bitmap.getClass());
      return;
    }
    rememberRemovedClass(high, bitmap.getClass());
  }

  private void rememberRemovedClass(
      Integer high, Class<? extends BitmapDataProvider> bitmapClass) {
    if (bitmapClass != RoaringBitmap.class && bitmapClass != MutableRoaringBitmap.class) {
      return;
    }
    if (removedBitmapClass == null) {
      removedBitmapClass = new HashMap<>();
      removedBitmapClassCapacity = 16;
    }
    removedBitmapClass.put(high, bitmapClass);
    // Default load factor is 0.75. The table doubles past that and stays there.
    while (removedBitmapClassCapacity < Integer.MAX_VALUE / 2
        && removedBitmapClass.size() > (removedBitmapClassCapacity * 3) / 4) {
      removedBitmapClassCapacity <<= 1;
    }
  }

  private void releaseRemovedClasses() {
    removedBitmapClass = null;
    removedBitmapClassCapacity = 0;
  }

  // Switch only when every live bucket is the same imported class. FastRank and
  // mutable buckets are both foreign to a default map, and the earlier key is
  // not a reason to drop the other one.
  private void adoptFromRemaining() {
    Class<? extends BitmapDataProvider> foreign = null;
    for (BitmapDataProvider bitmap : highToBitmap.values()) {
      if (bitmap == null || bitmap.isEmpty()) {
        continue;
      }
      Class<? extends BitmapDataProvider> bitmapClass = bitmap.getClass();
      if (produces(bitmapClass)) {
        return;
      }
      if (foreign == null) {
        foreign = bitmapClass;
      } else if (foreign != bitmapClass) {
        return;
      }
    }
    if (foreign != null) {
      adopt(foreign);
    }
  }

  // A static or, and, or andNot may still push another class. Adopt only after
  // an in-place update, once every live bucket is the imported class.
  private void adoptUniformImport() {
    if (nonEmptyHighs > 0 && bucketsOfOtherClass == nonEmptyHighs) {
      adoptFromRemaining();
    }
  }

  private void adopt(Class<? extends BitmapDataProvider> bitmapClass) {
    if (bitmapClass == MutableRoaringBitmap.class) {
      supplier = new MutableRoaringBitmapSupplier();
    } else if (bitmapClass == RoaringBitmap.class) {
      supplier = new RoaringBitmapSupplier();
    } else {
      return;
    }
    suppliedBitmapClass = bitmapClass;
    suppliedBitmapClassKnown = true;
    probedBitmap = null;
    bucketsOfOtherClass = 0;
    // Keep highs this supplier does not build. Those are the class it just replaced.
    if (removedBitmapClass != null) {
      removedBitmapClass.values().removeIf(bitmapClass::equals);
      if (removedBitmapClass.isEmpty()) {
        releaseRemovedClasses();
      }
    }
  }

  private boolean produces(Class<? extends BitmapDataProvider> bitmapClass) {
    return bitmapClass == suppliedBitmapClass();
  }

  private Class<? extends BitmapDataProvider> suppliedBitmapClass() {
    if (!suppliedBitmapClassKnown) {
      suppliedBitmapClassKnown = true;
      if (supplier instanceof RoaringBitmapSupplier) {
        suppliedBitmapClass = RoaringBitmap.class;
      } else if (supplier instanceof MutableRoaringBitmapSupplier) {
        suppliedBitmapClass = MutableRoaringBitmap.class;
      } else if (supplier != null) {
        // Keep this bitmap. The caller is about to allocate the same class.
        probedBitmap = supplier.newEmpty();
        suppliedBitmapClass = probedBitmap == null ? null : probedBitmap.getClass();
      }
    }
    return suppliedBitmapClass;
  }

  // The bucket was counted in pushBitmapForHigh. An empty bucket inserted from outside
  // was not, so the count can drift; equals() then ignores it.
  private void forgetBucket() {
    nonEmptyHighs--;
    latestAddedHigh = null;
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
    nonEmptyHighs++;
    if (removedBitmapClass != null) {
      removedBitmapClass.remove(high);
      if (removedBitmapClass.isEmpty()) {
        releaseRemovedClasses();
      }
    }
    // The first foreign bucket is not the finished set. In-place or, xor, and
    // naivelazyor adopt afterwards, when every live bucket is this class.
    if (!produces(bitmap.getClass())) {
      bucketsOfOtherClass++;
    }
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
        if (bitmap.getKey().intValue() > high) {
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

      // TODO .size on tailMap make an iterator: arg
      int indexOk = highToBitmap.size() - tailMap.size();
      assert indexOk == sortedHighsValid
          : "valid prefix "
              + sortedHighsValid
              + " does not match buckets below "
              + firstHighNotValid;

      Iterator<Entry<Integer, BitmapDataProvider>> it = tailMap.entrySet().iterator();
      while (it.hasNext()) {
        Entry<Integer, BitmapDataProvider> e = it.next();
        int currentHigh = e.getKey();

        if (compare(currentHigh, high) > 0) {
          // No need to compute more than needed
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
        }
      }

      if (highToBitmap.isEmpty() || indexOk == highToBitmap.size()) {
        // We have compute all cardinalities
        allValid = true;
      }

      return indexOk;
    }
  }

  private int binarySearch(int[] array, int key) {
    if (signedLongs) {
      return Arrays.binarySearch(array, key);
    } else {
      return unsignedBinarySearch(
          array, 0, array.length, key, RoaringIntPacking.unsignedComparator());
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
    adoptUniformImport();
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
    adoptUniformImport();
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
      return x1;
    }
    if (x1 == null) {
      return x2;
    }
    if (x2 == null) {
      return x1;
    }
    // Keep a shared bitmap implementation. A later add uses the supplier, and a
    // RoaringBitmap bucket is not compatible with MutableRoaringBitmap buckets.
    Roaring64NavigableMap result = resultWithSharedSupplier(x1, x2);

    // One order when the keys already sort the same way, including nonnegative
    // keys stored under different signedness. Otherwise each sign is its own
    // merge: within a sign the signed and unsigned orders agree.
    if (sameHighOrder(x1, x2)) {
      orSameOrder(x1, x2, result);
    } else {
      orBySign(x1, x2, result);
    }

    result.resetPerfHelpers();
    return result;
  }

  private static void orSameOrder(
      Roaring64NavigableMap x1, Roaring64NavigableMap x2, Roaring64NavigableMap result) {
    orMerge(
        x1.highToBitmap.entrySet().iterator(),
        x2.highToBitmap.entrySet().iterator(),
        x1,
        result);
  }

  // Negative keys and nonnegative keys are each in the same order under both
  // comparators, so two merges cover a signed map against an unsigned map.
  // Each input already has one sign here when the signs differ: the keys do not
  // overlap, and the unsigned result is the nonnegative map followed by the
  // negative map. A mixed input still needs a view per sign.
  private static void orBySign(
      Roaring64NavigableMap x1, Roaring64NavigableMap x2, Roaring64NavigableMap result) {
    int sign1 = uniformHighSign(x1.highToBitmap);
    int sign2 = uniformHighSign(x2.highToBitmap);
    if (sign1 != 0 && sign2 != 0) {
      Roaring64NavigableMap nonnegative = sign1 > 0 ? x1 : x2;
      Roaring64NavigableMap negative = sign1 < 0 ? x1 : x2;
      pushClonedHighs(nonnegative, result);
      pushClonedHighs(negative, result);
      return;
    }
    orMerge(highsOfSign(x1, true), highsOfSign(x2, true), x1, result);
    orMerge(highsOfSign(x1, false), highsOfSign(x2, false), x1, result);
  }

  private static void pushClonedHighs(
      Roaring64NavigableMap source, Roaring64NavigableMap result) {
    for (Entry<Integer, BitmapDataProvider> entry : source.highToBitmap.entrySet()) {
      if (!entry.getValue().isEmpty()) {
        pushClonedEntry(entry, result);
      }
    }
  }

  private static Iterator<Entry<Integer, BitmapDataProvider>> highsOfSign(
      Roaring64NavigableMap map, boolean nonnegative) {
    return signView(map, nonnegative).entrySet().iterator();
  }

  // Within one sign, signed order and unsigned order are the same. The view stays
  // inside that sign, including a later tailMap.
  private static SortedMap<Integer, BitmapDataProvider> signView(
      Roaring64NavigableMap map, boolean nonnegative) {
    NavigableMap<Integer, BitmapDataProvider> highs = map.highToBitmap;
    if (map.signedLongs) {
      return nonnegative ? highs.tailMap(0) : highs.headMap(0);
    }
    // Unsigned order places every nonnegative key before Integer.MIN_VALUE.
    return nonnegative ? highs.headMap(Integer.MIN_VALUE) : highs.tailMap(Integer.MIN_VALUE);
  }

  private static void orMerge(
      Iterator<Entry<Integer, BitmapDataProvider>> it1,
      Iterator<Entry<Integer, BitmapDataProvider>> it2,
      Roaring64NavigableMap order,
      Roaring64NavigableMap result) {
    Entry<Integer, BitmapDataProvider> e1 = nextNonEmpty(it1);
    Entry<Integer, BitmapDataProvider> e2 = nextNonEmpty(it2);
    while (e1 != null && e2 != null) {
      int cmp = order.compare(e1.getKey(), e2.getKey());
      if (cmp == 0) {
        pushUnion(e1, e2, result);
        e1 = nextNonEmpty(it1);
        e2 = nextNonEmpty(it2);
      } else if (cmp < 0) {
        pushClonedEntry(e1, result);
        e1 = nextNonEmpty(it1);
      } else {
        pushClonedEntry(e2, result);
        e2 = nextNonEmpty(it2);
      }
    }
    while (e1 != null) {
      pushClonedEntry(e1, result);
      e1 = nextNonEmpty(it1);
    }
    while (e2 != null) {
      pushClonedEntry(e2, result);
      e2 = nextNonEmpty(it2);
    }
  }

  private static Entry<Integer, BitmapDataProvider> nextNonEmpty(
      Iterator<Entry<Integer, BitmapDataProvider>> it) {
    while (it.hasNext()) {
      Entry<Integer, BitmapDataProvider> entry = it.next();
      if (!entry.getValue().isEmpty()) {
        return entry;
      }
    }
    return null;
  }

  private static void pushUnion(
      Entry<Integer, BitmapDataProvider> e1,
      Entry<Integer, BitmapDataProvider> e2,
      Roaring64NavigableMap result) {
    BitmapDataProvider lowBitmap1 = e1.getValue();
    BitmapDataProvider lowBitmap2 = e2.getValue();
    Integer high = e1.getKey();
    if (lowBitmap1 instanceof RoaringBitmap && lowBitmap2 instanceof RoaringBitmap) {
      result.pushBitmapForHigh(
          high, RoaringBitmap.or((RoaringBitmap) lowBitmap1, (RoaringBitmap) lowBitmap2));
    } else if (lowBitmap1 instanceof MutableRoaringBitmap
        && lowBitmap2 instanceof MutableRoaringBitmap) {
      result.pushBitmapForHigh(
          high,
          MutableRoaringBitmap.or(
              (MutableRoaringBitmap) lowBitmap1, (MutableRoaringBitmap) lowBitmap2));
    } else {
      throw new UnsupportedOperationException(
          ".or(...) over " + getClassName(lowBitmap1) + " and " + getClassName(lowBitmap2));
    }
  }

  // Unsigned, like the no-arg constructor. Signedness of the inputs is left unchanged.
  // Fixed suppliers match by class. A custom factory is matched by the bitmap class
  // already stored: the same lambda class can capture either buffer mode. newEmpty()
  // is not called. Mixed classes keep the default supplier, unless only one map
  // contributes buckets.
  private static Roaring64NavigableMap resultWithSharedSupplier(
      Roaring64NavigableMap x1, Roaring64NavigableMap x2) {
    if (x1.supplier != null
        && x2.supplier != null
        && suppliersProduceSameClass(x1, x2)) {
      return new Roaring64NavigableMap(x1.supplier);
    }
    if (!contributesBuckets(x1) && contributesBuckets(x2) && x2.supplier != null) {
      return new Roaring64NavigableMap(x2.supplier);
    }
    if (!contributesBuckets(x2) && contributesBuckets(x1) && x1.supplier != null) {
      return new Roaring64NavigableMap(x1.supplier);
    }
    return new Roaring64NavigableMap();
  }

  // RoaringBitmapSupplier and MutableRoaringBitmapSupplier each build one class.
  // Anything else is identified from the buckets it has already produced.
  private static boolean suppliersProduceSameClass(
      Roaring64NavigableMap left, Roaring64NavigableMap right) {
    if (sameFixedSupplier(left.supplier, right.supplier)) {
      return true;
    }
    Class<? extends BitmapDataProvider> leftClass = uniformStoredBitmapClass(left);
    Class<? extends BitmapDataProvider> rightClass = uniformStoredBitmapClass(right);
    return leftClass != null && leftClass == rightClass;
  }

  private static boolean sameFixedSupplier(
      BitmapDataProviderSupplier left, BitmapDataProviderSupplier right) {
    if (left == right) {
      return true;
    }
    return (left instanceof RoaringBitmapSupplier && right instanceof RoaringBitmapSupplier)
        || (left instanceof MutableRoaringBitmapSupplier
            && right instanceof MutableRoaringBitmapSupplier);
  }

  // Null when the map is empty or its live buckets are not all one class.
  private static Class<? extends BitmapDataProvider> uniformStoredBitmapClass(
      Roaring64NavigableMap map) {
    Class<? extends BitmapDataProvider> found = null;
    for (BitmapDataProvider bitmap : map.highToBitmap.values()) {
      if (bitmap == null || bitmap.isEmpty()) {
        continue;
      }
      if (found == null) {
        found = bitmap.getClass();
      } else if (found != bitmap.getClass()) {
        return null;
      }
    }
    return found;
  }

  private static boolean contributesBuckets(Roaring64NavigableMap map) {
    if (map.nonEmptyHighs > 0) {
      return true;
    }
    if (map.highToBitmap.isEmpty()) {
      return false;
    }
    for (BitmapDataProvider bitmap : map.highToBitmap.values()) {
      if (!bitmap.isEmpty()) {
        return true;
      }
    }
    return false;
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

  // Built-in bitmaps are cloned. Any other supplier gets a fresh bitmap filled from the
  // iterator, so the result does not alias the input and later adds stay on that supplier.
  private static void pushIndependentCopy(
      Entry<Integer, BitmapDataProvider> entry, Roaring64NavigableMap result) {
    if (entry.getValue() instanceof RoaringBitmap
        || entry.getValue() instanceof MutableRoaringBitmap) {
      pushClonedEntry(entry, result);
      return;
    }
    BitmapDataProvider copy = result.supplier.newEmpty();
    IntIterator values = entry.getValue().getIntIterator();
    while (values.hasNext()) {
      copy.add(values.next());
    }
    result.pushBitmapForHigh(entry.getKey(), copy);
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

    deferSupplierAdopt = true;
    try {
      xorBuckets(x2);
    } finally {
      deferSupplierAdopt = false;
    }
    adoptUniformImport();
  }

  private void xorBuckets(final Roaring64NavigableMap x2) {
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
        // None of given high values are present in x2. TreeMap copies the
        // successor into a two-child entry on remove, so read the bitmap first.
        BitmapDataProvider removed = e1.getValue();
        thisIterator.remove();
        dropHigh(high, removed);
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
          dropHigh(high, lowBitmap1);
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
      return x1;
    }
    if (x1 == null || x2 == null) {
      return new Roaring64NavigableMap();
    }
    // Same supplier rule as or: a bucket added later has to match the ones stored here.
    Roaring64NavigableMap result = resultWithSharedSupplier(x1, x2);
    Iterator<Entry<Integer, BitmapDataProvider>> x1Iterator =
        x1.getHighToBitmap().entrySet().iterator();
    while (x1Iterator.hasNext()) {
      Entry<Integer, BitmapDataProvider> e1 = x1Iterator.next();
      // Keep object to prevent auto-boxing
      Integer high = e1.getKey();

      BitmapDataProvider lowBitmap1 = e1.getValue();
      BitmapDataProvider lowBitmap2 = x2.getHighToBitmap().get(high);
      if (lowBitmap2 == null) {
        continue;
      }
      if (lowBitmap2 instanceof RoaringBitmap && lowBitmap1 instanceof RoaringBitmap) {
        if (lowBitmap1.isEmpty() || lowBitmap2.isEmpty()) {
          continue;
        }
        RoaringBitmap andResult =
            RoaringBitmap.and((RoaringBitmap) lowBitmap1, (RoaringBitmap) lowBitmap2);
        // A shared high with no common values is not stored. last() would rescan it.
        if (!andResult.isEmpty()) {
          result.pushBitmapForHigh(high, andResult);
        }
      } else if (lowBitmap2 instanceof MutableRoaringBitmap
          && lowBitmap1 instanceof MutableRoaringBitmap) {
        if (lowBitmap1.isEmpty() || lowBitmap2.isEmpty()) {
          continue;
        }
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

    // Same iteration order: merge. A long run of misses skips ahead in the larger
    // map and the merge resumes. Mixed signs look up a handful of keys. A larger
    // mixed pair merges each sign, and seeks inside that sign when the maps are skewed.
    int size1 = x1.highToBitmap.size();
    int size2 = x2.highToBitmap.size();
    int small = Math.min(size1, size2);
    int large = Math.max(size1, size2);
    if (sameHighOrder(x1, x2)) {
      if ((long) small * 64L >= large) {
        return andCardinalitySameOrder(x1, x2);
      }
      return andCardinalityHybrid(x1, x2);
    }
    if (small <= AND_CARDINALITY_LOOKUP_LIMIT) {
      return andCardinalityByLookup(x1, x2);
    }
    return andCardinalitySplitSigns(x1, x2, (long) small * 64L < large);
  }

  private static long andCardinalityByLookup(
      Roaring64NavigableMap x1, Roaring64NavigableMap x2) {
    NavigableMap<Integer, BitmapDataProvider> smaller = x1.highToBitmap;
    NavigableMap<Integer, BitmapDataProvider> larger = x2.highToBitmap;
    if (x1.highToBitmap.size() > x2.highToBitmap.size()) {
      smaller = x2.highToBitmap;
      larger = x1.highToBitmap;
    }
    long cardinality = 0L;
    for (Entry<Integer, BitmapDataProvider> entry : smaller.entrySet()) {
      BitmapDataProvider lowBitmap2 = larger.get(entry.getKey());
      if (lowBitmap2 == null) {
        continue;
      }
      cardinality += andCardinalityAt(entry.getValue(), lowBitmap2);
    }
    return cardinality;
  }

  // 1 when every key is nonnegative, -1 when every key is negative, 0 when the
  // signs differ. Empty buckets count: they are keys in the tree.
  private static int uniformHighSign(NavigableMap<Integer, BitmapDataProvider> highs) {
    int first = highs.firstKey();
    int last = highs.lastKey();
    if (first >= 0 && last >= 0) {
      return 1;
    }
    if (first < 0 && last < 0) {
      return -1;
    }
    return 0;
  }

  private static boolean sameHighOrder(Roaring64NavigableMap x1, Roaring64NavigableMap x2) {
    if (x1.signedLongs == x2.signedLongs) {
      return true;
    }
    if (x1.highToBitmap.isEmpty() || x2.highToBitmap.isEmpty()) {
      return true;
    }
    int sign = uniformHighSign(x1.highToBitmap);
    return sign != 0 && sign == uniformHighSign(x2.highToBitmap);
  }

  // After this many consecutive misses, skip the gap in the larger map and resume
  // the merge. A matching key resets the run, so a later gap can skip again.
  // The next key is taken first. It may already be the match, and a tail view is
  // opened only when that key is still behind.
  private static final int AND_CARDINALITY_SEEK_RUN = 64;

  // Four mixed highs are cheaper as lookups than as sign-bounded views.
  private static final int AND_CARDINALITY_LOOKUP_LIMIT = 4;

  private static long andCardinalityHybrid(Roaring64NavigableMap x1, Roaring64NavigableMap x2) {
    return andCardinalitySeek(
        x1.highToBitmap,
        x2.highToBitmap,
        x1.highToBitmap.size(),
        x2.highToBitmap.size(),
        x1.signedLongs);
  }

  // Nonnegative keys sort the same way under both comparators, and so do negative
  // keys. A sign one map does not have is not visited. A skewed pair seeks inside
  // the sign instead of probing every key.
  private static long andCardinalitySplitSigns(
      Roaring64NavigableMap x1, Roaring64NavigableMap x2, boolean seek) {
    int sign1 = uniformHighSign(x1.highToBitmap);
    int sign2 = uniformHighSign(x2.highToBitmap);
    long cardinality = 0L;
    if (sign1 != -1 && sign2 != -1) {
      cardinality += andCardinalitySameSign(x1, x2, true, seek);
    }
    if (sign1 != 1 && sign2 != 1) {
      cardinality += andCardinalitySameSign(x1, x2, false, seek);
    }
    return cardinality;
  }

  private static long andCardinalitySameSign(
      Roaring64NavigableMap x1,
      Roaring64NavigableMap x2,
      boolean nonnegative,
      boolean seek) {
    SortedMap<Integer, BitmapDataProvider> view1 = signView(x1, nonnegative);
    SortedMap<Integer, BitmapDataProvider> view2 = signView(x2, nonnegative);
    if (seek) {
      // Full-map sizes decide which side is worth a view. Within the sign,
      // Integer.compare matches both orders.
      return andCardinalitySeek(
          view1, view2, x1.highToBitmap.size(), x2.highToBitmap.size(), true);
    }
    HighWalk left = new HighWalk(view1);
    HighWalk right = new HighWalk(view2);
    long cardinality = 0L;
    while (left.entry != null && right.entry != null) {
      int cmp = Integer.compare(left.entry.getKey(), right.entry.getKey());
      if (cmp == 0) {
        cardinality += andCardinalityAt(left.entry.getValue(), right.entry.getValue());
        left.advance();
        right.advance();
      } else if (cmp < 0) {
        left.advance();
      } else {
        right.advance();
      }
    }
    return cardinality;
  }

  private static long andCardinalitySeek(
      SortedMap<Integer, BitmapDataProvider> highs1,
      SortedMap<Integer, BitmapDataProvider> highs2,
      int size1,
      int size2,
      boolean signed) {
    HighWalk left = new HighWalk(highs1);
    HighWalk right = new HighWalk(highs2);
    long cardinality = 0L;
    int run = 0;
    int behind = 0;
    while (left.entry != null && right.entry != null) {
      int cmp = compareHigh(signed, left.entry.getKey(), right.entry.getKey());
      if (cmp == 0) {
        cardinality += andCardinalityAt(left.entry.getValue(), right.entry.getValue());
        left.advance();
        right.advance();
        run = 0;
        behind = 0;
      } else if (cmp < 0) {
        // The left map is behind. Jump only when it is the larger one: a view
        // over a few keys of the smaller map costs more than walking them.
        if (behind != 1) {
          behind = 1;
          run = 0;
        }
        if (size2 <= size1 && ++run >= AND_CARDINALITY_SEEK_RUN) {
          left.catchUp(highs1, right.entry.getKey(), signed);
          run = 0;
        } else {
          left.advance();
        }
      } else {
        if (behind != 2) {
          behind = 2;
          run = 0;
        }
        if (size1 <= size2 && ++run >= AND_CARDINALITY_SEEK_RUN) {
          right.catchUp(highs2, left.entry.getKey(), signed);
          run = 0;
        } else {
          right.advance();
        }
      }
    }
    return cardinality;
  }

  private static int compareHigh(boolean signed, int left, int right) {
    if (signed) {
      return Integer.compare(left, right);
    }
    return RoaringIntPacking.compareUnsigned(left, right);
  }

  private static final class HighWalk {
    private Iterator<Entry<Integer, BitmapDataProvider>> iterator;
    private Entry<Integer, BitmapDataProvider> entry;

    private HighWalk(SortedMap<Integer, BitmapDataProvider> highs) {
      iterator = highs.entrySet().iterator();
      entry = iterator.hasNext() ? iterator.next() : null;
    }

    private void advance() {
      entry = iterator.hasNext() ? iterator.next() : null;
    }

    // The next key may be the one we would have sought. Use it, and open a tail
    // view only when it is still behind the target.
    private void catchUp(
        SortedMap<Integer, BitmapDataProvider> highs, int target, boolean signed) {
      if (!iterator.hasNext()) {
        entry = null;
        return;
      }
      Entry<Integer, BitmapDataProvider> next = iterator.next();
      if (compareHigh(signed, next.getKey(), target) >= 0) {
        entry = next;
        return;
      }
      iterator = highs.tailMap(target).entrySet().iterator();
      entry = iterator.hasNext() ? iterator.next() : null;
    }
  }

  private static long andCardinalitySameOrder(
      Roaring64NavigableMap x1, Roaring64NavigableMap x2) {
    Iterator<Entry<Integer, BitmapDataProvider>> it1 = x1.highToBitmap.entrySet().iterator();
    Iterator<Entry<Integer, BitmapDataProvider>> it2 = x2.highToBitmap.entrySet().iterator();
    Entry<Integer, BitmapDataProvider> e1 = it1.hasNext() ? it1.next() : null;
    Entry<Integer, BitmapDataProvider> e2 = it2.hasNext() ? it2.next() : null;
    long cardinality = 0;
    while (e1 != null && e2 != null) {
      int cmp = x1.compare(e1.getKey(), e2.getKey());
      if (cmp == 0) {
        cardinality += andCardinalityAt(e1.getValue(), e2.getValue());
        e1 = it1.hasNext() ? it1.next() : null;
        e2 = it2.hasNext() ? it2.next() : null;
      } else if (cmp < 0) {
        e1 = it1.hasNext() ? it1.next() : null;
      } else {
        e2 = it2.hasNext() ? it2.next() : null;
      }
    }
    return cardinality;
  }

  private static long andCardinalityAt(BitmapDataProvider left, BitmapDataProvider right) {
    if (left.isEmpty() || right.isEmpty()) {
      return 0L;
    }
    if (left instanceof RoaringBitmap && right instanceof RoaringBitmap) {
      return RoaringBitmapPrivate.andCardinality((RoaringBitmap) left, (RoaringBitmap) right);
    } else if (left instanceof MutableRoaringBitmap && right instanceof MutableRoaringBitmap) {
      return MutableRoaringBitmapPrivate.andCardinality(
          (MutableRoaringBitmap) left, (MutableRoaringBitmap) right);
    }
    throw new UnsupportedOperationException(
        ".andCardinality(...) over " + getClassName(left) + " and " + getClassName(right));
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
          dropHigh(high, lowBitmap1);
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
      return x1;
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
        // Clone, so that later changes to the result do not change x1
        pushIndependentCopy(e1, result);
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

    // The last emptied bucket, and a custom supplier's class sample, stay on the heap.
    if (parkedBitmap != null) {
      size += parkedBitmap.getLongSizeInBytes();
    }
    if (probedBitmap != null) {
      size += probedBitmap.getLongSizeInBytes();
    }

    // Removed highs keep a HashMap entry and a boxed key. The Class value is shared.
    // The table starts at 16 and doubles past load 0.75. Removals leave that capacity.
    if (removedBitmapClass != null) {
      size +=
          48L + 16L + 4L * removedBitmapClassCapacity + 48L * removedBitmapClass.size();
    }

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
    this.clear();

    signedLongs = in.readBoolean();

    int nbHighs = in.readInt();

    // Other NavigableMap may accept a target capacity
    if (signedLongs) {
      highToBitmap = new TreeMap<>();
    } else {
      highToBitmap = new TreeMap<>(RoaringIntPacking.unsignedComparator());
    }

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

      // An empty bucket holds no value. Leaving it uncounted lets one later
      // import adopt the supplier: addLong fills it without pushBitmapForHigh.
      if (provider.getLongCardinality() > 0) {
        highToBitmap.put(high, provider);
        nonEmptyHighs++;
      }
    }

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
    if (nbHighs < 0 || nbHighs > LongUtils.MAX_UNSIGNED_INT) {
      throw new IOException("Invalid portable serialization bucket count");
    }

    // Build into a separate map, so that a malformed input leaves this bitmap unchanged
    NavigableMap<Integer, BitmapDataProvider> deserialized =
        new TreeMap<>(RoaringIntPacking.unsignedComparator());

    long previousHigh = -1;
    for (long i = 0; i < nbHighs; i++) {
      int high = Integer.reverseBytes(in.readInt());
      long unsignedHigh = Integer.toUnsignedLong(high);
      if (unsignedHigh <= previousHigh) {
        // a duplicate key would otherwise silently replace the previous bucket
        throw new IOException("Bucket keys must be strictly increasing");
      }
      previousHigh = unsignedHigh;
      // The constructor supplier. An adopted import must not choose the new buckets.
      BitmapDataProvider provider = constructedSupplier.newEmpty();
      if (provider instanceof RoaringBitmap) {
        ((RoaringBitmap) provider).deserialize(in);
      } else if (provider instanceof MutableRoaringBitmap) {
        ((MutableRoaringBitmap) provider).deserialize(in);
      } else {
        throw new UnsupportedEncodingException("Cannot deserialize a " + provider.getClass());
      }

      // skip empty buckets, as Roaring64Bitmap does: they hold no value
      if (provider.getLongCardinality() > 0) {
        deserialized.put(high, provider);
      }
    }

    // Portable format handles only unsigned longs. Bookkeeping is committed with the
    // tree, so a failed read leaves an imported class remembered.
    signedLongs = false;
    highToBitmap = deserialized;
    nonEmptyHighs = deserialized.size();
    supplier = constructedSupplier;
    suppliedBitmapClassKnown = false;
    bucketsOfOtherClass = 0;
    releaseRemovedClasses();
    parkedBitmap = null;
    probedBitmap = null;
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
    nonEmptyHighs = 0;
    bucketsOfOtherClass = 0;
    releaseRemovedClasses();
    parkedBitmap = null;
    probedBitmap = null;
    supplier = constructedSupplier;
    suppliedBitmapClassKnown = false;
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
          bitmap = newRoaringBitmap(high);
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
      // An empty bucket holds no value, as for equals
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
    // An empty bucket holds no value, so it is the same as a missing one. When both maps
    // were built here, the bucket count is the nonempty count and a difference is enough.
    if (nonEmptyHighs == highToBitmap.size()
        && other.nonEmptyHighs == other.highToBitmap.size()
        && nonEmptyHighs != other.nonEmptyHighs) {
      return false;
    }
    int nonEmptyBuckets = 0;
    for (Map.Entry<Integer, BitmapDataProvider> entry : highToBitmap.entrySet()) {
      if (!entry.getValue().isEmpty()) {
        if (!entry.getValue().equals(other.highToBitmap.get(entry.getKey()))) {
          return false;
        }
        nonEmptyBuckets++;
      }
    }
    // Every right-hand entry was matched, so none of them can be an extra bucket.
    if (nonEmptyBuckets == other.highToBitmap.size()) {
      return true;
    }
    // Matched keys are present on the right. Stop once the right side has one more.
    return !other.hasMoreNonEmptyBucketsThan(nonEmptyBuckets);
  }

  private boolean hasMoreNonEmptyBucketsThan(int matched) {
    int seen = 0;
    for (BitmapDataProvider bitmap : highToBitmap.values()) {
      if (!bitmap.isEmpty()) {
        seen++;
        if (seen > matched) {
          return true;
        }
      }
    }
    return false;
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
