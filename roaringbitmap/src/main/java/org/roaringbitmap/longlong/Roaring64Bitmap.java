package org.roaringbitmap.longlong;

import org.roaringbitmap.ArrayContainer;
import org.roaringbitmap.BitmapContainer;
import org.roaringbitmap.Container;
import org.roaringbitmap.ContainerPointer;
import org.roaringbitmap.PeekableCharIterator;
import org.roaringbitmap.RelativeRangeConsumer;
import org.roaringbitmap.RoaringBitmap;
import org.roaringbitmap.RunContainer;
import org.roaringbitmap.Util;
import org.roaringbitmap.art.ContainerIterator;
import org.roaringbitmap.art.KeyIterator;
import org.roaringbitmap.art.LeafNode;
import org.roaringbitmap.art.LeafNodeIterator;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.Externalizable;
import java.io.IOException;
import java.io.ObjectInput;
import java.io.ObjectOutput;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.stream.LongStream;
import java.util.stream.StreamSupport;

/**
 * Roaring64Bitmap is a compressed 64 bit bitmap. It can contain all the numbers of long
 * rang[Long.MAX_VALUE, Long.MIN_VALUE]. Since java has no unsigned long,we treat the negative value
 * as a successor of the positive value. So the ascending ordering of all the long value is:
 * 0,1,2...Long.MAX_VALUE,Long.MIN_VALUE,Long.MIN_VALUE+1.......-1. See Long.toUnsignedString()
 */
public class Roaring64Bitmap implements Externalizable, LongBitmapDataProvider {

  // Default id of this class in RoaringBitmap 1.6.31. stream() and
  // deserializePortable(ByteBuffer) must not change it.
  private static final long serialVersionUID = -7252481133356733910L;

  private HighLowContainer highLowContainer;

  public Roaring64Bitmap() {
    highLowContainer = new HighLowContainer();
  }

  /**
   * Return a copy with each unsigned 64-bit value increased by the signed offset.
   * Values outside the unsigned 64-bit range are discarded rather than wrapped.
   * The source bitmap is unchanged and the result shares no containers with it.
   *
   * <p>This operates on compressed containers, not individual values. Offsets divisible by
   * 65536 avoid splitting containers.
   *
   * @param source source bitmap
   * @param offset signed increment
   * @return a new bitmap
   */
  public static Roaring64Bitmap addOffset(Roaring64Bitmap source, long offset) {
    Roaring64Bitmap result = new Roaring64Bitmap();
    final long maxKey = (1L << 48) - 1;
    // Source keys are in [0, maxKey]; a source key k lands on k + containerOffset (and on
    // k + containerOffset + 1 when lowOffset != 0).
    final long containerOffset = Math.floorDiv(offset, 1L << 16);
    final char lowOffset = (char) offset;
    // Keys are visited in ascending order, so start at the first one that can contribute.
    // |containerOffset| <= 2^47, so minSourceKey <= maxKey and minSourceKey << 16 does not overflow
    // the unsigned 64-bit range.
    final long minSourceKey = Math.max(0, -containerOffset - (lowOffset == 0 ? 0 : 1));
    LeafNodeIterator iterator =
        source.highLowContainer.highKeyLeafNodeIteratorFrom(minSourceKey << 16, false);
    if (lowOffset == 0) {
      while (iterator.hasNext()) {
        LeafNode leaf = iterator.next();
        long key = leaf.getKey() + containerOffset;
        if (key > maxKey) {
          break;
        }
        Container container = source.highLowContainer.getContainer(leaf.getContainerIdx());
        result.highLowContainer.put(LongUtils.highPart(key << 16), container.clone());
      }
      return result;
    }
    // A shifted container spills into the next key. Only the next source container can collide
    // with that carry, so it is kept here until we know whether to merge it.
    long carryKey = -1;
    Container carry = null;
    while (iterator.hasNext()) {
      LeafNode leaf = iterator.next();
      long key = leaf.getKey() + containerOffset;
      if (key > maxKey) {
        break;
      }
      Container container = source.highLowContainer.getContainer(leaf.getContainerIdx());
      Container[] shifted = Util.addOffset(container, lowOffset);
      Container low = shifted[0];
      if (carry != null) {
        if (carryKey == key) {
          low = carry.ior(low);
        } else {
          result.putOffsetContainer(carryKey, carry);
        }
        carry = null;
      }
      if (key >= 0) {
        result.putOffsetContainer(key, low);
      }
      if (key < maxKey && !shifted[1].isEmpty()) {
        carryKey = key + 1;
        carry = shifted[1];
      }
    }
    if (carry != null) {
      result.putOffsetContainer(carryKey, carry);
    }
    return result;
  }

  private void putOffsetContainer(long key, Container container) {
    if (!container.isEmpty()) {
      // Splitting a run container may leave a piece better stored as an array or bitmap.
      highLowContainer.put(LongUtils.highPart(key << 16), container.repairAfterLazy());
    }
  }

  public void addInt(int x) {
    addLong(Util.toUnsignedLong(x));
  }

  /**
   * Add the value to the container (set the value to "true"), whether it already appears or not.
   *
   * Java lacks native unsigned longs but the x argument is considered to be unsigned. Within
   * bitmaps, numbers are ordered according to{@link Long#toUnsignedString}. We order the numbers
   * like 0, 1, ..., 9223372036854775807, -9223372036854775808, -9223372036854775807,..., -1.
   *
   * @param x long value
   */
  @Override
  public void addLong(long x) {
    byte[] high = LongUtils.highPart(x);
    char low = LongUtils.lowPart(x);
    ContainerWithIndex containerWithIndex = highLowContainer.searchContainer(high);
    if (containerWithIndex != null) {
      Container container = containerWithIndex.getContainer();
      Container freshOne = container.add(low);
      highLowContainer.replaceContainer(containerWithIndex.getContainerIdx(), freshOne);
    } else {
      ArrayContainer arrayContainer = new ArrayContainer();
      arrayContainer.add(low);
      highLowContainer.put(high, arrayContainer);
    }
  }

  /**
   * Returns the number of distinct integers added to the bitmap (e.g., number of bits set).
   *
   * @return the cardinality
   */
  @Override
  public long getLongCardinality() {
    if (highLowContainer.isEmpty()) {
      return 0L;
    }
    Iterator<Container> containerIterator = highLowContainer.containerIterator();
    long cardinality = 0L;
    while (containerIterator.hasNext()) {
      Container container = containerIterator.next();
      cardinality += container.getCardinality();
    }
    return cardinality;
  }

  /**
   * @return the cardinality as an int
   * @throws UnsupportedOperationException if the cardinality does not fit in an int
   */
  public int getIntCardinality() throws UnsupportedOperationException {
    long cardinality = getLongCardinality();
    if (cardinality > Integer.MAX_VALUE) {
      // TODO: we should handle cardinality fitting in an unsigned int
      throw new UnsupportedOperationException(
          "Can not call .getIntCardinality as the cardinality is bigger than Integer.MAX_VALUE");
    }
    return (int) cardinality;
  }

  /**
   * Return the jth value stored in this bitmap.
   *
   * @param j index of the value
   * @return the value
   * @throws IllegalArgumentException if j is out of the bounds of the bitmap cardinality
   */
  @Override
  public long select(final long j) throws IllegalArgumentException {
    long left = j;
    LeafNodeIterator leafNodeIterator = highLowContainer.highKeyLeafNodeIterator(false);
    while (leafNodeIterator.hasNext()) {
      LeafNode leafNode = leafNodeIterator.next();
      long containerIdx = leafNode.getContainerIdx();
      Container container = highLowContainer.getContainer(containerIdx);
      int card = container.getCardinality();
      if (left >= card) {
        left = left - card;
      } else {
        byte[] high = leafNode.getKeyBytes();
        int leftAsUnsignedInt = (int) left;
        char low = container.select(leftAsUnsignedInt);
        return LongUtils.toLong(high, low);
      }
    }
    return throwSelectInvalidIndex(j);
  }

  private long throwSelectInvalidIndex(long j) {
    throw new IllegalArgumentException(
        "select " + j + " when the cardinality is " + this.getLongCardinality());
  }

  /**
   * {@inheritDoc}
   *
   * <p>The sign is the high bit of the first and last high keys. Those keys decide {@code SORTED}
   * without reading the low 16 bits.
   */
  @Override
  public LongStream stream() {
    int characteristics = Spliterator.ORDERED | Spliterator.DISTINCT | Spliterator.SIZED;
    if (highLowContainer.highKeysShareSign()) {
      characteristics |= Spliterator.SORTED;
    }
    Spliterator.OfLong spliterator =
        Spliterators.spliterator(
            new ImmutableLongBitmapDataProvider.RoaringOfLong(getLongIterator()),
            getLongCardinality(),
            characteristics);
    return StreamSupport.longStream(spliterator, false);
  }

  /**
   * Get the first (smallest) integer in this RoaringBitmap,
   * that is, returns the minimum of the set.
   * @return the first (smallest) integer
   * @throws NoSuchElementException if empty
   */
  @Override
  public long first() {
    return highLowContainer.first();
  }

  /**
   * Get the last (largest) integer in this RoaringBitmap,
   * that is, returns the maximum of the set.
   * @return the last (largest) integer
   * @throws NoSuchElementException if empty
   */
  @Override
  public long last() {
    return highLowContainer.last();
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
        throw new UnsupportedOperationException();
      }
    };
  }

  @Override
  public void forEach(final LongConsumer lc) {
    KeyIterator keyIterator = highLowContainer.highKeyIterator();
    while (keyIterator.hasNext()) {
      byte[] high = keyIterator.next();
      long containerIdx = keyIterator.currentContainerIdx();
      Container container = highLowContainer.getContainer(containerIdx);
      PeekableCharIterator charIterator = container.getCharIterator();
      while (charIterator.hasNext()) {
        char low = charIterator.next();
        long v = LongUtils.toLong(high, low);
        lc.accept(v);
      }
    }
  }

  /**
   * Consume presence information for all values in the range [start, start + length).
   *
   * @param start Lower bound of values to consume.
   * @param length Maximum number of values to consume.
   * @param rrc Code to be executed for each present or absent value.
   */
  public void forAllInRange(long start, int length, final RelativeRangeConsumer rrc) {
    final LeafNodeIterator leafIterator =
        highLowContainer.highKeyLeafNodeIteratorFrom(start, false);
    if (!leafIterator.hasNext()) {
      rrc.acceptAllAbsent(0, length);
      return; // nothing else to do
    }
    // Positions are unsigned and the exclusive end may wrap to 0, so compare offsets from start.
    long filledUntil = 0;

    while (leafIterator.hasNext()) {
      LeafNode node = leafIterator.next();
      long containerStart = LongUtils.toLong(node.getKey(), (char) 0);
      // negative, and above -2^16, when the range starts within the container
      long containerOffset = containerStart - start;
      boolean startInContainer = Long.compareUnsigned(containerStart, start) < 0;
      if (!startInContainer) {
        if (Long.compareUnsigned(containerOffset, length) >= 0) {
          break; // this container is beyond the end
        }
        // fill missing values until start of container
        if (filledUntil < containerOffset) {
          rrc.acceptAllAbsent((int) filledUntil, (int) containerOffset);
        }
      }
      long containerEndOffset = containerOffset + BitmapContainer.MAX_CAPACITY;
      boolean endInContainer = length < containerEndOffset;

      // Inspect Container
      Container container = highLowContainer.getContainer(node.getContainerIdx());
      if (startInContainer && endInContainer) {
        // Only part of the container is in range
        container.forAllInRange(LongUtils.lowPart(start), LongUtils.lowPart(start + length), rrc);
      } else if (startInContainer) { //  && !endInContainer
        // range begins within the container
        container.forAllFrom(LongUtils.lowPart(start), rrc);
      } else if (endInContainer) { // && !startInContainer
        // range end within the container
        container.forAllUntil((int) containerOffset, LongUtils.lowPart(start + length), rrc);
      } else {
        container.forAll((int) containerOffset, rrc);
      }
      if (endInContainer) {
        return;
      }
      filledUntil = containerEndOffset;
    }
    // next container (if any) is beyond the end, but there may be missing values in between
    if (filledUntil < length) {
      rrc.acceptAllAbsent((int) filledUntil, length);
    }
  }

  /**
   * Consume each value present in the range [start, start + length).
   *
   * @param start Lower bound of values to consume.
   * @param length Maximum number of values to consume.
   * @param lc Code to be executed for each present value.
   */
  public void forEachInRange(long start, int length, final LongConsumer lc) {
    forAllInRange(start, length, new LongConsumerRelativeRangeAdapter(start, lc));
  }

  @Override
  public long rankLong(long id) {
    long result = 0;
    long high = LongUtils.rightShiftHighPart(id);
    byte[] highBytes = LongUtils.highPart(id);
    char low = LongUtils.lowPart(id);
    ContainerWithIndex containerWithIndex = highLowContainer.searchContainer(highBytes);
    KeyIterator keyIterator = highLowContainer.highKeyIterator();
    if (containerWithIndex == null) {
      while (keyIterator.hasNext()) {
        long highKey = keyIterator.nextKey();
        if (highKey > high) {
          break;
        } else {
          long containerIdx = keyIterator.currentContainerIdx();
          Container container = highLowContainer.getContainer(containerIdx);
          result += container.getCardinality();
        }
      }
    } else {
      while (keyIterator.hasNext()) {
        long key = keyIterator.nextKey();
        long containerIdx = keyIterator.currentContainerIdx();
        Container container = highLowContainer.getContainer(containerIdx);
        if (key == high) {
          result += container.rank(low);
          break;
        } else {
          result += container.getCardinality();
        }
      }
    }
    return result;
  }

  /**
   * In-place bitwise OR (union) operation. The current bitmap is modified.
   *
   * @param x2 other bitmap
   */
  public void or(final Roaring64Bitmap x2) {
    if (this == x2) {
      return;
    }
    KeyIterator highIte2 = x2.highLowContainer.highKeyIterator();
    while (highIte2.hasNext()) {
      byte[] high = highIte2.next();
      long containerIdx = highIte2.currentContainerIdx();
      Container container2 = x2.highLowContainer.getContainer(containerIdx);
      ContainerWithIndex containerWithIdx = this.highLowContainer.searchContainer(high);
      if (containerWithIdx == null) {
        Container container2clone = container2.clone();
        this.highLowContainer.put(high, container2clone);
      } else {
        Container freshContainer = containerWithIdx.getContainer().ior(container2);
        this.highLowContainer.replaceContainer(containerWithIdx.getContainerIdx(), freshContainer);
      }
    }
  }

  /**
   * In-place bitwise OR (union) operation with a bitmap serialized in the portable 64-bit format,
   * without deserializing it into a Roaring64Bitmap. The current bitmap is modified.
   *
   * <p>The serialized bitmap starts at the buffer's position. As with
   * {@link #deserializePortable(ByteBuffer)}, the buffer's position is moved past the bitmap on
   * success, and is unchanged on failure; the buffer's limit need not indicate the end of the
   * bitmap, and its byte order does not matter. The content, limit and byte order of the buffer
   * are unchanged, and the current bitmap keeps no reference to it.
   *
   * <p>The input may come from an untrusted source: it is entirely checked before the current
   * bitmap is modified, and there is no need to call {@link #validate()}. The inputs that are
   * accepted are those for which {@link #deserializePortable(ByteBuffer)} succeeds and
   * {@link #validate()} returns true. The content of the buffer must not change during the call.
   *
   * @param serialized the serialized bitmap, from its position to its limit
   * @throws IOException if the input is not a valid serialized bitmap: the current bitmap is then
   *     unchanged
   */
  public void orPortable(ByteBuffer serialized) throws IOException {
    SerializedBuckets other = new SerializedBuckets(serialized);
    while (other.next()) {
      long high = other.getHigh();
      ContainerWithIndex containerWithIdx = highLowContainer.searchContainer(high);
      if (containerWithIdx == null) {
        highLowContainer.put(LongUtils.highPart(high), other.getContainer());
      } else {
        Container freshContainer = other.or(containerWithIdx.getContainer());
        highLowContainer.replaceContainer(containerWithIdx.getContainerIdx(), freshContainer);
      }
    }
    serialized.position(serialized.position() + other.serializedSize());
  }

  /**
   * Bitwise OR (union) operation. The provided bitmaps are *not* modified. This operation is
   * thread-safe as long as the provided bitmaps remain unchanged.
   *
   * @param x1 first bitmap
   * @param x2 other bitmap
   * @return result of the operation
   */
  public static Roaring64Bitmap or(final Roaring64Bitmap x1, final Roaring64Bitmap x2) {
    Roaring64Bitmap result = new Roaring64Bitmap();
    KeyIterator it1 = x1.highLowContainer.highKeyIterator();
    KeyIterator it2 = x2.highLowContainer.highKeyIterator();

    byte[] highKey1 = null, highKey2 = null;
    if (it1.hasNext()) {
      highKey1 = it1.next();
    }
    if (it2.hasNext()) {
      highKey2 = it2.next();
    }

    while (highKey1 != null || highKey2 != null) {
      int compare = HighLowContainer.compareUnsigned(highKey1, highKey2);
      if (compare == 0) {
        long containerIdx1 = it1.currentContainerIdx();
        long containerIdx2 = it2.currentContainerIdx();
        Container container1 = x1.highLowContainer.getContainer(containerIdx1);
        Container container2 = x2.highLowContainer.getContainer(containerIdx2);
        Container orResult = container1.or(container2);
        result.highLowContainer.put(highKey1, orResult);

        highKey1 = it1.hasNext() ? it1.next() : null;
        highKey2 = it2.hasNext() ? it2.next() : null;
      } else if (compare < 0) {
        long containerIdx1 = it1.currentContainerIdx();
        Container container1 = x1.highLowContainer.getContainer(containerIdx1);
        result.highLowContainer.put(highKey1, container1.clone());

        highKey1 = it1.hasNext() ? it1.next() : null;
      } else {
        long containerIdx2 = it2.currentContainerIdx();
        Container container2 = x2.highLowContainer.getContainer(containerIdx2);
        result.highLowContainer.put(highKey2, container2.clone());

        highKey2 = it2.hasNext() ? it2.next() : null;
      }
    }
    return result;
  }

  /**
   * In-place bitwise XOR (symmetric difference) operation. The current bitmap is modified.
   *
   * @param x2 other bitmap
   */
  public void xor(final Roaring64Bitmap x2) {
    if (x2 == this) {
      clear();
      return;
    }
    KeyIterator keyIterator = x2.highLowContainer.highKeyIterator();
    while (keyIterator.hasNext()) {
      byte[] high = keyIterator.next();
      long containerIdx = keyIterator.currentContainerIdx();
      Container container = x2.highLowContainer.getContainer(containerIdx);
      ContainerWithIndex containerWithIndex = this.highLowContainer.searchContainer(high);
      if (containerWithIndex == null) {
        Container containerClone2 = container.clone();
        this.highLowContainer.put(high, containerClone2);
      } else {
        Container freshOne = containerWithIndex.getContainer().ixor(container);
        if (freshOne.isEmpty()) {
          // an emptied container must not stay registered: it would break first()/last()
          this.highLowContainer.remove(high);
        } else {
          this.highLowContainer.replaceContainer(containerWithIndex.getContainerIdx(), freshOne);
        }
      }
    }
  }

  /**
   * In-place bitwise XOR (symmetric difference) operation with a bitmap serialized in the portable
   * 64-bit format, without deserializing it into a Roaring64Bitmap. The current bitmap is modified.
   *
   * <p>The buffer is used and checked, and its position moved, as with
   * {@link #orPortable(ByteBuffer)}: the input may come from an untrusted source.
   *
   * @param serialized the serialized bitmap, from its position to its limit
   * @throws IOException if the input is not a valid serialized bitmap: the current bitmap is then
   *     unchanged
   */
  public void xorPortable(ByteBuffer serialized) throws IOException {
    SerializedBuckets other = new SerializedBuckets(serialized);
    while (other.next()) {
      long high = other.getHigh();
      ContainerWithIndex containerWithIdx = highLowContainer.searchContainer(high);
      if (containerWithIdx == null) {
        highLowContainer.put(LongUtils.highPart(high), other.getContainer());
      } else {
        Container freshContainer = other.xor(containerWithIdx.getContainer());
        if (freshContainer.isEmpty()) {
          highLowContainer.remove(LongUtils.highPart(high));
        } else {
          highLowContainer.replaceContainer(containerWithIdx.getContainerIdx(), freshContainer);
        }
      }
    }
    serialized.position(serialized.position() + other.serializedSize());
  }

  /**
   * Bitwise XOR (symmetric difference) operation. The provided bitmaps are *not* modified. This
   * operation is thread-safe as long as the provided bitmaps remain unchanged.
   *
   * @param x1 first bitmap
   * @param x2 other bitmap
   * @return result of the operation
   */
  public static Roaring64Bitmap xor(final Roaring64Bitmap x1, final Roaring64Bitmap x2) {
    Roaring64Bitmap result = new Roaring64Bitmap();
    KeyIterator it1 = x1.highLowContainer.highKeyIterator();
    KeyIterator it2 = x2.highLowContainer.highKeyIterator();

    byte[] highKey1 = null, highKey2 = null;
    if (it1.hasNext()) {
      highKey1 = it1.next();
    }
    if (it2.hasNext()) {
      highKey2 = it2.next();
    }

    while (highKey1 != null || highKey2 != null) {
      int compare = HighLowContainer.compareUnsigned(highKey1, highKey2);
      if (compare == 0) {
        long containerIdx1 = it1.currentContainerIdx();
        long containerIdx2 = it2.currentContainerIdx();
        Container container1 = x1.highLowContainer.getContainer(containerIdx1);
        Container container2 = x2.highLowContainer.getContainer(containerIdx2);
        Container xorResult = container1.xor(container2);
        if (!xorResult.isEmpty()) {
          result.highLowContainer.put(highKey1, xorResult);
        }

        highKey1 = it1.hasNext() ? it1.next() : null;
        highKey2 = it2.hasNext() ? it2.next() : null;
      } else if (compare < 0) {
        long containerIdx1 = it1.currentContainerIdx();
        Container container1 = x1.highLowContainer.getContainer(containerIdx1);
        result.highLowContainer.put(highKey1, container1.clone());

        highKey1 = it1.hasNext() ? it1.next() : null;
      } else {
        long containerIdx2 = it2.currentContainerIdx();
        Container container2 = x2.highLowContainer.getContainer(containerIdx2);
        result.highLowContainer.put(highKey2, container2.clone());

        highKey2 = it2.hasNext() ? it2.next() : null;
      }
    }
    return result;
  }

  /**
   * In-place bitwise AND (intersection) operation. The current bitmap is modified.
   *
   * @param x2 other bitmap
   */
  public void and(final Roaring64Bitmap x2) {
    if (x2 == this) {
      return;
    }
    KeyIterator thisIterator = highLowContainer.highKeyIterator();
    while (thisIterator.hasNext()) {
      byte[] highKey = thisIterator.next();
      long containerIdx = thisIterator.currentContainerIdx();
      ContainerWithIndex containerWithIdx = x2.highLowContainer.searchContainer(highKey);
      if (containerWithIdx == null) {
        thisIterator.remove();
      } else {
        Container container1 = highLowContainer.getContainer(containerIdx);
        Container freshContainer = container1.iand(containerWithIdx.getContainer());
        if (!freshContainer.isEmpty()) {
          highLowContainer.replaceContainer(containerIdx, freshContainer);
        } else {
          thisIterator.remove();
        }
      }
    }
  }

  /**
   * In-place bitwise AND (intersection) operation with a bitmap serialized in the portable
   * 64-bit format, without deserializing it into a Roaring64Bitmap. The current bitmap is modified.
   *
   * <p>The buffer is used and checked, and its position moved, as with
   * {@link #orPortable(ByteBuffer)}: the input may come from an untrusted source.
   *
   * @param serialized the serialized bitmap, from its position to its limit
   * @throws IOException if the input is not a valid serialized bitmap: the current bitmap is then
   *     unchanged
   */
  public void andPortable(ByteBuffer serialized) throws IOException {
    SerializedBuckets other = new SerializedBuckets(serialized);
    // keep the common containers in a new tree, so that the others are not visited
    HighLowContainer result = new HighLowContainer();
    while (other.next()) {
      long high = other.getHigh();
      ContainerWithIndex containerWithIdx = highLowContainer.searchContainer(high);
      if (containerWithIdx != null) {
        Container freshContainer = other.and(containerWithIdx.getContainer());
        if (!freshContainer.isEmpty()) {
          result.put(LongUtils.highPart(high), freshContainer);
        }
      }
    }
    highLowContainer = result;
    serialized.position(serialized.position() + other.serializedSize());
  }

  /**
   * Bitwise AND (intersection) operation. The provided bitmaps are *not* modified. This operation
   * is thread-safe as long as the provided bitmaps remain unchanged.
   *
   * @param x1 first bitmap
   * @param x2 other bitmap
   * @return result of the operation
   */
  public static Roaring64Bitmap and(final Roaring64Bitmap x1, final Roaring64Bitmap x2) {
    Roaring64Bitmap result = new Roaring64Bitmap();
    KeyIterator it1 = x1.highLowContainer.highKeyIterator();
    while (it1.hasNext()) {
      byte[] highKey = it1.next();
      long containerIdx1 = it1.currentContainerIdx();
      ContainerWithIndex containerWithIdx2 = x2.highLowContainer.searchContainer(highKey);
      if (containerWithIdx2 != null) {
        Container container1 = x1.highLowContainer.getContainer(containerIdx1);
        Container container2 = containerWithIdx2.getContainer();
        Container andResult = container1.and(container2);
        if (!andResult.isEmpty()) {
          result.highLowContainer.put(highKey, andResult);
        }
      }
    }

    return result;
  }

  /**
   * Checks whether the two bitmaps intersect. This can be much faster than calling "and" and
   * checking the cardinality of the result.
   *
   * @param x1 first bitmap
   * @param x2 other bitmap
   * @return true if they intersect
   */
  public static boolean intersects(final Roaring64Bitmap x1, final Roaring64Bitmap x2) {
    KeyIterator it1 = x1.highLowContainer.highKeyIterator();
    KeyIterator it2 = x2.highLowContainer.highKeyIterator();

    byte[] highKey1 = it1.hasNext() ? it1.next() : null;
    byte[] highKey2 = it2.hasNext() ? it2.next() : null;

    while (highKey1 != null && highKey2 != null) {
      int compare = HighLowContainer.compareUnsigned(highKey1, highKey2);
      if (compare == 0) {
        long containerIdx1 = it1.currentContainerIdx();
        long containerIdx2 = it2.currentContainerIdx();
        Container container1 = x1.highLowContainer.getContainer(containerIdx1);
        Container container2 = x2.highLowContainer.getContainer(containerIdx2);
        if (container1.intersects(container2)) {
          return true;
        }
        highKey1 = it1.hasNext() ? it1.next() : null;
        highKey2 = it2.hasNext() ? it2.next() : null;
      } else if (compare < 0) {
        highKey1 = it1.hasNext() ? it1.next() : null;
      } else {
        highKey2 = it2.hasNext() ? it2.next() : null;
      }
    }

    return false;
  }

  /**
   * Cardinality of Bitwise AND (intersection) operation. The provided bitmaps are *not* modified.
   * This operation is thread-safe as long as the provided bitmaps remain unchanged.
   *
   * @param x1 first bitmap
   * @param x2 other bitmap
   * @return as if you did and(x1,x2).getCardinality()
   */
  public static long andCardinality(final Roaring64Bitmap x1, final Roaring64Bitmap x2) {
    long cardinality = 0;
    KeyIterator it1 = x1.highLowContainer.highKeyIterator();
    KeyIterator it2 = x2.highLowContainer.highKeyIterator();

    byte[] highKey1 = null, highKey2 = null;
    if (it1.hasNext()) {
      highKey1 = it1.next();
    }
    if (it2.hasNext()) {
      highKey2 = it2.next();
    }

    while (highKey1 != null && highKey2 != null) {
      int compare = HighLowContainer.compareUnsigned(highKey1, highKey2);
      if (compare == 0) {
        long containerIdx1 = it1.currentContainerIdx();
        long containerIdx2 = it2.currentContainerIdx();
        Container container1 = x1.highLowContainer.getContainer(containerIdx1);
        Container container2 = x2.highLowContainer.getContainer(containerIdx2);
        cardinality += container1.andCardinality(container2);
        highKey1 = it1.hasNext() ? it1.next() : null;
        highKey2 = it2.hasNext() ? it2.next() : null;
      } else if (compare < 0) {
        highKey1 = it1.hasNext() ? it1.next() : null;
      } else {
        highKey2 = it2.hasNext() ? it2.next() : null;
      }
    }
    return cardinality;
  }

  /**
   * In-place bitwise ANDNOT (difference) operation. The current bitmap is modified.
   *
   * @param x2 other bitmap
   */
  public void andNot(final Roaring64Bitmap x2) {
    if (x2 == this) {
      clear();
      return;
    }
    KeyIterator thisKeyIterator = highLowContainer.highKeyIterator();
    while (thisKeyIterator.hasNext()) {
      byte[] high = thisKeyIterator.next();
      long containerIdx = thisKeyIterator.currentContainerIdx();
      ContainerWithIndex containerWithIdx2 = x2.highLowContainer.searchContainer(high);
      if (containerWithIdx2 != null) {
        Container thisContainer = highLowContainer.getContainer(containerIdx);
        Container freshContainer = thisContainer.iandNot(containerWithIdx2.getContainer());
        highLowContainer.replaceContainer(containerIdx, freshContainer);
        if (!freshContainer.isEmpty()) {
          highLowContainer.replaceContainer(containerIdx, freshContainer);
        } else {
          thisKeyIterator.remove();
        }
      }
    }
  }

  /**
   * In-place bitwise ANDNOT (difference) operation with a bitmap serialized in the portable
   * 64-bit format, without deserializing it into a Roaring64Bitmap. The current bitmap is modified.
   *
   * <p>The buffer is used and checked, and its position moved, as with
   * {@link #orPortable(ByteBuffer)}: the input may come from an untrusted source.
   *
   * @param serialized the serialized bitmap, from its position to its limit
   * @throws IOException if the input is not a valid serialized bitmap: the current bitmap is then
   *     unchanged
   */
  public void andNotPortable(ByteBuffer serialized) throws IOException {
    SerializedBuckets other = new SerializedBuckets(serialized);
    while (other.next()) {
      long high = other.getHigh();
      ContainerWithIndex containerWithIdx = highLowContainer.searchContainer(high);
      if (containerWithIdx != null) {
        Container freshContainer = other.andNot(containerWithIdx.getContainer());
        if (freshContainer.isEmpty()) {
          highLowContainer.remove(LongUtils.highPart(high));
        } else {
          highLowContainer.replaceContainer(containerWithIdx.getContainerIdx(), freshContainer);
        }
      }
    }
    serialized.position(serialized.position() + other.serializedSize());
  }

  /**
   * Bitwise ANDNOT (difference) operation. The provided bitmaps are *not* modified. This operation
   * is thread-safe as long as the provided bitmaps remain unchanged.
   *
   * @param x1 first bitmap
   * @param x2 other bitmap
   * @return result of the operation
   */
  public static Roaring64Bitmap andNot(final Roaring64Bitmap x1, final Roaring64Bitmap x2) {
    Roaring64Bitmap result = new Roaring64Bitmap();
    KeyIterator it1 = x1.highLowContainer.highKeyIterator();
    while (it1.hasNext()) {
      byte[] highKey = it1.next();
      long containerIdx = it1.currentContainerIdx();
      ContainerWithIndex containerWithIdx2 = x2.highLowContainer.searchContainer(highKey);
      Container container1 = x1.highLowContainer.getContainer(containerIdx);
      if (containerWithIdx2 != null) {
        Container andNotResult = container1.andNot(containerWithIdx2.getContainer());
        if (!andNotResult.isEmpty()) {
          result.highLowContainer.put(highKey, andNotResult);
        }
      } else {
        result.highLowContainer.put(highKey, container1.clone());
      }
    }

    return result;
  }

  /**
   * Complements the bits in the given range, from rangeStart (inclusive) rangeEnd (exclusive). The
   * given bitmap is unchanged.
   *
   * @param rangeStart inclusive beginning of range, in [0, 0xffffffffffffffff]
   * @param rangeEnd exclusive ending of range, in [0, 0xffffffffffffffff + 1]
   */
  public void flip(final long rangeStart, final long rangeEnd) {

    if (rangeEnd >= 0 && rangeStart >= rangeEnd) {
      // both numbers in positive range, and start is beyond end, nothing to do.
      return;
    } else if (rangeStart < 0 && rangeStart >= rangeEnd) {
      // both numbers in negative range, and start is beyond end, nothing to do.
      return;
    } else if (rangeStart < 0 && rangeEnd > 0) {
      // start is neg which is "higher" and end is above zero thus, nothing to do.
      return;
    }

    byte[] hbStart = LongUtils.highPart(rangeStart);
    char lbStart = LongUtils.lowPart(rangeStart);
    char lbLast = LongUtils.lowPart(rangeEnd - 1L);

    long shStart = LongUtils.rightShiftHighPart(rangeStart);
    long shEnd = LongUtils.rightShiftHighPart(rangeEnd - 1L);

    // TODO:this can be accelerated considerably
    for (long hb = shStart; hb <= shEnd; ++hb) {
      // first container may contain partial range
      final int containerStart = (hb == shStart) ? lbStart : 0;
      // last container may contain partial range
      final int containerLast = (hb == shEnd) ? lbLast : LongUtils.maxLowBitAsInteger();

      ContainerWithIndex cwi =
          highLowContainer.searchContainer(
              LongUtils.highPartInPlace(LongUtils.leftShiftHighPart(hb), hbStart));

      if (cwi != null) {
        final long i = cwi.getContainerIdx();
        final Container c = cwi.getContainer().inot(containerStart, containerLast + 1);
        if (!c.isEmpty()) {
          highLowContainer.replaceContainer(i, c);
        } else {
          highLowContainer.remove(hbStart);
        }
      } else {
        Container newContainer = Container.rangeOfOnes(containerStart, containerLast + 1);
        highLowContainer.put(hbStart, newContainer);
      }
    }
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
  public void readExternal(ObjectInput in) throws IOException {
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
      answer.append(i.next());
    }
    while (i.hasNext()) {
      answer.append(',');
      // to avoid using too much memory, we limit the size
      if (answer.length() > 0x80000) {
        answer.append('.').append('.').append('.');
        break;
      }
      answer.append(i.next());
    }
    answer.append("}");
    return answer.toString();
  }

  /**
   * For better performance, consider the Use the {@link #forEach forEach} method.
   *
   * @return a custom iterator over set bits, the bits are traversed in ascending sorted order
   */
  @Override
  public PeekableLongIterator getLongIterator() {
    LeafNodeIterator leafNodeIterator = highLowContainer.highKeyLeafNodeIterator(false);
    return new ForwardPeekableIterator(leafNodeIterator);
  }

  // for testing only
  LeafNodeIterator getLeafNodeIterator() {
    return highLowContainer.highKeyLeafNodeIterator(false);
  }

  /**
   * Produce an iterator over the values in this bitmap starting from `minval`.
   *
   * @param minval the lower bound of the iterator returned
   * @return a custom iterator over set bits, the bits are traversed in ascending sorted order
   */
  public PeekableLongIterator getLongIteratorFrom(long minval) {
    LeafNodeIterator leafNodeIterator = highLowContainer.highKeyLeafNodeIteratorFrom(minval, false);
    ForwardPeekableIterator fpi = new ForwardPeekableIterator(leafNodeIterator);
    fpi.advanceIfNeeded(minval); // make sure the lower end is advanced as well
    return fpi;
  }

  @Override
  public boolean contains(long x) {
    long high = LongUtils.highPartOnly(x);
    ContainerWithIndex containerWithIdx = highLowContainer.searchContainer(high);
    if (containerWithIdx == null) {
      return false;
    }
    char low = LongUtils.lowPart(x);
    return containerWithIdx.getContainer().contains(low);
  }

  @Override
  public int getSizeInBytes() {
    return (int) getLongSizeInBytes();
  }

  /**
   * Estimate of the memory usage of this data structure. This can be expected to be within 1% of
   * the true memory usage in common usage scenarios.
   * If exact measures are needed, we recommend using dedicated libraries
   * such as ehcache-sizeofengine.
   *
   * In adversarial cases, this estimate may be 10x the actual memory usage. For example, if
   * you insert a single random value in a bitmap, then over a 100 bytes may be used by the JVM
   * whereas this function may return an estimate of 32 bytes.
   *
   * The same will be true in the "sparse" scenario where you have a small set of
   * random-looking integers spanning a wide range of values.
   *
   * These are considered adversarial cases because, as a general rule,
   * if your data looks like a set
   * of random integers, Roaring bitmaps are probably not the right data structure.
   *
   * Note that you can serialize your Roaring Bitmaps to disk and then construct
   * ImmutableRoaringBitmap instances from a ByteBuffer. In such cases, the Java heap
   * usage will be significantly less than
   * what is reported.
   *
   * If your main goal is to compress arrays of integers, there are other libraries
   * that are maybe more appropriate
   * such as JavaFastPFOR.
   *
   * Note, however, that in general, random integers (as produced by random number
   * generators or hash functions) are not compressible.
   * Trying to compress random data is an adversarial use case.
   *
   * @see <a href="https://github.com/lemire/JavaFastPFOR">JavaFastPFOR</a>
   *
   *
   * @return estimated memory usage.
   */
  @Override
  public long getLongSizeInBytes() {
    // 'serializedSizeInBytes' is a better than nothing estimation of the memory footprint
    // It would generally be an optimistic estimator (by underestimating the size in memory)
    return serializedSizeInBytes();
  }

  @Override
  public boolean isEmpty() {
    return highLowContainer.isEmpty();
  }

  @Override
  public ImmutableLongBitmapDataProvider limit(long x) {
    throw new UnsupportedOperationException("TODO");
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
    ContainerIterator containerIterator = highLowContainer.containerIterator();
    while (containerIterator.hasNext()) {
      Container container = containerIterator.next();
      Container freshContainer = container.runOptimize();
      if (freshContainer != container) {
        containerIterator.replace(freshContainer);
      }
      if (freshContainer instanceof RunContainer) {
        hasChanged = true;
      }
    }
    return hasChanged;
  }

  /**
   * Validate the content of the bitmap. Useful after deserialization.
   *
   * It checks that the bitmap is well formed: keys are sorted, and each container is consistent
   * with its type. It does not check that each container uses the most compact encoding: call
   * {@link #runOptimize()} for that.
   *
   * @return true if the content is valid.
   */
  public boolean validate() {
    return highLowContainer.validate();
  }

  /**
   * Serializes this bitmap in the portable 64-bit format.
   *
   * <p>The format is specified at
   * https://github.com/RoaringBitmap/RoaringFormatSpec#extension-for-64-bit-implementations. Call
   * {@link #runOptimize} first for better compression.
   *
   * @param out the output stream
   * @throws IOException if the bitmap cannot be written
   */
  public void serializePortable(DataOutput out) throws IOException {
    long bucketCount = portableBucketCount();
    if (bucketCount > LongUtils.MAX_UNSIGNED_INT) {
      throw new IOException("Too many portable serialization buckets: " + bucketCount);
    }
    out.writeLong(Long.reverseBytes(bucketCount));

    LeafNodeIterator iterator = highLowContainer.highKeyLeafNodeIterator(false);
    while (iterator.hasNext()) {
      long high32 = iterator.peekNext().getKey() >>> 16;
      out.writeInt(Integer.reverseBytes((int) high32));
      nextPortableBucket(iterator, high32).serialize(out);
    }
  }

  /**
   * Deserializes this bitmap from the portable 64-bit format.
   *
   * <p>Bucket count and key order are checked; container contents are not. The bitmap is unchanged
   * if reading fails.
   *
   * @param in the input stream
   * @throws IOException if the input cannot be read or violates the portable format
   */
  public void deserializePortable(DataInput in) throws IOException {
    long bucketCount = Long.reverseBytes(in.readLong());
    LongUtils.checkPortableBucketCount(bucketCount);

    HighLowContainer deserialized = new HighLowContainer();
    long previousHigh32 = -1;
    for (long bucket = 0; bucket < bucketCount; bucket++) {
      long high32 = Integer.toUnsignedLong(Integer.reverseBytes(in.readInt()));
      LongUtils.checkPortableBucketKey(high32, previousHigh32);
      previousHigh32 = high32;

      RoaringBitmap lowBitmap = new RoaringBitmap();
      lowBitmap.deserialize(in);
      putPortableBucket(deserialized, high32, lowBitmap);
    }
    highLowContainer = deserialized;
  }

  /**
   * Deserializes this bitmap from the portable 64-bit format, reading from the buffer's position.
   *
   * <p>Bucket count and key order are checked; container contents are not. On success, the
   * buffer's position is moved past the bitmap. If reading fails, the bitmap and the buffer's
   * position are unchanged. The buffer's byte order does not matter, and is left unchanged.
   *
   * <p>When the bytes come from an untrusted source, call {@link #validate()} after
   * deserialization.
   *
   * @param buffer the serialized bitmap, from its position to its limit
   * @throws IOException if the input is truncated or a checked header or key is invalid
   */
  public void deserializePortable(ByteBuffer buffer) throws IOException {
    ByteBuffer in = buffer.slice().order(ByteOrder.LITTLE_ENDIAN);
    HighLowContainer deserialized = new HighLowContainer();
    try {
      long bucketCount = in.getLong();
      LongUtils.checkPortableBucketCount(bucketCount);

      long previousHigh32 = -1;
      for (long bucket = 0; bucket < bucketCount; bucket++) {
        long high32 = Integer.toUnsignedLong(in.getInt());
        LongUtils.checkPortableBucketKey(high32, previousHigh32);
        previousHigh32 = high32;

        int size = LongUtils.portableBucketSize(in);
        RoaringBitmap lowBitmap = new RoaringBitmap();
        lowBitmap.deserialize(in);
        in.position(in.position() + size);
        putPortableBucket(deserialized, high32, lowBitmap);
      }
    } catch (BufferUnderflowException e) {
      throw LongUtils.truncatedPortableInput(e);
    }
    highLowContainer = deserialized;
    buffer.position(buffer.position() + in.position());
  }

  private static void putPortableBucket(
      HighLowContainer deserialized, long high32, RoaringBitmap lowBitmap) throws IOException {
    ContainerPointer pointer = lowBitmap.getContainerPointer();
    int previousKey = -1;
    while (pointer.getContainer() != null) {
      int key = pointer.key();
      if (key <= previousKey) {
        throw new IOException("Container keys must be strictly increasing");
      }
      previousKey = key;

      Container container = pointer.getContainer();
      if (!container.isEmpty()) {
        long value = (high32 << 32) | ((long) key << 16);
        deserialized.put(LongUtils.highPart(value), container);
      }
      pointer.advance();
    }
  }

  /** Returns the portable serialized size in bytes. */
  public long portableSerializedSizeInBytes() {
    long size = 8;
    LeafNodeIterator iterator = highLowContainer.highKeyLeafNodeIterator(false);
    while (iterator.hasNext()) {
      long high32 = iterator.peekNext().getKey() >>> 16;
      size += 4 + nextPortableBucket(iterator, high32).serializedSizeInBytes();
    }
    return size;
  }

  private long portableBucketCount() {
    long bucketCount = 0;
    long previousHigh32 = -1;
    LeafNodeIterator iterator = highLowContainer.highKeyLeafNodeIterator(false);
    while (iterator.hasNext()) {
      long high32 = iterator.next().getKey() >>> 16;
      if (high32 != previousHigh32) {
        bucketCount++;
        previousHigh32 = high32;
      }
    }
    return bucketCount;
  }

  private RoaringBitmap nextPortableBucket(LeafNodeIterator iterator, long high32) {
    // Safe because serialize() does not mutate containers.
    RoaringBitmap bitmap = new RoaringBitmap();
    while (iterator.hasNext() && iterator.peekNext().getKey() >>> 16 == high32) {
      LeafNode leaf = iterator.next();
      bitmap.append((char) leaf.getKey(), highLowContainer.getContainer(leaf.getContainerIdx()));
    }
    return bitmap;
  }

  /**
   * Serialize this bitmap.
   *
   * Unlike RoaringBitmap, there is no specification for now: it may change from one java version to
   * another, and from one RoaringBitmap version to another.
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
    highLowContainer.serialize(out);
  }

  /**
   * Serialize this bitmap, please make sure the size of the serialized bytes is
   * smaller enough that ByteBuffer can hold it.
   * @param byteBuffer the ByteBuffer
   * @throws IOException Signals that an I/O exception has occurred.
   */
  public void serialize(ByteBuffer byteBuffer) throws IOException {
    highLowContainer.serialize(byteBuffer);
  }

  /**
   * Deserialize (retrieve) this bitmap.
   *
   * Unlike RoaringBitmap, there is no specification for now: it may change from one java version to
   * another, and from one RoaringBitmap version to another.
   *
   * The current bitmap is overwritten. If reading fails, this bitmap is left unchanged.
   *
   * @param in the DataInput stream
   * @throws IOException Signals that an I/O exception has occurred.
   */
  public void deserialize(DataInput in) throws IOException {
    HighLowContainer deserialized = new HighLowContainer();
    deserialized.deserialize(in);
    replaceAfterCleanup(deserialized);
  }

  /**
   * Deserialize (retrieve) this bitmap.
   *
   * Unlike RoaringBitmap, there is no specification for now: it may change from one java version to
   * another, and from one RoaringBitmap version to another.
   *
   * The current bitmap is overwritten. If reading fails, this bitmap is left unchanged.
   *
   * If the buffer is little-endian, its position is moved past the bitmap. If it is big-endian,
   * its position is left unchanged. To read what follows, deserialize a little-endian duplicate
   * and add that duplicate's position. {@link #serializedSizeInBytes()} can be smaller than the
   * bytes read when empty containers are dropped.
   *
   * @param in the ByteBuffer stream
   * @throws IOException Signals that an I/O exception has occurred.
   */
  public void deserialize(ByteBuffer in) throws IOException {
    HighLowContainer deserialized = new HighLowContainer();
    deserialized.deserialize(in);
    replaceAfterCleanup(deserialized);
  }

  // removeEmpty runs before the swap, so a bad container index leaves the caller unchanged.
  private void replaceAfterCleanup(HighLowContainer deserialized) {
    removeEmpty(deserialized);
    highLowContainer = deserialized;
  }

  /**
   * Remove empty containers. It's an invariant that there should be no empty containers in the current implementation.
   * However, it is possible that the serialized form may have come from another codebase (previous implementation or
   * different language), so it is prudent to enforce.
   */
  private void removeEmpty(HighLowContainer highLow) {
    if (!highLow.isEmpty()) {
      KeyIterator keyIterator = highLow.highKeyIterator();
      while (keyIterator.hasNext()) {
        keyIterator.next();
        long containerIdx = keyIterator.currentContainerIdx();
        Container container = highLow.getContainer(containerIdx);
        if (container.isEmpty()) {
          keyIterator.remove();
        }
      }
    }
  }

  @Override
  public long serializedSizeInBytes() {
    long nbBytes = highLowContainer.serializedSizeInBytes();
    return nbBytes;
  }

  /**
   * reset to an empty bitmap; result occupies as much space a newly created bitmap.
   */
  public void clear() {
    this.highLowContainer.clear();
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
  public static Roaring64Bitmap bitmapOf(final long... dat) {
    final Roaring64Bitmap ans = new Roaring64Bitmap();
    ans.add(dat);
    return ans;
  }

  /**
   * If present remove the specified integer (effectively, sets its bit value to false)
   *
   * @param x integer value representing the index in a bitmap
   */
  public void remove(final long x) {
    removeLong(x);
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
    if (rangeEnd == 0 || Long.compareUnsigned(rangeStart, rangeEnd) >= 0) {
      throw new IllegalArgumentException("Invalid range [" + rangeStart + "," + rangeEnd + ")");
    }

    long startHigh = LongUtils.rightShiftHighPart(rangeStart);
    int startLow = LongUtils.lowPart(rangeStart);
    long endHigh = LongUtils.rightShiftHighPart(rangeEnd - 1);
    int endLow = LongUtils.lowPart(rangeEnd - 1);

    long rangeStartVal = rangeStart;
    long startHighKey = LongUtils.rightShiftHighPart(rangeStart);
    byte[] startHighKeyBytes = LongUtils.highPart(rangeStart);
    while (startHighKey <= endHigh) {
      final int containerStart = startHighKey == startHigh ? startLow : 0;
      // last container may contain partial range
      final int containerLast = startHighKey == endHigh ? endLow : Util.maxLowBitAsInteger();
      ContainerWithIndex containerWithIndex = highLowContainer.searchContainer(startHighKeyBytes);
      if (containerWithIndex != null) {
        long containerIdx = containerWithIndex.getContainerIdx();
        Container freshContainer =
            highLowContainer.getContainer(containerIdx).iadd(containerStart, containerLast + 1);
        highLowContainer.replaceContainer(containerIdx, freshContainer);
      } else {
        Container freshContainer = Container.rangeOfOnes(containerStart, containerLast + 1);
        highLowContainer.put(startHighKeyBytes, freshContainer);
      }

      if (LongUtils.isMaxHigh(startHighKey)) {
        break;
      }
      // increase the high
      rangeStartVal = rangeStartVal + (containerLast - containerStart) + 1;
      startHighKey = LongUtils.rightShiftHighPart(rangeStartVal);
      startHighKeyBytes = LongUtils.highPart(rangeStartVal);
    }
  }

  @Override
  public PeekableLongIterator getReverseLongIterator() {
    LeafNodeIterator leafNodeIterator = highLowContainer.highKeyLeafNodeIterator(true);
    return new ReversePeekableIterator(leafNodeIterator);
  }

  /**
   * Produce an iterator over the values in this bitmap starting from `maxval`.
   *
   * @param maxval the upper bound of the iterator returned
   * @return a custom iterator over set bits, the bits are traversed in descending sorted order
   */
  public PeekableLongIterator getReverseLongIteratorFrom(long maxval) {
    LeafNodeIterator leafNodeIterator = highLowContainer.highKeyLeafNodeIteratorFrom(maxval, true);
    ReversePeekableIterator rpi = new ReversePeekableIterator(leafNodeIterator);
    rpi.advanceIfNeeded(maxval); // make sure the lower end is advanced as well
    return rpi;
  }

  @Override
  public void removeLong(long x) {
    byte[] high = LongUtils.highPart(x);
    ContainerWithIndex containerWithIdx = highLowContainer.searchContainer(high);
    if (containerWithIdx != null) {
      char low = LongUtils.lowPart(x);
      Container container = containerWithIdx.getContainer();
      Container freshContainer = container.remove(low);
      if (freshContainer.isEmpty()) {
        // Attempt to remove empty container to save memory
        highLowContainer.remove(high);
      } else {
        highLowContainer.replaceContainer(containerWithIdx.getContainerIdx(), freshContainer);
      }
    }
  }

  /**
   * remove the allocated unused memory space
   */
  @Override
  public void trim() {
    if (highLowContainer.isEmpty()) {
      return;
    }
    KeyIterator keyIterator = highLowContainer.highKeyIterator();
    while (keyIterator.hasNext()) {
      long containerIdx = keyIterator.currentContainerIdx();
      Container container = highLowContainer.getContainer(containerIdx);
      if (container.isEmpty()) {
        keyIterator.remove();
      } else {
        // TODO
        container.trim();
      }
    }
  }

  @Override
  public int hashCode() {
    return highLowContainer.hashCode();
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
    Roaring64Bitmap other = (Roaring64Bitmap) obj;
    return highLowContainer.equals(other.highLowContainer);
  }

  /**
   * Add the value if it is not already present, otherwise remove it.
   *
   * @param x long value
   */
  public void flip(final long x) {
    byte[] high = LongUtils.highPart(x);
    ContainerWithIndex containerWithIndex = highLowContainer.searchContainer(high);
    if (containerWithIndex == null) {
      addLong(x);
    } else {
      char low = LongUtils.lowPart(x);
      Container freshOne = containerWithIndex.getContainer().flip(low);
      if (freshOne.isEmpty()) {
        // an emptied container must not stay registered: it would break first()/last()
        highLowContainer.remove(high);
      } else {
        highLowContainer.replaceContainer(containerWithIndex.getContainerIdx(), freshOne);
      }
    }
  }

  // mainly used for benchmark
  @Override
  public Roaring64Bitmap clone() {
    Roaring64Bitmap result = new Roaring64Bitmap();
    result.highLowContainer = this.highLowContainer.clone();
    return result;
  }

  private abstract class PeekableIterator implements PeekableLongIterator {
    private final LeafNodeIterator keyIte;
    private byte[] high;
    private PeekableCharIterator charIterator;

    PeekableIterator(final LeafNodeIterator keyIte) {
      this.keyIte = keyIte;
    }

    abstract PeekableCharIterator getIterator(Container container);

    abstract boolean compare(long next, long val);

    @Override
    public boolean hasNext() {
      if (charIterator != null && charIterator.hasNext()) {
        return true;
      }
      while (keyIte.hasNext()) {
        LeafNode leafNode = keyIte.next();
        high = leafNode.getKeyBytes();
        long containerIdx = leafNode.getContainerIdx();
        Container container = highLowContainer.getContainer(containerIdx);
        charIterator = getIterator(container);
        if (charIterator.hasNext()) {
          return true;
        }
      }
      return false;
    }

    @Override
    public long next() {
      if (hasNext()) {
        char low = charIterator.next();
        return LongUtils.toLong(high, low);
      } else {
        throw new IllegalStateException("empty");
      }
    }

    @Override
    public void advanceIfNeeded(long minval) {
      if (!hasNext()) {
        return;
      }
      if (compare(this.peekNext(), minval)) {
        return;
      }
      // empty bitset
      if (this.high == null) {
        return;
      }

      long minHigh = LongUtils.rightShiftHighPart(minval);
      long high = LongUtils.toLong(this.high);
      if (minHigh != high) {
        // advance outer
        if (keyIte.hasNext()) {
          LeafNode leafNode = keyIte.next();
          this.high = leafNode.getKeyBytes();
          if (compare(leafNode.getKey(), minHigh)) {
            long containerIdx = leafNode.getContainerIdx();
            Container container = highLowContainer.getContainer(containerIdx);
            charIterator = getIterator(container);
            if (!charIterator.hasNext()) {
              return;
            }
          } else {
            keyIte.seek(minval);
            if (keyIte.hasNext()) {
              leafNode = keyIte.next();
              this.high = leafNode.getKeyBytes();
              long containerIdx = leafNode.getContainerIdx();
              Container container = highLowContainer.getContainer(containerIdx);
              charIterator = getIterator(container);
              if (!charIterator.hasNext()) {
                return;
              }
            } else {
              // make sure we don't accidentally continue at the previous iterator position
              // after stepping to the end.
              charIterator = null;
              return;
            }
          }
        } else {
          // No remaining container can reach the target.
          charIterator = null;
          return;
        }
      }

      byte[] minHighBytes = LongUtils.highPart(minval);
      if (Arrays.equals(this.high, minHighBytes)) {
        // advance inner
        char low = LongUtils.lowPart(minval);
        charIterator.advanceIfNeeded(low);
      }
    }

    @Override
    public long peekNext() {
      if (hasNext()) {
        char low = charIterator.peekNext();
        return LongUtils.toLong(high, low);
      } else {
        throw new IllegalStateException("empty");
      }
    }

    @Override
    public PeekableLongIterator clone() {
      throw new UnsupportedOperationException("TODO");
    }
  }

  private class ForwardPeekableIterator extends PeekableIterator {

    public ForwardPeekableIterator(final LeafNodeIterator keyIte) {
      super(keyIte);
    }

    @Override
    PeekableCharIterator getIterator(Container container) {
      return container.getCharIterator();
    }

    @Override
    boolean compare(long next, long val) {
      return Long.compareUnsigned(next, val) >= 0;
    }
  }

  private class ReversePeekableIterator extends PeekableIterator {
    public ReversePeekableIterator(final LeafNodeIterator keyIte) {
      super(keyIte);
    }

    @Override
    PeekableCharIterator getIterator(Container container) {
      return container.getReverseCharIterator();
    }

    @Override
    boolean compare(long next, long val) {
      return Long.compareUnsigned(next, val) <= 0;
    }
  }
}
