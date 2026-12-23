/*
 * (c) the authors Licensed under the Apache License, Version 2.0.
 */

package org.roaringbitmap.longlong;

import static java.nio.ByteOrder.LITTLE_ENDIAN;

import org.roaringbitmap.Container;
import org.roaringbitmap.InvalidRoaringFormat;
import org.roaringbitmap.SerializedContainers;

import java.io.IOException;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * A cursor over the containers of a bitmap serialized in the portable 64-bit format, in increasing
 * (unsigned) order of their keys, to combine them with the containers of a Roaring64Bitmap.
 *
 * <p>The constructor checks the whole input: it accepts what
 * {@link Roaring64Bitmap#deserializePortable(ByteBuffer)} followed by
 * {@link Roaring64Bitmap#validate()} accepts, so that nothing after it can fail because of the
 * input. Like the deserializer, the cursor skips empty containers.
 */
final class SerializedBuckets {

  /** One bucket: the values with the same 32 most significant bits. */
  private static final class Bucket {
    final long high32;
    final SerializedContainers containers;

    Bucket(long high32, SerializedContainers containers) {
      this.high32 = high32;
      this.containers = containers;
    }
  }

  private final List<Bucket> buckets = new ArrayList<>();

  private final int serializedSize;

  // the current container: container number k of the current bucket
  private int nextBucket = 0;
  private Bucket bucket = null;
  private int k = 0;

  /**
   * Checks a serialized bitmap. The cursor is initially before the first container.
   *
   * @param buffer the serialized bitmap, from its position; left unchanged
   * @throws IOException if the bytes between the position and the limit do not start with a valid
   *     serialized bitmap
   */
  SerializedBuckets(ByteBuffer buffer) throws IOException {
    ByteBuffer in = buffer.slice().order(LITTLE_ENDIAN);
    try {
      long bucketCount = in.getLong();
      LongUtils.checkPortableBucketCount(bucketCount);
      long previousHigh32 = -1;
      SerializedContainers containers = null;
      for (long i = 0; i < bucketCount; i++) {
        long high32 = Integer.toUnsignedLong(in.getInt());
        LongUtils.checkPortableBucketKey(high32, previousHigh32);
        previousHigh32 = high32;

        containers = SerializedContainers.ofBucket(in, containers);
        in.position(in.position() + containers.serializedSize());
        if (containers.size() > 0) {
          buckets.add(new Bucket(high32, containers));
        }
      }
    } catch (BufferUnderflowException e) {
      throw LongUtils.truncatedPortableInput(e);
    } catch (InvalidRoaringFormat e) {
      throw e.toIOException();
    }
    serializedSize = in.position();
  }

  /** Returns the size in bytes of the serialized bitmap. */
  int serializedSize() {
    return serializedSize;
  }

  /**
   * Moves to the next container.
   *
   * @return false if there is none
   */
  boolean next() {
    do {
      ++k;
      while (bucket == null || k >= bucket.containers.size()) {
        if (nextBucket == buckets.size()) {
          return false;
        }
        bucket = buckets.get(nextBucket++);
        k = 0;
      }
    } while (bucket.containers.isEmpty(k));
    return true;
  }

  /** Returns the 48 most significant bits of the values of the container, followed by 16 zeros. */
  long getHigh() {
    return (bucket.high32 << 32) | ((long) bucket.containers.getKey(k) << 16);
  }

  /** Returns a copy of the container, which the caller owns. */
  Container getContainer() {
    return bucket.containers.getContainer(k);
  }

  /** Computes the union of c, which may be modified, with the container. */
  Container or(Container c) {
    return bucket.containers.or(c, k);
  }

  /** Computes the intersection of c, which may be modified, with the container. */
  Container and(Container c) {
    return bucket.containers.and(c, k);
  }

  /** Computes the difference between c, which may be modified, and the container. */
  Container andNot(Container c) {
    return bucket.containers.andNot(c, k);
  }

  /** Computes the symmetric difference between c, which may be modified, and the container. */
  Container xor(Container c) {
    return bucket.containers.xor(c, k);
  }
}
