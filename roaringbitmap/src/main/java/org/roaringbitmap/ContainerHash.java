/*
 * (c) the authors Licensed under the Apache License, Version 2.0.
 */

package org.roaringbitmap;

import java.nio.CharBuffer;
import java.nio.LongBuffer;

/**
 * Hash functions shared by the containers and the bitmaps. This class is public only because the
 * buffer and longlong packages need it: it is not meant for users, and the hash values may change
 * from one version to the next.
 *
 * <p>A container is hashed as the set of its values, whatever its encoding. We view the set as a
 * bitset made of 2048 words of 32 bits, w_0, w_1, ..., and compute the multilinear function
 * K_0 * w_0 + K_1 * w_1 + ... modulo 2^64, of which we keep the 32 most significant bits. The K_i
 * are fixed pseudo-random 64-bit integers. Had they been picked uniformly at random, any two
 * distinct sets would collide with probability 2^-32 (see Lemire and Kaser, Strongly universal
 * string hashing is fast, Computer Journal 57 (11), 2014).
 *
 * <p>Because the function is linear, each encoding can be hashed directly:
 * <ul>
 * <li>a value v contributes K_{v / 32} * 2^{v mod 32}, which is a shift;</li>
 * <li>a 64-bit word of a bitmap container contributes two products;</li>
 * <li>a run contributes the difference between two prefix sums.</li>
 * </ul>
 */
public final class ContainerHash {

  private static final int WORDS = 1 << 11;

  // The last entry is never multiplied by a nonzero value: it spares us a branch in hashBelow.
  private static final long[] KEYS = new long[WORDS + 1];

  // FULL_WORDS[i] is the sum of KEYS[k] * 0xFFFFFFFF for k < i
  private static final long[] FULL_WORDS = new long[WORDS + 1];

  static {
    // Each key is derived from the previous one. Do not use a plain SplitMix64 generator, which is
    // mix(c), mix(2 * c), mix(3 * c), ...: mix(2 * x) is too often 2 * mix(x), and a key that is
    // twice another key makes distinct values collide since a value is hashed as a shifted key.
    long key = 0;
    for (int i = 0; i < WORDS; i++) {
      key = mix(key + 0x9E3779B97F4A7C15L);
      KEYS[i] = key;
      FULL_WORDS[i + 1] = FULL_WORDS[i] + KEYS[i] * 0xFFFFFFFFL;
    }
  }

  private ContainerHash() {}

  /**
   * Hashes the values of an array container.
   *
   * @param values distinct values
   * @param cardinality number of values
   * @return the hash code of the set of values
   */
  public static int hashArray(char[] values, int cardinality) {
    long sum = 0;
    for (int k = 0; k < cardinality; ++k) {
      sum += hashValue(values[k]);
    }
    return finish(sum);
  }

  /**
   * Hashes the values of an array container.
   *
   * @param values distinct values
   * @param cardinality number of values
   * @return the hash code of the set of values
   */
  public static int hashArray(CharBuffer values, int cardinality) {
    long sum = 0;
    for (int k = 0; k < cardinality; ++k) {
      sum += hashValue(values.get(k));
    }
    return finish(sum);
  }

  /**
   * Hashes the values of a bitmap container.
   *
   * @param bitmap the words of the bitset. Only the first 1024 are read, and a shorter array is
   *     padded with zeros.
   * @return the hash code of the set of values
   */
  public static int hashBitmap(long[] bitmap) {
    long sum = 0;
    int limit = Math.min(bitmap.length, WORDS / 2);
    for (int k = 0; k < limit; ++k) {
      sum += hashWord(k, bitmap[k]);
    }
    return finish(sum);
  }

  /**
   * Hashes the values of a bitmap container.
   *
   * @param bitmap the words of the bitset. Only the first 1024 are read, and a shorter buffer is
   *     padded with zeros.
   * @return the hash code of the set of values
   */
  public static int hashBitmap(LongBuffer bitmap) {
    long sum = 0;
    int limit = Math.min(bitmap.limit(), WORDS / 2);
    for (int k = 0; k < limit; ++k) {
      sum += hashWord(k, bitmap.get(k));
    }
    return finish(sum);
  }

  /**
   * Hashes the values of a run container.
   *
   * @param valuesLengths disjoint runs, as interleaved starting values and lengths (minus one)
   * @param runs number of runs
   * @return the hash code of the set of values
   */
  public static int hashRuns(char[] valuesLengths, int runs) {
    long sum = 0;
    for (int k = 0; k < runs; ++k) {
      sum += hashRun(valuesLengths[2 * k], valuesLengths[2 * k + 1]);
    }
    return finish(sum);
  }

  /**
   * Hashes the values of a run container.
   *
   * @param valuesLengths disjoint runs, as interleaved starting values and lengths (minus one)
   * @param runs number of runs
   * @return the hash code of the set of values
   */
  public static int hashRuns(CharBuffer valuesLengths, int runs) {
    long sum = 0;
    for (int k = 0; k < runs; ++k) {
      sum += hashRun(valuesLengths.get(2 * k), valuesLengths.get(2 * k + 1));
    }
    return finish(sum);
  }

  /**
   * Hashes a key together with the hash code of what it maps to. Bitmaps combine the results over
   * their keys.
   *
   * @param key the key (high bits) of a container or of a 32-bit bitmap
   * @param hash the hash code of the container or of the 32-bit bitmap
   * @return a hash code for the pair
   */
  public static int hashEntry(long key, int hash) {
    return (int) mix(key * 0x9E3779B97F4A7C15L + hash);
  }

  private static long hashValue(char value) {
    return KEYS[value >>> 5] << (value & 31);
  }

  private static long hashWord(int index, long word) {
    return KEYS[2 * index] * (word & 0xFFFFFFFFL) + KEYS[2 * index + 1] * (word >>> 32);
  }

  private static long hashRun(char start, char length) {
    return hashBelow(start + length + 1) - hashBelow(start);
  }

  // the sum of hashValue over all the values smaller than end, which is at most 65536
  private static long hashBelow(int end) {
    return FULL_WORDS[end >>> 5] + KEYS[end >>> 5] * ((1L << (end & 31)) - 1);
  }

  private static int finish(long sum) {
    return (int) (sum >>> 32);
  }

  // the finalizer of SplitMix64
  private static long mix(long x) {
    x = (x ^ (x >>> 30)) * 0xBF58476D1CE4E5B9L;
    x = (x ^ (x >>> 27)) * 0x94D049BB133111EBL;
    return x ^ (x >>> 31);
  }
}
