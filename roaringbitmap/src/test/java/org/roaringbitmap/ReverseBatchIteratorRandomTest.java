package org.roaringbitmap;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.roaringbitmap.buffer.ImmutableRoaringBitmap;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Random;

/**
 * Compares reverse batch iterators against a sorted array, with random batch sizes, random
 * advanceIfNeeded targets and clones taken mid-stream.
 */
public class ReverseBatchIteratorRandomTest {

  private static RoaringBitmap randomBitmap(Random r) {
    RoaringBitmap b = new RoaringBitmap();
    int containers = r.nextInt(6);
    for (int c = 0; c < containers; c++) {
      int high;
      switch (r.nextInt(4)) {
        case 0:
          high = 0;
          break;
        case 1:
          high = 0xFFFF;
          break;
        case 2:
          high = 0x7FFF + r.nextInt(3);
          break;
        default:
          high = r.nextInt(1 << 16);
      }
      long base = Integer.toUnsignedLong(high << 16);
      switch (r.nextInt(4)) {
        case 0:
          for (int i = 0, n = 1 + r.nextInt(50); i < n; i++) {
            b.add((int) (base + r.nextInt(1 << 16)));
          }
          break;
        case 1:
          for (int i = 0; i < 10000; i++) {
            b.add((int) (base + r.nextInt(1 << 16)));
          }
          break;
        case 2:
          for (int i = 0, n = 1 + r.nextInt(20); i < n; i++) {
            int start = r.nextInt(1 << 16);
            int end = Math.min(1 << 16, start + 1 + r.nextInt(3000));
            b.add(base + start, base + end);
          }
          break;
        default:
          b.add(base, base + (1 << 16));
          if (r.nextBoolean()) {
            b.remove((int) (base + r.nextInt(1 << 16)));
          }
      }
    }
    if (r.nextBoolean()) {
      b.runOptimize();
    }
    return b;
  }

  private static long[] descending(RoaringBitmap b) {
    long[] values = b.stream().mapToLong(Integer::toUnsignedLong).sorted().toArray();
    long[] reversed = new long[values.length];
    for (int i = 0; i < values.length; i++) {
      reversed[i] = values[values.length - 1 - i];
    }
    return reversed;
  }

  private static void check(BatchIterator it, long[] expected, Random r, String label) {
    int index = 0;
    BatchIterator saved = null;
    int savedIndex = -1;
    for (int step = 0; step < 2000; step++) {
      int op = r.nextInt(5);
      if (op == 0) {
        int target =
            expected.length > 0 && r.nextInt(3) > 0
                ? (int) (expected[r.nextInt(expected.length)] + r.nextInt(5) - 2)
                : r.nextInt();
        it.advanceIfNeeded(target);
        while (index < expected.length && expected[index] > Integer.toUnsignedLong(target)) {
          index++;
        }
      } else if (op == 1 && saved == null) {
        saved = it.clone();
        savedIndex = index;
      } else {
        int[] buffer = new int[1 + r.nextInt(r.nextBoolean() ? 8 : 3000)];
        assertEquals(index < expected.length, it.hasNext(), label);
        int n = it.nextBatch(buffer);
        assertEquals(Math.min(buffer.length, expected.length - index), n, label);
        for (int i = 0; i < n; i++) {
          assertEquals(expected[index + i], Integer.toUnsignedLong(buffer[i]), label);
        }
        index += n;
        if (n == 0) {
          break;
        }
      }
    }
    if (saved != null) {
      int[] buffer = new int[257];
      int n;
      while ((n = saved.nextBatch(buffer)) > 0) {
        for (int i = 0; i < n; i++) {
          assertEquals(expected[savedIndex + i], Integer.toUnsignedLong(buffer[i]), label);
        }
        savedIndex += n;
      }
      assertEquals(expected.length, savedIndex, label);
    }
  }

  @Test
  public void matchesSortedArray() {
    Random r = new Random(1234);
    for (int t = 0; t < 500; t++) {
      RoaringBitmap b = randomBitmap(r);
      long[] expected = descending(b);
      ByteBuffer bytes = ByteBuffer.allocateDirect(b.serializedSizeInBytes());
      b.serialize(bytes);
      bytes.flip();
      BatchIterator[] iterators = {
        b.getReverseBatchIterator(),
        b.toMutableRoaringBitmap().getReverseBatchIterator(),
        new ImmutableRoaringBitmap(bytes).getReverseBatchIterator(),
        new PeekableIntIteratorBatchIterator(b.getReverseIntIterator())
      };
      for (int k = 0; k < iterators.length; k++) {
        check(iterators[k], expected, new Random(t), "bitmap " + t + ", iterator " + k);
      }
    }
  }
}
