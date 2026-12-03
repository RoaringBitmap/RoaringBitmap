package org.roaringbitmap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import java.util.Random;

/**
 * In-place unions and xors where the keys of the source interleave with those of the receiver, or
 * arrive in ascending order one part at a time. These take the single-pass bulk merge and the
 * galloping skip over receiver keys; the results must match the out-of-place operations, and the
 * inputs must not change.
 */
public class InPlaceMergeTest {

  private static final int KEYS = 600;

  /**
   * Part i holds the keys congruent to i modulo parts, as array, bitmap or run containers, plus
   * every 8th key, shared by all parts so that xors cancel some containers.
   */
  private static RoaringBitmap interleavedPart(int i, int parts) {
    RoaringBitmap r = new RoaringBitmap();
    for (int k = 0; k < KEYS; k++) {
      int base = k << 16;
      if (k % 8 == 0) {
        r.add(base + 1);
        if (i % 2 == 1) {
          r.add(base + 2 + i);
        }
      } else if (k % parts == i) {
        switch (k % 3) {
          case 0:
            r.add(base + i);
            break;
          case 1:
            r.add((long) base, (long) base + 5000);
            break;
          default:
            for (int v = 0; v < 65536; v += 3) {
              r.add(base + v);
            }
        }
      }
    }
    if (i % 2 == 0) {
      r.runOptimize();
    }
    return r;
  }

  @Test
  public void interleavedParts() {
    final int parts = 12;
    RoaringBitmap[] bitmaps = new RoaringBitmap[parts];
    RoaringBitmap[] copies = new RoaringBitmap[parts];
    for (int i = 0; i < parts; i++) {
      bitmaps[i] = interleavedPart(i, parts);
      copies[i] = bitmaps[i].clone();
    }
    RoaringBitmap wantOr = bitmaps[0].clone();
    RoaringBitmap wantXor = bitmaps[0].clone();
    for (int i = 1; i < parts; i++) {
      wantOr = RoaringBitmap.or(wantOr, bitmaps[i]);
      wantXor = RoaringBitmap.xor(wantXor, bitmaps[i]);
    }

    RoaringBitmap or = bitmaps[0].clone();
    RoaringBitmap lazyor = bitmaps[0].clone();
    RoaringBitmap naivelazyor = bitmaps[0].clone();
    RoaringBitmap xor = bitmaps[0].clone();
    for (int i = 1; i < parts; i++) {
      or.or(bitmaps[i]);
      lazyor.lazyor(bitmaps[i]);
      naivelazyor.naivelazyor(bitmaps[i]);
      xor.xor(bitmaps[i]);
    }
    lazyor.repairAfterLazy();
    naivelazyor.repairAfterLazy();

    RoaringBitmap[] unions = {
      or,
      lazyor,
      naivelazyor,
      FastAggregation.priorityqueue_or(bitmaps),
      FastAggregation.naive_or(bitmaps)
    };
    for (RoaringBitmap u : unions) {
      assertEquals(wantOr, u);
      assertEquals(wantOr.getCardinality(), u.getCardinality());
      assertTrue(u.validate());
    }
    assertEquals(wantXor, xor);
    assertTrue(xor.validate());

    // modifying the results must not modify the inputs
    for (RoaringBitmap u : unions) {
      for (int k = 0; k < KEYS; k++) {
        u.add((k << 16) + 65535);
      }
    }
    for (int k = 0; k < KEYS; k++) {
      xor.add((k << 16) + 65535);
    }
    for (int i = 0; i < parts; i++) {
      assertEquals(copies[i], bitmaps[i]);
    }
  }

  @Test
  public void ascendingParts() {
    Random random = new Random(1);
    RoaringBitmap or = new RoaringBitmap();
    RoaringBitmap lazyor = new RoaringBitmap();
    RoaringBitmap naivelazyor = new RoaringBitmap();
    RoaringBitmap xor = new RoaringBitmap();
    RoaringBitmap wantOr = new RoaringBitmap();
    RoaringBitmap wantXor = new RoaringBitmap();
    int key = 0;
    for (int i = 0; i < 3000; i++) {
      // mostly ascending, sometimes repeating the last key or going back
      int choice = random.nextInt(10);
      if (choice == 0) {
        key = random.nextInt(key + 1);
      } else if (choice != 1) {
        key += 1 + random.nextInt(20);
      }
      int value = (key << 16) | random.nextInt(1 << 16);
      RoaringBitmap part = RoaringBitmap.bitmapOf(value);
      or.or(part);
      lazyor.lazyor(part);
      naivelazyor.naivelazyor(part);
      xor.xor(part);
      wantOr.add(value);
      wantXor.flip((long) value, (long) value + 1);
    }
    lazyor.repairAfterLazy();
    naivelazyor.repairAfterLazy();
    assertEquals(wantOr, or);
    assertEquals(wantOr, lazyor);
    assertEquals(wantOr, naivelazyor);
    assertEquals(wantXor, xor);
    assertTrue(or.validate());
    assertTrue(lazyor.validate());
    assertTrue(naivelazyor.validate());
    assertTrue(xor.validate());
  }
}
