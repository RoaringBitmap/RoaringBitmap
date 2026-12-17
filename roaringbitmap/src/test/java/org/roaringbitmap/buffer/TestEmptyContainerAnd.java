/*
 * (c) the authors Licensed under the Apache License, Version 2.0.
 */

package org.roaringbitmap.buffer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.LongBuffer;
import java.util.Arrays;

public class TestEmptyContainerAnd {

  @Test
  public void lazyAndEmptyArrayClearsWordZero() {
    LongBuffer words = LongBuffer.allocate(1024);
    for (int i = 0; i < words.limit(); i++) {
      words.put(i, -1L);
    }
    MappeableContainer result =
        new MappeableBitmapContainer(words, -1)
            .iand(new MappeableArrayContainer())
            .repairAfterLazy();
    assertEquals(0, result.getCardinality());
    assertFalse(result.contains((char) 0));

    LongBuffer direct = ByteBuffer.allocateDirect(1024 * Long.BYTES).asLongBuffer();
    for (int i = 0; i < direct.limit(); i++) {
      direct.put(i, -1L);
    }
    new MappeableBitmapContainer(direct, -1).iand(new MappeableArrayContainer());
    for (int i = 0; i < direct.limit(); i++) {
      assertEquals(0L, direct.get(i));
    }
  }

  @Test
  public void inPlaceRunRemovesNothingWhenEmpty() {
    MappeableArrayContainer values = new MappeableArrayContainer();
    values.add((char) 0);
    values.add((char) 1);
    values.add((char) 2);

    MappeableContainer kept = values.clone().iandNot(new MappeableRunContainer());
    assertEquals(3, kept.getCardinality());
    assertTrue(kept.contains((char) 0));
    assertTrue(kept.contains((char) 1));
    assertTrue(kept.contains((char) 2));

    MappeableContainer dropped = values.iand(new MappeableRunContainer());
    assertEquals(0, dropped.getCardinality());
  }

  @Test
  public void emptyIntersectionLeavesWordsPastTheLimit() {
    long[] backing = new long[2048];
    Arrays.fill(backing, -1L);
    LongBuffer view = LongBuffer.wrap(backing);
    view.limit(1024);
    new MappeableBitmapContainer(view, -1).iand(new MappeableArrayContainer());
    for (int i = 0; i < 1024; i++) {
      assertEquals(0L, backing[i]);
    }
    for (int i = 1024; i < backing.length; i++) {
      assertEquals(-1L, backing[i]);
    }
  }

  @Test
  public void emptyIntersectionOnAZeroLimitHeapBufferClearsNothing() {
    long[] backing = new long[] {-1L, -1L};
    LongBuffer view = LongBuffer.wrap(backing);
    view.limit(0);
    int cardinality = BufferUtil.intersectArrayIntoBitmap(view, CharBuffer.allocate(0), 0);
    assertEquals(0, cardinality);
    assertEquals(-1L, backing[0]);
    assertEquals(-1L, backing[1]);
  }

  @Test
  public void emptyIntersectionOnASliceClearsOnlyTheSlice() {
    long[] backing = new long[2048];
    Arrays.fill(backing, -1L);
    LongBuffer whole = LongBuffer.wrap(backing);
    whole.position(1024);
    whole.limit(2048);
    LongBuffer slice = whole.slice();
    new MappeableBitmapContainer(slice, -1).iand(new MappeableArrayContainer());
    for (int i = 0; i < 1024; i++) {
      assertEquals(-1L, backing[i]);
    }
    for (int i = 1024; i < backing.length; i++) {
      assertEquals(0L, backing[i]);
    }
  }
}
