/*
 * (c) the authors Licensed under the Apache License, Version 2.0.
 */

package org.roaringbitmap.buffer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.LongBuffer;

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
}
