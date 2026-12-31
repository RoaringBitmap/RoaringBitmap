/*
 * (c) the authors Licensed under the Apache License, Version 2.0.
 */

package org.roaringbitmap;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import java.util.Arrays;

public class TestEmptyContainerAnd {

  @Test
  public void lazyAndEmptyArrayClearsWordZero() {
    long[] words = new long[1024];
    Arrays.fill(words, -1L);
    Container result =
        new BitmapContainer(words, -1).iand(new ArrayContainer()).repairAfterLazy();
    assertEquals(0, result.getCardinality());
    assertFalse(result.contains((char) 0));
  }

  @Test
  public void inPlaceRunRemovesNothingWhenEmpty() {
    ArrayContainer values = new ArrayContainer();
    values.add((char) 0);
    values.add((char) 1);
    values.add((char) 2);

    Container kept = values.clone().iandNot(new RunContainer());
    assertEquals(3, kept.getCardinality());
    assertTrue(kept.contains((char) 0));
    assertTrue(kept.contains((char) 1));
    assertTrue(kept.contains((char) 2));

    Container dropped = values.iand(new RunContainer());
    assertEquals(0, dropped.getCardinality());
  }
}
