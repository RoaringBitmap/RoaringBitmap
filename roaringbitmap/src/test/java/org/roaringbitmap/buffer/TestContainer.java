/*
 * (c) the authors Licensed under the Apache License, Version 2.0.
 */

package org.roaringbitmap.buffer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.roaringbitmap.CharIterator;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import java.nio.CharBuffer;
import java.nio.LongBuffer;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Random;
import java.util.Set;
import java.util.stream.IntStream;

/**
 * Various tests on Container and its subclasses, ArrayContainer, RunContainer and BitmapContainer
 */
@SuppressWarnings({"static-method"})
@Execution(ExecutionMode.CONCURRENT)
public class TestContainer {

  @Test
  public void testNames() {
    assertEquals(
        new MappeableBitmapContainer().getContainerName(), MappeableContainer.ContainerNames[0]);
    assertEquals(
        new MappeableArrayContainer().getContainerName(), MappeableContainer.ContainerNames[1]);
    assertEquals(
        new MappeableRunContainer().getContainerName(), MappeableContainer.ContainerNames[2]);
  }

  public static boolean checkContent(MappeableContainer c, char[] s) {
    CharIterator si = c.getCharIterator();
    int ctr = 0;
    boolean fail = false;
    while (si.hasNext()) {
      if (ctr == s.length) {
        fail = true;
        break;
      }
      if (si.next() != s[ctr]) {
        fail = true;
        break;
      }
      ++ctr;
    }
    if (ctr != s.length) {
      fail = true;
    }
    if (fail) {
      System.out.print("fail, found ");
      si = c.getCharIterator();
      while (si.hasNext()) {
        System.out.print(" " + si.next());
      }
      System.out.print("\n expected ");
      for (final char s1 : s) {
        System.out.print(" " + s1);
      }
      System.out.println();
    }
    return !fail;
  }

  public static MappeableContainer makeContainer(char[] ss) {
    MappeableContainer c = new MappeableArrayContainer();
    for (final char s : ss) {
      c = c.add(s);
    }
    return c;
  }

  @Test
  public void inotTest1() {
    // Array container, range is complete
    final char[] content = {1, 3, 5, 7, 9};
    MappeableContainer c = makeContainer(content);
    c = c.inot(0, 65536);
    final char[] s = new char[65536 - content.length];
    int pos = 0;
    for (int i = 0; i < 65536; ++i) {
      if (Arrays.binarySearch(content, (char) i) < 0) {
        s[pos++] = (char) i;
      }
    }
    assertTrue(checkContent(c, s));
  }

  @Test
  public void inotTest10() {
    System.out.println("inotTest10");
    // Array container, inverting a range past any set bit
    final char[] content = new char[3];
    content[0] = 0;
    content[1] = 2;
    content[2] = 4;
    final MappeableContainer c = makeContainer(content);
    final MappeableContainer c1 = c.inot(65190, 65201);
    assertTrue(c1 instanceof MappeableArrayContainer);
    assertEquals(14, c1.getCardinality());
    assertTrue(
        checkContent(
            c1,
            new char[] {
              0,
              2,
              4,
              (char) 65190,
              (char) 65191,
              (char) 65192,
              (char) 65193,
              (char) 65194,
              (char) 65195,
              (char) 65196,
              (char) 65197,
              (char) 65198,
              (char) 65199,
              (char) 65200
            }));
  }

  @Test
  public void inotTest10A() {
    System.out.println("inotTest10A");
    // Run container, inverting a range past any set bit
    final char[] content = new char[] {1, 2, 3, 4, 5};
    MappeableContainer c = makeContainer(content);
    c = c.runOptimize();
    assertTrue(c instanceof MappeableRunContainer);
    final MappeableContainer c1 = c.inot(65190, 65201);
    assertTrue(c1 instanceof MappeableRunContainer);
    assertEquals(16, c1.getCardinality());
    assertTrue(
        checkContent(
            c1,
            new char[] {
              1,
              2,
              3,
              4,
              5,
              (char) 65190,
              (char) 65191,
              (char) 65192,
              (char) 65193,
              (char) 65194,
              (char) 65195,
              (char) 65196,
              (char) 65197,
              (char) 65198,
              (char) 65199,
              (char) 65200
            }));
  }

  @Test
  public void inotTest1A() {
    // Run container, range is complete
    final char[] content = {1, 2, 3, 55, 56, 57};
    MappeableContainer c = makeContainer(content);
    c = c.runOptimize();
    c = c.inot(0, 65536);
    final char[] s = new char[65536 - content.length];
    int pos = 0;
    for (int i = 0; i < 65536; ++i) {
      if (Arrays.binarySearch(content, (char) i) < 0) {
        s[pos++] = (char) i;
      }
    }
    assertTrue(checkContent(c, s));
  }

  @Test
  public void inotTest2() {
    // Array and then Bitmap container, range is complete
    final char[] content = {1, 3, 5, 7, 9};
    MappeableContainer c = makeContainer(content);
    c = c.inot(0, 65535);
    c = c.inot(0, 65535);
    assertTrue(checkContent(c, content));
  }

  @Test
  public void inotTest2A() {
    // Run, range is complete
    final char[] content = {1, 2, 3, 8, 9, 10, 11, 12, 13, 14};
    MappeableContainer c = makeContainer(content);
    c = c.runOptimize();
    assertTrue(c instanceof MappeableRunContainer);
    c = c.inot(0, 65535);
    c = c.inot(0, 65535);
    assertTrue(c instanceof MappeableRunContainer);
    assertTrue(checkContent(c, content));
  }

  @Test
  public void inotTest3() {
    // Bitmap to bitmap, full range

    MappeableContainer c = new MappeableArrayContainer();
    for (int i = 0; i < 65536; i += 2) {
      c = c.add((char) i);
    }

    c = c.inot(0, 65536);
    assertTrue(c.contains((char) 3) && !c.contains((char) 4));
    assertEquals(32768, c.getCardinality());
    c = c.inot(0, 65536);
    for (int i = 0; i < 65536; i += 2) {
      assertTrue(c.contains((char) i) && !c.contains((char) (i + 1)));
    }
  }

  @Test
  public void inotTest4() {
    // Array container, range is partial, result stays array
    final char[] content = {1, 3, 5, 7, 9};
    MappeableContainer c = makeContainer(content);
    c = c.inot(4, 1000);
    assertTrue(c instanceof MappeableArrayContainer);
    assertEquals(999 - 4 + 1 - 3 + 2, c.getCardinality());
    c = c.inot(4, 1000); // back
    assertTrue(checkContent(c, content));
  }

  @Test
  public void inotTest4A() {
    // Run container, range is partial,
    final char[] content = {1, 2, 3, 5, 6, 7, 8};
    MappeableContainer c = makeContainer(content);
    c = c.runOptimize();
    c = c.inot(4, 1000);
    assertTrue(c instanceof MappeableRunContainer);
    assertEquals(995, c.getCardinality());
    c = c.inot(4, 1000); // back
    assertTrue(checkContent(c, content));
  }

  @Test
  public void inotTest5() {
    System.out.println("inotTest5");
    // Bitmap container, range is partial, result stays bitmap
    final char[] content = new char[32768 - 5];
    content[0] = 0;
    content[1] = 2;
    content[2] = 4;
    content[3] = 6;
    content[4] = 8;
    for (int i = 10; i <= 32767; ++i) {
      content[i - 10 + 5] = (char) i;
    }
    MappeableContainer c = makeContainer(content);
    c = c.inot(4, 1000);
    assertTrue(c instanceof MappeableBitmapContainer);
    assertEquals(31773, c.getCardinality());
    c = c.inot(4, 1000); // back, as a bitmap
    assertTrue(c instanceof MappeableBitmapContainer);
    assertTrue(checkContent(c, content));
  }

  @Test
  public void inotTest5A() {
    System.out.println("inotTest5A");
    // Run container, range is partial, result stays run (repeats 4A somewhat)
    final char[] content = new char[32768 - 5];
    content[0] = 0;
    content[1] = 2;
    content[2] = 4;
    content[3] = 6;
    content[4] = 8;
    for (int i = 10; i <= 32767; ++i) {
      content[i - 10 + 5] = (char) i;
    }
    MappeableContainer c = makeContainer(content);
    c = c.runOptimize();
    c = c.inot(4, 1000);
    assertTrue(c instanceof MappeableRunContainer);
    assertEquals(31773, c.getCardinality());
    c = c.inot(4, 1000); // back, as a bitmap
    assertTrue(c instanceof MappeableRunContainer);
    assertTrue(checkContent(c, content));
  }

  @Test
  public void inotTest6() {
    System.out.println("inotTest6");
    // Bitmap container, range is partial and in one word, result
    // stays bitmap
    final char[] content = new char[32768 - 5];
    content[0] = 0;
    content[1] = 2;
    content[2] = 4;
    content[3] = 6;
    content[4] = 8;
    for (int i = 10; i <= 32767; ++i) {
      content[i - 10 + 5] = (char) i;
    }
    MappeableContainer c = makeContainer(content);
    c = c.inot(4, 9);
    assertTrue(c instanceof MappeableBitmapContainer);
    assertEquals(32762, c.getCardinality());
    c = c.inot(4, 9); // back, as a bitmap
    assertTrue(c instanceof MappeableBitmapContainer);
    assertTrue(checkContent(c, content));
  }

  @Test
  public void inotTest7() {
    System.out.println("inotTest7");
    // Bitmap container, range is partial, result flips to array
    final char[] content = new char[32768 - 5];
    content[0] = 0;
    content[1] = 2;
    content[2] = 4;
    content[3] = 6;
    content[4] = 8;
    for (int i = 10; i <= 32767; ++i) {
      content[i - 10 + 5] = (char) i;
    }
    MappeableContainer c = makeContainer(content);
    c = c.inot(5, 31001);
    if (c.getCardinality() <= MappeableArrayContainer.DEFAULT_MAX_SIZE) {
      assertTrue(c instanceof MappeableArrayContainer);
    } else {
      assertTrue(c instanceof MappeableBitmapContainer);
    }
    assertEquals(1773, c.getCardinality());
    c = c.inot(5, 31001); // back, as a bitmap
    if (c.getCardinality() <= MappeableArrayContainer.DEFAULT_MAX_SIZE) {
      assertTrue(c instanceof MappeableArrayContainer);
    } else {
      assertTrue(c instanceof MappeableBitmapContainer);
    }
    assertTrue(checkContent(c, content));
  }

  // case requiring contraction of ArrayContainer.
  @Test
  public void inotTest8() {
    System.out.println("inotTest8");
    // Array container
    final char[] content = new char[21];
    for (int i = 0; i < 18; ++i) {
      content[i] = (char) i;
    }
    content[18] = 21;
    content[19] = 22;
    content[20] = 23;

    MappeableContainer c = makeContainer(content);
    c = c.inot(5, 22);
    assertTrue(c instanceof MappeableArrayContainer);

    assertEquals(10, c.getCardinality());
    c = c.inot(5, 22); // back, as a bitmap
    assertTrue(c instanceof MappeableArrayContainer);
    assertTrue(checkContent(c, content));
  }

  // mostly same tests, except for not. (check original unaffected)
  @Test
  public void notTest1() {
    // Array container, range is complete
    final char[] content = {1, 3, 5, 7, 9};
    final MappeableContainer c = makeContainer(content);
    final MappeableContainer c1 = c.not(0, 65536);
    final char[] s = new char[65536 - content.length];
    int pos = 0;
    for (int i = 0; i < 65536; ++i) {
      if (Arrays.binarySearch(content, (char) i) < 0) {
        s[pos++] = (char) i;
      }
    }
    assertTrue(checkContent(c1, s));
    assertTrue(checkContent(c, content));
  }

  @Test
  public void notTest10() {
    System.out.println("notTest10");
    // Array container, inverting a range past any set bit
    // attempting to recreate a bug (but bug required extra space
    // in the array with just the right junk in it.
    final char[] content = new char[40];
    for (int i = 244; i <= 283; ++i) {
      content[i - 244] = (char) i;
    }
    final MappeableContainer c = makeContainer(content);
    final MappeableContainer c1 = c.not(51413, 51471);
    assertTrue(c1 instanceof MappeableArrayContainer);
    assertEquals(40 + 58, c1.getCardinality());
    final char[] rightAns = new char[98];
    for (int i = 244; i <= 283; ++i) {
      rightAns[i - 244] = (char) i;
    }
    for (int i = 51413; i <= 51470; ++i) {
      rightAns[i - 51413 + 40] = (char) i;
    }

    assertTrue(checkContent(c1, rightAns));
  }

  @Test
  public void notTest11() {
    System.out.println("notTest11");
    // Array container, inverting a range before any set bit
    // attempting to recreate a bug (but required extra space
    // in the array with the right junk in it.
    final char[] content = new char[40];
    for (int i = 244; i <= 283; ++i) {
      content[i - 244] = (char) i;
    }
    final MappeableContainer c = makeContainer(content);
    final MappeableContainer c1 = c.not(1, 59);
    assertTrue(c1 instanceof MappeableArrayContainer);
    assertEquals(40 + 58, c1.getCardinality());
    final char[] rightAns = new char[98];
    for (int i = 1; i <= 58; ++i) {
      rightAns[i - 1] = (char) i;
    }
    for (int i = 244; i <= 283; ++i) {
      rightAns[i - 244 + 58] = (char) i;
    }

    assertTrue(checkContent(c1, rightAns));
  }

  @Test
  public void notTest1A() {
    // Run container, range is complete
    final char[] content = {1, 2, 3, 6, 7, 8};
    MappeableContainer c = makeContainer(content);
    c = c.runOptimize();
    final MappeableContainer c1 = c.not(0, 65536);
    final char[] s = new char[65536 - content.length];
    int pos = 0;
    for (int i = 0; i < 65536; ++i) {
      if (Arrays.binarySearch(content, (char) i) < 0) {
        s[pos++] = (char) i;
      }
    }
    assertTrue(checkContent(c1, s));
    assertTrue(checkContent(c, content));
  }

  @Test
  public void notTest2() {
    // Array and then Bitmap container, range is complete
    final char[] content = {1, 3, 5, 7, 9};
    final MappeableContainer c = makeContainer(content);
    final MappeableContainer c1 = c.not(0, 65535);
    final MappeableContainer c2 = c1.not(0, 65535);
    assertTrue(checkContent(c2, content));
  }

  @Test
  public void notTest2A() {
    // complete range
    final char[] content = {2, 3, 4, 7, 8};
    MappeableContainer c = makeContainer(content);
    c = c.runOptimize();
    final MappeableContainer c1 = c.not(0, 65535);
    final MappeableContainer c2 = c1.not(0, 65535);
    assertTrue(checkContent(c2, content));
  }

  @Test
  public void notTest3() {
    // Bitmap to bitmap, full range

    MappeableContainer c = new MappeableArrayContainer();
    for (int i = 0; i < 65536; i += 2) {
      c = c.add((char) i);
    }

    final MappeableContainer c1 = c.not(0, 65536);
    assertTrue(c1.contains((char) 3) && !c1.contains((char) 4));
    assertEquals(32768, c1.getCardinality());
    final MappeableContainer c2 = c1.not(0, 65536);
    for (int i = 0; i < 65536; i += 2) {
      assertTrue(c2.contains((char) i) && !c2.contains((char) (i + 1)));
    }
  }

  @Test
  public void notTest4() {
    System.out.println("notTest4");
    // Array container, range is partial, result stays array
    final char[] content = {1, 3, 5, 7, 9};
    final MappeableContainer c = makeContainer(content);
    final MappeableContainer c1 = c.not(4, 1000);
    assertTrue(c1 instanceof MappeableArrayContainer);
    assertEquals(999 - 4 + 1 - 3 + 2, c1.getCardinality());
    final MappeableContainer c2 = c1.not(4, 1000); // back
    assertTrue(checkContent(c2, content));
  }

  @Test
  public void notTest4A() {
    System.out.println("notTest4A");
    // Runcontainer version
    final char[] content = {1, 2, 3, 5, 6, 7, 8};
    MappeableContainer c = makeContainer(content);
    c = c.runOptimize();
    final MappeableContainer c1 = c.not(4, 1000);
    assertTrue(c1 instanceof MappeableRunContainer);
    assertEquals(995, c1.getCardinality());
    final MappeableContainer c2 = c1.not(4, 1000); // back
    assertTrue(checkContent(c2, content));
  }

  @Test
  public void notTest5() {
    System.out.println("notTest5");
    // Bitmap container, range is partial, result stays bitmap
    final char[] content = new char[32768 - 5];
    content[0] = 0;
    content[1] = 2;
    content[2] = 4;
    content[3] = 6;
    content[4] = 8;
    for (int i = 10; i <= 32767; ++i) {
      content[i - 10 + 5] = (char) i;
    }
    final MappeableContainer c = makeContainer(content);
    final MappeableContainer c1 = c.not(4, 1000);
    assertTrue(c1 instanceof MappeableBitmapContainer);
    assertEquals(31773, c1.getCardinality());
    final MappeableContainer c2 = c1.not(4, 1000); // back, as a bitmap
    assertTrue(c2 instanceof MappeableBitmapContainer);
    assertTrue(checkContent(c2, content));
  }

  @Test
  public void notTest6() {
    System.out.println("notTest6");
    // Bitmap container, range is partial and in one word, result
    // stays bitmap
    final char[] content = new char[32768 - 5];
    content[0] = 0;
    content[1] = 2;
    content[2] = 4;
    content[3] = 6;
    content[4] = 8;
    for (int i = 10; i <= 32767; ++i) {
      content[i - 10 + 5] = (char) i;
    }
    final MappeableContainer c = makeContainer(content);
    final MappeableContainer c1 = c.not(4, 9);
    assertTrue(c1 instanceof MappeableBitmapContainer);
    assertEquals(32762, c1.getCardinality());
    final MappeableContainer c2 = c1.not(4, 9); // back, as a bitmap
    assertTrue(c2 instanceof MappeableBitmapContainer);
    assertTrue(checkContent(c2, content));
  }

  @Test
  public void notTest7() {
    System.out.println("notTest7");
    // Bitmap container, range is partial, result flips to array
    final char[] content = new char[32768 - 5];
    content[0] = 0;
    content[1] = 2;
    content[2] = 4;
    content[3] = 6;
    content[4] = 8;
    for (int i = 10; i <= 32767; ++i) {
      content[i - 10 + 5] = (char) i;
    }
    final MappeableContainer c = makeContainer(content);
    final MappeableContainer c1 = c.not(5, 31001);
    if (c1.getCardinality() <= MappeableArrayContainer.DEFAULT_MAX_SIZE) {
      assertTrue(c1 instanceof MappeableArrayContainer);
    } else {
      assertTrue(c1 instanceof MappeableBitmapContainer);
    }
    assertEquals(1773, c1.getCardinality());
    final MappeableContainer c2 = c1.not(5, 31001); // back, as a bitmap
    if (c2.getCardinality() <= MappeableArrayContainer.DEFAULT_MAX_SIZE) {
      assertTrue(c2 instanceof MappeableArrayContainer);
    } else {
      assertTrue(c2 instanceof MappeableBitmapContainer);
    }
    assertTrue(checkContent(c2, content));
  }

  @Test
  public void notTest7A() {
    System.out.println("notTest7A");
    // Runcontainer version of notTest7
    final char[] content = new char[32768 - 5];
    content[0] = 0;
    content[1] = 2;
    content[2] = 4;
    content[3] = 6;
    content[4] = 8;
    for (int i = 10; i <= 32767; ++i) {
      content[i - 10 + 5] = (char) i;
    }
    MappeableContainer c = makeContainer(content);
    c = c.runOptimize();
    MappeableContainer c1 = c.not(5, 31001);
    assertTrue(c1 instanceof MappeableRunContainer);
    c1 = c1.runOptimize(); // should not change
    assertTrue(c1 instanceof MappeableRunContainer);
    assertEquals(1773, c1.getCardinality());
    final MappeableContainer c2 = c1.not(5, 31001); // back, as a bitmap
    assertTrue(c2 instanceof MappeableRunContainer);
    assertTrue(checkContent(c2, content));
  }

  @Test
  public void notTest8() {
    System.out.println("notTest8");
    // Bitmap container, range is partial on the lower end
    final char[] content = new char[32768 - 5];
    content[0] = 0;
    content[1] = 2;
    content[2] = 4;
    content[3] = 6;
    content[4] = 8;
    for (int i = 10; i <= 32767; ++i) {
      content[i - 10 + 5] = (char) i;
    }
    final MappeableContainer c = makeContainer(content);
    final MappeableContainer c1 = c.not(4, 65536);
    assertTrue(c1 instanceof MappeableBitmapContainer);
    assertEquals(32773, c1.getCardinality());
    final MappeableContainer c2 = c1.not(4, 65536); // back, as a bitmap
    assertTrue(c2 instanceof MappeableBitmapContainer);
    assertTrue(checkContent(c2, content));
  }

  @Test
  public void notTest9() {
    System.out.println("notTest9");
    // Bitmap container, range is partial on the upper end, not
    // single word
    final char[] content = new char[32768 - 5];
    content[0] = 0;
    content[1] = 2;
    content[2] = 4;
    content[3] = 6;
    content[4] = 8;
    for (int i = 10; i <= 32767; ++i) {
      content[i - 10 + 5] = (char) i;
    }
    final MappeableContainer c = makeContainer(content);
    final MappeableContainer c1 = c.not(0, 65201);
    assertTrue(c1 instanceof MappeableBitmapContainer);
    assertEquals(32438, c1.getCardinality());
    final MappeableContainer c2 = c1.not(0, 65201); // back, as a bitmap
    assertTrue(c2 instanceof MappeableBitmapContainer);
    assertTrue(checkContent(c2, content));
  }

  @Test
  public void numberOfRuns() {
    char[] positions = {3, 4, 5, 10, 11, 13, 15, 62, 63, 64, 65};
    MappeableContainer ac = new MappeableArrayContainer();
    MappeableContainer bc = new MappeableArrayContainer();
    MappeableContainer rc = new MappeableRunContainer();

    for (char position : positions) {
      ac.add(position);
      bc.add(position);
      rc.add(position);
    }

    assertEquals(rc.numberOfRuns(), ac.numberOfRuns());
    assertEquals(rc.numberOfRuns(), bc.numberOfRuns());
  }

  @Test
  public void rangeOfOnesTest1() {
    final MappeableContainer c = MappeableContainer.rangeOfOnes(4, 11); // sparse
    // assertTrue(c instanceof MappeableArrayContainer);
    assertEquals(10 - 4 + 1, c.getCardinality());
    assertTrue(checkContent(c, new char[] {4, 5, 6, 7, 8, 9, 10}));
  }

  @Test
  public void rangeOfOnesTest1A() {
    MappeableContainer c = MappeableContainer.rangeOfOnes(4, 11); // sparse
    c = c.runOptimize();
    assertTrue(c instanceof MappeableRunContainer);
    assertTrue(checkContent(c, new char[] {4, 5, 6, 7, 8, 9, 10}));
  }

  @Test
  public void rangeOfOnesTest2() {
    final MappeableContainer c = MappeableContainer.rangeOfOnes(1000, 35001); // dense
    // assertTrue(c instanceof MappeableBitmapContainer);
    assertEquals(35000 - 1000 + 1, c.getCardinality());
  }

  @Test
  public void rangeOfOnesTest2A() {
    final MappeableContainer c = MappeableContainer.rangeOfOnes(1000, 35001); // dense
    final char s[] = new char[35000 - 1000 + 1];
    for (int i = 1000; i <= 35000; ++i) {
      s[i - 1000] = (char) i;
    }
    assertTrue(checkContent(c, s));
  }

  @Test
  public void rangeOfOnesTest2AA() {
    MappeableContainer c = MappeableContainer.rangeOfOnes(1000, 35001); // dense
    c = c.runOptimize();
    final char s[] = new char[35000 - 1000 + 1];
    for (int i = 1000; i <= 35000; ++i) {
      s[i - 1000] = (char) i;
    }
    assertTrue(checkContent(c, s));
  }

  @Test
  public void rangeOfOnesTest3() {
    // bdry cases
    MappeableContainer.rangeOfOnes(1, MappeableArrayContainer.DEFAULT_MAX_SIZE);
  }

  @Test
  public void rangeOfOnesTest4() {
    MappeableContainer.rangeOfOnes(1, MappeableArrayContainer.DEFAULT_MAX_SIZE + 2);
  }

  @Test
  public void transitionTest() {
    MappeableContainer c = new MappeableArrayContainer();
    for (int i = 0; i < 4096; ++i) {
      c = c.add((char) i);
    }
    assertEquals(c.getCardinality(), 4096);
    assertTrue(c instanceof MappeableArrayContainer);
    for (int i = 0; i < 4096; ++i) {
      c = c.add((char) i);
    }
    assertEquals(c.getCardinality(), 4096);
    assertTrue(c instanceof MappeableArrayContainer);
    c = c.add((char) 4096);
    assertEquals(c.getCardinality(), 4097);
    assertTrue(c instanceof MappeableBitmapContainer);
    c = c.remove((char) 4096);
    assertEquals(c.getCardinality(), 4096);
    assertTrue(c instanceof MappeableArrayContainer);
    c = c.runOptimize();
    assertEquals(c.getCardinality(), 4096);
    assertTrue(c instanceof MappeableRunContainer);
    c = c.inot(0, 4095); // just 4095 left
    c = c.runOptimize();
    assertEquals(c.getCardinality(), 1);
    assertTrue(c instanceof MappeableArrayContainer);
  }

  @Test
  public void testXorContainer() throws Exception {
    MappeableContainer rc1 = new MappeableRunContainer().add(2, 10).add(20, 40);
    MappeableContainer rc2 = new MappeableRunContainer().add(5, 11).add(13, 25);
    MappeableContainer bc1 = new MappeableBitmapContainer().add(10, 20);
    MappeableContainer bc2 = new MappeableBitmapContainer().add(21, 30);
    MappeableContainer ac1 = new MappeableArrayContainer().add((char) 3).add((char) 79);
    MappeableContainer ac2 =
        new MappeableArrayContainer().add((char) 45).add((char) 56).add((char) 109);
    for (Set<MappeableContainer> test :
        Sets.powerSet(ImmutableSet.of(rc1, rc2, bc1, bc2, ac1, ac2))) {
      Iterator<MappeableContainer> it = test.iterator();
      if (test.size() == 1) { // compare with self
        MappeableContainer x = it.next();
        assertEquals(x.xor(x).getCardinality(), x.xorCardinality(x));
      } else if (test.size() == 2) {
        MappeableContainer x = it.next();
        MappeableContainer y = it.next();
        assertEquals(x.xor(y).getCardinality(), x.xorCardinality(y));
        assertEquals(y.xor(x).getCardinality(), y.xorCardinality(x));
      }
    }
  }

  @Test
  public void testFirst_Array() {
    assertThrows(NoSuchElementException.class, () -> new MappeableArrayContainer().first());
  }

  @Test
  public void testLast_Array() {
    assertThrows(NoSuchElementException.class, () -> new MappeableArrayContainer().last());
  }

  @Test
  public void testFirst_Run() {
    assertThrows(NoSuchElementException.class, () -> new MappeableRunContainer().first());
  }

  @Test
  public void testLast_Run() {
    assertThrows(NoSuchElementException.class, () -> new MappeableRunContainer().last());
  }

  @Test
  public void testFirst_Bitmap() {
    assertThrows(NoSuchElementException.class, () -> new MappeableBitmapContainer().first());
  }

  @Test
  public void testLast_Bitmap() {
    assertThrows(NoSuchElementException.class, () -> new MappeableBitmapContainer().last());
  }

  @Test
  public void testFirstLast_Array() {
    testFirstLast(new MappeableArrayContainer());
  }

  @Test
  public void testFirstLast_Run() {
    testFirstLast(new MappeableRunContainer());
  }

  @Test
  public void testFirstLast_Bitmap() {
    testFirstLast(new MappeableBitmapContainer());
  }

  private void testFirstLast(MappeableContainer container) {
    final int firstInclusive = 1;
    int lastExclusive = firstInclusive;
    for (int i = 0; i < 1 << 15 / 10; ++i) {
      int newLastExclusive = lastExclusive + 10;
      container = container.add(lastExclusive, newLastExclusive);
      assertEquals(firstInclusive, container.first());
      assertEquals(newLastExclusive - 1, container.last());
      lastExclusive = newLastExclusive;
    }
  }

  @Test
  public void testConsistentToString() {
    MappeableArrayContainer ac = new MappeableArrayContainer();
    MappeableBitmapContainer bc = new MappeableBitmapContainer();
    MappeableRunContainer rc = new MappeableRunContainer();
    for (char i : new char[] {0, 2, 17, Short.MAX_VALUE, (char) -3, (char) -1}) {
      ac.add(i);
      bc.add(i);
      rc.add(i);
    }
    String expected = "{0,2,17,32767,65533,65535}";

    assertEquals(expected, ac.toString());
    assertEquals(expected, bc.toString());
    String normalizedRCstr =
        rc.toString().replaceAll("\\d+\\]\\[", "").replace('[', '{').replaceFirst(",\\d+\\]", "}");
    assertEquals(expected, normalizedRCstr);
  }

  private static MappeableContainer containerOfType(int type, int[] values) {
    // values must be sorted
    switch (type) {
      case 0:
        char[] chars = new char[values.length];
        for (int i = 0; i < values.length; i++) {
          chars[i] = (char) values[i];
        }
        return new MappeableArrayContainer(CharBuffer.wrap(chars), chars.length);
      case 1:
        MappeableContainer bitmap = new MappeableBitmapContainer();
        for (int v : values) {
          bitmap = bitmap.add((char) v);
        }
        assertTrue(bitmap instanceof MappeableBitmapContainer);
        return bitmap;
      default:
        MappeableContainer run = new MappeableRunContainer();
        for (int v : values) {
          run = run.add((char) v);
        }
        assertTrue(run instanceof MappeableRunContainer);
        return run;
    }
  }

  private static int[] valuesWith(int[] values, int... extra) {
    return IntStream.concat(IntStream.of(values), IntStream.of(extra)).sorted().toArray();
  }

  @Test
  public void crossTypeEquality() {
    // from CRoaring's container_comparison_unit.c (generic_equal_test); 0 = array, 1 = bitmap,
    // 2 = run
    int[] tens = IntStream.range(0, 100).map(i -> i * 10).toArray();
    int[] full = IntStream.range(0, 65536).toArray();
    int[] withoutFirst = IntStream.range(1, 65536).toArray();
    int[] withoutSecond = IntStream.range(0, 65536).filter(i -> i != 1).toArray();
    int[] withoutSecondToLast = IntStream.range(0, 65536).filter(i -> i != 65534).toArray();
    int[] withoutLast = IntStream.range(0, 65535).toArray();
    for (int t1 = 0; t1 < 3; t1++) {
      for (int t2 = 0; t2 < 3; t2++) {
        if (t1 + t2 == 1) {
          // array and bitmap containers never compare equal: they hold disjoint cardinality ranges
          // in a well-formed bitmap (CRoaring compares them by content)
          continue;
        }
        String types = t1 + "/" + t2;
        assertEquals(containerOfType(t1, new int[0]), containerOfType(t2, new int[0]), types);
        assertEquals(containerOfType(t1, tens), containerOfType(t2, tens), types);
        MappeableContainer a = containerOfType(t1, valuesWith(tens, 273));
        MappeableContainer b = containerOfType(t2, tens);
        assertNotEquals(a, b, types);
        assertNotEquals(b, a, types);
        b = containerOfType(t2, valuesWith(tens, 854));
        assertNotEquals(a, b, types);
        assertNotEquals(b, a, types);
        a = containerOfType(t1, valuesWith(tens, 273, 854));
        b = containerOfType(t2, valuesWith(tens, 273, 854));
        assertEquals(a, b, types);
        assertEquals(b, a, types);
        assertEquals(containerOfType(t1, full), containerOfType(t2, full), types);
        assertNotEquals(
            containerOfType(t1, withoutFirst), containerOfType(t2, withoutSecond), types);
        assertNotEquals(
            containerOfType(t2, withoutSecond), containerOfType(t1, withoutFirst), types);
        assertNotEquals(
            containerOfType(t1, withoutSecondToLast), containerOfType(t2, withoutLast), types);
        assertNotEquals(
            containerOfType(t2, withoutLast), containerOfType(t1, withoutSecondToLast), types);
      }
    }
  }

  @Test
  public void hashCodeDoesNotDependOnTheEncoding() {
    for (BitSet values : hashCodeTestSets()) {
      MappeableContainer run = runContainer(values);
      MappeableContainer bitmap = bitmapContainer(values);
      assertEquals(run, bitmap);
      assertEquals(run.hashCode(), bitmap.hashCode());
      if (values.cardinality() <= MappeableArrayContainer.DEFAULT_MAX_SIZE) {
        MappeableContainer array = arrayContainer(values);
        assertEquals(run, array);
        assertEquals(run.hashCode(), array.hashCode());
      }
    }
  }

  @Test
  public void hashCodeDependsOnEveryValue() {
    // array and run containers used to hash only their last seven values or run bounds, and
    // bitmap containers only their last seven words
    Set<Integer> arrays = new HashSet<>();
    Set<Integer> runs = new HashSet<>();
    Set<Integer> bitmaps = new HashSet<>();
    for (int i = 0; i < 900; i++) {
      arrays.add(
          arrayContainer(values(i, 20_000, 20_001, 20_002, 20_003, 20_004, 20_005, 20_006))
              .hashCode());
      BitSet firstRunDiffers = ranges(1_000, 1_050, 1_100, 1_150, 1_200, 1_250, 1_300, 1_350);
      firstRunDiffers.set(i);
      runs.add(runContainer(firstRunDiffers).hashCode());
      BitSet evenValuesAndOneOdd = new BitSet();
      for (int k = 0; k < 5_000; k++) {
        evenValuesAndOneOdd.set(2 * k);
      }
      evenValuesAndOneOdd.set(2 * i + 1);
      bitmaps.add(bitmapContainer(evenValuesAndOneOdd).hashCode());
    }
    // 900 different containers of each kind: a good hash function leaves few collisions, if any
    assertTrue(arrays.size() > 890);
    assertTrue(runs.size() > 890);
    assertTrue(bitmaps.size() > 890);
  }

  private static List<BitSet> hashCodeTestSets() {
    Random random = new Random(1234);
    BitSet allButOne = ranges(0, 65_536);
    allButOne.clear(40_000);
    BitSet alternating = new BitSet();
    for (int i = 0; i < 20_000; i += 2) {
      alternating.set(i);
    }
    BitSet sparse = new BitSet();
    for (int i = 0; i < 100; i++) {
      sparse.set(random.nextInt(65_536));
    }
    BitSet dense = new BitSet();
    for (int i = 0; i < 30_000; i++) {
      dense.set(random.nextInt(65_536));
    }
    BitSet manyRuns = new BitSet();
    for (int i = 0; i < 500; i++) {
      int start = random.nextInt(65_000);
      manyRuns.set(start, start + 1 + random.nextInt(500));
    }
    return Arrays.asList(
        values(0, 63, 64, 65_535),
        ranges(60, 70, 100, 300), // runs across word boundaries
        ranges(1, 3, 5, 9, 62, 66), // runs sharing a word
        ranges(0, 65_536),
        allButOne,
        alternating,
        sparse,
        dense,
        manyRuns);
  }

  private static BitSet values(int... values) {
    BitSet set = new BitSet();
    for (int value : values) {
      set.set(value);
    }
    return set;
  }

  // the values in [bounds[0], bounds[1]), [bounds[2], bounds[3]), ...
  private static BitSet ranges(int... bounds) {
    BitSet set = new BitSet();
    for (int i = 0; i + 1 < bounds.length; i += 2) {
      set.set(bounds[i], bounds[i + 1]);
    }
    return set;
  }

  private static MappeableArrayContainer arrayContainer(BitSet values) {
    char[] content = new char[values.cardinality()];
    int i = 0;
    for (int value = values.nextSetBit(0); value >= 0; value = values.nextSetBit(value + 1)) {
      content[i++] = (char) value;
    }
    return new MappeableArrayContainer(CharBuffer.wrap(content), content.length);
  }

  private static MappeableBitmapContainer bitmapContainer(BitSet values) {
    return new MappeableBitmapContainer(
        LongBuffer.wrap(Arrays.copyOf(values.toLongArray(), 1024)), values.cardinality());
  }

  private static MappeableRunContainer runContainer(BitSet values) {
    char[] valuesLengths = new char[2 * values.cardinality()];
    int runs = 0;
    int start = values.nextSetBit(0);
    while (start >= 0) {
      int end = values.nextClearBit(start);
      valuesLengths[2 * runs] = (char) start;
      valuesLengths[2 * runs + 1] = (char) (end - start - 1);
      ++runs;
      start = values.nextSetBit(end);
    }
    return new MappeableRunContainer(CharBuffer.wrap(valuesLengths), runs);
  }
}
