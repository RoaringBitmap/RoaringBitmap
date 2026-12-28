package org.roaringbitmap;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import java.util.Arrays;

class CharRangeFillerTest {

  static void fillIteratively(char[] a, int pos, int from, int to) {
    for (int i = 0; i < to - from; i++) {
      a[pos + i] = (char) (from + i);
    }
  }

  @Test
  void fillFromMoreThanTo() {
    char[] filled = new char[200];
    CharRangeFiller.fill(filled, 0, 200, 100);
    assertArrayEquals(new char[200], filled);
  }

  @Test
  void fillMoreThanSizeArray() {
    assertThrows(
        IndexOutOfBoundsException.class,
        () -> {
          CharRangeFiller.fill(new char[200], 0, 0, 201);
        });
  }

  @Test
  void fillIndexesAroundCharacterRange() {
    // test included even CharRangeFiller is not used with char array of such length
    char[] expected = new char[Character.MAX_VALUE + 200];
    expected[Character.MAX_VALUE] = 1;
    expected[Character.MAX_VALUE + 1] = 2;
    expected[Character.MAX_VALUE + 2] = 3;
    char[] filled = new char[Character.MAX_VALUE + 200];
    CharRangeFiller.fill(filled, Character.MAX_VALUE, 1, 4);
    assertArrayEquals(expected, filled);
  }

  @Test
  void fillFromIndexOutsideCharacterRange() {
    // test included even CharRangeFiller is not used with char array of such length
    char[] expected = new char[Character.MAX_VALUE + 200];
    expected[Character.MAX_VALUE + 1] = 1;
    expected[Character.MAX_VALUE + 2] = 2;
    char[] filled = new char[Character.MAX_VALUE + 200];
    CharRangeFiller.fill(filled, Character.MAX_VALUE + 1, 1, 3);
    assertArrayEquals(expected, filled);
  }

  @Test
  void fillToTooLargeIndex() {
    assertThrows(
        IndexOutOfBoundsException.class,
        () -> {
          CharRangeFiller.fill(new char[200], 300, 0, 100);
        });
  }

  @Test
  void fillEmptyRange() {
    char[] filled = new char[300];
    CharRangeFiller.fill(filled, 0, 200, 200);
    assertArrayEquals(new char[300], filled);
  }

  @Test
  void fillEmptyRangeFromIsGreaterThanTo() {
    char[] filled = new char[300];
    CharRangeFiller.fill(filled, 0, 201, 200);
    assertArrayEquals(new char[300], filled);
  }

  @Test
  void fillIterativelyAndUsingArraycopyComparison() {
    for (int offset = 0; offset < 100; offset += 10) {
      for (int from = 0; from < 10; from += 3) {
        for (int to = from + CharRangeFiller.MIN_COPY; to < from + 100; to += 15) {
          char[] a = new char[210];
          char[] b = new char[210];
          fillIteratively(a, offset, from, to);
          CharRangeFiller.fill(b, offset, from, to);
          assertArrayEquals(
              a,
              b,
              "dest offset: "
                  + offset
                  + ", range: "
                  + from
                  + "-"
                  + to
                  + "\r\n"
                  + Arrays.toString(a)
                  + "\r\n"
                  + Arrays.toString(b));
        }
      }
    }
  }
}
