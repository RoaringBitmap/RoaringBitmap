package org.roaringbitmap.longlong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ObjectInputStream;

// ObjectOutputStream bytes written by RoaringBitmap 1.6.31.
public class TestJavaSerializationCompatibility {

  private static final String BITMAP_16_31 =
      "aced00057372002a6f72672e726f6172696e676269746d61702e6c6f6e676c6f6e672e526f617269"
          + "6e6736344269746d61709b5a02d5a20caa2a0c000078707760010200000000000000000200020000"
          + "00000100040000000000000000000000000000000000040000000000010000000100000000000000"
          + "01000000fe0200000001020100000001000102010000000000020000000000000000000000010000"
          + "0078";

  private static final String NAVIGABLE_16_31 =
      "aced0005737200306f72672e726f6172696e676269746d61702e6c6f6e676c6f6e672e526f6172696e67"
          + "36344e6176696761626c654d61707584a7c18cc8f9850c0000787077310000000002000000003a300000"
          + "0100000000000000100000000100000001003a300000010000000000000010000000000078";

  @Test
  public void roaring64BitmapReadsRelease16ObjectStream() throws Exception {
    Roaring64Bitmap bitmap = (Roaring64Bitmap) read(BITMAP_16_31);
    assertEquals(2L, bitmap.getLongCardinality());
    assertTrue(bitmap.contains(1L));
    assertTrue(bitmap.contains(1L << 40));
  }

  @Test
  public void roaring64NavigableMapReadsRelease16ObjectStream() throws Exception {
    Roaring64NavigableMap map = (Roaring64NavigableMap) read(NAVIGABLE_16_31);
    assertEquals(2L, map.getLongCardinality());
    assertTrue(map.contains(1L));
    assertTrue(map.contains(1L << 40));
  }

  private static Object read(String hex) throws Exception {
    byte[] bytes = new byte[hex.length() / 2];
    for (int i = 0; i < bytes.length; i++) {
      bytes[i] = (byte) Integer.parseInt(hex.substring(i * 2, i * 2 + 2), 16);
    }
    try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
      return in.readObject();
    }
  }
}
