/*
 * (c) the authors Licensed under the Apache License, Version 2.0.
 */

package org.roaringbitmap.buffer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.DataOutput;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;

public class TestMappedSerialize {

  @Test
  public void serializeWithoutAnArrayLeavesTheStreamOpen() throws IOException {
    byte[] serialized = serializedBytes(MutableRoaringBitmap.bitmapOf(1, 2, 100));
    ByteBuffer[] sources = new ByteBuffer[] {directCopy(serialized), readOnlyCopy(serialized)};
    for (ByteBuffer source : sources) {
      ImmutableRoaringBitmap mapped = new ImmutableRoaringBitmap(source);
      assertFalse(((ImmutableRoaringArray) mapped.highLowContainer).buffer.hasArray());

      CloseTrackingStream stream = new CloseTrackingStream();
      DataOutputStream out = new DataOutputStream(stream);
      mapped.serialize(out);
      assertFalse(stream.closed);
      out.write(7);

      byte[] written = stream.toByteArray();
      assertEquals(serialized.length + 1, written.length);
      assertArrayEquals(serialized, Arrays.copyOf(written, serialized.length));
      assertEquals(7, written[serialized.length] & 0xFF);
    }
  }

  @Test
  public void serializeWithoutAnArrayAcceptsAnyDataOutput() throws IOException {
    byte[] serialized = serializedBytes(MutableRoaringBitmap.bitmapOf(1, 2, 100));
    ImmutableRoaringBitmap mapped = new ImmutableRoaringBitmap(directCopy(serialized));
    ByteArrayDataOutput out = new ByteArrayDataOutput();
    mapped.serialize(out);
    assertArrayEquals(serialized, out.toByteArray());
  }

  private static byte[] serializedBytes(MutableRoaringBitmap bitmap) throws IOException {
    ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    bitmap.serialize(new DataOutputStream(bytes));
    return bytes.toByteArray();
  }

  private static ByteBuffer directCopy(byte[] serialized) {
    ByteBuffer direct = ByteBuffer.allocateDirect(serialized.length);
    direct.put(serialized);
    direct.position(0);
    return direct;
  }

  private static ByteBuffer readOnlyCopy(byte[] serialized) {
    return ByteBuffer.wrap(serialized).asReadOnlyBuffer();
  }

  private static final class CloseTrackingStream extends OutputStream {
    private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
    private boolean closed;

    @Override
    public void write(int b) throws IOException {
      if (closed) {
        throw new IOException("closed");
      }
      bytes.write(b);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
      if (closed) {
        throw new IOException("closed");
      }
      bytes.write(b, off, len);
    }

    @Override
    public void close() {
      closed = true;
    }

    byte[] toByteArray() {
      return bytes.toByteArray();
    }
  }

  private static final class ByteArrayDataOutput implements DataOutput {
    private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();

    @Override
    public void write(int b) {
      bytes.write(b);
    }

    @Override
    public void write(byte[] b) throws IOException {
      bytes.write(b);
    }

    @Override
    public void write(byte[] b, int off, int len) {
      bytes.write(b, off, len);
    }

    @Override
    public void writeBoolean(boolean v) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void writeByte(int v) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void writeShort(int v) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void writeChar(int v) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void writeInt(int v) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void writeLong(long v) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void writeFloat(float v) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void writeDouble(double v) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void writeBytes(String s) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void writeChars(String s) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void writeUTF(String s) {
      throw new UnsupportedOperationException();
    }

    byte[] toByteArray() {
      return bytes.toByteArray();
    }
  }
}
