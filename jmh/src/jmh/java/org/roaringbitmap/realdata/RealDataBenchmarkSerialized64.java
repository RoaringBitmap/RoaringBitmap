package org.roaringbitmap.realdata;

import org.roaringbitmap.RoaringBitmap;
import org.roaringbitmap.longlong.Roaring64Bitmap;
import org.roaringbitmap.realdata.state.RealDataRoaringBitmaps;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.infra.Blackhole;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;

/**
 * In-place operations between each 64-bit bitmap and the next one, which is serialized in the
 * portable format: directly from the ByteBuffer, or by deserializing and validating it first. All
 * include a clone of the first bitmap.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class RealDataBenchmarkSerialized64 {

  @State(Scope.Benchmark)
  public static class SerializedState extends RealDataRoaringBitmaps {
    @Param({"false", "true"})
    public boolean runOptimize;

    // whether each container is in its own bucket, or all are in the first one
    @Param({"false", "true"})
    public boolean manyBuckets;

    Roaring64Bitmap[] bitmaps64;
    ByteBuffer[] serialized;

    @Override
    @Setup
    public void setup() throws Exception {
      super.setup();
      RoaringBitmap[] bitmaps = getBitmaps();
      bitmaps64 = new Roaring64Bitmap[bitmaps.length];
      serialized = new ByteBuffer[bitmaps.length];
      for (int i = 0; i < bitmaps.length; ++i) {
        Roaring64Bitmap bitmap = new Roaring64Bitmap();
        for (int value : bitmaps[i]) {
          long x = Integer.toUnsignedLong(value);
          bitmap.addLong(manyBuckets ? (x >>> 16 << 32) | (x & 0xFFFF) : x);
        }
        if (runOptimize) {
          bitmap.runOptimize();
        }
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        bitmap.serializePortable(new DataOutputStream(bytes));
        bitmaps64[i] = bitmap;
        serialized[i] = ByteBuffer.wrap(bytes.toByteArray());
      }
    }

    /** A serialized bitmap: reading it does not change the position of the original. */
    ByteBuffer serialized(int i) {
      return serialized[i].duplicate();
    }
  }

  private static Roaring64Bitmap deserialize(ByteBuffer serialized) throws IOException {
    Roaring64Bitmap bitmap = new Roaring64Bitmap();
    bitmap.deserializePortable(serialized);
    if (!bitmap.validate()) {
      throw new IOException("invalid bitmap");
    }
    return bitmap;
  }

  @Benchmark
  public void cloneOnly(SerializedState state, Blackhole bh) {
    Roaring64Bitmap[] bitmaps = state.bitmaps64;
    for (int i = 1; i < bitmaps.length; ++i) {
      bh.consume(bitmaps[i - 1].clone());
    }
  }

  @Benchmark
  public void or(SerializedState state, Blackhole bh) throws IOException {
    Roaring64Bitmap[] bitmaps = state.bitmaps64;
    for (int i = 1; i < bitmaps.length; ++i) {
      Roaring64Bitmap bitmap = bitmaps[i - 1].clone();
      bitmap.orPortable(state.serialized(i));
      bh.consume(bitmap);
    }
  }

  @Benchmark
  public void orAfterDeserialize(SerializedState state, Blackhole bh) throws IOException {
    Roaring64Bitmap[] bitmaps = state.bitmaps64;
    for (int i = 1; i < bitmaps.length; ++i) {
      Roaring64Bitmap bitmap = bitmaps[i - 1].clone();
      bitmap.or(deserialize(state.serialized(i)));
      bh.consume(bitmap);
    }
  }

  @Benchmark
  public void and(SerializedState state, Blackhole bh) throws IOException {
    Roaring64Bitmap[] bitmaps = state.bitmaps64;
    for (int i = 1; i < bitmaps.length; ++i) {
      Roaring64Bitmap bitmap = bitmaps[i - 1].clone();
      bitmap.andPortable(state.serialized(i));
      bh.consume(bitmap);
    }
  }

  @Benchmark
  public void andAfterDeserialize(SerializedState state, Blackhole bh) throws IOException {
    Roaring64Bitmap[] bitmaps = state.bitmaps64;
    for (int i = 1; i < bitmaps.length; ++i) {
      Roaring64Bitmap bitmap = bitmaps[i - 1].clone();
      bitmap.and(deserialize(state.serialized(i)));
      bh.consume(bitmap);
    }
  }

  @Benchmark
  public void andNot(SerializedState state, Blackhole bh) throws IOException {
    Roaring64Bitmap[] bitmaps = state.bitmaps64;
    for (int i = 1; i < bitmaps.length; ++i) {
      Roaring64Bitmap bitmap = bitmaps[i - 1].clone();
      bitmap.andNotPortable(state.serialized(i));
      bh.consume(bitmap);
    }
  }

  @Benchmark
  public void andNotAfterDeserialize(SerializedState state, Blackhole bh) throws IOException {
    Roaring64Bitmap[] bitmaps = state.bitmaps64;
    for (int i = 1; i < bitmaps.length; ++i) {
      Roaring64Bitmap bitmap = bitmaps[i - 1].clone();
      bitmap.andNot(deserialize(state.serialized(i)));
      bh.consume(bitmap);
    }
  }

  @Benchmark
  public void xor(SerializedState state, Blackhole bh) throws IOException {
    Roaring64Bitmap[] bitmaps = state.bitmaps64;
    for (int i = 1; i < bitmaps.length; ++i) {
      Roaring64Bitmap bitmap = bitmaps[i - 1].clone();
      bitmap.xorPortable(state.serialized(i));
      bh.consume(bitmap);
    }
  }

  @Benchmark
  public void xorAfterDeserialize(SerializedState state, Blackhole bh) throws IOException {
    Roaring64Bitmap[] bitmaps = state.bitmaps64;
    for (int i = 1; i < bitmaps.length; ++i) {
      Roaring64Bitmap bitmap = bitmaps[i - 1].clone();
      bitmap.xor(deserialize(state.serialized(i)));
      bh.consume(bitmap);
    }
  }
}
