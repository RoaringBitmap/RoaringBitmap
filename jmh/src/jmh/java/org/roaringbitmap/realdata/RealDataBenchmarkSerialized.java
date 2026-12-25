package org.roaringbitmap.realdata;

import org.roaringbitmap.RoaringBitmap;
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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;

/**
 * In-place operations between each bitmap and the next one, which is serialized: directly from the
 * ByteBuffer, or by deserializing and validating it first. All include a clone of the first bitmap.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class RealDataBenchmarkSerialized {

  @State(Scope.Benchmark)
  public static class SerializedState extends RealDataRoaringBitmaps {
    @Param({"false", "true"})
    public boolean runOptimize;

    ByteBuffer[] serialized;

    @Override
    @Setup
    public void setup() throws Exception {
      super.setup();
      RoaringBitmap[] bitmaps = getBitmaps();
      serialized = new ByteBuffer[bitmaps.length];
      for (int i = 0; i < bitmaps.length; ++i) {
        if (runOptimize) {
          bitmaps[i].runOptimize();
        }
        serialized[i] = ByteBuffer.allocate(bitmaps[i].serializedSizeInBytes());
        bitmaps[i].serialize(serialized[i]);
        serialized[i].position(0);
      }
    }
  }

  private static RoaringBitmap deserialize(ByteBuffer serialized) throws IOException {
    RoaringBitmap bitmap = new RoaringBitmap();
    bitmap.deserialize(serialized);
    if (!bitmap.validate()) {
      throw new IOException("invalid bitmap");
    }
    return bitmap;
  }

  @Benchmark
  public void cloneOnly(SerializedState state, Blackhole bh) {
    RoaringBitmap[] bitmaps = state.getBitmaps();
    for (int i = 1; i < bitmaps.length; ++i) {
      bh.consume(bitmaps[i - 1].clone());
    }
  }

  @Benchmark
  public void or(SerializedState state, Blackhole bh) throws IOException {
    RoaringBitmap[] bitmaps = state.getBitmaps();
    for (int i = 1; i < bitmaps.length; ++i) {
      RoaringBitmap bitmap = bitmaps[i - 1].clone();
      bitmap.or(state.serialized[i]);
      bh.consume(bitmap);
    }
  }

  @Benchmark
  public void orAfterDeserialize(SerializedState state, Blackhole bh) throws IOException {
    RoaringBitmap[] bitmaps = state.getBitmaps();
    for (int i = 1; i < bitmaps.length; ++i) {
      RoaringBitmap bitmap = bitmaps[i - 1].clone();
      bitmap.or(deserialize(state.serialized[i]));
      bh.consume(bitmap);
    }
  }

  @Benchmark
  public void and(SerializedState state, Blackhole bh) throws IOException {
    RoaringBitmap[] bitmaps = state.getBitmaps();
    for (int i = 1; i < bitmaps.length; ++i) {
      RoaringBitmap bitmap = bitmaps[i - 1].clone();
      bitmap.and(state.serialized[i]);
      bh.consume(bitmap);
    }
  }

  @Benchmark
  public void andAfterDeserialize(SerializedState state, Blackhole bh) throws IOException {
    RoaringBitmap[] bitmaps = state.getBitmaps();
    for (int i = 1; i < bitmaps.length; ++i) {
      RoaringBitmap bitmap = bitmaps[i - 1].clone();
      bitmap.and(deserialize(state.serialized[i]));
      bh.consume(bitmap);
    }
  }

  @Benchmark
  public void andNot(SerializedState state, Blackhole bh) throws IOException {
    RoaringBitmap[] bitmaps = state.getBitmaps();
    for (int i = 1; i < bitmaps.length; ++i) {
      RoaringBitmap bitmap = bitmaps[i - 1].clone();
      bitmap.andNot(state.serialized[i]);
      bh.consume(bitmap);
    }
  }

  @Benchmark
  public void andNotAfterDeserialize(SerializedState state, Blackhole bh) throws IOException {
    RoaringBitmap[] bitmaps = state.getBitmaps();
    for (int i = 1; i < bitmaps.length; ++i) {
      RoaringBitmap bitmap = bitmaps[i - 1].clone();
      bitmap.andNot(deserialize(state.serialized[i]));
      bh.consume(bitmap);
    }
  }

  @Benchmark
  public void xor(SerializedState state, Blackhole bh) throws IOException {
    RoaringBitmap[] bitmaps = state.getBitmaps();
    for (int i = 1; i < bitmaps.length; ++i) {
      RoaringBitmap bitmap = bitmaps[i - 1].clone();
      bitmap.xor(state.serialized[i]);
      bh.consume(bitmap);
    }
  }

  @Benchmark
  public void xorAfterDeserialize(SerializedState state, Blackhole bh) throws IOException {
    RoaringBitmap[] bitmaps = state.getBitmaps();
    for (int i = 1; i < bitmaps.length; ++i) {
      RoaringBitmap bitmap = bitmaps[i - 1].clone();
      bitmap.xor(deserialize(state.serialized[i]));
      bh.consume(bitmap);
    }
  }
}
