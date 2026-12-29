package org.roaringbitmap;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;

import java.util.concurrent.TimeUnit;

/** Range queries and removals. Each removal includes the cost of cloning the source. */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@State(Scope.Benchmark)
public class PersistentRangeBenchmark {
  private PersistentRoaringBitmap wide;
  private PersistentRoaringBitmap denseFirst;
  private PersistentRoaringBitmap denseLast;

  @Setup
  public void setup() {
    wide = new PersistentRoaringBitmap();
    for (int key = 0; key < 1000; key++) {
      wide.add((key << 16) + 7);
    }
    denseFirst = PersistentRoaringBitmap.bitmapOf(65538, 65546);
    denseLast = PersistentRoaringBitmap.bitmapOf(4, 8);
    for (int i = 0; i < 20000; i += 2) {
      denseFirst.add(i);
      denseLast.add(65536 + 20000 + i);
    }
  }

  @Benchmark
  public boolean containsMiss() {
    return wide.contains(0L, 1000L << 16);
  }

  @Benchmark
  public PersistentRoaringBitmap skipFirst() {
    PersistentRoaringBitmap copy = denseFirst.clone();
    copy.remove(40000L, 65540L);
    return copy;
  }

  @Benchmark
  public PersistentRoaringBitmap skipLast() {
    PersistentRoaringBitmap copy = denseLast.clone();
    copy.remove(8L, 65536L + 500);
    return copy;
  }

  @Benchmark
  public PersistentRoaringBitmap sameKey() {
    PersistentRoaringBitmap copy = denseLast.clone();
    copy.remove(65536L + 22000, 65536L + 24000);
    return copy;
  }

  @Benchmark
  public PersistentRoaringBitmap dropMiddle() {
    PersistentRoaringBitmap copy = wide.clone();
    copy.remove(100L << 16, 500L << 16);
    return copy;
  }
}
