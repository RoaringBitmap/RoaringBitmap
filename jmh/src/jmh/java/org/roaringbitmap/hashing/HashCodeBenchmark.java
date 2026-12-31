package org.roaringbitmap.hashing;

import org.roaringbitmap.RoaringBitmap;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.nio.ByteBuffer;
import java.util.Random;
import java.util.concurrent.TimeUnit;

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@State(Scope.Benchmark)
@Fork(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class HashCodeBenchmark {

  // 1000 containers of a given kind
  @Param({"ARRAY_4", "ARRAY_150", "ARRAY_4000", "BITMAP", "RUN_1", "RUN_20", "RUN_1000"})
  public String kind;

  private RoaringBitmap heap;
  private ImmutableRoaringBitmap mapped;

  @Setup
  public void setup() {
    Random random = new Random(1234);
    heap = new RoaringBitmap();
    int size = kind.equals("BITMAP") ? 30_000 : Integer.parseInt(kind.replaceAll("\\D", ""));
    for (int key = 0; key < 1000; key++) {
      long base = (long) key << 16;
      for (int i = 0; i < size; i++) {
        if (kind.startsWith("RUN")) {
          long start = base + i * (65_536L / size);
          heap.add(start, start + 2 + random.nextInt(65_536 / size - 4));
        } else {
          heap.add((int) base + random.nextInt(65_536));
        }
      }
    }
    if (kind.startsWith("RUN")) {
      heap.runOptimize();
    } else {
      heap.removeRunCompression();
    }
    ByteBuffer buffer = ByteBuffer.allocateDirect(heap.serializedSizeInBytes());
    heap.serialize(buffer);
    buffer.flip();
    mapped = new ImmutableRoaringBitmap(buffer);
  }

  @Benchmark
  public int heap() {
    return heap.hashCode();
  }

  @Benchmark
  public int mapped() {
    return mapped.hashCode();
  }
}
