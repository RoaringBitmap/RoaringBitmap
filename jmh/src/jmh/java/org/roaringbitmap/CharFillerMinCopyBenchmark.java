package org.roaringbitmap;

import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.infra.Blackhole;

import java.util.Random;
import java.util.concurrent.TimeUnit;

@State(Scope.Thread)
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Fork(1)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
public class CharFillerMinCopyBenchmark {

  private static final int BURST_SIZE = 1024;
  private final int[] randomLengths = new int[BURST_SIZE];
  private final int[] randomFroms = new int[BURST_SIZE];
  private int index = 0;

  private final char[] targetArray = new char[4096];
  private static final char[] MASTER_ARRAY = new char[65536];

  static {
    for (int i = 0; i < MASTER_ARRAY.length; i++) MASTER_ARRAY[i] = (char) i;
  }

  @Param({"2", "4", "6", "8", "10", "12", "14", "16", "18", "20"})
  public int minCopy;

  @Param({"8", "16", "64", "512"})
  public int maxLength;


  @Setup(Level.Trial)
  public void setup() {
    Random rand = new Random(0);
    for (int i = 0; i < BURST_SIZE; i++) {
      randomFroms[i] = rand.nextInt(1000);
      randomLengths[i] = rand.nextInt(maxLength) + 1;
    }
  }

  @Benchmark
  public void combined(Blackhole blackhole) {
    int idx = index++ & (BURST_SIZE - 1);
    int length = randomLengths[idx];
    int from = randomFroms[idx];
    int pos = 0;

    if (length >= minCopy) {
      System.arraycopy(MASTER_ARRAY, from, targetArray, pos, length);
    } else {
      for (int i = 0; i < length; i++) {
        targetArray[pos + i] = (char)(from + i);
      }
    }
    blackhole.consume(targetArray);
  }
}
