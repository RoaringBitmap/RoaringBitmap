package org.roaringbitmap;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OperationsPerInvocation;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.util.Arrays;
import java.util.SplittableRandom;
import java.util.concurrent.TimeUnit;

/**
 * Compares the run counting implementations on bitmap containers of different shapes. A limit of
 * 2047 is what runOptimize passes (beyond it a run container is not smaller); Integer.MAX_VALUE
 * counts every run, as numberOfRuns does.
 *
 * <p>Each benchmark calls its enum constant directly: like BitmapContainer's static final
 * RUN_COUNTER, the receiver is a constant to the JIT compiler, which inlines the implementation
 * without a type check.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(1)
@State(Scope.Benchmark)
public class RunCounterBenchmark {

  private static final int BITMAPS = 64;
  private static final int WORDS = 1024;

  public enum Shape {
    /** all ones except for a few gaps: few runs, every word non-empty */
    NEARLY_FULL {
      @Override
      long[] generate(SplittableRandom random) {
        long[] bitmap = new long[WORDS];
        Arrays.fill(bitmap, -1L);
        for (int i = 0; i < 26; i++) {
          int bit = random.nextInt(WORDS * 64);
          bitmap[bit >>> 6] &= ~(1L << bit);
        }
        return bitmap;
      }
    },
    /** a few thousand scattered bits: some words empty */
    SPARSE {
      @Override
      long[] generate(SplittableRandom random) {
        long[] bitmap = new long[WORDS];
        for (int i = 0; i < 3000; i++) {
          int bit = random.nextInt(WORDS * 64);
          bitmap[bit >>> 6] |= 1L << bit;
        }
        return bitmap;
      }
    },
    /** a few hundred runs of random length: what run optimisation converts */
    RUNS {
      @Override
      long[] generate(SplittableRandom random) {
        long[] bitmap = new long[WORDS];
        for (int i = 0; i < 500; i++) {
          int start = random.nextInt(WORDS * 64);
          Util.setBitmapRange(bitmap, start, Math.min(WORDS * 64, start + 1 + random.nextInt(100)));
        }
        return bitmap;
      }
    },
    /** random words: about 16 runs per word, so the limit is reached early */
    RANDOM {
      @Override
      long[] generate(SplittableRandom random) {
        long[] bitmap = new long[WORDS];
        for (int i = 0; i < WORDS; i++) {
          bitmap[i] = random.nextLong();
        }
        return bitmap;
      }
    };

    abstract long[] generate(SplittableRandom random);
  }

  @Param({"NEARLY_FULL", "SPARSE", "RUNS", "RANDOM"})
  Shape shape;

  @Param({"2047", "2147483647"})
  int limit;

  private long[][] bitmaps;

  @Setup
  public void setup() {
    SplittableRandom random = new SplittableRandom(42);
    bitmaps = new long[BITMAPS][];
    for (int i = 0; i < BITMAPS; i++) {
      bitmaps[i] = shape.generate(random);
    }
  }

  @Benchmark
  @OperationsPerInvocation(BITMAPS)
  public int bitCount() {
    int total = 0;
    for (long[] bitmap : bitmaps) {
      total += RunCounter.BITCOUNT.countRuns(limit, bitmap);
    }
    return total;
  }

  @Benchmark
  @OperationsPerInvocation(BITMAPS)
  public int swar() {
    int total = 0;
    for (long[] bitmap : bitmaps) {
      total += RunCounter.SWAR.countRuns(limit, bitmap);
    }
    return total;
  }
}
