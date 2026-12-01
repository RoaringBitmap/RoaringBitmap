package org.roaringbitmap.runcontainer;

import org.roaringbitmap.BitmapContainer;
import org.roaringbitmap.Container;
import org.roaringbitmap.RoaringBitmap;
import org.roaringbitmap.ZipRealDataRetriever;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;

import java.util.ArrayList;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * BitmapContainer.runOptimize() on containers of various shapes, and RoaringBitmap.runOptimize()
 * on real data that is already run optimized. Shapes that stay bitmaps are optimized in place;
 * for shapes that become run containers, the input is cloned (an 8 KiB copy, included in the
 * timing). Each benchmark cycles through several distinct inputs.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class BitmapContainerRunOptimizeBenchmark {

  private static final int INPUTS = 64;

  @State(Scope.Benchmark)
  public static class ShapeState {
    @Param({
      "random50pct",
      "halfZeroHalfRandom",
      "3000runsOf3",
      "8clusters1k",
      "100runsOf300",
      "full"
    })
    String shape;

    BitmapContainer[] inputs = new BitmapContainer[INPUTS];
    boolean staysBitmap;
    int next;

    @Setup
    public void setup() {
      Random r = new Random(1234);
      for (int i = 0; i < INPUTS; i++) {
        long[] words = new long[1024];
        switch (shape) {
          case "random50pct":
            for (int k = 0; k < 1024; k++) {
              words[k] = r.nextLong();
            }
            break;
          case "halfZeroHalfRandom":
            for (int k = 512; k < 1024; k++) {
              words[k] = r.nextLong();
            }
            break;
          case "3000runsOf3":
            for (int k = 0; k < 3000; k++) {
              int s = k * 21 + r.nextInt(8);
              setRange(words, s, s + 3);
            }
            break;
          case "8clusters1k":
            for (int k = 0; k < 8; k++) {
              int s = k * 8192 + r.nextInt(8) * 100;
              setRange(words, s, s + 1000);
            }
            break;
          case "100runsOf300":
            for (int k = 0; k < 100; k++) {
              int s = k * 650 + r.nextInt(8) * 40;
              setRange(words, s, s + 300);
            }
            break;
          case "full":
            setRange(words, 0, 65536);
            break;
          default:
            throw new IllegalArgumentException(shape);
        }
        int card = 0;
        for (long w : words) {
          card += Long.bitCount(w);
        }
        inputs[i] = new BitmapContainer(words, card);
      }
      staysBitmap = inputs[0].clone().runOptimize() instanceof BitmapContainer;
    }

    private static void setRange(long[] words, int start, int end) {
      for (int i = start; i < end; i++) {
        words[i >>> 6] |= 1L << i;
      }
    }
  }

  @Benchmark
  public Container bitmapContainerRunOptimize(ShapeState s) {
    BitmapContainer in = s.inputs[s.next];
    s.next = (s.next + 1) % INPUTS;
    if (s.staysBitmap) {
      return in.runOptimize();
    }
    return in.clone().runOptimize();
  }

  @State(Scope.Benchmark)
  public static class RealDataState {
    @Param({
      "census-income",
      "census1881",
      "dimension_008",
      "dimension_003",
      "dimension_033",
      "uscensus2000",
      "weather_sept_85",
      "wikileaks-noquotes",
      "census-income_srt",
      "census1881_srt",
      "weather_sept_85_srt",
      "wikileaks-noquotes_srt"
    })
    String dataset;

    ArrayList<RoaringBitmap> optimized = new ArrayList<>();

    @Setup
    public void setup() throws Exception {
      ZipRealDataRetriever dataRetriever = new ZipRealDataRetriever(dataset);
      for (int[] data : dataRetriever.fetchBitPositions()) {
        RoaringBitmap bitmap = RoaringBitmap.bitmapOf(data);
        bitmap.runOptimize();
        optimized.add(bitmap);
      }
    }
  }

  @Benchmark
  public int runOptimizeAlreadyOptimized(RealDataState s) {
    int count = 0;
    for (RoaringBitmap bitmap : s.optimized) {
      if (bitmap.runOptimize()) {
        count++;
      }
    }
    return count;
  }
}
