package org.roaringbitmap;

import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.infra.Blackhole;

import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Unions of neighboring bitmaps in the dataset's original order. Each invocation processes all
 * pairs. In particular, dimension_008 contains many bitmaps with only one or two containers.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
public class PersistentRealDataBenchmark {

  @Param({
    RealDataset.DIMENSION_008,
    RealDataset.CENSUS1881,
    RealDataset.CENSUS_INCOME,
    RealDataset.WIKILEAKS_NOQUOTES
  })
  public String dataset;

  private RoaringBitmap[] plain;
  private PersistentRoaringBitmap[] persistent;

  @Setup
  public void setup() throws Exception {
    List<int[]> rows = new ZipRealDataRetriever(dataset).fetchBitPositions();
    plain = new RoaringBitmap[rows.size()];
    persistent = new PersistentRoaringBitmap[rows.size()];
    for (int i = 0; i < rows.size(); i++) {
      plain[i] = RoaringBitmap.bitmapOf(rows.get(i));
      plain[i].runOptimize();
      persistent[i] = PersistentRoaringBitmap.fromBitmap(plain[i]);
    }
  }

  @Benchmark
  public void roaringOr(Blackhole bh) {
    for (int i = 1; i < plain.length; i++) {
      bh.consume(RoaringBitmap.or(plain[i - 1], plain[i]));
    }
  }

  @Benchmark
  public void persistentOr(Blackhole bh) {
    for (int i = 1; i < persistent.length; i++) {
      bh.consume(PersistentRoaringBitmap.or(persistent[i - 1], persistent[i]));
    }
  }
}
