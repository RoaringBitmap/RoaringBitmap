
From the main root of the project, you can run benchmarks as follows:
```
 ./jmh/run.sh org.roaringbitmap.contains
 ```

### Persistent bitmaps

`PersistentRoaringBitmapBenchmark` compares the binary operations of `PersistentRoaringBitmap`,
which share the containers that pass through, with those of `RoaringBitmap`, which copy them. Its
`...ThenWrite...` cases and `persistentOperandThenWrite` charge the copies that sharing defers to
later writes, and `persistentOrOfPlainBitmaps` charges the conversions. `-prof gc` reports the
allocation per operation:
```
 ./jmh/run.sh 'org.roaringbitmap.PersistentRoaringBitmapBenchmark' -prof gc
 ```

`PersistentRealDataBenchmark` measures unions of adjacent pairs after run optimization.
One invocation processes all pairs in the selected dataset. Loading and conversions are outside
the timed loop. To exercise short merges on small bitmaps, run
```
 ./jmh/run.sh 'org.roaringbitmap.PersistentRealDataBenchmark' -p dataset=dimension_008 -prof gc
```

`PersistentRangeBenchmark` covers an early range miss, removals that leave the first or last
container untouched, a removal within one container and a removal of 400 complete keys.
Each removal starts with a fresh clone inside the timed method.
```
 ./jmh/run.sh 'org.roaringbitmap.PersistentRangeBenchmark' -prof gc
```
