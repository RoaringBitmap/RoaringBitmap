package org.roaringbitmap.bsi.buffer;

import org.roaringbitmap.bsi.BitmapSliceIndex;
import org.roaringbitmap.bsi.Pair;
import org.roaringbitmap.bsi.WritableUtils;
import org.roaringbitmap.buffer.ImmutableRoaringBitmap;
import org.roaringbitmap.buffer.MutableRoaringBitmap;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.OptionalInt;

/**
 * MutableBSI
 */
public class MutableBitSliceIndex extends BitSliceIndexBase implements BitmapSliceIndex {

  private boolean runOptimized;

  // True after getExistenceBitmap() shares ebM with the caller.
  private boolean existencePublished;

  /**
   * construct a new ImmutableBitSliceIndex from raw slice
   *
   * @param maxValue max value for this bsi
   * @param minValue min value for this bsi
   * @param bA  bit slices for this bsi.using MutableRoaringBitmap array express
   * @param ebM exits value bitmap,use MutableRoaringBitmap express
   */
  public MutableBitSliceIndex(
      int maxValue, int minValue, MutableRoaringBitmap[] bA, MutableRoaringBitmap ebM) {
    this.maxValue = maxValue;
    this.minValue = minValue;
    this.bA = bA;
    this.ebM = ebM;
    // The caller keeps this bitmap and can remove columns from it.
    this.existencePublished = true;
  }

  /**
   * construct a new MutableBitSliceIndex.
   * Min/Max values are optional.  If set to 0 then the underlying BSI will be automatically sized.
   */
  public MutableBitSliceIndex(int minValue, int maxValue) {
    if (minValue < 0) {
      throw new IllegalArgumentException("Values should be non-negative");
    }

    this.bA = new MutableRoaringBitmap[32 - Integer.numberOfLeadingZeros(maxValue)];
    for (int i = 0; i < bA.length; i++) {
      this.bA[i] = new MutableRoaringBitmap();
    }
    this.ebM = new MutableRoaringBitmap();
  }

  /**
   * constructs an auto-sized BSI
   */
  public MutableBitSliceIndex() {
    this(0, 0);
  }

  private void ensureCapacityInternal(int minValue, int maxValue) {
    if (ebM.isEmpty()) {
      this.minValue = minValue;
      this.maxValue = maxValue;
      grow(Integer.SIZE - Integer.numberOfLeadingZeros(maxValue));
    } else {
      // A batch can move both ends. Only a higher maximum needs another slice.
      if (this.minValue > minValue) {
        this.minValue = minValue;
      }
      if (this.maxValue < maxValue) {
        this.maxValue = maxValue;
        grow(Integer.SIZE - Integer.numberOfLeadingZeros(maxValue));
      }
    }
  }

  /**
   * auto expend the bA length.
   *
   * @param newBitDepth new bit depth
   */
  private void grow(int newBitDepth) {
    int oldBitDepth = this.bA.length;

    if (oldBitDepth >= newBitDepth) {
      return;
    }

    MutableRoaringBitmap[] newBA = Arrays.copyOf((MutableRoaringBitmap[]) this.bA, newBitDepth);

    for (int i = newBitDepth - 1; i >= oldBitDepth; i--) {
      newBA[i] = new MutableRoaringBitmap();
    }
    this.bA = newBA;
  }

  /**
   * RunOptimize attempts to further compress the runs of consecutive values found in the bitmap
   */
  public void runOptimize() {
    this.ebM.toMutableRoaringBitmap().runOptimize();

    for (int i = 0; i < this.bA.length; i++) {
      this.getMutableSlice(i).runOptimize();
    }
    this.runOptimized = true;
  }

  public boolean hasRunCompression() {
    return this.runOptimized;
  }

  public void addDigit(MutableRoaringBitmap foundSet, int i) {
    MutableRoaringBitmap carry = MutableRoaringBitmap.and(this.bA[i], foundSet);
    this.getMutableSlice(i).xor(foundSet);
    if (!carry.isEmpty()) {
      if (i + 1 >= this.bitCount()) {
        grow(this.bitCount() + 1);
      }
      this.addDigit(carry, i + 1);
    }
  }

  private MutableRoaringBitmap existence() {
    return (MutableRoaringBitmap) this.ebM;
  }

  public MutableRoaringBitmap getExistenceBitmap() {
    this.existencePublished = true;
    return this.existence();
  }

  public MutableRoaringBitmap getMutableSlice(int i) {
    return (MutableRoaringBitmap) this.bA[i];
  }

  /**
   * SetValue sets a value for a given columnID.
   *
   * @param columnId columnID
   * @param value the value for columnID
   */
  public void setValue(int columnId, int value) {
    ensureCapacityInternal(value, value);
    setValueInternal(columnId, value, populatedSliceMask());
  }

  // Slices that never received a bit stay out of the mask. remove() allocates a key
  // even when the slice does not hold the column.
  private long populatedSliceMask() {
    long mask = 0;
    int depth = Math.min(this.bA.length, 64);
    for (int i = 0; i < depth; i++) {
      if (!this.bA[i].isEmpty()) {
        mask |= 1L << i;
      }
    }
    return mask;
  }

  private long setValueInternal(int columnId, int value, long populated) {
    int depth = this.bA.length;
    long valueBits = value & 0xFFFFFFFFL;
    int width = 64 - Long.numberOfLeadingZeros(valueBits);
    if (width > depth) {
      width = depth;
    }
    long added = 0;
    for (int i = 0; i < width; i++) {
      if (((valueBits >>> i) & 1L) != 0) {
        this.getMutableSlice(i).add(columnId);
        added |= 1L << i;
      }
    }
    // Clear a stored bit the new value drops. A column missing from ebM has clean
    // slices unless the caller removed it from the shared existence bitmap.
    long clearMask = populated & ~valueBits;
    boolean existed = false;
    boolean repair = false;
    boolean resolved = false;
    if (clearMask != 0) {
      existed = this.existence().contains(columnId);
      repair = !existed && this.existencePublished;
      resolved = true;
      long pending = clearMask;
      while (pending != 0) {
        int i = Long.numberOfTrailingZeros(pending);
        if (i < depth && (existed || (repair && this.bA[i].contains(columnId)))) {
          this.getMutableSlice(i).remove(columnId);
        }
        pending &= pending - 1;
      }
    }
    if (depth > 64) {
      for (int i = 64; i < depth; i++) {
        if (this.bA[i].isEmpty()) {
          continue;
        }
        if (!resolved) {
          existed = this.existence().contains(columnId);
          repair = !existed && this.existencePublished;
          resolved = true;
        }
        if (existed || (repair && this.bA[i].contains(columnId))) {
          this.getMutableSlice(i).remove(columnId);
        }
      }
    }
    this.existence().add(columnId);
    return populated | added;
  }

  public void setValues(
      List<Pair<Integer, Integer>> values, Integer currentMaxValue, Integer currentMinValue) {
    OptionalInt maxValue =
        currentMaxValue != null
            ? OptionalInt.of(currentMaxValue)
            : values.stream().mapToInt(Pair::getRight).max();
    OptionalInt minValue =
        currentMinValue != null
            ? OptionalInt.of(currentMinValue)
            : values.stream().mapToInt(Pair::getRight).min();

    if (!maxValue.isPresent() || !minValue.isPresent()) {
      throw new IllegalArgumentException("wrong input values list");
    }

    int minBound = minValue.getAsInt();
    int maxBound = maxValue.getAsInt();
    ensureCapacityInternal(minBound, maxBound);
    long populated = populatedSliceMask();
    for (Pair<Integer, Integer> pair : values) {
      int value = pair.getValue();
      // The supplied bounds are a hint. A row outside them still has to be stored.
      if (value < minBound || value > maxBound) {
        int nextMin = Math.min(minBound, value);
        int nextMax = Math.max(maxBound, value);
        ensureCapacityInternal(nextMin, nextMax);
        minBound = nextMin;
        maxBound = nextMax;
      }
      populated = setValueInternal(pair.getKey(), value, populated);
    }
  }

  /**
   * Set a batch of values.
   *
   * @param values
   */
  @Override
  public void setValues(List<Pair<Integer, Integer>> values) {
    int maxValue =
        values.stream().mapToInt(Pair::getRight).filter(Objects::nonNull).max().getAsInt();
    int minValue =
        values.stream().mapToInt(Pair::getRight).filter(Objects::nonNull).min().getAsInt();
    ensureCapacityInternal(minValue, maxValue);
    long populated = populatedSliceMask();
    for (Pair<Integer, Integer> pair : values) {
      populated = setValueInternal(pair.getKey(), pair.getValue(), populated);
    }
  }

  /**
   * add tow bsi index
   *
   */
  public void add(MutableBitSliceIndex otherBsi) {

    if (null == otherBsi || otherBsi.ebM.isEmpty()) {
      return;
    }

    this.existence().or(otherBsi.existence());
    if (otherBsi.bitCount() > this.bitCount()) {
      grow(otherBsi.bitCount());
    }

    for (int i = 0; i < otherBsi.bitCount(); i++) {
      this.addDigit(otherBsi.getMutableSlice(i), i);
    }

    // update min and max after adding
    this.minValue = minValue();
    this.maxValue = maxValue();
  }

  private int minValue() {
    if (ebM.isEmpty()) {
      return 0;
    }

    MutableRoaringBitmap minValuesId = existence();
    for (int i = bA.length - 1; i >= 0; i -= 1) {
      MutableRoaringBitmap tmp = MutableRoaringBitmap.andNot(minValuesId, bA[i]);
      if (!tmp.isEmpty()) {
        minValuesId = tmp;
      }
    }

    return valueAt(minValuesId.first());
  }

  private int maxValue() {
    if (ebM.isEmpty()) {
      return 0;
    }

    MutableRoaringBitmap maxValuesId = existence();
    for (int i = bA.length - 1; i >= 0; i -= 1) {
      MutableRoaringBitmap tmp = MutableRoaringBitmap.and(maxValuesId, bA[i]);
      if (!tmp.isEmpty()) {
        maxValuesId = tmp;
      }
    }

    return valueAt(maxValuesId.first());
  }

  private int valueAt(int columnId) {
    int value = 0;
    for (int i = 0; i < this.bitCount(); i += 1) {
      if (this.bA[i].contains(columnId)) {
        value |= (1 << i);
      }
    }

    return value;
  }

  /**
   * merge will merge 2 bsi into current
   * merge API was designed for distributed computing
   * NOTE: current and other bsi have no intersection
   *
   */
  public void merge(MutableBitSliceIndex otherBsi) {

    if (null == otherBsi || otherBsi.ebM.isEmpty()) {
      return;
    }

    // todo whether we need this
    if (MutableRoaringBitmap.intersects(this.ebM, otherBsi.ebM)) {
      throw new IllegalArgumentException("merge can be used only in bsiA  bsiB  is null");
    }

    int bitDepth = Integer.max(this.bitCount(), otherBsi.bitCount());
    MutableRoaringBitmap[] newBA = new MutableRoaringBitmap[bitDepth];
    for (int i = 0; i < bitDepth; i++) {
      MutableRoaringBitmap current =
          i < this.bA.length ? this.getMutableSlice(i) : new MutableRoaringBitmap();
      MutableRoaringBitmap other =
          i < otherBsi.bA.length ? otherBsi.getMutableSlice(i) : new MutableRoaringBitmap();
      newBA[i] = MutableRoaringBitmap.or(current, other);
      if (this.runOptimized || otherBsi.runOptimized) {
        newBA[i].runOptimize();
      }
    }
    this.bA = newBA;
    this.existence().or(otherBsi.existence());
    this.runOptimized = this.runOptimized || otherBsi.runOptimized;
    this.maxValue = Integer.max(this.maxValue, otherBsi.maxValue);
    this.minValue = Integer.min(this.minValue, otherBsi.minValue);
  }

  public MutableBitSliceIndex clone() {
    MutableBitSliceIndex bitSliceIndex = new MutableBitSliceIndex();
    bitSliceIndex.minValue = this.minValue;
    bitSliceIndex.maxValue = this.maxValue;
    bitSliceIndex.ebM = this.ebM.clone();
    MutableRoaringBitmap[] cloneBA = new MutableRoaringBitmap[this.bitCount()];
    for (int i = 0; i < cloneBA.length; i++) {
      cloneBA[i] = this.getMutableSlice(i).clone();
    }
    bitSliceIndex.bA = cloneBA;
    bitSliceIndex.runOptimized = this.runOptimized;
    bitSliceIndex.existencePublished = this.existencePublished;

    return bitSliceIndex;
  }

  public void serialize(ByteBuffer buffer) {
    // write meta
    buffer.putInt(this.minValue);
    buffer.putInt(this.maxValue);
    buffer.put(this.runOptimized ? (byte) 1 : (byte) 0);
    // write ebm
    this.ebM.serialize(buffer);

    // write ba
    buffer.putInt(this.bA.length);
    for (ImmutableRoaringBitmap rb : this.bA) {
      rb.serialize(buffer);
    }
  }

  public void serialize(DataOutput output) throws IOException {
    // write meta
    WritableUtils.writeVInt(output, minValue);
    WritableUtils.writeVInt(output, maxValue);
    output.writeBoolean(this.runOptimized);

    // write ebm
    this.ebM.serialize(output);

    // write ba
    WritableUtils.writeVInt(output, this.bA.length);
    for (ImmutableRoaringBitmap rb : this.bA) {
      rb.serialize(output);
    }
  }

  private void clear() {
    this.maxValue = 0;
    this.minValue = 0;
    this.ebM = null;
    this.bA = null;
    this.existencePublished = false;
  }

  public void deserialize(ByteBuffer buffer) throws IOException {
    this.clear();
    // read meta
    this.minValue = buffer.getInt();
    this.maxValue = buffer.getInt();
    this.runOptimized = buffer.get() == (byte) 1;

    // read ebm
    MutableRoaringBitmap ebm = new MutableRoaringBitmap();
    ebm.deserialize(buffer);
    this.ebM = ebm;
    // read ba
    buffer.position(buffer.position() + ebm.serializedSizeInBytes());
    int bitDepth = buffer.getInt();
    MutableRoaringBitmap[] ba = new MutableRoaringBitmap[bitDepth];
    for (int i = 0; i < bitDepth; i++) {
      MutableRoaringBitmap rb = new MutableRoaringBitmap();
      rb.deserialize(buffer);
      ba[i] = rb;
      buffer.position(buffer.position() + rb.serializedSizeInBytes());
    }
    this.bA = ba;
  }

  public void deserialize(DataInput in) throws IOException {
    this.clear();

    // read meta
    this.minValue = WritableUtils.readVInt(in);
    this.maxValue = WritableUtils.readVInt(in);
    this.runOptimized = in.readBoolean();

    // read ebm
    MutableRoaringBitmap ebm = new MutableRoaringBitmap();
    ebm.deserialize(in);
    this.ebM = ebm;

    // read ba
    int bitDepth = WritableUtils.readVInt(in);
    MutableRoaringBitmap[] ba = new MutableRoaringBitmap[bitDepth];
    for (int i = 0; i < bitDepth; i++) {
      MutableRoaringBitmap rb = new MutableRoaringBitmap();
      rb.deserialize(in);
      ba[i] = rb;
    }
    this.bA = ba;
  }

  public int serializedSizeInBytes() {
    int size = 0;
    for (ImmutableRoaringBitmap rb : this.bA) {
      size += rb.serializedSizeInBytes();
    }
    return 4 + 4 + 1 + 4 + this.ebM.serializedSizeInBytes() + size;
  }

  public ImmutableBitSliceIndex toImmutableBitSliceIndex() {
    ImmutableRoaringBitmap[] ibA = new ImmutableRoaringBitmap[this.bA.length];
    for (int i = 0; i < this.bA.length; i++) {
      ibA[i] = this.bA[i];
    }

    ImmutableBitSliceIndex bsi =
        new ImmutableBitSliceIndex(this.maxValue, this.minValue, ibA, this.ebM);
    return bsi;
  }
}
