package org.roaringbitmap.art;

import org.roaringbitmap.longlong.IntegerUtil;
import org.roaringbitmap.longlong.LongUtils;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.nio.ByteBuffer;

public class Node4 extends BranchNode {

  int key = 0;
  Node[] children = new Node[4];

  public Node4(int compressedPrefixSize) {
    super(compressedPrefixSize);
  }

  @Override
  protected Node4 clone() {
    Node4 clone = new Node4(this.prefixLength());
    clone.key = this.key;
    postClone(clone, this.children, clone.children);
    return clone;
  }

  @Override
  protected NodeType nodeType() {
    return NodeType.NODE4;
  }

  @Override
  public int getChildPos(byte k) {
    for (int i = 0; i < count; i++) {
      int shiftLeftLen = (3 - i) * 8;
      byte v = (byte) (key >> shiftLeftLen);
      if (v == k) {
        return i;
      }
    }
    return ILLEGAL_IDX;
  }

  @Override
  public SearchResult getNearestChildPos(byte k) {
    byte[] firstBytes = IntegerUtil.toBDBytes(key);
    return binarySearchWithResult(firstBytes, 0, count, k);
  }

  @Override
  public byte getChildKey(int pos) {
    int shiftLeftLen = (3 - pos) * 8;
    byte v = (byte) (key >> shiftLeftLen);
    return v;
  }

  @Override
  public Node getChild(int pos) {
    return children[pos];
  }

  @Override
  public Node getChildAtKey(byte key) {
    int pos = getChildPos(key);
    return (pos != ILLEGAL_IDX) ? children[pos] : null;
  }

  @Override
  public void replaceNode(int pos, Node freshOne) {
    children[pos] = freshOne;
  }

  @Override
  public int getMinPos() {
    return 0;
  }

  @Override
  public int getNextLargerPos(int pos) {
    if (pos == ILLEGAL_IDX) {
      return 0;
    }
    pos++;
    return pos < count ? pos : ILLEGAL_IDX;
  }

  @Override
  public int getMaxPos() {
    return count - 1;
  }

  @Override
  public int getNextSmallerPos(int pos) {
    if (pos == ILLEGAL_IDX) {
      return count - 1;
    }
    pos--;
    return pos >= 0 ? pos : ILLEGAL_IDX;
  }

  /**
   * insert the child node into this with the key byte
   *
   * @param childNode the child node
   * @param key the key byte
   * @return the input node4 or an adaptive generated node16
   */
  @Override
  protected BranchNode insert(Node childNode, byte key) {
    if (this.count < 4) {
      // The existing keys are sorted in unsigned order. Shift only the larger keys
      // and their children, keeping the keys packed in the int.
      int pos = count;
      while (pos > 0) {
        byte previous = getChildKey(pos - 1);
        if (Byte.toUnsignedInt(previous) <= Byte.toUnsignedInt(key)) {
          break;
        }
        this.key = IntegerUtil.setByte(this.key, previous, pos);
        children[pos] = children[pos - 1];
        pos--;
      }
      this.key = IntegerUtil.setByte(this.key, key, pos);
      children[pos] = childNode;
      count++;
      return this;
    } else {
      // grow to Node16
      Node16 node16 = new Node16(this.prefixLength());
      node16.count = 4;
      node16.firstV = LongUtils.initWithFirst4Byte(this.key);
      System.arraycopy(children, 0, node16.children, 0, 4);
      copyPrefix(this, node16);
      BranchNode freshOne = node16.insert(childNode, key);
      return freshOne;
    }
  }

  @Override
  public Node remove(int pos) {
    assert pos < count;
    count--;
    key = IntegerUtil.shiftLeftFromSpecifiedPosition(key, pos, (4 - pos - 1));
    System.arraycopy(children, pos + 1, children, pos, count - pos);
    children[count] = null;
    if (count == 1) {
      // shrink to the child node
      Node childNode = children[0];
      if (childNode instanceof BranchNode) {
        BranchNode child = (BranchNode) childNode;
        byte childPrefixLength = child.prefixLength();
        byte thisPrefixLength = this.prefixLength();
        byte newLength = (byte) (childPrefixLength + thisPrefixLength + 1);
        byte[] newPrefix = new byte[newLength];
        System.arraycopy(this.prefix, 0, newPrefix, 0, thisPrefixLength);
        newPrefix[thisPrefixLength] = IntegerUtil.firstByte(key);
        System.arraycopy(child.prefix, 0, newPrefix, thisPrefixLength + 1, childPrefixLength);
        child.prefix = newPrefix;
      }
      return childNode;
    }
    return this;
  }

  @Override
  public void serializeNodeBody(DataOutput dataOutput) throws IOException {
    dataOutput.writeInt(Integer.reverseBytes(key));
  }

  /**
   * serialize the node's body content
   */
  @Override
  public void serializeNodeBody(ByteBuffer byteBuffer) throws IOException {
    byteBuffer.putInt(key);
  }

  @Override
  public void deserializeNodeBody(DataInput dataInput) throws IOException {
    int v = dataInput.readInt();
    key = Integer.reverseBytes(v);
  }

  /**
   * deserialize the node's body content
   */
  @Override
  public void deserializeNodeBody(ByteBuffer byteBuffer) throws IOException {
    key = byteBuffer.getInt();
  }

  @Override
  public int serializeNodeBodySizeInBytes() {
    return 4;
  }

  @Override
  public void replaceChildren(Node[] children) {
    System.arraycopy(children, 0, this.children, 0, count);
  }
}
