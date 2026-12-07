package dsp.ass2.common;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.WritableComparable;

// Composite key for Job 3: (r, tag)
public class JoinKey implements WritableComparable<JoinKey> {

    // Ensure statistics are sorted before trigrams
    public static final int TAG_STATS = 0;
    public static final int TAG_TRIGRAM = 1;

    private long r;
    private int tag;

    // Required for Hadoop deserialization.
    public JoinKey() { }

    public long getR()  { return r; }
    public int getTag() { return tag; }

    // Update the reusable key
    public void set(long r, int tag) {
        this.r = r;
        this.tag = tag;
    }

    // Serialize the key
    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(r);
        out.writeInt(tag);
    }

    // Deserialize the key
    @Override
    public void readFields(DataInput in) throws IOException {
        r = in.readLong();
        tag = in.readInt();
    }

    // Sort by r first, then by tag
    @Override
    public int compareTo(JoinKey o) {
        int c = Long.compare(r, o.r);
        return (c != 0) ? c : Integer.compare(tag, o.tag);
    }

    // Hash by r only
    @Override
    public int hashCode() {
        return Long.hashCode(r);
    }

    // Keys are equal when both fields match.
    @Override
    public boolean equals(Object o) {
        if (!(o instanceof JoinKey)) return false;
        JoinKey k = (JoinKey) o;
        return r == k.r && tag == k.tag;
    }

    @Override
    public String toString() {
        return r + "\t" + tag;
    }
}