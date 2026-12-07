package dsp.ass2.common;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Writable;

// Represents trigram counts in both corpus parts
public class CountPair implements Writable {

    private long c0; // Count in part 0
    private long c1; // Count in part 1

    // Required by Hadoop for deserialization
    public CountPair() { }

    public CountPair(long c0, long c1) {
        this.c0 = c0;
        this.c1 = c1;
    }

    public long getC0() { return c0; }
    public long getC1() { return c1; }

    // Reuse the object instead of allocating a new one
    public void set(long c0, long c1) {
        this.c0 = c0;
        this.c1 = c1;
    }

    // Serialize the object into bytes
    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(c0);
        out.writeLong(c1);
    }

    // Deserialize fields in the same order they were written
    @Override
    public void readFields(DataInput in) throws IOException {
        c0 = in.readLong();
        c1 = in.readLong();
    }

    // Text representation for TextOutputFormat
    @Override
    public String toString() {
        return c0 + "\t" + c1;
    }
}