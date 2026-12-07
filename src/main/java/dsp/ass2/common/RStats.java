package dsp.ass2.common;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Writable;

// Stores the four statistics for a given r
public class RStats implements Writable {

    private long n0;   // Number of trigrams with count r in part 0
    private long n1;   // Number of trigrams with count r in part 1
    private long t01;  // Their total occurrences in part 1
    private long t10;  // Their total occurrences in part 0

    // Required by Hadoop for deserialization
    public RStats() { }

    public long getN0()  { return n0; }
    public long getN1()  { return n1; }
    public long getT01() { return t01; }
    public long getT10() { return t10; }

    // Update and reuse the object
    public void set(long n0, long n1, long t01, long t10) {
        this.n0 = n0;
        this.n1 = n1;
        this.t01 = t01;
        this.t10 = t10;
    }

    // Serialize the four counters
    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(n0);
        out.writeLong(n1);
        out.writeLong(t01);
        out.writeLong(t10);
    }

    // Deserialize in the same order
    @Override
    public void readFields(DataInput in) throws IOException {
        n0 = in.readLong();
        n1 = in.readLong();
        t01 = in.readLong();
        t10 = in.readLong();
    }

    // Tab-separated representation
    @Override
    public String toString() {
        return n0 + "\t" + n1 + "\t" + t01 + "\t" + t10;
    }
}