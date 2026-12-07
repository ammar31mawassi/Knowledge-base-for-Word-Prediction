package dsp.ass2.common;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.WritableComparable;

// Sorting key: (w1, w2, probability).
public class TrigramProbKey implements WritableComparable<TrigramProbKey> {

    private String w1;
    private String w2;
    private double prob;

    // Required for Hadoop deserialization
    public TrigramProbKey() { }

    public String getW1()   { return w1; }
    public String getW2()   { return w2; }
    public double getProb() { return prob; }

    // Update the reusable key.
    public void set(String w1, String w2, double prob) {
        this.w1 = w1;
        this.w2 = w2;
        this.prob = prob;
    }

    // Serialize the key.
    @Override
    public void write(DataOutput out) throws IOException {
        out.writeUTF(w1);
        out.writeUTF(w2);
        out.writeDouble(prob);
    }

    // Deserialize the key.
    @Override
    public void readFields(DataInput in) throws IOException {
        w1 = in.readUTF();
        w2 = in.readUTF();
        prob = in.readDouble();
    }

    // Sort by w1 and w2 ascending, then probability descending
    @Override
    public int compareTo(TrigramProbKey o) {
        int c = w1.compareTo(o.w1);
        if (c != 0) return c;

        c = w2.compareTo(o.w2);
        if (c != 0) return c;

        return Double.compare(o.prob, prob);
    }

    // Hash by the first two words.
    @Override
    public int hashCode() {
        return w1.hashCode() * 31 + w2.hashCode();
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof TrigramProbKey)) return false;
        return compareTo((TrigramProbKey) o) == 0;
    }

    // Text representation of the prefix.
    @Override
    public String toString() {
        return w1 + " " + w2 + "\t" + prob;
    }
}