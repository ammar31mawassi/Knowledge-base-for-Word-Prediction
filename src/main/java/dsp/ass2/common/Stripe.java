package dsp.ass2.common;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.io.Writable;

// Maps each third word to its corpus counts
public class Stripe implements Writable {

    private final Map<String, long[]> map = new HashMap<>();

    // Required for Hadoop deserialization.
    public Stripe() { }

    public Map<String, long[]> getMap() { return map; }

    public void clear() { map.clear(); }

    // Insert or accumulate counts for w3
    public void add(String w3, long c0, long c1) {
        long[] counts = map.get(w3);

        if (counts == null) {
            map.put(w3, new long[] { c0, c1 });
        } else {
            counts[0] += c0;
            counts[1] += c1;
        }
    }

    // Merge another stripe into this stripe.
    public void merge(Stripe other) {
        for (Map.Entry<String, long[]> e : other.map.entrySet()) {
            add(e.getKey(), e.getValue()[0], e.getValue()[1]);
        }
    }

    // Serialize the map size and its entries.
    @Override
    public void write(DataOutput out) throws IOException {
        out.writeInt(map.size());

        for (Map.Entry<String, long[]> e : map.entrySet()) {
            out.writeUTF(e.getKey());
            out.writeLong(e.getValue()[0]);
            out.writeLong(e.getValue()[1]);
        }
    }

    // Clear previous entries and deserialize the map.
    @Override
    public void readFields(DataInput in) throws IOException {
        map.clear();

        int size = in.readInt();

        for (int i = 0; i < size; i++) {
            String w3 = in.readUTF();
            long c0 = in.readLong();
            long c1 = in.readLong();

            map.put(w3, new long[] { c0, c1 });
        }
    }
}