package dsp.ass2.common;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;


// Job 3 value: either statistics or a trigram
public class JoinValue implements Writable {

    // Identifies the active value type.
    private boolean isStats;

    private final RStats stats = new RStats();
    private final Text trigram = new Text();

    // Required for Hadoop deserialization.
    public JoinValue() { }

    public boolean isStats() { return isStats; }
    public RStats getStats() { return stats; }
    public Text getTrigram() { return trigram; }

    // Store a statistics record.
    public void setStats(RStats s) {
        isStats = true;
        stats.set(s.getN0(), s.getN1(), s.getT01(), s.getT10());
    }

    // Store a trigram record.
    public void setTrigram(Text t) {
        isStats = false;
        trigram.set(t);
    }

    // Serialize only the active value.
    @Override
    public void write(DataOutput out) throws IOException {
        out.writeBoolean(isStats);

        if (isStats) {
            stats.write(out);
        } else {
            trigram.write(out);
        }
    }

    // Deserialize according to the value type.
    @Override
    public void readFields(DataInput in) throws IOException {
        isStats = in.readBoolean();

        if (isStats) {
            stats.readFields(in);
        } else {
            trigram.readFields(in);
        }
    }
}