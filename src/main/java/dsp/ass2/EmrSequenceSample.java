package dsp.ass2;

import dsp.ass2.common.CorpusSplit;
import dsp.ass2.common.NgramRecord;
import dsp.ass2.common.StopWords;
import java.io.IOException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.SequenceFile;
import org.apache.hadoop.io.Text;

/** Creates a bounded sample with the original SequenceFile keys and codec. */
public final class EmrSequenceSample {
    private EmrSequenceSample() { }

    public static void main(String[] args) throws IOException {
        if (args.length != 3) {
            throw new IllegalArgumentException("Usage: EmrSequenceSample <input> <output> <maxRows>");
        }
        int maxRows = Integer.parseInt(args[2]);
        if (maxRows < 1) {
            throw new IllegalArgumentException("maxRows must be positive");
        }

        Configuration conf = new Configuration();
        StopWords stopWords = new StopWords();
        LongWritable key = new LongWritable();
        Text value = new Text();
        int rows = 0;
        long[] retainedCounts = new long[2];
        try (SequenceFile.Reader reader = new SequenceFile.Reader(
                conf, SequenceFile.Reader.file(new Path(args[0])))) {
            if (reader.getKeyClass() != LongWritable.class || reader.getValueClass() != Text.class) {
                throw new IOException("Expected LongWritable/Text, found "
                        + reader.getKeyClass().getName() + "/" + reader.getValueClass().getName());
            }
            System.out.println("Source compression: " + reader.getCompressionType() + ", codec: "
                    + (reader.isCompressed() ? reader.getCompressionCodec().getClass().getName() : "none"));
            try (SequenceFile.Writer writer = SequenceFile.createWriter(conf,
                    SequenceFile.Writer.file(new Path(args[1])),
                    SequenceFile.Writer.keyClass(LongWritable.class),
                    SequenceFile.Writer.valueClass(Text.class),
                    SequenceFile.Writer.compression(reader.getCompressionType(), reader.getCompressionCodec()))) {
                while (rows < maxRows && reader.next(key, value)) {
                    writer.append(key, value);
                    rows++;
                    NgramRecord record = NgramRecord.parse(value.toString());
                    if (record != null && !stopWords.containsStopWord(record.w1, record.w2, record.w3)) {
                        retainedCounts[CorpusSplit.partOf(key.get())] += record.count;
                    }
                }
            }
        }
        System.out.println("Rows copied: " + rows);
        System.out.println("Retained occurrences by half: " + retainedCounts[0] + ", " + retainedCounts[1]);
        if (rows == 0 || retainedCounts[0] == 0 || retainedCounts[1] == 0) {
            throw new IOException("The sample must contain retained occurrences in both halves");
        }
    }
}
