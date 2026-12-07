package dsp.ass2.job1;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;

import dsp.ass2.common.CorpusSplit;
import dsp.ass2.common.CountPair;
import dsp.ass2.common.NgramRecord;
import dsp.ass2.common.StopWords;
import dsp.ass2.common.Counters;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.InputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.SequenceFileOutputFormat;





// Job 1 (Pairs): count each trigram in both corpus parts
public class PairsJob1 {

    // Input: (record key, raw line)
    // Output: (trigram, (c0, c1))
    public static class PairsMapper extends Mapper<LongWritable, Text, Text, CountPair> {

        private StopWords stopWords;

        // Reuse output objects across map calls
        private final Text outKey = new Text();
        private final CountPair outValue = new CountPair();

        // Called once per mapper task
        @Override
        protected void setup(Context context) throws IOException {
            stopWords = new StopWords();
        }

        // Called once per input record
        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {

            // Parse the input and skip invalid records
            NgramRecord rec = NgramRecord.parse(value.toString());
            if (rec == null) {
                return;
            }

            // Filter stop words before emitting KV pairs (D5)
            if (stopWords.containsStopWord(rec.w1, rec.w2, rec.w3)) {
                return;
            }

            // Assign the record to corpus part 0 or 1 (D4)
            int part = CorpusSplit.partOf(key.get());

            // Assign the occurrence count to the selected part.
            if (part == 0) {
                outValue.set(rec.count, 0);
            } else {
                outValue.set(0, rec.count);
            }

            // Emit (trigram, (c0, c1)).
            outKey.set(rec.w1 + " " + rec.w2 + " " + rec.w3);
            context.write(outKey, outValue);

            // Add the record's occurrences to the global corpus count
            context.getCounter(Counters.N).increment(rec.count);
        }
    }




    // Sum counts per trigram - also serves as the Combiner
    public static class PairsReducer
            extends Reducer<Text, CountPair, Text, CountPair> {

        private final CountPair outValue = new CountPair();

        @Override
        protected void reduce(Text key, Iterable<CountPair> values,
                            Context context)
                throws IOException, InterruptedException {

            // Sum counts separately for each corpus part
            long c0 = 0;
            long c1 = 0;

            for (CountPair v : values) {
                c0 += v.getC0();
                c1 += v.getC1();
            }

            // Emit the aggregated counts for this trigram
            outValue.set(c0, c1);
            context.write(key, outValue);
        }
    }



    // Configure Job 1 (Pairs) without executing it
    public static Job createJob(Configuration conf, Path input, Path output,
                                Class<? extends InputFormat> inputFormat,
                                boolean useCombiner) throws IOException {

        // Create a job with the given Hadoop configuration
        Job job = Job.getInstance(conf, "Job1-Pairs");

        // Identify the JAR containing our implementation
        job.setJarByClass(PairsJob1.class);

        // Register the Mapper and Reducer
        job.setMapperClass(PairsMapper.class);
        job.setReducerClass(PairsReducer.class);

        // Enable local aggregation if requested (D6)
        if (useCombiner) {
            job.setCombinerClass(PairsReducer.class);
        }

        // Mapper and Reducer output types are identical
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(CountPair.class);

        // Configure input format and location
        job.setInputFormatClass(inputFormat);
        FileInputFormat.addInputPath(job, input);

        // Store typed records for Job 2
        job.setOutputFormatClass(SequenceFileOutputFormat.class);
        FileOutputFormat.setOutputPath(job, output);

        return job;
    }

}